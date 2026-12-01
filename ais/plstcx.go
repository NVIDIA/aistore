// Package ais provides AIStore's proxy and target nodes.
/*
 * Copyright (c) 2018-2026, NVIDIA CORPORATION. All rights reserved.
 */
package ais

import (
	"bytes"
	"container/heap"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/cmn/oom"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/xact"
)

// List-objects call flow:
//
// Native: bgetObjects => initAndTry => listObjects => lsoCtx.lso => lsoCtx.owner
// S3:     listObjectsS3 => lsoCtx.owner
//
// lsoCtx.owner: assign/validate UUID => HRW-select proxy
//   self:  execute page directly
//   peer:  forwardLSO => reverseRequest => owner.bckCtrlHandler => execute page
//
// Execute page:
//   Native: lsoCtx.nativePage => lsPage
//   S3:     lsoCtx.s3Page => lsPageS3 => lsPage
//
// Owner formats the response; forwarding proxy relays it unchanged.
// Subsequent pages retain UUID and repeat the same owner selection.
//
// Special case:
// - when remote bucket is not in the BMD - forwardCP as usual
//   (an extra hop is a MUST, but only once)

type (
	// list-objects flow control
	lsofcRes struct {
		tsi            *meta.Snode // designated target for R-flow; nil for A-flow
		listRemote     bool        // R-flow vs A-flow
		wantOnlyRemote bool        // when listRemote: do not populate with AIS metadata
	}

	// list-objects context: one per request, i.e. one page
	// (constructed early; populated incrementally)
	lsoCtx struct {
		w http.ResponseWriter
		r *http.Request
		p *proxy
		// arg
		bck   *meta.Bck
		lsmsg *apc.LsoMsg
		smap  *smapX
		s3tok *string // nil => native API; original S3 continuation token otherwise
		// work
		lsofcRes // valid for this page only - never carry over
		config   *cmn.Config
		nbi      *nbiLso // list via native bucket inventory (owner proxy cache)
		newls    bool
	}

	// (forwardLSO machinery)
	lsoReq struct {
		Bck     *meta.Bck   `json:"bck"`
		LsoMsg  *apc.LsoMsg `json:"lso"`
		S3Token *string     `json:"s3_token,omitempty"` // nil for native; original S3 token otherwise
		New     bool        `json:"new,omitempty"`      // first request, even though UUID is now assigned
	}
)

// NOTE: native list-objects expects UUID returned with first page - with all subsequent pages
var _ecntID atomic.Int64

func (c *lsoCtx) writeErr(err error) {
	c.p.statsT.IncBck(stats.ErrListCount, c.bck.Bucket())
	if c.s3tok != nil {
		s3.WriteErr(c.w, c.r, s3.ErrInfo{Err: err})
	} else {
		c.p.writeErr(c.w, c.r, err)
	}
}

// native API entry point
func (p *proxy) listObjects(w http.ResponseWriter, r *http.Request, bck *meta.Bck, lsmsg *apc.LsoMsg) {
	c := &lsoCtx{w: w, r: r, p: p, bck: bck, lsmsg: lsmsg, smap: p.owner.smap.get()}
	c.lso()
}

// one page => msgpack rsp
func (c *lsoCtx) lso() {
	bck, lsmsg := c.bck, c.lsmsg

	if lsmsg.IsFlagSet(apc.LsDiff) {
		if err := validateLsoDiff(bck, lsmsg); err != nil {
			c.writeErr(err)
			return
		}
	}

	// default props & flags => user-provided message
	lsmsg.NormalizeNameSizeDflt()

	lsmsg.NormalizeArch()

	psi, err := c.owner()
	if err != nil {
		c.writeErr(err)
		return
	}
	if psi != nil {
		c.forwardLSO(psi) // ----> owner
		return
	}
	c.nativePage()
}

// native API: execute p.lsPage locally or on behalf of a peer
func (c *lsoCtx) nativePage() {
	p, bck := c.p, c.bck
	beg := mono.NanoTime()
	lst, err := c.lsPage()
	if err != nil {
		c.writeErr(err)
		return
	}

	vlabs := map[string]string{stats.VlabBucket: bck.Cname("")}
	p.statsT.IncWith(stats.ListCount, vlabs)
	p.statsT.AddWith(
		cos.NamedVal64{Name: stats.ListLatency, Value: mono.SinceNano(beg), VarLabs: vlabs},
	)

	var ok bool
	if cos.AcceptsMsgPack(c.r.Header) {
		ok = p.writeMsgPack(c.w, lst, lsotag)
	} else {
		ok = p.writeJS(c.w, c.r, lst, lsotag)
	}
	if !ok && cmn.Rom.V(4, cos.ModAIS) {
		nlog.Errorln("failed to transmit list-objects page (TCP RST?)")
	}

	// GC
	clear(lst.Entries)
	lst.Entries = nil
}

func validateLsoDiff(bck *meta.Bck, lsmsg *apc.LsoMsg) error {
	const a = "cannot perform remote versions check (or diff vs remote bucket)"
	// TODO: honor StartAfter in the local LsDiff iterator to avoid false remote-deletion reports.
	if lsmsg.StartAfter != "" {
		return cmn.NewErrNotImpl("list objects", "with start_after and LsDiff")
	}
	if !bck.HasVersioningMD() {
		return errors.New(a + ": bucket " + bck.Cname("") + " does not provide remote versioning info")
	}
	if lsmsg.IsFlagSet(apc.LsNameOnly) || lsmsg.IsFlagSet(apc.LsNameSize) || !lsmsg.WantProp(apc.GetPropsCustom) {
		return fmt.Errorf(a+" without listing %q (object property)", apc.GetPropsCustom)
	}
	if lsmsg.IsFlagSet(apc.LsNotCached) {
		return errors.New(a + " when apc.LsNotCached (CLI '--not-cached') is set")
	}
	if lsmsg.IsFlagSet(apc.LsArchDir) || lsmsg.IsFlagSet(apc.LsInArchOnly) {
		return errors.New(a + " when apc.LsArchDir (CLI '--archive') or apc.LsInArchOnly is set")
	}
	if lsmsg.IsFlagSet(apc.LsCached) {
		return errors.New(a + " when apc.LsCached (CLI '--cached') is set")
	}
	// the local (lpi) walk is always recursive: nested in-cluster objects would be reported as remotely deleted
	if lsmsg.IsFlagSet(apc.LsNoRecursion) {
		return errors.New(a + " when apc.LsNoRecursion (CLI '--non-recursive') is set")
	}
	return nil
}

// next page: common execution code (native and s3 API, both) - post-routing
func (c *lsoCtx) lsPage() (*cmn.LsoRes, error) {
	var (
		lst   *cmn.LsoRes
		bck   = c.bck
		lsmsg = c.lsmsg
	)
	err := c.lsofc()
	if err != nil {
		return nil, err
	}
	if lsmsg.IsFlagSet(apc.LsNBI) {
		return c.lsNBI() // (owner proxy cache)
	}

	if c.listRemote {
		// TODO: support StartAfter for other live remote listings, including OCI, Azure, and remote AIS.
		if lsmsg.StartAfter != "" && !bck.IsRemoteS3() && !bck.IsRemoteGCP() {
			return nil, fmt.Errorf("%s option --start_after (%s) not yet supported for remote buckets (%s)",
				lsotag, lsmsg.StartAfter, bck)
		}
		// verbose log
		if cmn.Rom.V(4, cos.ModAIS) {
			var s string
			if lsmsg.ContinuationToken != "" {
				s = " cont=" + lsmsg.ContinuationToken
			}
			if lsmsg.SID != "" {
				s += " via " + c.tsi.StringEx()
			}
			nlog.Infoln(apc.ActList, "[", lsmsg.UUID, "]", bck.Cname(""), s)
		}

		c.config = cmn.GCO.Get()
		lst, err = c.lsObjsR()

		// TODO `status == http.StatusGone`: at this point we know that this
		// remote bucket exists and is offline. We should somehow try to list
		// cached objects. This isn't easy as we basically need to start a new
		// xaction and return a new `UUID`.
	} else {
		// A-flow
		lst, err = c.lsObjsA()
	}

	return lst, err
}

// new request: assign x-list UUID; otherwise use existing
// map to `psi` owner
// return nil owner for local execution
func (c *lsoCtx) owner() (psi *meta.Snode, err error) {
	p, bck, lsmsg, smap := c.p, c.bck, c.lsmsg, c.smap
	c.newls = lsmsg.UUID == ""
	if c.newls {
		if c.s3tok == nil && lsmsg.ContinuationToken != "" {
			cmn.SparseWarn(cos.ModAIS, _ecntID.Inc(), p, apc.ActList, bck.Cname(""),
				"continuation token without UUID: starting a new listing (note: retain LsoMsg.UUID across pages)")
		}
		lsmsg.UUID = cos.GenUUID()
	} else if !cos.IsValidUUID(lsmsg.UUID) {
		return nil, fmt.Errorf("%s: invalid UUID %q", apc.BadLsoRequest, lsmsg.UUID)
	}
	if bck.Props.BID == 0 {
		// special case:
		// - remote bucket is not present and we are not adding it on-the-fly
		// - bctx._try (see bctx.dontAddRemote) has already forwarded initialization to primary (self)
		debug.AssertFunc(func() bool { return lsmsg.IsFlagSet(apc.LsDontAddRemote) })
		if !smap.isPrimary(p.si) {
			debug.Assert(false, lsotag, " (new primary elected?) ", bck.Cname(""))
			return nil, newErrNotPrimary(p.si, smap, lsotag+" "+bck.Cname(""))
		}
		return nil, nil
	}

	psi, err = smap.HrwProxyTask(lsmsg.UUID)
	if err == nil && psi.ID() == p.SID() {
		psi = nil
	}
	return psi, err
}

// forward x-list next-page request to x-list owner
func (c *lsoCtx) forwardLSO(psi *meta.Snode) {
	p, r, lsmsg := c.p, c.r, c.lsmsg
	debug.AssertFunc(func() bool { return psi.ID() != p.SID() }, "reversing to self")

	msg := lsoReq{Bck: c.bck, LsoMsg: lsmsg, New: c.newls, S3Token: c.s3tok}
	body := cos.MustMarshal(&msg)
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.Header.Set(cos.HdrContentType, cos.ContentJSON)
	r.URL.Path = apc.URLPathBuckets.Join(c.bck.Name)
	r.URL.RawPath = ""
	r.URL.RawQuery = ""
	r.URL.ForceQuery = false
	p.setIntraHdrs(r, c.smap, true /*peer present*/)

	if cmn.Rom.V(4, cos.ModAIS) {
		nlog.Infoln(p.String(), lsotag, "[", lsmsg.UUID, "] =>", psi.StringEx())
	}

	var errHdlr stdlibErrHdlr
	if c.s3tok != nil {
		errHdlr = p.rpErrHandlerS3
	}
	p.reverseRequest(c.w, r, psi.ID(), psi.URL(cmn.NetIntraControl), errHdlr)
}

// intra-cluster forwardLSO path:
// - sending proxy has initialized the bucket and checked access
// - do not re-enter public dispatch or (re)route the page again
func (p *proxy) bckCtrlHandler(w http.ResponseWriter, r *http.Request) {
	// 1. parse/validate
	if r.Method != http.MethodGet {
		cmn.WriteErr405(w, r, http.MethodGet)
		return
	}
	smap := p.owner.smap.get()
	if ecode, err := p.checkIntra(r, smap, false /*only primary*/); err != nil {
		p.writeErr(w, r, err, ecode)
		return
	}
	items, err := p.parseURL(w, r, apc.URLPathBuckets.L, 1, false)
	if err != nil {
		return
	}
	var msg lsoReq
	if cmn.ReadJSON(w, r, &msg) != nil {
		return
	}
	if msg.LsoMsg == nil || !cos.IsValidUUID(msg.LsoMsg.UUID) || msg.LsoMsg.PageSize < 0 ||
		msg.Bck == nil || msg.Bck.Name != items[0] {
		p.writeErrMsg(w, r, "invalid forwarded list-objects request", http.StatusBadRequest)
		return
	}

	// 2. bucket
	bck := msg.Bck
	c := &lsoCtx{
		w: w, r: r, p: p, bck: bck, lsmsg: msg.LsoMsg,
		smap: smap, s3tok: msg.S3Token, newls: msg.New,
	}
	if err := bck.Init(p.owner.bmd); err != nil {
		c.writeErr(err)
		return
	}

	// 3. do
	if c.s3tok != nil {
		c.s3Page()
	} else {
		c.nativePage()
	}
}

// list-objects: flow control helper
// - decide: R-flow or A-flow
// - designate target for R-flow, etc.
// (fills in the embedded lsofcRes)
func (c *lsoCtx) lsofc() error {
	bck, lsmsg := c.bck, c.lsmsg
	switch {
	case lsmsg.IsFlagSet(apc.LsNBI):
		if err := lsmsg.ValidateNBI(); err != nil {
			return fmt.Errorf("%s: the request to list via native bucket inventory has invalid or unsupported flags: %v", bck.Cname(""), err)
		}
		// listing native bucket inventory:
		// - each target enumerates its local inventory chunks
		// - owner proxy caches, merges, and paginates (see lsNBI)
		return nil

	case !bck.IsRemote() || lsmsg.IsFlagSet(apc.LsCached):
		if lsmsg.IsFlagSet(apc.LsNotCached) {
			return fmt.Errorf("%s is not a remote bucket - cannot list 'not cached' objects", bck.Cname(""))
		}
		return nil

	default:
		return c.lsofcRemote()
	}
}

func (c *lsoCtx) lsofcRemote() (err error) {
	bck, lsmsg := c.bck, c.lsmsg
	debug.AssertFunc(func() bool { return bck.IsRemote() })
	debug.AssertFunc(func() bool { return !lsmsg.IsFlagSet(apc.LsCached) })

	c.listRemote = true

	// remote bucket outside cluster (not in BMD) that hasn't been added ("on the fly") by the caller
	// (lsmsg flag below)
	if bck.Props.BID == 0 {
		debug.AssertFunc(func() bool { return lsmsg.IsFlagSet(apc.LsDontAddRemote) })
		c.wantOnlyRemote = true
		if !lsmsg.WantOnlyRemoteProps() {
			return fmt.Errorf("cannot list remote and not-in-cluster bucket %s for not-only-remote object properties: %q",
				bck.Cname(""), lsmsg.Props)
		}
	} else {
		c.wantOnlyRemote = lsmsg.WantOnlyRemoteProps()
	}

	// check previously designated target vs Smap
	if lsmsg.SID != "" {
		return c.lsofcSID()
	}

	// designate one target to carry-out backend.list-objects
	c.tsi, err = c.smap.HrwTargetTask(lsmsg.UUID)
	if err == nil {
		lsmsg.SID = c.tsi.ID()
	}
	return err
}

// (listRemote and wantOnlyRemote are already set by the caller)
func (c *lsoCtx) lsofcSID() (err error) {
	p, lsmsg, smap := c.p, c.lsmsg, c.smap
	c.tsi = smap.GetTarget(lsmsg.SID)
	if c.tsi == nil || c.tsi.InMaintOrDecomm() {
		err = &errNodeNotFound{si: p.si, smap: smap, msg: lsotag + " failure:", id: lsmsg.SID}
		nlog.Errorln(err)
		if smap.CountActiveTs() == 1 {
			// (walk an extra mile)
			orig := err
			c.tsi, err = smap.HrwTargetTask(lsmsg.UUID)
			if err == nil {
				nlog.Warningf("ignoring [%v] - utilizing the last (or the only) active target %s", orig, c.tsi)
				lsmsg.SID = c.tsi.ID()
			}
		}
	}
	return err
}

// A-flow:
// - bcast list-objects to all targets;
// - combine, sort and return a merged and sorted result
func (c *lsoCtx) lsObjsA() (allEntries *cmn.LsoRes, err error) {
	var (
		p         = c.p
		bck       = c.bck
		lsmsg     = c.lsmsg
		smap      = c.smap
		actMsgExt *actMsgExt
		args      *bcastArgs
		results   sliceResults
	)
	debug.Assert(!lsmsg.IsFlagSet(apc.LsNBI))
	if lsmsg.PageSize == 0 {
		lsmsg.PageSize = apc.MaxPageSizeAIS
	}

	actMsgExt = p.newAmsgActVal(apc.ActList, &lsmsg)
	args = allocBcArgs()
	args.req = cmn.HreqArgs{
		Method: http.MethodGet,
		Path:   apc.URLPathBuckets.Join(bck.Name),
		Header: c.r.Header,
		Query:  bck.NewQuery(),
		Body:   cos.MustMarshal(actMsgExt),
	}
	args.timeout = apc.LongTimeout
	args.smap = smap
	args.cresv = cresmGeneric[cmn.LsoRes]{}

	// Combine the results.
	results = p.bcastGroup(args)
	freeBcArgs(args)
	var (
		lists   = make([]*cmn.LsoRes, 0, len(results))
		hasMore bool
	)
	for _, res := range results {
		if res.err != nil {
			if res.details == "" || res.details == dfltDetail {
				res.details = xact.Cname(apc.ActList, lsmsg.UUID)
			}
			err = res.toErr()
			freeBcastRes(results)
			return nil, err
		}
		lst := res.v.(*cmn.LsoRes)
		hasMore = hasMore || lst.ContinuationToken != ""
		if len(lst.Entries) > 0 {
			lists = append(lists, lst)
		}
	}
	freeBcastRes(results)

	page := concatLso(lists, lsmsg)
	finLsoA(page, lsmsg, hasMore)
	return page, nil
}

// R-flow:
//   - call designated target to list remote source;
//   - when wantOnlyRemote: just return the next page
//   - otherwise, use intra-cluster streams to share the latter
//     for subsequent local filtering and adding local metadata (`filterAddLmeta`)
func (c *lsoCtx) lsObjsR() (*cmn.LsoRes, error) {
	var (
		p             = c.p
		bck           = c.bck
		lsmsg         = c.lsmsg
		smap          = c.smap
		nat           int
		phasedStartup bool
	)
	if c.newls && !c.wantOnlyRemote {
		nat = smap.CountActiveTs()
		if nat > 1 {
			// R-flow startup: in multi-target clusters, initialize all non-DT
			// receive paths before calling the DT. The DT performs backend ListObjects
			// and starts distributing listed pages - receivers must be ready.
			phasedStartup = true
		}
	}

	var (
		results   sliceResults
		actMsgExt = p.newAmsgActVal(apc.ActList, &lsmsg)
		bargs     = allocBcArgs()
		timeout   = c.config.Client.ListObjTimeout.D()
	)
	defer freeBcArgs(bargs)
	bargs.req = cmn.HreqArgs{
		Method: http.MethodGet,
		Path:   apc.URLPathBuckets.Join(bck.Name),
		Header: c.r.Header,
		Query:  bck.NewQuery(),
		Body:   cos.MustMarshal(actMsgExt),
	}
	bargs.timeout = timeout
	bargs.smap = smap
	bargs.cresv = cresmGeneric[cmn.LsoRes]{}
	bargs.network = cmn.NetIntraControl // note: targets => proxy to merge pages - over control-net
	bargs.allAtOnce = true

	switch {
	case c.wantOnlyRemote:
		cargs := allocCargs()
		{
			cargs.si = c.tsi
			cargs.req = bargs.req
			cargs.cresv = bargs.cresv
			cargs.timeout = timeout // config.Client default
		}
		// duplicate via query to have target ignoring an (early) failure to initialize bucket
		if lsmsg.IsFlagSet(apc.LsDontHeadRemote) {
			cargs.req.Query.Set(apc.QparamDontHeadRemote, "true")
		}
		if lsmsg.IsFlagSet(apc.LsDontAddRemote) {
			cargs.req.Query.Set(apc.QparamDontAddRemote, "true")
		}
		res := p.call(cargs, smap)
		freeCargs(cargs)
		results = make(sliceResults, 1)
		results[0] = res

	case phasedStartup:
		if !p.ClusterStarted() {
			i := http.StatusServiceUnavailable
			return nil, &cmn.ErrHTTP{Message: http.StatusText(i), Status: i}
		}
		cresv, path := bargs.cresv, bargs.req.Path
		bargs.cresv = nil
		bargs.req.Path += "/" + apc.Begin2PC
		bargs.timeout = cmn.Rom.MaxKeepalive()
		results = p.bcastGroup(bargs)
		for _, res := range results {
			if res.err == nil {
				continue
			}
			err := res.toErr()
			freeBcastRes(results)

			p._abrtR(bargs, path)
			return nil, err
		}
		freeBcastRes(results)

		smapCurr := p.owner.smap.Get()
		if err := smap.CheckSameTargets(smapCurr, lsotag+" R-flow"); err != nil {
			p._abrtR(bargs, path)
			return nil, err
		}

		bargs.cresv = cresv
		bargs.req.Path = path + "/" + apc.Commit2PC
		bargs.timeout = timeout // config.Client default
		fallthrough
	default:
		results = p.bcastGroup(bargs)
	}

	var (
		lists     = make([]*cmn.LsoRes, 0, len(results))
		nextToken string
	)
	for _, res := range results {
		if res.err != nil {
			c.abortTimedOutR(results, &bargs.req)
			if res.details == "" || res.details == dfltDetail {
				res.details = xact.Cname(apc.ActList, lsmsg.UUID)
			}
			err := res.toErr()
			freeBcastRes(results)
			return nil, err
		}
		lst := res.v.(*cmn.LsoRes)
		debug.Assert(nextToken == "" || nextToken == lst.ContinuationToken)
		nextToken = lst.ContinuationToken
		lists = append(lists, lst)
	}
	freeBcastRes(results)

	page := concatLso(lists, lsmsg)
	page.ContinuationToken = nextToken
	return page, nil
}

// send one abort if the designated target's page call timed out
func (c *lsoCtx) abortTimedOutR(results sliceResults, pageReq *cmn.HreqArgs) {
	for _, res := range results {
		if res.si.ID() != c.tsi.ID() {
			continue
		}
		if cos.IsErrClientTimeout(res.err) {
			args := allocCargs()
			args.si = c.tsi
			args.timeout = c.config.Timeout.MaxKeepalive.D()
			args.req = cmn.HreqArgs{
				Method: http.MethodGet,
				Path:   apc.URLPathBuckets.Join(c.bck.Name, apc.Abort2PC),
				Query:  pageReq.Query,
				Body:   pageReq.Body,
			}
			go c.p.abortPageR(args, c.smap)
		}
		return
	}
}

// abort the designated target without delaying the response to the client
func (p *proxy) abortPageR(args *callArgs, smap *smapX) {
	res := p.call(args, smap)
	if res.err != nil {
		nlog.Warningln(p, "failed to abort timed-out listing on", args.si, res.err)
	}
	freeCR(res)
	freeCargs(args)
}

// best-effort abort of a failed startup
func (p *proxy) _abrtR(bargs *bcastArgs, path string) {
	bargs.noResults = true
	bargs.req.Path = path + "/" + apc.Abort2PC // mutates bargs w/ no reuse
	p.bcastGroup(bargs)                        // TODO: propagate cause (and cover prx/tgttxn aborts as well)
}

//
// list-objects helpers
//

func concatLso(lists []*cmn.LsoRes, lsmsg *apc.LsoMsg) (objs *cmn.LsoRes) {
	objs = &cmn.LsoRes{
		UUID: lsmsg.UUID,
	}
	if len(lists) == 0 {
		return objs
	}

	var entryCount int
	for _, l := range lists {
		objs.Flags |= l.Flags
		entryCount += len(l.Entries)
	}
	if entryCount == 0 {
		return objs
	}
	objs.Entries = make(cmn.LsoEntries, 0, entryCount)
	for _, l := range lists {
		objs.Entries = append(objs.Entries, l.Entries...)
		clear(l.Entries)
	}

	// For corner case: we have objects with replicas on page threshold
	// we have to sort taking status into account. Otherwise wrong
	// one(Status=moved) may get into the response
	//
	// For non-recursive mode: use lexicographical sort to keep continuation token semantics.
	// The "dirs-first" sort order breaks pagination because the token is lexicographical.
	// See related: _sortDirsFirst() in CLI
	if lsmsg.IsFlagSet(apc.LsNoRecursion) {
		cmn.SortLsoLex(objs.Entries)
	} else {
		cmn.SortLso(objs.Entries)
	}
	return objs
}

// Trim the merged page to the requested size and set the continuation token, if any.
func finLsoA(objs *cmn.LsoRes, lsmsg *apc.LsoMsg, hasMore bool) {
	maxSize := int(lsmsg.PageSize)
	// when recursion is disabled (apc.LsNoRecursion), the result _may_ include
	// duplicated names of virtual subdirectories - retain one extra to detect
	// the overflow
	if lsmsg.IsFlagSet(apc.LsNoRecursion) {
		objs.Entries = dedupLso(objs.Entries, maxSize+1)
	}
	switch l := len(objs.Entries); {
	case l > maxSize:
		// dropping the tail: truncated regardless of what the targets reported
		clear(objs.Entries[maxSize:])
		objs.Entries = objs.Entries[:maxSize]
		objs.ContinuationToken = objs.Entries[maxSize-1].Name
	case hasMore && l > 0:
		objs.ContinuationToken = objs.Entries[l-1].Name
	}
}

// - remove adjacent entries with the same Name (the input must already be sorted by Name)
// - stop after producing maxSize entries; maxSize <= 0 means unbounded
func dedupLso(entries cmn.LsoEntries, maxSize int) cmn.LsoEntries {
	var j int
	for _, en := range entries {
		if j > 0 && entries[j-1].Name == en.Name {
			continue
		}

		entries[j] = en
		j++
		if maxSize > 0 && j >= maxSize {
			break
		}
	}
	clear(entries[j:])
	return entries[:j]
}

//
// NBI cache -----------------------------------------------------------------------------------------
//
// list native bucket inventory (NBI) via owner proxy cache:
// - [x-list UUID, target] => pages, as received from the target (chunk-driven, see nbiCtx.pageSize)
// - merge cached pages up to the cut: min(last cached name) across targets that are not done
// - call only the targets that have nothing cached below the cut

// TODO:
// - refill in the background (below low watermark) to hide target roundtrips
// - review idle timeout = 3 × lso.idle_time
// - stats: cache hits (pages served w/o calling targets), refills, evictions
// - reuse for A-flow listing of ais:// buckets (compare w/ concatLso and finLsoA)

const nbiAutoPage = apc.MaxPageSizeAIS // when lsmsg.PageSize == 0

// cache policy; byte limits and timers are derived at init
const (
	nbiCacheMemDiv     = 16 // maximum share of total memory
	nbiListingDiv      = 2  // keep one listing from monopolizing the cache
	nbiCacheIdleMult   = 3
	nbiCacheEvictBatch = 64 // bound work under the cache lock and HK
	nbiPtrSize         = int64(unsafe.Sizeof(uintptr(0)))
)

type (
	nbiTgt struct {
		si    *meta.Snode
		pages []*cmn.LsoRes // pages[0].Entries[off:] not yet returned
		tok   string        // target's continuation token
		bytes int64         // retained page storage, excluding the pages slice
		esize int64         // largest observed batch average, including entry pointers
		flags uint32
		off   int
		n     int  // cached entries not yet returned
		done  bool // no more entries
	}
	nbiLso struct {
		smap    *smapX
		tgts    []*nbiTgt
		bck     cmn.Bck    // first page
		orig    apc.LsoMsg // UUID and immutable values only (see apc.LsoMsg)
		invName string     // first page's inventory selection
		cursor  string     // continuation token returned with the last page
		last    string     // last returned name (across pages)
		working int64      // current response while assembling a page
		prev    struct {
			token   string
			entries cmn.LsoEntries
			bytes   int64 // entry storage; pointers accounted separately
			size    int   // effective client page size
			valid   bool  // includes empty EOF replies
		}
		// protected by nbiCache.mu; callers pin before acquiring mu
		uuid     string
		idle     *list.Element
		atime    int64 // mono; refreshed on release
		charged  int64
		reserved int64 // estimated in-flight refill bytes
		users    int
		evict    bool // remove when the last user releases it
		mu       sync.Mutex
	}
	nbiTunables struct {
		limit int64 // total memory / nbiCacheMemDiv; per listing: limit / nbiListingDiv
		idle  time.Duration
		check time.Duration
		evict int
	}
	nbiCache struct {
		m         map[string]*nbiLso // by x-list UUID
		idle      list.List          // oldest released listing first
		tunables  nbiTunables
		bytes     int64     // last accounted retained and working bytes, including pinned listings
		reserved  int64     // estimated in-flight refill bytes
		headroom  int64     // sampled available memory above PageMM.LowWM()
		grade     load.Load // memory only
		nextCheck int64     // mono
		mu        sync.Mutex
	}

	nbiHeap []*nbiTgt
)

//////////////
// nbiCache //
//////////////

func (nt *nbiTunables) init(config *cmn.Config) {
	*nt = nbiTunables{evict: nbiCacheEvictBatch}
	nt.idle = nbiCacheIdleMult * config.Lso.IdleTime.D()
	nt.check = config.Periodic.StatsTime.D()
	debug.Assert(nt.idle > 0 && nt.check > 0)
}

func (nc *nbiCache) init() {
	nc.m = make(map[string]*nbiLso, 8)
	nc.tunables.init(cmn.GCO.Get())
	nc.refresh(mono.NanoTime())
	hk.Reg("nbi-cache"+hk.NameSuffix, nc.housekeep, nc.interval())
}

func (nc *nbiCache) interval() time.Duration {
	return min(nc.tunables.idle/2, nc.tunables.check)
}

func (nc *nbiCache) get(uuid string) (nbi *nbiLso) {
	nc.mu.Lock()
	nbi = nc.m[uuid]
	if nbi == nil {
		nbi = &nbiLso{uuid: uuid}
		nbi.charged = nbi.memSize()
		nc.bytes += nbi.charged
		nc.m[uuid] = nbi
	} else if nbi.idle != nil {
		nc.idle.Remove(nbi.idle)
		nbi.idle = nil
	}
	nbi.users++ // includes requests waiting on nbi.mu
	nc.mu.Unlock()
	return nbi
}

// release while holding nbi.mu; keep evicted state reachable until its last user exits
func (nc *nbiCache) put(nbi *nbiLso, size int64) {
	nc.mu.Lock()
	now := mono.NanoTime()
	debug.Assert(nc.m[nbi.uuid] == nbi && nbi.users > 0)
	nc.refresh(now)
	nc.account(nbi, size)
	nbi.evict = nbi.evict || size > nc.tunables.limit/nbiListingDiv || nc.grade == load.Critical
	nbi.users--
	nbi.atime = now
	if nbi.users == 0 {
		if nbi.evict {
			nc.remove(nbi)
		} else {
			nbi.idle = nc.idle.PushBack(nbi)
		}
	}
	grade := nc.grade
	nc.trim(now, grade)
	// refuse new retention if a bounded eviction pass could not make room
	if nc.bytes+nc.reserved > nc.budget(grade) && nbi.users == 0 && nc.m[nbi.uuid] == nbi {
		nc.remove(nbi)
	}
	nc.mu.Unlock()
	if grade == load.Critical {
		oom.FreeToOS(true)
	}
}

// under nc.mu; retain the last valid sample on error, with no startup fallback budget
func (nc *nbiCache) refresh(now int64) {
	if now < nc.nextCheck {
		return
	}
	var mem sys.MemStat
	if mem.Get() == nil {
		nc.sample(&mem)
	}
	nc.nextCheck = now + int64(nc.tunables.check)
}

func (nc *nbiCache) sample(mem *sys.MemStat) {
	nc.tunables.limit = int64(mem.Total / nbiCacheMemDiv)
	nc.headroom = nbiHeadroom(mem, memsys.PageMM().LowWM())
	nc.grade = load.MemNoGC(mem)
}

func nbiHeadroom(mem *sys.MemStat, lowWM uint64) int64 {
	free := min(mem.ActualFree, mem.Free+mem.BuffCache)
	if free <= lowWM {
		return 0
	}
	return int64(free - lowWM)
}

// under nc.mu; called with nbi.mu held
func (nc *nbiCache) account(nbi *nbiLso, size int64) {
	nc.bytes += size - nbi.charged
	nbi.charged = size
}

func (nc *nbiCache) remove(nbi *nbiLso) {
	debug.Assert(nbi.users == 0 && nbi.reserved == 0 && nc.m[nbi.uuid] == nbi)
	if nbi.idle != nil {
		nc.idle.Remove(nbi.idle)
		nbi.idle = nil
	}
	nc.bytes -= nbi.charged
	delete(nc.m, nbi.uuid)
}

func (nc *nbiCache) budget(grade load.Load) int64 {
	switch grade {
	case load.High:
		return nc.tunables.limit / nbiListingDiv
	case load.Critical:
		return 0
	default:
		return nc.tunables.limit
	}
}

// under nc.mu; pinned entries never enter the idle list
func (nc *nbiCache) trim(now int64, grade load.Load) {
	nc.trimTo(now, nc.budget(grade)-nc.reserved)
}

func (nc *nbiCache) trimTo(now, limit int64) {
	idle := nc.tunables.idle
	for range nc.tunables.evict {
		front := nc.idle.Front()
		if front == nil {
			return
		}
		nbi := front.Value.(*nbiLso)
		if nc.bytes <= limit && time.Duration(now-nbi.atime) <= idle {
			return
		}
		nc.remove(nbi)
	}
}

func (nc *nbiCache) housekeep(now int64) time.Duration {
	nc.mu.Lock()
	nc.refresh(now)
	grade := nc.grade
	nc.trim(now, grade)
	front := nc.idle.Front()
	pending := front != nil && (nc.bytes+nc.reserved > nc.budget(grade) || time.Duration(now-front.Value.(*nbiLso).atime) > nc.tunables.idle)
	nc.mu.Unlock()
	if grade == load.Critical {
		oom.FreeToOS(true)
	}
	if pending {
		return time.Second
	}
	return nc.interval()
}

////////////
// nbiLso //
////////////

// start the listing from `token`; one nbiTgt per active target
func (nbi *nbiLso) init(smap *smapX, token string) {
	nbi.smap, nbi.cursor, nbi.last = smap, token, token
	nbi.tgts = make([]*nbiTgt, 0, len(smap.Tmap))
	for _, tsi := range smap.Tmap {
		if tsi.InMaintOrDecomm() {
			continue
		}
		nbi.tgts = append(nbi.tgts, &nbiTgt{si: tsi, tok: token})
	}
}

// discard cached pages and restart from the client's last delivered token
func (nbi *nbiLso) reset(smap *smapX, token string) {
	nbi.prev.token, nbi.prev.entries, nbi.prev.bytes = "", nil, 0
	nbi.prev.size, nbi.prev.valid = 0, false
	nbi.init(smap, token)
}

// conservative retained-size estimate; shared strings and replayed entries may be counted twice
func (nbi *nbiLso) memSize() int64 {
	size := int64(unsafe.Sizeof(*nbi)+unsafe.Sizeof(list.Element{})) + int64(len(nbi.uuid)+len(nbi.cursor)+len(nbi.last)+len(nbi.prev.token))
	size += int64(len(nbi.orig.UUID) + len(nbi.orig.Prefix) + len(nbi.orig.Props) + len(nbi.invName))
	size += int64(len(nbi.bck.Name) + len(nbi.bck.Provider) + len(nbi.bck.Ns.UUID) + len(nbi.bck.Ns.Name))
	size += int64(cap(nbi.tgts)+cap(nbi.prev.entries))*nbiPtrSize + nbi.prev.bytes + nbi.working
	for _, t := range nbi.tgts {
		size += int64(unsafe.Sizeof(*t)) + int64(cap(t.pages))*nbiPtrSize + int64(len(t.tok)) + t.bytes
	}
	return size
}

func nbiEntrySize(en *cmn.LsoEnt) int64 {
	return int64(unsafe.Sizeof(*en)) + int64(len(en.Name)+len(en.Checksum)+len(en.Atime)+len(en.Version)+len(en.Location)+len(en.Custom))
}

func nbiPageSize(lst *cmn.LsoRes) int64 {
	return int64(unsafe.Sizeof(*lst)) + int64(cap(lst.Entries))*nbiPtrSize + int64(len(lst.UUID)+len(lst.ContinuationToken))
}

// with an empty heap: entries up to the cut have all been returned
func (nbi *nbiLso) cut() (cut string, all bool) {
	all = true
	for _, t := range nbi.tgts {
		if t.done {
			continue
		}
		last := t.last()
		if last == "" {
			return "", false // must call this target first
		}
		if all || last < cut {
			cut = last
		}
		all = false
	}
	return cut, all
}

// preserve flags from every response, including empty EOF pages
func (nbi *nbiLso) flags() (flags uint32) {
	for _, t := range nbi.tgts {
		flags |= t.flags
	}
	return flags
}

// all targets are done, nothing cached
func (nbi *nbiLso) eof() bool {
	for _, t := range nbi.tgts {
		if !t.done || len(t.pages) > 0 {
			return false
		}
	}
	return true
}

// targets with nothing cached (and more to list)
func (nbi *nbiLso) dry() (dry []*nbiTgt) {
	for _, t := range nbi.tgts {
		if !t.done && t.last() == "" {
			dry = append(dry, t)
		}
	}
	return dry
}

// reserve one refill wave while holding nbi.mu; no network calls under nc.mu
func (nc *nbiCache) reserve(nbi *nbiLso, dry []*nbiTgt, optional bool) (count int, batch, reserved int64) {
	size := nbi.memSize()
	nc.mu.Lock()
	debug.Assert(nc.m[nbi.uuid] == nbi && nbi.users > 0)
	now := mono.NanoTime()
	nc.refresh(now)
	nc.account(nbi, size)
	count, batch, reserved = nc.plan(nbi, dry, now, optional)
	nc.mu.Unlock()
	return
}

// under nc.mu; all sizes are estimates, reconciled after the wave completes
func (nc *nbiCache) plan(nbi *nbiLso, dry []*nbiTgt, now int64, optional bool) (count int, batch, reserved int64) {
	if optional && nbi.evict {
		return 0, 0, 0
	}
	var (
		esize = int64(unsafe.Sizeof(cmn.LsoEnt{})) + nbiPtrSize
		page  = int64(unsafe.Sizeof(cmn.LsoRes{})) + nbiPtrSize + int64(len(nbi.uuid))
		probe bool
	)

	for _, t := range dry {
		esize = max(esize, t.esize)
		page = max(page, int64(unsafe.Sizeof(cmn.LsoRes{}))+nbiPtrSize+int64(len(nbi.uuid)+len(t.tok)))
		probe = probe || t.esize == 0
	}
	var (
		minimum = page + apc.MinNBIPageSize*esize
		limit   = nc.budget(nc.grade)
		room    = max(0, min(limit/nbiListingDiv-nbi.charged-nbi.reserved, nc.headroom-nc.reserved))
	)

	// reclaim idle state before
	nc.trimTo(now, limit-nc.reserved-min(room, minimum*int64(len(dry))))
	room = max(0, min(room, limit-nc.bytes-nc.reserved))
	count = int(min(int64(len(dry)), room/minimum))
	if count == 0 {
		if optional {
			return 0, 0, 0
		}
		// mandatory progress: minimum batches from all dry targets in parallel
		// (serializing per target costs a roundtrip each - to save a few KiB)
		count, batch = len(dry), apc.MinNBIPageSize
		nbi.evict = true
	} else {
		batch = min(int64(apc.DfltInvNamesPerChunk), (room/int64(count)-page)/esize)
		if probe {
			batch = apc.MinNBIPageSize
		}
	}
	reserved = int64(count) * (page + batch*esize)
	nc.reserved += reserved
	nbi.reserved += reserved

	return count, batch, reserved
}

func (nc *nbiCache) release(nbi *nbiLso, reserved int64) {
	size := nbi.memSize()
	nc.mu.Lock()
	nc.reserved -= reserved
	nbi.reserved -= reserved
	debug.Assert(nc.reserved >= 0 && nbi.reserved >= 0)

	// growth since reservation
	nc.headroom = max(0, nc.headroom-max(0, size-nbi.charged))
	nc.account(nbi, size)
	nc.mu.Unlock()
}

// merge cached pages: append up to `want` entries <= cut
func (nbi *nbiLso) merge(out cmn.LsoEntries, want int, cut string, all bool) cmn.LsoEntries {
	h := make(nbiHeap, 0, len(nbi.tgts))
	for _, t := range nbi.tgts {
		if t.head() != nil {
			h = append(h, t)
		}
	}
	heap.Init(&h)
	for len(out) < want && h.Len() > 0 {
		t := h[0]
		en := t.head()
		if !all && en.Name > cut {
			break
		}
		// skip duplicates: non-recursive listing returns the same virtual dir from multiple targets
		if en.Name != nbi.last {
			prevCap := cap(out)
			out = append(out, en)
			nbi.working += nbiEntrySize(en) + int64(cap(out)-prevCap)*nbiPtrSize
			nbi.last = en.Name
		}
		if t.next() {
			heap.Fix(&h, 0)
		} else {
			heap.Pop(&h)
		}
	}
	return out
}

////////////
// nbiTgt //
////////////

func (t *nbiTgt) head() *cmn.LsoEnt {
	if len(t.pages) == 0 {
		return nil
	}
	return t.pages[0].Entries[t.off]
}

// last cached name ("" when nothing is cached)
func (t *nbiTgt) last() string {
	if len(t.pages) == 0 {
		return ""
	}
	entries := t.pages[len(t.pages)-1].Entries
	return entries[len(entries)-1].Name
}

// advance; return false when nothing is cached
func (t *nbiTgt) next() bool {
	t.n--
	t.bytes -= nbiEntrySize(t.pages[0].Entries[t.off])
	t.pages[0].Entries[t.off] = nil // out/replay own any entries that still need to live
	t.off++
	if t.off < len(t.pages[0].Entries) {
		return true
	}
	t.bytes -= nbiPageSize(t.pages[0])
	copy(t.pages, t.pages[1:])
	t.pages[len(t.pages)-1] = nil
	t.pages = t.pages[:len(t.pages)-1]
	t.off = 0
	return len(t.pages) > 0
}

func (t *nbiTgt) add(lst *cmn.LsoRes) {
	t.flags |= lst.Flags
	t.tok = lst.ContinuationToken
	t.done = t.tok == ""
	if len(lst.Entries) > 0 {
		debug.AssertFunc(func() bool { return t.last() == "" || lst.Entries[0].Name > t.last() })
		size := nbiPageSize(lst)
		for _, en := range lst.Entries {
			size += nbiEntrySize(en)
		}
		t.bytes += size
		t.esize = max(t.esize, cos.DivCeil(size, int64(len(lst.Entries))))
		t.pages = append(t.pages, lst)
		t.n += len(lst.Entries)
	}
}

/////////////
// nbiHeap //
/////////////

func (h nbiHeap) Len() int           { return len(h) }
func (h nbiHeap) Less(i, j int) bool { return h[i].head().Name < h[j].head().Name }
func (h nbiHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (*nbiHeap) Push(any)            { debug.Assert(false) }

func (h *nbiHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return t
}

////////////
// lsoCtx //
////////////

// next NBI page (owner proxy)
func (c *lsoCtx) lsNBI() (*cmn.LsoRes, error) {
	var (
		p       = c.p
		lsmsg   = c.lsmsg
		token   = lsmsg.ContinuationToken
		nbi     = p.nbic.get(lsmsg.UUID)
		want    = int(lsmsg.PageSize)
		invName = c.r.Header.Get(apc.HdrInvName)
	)
	if want == 0 {
		want = nbiAutoPage
	}

	nbi.mu.Lock()
	defer func() {
		p.nbic.put(nbi, nbi.memSize())
		nbi.mu.Unlock()
	}()

	// same listing: same bucket and immutable values (see apc.LsoMsg)
	if nbi.smap != nil {
		if !c.bck.Eq(&nbi.bck) {
			return nil, fmt.Errorf("%s: listing %q: bucket cannot change between pages (%s vs %s)",
				apc.BadLsoRequest, lsmsg.UUID, c.bck.Cname(""), nbi.bck.Cname(""))
		}
		if err := nbi.orig.CheckImmutable(lsmsg); err != nil {
			return nil, err
		}
		if invName != nbi.invName {
			return nil, fmt.Errorf("%s: listing %q: inventory cannot change between pages", apc.BadLsoRequest, lsmsg.UUID)
		}
	}

	switch {
	case nbi.smap == nil:
		nbi.bck, nbi.invName = c.bck.Clone(), invName
		nbi.bck.Props = nil // only name, provider, and namespace are used
		nbi.orig = apc.LsoMsg{UUID: lsmsg.UUID, Prefix: lsmsg.Prefix, Props: lsmsg.Props, Flags: lsmsg.Flags}
		nbi.init(c.smap, token)
	case token == nbi.prev.token && nbi.prev.valid:
		if want == nbi.prev.size {
			page := &cmn.LsoRes{UUID: lsmsg.UUID, Entries: slices.Clone(nbi.prev.entries), Flags: nbi.flags()}
			page.ContinuationToken = nbi.cursor
			return page, nil
		}
		nbi.reset(c.smap, token) // same input token, different page size
	case token != nbi.cursor:
		nlog.Warningln(lsotag, lsmsg.UUID, "unexpected continuation token: restarting at", token)
		nbi.reset(c.smap, token)
	case nbi.smap.CheckSameTargets(&c.smap.Smap, lsotag) != nil:
		nlog.Warningln(lsotag, lsmsg.UUID, "membership change: restarting at", token)
		nbi.reset(c.smap, token)
	}

	c.nbi = nbi
	out, err := c.nbiPage(want)
	if err != nil {
		nbi.reset(c.smap, token) // queued requests must not inherit partially consumed output
		return nil, err
	}

	page := &cmn.LsoRes{UUID: lsmsg.UUID, Entries: out, Flags: nbi.flags()}
	if !nbi.eof() { // (at eof, keep the last page for replay until idle eviction)
		debug.Assert(len(out) > 0)
		page.ContinuationToken = out[len(out)-1].Name
	}
	nbi.prev.token, nbi.cursor = token, page.ContinuationToken
	nbi.prev.size, nbi.prev.valid = want, true
	clear(nbi.prev.entries)
	nbi.prev.entries = append(nbi.prev.entries[:0], out...) // caller clears page.Entries
	if nbi.prev.entries == nil {
		nbi.prev.entries = cmn.LsoEntries{} // preserve an empty JSON array on replay
	}
	nbi.prev.bytes = 0
	for _, en := range out {
		nbi.prev.bytes += nbiEntrySize(en)
	}
	return page, nil
}

// next page: merge cached pages; refill targets that have nothing cached
func (c *lsoCtx) nbiPage(want int) (cmn.LsoEntries, error) {
	nbi := c.nbi
	out := make(cmn.LsoEntries, 0, min(want, nbiAutoPage))
	nbi.working = int64(cap(out)) * nbiPtrSize
	defer func() { nbi.working = 0 }()
	for {
		if dry := nbi.dry(); len(dry) > 0 {
			if err := c.nbiRefill(dry); err != nil {
				return nil, err
			}
			continue // (a target may return nothing and be done)
		}
		cut, all := nbi.cut()
		out = nbi.merge(out, want, cut, all)
		if len(out) >= want || all {
			return out, nil
		}
	}
}

// probe unknown streams, then top up while room remains (avoids tiny initial merge cuts)
func (c *lsoCtx) nbiRefill(dry []*nbiTgt) error {
	var warm []*nbiTgt
	for _, t := range dry {
		if t.esize == 0 {
			warm = append(warm, t)
		}
	}
	if err := c.nbiWaves(dry, false /*optional*/); err != nil {
		return err
	}
	pending := warm[:0]
	for _, t := range warm {
		if !t.done {
			pending = append(pending, t)
		}
	}
	return c.nbiWaves(pending, true /*optional*/)
}

// reserve, fill, and release - one wave at a time
func (c *lsoCtx) nbiWaves(dry []*nbiTgt, optional bool) error {
	var (
		nc  = &c.p.nbic
		nbi = c.nbi
	)
	for len(dry) > 0 {
		count, batch, reserved := nc.reserve(nbi, dry, optional)
		if count == 0 {
			return nil
		}
		err := c.fillNBI(dry[:count], batch)
		nc.release(nbi, reserved)
		if err != nil {
			return err
		}
		dry = dry[count:]
	}
	return nil
}

// call one reserved wave of targets in parallel, with explicit per-target PageSize
func (c *lsoCtx) fillNBI(dry []*nbiTgt, batch int64) error {
	var (
		p    = c.p
		wg   = cos.NewClusterWaitGroup(sys.NumCPU(), len(dry)) // (compare w/ bcastNodes)
		errs = cos.NewErrs()
	)
	for _, t := range dry {
		// current address (membership is the same - see lsNBI)
		si := c.smap.GetTarget(t.si.ID())
		if si == nil {
			wg.Wait()
			return cmn.NewErrMembershipChange(lsotag, t.si.StringEx(), c.smap.StringEx())
		}
		msg := *c.lsmsg
		msg.ContinuationToken, msg.PageSize = t.tok, batch
		cargs := allocCargs()
		{
			cargs.si = si
			cargs.req = cmn.HreqArgs{
				Method: http.MethodGet,
				Path:   apc.URLPathBuckets.Join(c.bck.Name),
				Header: c.r.Header,
				Query:  c.bck.NewQuery(),
				Body:   cos.MustMarshal(p.newAmsgActVal(apc.ActList, &msg)),
			}
			cargs.cresv = cresmGeneric[cmn.LsoRes]{}
			cargs.timeout = apc.LongTimeout
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := p.call(cargs, c.smap)
			freeCargs(cargs)
			if res.err != nil {
				if res.details == "" || res.details == dfltDetail {
					res.details = xact.Cname(apc.ActList, c.lsmsg.UUID)
				}
				errs.Add(res.toErr())
			} else {
				t.add(res.v.(*cmn.LsoRes))
			}
			freeCR(res)
		}()
	}
	wg.Wait()
	if errs.Cnt() > 0 {
		return &errs
	}
	return nil
}

///////////
// list-objects machinery specifically for x-tco (aka, TCO) ---------------------------------------------------------------
///////////

type (
	lstcoReg struct {
		a  map[string]*lstcoCtx
		mu sync.Mutex
	}
	lstcoCtx struct {
		hdr http.Header // arg
		p   *proxy
		// arg
		bckFrom *meta.Bck
		bckTo   *meta.Bck
		amsg    *apc.ActMsg // orig
		config  *cmn.Config
		smap    *smapX
		// work
		tsi     *meta.Snode
		xid     string // x-tco
		lsmsg   apc.LsoMsg
		altmsg  apc.ActMsg
		tcomsg  cmn.TCOMsg
		cnt     int
		stopped atomic.Bool
	}
)

func (a *lstcoReg) add(c *lstcoCtx) {
	a.mu.Lock()
	if a.a == nil {
		a.a = make(map[string]*lstcoCtx, 4)
	}
	a.a[c.xid] = c
	a.mu.Unlock()
}

func (a *lstcoReg) del(c *lstcoCtx) {
	a.mu.Lock()
	delete(a.a, c.xid)
	a.mu.Unlock()
}

func (a *lstcoReg) abort(xargs *xact.ArgsMsg) {
	switch {
	case xargs.ID != "":
		if !strings.HasPrefix(xargs.ID, xact.PrefixTcoID) {
			return
		}
		a.mu.Lock()
		if c, ok := a.a[xargs.ID]; ok {
			c.stopped.Store(true)
		}
		a.mu.Unlock()
		nlog.Infoln(xargs.ID, "aborted")
	case xargs.Kind == apc.ActCopyObjects || xargs.Kind == apc.ActETLObjects:
		var ids []string
		a.mu.Lock()
		for uuid, c := range a.a {
			c.stopped.Store(true)
			ids = append(ids, uuid)
		}
		clear(a.a)
		a.mu.Unlock()
		if len(ids) > 0 {
			nlog.Infoln(ids, "aborted")
		}
	}
}

func (c *lstcoCtx) do(ctx context.Context) (string, error) {
	// 1. lsmsg
	c.lsmsg = apc.LsoMsg{
		UUID:     cos.GenUUID(),
		Prefix:   c.tcomsg.TCBMsg.Prefix,
		Props:    apc.GetPropsName,
		PageSize: 0, // i.e., backend.MaxPageSize()
	}
	c.lsmsg.SetFlag(apc.LsNameOnly | apc.LsNoDirs)
	if c.tcomsg.TCBMsg.NonRecurs {
		c.lsmsg.SetFlag(apc.LsNoRecursion)
	}
	c.smap = c.p.owner.smap.get()
	tsi, err := c.smap.HrwTargetTask(c.lsmsg.UUID)
	if err != nil {
		return "", err
	}
	c.tsi = tsi
	c.lsmsg.SID = tsi.ID()

	// 2. ls 1st non-empty page, while the client waits
	// TODO: return xid at once and find the 1st non-empty page in pages()
	var lst *cmn.LsoRes
	lst, err = c.next(true /*newls*/)
	for err == nil && len(lst.Entries) == 0 && c.lsmsg.ContinuationToken != "" {
		if err = ctx.Err(); err != nil {
			break
		}
		lst, err = c.next(false /*newls*/)
	}
	if err != nil {
		return "", err
	}
	if len(lst.Entries) == 0 {
		//
		// TODO: return http.StatusNoContent to indicate exactly that (#6393)
		//
		nlog.Infoln(c.amsg.Action, c.bckFrom.Cname(""), " to ", c.bckTo.Cname("")+": lso counts zero - nothing to do")
		return c.lsmsg.UUID, nil
	}

	// 3. assign txn UUID here, and use it to communicate with x-tco directly across pages (ref050724)
	c.tcomsg.TxnUUID = cos.GenUUID()

	// 4. tcomsg
	c.tcomsg.ToBck = c.bckTo.Clone()
	lr, cnt := &c.tcomsg.ListRange, len(lst.Entries)
	lr.ObjNames = make([]string, 0, cnt)
	for _, en := range lst.Entries {
		if en.IsAnyFlagSet(apc.EntryIsDir) { // always skip virtual dirs
			continue
		}
		lr.ObjNames = append(lr.ObjNames, en.Name)
	}

	// 5. multi-obj action: transform/copy 1st page
	c.altmsg.Value = &c.tcomsg
	c.altmsg.Action = apc.ActCopyObjects
	if c.amsg.Action == apc.ActETLBck {
		c.altmsg.Action = apc.ActETLObjects
	}

	if c.xid, err = c.p.tcobjs(c.bckFrom, c.bckTo, &c.altmsg, &c.tcomsg); err != nil {
		return "", err
	}

	nlog.Infoln("'ls --all' to execute [" + c.amsg.Action + " -> " + c.altmsg.Action + "]")
	s := fmt.Sprintf("%s[%s] %s => %s", c.altmsg.Action, c.xid, c.bckFrom.String(), c.bckTo.String())

	// 6. more pages, if any
	if c.lsmsg.ContinuationToken != "" {
		// Run
		nlog.Infoln("run", s, "...")
		go c.pages(s, cnt)
	} else {
		nlog.Infoln(s, "count", cnt)
	}
	return c.xid, nil
}

func (c *lstcoCtx) page(newls bool) (*cmn.LsoRes, error) {
	lso := &lsoCtx{
		p: c.p, r: &http.Request{Header: c.hdr}, bck: c.bckFrom, lsmsg: &c.lsmsg,
		smap: c.smap, config: c.config, newls: newls,
		lsofcRes: lsofcRes{tsi: c.tsi, listRemote: true, wantOnlyRemote: true},
	}
	return lso.lsObjsR()
}

func (c *lstcoCtx) pages(s string, cnt int) {
	c.cnt = cnt
	c.p.lstcoReg.add(c)

	// pages 2, 3, ...
	var err error
	for !c.stopped.Load() && c.lsmsg.ContinuationToken != "" {
		if cnt, err = c._page(); err != nil {
			break
		}
		c.cnt += cnt
	}
	c.p.lstcoReg.del(c)
	nlog.Infoln(s, "count", c.cnt, "stopped", c.stopped.Load(), "c-token", c.lsmsg.ContinuationToken, "err", err)
}

// next page and its continuation token
// (a remote page may be empty and still carry a continuation token)
func (c *lstcoCtx) next(newls bool) (*cmn.LsoRes, error) {
	prev := c.lsmsg.ContinuationToken
	lst, err := c.page(newls)
	if err != nil {
		return nil, err
	}
	if lst.ContinuationToken != "" && lst.ContinuationToken == prev {
		return nil, fmt.Errorf("%s %s: continuation token %q does not make forward progress",
			lsotag, c.bckFrom.Cname(""), prev)
	}
	c.lsmsg.ContinuationToken = lst.ContinuationToken
	return lst, nil
}

// subsequent pages
func (c *lstcoCtx) _page() (int, error) {
	lst, err := c.next(false /*newls*/)
	if err != nil || len(lst.Entries) == 0 {
		return 0, err
	}

	lr := &c.tcomsg.ListRange
	clear(lr.ObjNames)
	lr.ObjNames = lr.ObjNames[:0]
	lr.ObjNames = cos.ResetSliceCap(lr.ObjNames, apc.MaxPageSizeAIS) // clip cap

	for _, en := range lst.Entries {
		if en.IsAnyFlagSet(apc.EntryIsDir) { // always skip virtual dirs
			continue
		}
		lr.ObjNames = append(lr.ObjNames, en.Name)
	}
	c.altmsg.Name = c.xid
	c.altmsg.Value = &c.tcomsg
	err = c.bcast()
	return len(lr.ObjNames), err
}

// calls t.httpxpost (TODO: slice of names is the only "delta" - optimize)
// POST /v1/xactions/{ProxyToContTCO}
// See also: xact/t2tctrl.go - another intra-cluster client

const (
	proxyToContTCO = "continueTCO" // see also: xact.T2TCtrl
)

func (c *lstcoCtx) bcast() (err error) {
	body := cos.MustMarshal(c.altmsg)
	args := allocBcArgs()
	path := apc.URLPathXactions.Join(proxyToContTCO)
	{
		args.req = cmn.HreqArgs{Method: http.MethodPost, Path: path, Body: body}
		args.to = core.Targets
		args.timeout = cmn.Rom.MaxKeepalive()
	}
	if c.stopped.Load() {
		return
	}
	results := c.p.bcastGroup(args)
	freeBcArgs(args)
	for _, res := range results {
		if err = res.err; err != nil {
			break
		}
	}
	freeBcastRes(results)
	return err
}
