// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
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
		cached   *pgcXact // list via native bucket inventory (owner proxy cache)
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
	var status int
	switch {
	case errors.Is(err, errPgcReplaced):
		status = http.StatusGone
	case cos.IsNotExist(err):
		status = http.StatusNotFound
	}
	switch {
	case c.s3tok != nil:
		s3.WriteErr(c.w, c.r, s3.ErrInfo{Err: err, Status: status})
	case status != 0:
		c.p.writeErr(c.w, c.r, err, status)
	default:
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
			cos.SparseWarn(cmn.Rom.V(5, cos.ModAIS), _ecntID.Inc(), p, apc.ActList, bck.Cname(""),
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
// - [x-list UUID, target] => queued target pages sized by the proxy
// - merge cached pages up to the cut: min(last cached name) across targets that are not done
// - call only the targets that have nothing cached below the cut
// - lifecycle and TODOs: see pagecache.go

////////////
// lsoCtx //
////////////

// next NBI page (owner proxy)
func (c *lsoCtx) lsNBI() (*cmn.LsoRes, error) {
	var (
		p       = c.p
		lsmsg   = c.lsmsg
		token   = lsmsg.ContinuationToken
		cached  = p.pagecache.get(lsmsg.UUID, c.bck.Bucket())
		want    = int(lsmsg.PageSize)
		invName = c.r.Header.Get(apc.HdrInvName)
	)
	if want == 0 {
		want = pgcAutoPage
	}

	cached.mu.Lock()
	defer func() {
		p.pagecache.put(cached, cached.memSize())
		cached.mu.Unlock()
	}()

	// fail queued requests and retries of a terminated listing (before replay)
	if err := p.pagecache.terminated(cached); err != nil {
		return nil, err
	}

	// may have waited on cached.mu: never compare (or reset) against an older Smap
	c.smap = p.owner.smap.get()

	// same listing: same bucket and immutable values (see apc.LsoMsg)
	if !c.bck.Eq(&cached.bck) {
		return nil, fmt.Errorf("%s: listing %q: bucket cannot change between pages (%s vs %s)",
			apc.BadLsoRequest, lsmsg.UUID, c.bck.Cname(""), cached.bck.Cname(""))
	}
	if cached.smap != nil {
		if err := cached.orig.CheckImmutable(lsmsg); err != nil {
			return nil, err
		}
		if invName != cached.invName {
			return nil, fmt.Errorf("%s: listing %q: inventory cannot change between pages", apc.BadLsoRequest, lsmsg.UUID)
		}
	}

	switch {
	case cached.smap == nil:
		if err := p.pagecache.bind(cached, invName, c.bck, p.owner.bmd); err != nil {
			return nil, err
		}
		cached.orig = apc.LsoMsg{UUID: lsmsg.UUID, Prefix: lsmsg.Prefix, Props: lsmsg.Props, Flags: lsmsg.Flags}
		cached.init(c.smap, token)
	case token == cached.prev.token && cached.prev.valid:
		if want == cached.prev.size {
			page := &cmn.LsoRes{UUID: lsmsg.UUID, Entries: slices.Clone(cached.prev.entries), Flags: cached.flags()}
			page.ContinuationToken = cached.cursor
			cached.cnt.pages.Inc()
			cached.cnt.hits.Inc()
			return page, nil
		}
		cached.reset(c.smap, token) // same input token, different page size
	case token != cached.cursor:
		nlog.Warningln(lsotag, lsmsg.UUID, "unexpected continuation token: restarting at", token)
		cached.reset(c.smap, token)
	case cached.smap.CheckSameTargets(&c.smap.Smap, lsotag) != nil:
		nlog.Warningln(lsotag, lsmsg.UUID, "membership change: restarting at", token)
		cached.reset(c.smap, token)
	}
	if len(cached.tgts) == 0 {
		return nil, cmn.NewErrNoNodes(apc.Target, c.smap.CountTargets())
	}

	c.cached = cached
	out, hit, err := c.nbiPage(want)

	// discard late refill results and partial output of a terminated listing
	if cause := p.pagecache.terminated(cached); cause != nil {
		cached.cnt.discarded.Add(int64(len(out)))
		return nil, cause
	}
	if err != nil {
		cached.cnt.discarded.Add(int64(len(out)))
		cached.reset(c.smap, token) // queued requests must not inherit partially consumed output
		return nil, err
	}

	page := &cmn.LsoRes{UUID: lsmsg.UUID, Entries: out, Flags: cached.flags()}
	if !cached.eof() { // at eof, retain the last reply under the normal cache eviction policy
		debug.Assert(len(out) > 0)
		page.ContinuationToken = out[len(out)-1].Name
	}
	cached.prev.token, cached.cursor = token, page.ContinuationToken
	cached.prev.size, cached.prev.valid = want, true
	clear(cached.prev.entries)
	cached.prev.entries = append(cached.prev.entries[:0], out...) // caller clears page.Entries
	if cached.prev.entries == nil {
		cached.prev.entries = cmn.LsoEntries{} // preserve an empty JSON array on replay
	}
	cached.prev.bytes = 0
	for _, en := range out {
		cached.prev.bytes += pgcEntrySize(en)
	}
	cached.cnt.pages.Inc()
	if hit {
		cached.cnt.hits.Inc()
	}
	return page, nil
}

// next page: merge cached pages; refill targets that have nothing cached
// on refill failure, return partial output for discard accounting
// hit when no target was called
func (c *lsoCtx) nbiPage(want int) (cmn.LsoEntries, bool, error) {
	cached := c.cached
	out := make(cmn.LsoEntries, 0, min(want, pgcAutoPage))
	cached.working = int64(cap(out)) * pgcPtrSize
	defer func() { cached.working = 0 }()
	hit := true
	for {
		if exhausted := cached.exhausted(); len(exhausted) > 0 {
			hit = false
			if err := c.nbiRefill(exhausted); err != nil {
				return out, false, err
			}
			continue // (a target may return nothing and be done)
		}
		cut, all := cached.cut()
		out = cached.merge(out, want, cut, all)
		if len(out) >= want || all {
			return out, hit, nil
		}
	}
}

// refill exhausted targets; after a probe, optionally refill again to avoid tiny initial merge cuts
func (c *lsoCtx) nbiRefill(exhausted []*pgcT) error {
	var probeTgts []*pgcT
	for _, t := range exhausted {
		if t.esize == 0 {
			probeTgts = append(probeTgts, t)
		}
	}
	if err := c.nbiRefillBatches(exhausted, false /*optional*/); err != nil {
		return err
	}
	pending := probeTgts[:0]
	for _, t := range probeTgts {
		if !t.done {
			pending = append(pending, t)
		}
	}
	return c.nbiRefillBatches(pending, true /*optional*/)
}

// reserve, fill, and release one batch of target requests at a time
func (c *lsoCtx) nbiRefillBatches(tgts []*pgcT, optional bool) error {
	var (
		pgc    = &c.p.pagecache
		cached = c.cached
	)
	for len(tgts) > 0 {
		count, pageSize, reserved, err := pgc.reserve(cached, tgts, optional)
		if err != nil || count == 0 {
			return err
		}
		err = c.fillNBI(tgts[:count], pageSize)
		pgc.release(cached, reserved)
		if err != nil {
			return err
		}
		tgts = tgts[count:]
	}
	return nil
}

// call the selected targets in parallel, with explicit per-target PageSize
func (c *lsoCtx) fillNBI(tgts []*pgcT, pageSize int64) error {
	var (
		p    = c.p
		wg   = cos.NewClusterWaitGroup(sys.NumCPU(), len(tgts)) // (compare w/ bcastNodes)
		errs = cos.NewErrs()
	)
	for _, t := range tgts {
		// current address (membership is the same - see lsNBI)
		si := c.smap.GetTarget(t.si.ID())
		if si == nil {
			wg.Wait()
			return cmn.NewErrMembershipChange(lsotag, t.si.StringEx(), c.smap.StringEx())
		}
		msg := *c.lsmsg
		msg.ContinuationToken, msg.PageSize = t.tok, pageSize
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
		c.cached.cnt.tcalls.Inc()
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
