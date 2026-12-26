// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/xact"

	jsoniter "github.com/json-iterator/go"
)

// context structure to gather all (or most) of the relevant state in one place
// (compare with txnSrv)
type txnCln struct {
	p        *proxy
	smap     *smapX
	msg      *actMsgExt
	uuid     string
	path     string
	req      cmn.HreqArgs
	selected meta.Nodes
	timeout  struct {
		netw time.Duration
		host time.Duration
	}
}

////////////
// txnCln //
////////////

func (c *txnCln) init(msg *apc.ActMsg, bck *meta.Bck, uuid string, waitmsync bool) {
	config := cmn.GCO.Get()
	c.uuid = uuid
	if uuid == "" {
		c.uuid = cos.GenUUID()
	}
	c.smap = c.p.owner.smap.get()

	query := make(url.Values, 3)
	if bck == nil {
		c.path = apc.URLPathTxn.S
	} else {
		c.path = apc.URLPathTxn.Join(bck.Name)
		query = bck.AddToQuery(query)
	}

	c.timeout.netw = 2 * config.Timeout.MaxKeepalive.D()
	c.timeout.host = config.Timeout.MaxHostBusy.D()
	if !waitmsync { // when commit does not block behind metasync
		query.Set(apc.QparamNetwTimeout, unixNano2S(int64(c.timeout.netw)))
	}
	query.Set(apc.QparamHostTimeout, unixNano2S(int64(c.timeout.host)))

	c.msg = c.p.newAmsg(msg, nil, c.uuid)
	body := cos.MustMarshal(c.msg)
	c.req = cmn.HreqArgs{Method: http.MethodPost, Query: query, Body: body}
}

func (c *txnCln) begin(what fmt.Stringer) (err error) {
	results := c.bcast(apc.Begin2PC, c.timeout.netw)
	for _, res := range results {
		if res.err != nil {
			err = res.toErr()
			c.bcastAbort(what, err)
			break
		}
	}
	freeBcastRes(results)
	return err
}

// beginValidateXid: begin phase with xid validation
// For xactions using genBEID (like archive, TCO), all targets must return the same xid.
// If xids differ, abort with ErrBusy.
func (c *txnCln) beginValidateXid(what fmt.Stringer) (xid string, err error) {
	results := c.bcast(apc.Begin2PC, c.timeout.netw)
	for _, res := range results {
		if res.err != nil {
			err = res.toErr()
			c.bcastAbort(what, err)
			freeBcastRes(results)
			return "", err
		}
		resID := res.header.Get(apc.HdrXactionID)
		if xid == "" {
			xid = resID
		} else if xid != resID {
			// Different targets generated different xids
			err = cmn.NewErrBusy("xaction", what.String(), "xid mismatch: "+xid+" vs "+resID+" (from "+res.si.StringEx()+")")
			c.bcastAbort(what, err)
			freeBcastRes(results)
			return "", err
		}
	}
	freeBcastRes(results)
	return xid, nil
}

// returns cluster-wide (global) xaction UUID or - for assorted multi-object (list|range) xactions
// that can be run concurrently - comma-separated list of UUIDs
func (c *txnCln) commit(what fmt.Stringer, timeout time.Duration) (xid string, all []string, err error) {
	same4all := true
	results := c.bcast(apc.Commit2PC, timeout)

	for _, res := range results {
		if res.err != nil {
			err = res.toErr()
			nlog.Errorf("Failed to commit %q %s: %v %s", c.msg.Action, what, err, c.msg)
			xid = ""
			break
		}
		resID := res.header.Get(apc.HdrXactionID)
		if same4all {
			if xid == "" {
				xid = resID
			} else if xid != resID {
				all = append(all, xid, resID)
				xid, same4all = "", false
			}
		} else if !slices.Contains(all, resID) {
			all = append(all, resID)
		}
	}

	freeBcastRes(results)
	sort.Strings(all)

	return xid, all, err
}

func (c *txnCln) cmtTout(waitmsync bool) time.Duration {
	if waitmsync {
		return c.timeout.host + c.timeout.netw
	}
	return c.timeout.netw
}

func (c *txnCln) bcast(phase string, timeout time.Duration) (results sliceResults) {
	// c.path is absolute (starts with /v1)
	c.req.Path = cos.JoinWP(c.path, phase)
	if phase != apc.Abort2PC {
		now := time.Now()
		c.req.Query.Set(apc.QparamUnixTime, unixNano2S(now.UnixNano()))
	}

	args := allocBcArgs()
	defer freeBcArgs(args)

	args.req = c.req
	args.smap = c.smap
	args.timeout = timeout
	args.to = core.Targets // the (0) default
	if args.selected = c.selected; args.selected == nil {
		results = c.p.bcastGroup(args)
	} else {
		args.network = cmn.NetIntraControl
		results = c.p.bcastSelected(args) // e.g. usage: promote => specific target
	}
	return
}

func (c *txnCln) bcastAbort(what fmt.Stringer, err error) {
	var (
		e *cmn.ErrBucketAlreadyExists
		s = fmt.Sprintf("Abort %q %s: %v %s", c.msg.Action, what, err, c.msg)
	)
	if cmn.IsErrBucketAlreadyExists(err) || errors.As(err, &e) {
		nlog.Warningln(s)
	} else {
		nlog.Errorln(s)
	}
	results := c.bcast(apc.Abort2PC, 0)
	freeBcastRes(results)
}

func (c *txnCln) createDstBck(bckFrom, bckTo *meta.Bck, msg *apc.ActMsg, waitmsync bool) (existsTo bool, _ error) {
	p := c.p
	ctx := &bmdModifier{
		pre:      p.bmodCpProps,
		final:    p.bmodSync,
		msg:      msg,
		txnID:    c.uuid,
		bcks:     []*meta.Bck{bckFrom, bckTo},
		wait:     waitmsync,
		lockSmap: true, // bmodCpProps may inherit defaults after reloading the source
	}
	bmd, err := p.modifyBMD(ctx)
	if err != nil {
		c.bcastAbort(bckFrom, err)
		return false, err
	}
	c.msg.BMDVersion = bmd.version()
	if !ctx.terminate {
		debug.Assert(!existsTo)
		c.req.Query.Set(apc.QparamWaitMetasync, "true")
	} else {
		existsTo = true // creation race (unlikely)
	}
	return existsTo, nil
}

///////////////////////////////////////////////////////////////////////////////////////////
// cp transactions (the proxy part)
//
// A typical control-plane transaction will execute, with minor variations, the same
// 6 (plus/minus) steps as shown below:
// - notice a certain symmetry between the client and the server sides whetreby
//   the control flow looks as follows:
//   	txnCln =>
//   		(POST to /v1/txn) =>
//   			switch msg.Action =>
//   				txnSrv =>
//   					concrete transaction, etc.
///////////////////////////////////////////////////////////////////////////////////////////

// create-bucket: { check non-existence -- begin -- create locally -- metasync -- commit }
func (p *proxy) createBucket(msg *apc.ActMsg, bck *meta.Bck, remoteHdr http.Header, skipLookup ...bool) error {
	var (
		bprops  *cmn.Bprops
		backend = bck.Backend()
	)
	if bck.Props != nil {
		bprops = bck.Props
	}

	// validate & assign bprops
	switch {
	case remoteHdr != nil: // remote exists
		bargs := bckPropsArgs{bck: bck, hdr: remoteHdr}
		remoteProps := bargs.inheritMerge()
		if bprops == nil {
			bprops = remoteProps
		} else {
			// backend versioning always takes precedence
			bprops.Versioning.Enabled = remoteProps.Versioning.Enabled
		}
		if bck.IsRemoteAIS() {
			// remais alias => uuid
			bck.Ns.UUID = remoteHdr.Get(apc.HdrRemAisUUID)
			debug.AssertFunc(func() bool { return cos.IsValidUUID(bck.Ns.UUID) })
			debug.Assert(bck.Ns.UUID != "remais", "cannot have remote AIS alias in BMD") // TODO: remove
		}
	case backend != nil: // remote backend exists
		if bprops == nil {
			bargs := bckPropsArgs{bck: bck}
			bprops = bargs.inheritMerge()
		}
		bmd := p.owner.bmd.get()
		cloudProps, present := bmd.Get(backend)
		debug.Assert(present)
		bprops.Versioning.Enabled = cloudProps.Versioning.Enabled // always takes precedence
	case bck.IsCloud():
		debug.AssertFunc(func() bool { return len(skipLookup) > 0 && skipLookup[0] })
		fallthrough
	default:
		// three distinct cases here:
		// ais:// buckets
		// ais://@remais/bucket
		// s3://, gs://, etc. with --skip-lookup
		if bprops == nil {
			bargs := bckPropsArgs{bck: bck}
			bprops = bargs.inheritMerge()
		}
	}

	return p._createBucketWithProps(msg, bck, bprops)
}

func (p *proxy) _createBucketWithProps(msg *apc.ActMsg, bck *meta.Bck, bprops *cmn.Bprops) error {
	var (
		nlp = newBckNLP(bck)
		bmd = p.owner.bmd.get()
	)

	// 1. try add
	nlp.Lock()
	defer nlp.Unlock()
	if _, present := bmd.Get(bck); present {
		return cmn.NewErrBckAlreadyExists(bck.Bucket())
	}

	if bprops.EC.Enabled && cmn.Rom.EcStreams() > 0 {
		if err := p.ec.on(p, p.ec.timeout()); err != nil {
			return err
		}
	}

	// 2. begin
	var (
		waitmsync = true // commit blocks behind metasync
		c         = &txnCln{p: p}
	)
	c.init(msg, bck, "" /*uuid*/, waitmsync)
	if err := c.begin(bck); err != nil {
		return err
	}

	// 3. update BMD locally & metasync updated BMD
	ctx := &bmdModifier{
		pre:      p.bmodCreate,
		final:    p.bmodSync,
		wait:     waitmsync,
		msg:      &c.msg.ActMsg,
		txnID:    c.uuid,
		bcks:     []*meta.Bck{bck},
		setProps: bprops,
		lockSmap: lockSmapForBprops(nil, bprops),
	}
	if _, err := p.modifyBMD(ctx); err != nil {
		c.bcastAbort(bck, err)
		return err
	}

	// 4. commit
	_, _, err := c.commit(bck, c.cmtTout(waitmsync))
	if err != nil {
		p.undoCreateBucket(msg, bck)
	}
	return err
}

// on create, check placement and on-demand RL against current members, including inherited props
func (p *proxy) bmodCreate(ctx *bmdModifier, clone *bucketMD) (err error) {
	bck := ctx.bcks[0]
	if _, err := p.checkBpropsVer(nil, ctx.setProps, p.owner.smap.get(), ctx.msg.Action); err != nil {
		return err
	}
	added := clone.add(bck, ctx.setProps)
	if !added {
		err = cmn.NewErrBckAlreadyExists(bck.Bucket())
	}
	return
}

// remove the bucket on destroy or when rolling back a failed create
func bmodRm(ctx *bmdModifier, clone *bucketMD) error {
	bck := ctx.bcks[0]
	if _, present := clone.Get(bck); !present {
		return cmn.NewErrAisBckNotFound(bck.Bucket())
	}
	deleted := clone.del(bck)
	cos.Assert(deleted)
	return nil
}

// make-n-copies: { confirm existence -- begin -- update locally -- metasync -- commit }
func (p *proxy) makeNCopies(msg *apc.ActMsg, bck *meta.Bck) (string, error) {
	copies, err := _parseNCopies(msg.Value)
	if err != nil {
		return "", err
	}

	// 1. confirm existence
	if _, present := p.owner.bmd.get().Get(bck); !present {
		return "", cmn.NewErrAisBckNotFound(bck.Bucket())
	}

	// 2. begin
	var (
		waitmsync = true
		c         = &txnCln{p: p}
	)
	c.init(msg, bck, "" /*uuid*/, waitmsync)
	if err := c.begin(bck); err != nil {
		return "", err
	}

	// 3. update BMD locally & metasync updated BMD
	mirrorEnabled := copies > 1
	updateProps := &cmn.BpropsToSet{
		Mirror: &cmn.MirrorConfToSet{
			Enabled: &mirrorEnabled,
			Copies:  &copies,
		},
	}
	ctx := &bmdModifier{
		pre:           bmodMirror,
		final:         p.bmodSync,
		wait:          waitmsync,
		msg:           &c.msg.ActMsg,
		txnID:         c.uuid,
		propsToUpdate: updateProps,
		bcks:          []*meta.Bck{bck},
	}
	bmd, errM := p.modifyBMD(ctx)
	if errM != nil {
		c.bcastAbort(bck, errM)
		return "", errM
	}
	c.msg.BMDVersion = bmd.version()

	// 4. IC
	nl := xact.NewXactNL(c.uuid, msg.Action, &c.smap.Smap, nil, bck.Bucket())
	nl.SetOwner(equalIC)
	p.ic.registerEqual(regIC{nl: nl, smap: c.smap, query: c.req.Query})

	// 5. commit
	xid, _, errCommit := c.commit(bck, c.cmtTout(waitmsync))
	debug.Assertf(xid == "" || xid == c.uuid, "committed %q vs generated %q", xid, c.uuid)
	if errCommit != nil {
		c.bcastAbort(bck, errCommit) // cleanup
		p.undoUpdateCopies(msg, bck, ctx.revertProps)
		return "", errCommit
	}

	return xid, nil
}

// save the previous mirror settings in case make-n-copies fails to commit
func bmodMirror(ctx *bmdModifier, clone *bucketMD) error {
	var (
		bck             = ctx.bcks[0]
		bprops, present = clone.Get(bck) // TODO: Bucket could be deleted during begin.
	)
	debug.Assert(present)
	nprops := bprops.Clone()
	nprops.Apply(ctx.propsToUpdate)
	ctx.revertProps = &cmn.BpropsToSet{
		Mirror: &cmn.MirrorConfToSet{
			Copies:  &bprops.Mirror.Copies,
			Enabled: &bprops.Mirror.Enabled,
		},
	}
	clone.set(bck, nprops)
	return nil
}

// set-bucket-props: { confirm existence -- begin -- apply props -- metasync -- commit }
func (p *proxy) setBprops(msg *apc.ActMsg, bck *meta.Bck, nprops *cmn.Bprops) (string /*xid*/, error) {
	// 1. confirm existence
	bprops, present := p.owner.bmd.get().Get(bck)
	if !present {
		return "", cmn.NewErrAisBckNotFound(bck.Bucket())
	}
	bck.Props = bprops

	if nprops.EC.Enabled && cmn.Rom.EcStreams() > 0 {
		if err := p.ec.on(p, p.ec.timeout()); err != nil {
			return "", err
		}
	}

	// 2. begin
	switch msg.Action {
	case apc.ActSetBprops:
		// do nothing here (caller's responsible for validation)
	case apc.ActResetBprops:
		bargs := bckPropsArgs{bck: bck}
		if bck.IsRemote() {
			if backend := bck.Backend(); backend != nil {
				err := fmt.Errorf("%q has backend %q (hint: detach prior to resetting the props)",
					bck, backend)
				return "", err
			}
			remoteBckProps, _, err := p.headRemoteBck(bck.Bucket(), nil)
			if err != nil {
				return "", err
			}
			bargs.hdr = remoteBckProps
		}
		nprops = bargs.inheritMerge()
		nprops.OnDiskFormat = bprops.OnDiskFormat
	default:
		return "", fmt.Errorf(fmtErrInvaldAction, msg.Action, []string{apc.ActSetBprops, apc.ActResetBprops})
	}

	// serialize with weight updates and membership operations
	if _uniformPlacement(bprops) != _uniformPlacement(nprops) {
		if err := p.beginMembership(msg.Action); err != nil {
			return "", err
		}
		defer p.endMembership()
	}
	smap := p.owner.smap.get()
	replace, err := p.checkBckPlacement(bck, nprops, smap, msg.Action)
	if err != nil {
		return "", err
	}
	var (
		gfnCtx    *smapModifier
		published bool
	)
	if replace {
		gfnCtx = &smapModifier{smap: smap}
		if err := p.notifyEarlyGFN(gfnCtx, smap, "", nil); err != nil {
			return "", err
		}
		defer func() {
			if !published {
				p.stopEarlyGFN(gfnCtx, "")
			}
		}()
	}
	// msg{propsToUpdate} => nmsg{nprops} and prep context(nmsg)
	nmsg := *msg
	nmsg.Value = nprops
	var (
		waitmsync = true
		c         = &txnCln{p: p}
	)
	c.init(&nmsg, bck, "" /*uuid*/, waitmsync)
	if err := c.begin(bck); err != nil {
		return "", err
	}

	// 3. update BMD locally & metasync updated BMD
	ctx := &bmdModifier{
		pre:      p.bmodSetProps,
		final:    p.bmodSync,
		wait:     waitmsync,
		msg:      msg,
		txnID:    c.uuid,
		setProps: nprops,
		bcks:     []*meta.Bck{bck},
		lockSmap: lockSmapForBprops(bprops, nprops),
	}
	bmd, err := p.modifyBMD(ctx)
	if err != nil {
		c.bcastAbort(bck, err)
		return "", err
	}
	c.msg.BMDVersion = bmd.version()
	published = true

	// 4. if remirror|re-EC|rechunk|TBD-storage-svc
	// A single bucket-props update can start at most one layout xaction.
	debug.Assert(!ctx.needReMirror || !ctx.needReEC)     // not both re-mirror and re-EC
	debug.Assert(!ctx.needReMirror || !ctx.needReChunks) // not both re-mirror and rechunk
	debug.Assert(!ctx.needReEC || !ctx.needReChunks)     // not both re-EC and rechunk

	// setting up IC listening prior to committing (and confirming xid) here and elsewhere
	if ctx.needReMirror || ctx.needReEC || ctx.needReChunks {
		action := apc.ActMakeNCopies
		if ctx.needReEC {
			action = apc.ActECEncode
		}
		if ctx.needReChunks {
			action = apc.ActRechunk
		}
		nl := xact.NewXactNL(c.uuid, action, &c.smap.Smap, nil, bck.Bucket())
		nl.SetOwner(equalIC)
		p.ic.registerEqual(regIC{nl: nl, smap: c.smap, query: c.req.Query})
	}

	// 5. commit
	xid, _, rerr := c.commit(bck, c.cmtTout(waitmsync))
	if rerr != nil {
		c.bcastAbort(bck, rerr) // cleanup
	}
	if ctx.rmdCtx != nil {
		// RMD is already in flight - not aborting rebalance
		xid = ctx.rmdCtx.rebID
		if rerr != nil {
			rerr = fmt.Errorf("%w (placement rebalance %s)", rerr, xid)
		}
	}
	return xid, rerr
}

// on set/reset bucket props, determine which layout xaction to start
// recheck placement and on-demand RL before saving the BMD as nodes may have joined since begin
func (p *proxy) bmodSetProps(ctx *bmdModifier, clone *bucketMD) (err error) {
	var (
		targetCnt       int
		bck             = ctx.bcks[0]
		bprops, present = clone.Get(bck)
	)
	debug.Assert(present)

	// membership serialization and early GFN were decided before begin
	if _uniformPlacement(bck.Props) != _uniformPlacement(bprops) {
		err := fmt.Errorf("%s: placement changed during %s, retry", bck, ctx.msg.Action)
		return cmn.NewErrHTTP(nil, err, http.StatusConflict)
	}
	bck.Props = bprops
	ctx.needReMirror = _reMirror(bprops, ctx.setProps)
	smap := p.owner.smap.get()
	targetCnt, ctx.needReEC = _reEC(bprops, ctx.setProps, bck, smap)
	ctx.needReChunks = ctx.setProps.Chunks.NeedsRechunk(&bprops.Chunks)
	replace, err := p.checkBckPlacement(bck, ctx.setProps, smap, ctx.msg.Action)
	if err != nil {
		return err
	}

	switch {
	case ctx.needReMirror && (ctx.needReEC || ctx.needReChunks || replace),
		ctx.needReEC && (ctx.needReChunks || replace), ctx.needReChunks && replace:
		return fmt.Errorf("%s: a single properties update cannot start multiple layout xactions", bck.Cname(""))
	}
	// TODO: reset may inherit cluster EC defaults that require more targets than we have
	// - validate the resulting props in setBprops prior to begin
	debug.AssertFunc(func() bool { return !ctx.needReEC || ctx.setProps.Validate(targetCnt) == nil })
	clone.set(bck, ctx.setProps)

	if replace {
		// Reserve and persist the rebalance generation before committing BMD.
		// The final callback installs the listener and distributes both together.
		rmdCtx := &rmdModifier{
			pre: func(_ *rmdModifier, rmd *rebMD) {
				rmd.inc()
				rmd.PlacementBMDVersion = clone.version()
			},
			p: p, limited: true, bck: bck.Bucket(),
			smapCtx: &smapModifier{smap: smap, msg: ctx.msg},
		}
		if _, err := p.owner.rmd.modify(rmdCtx); err != nil {
			return fmt.Errorf("failed to persist rebalance metadata (bucket properties unchanged): %w", err)
		}
		ctx.rmdCtx = rmdCtx
	}
	return nil
}

// rename-bucket: { confirm existence -- begin -- RebID -- metasync -- commit -- wait for rebalance and unlock }
func (p *proxy) renameBucket(bckFrom, bckTo *meta.Bck, msg *apc.ActMsg) (xid string, err error) {
	// 1. confirm existence & non-existence
	bmd := p.owner.bmd.get()
	if _, present := bmd.Get(bckFrom); !present {
		return "", cmn.NewErrAisBckNotFound(bckFrom.Bucket())
	}
	if _, present := bmd.Get(bckTo); present {
		return "", cmn.NewErrBckAlreadyExists(bckTo.Bucket())
	}

	// 2. begin
	var (
		waitmsync = true
		c         = &txnCln{p: p}
	)
	c.init(msg, bckFrom, "" /*uuid*/, waitmsync)
	_ = bckTo.AddUnameToQuery(c.req.Query, apc.QparamBckTo)
	if err := c.begin(bckFrom); err != nil {
		return "", err
	}

	// 3. update BMD locally & metasync this (updated) BMD
	bmdCtx := &bmdModifier{
		pre:          bmodMv,
		final:        p.bmodSync,
		msg:          msg,
		txnID:        c.uuid,
		bcks:         []*meta.Bck{bckFrom, bckTo},
		wait:         waitmsync,
		singleTarget: c.smap.CountActiveTs() == 1,
	}
	bmd, err = p.modifyBMD(bmdCtx)
	if err != nil {
		c.bcastAbort(bckFrom, err)
		return "", err
	}
	c.msg.BMDVersion = bmd.version()

	// 4. IC
	nl := xact.NewXactNL(c.uuid, c.msg.Action, &c.smap.Smap, nil, bckFrom.Bucket(), bckTo.Bucket())
	nl.SetOwner(equalIC)
	// add success/abort cleanup via notifications
	r := &_brenameFinalizer{p, bckTo}
	nl.F = r.cb
	p.ic.registerEqual(regIC{nl: nl, smap: c.smap, query: c.req.Query})

	// 5. commit
	c.req.Body = cos.MustMarshal(c.msg)
	xid, _, err = c.commit(bckFrom, c.cmtTout(waitmsync))
	debug.Assertf(xid == "" || xid == c.uuid, "committed %q vs generated %q", xid, c.uuid)
	if err != nil {
		c.bcastAbort(bckFrom, err) // cleanup txn
		return "", err
	}

	return xid, nil
}

// on rename, keep the source marked until the renaming xaction calls back (see bmodPostMv)
func bmodMv(ctx *bmdModifier, clone *bucketMD) error {
	var (
		bckFrom, bckTo  = ctx.bcks[0], ctx.bcks[1]
		bprops, present = clone.Get(bckFrom)
	)
	debug.Assert(present)
	bckFrom.Props = bprops.Clone()
	bckTo.Props = bprops.Clone()
	added := clone.add(bckTo, bckTo.Props)
	debug.Assert(added)
	bckFrom.Props.Renamed = apc.ActMoveBck // NOTE: state until `BMDVersionFixup` by renaming xaction
	clone.set(bckFrom, bckFrom.Props)
	return nil
}

// transform (or simply copy) bucket to another bucket
// { confirm existence -- begin -- conditional metasync -- start waiting for operation done -- commit }
func (p *proxy) tcb(bckFrom, bckTo *meta.Bck, msg *apc.ActMsg, dryRun bool) (string, error) {
	// 1. confirm existence
	bmd := p.owner.bmd.get()
	if _, existsFrom := bmd.Get(bckFrom); !existsFrom {
		return "", cmn.NewErrAisBckNotFound(bckFrom.Bucket())
	}
	_, existsTo := bmd.Get(bckTo)
	debug.AssertFunc(func() bool { return existsTo || bckTo.IsAIS() })

	// 2. begin
	var (
		waitmsync = !dryRun && !existsTo
		c         = &txnCln{p: p}
	)
	c.init(msg, bckFrom, "" /*uuid*/, waitmsync)
	_ = bckTo.AddUnameToQuery(c.req.Query, apc.QparamBckTo)
	err := c.begin(bckFrom)
	if err != nil {
		return "", err
	}

	// 3. create dst bucket if doesn't exist - clone bckFrom props
	if !dryRun && !existsTo {
		existsTo, err = c.createDstBck(bckFrom, bckTo, msg, waitmsync)
		if err != nil {
			return "", err
		}
	}

	// 4. IC
	nl := xact.NewXactNL(c.uuid, msg.Action, &c.smap.Smap, nil, bckFrom.Bucket(), bckTo.Bucket())
	nl.SetOwner(equalIC)

	// add abort-triggered cleanup via notifications
	// (also, note immediate cleanup below on failure to commit)
	r := &_tcbfin{p, bckTo, existsTo}
	nl.F = r.cb
	p.ic.registerEqual(regIC{nl: nl, smap: c.smap, query: c.req.Query})

	// 5. commit
	xid, _, errV := c.commit(bckFrom, c.cmtTout(waitmsync))
	debug.Assertf(xid == "" || xid == c.uuid, "committed %q vs generated %q", xid, c.uuid)
	if errV != nil {
		c.bcastAbort(bckFrom, errV) // cleanup txn
		if !existsTo {
			_ = p.destroyBucket(&apc.ActMsg{Action: apc.ActDestroyBck}, bckTo) // rm the one that we have just created
		}
	}
	return xid, errV
}

// transform or copy a list or a range of objects
func (p *proxy) tcobjs(bckFrom, bckTo *meta.Bck, msg *apc.ActMsg, tcomsg *cmn.TCOMsg) (string, error) {
	// 1. prep
	var (
		_, existsTo = p.owner.bmd.get().Get(bckTo) // cleanup on fail: destroy if created
		waitmsync   = !tcomsg.TCBMsg.DryRun && !existsTo
	)
	c := &txnCln{p: p}
	c.init(msg, bckFrom, tcomsg.TxnUUID /*ref050724*/, waitmsync)

	_ = bckTo.AddUnameToQuery(c.req.Query, apc.QparamBckTo)

	// 2. begin with xid validation (TCO uses genBEID - need to ensure all targets agree)
	_, err := c.beginValidateXid(bckFrom)
	if err != nil {
		return "", err
	}

	// 3. create dst bucket if doesn't exist - clone bckFrom props
	if !tcomsg.TCBMsg.DryRun && !existsTo {
		existsTo, err = c.createDstBck(bckFrom, bckTo, msg, waitmsync)
		if err != nil {
			return "", err
		}
	}

	// 4. commit - that is, execute xtco.Do(msg)
	xid, all, errV := c.commit(bckFrom, c.cmtTout(waitmsync))
	if errV != nil {
		if !existsTo {
			// rm the one that we just created
			_ = p.destroyBucket(&apc.ActMsg{Action: apc.ActDestroyBck}, bckTo)
		}
		return "", errV
	}

	if xid == "" {
		// return comma-separated x-tco IDs
		// see x-tco for related: p.genBEID
		xid = strings.Join(all, xact.SepaID)
	}
	return xid, nil
}

func parseECConf(value any) (*cmn.ECConfToSet, error) {
	switch v := value.(type) {
	case string:
		conf := &cmn.ECConfToSet{}
		err := jsoniter.Unmarshal([]byte(v), conf)
		return conf, err
	case []byte:
		conf := &cmn.ECConfToSet{}
		err := jsoniter.Unmarshal(v, conf)
		return conf, err
	default:
		debug.Assert(false, v)
		return nil, errors.New("invalid ec-encode request")
	}
}

// ec-encode: { confirm existence -- begin -- update locally -- metasync -- commit }
func (p *proxy) ecEncode(bck *meta.Bck, msg *apc.ActMsg) (string, error) {
	nlp := newBckNLP(bck)
	confToSet, errV := parseECConf(msg.Value)
	if errV != nil {
		return "", errV
	}
	if confToSet.DataSlices == nil {
		return "", errors.New("missing number of data slices")
	}
	if confToSet.ParitySlices == nil {
		return "", errors.New("missing number of parity slices")
	}

	if !nlp.TryLock(cmn.Rom.CplaneOperation() / 2) {
		return "", cmn.NewErrBusy("bucket", bck.Cname(""))
	}
	defer nlp.Unlock()

	// 1. confirm existence
	props, present := p.owner.bmd.get().Get(bck)
	if !present {
		return "", cmn.NewErrAisBckNotFound(bck.Bucket())
	}

	// 1.5. validate ec config
	if err := p.validateECConf(bck, confToSet, &props.EC); err != nil {
		return "", err
	}

	// 2. begin
	var (
		waitmsync = true
		c         = &txnCln{p: p}
	)
	c.init(msg, bck, "" /*uuid*/, waitmsync)
	if err := c.begin(bck); err != nil {
		return "", err
	}

	// 3. update BMD locally & metasync updated BMD
	ctx := &bmdModifier{
		pre:           bmodUpdateProps,
		final:         p.bmodSync,
		bcks:          []*meta.Bck{bck},
		wait:          waitmsync,
		msg:           &c.msg.ActMsg,
		txnID:         c.uuid,
		propsToUpdate: &cmn.BpropsToSet{EC: confToSet},
	}
	bmd, errM := p.modifyBMD(ctx)
	if errM != nil {
		c.bcastAbort(bck, errM)
		return "", errM
	}
	c.msg.BMDVersion = bmd.version()

	// 5. IC
	nl := xact.NewXactNL(c.uuid, msg.Action, &c.smap.Smap, nil, bck.Bucket())
	nl.SetOwner(equalIC)
	p.ic.registerEqual(regIC{nl: nl, smap: c.smap, query: c.req.Query})

	// 6. commit
	xid, _, err := c.commit(bck, c.cmtTout(waitmsync))
	debug.Assertf(xid == "" || xid == c.uuid, "committed %q vs generated %q", xid, c.uuid)
	if err != nil {
		c.bcastAbort(bck, err) // cleanup txn
		return "", err
	}

	return xid, nil
}

func (p *proxy) validateECConf(bck *meta.Bck, confToSet *cmn.ECConfToSet, currConf *cmn.ECConf) error {
	newConf := *currConf
	newConf.Enabled = true
	newConf.DataSlices = *confToSet.DataSlices
	newConf.ParitySlices = *confToSet.ParitySlices
	if confToSet.ObjSizeLimit != nil {
		newConf.ObjSizeLimit = *confToSet.ObjSizeLimit
	}

	if currConf.Enabled {
		err := fmt.Errorf("%s: EC is already enabled on the bucket %s", p, bck.Cname(""))
		if newConf.DataSlices != currConf.DataSlices || newConf.ParitySlices != currConf.ParitySlices {
			// Changing data or parity slice count on the fly is unsupported
			return err
		}
		nlog.Warningf("%v: old %+v, new %+v", err, currConf, newConf)
	}

	smap := p.owner.smap.get()
	numTs := smap.CountActiveTs()
	return newConf.ValidateAsProps(numTs)
}

// update EC settings for ec-encode or restore mirror settings after a failed make-n-copies
func bmodUpdateProps(ctx *bmdModifier, clone *bucketMD) error {
	var (
		bck             = ctx.bcks[0]
		bprops, present = clone.Get(bck) // TODO: Bucket could be deleted during begin.
	)
	if !present {
		ctx.terminate = true
		return nil
	}
	nprops := bprops.Clone()
	nprops.Apply(ctx.propsToUpdate)
	clone.set(bck, nprops)
	return nil
}

// NOTE: returning a single global UUID (validated in begin phase)
func (p *proxy) createArchMultiObj(bckFrom, bckTo *meta.Bck, msg *apc.ActMsg) (xid string, err error) {
	var (
		all []string // all xaction UUIDs
		c   = &txnCln{p: p}
	)
	c.init(msg, bckFrom, "" /*uuid*/, false /*waitmsync*/)
	_ = bckTo.AddUnameToQuery(c.req.Query, apc.QparamBckTo)

	// begin
	// incl. xid validation (archive uses genBEID - need to ensure all targets agree)
	if xid, err = c.beginValidateXid(bckFrom); err != nil {
		return
	}

	// commit
	xid, all, err = c.commit(bckFrom, c.cmtTout(false /*waitmsync*/))
	if err != nil || xid != "" {
		return
	}
	return strings.Join(all, xact.SepaID), nil
}

// distributed preflight before a node lifecycle action triggers global rebalance
// (for stop-maintenance, returning targets must also be checked)
func (p *proxy) checkRebCoexistence(msg *apc.ActMsg, returning meta.Nodes) error {
	c := &txnCln{p: p}
	c.init(msg, nil, "" /*uuid*/, false /*waitmsync*/)
	if len(returning) > 0 {
		selected := make(meta.Nodes, 0, c.smap.CountActiveTs()+len(returning))
		for _, si := range c.smap.Tmap {
			if !si.InMaintOrDecomm() {
				selected = append(selected, si)
			}
		}
		for _, node := range returning {
			si := c.smap.GetTarget(node.ID())
			if si != nil && si.InMaintOrDecomm() {
				selected = append(selected, si)
			}
		}
		if len(selected) > 0 {
			c.selected = selected
		}
	}

	results := c.bcast(apc.Begin2PC, c.timeout.netw)
	defer freeBcastRes(results)
	for _, res := range results {
		if res.err != nil {
			return res.toErr()
		}
	}
	return nil
}

// destroy bucket: { begin -- commit }
func (p *proxy) destroyBucket(msg *apc.ActMsg, bck *meta.Bck) error {
	nlp := newBckNLP(bck)
	nlp.Lock()
	defer nlp.Unlock()

	actMsg := &apc.ActMsg{}
	*actMsg = *msg

	// 1. begin
	var (
		waitmsync = true
		uuid      = xact.PrefixEvictRemoveID + cos.GenUUID()
		c         = &txnCln{p: p}
	)
	c.init(actMsg, bck, uuid, waitmsync)

	// NOTE: testing only: to avoid premature aborts when loopback devices get 100% utilized
	// (under heavy writing)
	if cmn.Rom.TestingEnv() {
		config := cmn.GCO.Get()
		c.timeout.netw = config.Timeout.MaxHostBusy.D() + config.Timeout.MaxHostBusy.D()/2
		c.timeout.host = c.timeout.netw
	}
	if err := c.begin(bck); err != nil {
		return err
	}

	// 2. Distribute new BMD
	ctx := &bmdModifier{
		pre:   bmodRm,
		final: p.bmodSync,
		msg:   msg,
		txnID: c.uuid,
		wait:  waitmsync,
		bcks:  []*meta.Bck{bck},
	}
	if _, err := p.modifyBMD(ctx); err != nil {
		c.bcastAbort(bck, err)
		return err
	}

	// 3. Commit
	_, _, err := c.commit(bck, c.cmtTout(waitmsync))
	if err != nil {
		c.bcastAbort(bck, err) // cleanup txn
	}
	return err
}

// delete in-cluster bucket data, keep bucket metadata AND bucket inventory (if present)
func (p *proxy) evictRemoteKeepMD(am actMsgRaw, bck *meta.Bck) error {
	query := bck.AddToQuery(url.Values{
		apc.QparamKeepRemote: []string{"true"},
		apc.QparamUUID:       []string{xact.PrefixEvictKeepID + cos.GenUUID()}, // vs destroyBucket above
	})
	args := allocBcArgs()
	args.req = cmn.HreqArgs{
		Method: http.MethodDelete,
		Path:   apc.URLPathBuckets.Join(bck.Name),
		Body:   am.body,
		Query:  query,
	}
	args.to = core.Targets
	results := p.bcastGroup(args)
	freeBcArgs(args)
	for _, res := range results {
		if res.err != nil {
			return res.err
		}
	}
	freeBcastRes(results)
	return nil
}

// promote synchronously if the number of files (to promote) is less or equal
const promoteNumSync = 16

// +gen:payload apc.ActPromote={"action":"promote","name":"/var/lib/ais/promote/dataset",\
// "value":{"src":"/var/lib/ais/promote/dataset","tid":"234ed78","obj":"dataset/","rcr":true}}
func (p *proxy) promote(bck *meta.Bck, msg *apc.ActMsg, tsi *meta.Snode) (string /*xid*/, error) {
	var (
		waitmsync bool
		singleT   bool
		c         = &txnCln{p: p}
	)
	c.init(msg, bck, "" /*uuid*/, waitmsync)

	if c.smap.CountActiveTs() == 1 {
		singleT = true
	} else if tsi != nil {
		c.selected = []*meta.Snode{tsi}
		singleT = true
	}

	// begin
	totalN, allAgree, errBegin := prmBegin(c, bck, singleT)
	if errBegin != nil {
		return "", errBegin
	}

	// feat
	var noXact bool
	if allAgree {
		// confirm file share when, and only if, all targets see identical content
		// (so that they go ahead and partition the work accordingly)
		c.req.Query.Set(apc.QparamConfirmFshare, "true")
	} else if totalN <= promoteNumSync {
		// targets to operate autonomously and synchronously
		c.req.Query.Set(apc.QparamActNoXact, "true")
		noXact = true
	}
	if !noXact {
		// IC
		nl := xact.NewXactNL(c.uuid, msg.Action, &c.smap.Smap, nil, bck.Bucket())
		nl.SetOwner(equalIC)
		p.ic.registerEqual(regIC{nl: nl, smap: c.smap, query: c.req.Query})
	}

	// commit
	xid, _, errCommit := c.commit(bck, c.cmtTout(waitmsync))
	debug.Assertf(noXact || xid == c.uuid, "noXact=%t, committed %q vs generated %q", noXact, xid, c.uuid)
	return xid, errCommit
}

// begin phase customized to (specifically) detect file share
func prmBegin(c *txnCln, bck *meta.Bck, singleT bool) (num int64, allAgree bool, err error) {
	var cksumVal, totalN string
	allAgree = !singleT

	results := c.bcast(apc.Begin2PC, c.timeout.netw)
	for i, res := range results {
		if res.err != nil {
			err = res.toErr()
			c.bcastAbort(bck, err)
			break
		}
		if singleT {
			totalN = res.header.Get(apc.HdrPromoteNamesNum)
			debug.Assert(len(results) == 1)
			break
		}

		// all agree?
		if i == 0 {
			cksumVal = res.header.Get(apc.HdrPromoteNamesHash)
			totalN = res.header.Get(apc.HdrPromoteNamesNum)
		} else if val := res.header.Get(apc.HdrPromoteNamesHash); val == "" || val != cksumVal {
			allAgree = false
		} else if allAgree {
			debug.AssertFunc(func() bool { return totalN == res.header.Get(apc.HdrPromoteNamesNum) })
		}
	}
	if err == nil {
		num, err = strconv.ParseInt(totalN, 10, 64)
	}
	freeBcastRes(results)
	return num, allAgree, err
}

//
// misc
///

// copy/transform to a new bucket inherits AIS source props already in the BMD
// other sources use current defaults, which may require a newer version
func (p *proxy) bmodCpProps(ctx *bmdModifier, clone *bucketMD) error {
	var (
		bckFrom, bckTo  = ctx.bcks[0], ctx.bcks[1]
		bprops, present = clone.Get(bckFrom) // TODO: Bucket could be removed during begin.
	)
	debug.Assert(present)

	// Skip destination bucket creation if it's already present.
	if _, present = clone.Get(bckTo); present {
		ctx.terminate = true
		return nil
	}

	debug.AssertFunc(func() bool { return bckTo.IsAIS() })
	bckFrom.Props = bprops.Clone()
	// replicate bucket props - but only if the source is ais as well
	if bckFrom.IsAIS() || bckFrom.IsRemoteAIS() {
		bckTo.Props = bprops.Clone()
	} else {
		bargs := bckPropsArgs{bck: bckTo}
		bckTo.Props = bargs.inheritMerge()
		if _, err := p.checkBpropsVer(nil, bckTo.Props, p.owner.smap.get(), ctx.msg.Action); err != nil {
			return err
		}
	}
	added := clone.add(bckTo, bckTo.Props)
	debug.Assert(added)
	return nil
}

// after a bucket change, metasync the BMD and any RMD prepared for a placement change
func (p *proxy) bmodSync(ctx *bmdModifier, clone *bucketMD) {
	debug.Assert(len(clone.encoded) != 0)
	msg := p.newAmsg(ctx.msg, clone, ctx.txnID)
	pairs := []revsPair{{clone, msg}}
	if ctx.rmdCtx != nil {
		ctx.rmdCtx.listen(nil)
		rmsg := p.newAmsg(&apc.ActMsg{Action: apc.ActRebalance,
			Value: &xact.ArgsMsg{Bck: *ctx.bcks[0].Bucket()}}, clone, ctx.rmdCtx.rebID)
		pairs = append(pairs, revsPair{ctx.rmdCtx.cur, rmsg})
	}
	wg := p.metasyncer.sync(pairs...)
	if ctx.wait {
		wg.Wait()
	}
}

// rollback create-bucket
func (p *proxy) undoCreateBucket(msg *apc.ActMsg, bck *meta.Bck) {
	ctx := &bmdModifier{
		pre:   bmodRm,
		final: p.bmodSync,
		msg:   msg,
		bcks:  []*meta.Bck{bck},
	}
	if _, err := p.modifyBMD(ctx); err != nil {
		debug.AssertNoErr(err)
	}
}

// rollback make-n-copies
func (p *proxy) undoUpdateCopies(msg *apc.ActMsg, bck *meta.Bck, propsToUpdate *cmn.BpropsToSet) {
	ctx := &bmdModifier{
		pre:           bmodUpdateProps,
		final:         p.bmodSync,
		msg:           msg,
		propsToUpdate: propsToUpdate,
		bcks:          []*meta.Bck{bck},
	}
	if _, err := p.modifyBMD(ctx); err != nil {
		debug.AssertNoErr(err)
	}
}

// Make and validate new bucket props.
func (p *proxy) makeNewBckProps(bck *meta.Bck, propsToUpdate *cmn.BpropsToSet, creating ...bool) (nprops *cmn.Bprops, _ error) {
	var (
		cfg    = cmn.GCO.Get()
		bprops = bck.Props
	)
	nprops = bprops.Clone()
	nprops.Apply(propsToUpdate)
	if bck.IsCloud() {
		bv, nv := bck.VersionConf().Enabled, nprops.Versioning.Enabled
		if bv != nv {
			// NOTE: bprops.Versioning.Enabled must be previously set via httpbckhead
			err := fmt.Errorf("%s: cannot modify existing Cloud bucket versioning (%s, %s)",
				p.si, bck, _versioning(bv))
			return nil, err
		}
	}

	oldEC, newEC := &bprops.EC, &nprops.EC
	if oldEC.Enabled && newEC.Enabled {
		if oldEC.DataSlices != newEC.DataSlices || oldEC.ParitySlices != newEC.ParitySlices {
			return nil, fmt.Errorf("%s: once enabled, EC data/parity slices cannot change (old D=%d, P=%d; new D=%d, P=%d)",
				bck.Cname(""), oldEC.DataSlices, oldEC.ParitySlices, newEC.DataSlices, newEC.ParitySlices)
		}
		if oldEC.ObjSizeLimit != newEC.ObjSizeLimit {
			what := fmt.Sprintf("%s: EC object-size limit (%d => %d) while EC is enabled", bck.Cname(""), oldEC.ObjSizeLimit, newEC.ObjSizeLimit)
			if !propsToUpdate.Force {
				return nil, errors.New("cannot change " + what + " (tip: consider using '--force')")
			}
			nlog.Warningln("changing", what, "- forced")
		}
	} else if newEC.Enabled {
		newEC.DataSlices = cos.NonZero(newEC.DataSlices, 1)
		newEC.ParitySlices = cos.NonZero(newEC.ParitySlices, 1)
	}

	if !bprops.Mirror.Enabled && nprops.Mirror.Enabled {
		if nprops.Mirror.Copies == 1 {
			nprops.Mirror.Copies = max(cfg.Mirror.Copies, 2)
		}
	} else if nprops.Mirror.Copies == 1 {
		nprops.Mirror.Enabled = false
	}

	if provider := nprops.BackendBck.Provider; nprops.BackendBck.Name != "" {
		np, err := cmn.NormalizeProvider(provider)
		if err != nil {
			return nil, err
		}
		nprops.BackendBck.Provider = np
	}

	var (
		smap            = p.owner.smap.get()
		targetCnt, reec = _reEC(bprops, nprops, bck, smap)
	)
	err := nprops.Validate(targetCnt)
	if cmn.IsErrNotEnoughTargets(err) && propsToUpdate.Force {
		nlog.Warningln("Ignoring insufficient-target error:", err)
	} else if err != nil {
		return nil, err
	}

	if len(creating) == 0 {
		remirror := _reMirror(bprops, nprops)
		rechunk := nprops.Chunks.NeedsRechunk(&bprops.Chunks)
		replace := _rePlacement(bprops, nprops, smap)
		switch {
		case remirror && (reec || rechunk || replace), reec && (rechunk || replace), rechunk && replace:
			return nil, fmt.Errorf("%s: a single properties update cannot start multiple layout xactions", bck.Cname(""))
		}
	}
	if nprops.RateLimit.Frontend.Enabled {
		b := *bck
		b.Props = nprops
		if _, err := b.NewFrontendRateLim(smap.CountActivePs()); err != nil {
			return nil, err
		}
	}

	// creating: updates are checked by checkBckPlacement
	if len(creating) > 0 {
		if _, err := p.checkBpropsVer(nil, nprops, smap, apc.ActCreateBck); err != nil {
			return nil, err
		}
	}
	return nprops, nil
}

// check member versions and any required rebalance before begin and again in bmodSetProps
func (p *proxy) checkBckPlacement(bck *meta.Bck, nprops *cmn.Bprops, smap *smapX, action string) (replace bool, err error) {
	replace, err = p.checkBpropsVer(bck.Props, nprops, smap, action)
	if err != nil || !replace {
		return false, err
	}
	if err := p.canRebalance(smap, false /*cleanup*/); err != nil {
		return false, err
	}
	return true, checkECPlacement(bck, nprops, smap)
}

func _versioning(v bool) string {
	if v {
		return "enabled"
	}
	return "disabled"
}

func (p *proxy) initBackendProp(nprops *cmn.Bprops) (err error) {
	if nprops.BackendBck.IsEmpty() {
		return
	}
	backend := meta.CloneBck(&nprops.BackendBck)
	if err = backend.Validate(); err != nil {
		return
	}
	if err = backend.InitNoBackend(p.owner.bmd); err != nil {
		return
	}
	// NOTE: backend versioning override
	nprops.Versioning.Enabled = backend.Props.Versioning.Enabled
	return
}

///////////////////////
// _brenameFinalizer //
///////////////////////

type _brenameFinalizer struct {
	p     *proxy
	bckTo *meta.Bck
}

func (f *_brenameFinalizer) cb(nl nl.Listener) {
	var (
		err     = nl.Err()
		aborted = nl.IsAborted()
	)
	if aborted {
		nlog.Warningln("abort:", err)
		_ = f.p.destroyBucket(&apc.ActMsg{Action: apc.ActDestroyBck}, f.bckTo)
	}
}

/////////////
// _tcbfin //
/////////////

type _tcbfin struct {
	p       *proxy
	bck     *meta.Bck
	existed bool
}

// NOTE: _may_ remove newly created destination bucket
func (r *_tcbfin) cb(nl nl.Listener) {
	var (
		err     = nl.Err()
		aborted = nl.IsAborted()
	)
	switch {
	case err == nil:
		debug.Func(func() { debug.Assert(!aborted, nl.String()) })
		return
	case !aborted:
		nlog.Infoln("Warning:", err)
		return
	default:
		nlog.Warningln("abort:", err)
		// TODO: match a tcode in NotifMsg
		if r.existed || nlog.Stopping() || strings.Contains(err.Error(), apc.ActShutdownCluster) {
			return
		}
	}

	// NOTE: when (tcb aborted) && (destination bucket did not exist prior)
	_ = r.p.destroyBucket(&apc.ActMsg{Action: apc.ActDestroyBck}, r.bck)
}

//
// create bucket inventory
//

func (p *proxy) createNBI(msg *apc.ActMsg, cimsg *apc.CreateNBIMsg, bck *meta.Bck) (string, error) {
	var (
		uuid = xact.PrefixInvID + cos.GenUUID()
		c    = &txnCln{p: p}
	)
	c.init(msg, bck, uuid, false /*waitmsync*/)

	// begin
	if err := c.begin(bck); err != nil {
		return "", err
	}

	// IC
	nl := xact.NewXactNL(c.uuid, msg.Action, &c.smap.Smap, nil, bck.Bucket())
	nl.SetOwner(equalIC)
	p.ic.registerEqual(regIC{nl: nl, smap: c.smap, query: c.req.Query})

	// commit
	xid, _, err := c.commit(bck, c.cmtTout(false))
	var errP error
	if cimsg.Force {
		errP = p.pgcInvalidate(msg.Action, bck, cos.Left(cimsg.Name, c.uuid))
	}
	if err != nil {
		c.bcastAbort(bck, err)
		return "", err
	}
	debug.Assert(xid == c.uuid, xid, " vs ", c.uuid)
	if errP != nil {
		err := fmt.Errorf("%s: %s[%s] started, but failed to invalidate cached listings of %s: %v", p, msg.Action, xid, bck.Cname(""), errP)
		return "", cmn.NewErrHTTP(nil, err, http.StatusInternalServerError)
	}
	return xid, nil
}

//
// common (prx|tgt)txn
//

// returns (uname, nlc) pair to lock/unlock buckets
func newBckNLP(b *meta.Bck) core.NLP { return core.NewNLP(b.MakeUname("")) }
