// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
	"github.com/NVIDIA/aistore/xact/xs"

	jsoniter "github.com/json-iterator/go"
)

// -----------------------------------------------------------------------
// For background and usage, please refer to:
// 1. GetBatch: Multi-Object Retrieval API, at https://github.com/NVIDIA/aistore/blob/main/docs/get_batch.md
// 2. Monitoring GetBatch Performance,      at https://github.com/NVIDIA/aistore/blob/main/docs/monitoring-get-batch.md
// -----------------------------------------------------------------------

// ---------------------- Control Flow -----------------------------------
// phase 1 (POST): Client => Proxy => DT
//   DT: PrepRx(receiving=true) => SDM.RegRecv() => Return XID
// phase 2 (GET):  Client => DT (redirected)
//   DT: Assemble() => Use pre-existing basewi state
//
// phase 3 (POST): Proxy => Senders   (async)
//   Senders: PrepRx(receiving=false) => SDM.Open() => Send() to DT
//
// Changed in v4.5:
// - phase 2 (redirect) now precedes phase 3 (sender broadcast).
// - phase 3 is now async; sender-side phase-3 setup failures are no longer propagated to client
// -----------------------------------------------------------------------

// TODO: add support for apc.ColocTwo

func (p *proxy) mlHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		p.httpmlget(w, r)
	default:
		cmn.WriteErr405(w, r, http.MethodGet)
	}
}

const (
	tmosspathNumItems = 5
)

const (
	placeholderXID = "noxid"
)

func tmosspath(bucket, xid, wid string, nat int) string {
	s := strconv.Itoa(nat)
	// when parsed will contain tmosspathNumItems = 5 if bucket name provided
	// otherwise 4 items
	if bucket == "" {
		return apc.URLPathML.Join(apc.Moss, xid, wid, s)
	}
	return apc.URLPathML.Join(apc.Moss, bucket, xid, wid, s)
}

// GET /v1/ml/moss/bucket-name
// +gen:endpoint GET /v1/ml/moss/{bucket}[apc.QparamTID=string] model=[apc.MossReq]
// +gen:payload apc.MossReq={"in":[{"objname":"<object-name>","bucket":"<bucket-name>","provider":"<provider>"},\
// {"objname":"<object-name>","start":<start-offset>,"length":<length>}],"mime":"<mime-type>",\
// "coer":<continue-on-error>,"onob":<only-object-name>,"strm":<stream-output>}
// Machine Learning endpoint for batch processing of objects using MOSS (Multi-Object Streaming Service)
func (p *proxy) httpmlget(w http.ResponseWriter, r *http.Request) {
	// parse/validate
	items, err := p.parseURL(w, r, apc.URLPathML.L, 1, true)
	if err != nil {
		return
	}
	if len(items) > 2 || items[0] != apc.Moss {
		p.writeErrURL(w, r)
		return
	}

	// query params; bucket
	var (
		bucket string
		bck    *meta.Bck
		coloc  apc.ColocLevel
		dpq    = dpqAlloc()
	)
	defer dpqFree(dpq)
	if err := dpq.parse(r.URL.RawQuery); err != nil {
		p.writeErr(w, r, err)
		return
	}

	if dpq.coloc > 0 {
		coloc = apc.ColocLevel(dpq.coloc)
		if coloc > apc.ColocTwo {
			p.writeErr(w, r, fmt.Errorf("invalid '%s=%d' (expecting 0, 1, or 2)", apc.QparamColoc, coloc))
			return
		}
	}
	if len(items) == 2 {
		bucket = items[1]
		bckArgs := allocBctx()
		{
			bckArgs.p = p
			bckArgs.w = w
			bckArgs.r = r
			bckArgs.dpq = dpq
			bckArgs.perms = apc.AceGET
			bckArgs.createAIS = false
		}

		var err error
		if bck, err = newBckFromQ(bucket, nil, dpq); err != nil {
			p.writeErr(w, r, err)
			return
		}
		bckArgs.bck = bck
		_, err = bckArgs.initAndTry()
		freeBctx(bckArgs)
		if err != nil {
			return
		}
	}

	// body
	body, errB := p.readCtrlBody(w, r, cmn.MaxLargeCtrlBodySize)
	if errB != nil {
		return
	}

	// streaming pass over the request: collect the distinct referenced buckets
	// and, when colocation is on, select the DT
	var (
		smap = p.owner.smap.get()
		nat  = smap.CountActiveTs()
	)
	iter := jsoniter.ConfigFastest.BorrowIterator(body)
	bcks, tsi, err := mossScan(iter, bck, smap, nat, coloc)
	jsoniter.ConfigFastest.ReturnIterator(iter)

	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	// initialize and authorize (apc.AceGET) every referenced bucket
	var restored bool
	for _, b := range bcks {
		// skip the path bucket (already initialized and authorized above)
		if b.Equal(bck, false /*sameID*/, false /*sameBackend*/) {
			continue
		}
		if !restored {
			// pub-net fallback may forward the entire GET; keep the original framing for the redirect
			r.Body = cos.NewByteReader(body)
			restored = true
		}
		bckArgs := allocBctx()
		{
			bckArgs.p = p
			bckArgs.w = w
			bckArgs.r = r
			bckArgs.bck = b
			bckArgs.perms = apc.AceGET
			bckArgs.createAIS = false
		}
		_, err := bckArgs.initAndTry()
		freeBctx(bckArgs)
		if err != nil {
			return
		}
	}
	// no colocation: pick the DT at random
	if coloc < apc.ColocOne {
		if tsi, err = smap.HrwTargetTask(cos.GenTie()); err != nil {
			p.writeErr(w, r, err)
			return
		}
	}

	raw := r.URL.RawQuery
	if raw == "" {
		raw = apc.QparamTID + "=" + tsi.ID()
	} else {
		raw += "&" + apc.QparamTID + "=" + tsi.ID()
	}
	// phase 1: call DT
	var (
		wid  = cos.GenYAID(p.SID())
		xid  = placeholderXID
		hreq = cmn.HreqArgs{
			Method:   http.MethodPost,
			Path:     tmosspath(bucket, xid, wid, nat),
			RawQuery: raw,
			Body:     body,
		}
	)
	cargs := allocCargs()
	{
		cargs.si = tsi
		cargs.req = hreq
	}
	res := p.call(cargs, smap)
	err = res.err
	xid = res.header.Get(apc.HdrXactionID)
	freeCargs(cargs)
	freeCR(res)

	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	if !cos.IsValidUUID(xid) {
		err := fmt.Errorf("x-moss: invalid xid %q at phase 1", xid)
		debug.AssertNoErr(err)
		p.writeErr(w, r, err)
		return
	}

	path := tmosspath(bucket, xid, wid, nat)
	hreq.Path = path
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(p.String(), apc.Moss, "DT", tsi.String(), "xid", xid, "wid", wid, "[", hreq.Path, hreq.Method, "]")
	}

	// phase 2: redirect user's GET => DT
	r.URL.Path = path
	redirectURL := p.redurl(r, tsi, smap.Version, cmn.NetIntraControl, "")

	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(r.Method, items, "=> redirect to", tsi.String(), "at", redirectURL)
	}
	http.Redirect(w, r, redirectURL, http.StatusTemporaryRedirect)

	// phase 3: async broadcast -> all except DT
	if nat > 1 {
		args := allocBcArgs()
		{
			args.req = hreq
			args.smap = smap
			args.network = cmn.NetIntraControl
		}
		args.timeout = cmn.Rom.MaxKeepalive()

		// see also ctx._startSend on the target side
		go p._startSend(args, tsi)
	}
}

// proxy: phase 3 bcast to senders - async and after the phase-2 redirect
// x-moss renewal and SDM.Open failures are not propagated to client (logged at V(4))
func (p *proxy) _startSend(args *bcastArgs, tsi *meta.Snode) {
	results := p.bcastExcept(args, tsi)
	freeBcArgs(args)
	for _, res := range results {
		if res.err != nil && cmn.Rom.V(4, cos.ModAIS) {
			nlog.Errorln(p.String(), "phase 3 (bcast senders) err:", res.err, "from", res.si.StringEx())
		}
	}
	freeBcastRes(results)
}

//
// target ---------------------------------------------------------------------------------
//

// local context to set up x-moss (can be owned by a phase3 goroutine)
type mossCtx struct {
	t    *target
	req  *apc.MossReq
	bck  *meta.Bck
	smap *smapX
	tid  string
	xid  string
	wid  string
	nat  int
}

func (t *target) _mlVerify(w http.ResponseWriter, r *http.Request, dpq *dpq, smap *smapX) bool {
	switch r.Method {
	case http.MethodPost:
		if !t.ensureIntraControl(w, r, smap, false) {
			return false
		}
	case http.MethodGet:
		// do nothing
	default:
		cmn.WriteErr405(w, r, http.MethodGet, http.MethodPost)
		return false
	}

	if err := dpq.parse(r.URL.RawQuery); err != nil {
		t.writeErr(w, r, err)
		return false
	}

	if r.Method == http.MethodGet {
		// phase 2 redirect over pub-net
		if ecode, err := t.verifyRedirect(r, dpq); err != nil {
			t.writeErr(w, r, err, ecode)
			return false
		}
	}
	return true
}

func (t *target) mlHandler(w http.ResponseWriter, r *http.Request) {
	var (
		ctx  mossCtx
		dpq  = dpqAlloc()
		smap *smapX
	)
	defer dpqFree(dpq)

	if r.Method == http.MethodPost {
		smap = t.owner.smap.get()
	}
	if !t._mlVerify(w, r, dpq, smap) {
		return
	}

	switch r.Method {
	// phase 1: DT to initialize Rx (see `designated`)
	// phase 3: senders to open SDM and start sending
	case http.MethodPost:
		if err := t.mossparse(w, r, &ctx, dpq); err != nil {
			return
		}
		if err := t.mossread(w, r, &ctx); err != nil {
			return
		}
		ctx.t = t

		nat := smap.CountActiveTs()
		if ecode, err := t.ensureSameSmap(r.Header, smap); err != nil {
			t.writeErr(w, r, err, ecode)
			return
		}
		if nat != ctx.nat {
			t.writeErrf(w, r, "x-moss: expecting %d targets, have %d", nat, ctx.nat)
			return
		}

		tsi := smap.GetTarget(ctx.tid)
		if tsi == nil {
			t.writeErr(w, r, &errNodeNotFound{si: t.si, smap: smap, msg: "x-moss", id: ctx.tid})
			return
		}

		// phases 1 or 3
		var (
			config     = cmn.GCO.Get()
			designated = ctx.tid == t.SID()
		)
		if designated {
			ctx.phase1(w, r, config, smap, nat)
		} else {
			ctx.phase3(w, r, config, smap, tsi, nat)
		}

	// phase 2: redirect - ready to start assembly, waiting for the phase 3
	case http.MethodGet:
		debug.Assert(smap == nil, "not used in this path")
		if err := t.mossparse(w, r, &ctx, dpq); err != nil {
			return
		}
		ctx.t = t

		debug.AssertFunc(func() bool { return cos.IsValidUUID(ctx.xid) }, ctx.xid)
		xctn := xreg.GetActiveXact(ctx.xid)
		if xctn == nil {
			ecode := http.StatusConflict
			if xctn, _ = xreg.GetXact(ctx.xid); xctn == nil {
				ecode = http.StatusNotFound
			}
			t.writeErr(w, r, fmt.Errorf("x-moss: xid %q not active", ctx.xid), ecode)
			return
		}
		xmoss, ok := xctn.(*xs.XactMoss)
		debug.Func(func() { debug.Assert(ok, xctn.Name()) })

		// return xid via response header, which is consistent across codebase
		w.Header().Set(apc.HdrXactionID, xmoss.ID())

		// phase 1 installed the proxy-validated request; drain (do not decode) the client replay
		if err := cmn.DrainCtrlBody(w, r, cmn.MaxLargeCtrlBodySize); err != nil {
			t.writeErr(w, r, err)
			return
		}
		if err := xmoss.Assemble(w, ctx.wid); err != nil {
			// NOTE: not aborting x-moss on a single wid failure
			switch {
			case err == cmn.ErrGetTxBenign:
				xmoss.AddErr(fmt.Errorf("assemble wid=%q: %v", ctx.wid, err), 4)
			case cmn.IsErrMembershipChange(err):
				xmoss.Abort(err)
				t.writeErr(w, r, err, 0)
			default:
				xmoss.AddErr(fmt.Errorf("assemble wid=%q: %v", ctx.wid, err), 4, cos.ModXs)
				t.writeErr(w, r, err, 0, Silent)
			}
		}
	}
}

// Phase 1: DT renews x-moss and initializes Rx.
// Senders are triggered later by phase 3 (proxy bcast), which fires
// asynchronously after the phase-2 redirect.
func (ctx *mossCtx) phase1(w http.ResponseWriter, r *http.Request, config *cmn.Config, smap *smapX, nat int) {
	t := ctx.t

	if ctx.xid != placeholderXID {
		err := fmt.Errorf("x-moss: expected '%s', got %q", placeholderXID, ctx.xid)
		debug.AssertNoErr(err)
		t.writeErr(w, r, err)
		return
	}

	//
	// start new or keep using prev x-moss
	//
	xid := xact.PrefixGbtID + cos.GenUUID()
	rns := xreg.RenewGetBatch(ctx.bck, xid, true /*designated*/)
	if rns.Err != nil {
		t.writeErr(w, r, rns.Err)
		return
	}
	var (
		xctn      = rns.Entry.Get()
		usingPrev bool
	)
	if xid != xctn.ID() && xctn.ID() != "" {
		if !rns.IsRunning() {
			// (unlikely, esp. given xreg's retry-once)
			err := fmt.Errorf("x-moss renewal (temp) conflict: [%s, %t, %v]", xctn.ID(), xctn.IsAborted(), xctn.EndTime())
			t.writeErr(w, r, err, http.StatusConflict)
			return
		}
		usingPrev = true
	}
	xid = xctn.ID()

	//
	// prepare new get-batch for assembly
	//
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(t.String(), "designated = true, renewed:", xctn.Name(), "was running:", rns.IsRunning())
	}
	xmoss, ok := xctn.(*xs.XactMoss)
	debug.Func(func() { debug.Assert(ok, xctn.Name()) })

	if nat > 1 { // multi-target cluster: setup Rx
		// open SDM
		if err := bundle.SDM.Open(config, &config.GetBatch.XactConf); err != nil {
			xmoss.Abort(err)
			t.writeErr(w, r, err)
			return
		}
	}
	if err := xmoss.PrepRx(ctx.req, config, &smap.Smap, ctx.wid, nat, usingPrev); err != nil {
		var ecode int
		if !cmn.IsErrTooManyRequests(err) {
			xmoss.Abort(err)
		} else {
			ecode = http.StatusTooManyRequests
		}
		t.writeErr(w, r, err, ecode)
		return
	}

	// to have a fresh full idle window for the eventual phase2 GET
	xmoss.DemandBase.IncPending()
	xmoss.DemandBase.DecPending()

	// return xid (proxy will send it to phase 3 senders)
	w.Header().Set(apc.HdrXactionID, xid)
}

// Phase 3: Senders open SDM and start sending (flow: async via p._startSend)
// - abort x-moss on failure to open SDM
// - TODO: consider aborting on failure to renew (but see x-moss _neverStarted() timeout)
func (ctx *mossCtx) phase3(w http.ResponseWriter, r *http.Request, config *cmn.Config, smap *smapX, tsi *meta.Snode, nat int) {
	debug.Assert(nat > 1)
	t := ctx.t

	// expecting valid xid from phase 1
	if !cos.IsValidUUID(ctx.xid) {
		err := fmt.Errorf("x-moss: invalid xid %q at phase 3 (non-DT)", ctx.xid)
		debug.AssertNoErr(err)
		t.writeErr(w, r, err)
		return
	}

	// renew x-moss by ID
	rns := xreg.RenewGetBatch(ctx.bck, ctx.xid, false /*designated*/)
	if rns.Err != nil {
		t.writeErr(w, r, rns.Err)
		return
	}
	var (
		xctn      = rns.Entry.Get()
		usingPrev = rns.IsRunning()
	)
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(t.String(), "designated = false, renewed:", xctn.Name(), "was running:", usingPrev)
	}

	xmoss, ok := xctn.(*xs.XactMoss)
	debug.Func(func() { debug.Assert(ok, xctn.Name()) })

	// open SDM and start sending
	if err := bundle.SDM.Open(config, &config.GetBatch.XactConf); err != nil {
		xmoss.BcastCtrl(&smap.Smap, "" /*wid*/, xact.OpcodeAbortXact, err)
		xmoss.Abort(err)
		t.writeErr(w, r, err)
		return
	}

	ctx.smap = smap
	xmoss.DemandBase.IncPending()
	go ctx._startSend(xmoss, tsi)
}

func (ctx *mossCtx) _startSend(xmoss *xs.XactMoss, tsi *meta.Snode) {
	if err := xmoss.Send(ctx.req, &ctx.smap.Smap, tsi, ctx.wid); err != nil {
		if !xact.IsErrRecvAbortWI(err) {
			xmoss.AddErr(fmt.Errorf("send wid=%s: %v", ctx.wid, err), 4, cos.ModXs)
		}
	}
	xmoss.DemandBase.DecPending()
}

func _checkMossEmpty(req *apc.MossReq) (err error) {
	if len(req.In) == 0 {
		err = errors.New(apc.Moss + ": empty input")
	}
	return
}

// parse tmosspath()
func (t *target) mossparse(w http.ResponseWriter, r *http.Request, ctx *mossCtx, dpq *dpq) error {
	items, err := t.parseURL(w, r, apc.URLPathML.L, 4, true)
	if err != nil {
		return err
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(t.String(), "mossparse", r.Method, "items", items)
	}
	if len(items) > tmosspathNumItems {
		t.writeErrURL(w, r)
		return cmn.ErrSkip // merely a non-nil bail signal
	}
	debug.Func(func() { debug.Assert(items[0] == apc.Moss, items[0]) })

	// tmosspathNumItems = 5 items with bucket via api.GetBatch(), 4 otherwise
	var (
		bucket string
		shift  = 1
	)
	if len(items) == tmosspathNumItems {
		bucket = items[shift]
		shift++
	}
	ctx.xid = items[shift]
	shift++
	ctx.wid = items[shift]
	shift++
	ctx.nat, err = strconv.Atoi(items[shift])
	if err != nil {
		t.writeErrURL(w, r)
		return err
	}
	debug.Assert(ctx.nat > 0 && ctx.nat < 10_000, ctx.nat)

	ctx.tid = dpq.get(apc.QparamTID)
	if ctx.tid != "" {
		if err := cos.ValidateDaemonID(ctx.tid); err != nil {
			t.writeErr(w, r, err)
			return err
		}
	}
	if bucket != "" {
		ctx.bck, err = newBckFromQ(bucket, nil, dpq)
		if err != nil {
			t.writeErr(w, r, err)
			return err
		}
	}

	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(t.String(), "mossparse", "ctx [", ctx.bck, ctx.tid, ctx.xid, ctx.wid, "]")
	}
	return nil
}

// decode the proxy's phase-1 or phase-3 request
func (t *target) mossread(w http.ResponseWriter, r *http.Request, ctx *mossCtx) error {
	ctx.req = &apc.MossReq{}
	if err := cmn.ReadJSON(w, r, ctx.req); err != nil {
		return err
	}
	if err := _checkMossEmpty(ctx.req); err != nil {
		t.writeErr(w, r, err)
		return err
	}
	if ctx.req.OutputFormat == "" {
		ctx.req.OutputFormat = archive.ExtTar // default
	} else {
		f, err := archive.Mime(ctx.req.OutputFormat, "" /*filename*/) // normalize
		if err != nil {
			t.writeErr(w, r, err)
			return err
		}
		ctx.req.OutputFormat = f
	}
	return nil
}
