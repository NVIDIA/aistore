// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ext/etl"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

// NOTE the limitation:
// - sentinels and workers require DM
// - DM is not available when explicitly disabled (below) and for a single-node cluster

type (
	tcbFactory struct {
		xreg.RenewBase
		xctn *XactTCB
		kind string
	}
	XactTCB struct {
		copier                  // function: copy/transform
		transform etl.Session   // etl: used for aborting websocket connections
		args      *xreg.TCBArgs // args
		dm        *bundle.DM
		nam       string
		ctlmsg    string
		prune     prune    // function: sync
		sntl      sentinel // function: coordinate finish, abort, progress
		copyErr   atomic.Int64

		xact.BckJogRunner // mountpath joggers + managed worker pool
		owt               cmn.OWT
	}
)

// interface guard
var (
	_ core.Xact      = (*XactTCB)(nil)
	_ xact.Peer      = (*XactTCB)(nil)
	_ xreg.Renewable = (*tcbFactory)(nil)
)

////////////////
// tcbFactory //
////////////////

func (p *tcbFactory) New(args xreg.Args, bck *meta.Bck) xreg.Renewable {
	return &tcbFactory{RenewBase: xreg.RenewBase{Args: args, Bck: bck}, kind: p.kind}
}

func (p *tcbFactory) Start() error {
	xctn, err := newXactTCB(p.UUID(), p.kind, p.Args.Custom.(*xreg.TCBArgs))
	if err != nil {
		return err
	}
	_ = xctn.CtlMsg()
	p.xctn = xctn
	return nil
}

func newXactTCB(uuid, kind string, args *xreg.TCBArgs) (*XactTCB, error) {
	var (
		smap   = core.T.Sowner().Get()
		nat    = smap.CountActiveTs()
		config = cmn.GCO.Get()
		r      = &XactTCB{args: args}
		msg    = args.Msg
	)

	if err := xact.ValidateNumWorkers(msg.NumWorkers); err != nil {
		return nil, err
	}

	// `NwpNone` means: no additional workers; joggers only (copy/transform happens in joggers);
	// msg.NumWorkers == 0 triggers system tune-up (media + load) default.
	numWorkers := msg.NumWorkers
	if nat <= 1 || msg.DryRun { // TODO: absorb `nat` resolution and num-worker tuning into `TuneNumWorkers`
		// single-node: no DM, no sentinels; dry-run: joggers-only for correct accounting
		numWorkers = xact.NwpNone
	}

	if err := r.init(uuid, kind, config, smap, nat, numWorkers); err != nil {
		return nil, err
	}

	r.owt = cmn.OwtCopy
	if kind == apc.ActETLBck {
		r.owt = cmn.OwtTransform
		var err error
		r.copier.getROC, r.copier.xetl, r.transform, err = etl.GetOfflineTransform(args.Msg.Transform.Name, r)
		if err != nil {
			return nil, err
		}
		if r.transform != nil {
			r.putWOC = r.transform.OfflineWrite
		}
	}

	if err := core.InMaintOrDecomm(smap, core.T.Snode(), r); err != nil {
		return nil, err
	}

	// single-node cluster
	if nat <= 1 {
		return r, nil // ---->
	}

	// TODO: revisit DisableDM for ETL direct put
	if r.args.DisableDM {
		r.sntl.init(r, &r.Base, nil /*dm*/, r.Config, smap, nat) // T2T abort only
		return r, nil
	}

	// data mover and sentinel
	// TODO: add ETL capability to provide Size(transformed-result)
	var sizePDU int32
	if kind == apc.ActETLBck {
		sizePDU = memsys.DefaultBufSize // `transport` to generate PDU-based traffic
	}
	if err := r.newDM(sizePDU, smap); err != nil {
		return nil, err
	}

	r.sntl.init(r, &r.Base, r.dm, r.Config, smap, nat)
	return r, nil
}

func (p *tcbFactory) Kind() string   { return p.kind }
func (p *tcbFactory) Get() core.Xact { return p.xctn }

// one at a time (note: never renewed with the same ID)
func (*tcbFactory) WhenPrevIsRunning(prevEntry xreg.Renewable) (wpr xreg.WPR, err error) {
	return wpr, cmn.NewErrXactUsePrev(prevEntry.Get().String())
}

/////////////
// XactTCB copies one bucket _into_ another with or without transformation
/////////////

func (r *XactTCB) newDM(sizePDU int32, smap *meta.Smap) error {
	const trname = "tcb-"
	config := r.BckJog.Config
	extra := bundle.Extra{
		RecvAck:  nil, // no ACKs
		Config:   config,
		Smap:     smap,
		XactConf: config.TCB.XactConf,
		SizePDU:  sizePDU,
	}
	// in re cmn.OwtPut: see comment inside _recv()
	dm := bundle.NewDM(trname+r.ID(), r.recv, r.owt, extra)
	dm.SetXact(r)
	if err := dm.RegRecv(); err != nil {
		return err
	}
	r.dm = dm

	return nil
}

// abort prior to running: nobody else to release the resources and finish
// - mark aborted first: otherwise, UnregRecv quiesces while the proxy waits
func (r *XactTCB) TxnAbort(err error) {
	r.AbortByOwner(err)
	r.cleanupBeforeRun(err)
	r.Base.Finish()
}

func (r *XactTCB) cleanupBeforeRun(err error) {
	r.dm.UnregRecv() // registered at begin, not yet open
	r.sntl.cleanup()
	if r.transform != nil {
		r.transform.Finish(err)
	}
}

func (r *XactTCB) init(uuid, kind string, config *cmn.Config, smap *meta.Smap, nat, numWorkers int) error {
	var (
		args = r.args
		msg  = r.args.Msg
		opts = xact.BckJogRunnerOpts{
			CbObj:      r.do,
			WalkBck:    args.BckFrom,
			Prefix:     msg.Prefix,
			RW:         true,
			NumWorkers: numWorkers,
			Burst:      config.TCB.Burst,
		}
	)
	if err := r.BckJogRunner.Init(uuid, kind, args.BckTo, opts, config); err != nil {
		return err
	}

	// xname
	fromCname := args.BckFrom.Cname(msg.Prefix)
	toCname := args.BckTo.Cname(msg.Prepend)
	r._name(fromCname, toCname, r.NumJoggers())

	r.rate.init(args.BckFrom, args.BckTo, nat, r.ChanAbort())

	if shouldPrune(msg) {
		debug.Assert(msg.Prepend == "", msg.Prepend) // validated (cli, P)
		{
			r.prune.r = r
			r.prune.smap = smap
			r.prune.bckFrom = args.BckFrom
			r.prune.bckTo = args.BckTo
			r.prune.prefix = msg.Prefix
		}
		r.prune.init(config)
	}

	r.copier.r = r

	debug.Assert(args.BckFrom.Props != nil)
	// (rgetstats)
	if bck := args.BckFrom; bck.IsRemote() {
		r.bp = core.T.Backend(bck)
	}
	r.vlabs = map[string]string{
		stats.VlabBucket: args.BckFrom.Cname(""),
		stats.VlabXkind:  r.Kind(),
	}
	return nil
}

// the caller (copy, transform, or rename) calls Finish
func (r *XactTCB) run(wg *sync.WaitGroup) {
	if r.sntl.nat > 1 {
		go bcastOnAbort(&r.Base, r.sntl.smap)
	}

	// make sure `nat` hasn't changed between Start and now (highly unlikely)
	if r.dm != nil {
		smap := core.T.Sowner().Get()
		if err := r.sntl.checkSmap(smap); err != nil {
			r.SetClusterAbort() // every target detects the membership change
			r.Abort(err)
		}
	}
	// a peer may have aborted between begin and commit
	if err := r.AbortErr(); err != nil {
		wg.Done()
		r.cleanupBeforeRun(err)
		return
	}
	if r.dm != nil {
		r.dm.Open()
	}
	wg.Done()

	// BckJogRunner.Run() launches workers (if any) then starts mountpath joggers
	r.BckJogRunner.Run()
	if shouldPrune(r.args.Msg) {
		r.prune.run() // the 2nd jgroup
	}
	nlog.Infoln(core.T.String(), "run:", r.Name())

	// BckJogRunner.Wait() joins joggers then drains and closes the worker pool
	errJog := r.BckJogRunner.Wait()
	if errJog != nil && !r.IsAborted() {
		nlog.Warningln(r.Name(), errJog, "- benign?")
	}

	if r.dm != nil {
		// drain outbound streams before notifying peers; keep receiving until all peers are done
		if err := r.dm.Close(r.AbortErr()); err != nil {
			r.Abort(err)
		} else if !r.IsAborted() {
			r.sntl.txDone.Store(true)
			r.BcastCtrl(r.sntl.smap, "", xact.OpcodeDone, nil)
			r.sntl.initLast(mono.NanoTime())
			if r.Base.Quiesce(r.sntl.qival(), r.sntl.qcb) == core.QuiDone {
				r.dm.SkipRxQuiesce()
			}
		}
		r.dm.UnregRecv()
	}
	if shouldPrune(r.args.Msg) {
		// TODO -- FIXME: revisit stopCh and related
		r.prune.wait()
	}

	// finish the ETL session, if any
	if r.transform != nil {
		r.transform.Finish(nil)
	}

	r.sntl.cleanup()
}

func (r *XactTCB) Run(wg *sync.WaitGroup) {
	r.run(wg)
	r.Finish()
}

func (r *XactTCB) do(lom *core.LOM, buf []byte) error {
	// Note: the subsequent coi.do call takes the LOM lock at the actual data-I/O boundary
	if err := lom.Load(false /*cache*/, false /*locked*/); err != nil {
		if cos.IsNotExist(err) {
			return nil
		}
		return err
	}
	if lom.IsCopy() {
		return nil
	}
	args := r.args // TCBArgs
	a, err := r.copier.prepare(lom, args.BckTo, args.Msg, r.Config, buf, r.owt)
	if err != nil {
		return err
	}
	if err := r.copier.do(a, lom, r.dm); err != nil {
		// Do not add to the filter if there was an error (e.g., "not found"),
		// so that prune can recognize and delete destination objects whose sources have been removed.
		r.copyErr.Inc()
		return err
	}
	if shouldPrune(args.Msg) {
		// Only successfully copied objects are added to the filter.
		// Objects NOT in the filter will be checked against the source;
		// if source doesn't exist, prune deletes them from the destination.
		r.prune.filter.Insert(cos.UnsafeB(lom.Uname()))
	}
	return nil
}

// NOTE: strict(est) error handling: abort on any of the errors below
func (r *XactTCB) recv(hdr *transport.ObjHdr, objReader io.Reader, err error) error {
	if err != nil && !cos.IsOkEOF(err) {
		r.AddErr(err, 5, cos.ModXs) // logged by transport (compare w/ archive)
		return err
	}

	if hdr.Opcode != 0 {
		if hdr.Opcode == transport.OpcDone {
			return abortInbandDone(r, hdr.SID)
		}
		return abortOpcode(r, hdr.Opcode)
	}

	// data
	lom := core.AllocLOM(hdr.ObjName)
	err = r._recv(hdr, objReader, lom)
	core.FreeLOM(lom)
	transport.DrainAndFreeReader(objReader)
	return err
}

// (note: ObjHdr and its fields must be consumed synchronously)
func (r *XactTCB) _recv(hdr *transport.ObjHdr, objReader io.Reader, lom *core.LOM) error {
	if err := lom.InitCmnBck(&hdr.Bck); err != nil {
		if !abortBckErr(r, err) {
			r.AddErr(err, 0)
		}
		return err
	}
	lom.CopyAttrs(&hdr.ObjAttrs, true /*skip cksum*/)
	params := core.AllocPutParams()
	{
		params.WorkTag = fs.WorkfilePut
		params.Reader = io.NopCloser(objReader)
		params.Cksum = cos.NewCksum(lom.CksumType(), "") // respect the destination bucket checksum type
		params.Xact = r
		params.Size = hdr.ObjAttrs.Size
		params.OWT = r.owt
	}
	if lom.AtimeUnix() == 0 {
		// TODO: sender must be setting it, remove this `if` when fixed
		lom.SetAtimeUnix(time.Now().UnixNano())
	}
	params.Atime = lom.Atime()

	erp := core.T.PutObject(lom, params)
	core.FreePutParams(params)
	if erp != nil {
		if abortBckErr(r, erp) {
			return erp
		}
		if cmn.IsErrSlowSendingPeer(erp) {
			r.AddErr(erp, 5, cos.ModXs) // logged (sparsely) by transport
		} else {
			r.AddErr(erp, 0)
		}
		return erp // NOTE: non-nil signals transport to terminate
	}

	return nil
}

// as xact.Peer
func (r *XactTCB) RecvCtrl(wid, sid, opcode string, body []byte) error {
	if opcode != xact.OpcodeDone || wid != xact.NoneWID || len(body) != 0 || r.dm == nil {
		return fmt.Errorf("%s: unexpected T2T control [%q, %q, body=%d, dm=%t]", r.Name(), wid, opcode, len(body), r.dm != nil)
	}
	return r.sntl.recvDone(sid)
}

func (r *XactTCB) StatusFlags() xact.StatusFlags { return r.sntl.statusFlags() }

func (r *XactTCB) Args() *xreg.TCBArgs { return r.args }

func (r *XactTCB) _name(fromCname, toCname string, numJoggers int) {
	var sb cos.SB
	sb.Init(80)
	sb.WriteString(r.Base.Cname())
	sb.WriteString("-p") // as in: "parallelism"
	sb.WriteInt(numJoggers)
	sb.WriteUint8('-')
	sb.WriteString(fromCname)
	sb.WriteString("=>")
	sb.WriteString(toCname)

	r.nam = sb.String()
}

func (r *XactTCB) String() string { return r.nam }
func (r *XactTCB) Name() string   { return r.nam }

func (r *XactTCB) FromTo() (*meta.Bck, *meta.Bck) {
	return r.args.BckFrom, r.args.BckTo
}

func (r *XactTCB) CtlMsg() string {
	msg := r.ctlmsg
	if msg == "" {
		msg = r.formatCtlMsg(false)
		r.ctlmsg = msg
	}
	if msg == "" {
		return ""
	}

	var sb cos.SB
	sb.Init(len(msg) + ctlMsgBufSize)
	sb.WriteString(msg)
	sb.WriteString("; ")
	sb.WriteString(core.T.String())
	sb.WriteString(": job:[ visited:")
	sb.WriteInt64(r.NumVisits())
	sb.WriteString(" locally-processed:")
	sb.WriteInt64(r.Objs())
	sb.WriteString(" sent:")
	sb.WriteInt64(r.OutObjs())
	sb.WriteString(" received:")
	sb.WriteInt64(r.InObjs())
	sb.WriteString(" copy-err:")
	sb.WriteInt64(r.copyErr.Load())
	sb.WriteString(" chan-full:")
	sb.WriteInt64(r.WorkChanFull())
	sb.WriteString(" pruned:")
	sb.WriteInt64(r.prune.pruned.Load())
	sb.WriteUint8(']')
	return sb.String()
}

func (r *XactTCB) formatCtlMsg(rename bool) string {
	if r.args == nil || r.args.Msg == nil || r.args.BckFrom == nil || r.args.BckTo == nil {
		return ""
	}
	var (
		sb        cos.SB
		msg       = r.args.Msg
		fromCname = r.args.BckFrom.Cname(msg.Prefix)
		toCname   = r.args.BckTo.Cname(msg.Prepend)
		tag       string
	)
	switch {
	case rename:
		tag = "mv "
	case r.Kind() == apc.ActETLBck:
		tag = "etl "
	default:
		tag = "cp "
	}

	sb.Init(ctlMsgBufSize)
	msg.Str(&sb, fromCname, toCname, tag)
	return sb.String()
}

func (r *XactTCB) Snap() (snap *core.Snap) {
	snap = r.Base.NewSnap(r)
	snap.Pack(fs.NumAvail(), r.BckJogRunner.NumWorkers(), r.BckJogRunner.WorkChanFull())

	f, t := r.FromTo()
	snap.SrcBck, snap.DstBck = f.Clone(), t.Clone()
	return
}
