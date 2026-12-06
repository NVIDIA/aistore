// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec

import (
	"errors"
	"fmt"
	"io"
	"sync"
	ratomic "sync/atomic"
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
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

// EC shared streams: lazy open, primary-gated close
// =================================================
//
// One (singleton) Manager per target owns a single pair of transport-stream bundles (transport/bundle):
// * reqBundle  (control)
// * respBundle (slices/replicas/metadata)
// The bundles are shared by every EC bucket and all three EC xaction kinds (Get, Put, Respond).
// They are long-lived target <=> target connections, kept open only while EC is in use on this node.
//
// Opening is permissive and uncoordinated (fail-open). Two external triggers, no gating:
// - primary push: ActOpenEC, sent when EC gets enabled on a bucket;
// - local pull:   incActive(), on every EC xaction's start, plus the global-rebalance pin
//   (see reb/globrun for OpenStreams(true)).
// In addition, installing a Smap that changes this node's EC peer set - membership, or a
// peer's incarnation (see meta.Smap.CompareTargets) - aborts the stale bundles and immediately
// reopens them when there are active users (ListenSmapChanged).
//
// A write to an EC-enabled bucket MUST find streams open - that requirement is met
// right here, on the data path, which is why the proxy does not pre-open per-PUT.
//
// Teardown is gated by two pieces of state; both must agree before streams go down:
//
// _refc - count of everything actively keeping streams up: in-flight EC xactions
//         (incActive / notifyTerm) plus explicit pins (rebalance's OpenStreams(true)
//         / CloseStreams(true)). _refc > 0 is a veto on closing. IsActive() ==
//         (_refc != 0) is also the liveness bit piggy-backed onto keep-alives, so
//         the primary can detect quiescence.
//
// _last - mono-time of the last activity edge: stamped on every _refc transition,
//         up and down, and on every open. IdleTime() = now - _last is a soft
//         hysteresis: even at _refc == 0, streams stay open until a full
//         IdleStreamsTimeout has elapsed since the last edge - so a burst of short
//         xactions, or the drain tail of a long one, is not reaped between ops.
//
// Idle closing abides by the same rule: primary-authority only. The primary decides the
// cluster has gone EC-quiescent and sends ActCloseEC; targets accept it only if not currently
// active (_refc == 0), then defer teardown via housekeeping. Finally, closePending is cleared
// only on a completed close and may be disarmed (i.e, removed from HK) by a later ActOpenEC).
// This idle policy does not apply to a changed peer set: stale streams are aborted
// immediately as a correctness fence, regardless of _refc.

const (
	IdleStreamsTimeout = time.Minute
)

type Manager struct {
	bmd *meta.BMD

	netReq  string // network used to send object request
	netResp string // network used to send/receive slices

	// streams
	reqBundle  ratomic.Pointer[bundle.Streams]
	respBundle ratomic.Pointer[bundle.Streams]

	// stream-bundle (atomic) state
	_last         atomic.Int64
	mu            sync.Mutex
	closePending  atomic.Bool
	_refc         atomic.Int32
	smapVer       int64 // last Smap checked for the current stream bundle
	bundleEnabled bool
}

var (
	ECM        *Manager
	errSkipped = errors.New("skipped") // CT is skipped due to EC unsupported for the content type
)

// interface guard
var _ meta.Slistener = (*Manager)(nil)

func initManager() error {
	ECM = &Manager{
		netReq:  cmn.NetIntraControl,
		netResp: cmn.NetIntraData,
		bmd:     core.T.Bowner().Get(),
	}
	// EC `trnames` (ReqStreamName, RespStreamName) are constants, receive handlers static
	// skip Rx timeout until shared-stream recovery is covered (see xact/xs/TODO.md)
	if err := transport.Handle(ReqStreamName, ECM.recvRequest, true /*skipRxTimeout*/); err != nil {
		return err
	}
	ECM.setLast()
	return transport.Handle(RespStreamName, ECM.recvResponse, true /*skipRxTimeout*/) // install EC handler => transport demux
}

func (mgr *Manager) req() *bundle.Streams  { return mgr.reqBundle.Load() }
func (mgr *Manager) resp() *bundle.Streams { return mgr.respBundle.Load() }

func (*Manager) String() string { return "ec-manager" }

func (mgr *Manager) setLast()                         { mgr._last.Store(mono.NanoTime()) }
func (mgr *Manager) IdleTime(now int64) time.Duration { return time.Duration(now - mgr._last.Load()) }

func (mgr *Manager) BeginClosePending() bool { return mgr.closePending.CAS(false, true) }
func (mgr *Manager) EndClosePending()        { mgr.closePending.Store(false) }

func (mgr *Manager) IsActive() bool { return mgr._refc.Load() != 0 }

func (mgr *Manager) incActive(xctn core.Xact) {
	mgr._refc.Inc()
	mgr.OpenStreams(false)
	notif := &xact.NotifXact{
		Base: nl.Base{When: core.UponTerm, F: mgr.notifyTerm},
		Xact: xctn,
	}
	xctn.AddNotif(notif)
}

func (mgr *Manager) notifyTerm(core.Notif, error, bool) {
	rc := mgr._refc.Dec()
	mgr.setLast()
	debug.Assert(rc >= 0, "rc: ", rc)
}

func cbReq(hdr *transport.ObjHdr, _ io.ReadCloser, _ any, err error) {
	if err != nil {
		nlog.Errorln("failed to request", hdr.Cname(), "err: [", err, "]")
	}
}

func (mgr *Manager) ListenSmapChanged() {
	mgr.mu.Lock() // ----------------
	if !mgr.bundleEnabled {
		mgr.mu.Unlock()
		return
	}

	smap := core.T.Sowner().Get()
	if mgr.smapVer == smap.Version {
		mgr.mu.Unlock()
		return
	}
	req, resp, stale := mgr.bundlesStale(smap)
	if !stale {
		mgr.smapVer = smap.Version
		mgr.mu.Unlock()
		return
	}

	mgr.bundleEnabled = false
	reopen := mgr._refc.Load() != 0
	mgr.mu.Unlock() // ----------------

	mgr.abortStale(req, resp, smap)

	// Long-lived EC demand xactions survive membership changes. Keep their
	// shared streams available, now using the already-installed current Smap.
	if reopen {
		mgr.OpenStreams(false /*with refc*/)
	}
}

func (mgr *Manager) OpenStreams(withRefc bool) {
	if withRefc {
		mgr._refc.Inc()
	}
	mgr.setLast()

retry:
	mgr.mu.Lock()
	smap := core.T.Sowner().Get()
	if mgr.bundleEnabled {
		if mgr.smapVer == smap.Version {
			mgr.mu.Unlock()
			return
		}
		req, resp, stale := mgr.bundlesStale(smap)
		if !stale {
			mgr.smapVer = smap.Version
			mgr.mu.Unlock()
			return
		}

		// Listener delivery is asynchronous. An EC operation can get here after
		// Smap installation but before ListenSmapChanged; repair synchronously.
		mgr.bundleEnabled = false
		mgr.mu.Unlock()
		mgr.abortStale(req, resp, smap)
		goto retry
	}
	nlog.InfoDepth(1, core.T.String(), "ECM", apc.ActOpenEC)

	var (
		client      = transport.NewIntraDataClient()
		config      = cmn.GCO.Get()
		compression = config.EC.Compression
		extraReq    = transport.Extra{
			Parent:      &transport.Parent{SentCB: cbReq},
			Compression: compression,
			SbundleMult: config.EC.SbundleMult,
			Config:      config,
			Smap:        smap,
		}
	)
	reqSbArgs := bundle.Args{
		Extra:  &extraReq,
		Net:    mgr.netReq,
		Trname: ReqStreamName,
	}
	respSbArgs := bundle.Args{
		Trname: RespStreamName,
		Net:    mgr.netResp,
		Extra: &transport.Extra{
			Compression: compression,
			SbundleMult: config.EC.SbundleMult,
			Config:      config,
			Smap:        smap,
		},
	}

	mgr.reqBundle.Store(bundle.New(client, reqSbArgs))
	mgr.respBundle.Store(bundle.New(client, respSbArgs))

	mgr.bundleEnabled = true
	mgr.smapVer = smap.Version
	mgr.mu.Unlock()
}

// both bundles are constructed from the same Smap; CompareTargets covers all networks
func (mgr *Manager) bundlesStale(current *meta.Smap) (req, resp *bundle.Streams, stale bool) {
	req, resp = mgr.req(), mgr.resp()
	debug.Assert(req != nil)
	debug.Assert(resp != nil)
	debug.Func(func() {
		debug.Assert(req.Smap().Version == resp.Smap().Version, req.Smap().Version, " vs ", resp.Smap().Version)
	})
	stale = !req.Smap().CompareTargets(current)
	return
}

func (*Manager) abortStale(req, resp *bundle.Streams, current *meta.Smap) {
	nlog.Infof("%s ECM: EC peer set changed - aborting stale streams (Smap v%d => v%d)",
		core.T, req.Smap().Version, current.Version)
	req.Close(false)
	resp.Close(false)
}

func (mgr *Manager) CloseStreams(justRefc bool) bool {
	if justRefc {
		rc := mgr._refc.Dec()
		debug.Assert(rc >= 0, rc)
		mgr.setLast()
		return true
	}

	mgr.mu.Lock() // ----------------
	if rc := mgr._refc.Load(); rc != 0 {
		debug.Assert(rc > 0, rc)
		mgr.mu.Unlock()
		return false
	}
	if !mgr.bundleEnabled {
		mgr.mu.Unlock()
		return true
	}

	mgr.bundleEnabled = false
	req, resp := mgr.req(), mgr.resp()
	mgr.mu.Unlock() // ----------------

	nlog.InfoDepth(1, core.T.String(), "ECM", apc.ActCloseEC)
	debug.Assert(req != nil)
	debug.Assert(resp != nil)
	req.Close(false)
	resp.Close(false)
	return true
}

func (mgr *Manager) NewGetXact(bck *cmn.Bck) *XactGet         { return newGetXact(bck, mgr) }
func (mgr *Manager) NewPutXact(bck *cmn.Bck) *XactPut         { return newPutXact(bck, mgr) }
func (mgr *Manager) NewRespondXact(bck *cmn.Bck) *XactRespond { return newRespondXact(bck, mgr) }

func (*Manager) RestoreBckGetXact(bck *meta.Bck) *XactGet {
	xctn, err := _renewXact(bck, apc.ActECGet)
	debug.AssertNoErr(err) // TODO: handle, here and elsewhere
	return xctn.(*XactGet)
}

func (*Manager) RestoreBckPutXact(bck *meta.Bck) *XactPut {
	xctn, err := _renewXact(bck, apc.ActECPut)
	debug.AssertNoErr(err)
	return xctn.(*XactPut)
}

func (*Manager) RestoreBckRespXact(bck *meta.Bck) *XactRespond {
	xctn, err := _renewXact(bck, apc.ActECRespond)
	debug.AssertNoErr(err)
	return xctn.(*XactRespond)
}

func _renewXact(bck *meta.Bck, kind string) (core.Xact, error) {
	rns := xreg.RenewBucketXact(kind, bck, xreg.Args{})
	if rns.Err != nil {
		return nil, rns.Err
	}

	xctn := rns.Entry.Get()
	if rns.IsNew() {
		xact.GoRunW(xctn)
	}
	return xctn, nil
}

// A function to process command requests from other targets
// (note: ObjHdr and its fields must be consumed synchronously)
func (mgr *Manager) recvRequest(hdr *transport.ObjHdr, objReader io.Reader, err error) error {
	defer transport.FreeRecv(objReader)
	if err != nil {
		nlog.Errorf("request failed: %v", err)
		return err
	}
	// check if the header contains a valid request
	if len(hdr.Opaque) == 0 {
		err := fmt.Errorf("invalid header: [%+v]", hdr)
		nlog.Errorln(err)
		return err
	}

	unpacker := cos.NewUnpacker(hdr.Opaque)
	iReq := intraReq{}
	if err := unpacker.ReadAny(&iReq); err != nil {
		nlog.Errorf("failed to unmarshal request: %v", err)
		return err
	}

	// command requests should not have a body, but if it has,
	// the body must be drained to avoid errors
	if hdr.ObjAttrs.Size != 0 {
		n, err := io.Copy(io.Discard, objReader)
		if err != nil && !cos.IsOkEOF(err) {
			nlog.Errorf("failed to read request body: %v", err)
			return err
		}
		debug.Assert(n == 0, "command requests should not have a body: ", n)
	}
	bck := meta.CloneBck(&hdr.Bck)
	if err = bck.Init(core.T.Bowner()); err != nil {
		switch {
		case cmn.IsErrBckNotFound(err):
			return nil // bucket deleted; keep the shared stream alive
		case cmn.IsErrRemoteBckNotFound(err):
			// Remote bucket may not be present in BMD; continue.
		default:
			nlog.Errorf("failed to init bucket %s: %v", bck.String(), err)
			return err
		}
	}
	xctn := mgr.RestoreBckRespXact(bck)
	xctn.dispatchReq(iReq, hdr, bck)
	return nil
}

// A function to process big chunks of data (replica/slice/meta) sent from other targets
// (note: ObjHdr and its fields must be consumed synchronously)
func (mgr *Manager) recvResponse(hdr *transport.ObjHdr, objReader io.Reader, err error) error {
	defer transport.DrainAndFreeReader(objReader)
	if err != nil {
		nlog.Errorln("failed to receive response:", err)
		return err
	}
	// check if the request is valid
	if len(hdr.Opaque) == 0 {
		err := fmt.Errorf("invalid header: [%+v]", hdr)
		nlog.Errorln(err)
		return err
	}

	unpacker := cos.NewUnpacker(hdr.Opaque)
	iReq := intraReq{}
	if err := unpacker.ReadAny(&iReq); err != nil {
		nlog.Errorln("failed to unpack request:", err)
		return err
	}
	bck := meta.CloneBck(&hdr.Bck)
	if err := bck.Init(core.T.Bowner()); err != nil {
		switch {
		case cmn.IsErrBckNotFound(err):
			return nil // bucket deleted; keep the shared stream alive
		case cmn.IsErrRemoteBckNotFound(err):
			// Remote bucket may not be present in BMD; continue.
		default:
			nlog.Errorln(err)
			return err
		}
	}
	switch hdr.Opcode {
	case reqPut:
		xctn := mgr.RestoreBckRespXact(bck)
		xctn.IncPending()
		xctn.dispatchResp(iReq, hdr, objReader)
		xctn.DecPending()
	case respPut:
		// Process the request even if the number of targets is insufficient
		// (might've started when we had enough)
		xctn := mgr.RestoreBckGetXact(bck)
		xctn.dispatchResp(iReq, hdr, bck, objReader)
	default:
		debug.Assertf(false, "unknown EC response action %d", hdr.Opcode)
	}
	return nil
}

// EncodeObject generates slices using Reed-Solom algorithm:
//   - lom - object to encode
//   - intra - if true, it is internal request and has low priority
//   - cb - optional callback that is called after the object is encoded
func (mgr *Manager) EncodeObject(lom *core.LOM, cb onFin) error {
	if !lom.ECEnabled() {
		return ErrorECDisabled
	}
	cs := fs.Cap()
	if err := cs.Err(); err != nil {
		return err
	}
	req := allocateReq(ActSplit, lom.LIF())
	req.IsCopy = IsECCopy(lom.Lsize(), &lom.Bprops().EC)
	if cb != nil {
		req.rebuild = true
		req.Callback = cb
	}

	mgr.RestoreBckPutXact(lom.Bck()).encode(req, lom)

	return nil
}

func (mgr *Manager) CleanupObject(lom *core.LOM) {
	if !lom.ECEnabled() {
		return
	}
	debug.AssertFunc(func() bool { return lom.FQN != "" && lom.Mountpath().Path != "" })
	req := allocateReq(ActDelete, lom.LIF())
	mgr.RestoreBckPutXact(lom.Bck()).cleanup(req, lom)
}

// reject new EC requests and clear pending ones
func (mgr *Manager) disableBck(bck *meta.Bck) {
	mgr.RestoreBckGetXact(bck).ClearRequests()
	mgr.RestoreBckPutXact(bck).ClearRequests()
}

// start accepting EC requests again
// (enable and disable control messages share a channel, preserving their order)
func (mgr *Manager) enableBck(bck *meta.Bck) {
	mgr.RestoreBckGetXact(bck).EnableRequests()
	mgr.RestoreBckPutXact(bck).EnableRequests()
}

// apply EC enable/disable transitions from the current BMD
func (mgr *Manager) BMDChanged() error {
	newBMD := core.T.Bowner().Get()
	oldBMD := mgr.bmd
	if newBMD.Version <= oldBMD.Version {
		return nil
	}
	mgr.bmd = newBMD

	for provider, namespaces := range newBMD.Providers {
		oldNamespaces := oldBMD.Providers[provider]
		for nsUname, buckets := range namespaces {
			oldBuckets := oldNamespaces[nsUname]
			for name, nprops := range buckets {
				oprops, present := oldBuckets[name]
				if present {
					if oprops.EC.Enabled == nprops.EC.Enabled {
						continue
					}
				} else if !nprops.EC.Enabled {
					continue
				}
				nbck := meta.NewBck(name, provider, cmn.ParseNsUname(nsUname), nprops)
				if nprops.EC.Enabled {
					mgr.enableBck(nbck)
				} else {
					mgr.disableBck(nbck)
				}
			}
		}
	}
	return nil
}

func (mgr *Manager) Recover(lom *core.LOM) error {
	if !lom.ECEnabled() {
		return ErrorECDisabled
	}
	cs := fs.Cap()
	if err := cs.Err(); err != nil {
		return err
	}

	req := allocateReq(ActRestore, lom.LIF())
	// restore must not replace a destination that changes after this point
	req.baseline, _ = replicaFileInfo(lom)
	errCh := make(chan error) // unbuffered
	req.ErrCh = errCh
	xctn := mgr.RestoreBckGetXact(lom.Bck())
	xctn.decode(req, lom)

	// wait here
	return <-errCh
}
