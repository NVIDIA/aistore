// Package bundle provides multi-streaming transport with the functionality
// to dynamically (un)register receive endpoints, establish long-lived flows, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package bundle

import (
	"errors"
	"io"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/xact"
)

// Data Mover (DM): a _bundle_ of streams (this target => other target) with atomic reg, open, and broadcast help

type (
	bp struct {
		client  transport.Client
		recv    transport.RecvObj
		streams *Streams
		trname  string
		net     string // empty defaults to cmn.NetIntraData; use cmn.NetIntraControl for ACKs and similar
	}
	// additional (and optional) params for new data mover instance
	Extra struct {
		// generic knobs { multiplier, burst, ... } from the parent xaction
		cmn.XactConf
		// extra
		RecvAck          transport.RecvObj
		Config           *cmn.Config
		Smap             *meta.Smap // TODO: xactions to pass
		SizePDU          int32
		MaxHdrSize       int32
		SkipRxTimeout    bool // opt out of read deadlines; see ../README.md#stream-lifecycle-and-read-deadlines
		SkipGenericStats bool // if true, DM does not auto-increment In/OutObjs - caller does
	}
	// data mover is an easy-to-use stream bundle
	DM struct {
		parent *transport.Parent // optional: (parent xaction, term-cb, sent-cb)
		data   bp                // data
		ack    bp                // ACKs and control
		Extra                    // (embed)
		owt    cmn.OWT
		stage  struct {
			regmtx sync.Mutex
			regged atomic.Bool
			opened atomic.Bool
			laterx atomic.Bool
			unregg atomic.Bool // in UnregRecv
			skipQu atomic.Bool // skip Rx quiesce in UnregRecv
		}
	}
)

// In re `owt` (below): data mover passes it to the target's `PutObject`
// to properly finalize received payload.
// For DMs that do not create new objects (e.g, rebalance) `owt` should
// be set to `OwtMigrateRepl`; all others are expected to have `OwtPut` (see e.g, CopyBucket).

func NewDM(trname string, recvCB transport.RecvObj, owt cmn.OWT, extra Extra) *DM {
	dm := &DM{}
	dm.init(trname, recvCB, owt, extra)
	return dm
}

func (dm *DM) init(trname string, recvCB transport.RecvObj, owt cmn.OWT, extra Extra) {
	debug.Assert(extra.Config != nil)

	dm.owt = owt
	dm.Extra = extra
	if dm.Compression == "" {
		dm.Compression = apc.CompressNever
	}

	// data
	dm.data.trname, dm.data.recv = trname, recvCB
	if dm.data.net == "" {
		dm.data.net = cmn.NetIntraData
	}
	debug.Assert(dm.data.net == cmn.NetIntraData || dm.data.net == cmn.NetIntraControl)
	dm.data.client = transport.NewIntraDataClient()

	// ack
	if dm.ack.net == "" {
		dm.ack.net = cmn.NetIntraControl
	}
	debug.Assert(dm.ack.net == cmn.NetIntraData || dm.ack.net == cmn.NetIntraControl)
	dm.ack.recv = extra.RecvAck
	if !dm.useACKs() {
		return
	}
	dm.ack.trname = "ack." + trname
	dm.ack.client = transport.NewIntraDataClient()
}

func (dm *DM) useACKs() bool { return dm.ack.recv != nil }
func (dm *DM) NetD() string  { return dm.data.net }
func (dm *DM) NetC() string  { return dm.ack.net }
func (dm *DM) OWT() cmn.OWT  { return dm.owt }

// xaction that drives and utilizes this data mover
func (dm *DM) SetXact(xctn core.Xact) {
	if dm.parent == nil {
		dm.parent = &transport.Parent{}
	}
	dm.parent.Xact = xctn
}
func (dm *DM) xctn() core.Xact {
	if dm.parent == nil {
		return nil
	}
	return dm.parent.Xact
}

// RegRecv: register user's receive-data (and, optionally, receive-ack) wrappers.
func (dm *DM) RegRecv() error {
	dm.stage.regmtx.Lock()
	defer dm.stage.regmtx.Unlock()

	if dm.stage.regged.Load() {
		return errors.New("duplicated reg: " + dm.String())
	}
	if err := transport.Handle(dm.data.trname, dm.wrapRecvData, dm.SkipRxTimeout); err != nil {
		return err
	}

	if dm.useACKs() {
		if err := transport.Handle(dm.ack.trname, dm.wrapRecvACK, dm.SkipRxTimeout); err != nil {
			if nerr := transport.Unhandle(dm.data.trname); nerr != nil {
				nlog.Errorln("FATAL:", err, "[ nested:", nerr, dm.String(), "]")
				debug.AssertNoErr(nerr)
			}
			return err
		}
	}

	dm.stage.regged.Store(true)
	return nil
}

func (dm *DM) UnregRecv() {
	if dm == nil {
		return
	}

	dm.stage.regmtx.Lock()
	if !dm.stage.regged.Load() {
		dm.stage.regmtx.Unlock()
		nlog.WarningDepth(1, "duplicated unreg:", dm.String())
		return
	}

	// only one UnregRecv() goes through
	if !dm.stage.unregg.CAS(false, true) {
		dm.stage.regmtx.Unlock()
		nlog.WarningDepth(1, "duplicated unreg:", dm.String())
		return
	}

	xctn := dm.xctn()
	if xctn != nil && !dm.stage.skipQu.Load() {
		// quiesce outside locks
		dm.stage.regmtx.Unlock()
		timeout := dm.Config.Transport.QuiesceTime.D()
		// on abort, give in-flight Rx one more interval if inbound has been active
		if dm.quiesce(timeout) == core.QuiAborted && dm.stage.laterx.CAS(true, false) {
			time.Sleep(cos.ProbingFrequency(timeout))
		}
		dm.stage.regmtx.Lock()
	}
	defer dm.stage.regmtx.Unlock()

	if err := transport.Unhandle(dm.data.trname); err != nil {
		nlog.ErrorDepth(1, err, "[", dm.data.trname, dm.String(), "]")
	}
	if dm.useACKs() {
		if err := transport.Unhandle(dm.ack.trname); err != nil {
			nlog.ErrorDepth(1, err, "[", dm.ack.trname, dm.String(), "]")
		}
	}

	dm.stage.regged.Store(false)
	dm.stage.unregg.Store(false)
	dm.stage.skipQu.Store(false)
}

// all peers finished sending, each after graceful close (in-band fin)
// UnregRecv therefore skips the Rx quiesce
func (dm *DM) SkipRxQuiesce() {
	dm.stage.skipQu.Store(true)
}

// `dm.stage.opened` is bracketed inside `regged`
func (dm *DM) IsOpen() bool {
	return dm.stage.opened.Load()
}

func (dm *DM) Open() {
	// data
	extra := &transport.Extra{
		Config:      dm.Config,
		Smap:        dm.Extra.Smap,
		Compression: dm.XactConf.Compression,
		XactBurst:   dm.XactConf.Burst,
		SbundleMult: dm.XactConf.SbundleMult,
		SizePDU:     dm.SizePDU,
		MaxHdrSize:  dm.MaxHdrSize,
	}
	dataArgs := Args{
		Net:    dm.data.net,
		Trname: dm.data.trname,
		Extra:  extra,
	}
	dataArgs.Extra.Parent = dm.parent
	dm.data.streams = New(dm.data.client, dataArgs)

	// acks back (optional)
	if dm.useACKs() {
		ackArgs := Args{
			Net:    dm.ack.net,
			Trname: dm.ack.trname,
			Extra:  &transport.Extra{Config: dm.Config, Smap: dm.Extra.Smap},
		}
		ackArgs.Extra.Parent = dm.parent
		dm.ack.streams = New(dm.ack.client, ackArgs)
	}

	dm.stage.opened.Store(true)
	nlog.Infoln(dm.String(), "is open")
}

// return the version of Smap used to establish this data mover's streams
// (callers can use it to send xaction control messages to the same set of peers)
func (dm *DM) Smap() *meta.Smap {
	debug.AssertFunc(func() bool { return dm.stage.opened.Load() }, "must be open")
	return dm.data.streams.Smap()
}

func (dm *DM) String() string {
	s := "pre-or-post-"
	switch {
	case dm.stage.opened.Load():
		s = "open-"
	case dm.stage.regged.Load():
		s = "reg-" // reg-ed handlers, not open yet tho
	}
	if dm.data.streams == nil {
		return "dm-" + s + "no-streams"
	}
	if dm.data.streams.usePDU() {
		return "dm-pdu-" + s + dm.data.streams.trname
	}
	return "dm-" + s + dm.data.streams.trname
}

// quiesce *local* Rx
func (dm *DM) quiesce(d time.Duration) core.QuiRes {
	return dm.xctn().Quiesce(d, dm.quicb)
}

// stop on abort, otherwise finish the data and ACK streams and return any failure
func (dm *DM) Close(err error) error {
	if dm == nil {
		if cmn.Rom.V(5, cos.ModTransport) {
			nlog.Warningln("Warning: DM is <nil>") // e.g., single-node cluster
		}
		return err
	}
	if !dm.stage.opened.CAS(true, false) {
		// e.g., shared on-demand xaction: TxnAbort from more than one txn
		nlog.Warningln(dm.String(), "not open")
		return nil
	}
	if err == nil {
		if xctn := dm.xctn(); xctn != nil && xctn.IsAborted() {
			err = xctn.AbortErr()
		}
	}
	var (
		gracefully = err == nil
		dataErr    = dm.data.streams.Close(gracefully)
		ackErr     error
	)
	if dm.useACKs() {
		ackErr = dm.ack.streams.Close(gracefully)
	}
	if e := errors.Join(dataErr, ackErr); e != nil {
		// record graceful-close failure (e.g., peer never responding to FIN)
		// (graceful == false: abort and return nil)
		debug.Assert(gracefully)
		if xctn := dm.xctn(); xctn != nil && !xctn.IsAborted() {
			xctn.AddErr(e)
		}
		err = e
	}
	switch {
	case err == nil:
		nlog.Infoln("closed", dm.String())
	case xact.ShouldLogAbort(err, cos.ModTransport):
		nlog.Warningln("closed", dm.String(), "cause:", err)
	}
	return err
}

func (dm *DM) Abort() {
	dm.data.streams.Abort()
	if dm.useACKs() {
		dm.ack.streams.Abort()
	}
	dm.stage.opened.Store(false)
	nlog.Warningln("dm.abort", dm.String())
}

func (dm *DM) Send(obj *transport.Obj, roc cos.ReadOpenCloser, tsi *meta.Snode, xctns ...core.Xact) (err error) {
	var (
		isControl = obj.Hdr.IsControl()
		size      = obj.Size() // -1 when unsized (ie., PDU mode)
	)
	err = dm.data.streams.Send(obj, roc, tsi)

	// xaction Tx stats: data only
	if err == nil && !isControl && !dm.SkipGenericStats && size >= 0 {
		xctn := dm.xctn()
		if len(xctns) > 0 {
			xctn = xctns[0]
		}
		if xctn != nil {
			xctn.OutObjsAdd(1, size)
		}
	}
	return
}

func (dm *DM) ACK(hdr *transport.ObjHdr, cb transport.SentCB, tsi *meta.Snode) error {
	obj := transport.AllocSend()
	obj.Hdr, obj.SentCB = *hdr, cb
	return dm.ack.streams.Send(obj, nil, tsi)
}

func (dm *DM) Notif(hdr *transport.ObjHdr) error {
	obj := transport.AllocSend()
	obj.Hdr = *hdr
	return dm.ack.streams.Send(obj, nil)
}

func (dm *DM) Bcast(obj *transport.Obj, roc cos.ReadOpenCloser) error {
	return dm.data.streams.Send(obj, roc)
}

//
// private
//

func (dm *DM) quicb(time.Duration /*total*/) core.QuiRes {
	xctn := dm.xctn()
	switch {
	case xctn != nil && xctn.IsAborted():
		return core.QuiInactiveCB
	case dm.stage.laterx.CAS(true, false):
		return core.QuiActive
	default:
		return core.QuiInactiveCB
	}
}

func (dm *DM) wrapRecvData(hdr *transport.ObjHdr, reader io.Reader, err error) error {
	// SDM is shared between xactions (with further demux across work items).
	// Per-xaction accounting such as InObjsAdd
	// and `laterx` update happens after WID demux in SDM's recv callback.
	// Skip wrapping here to avoid double-counting.
	if dm.data.trname == SDM.trname() {
		return dm.data.recv(hdr, reader, err)
	}

	// xaction Rx stats: data only
	if !dm.SkipGenericStats && hdr.Bck.Name != "" && hdr.ObjName != "" && !hdr.IsControl() &&
		hdr.ObjAttrs.Size >= 0 /* known size */ {
		if xctn := dm.xctn(); xctn != nil {
			xctn.InObjsAdd(1, hdr.ObjAttrs.Size)
		}
	}
	// NOTE: in re (hdr.ObjAttrs.Size < 0) see transport.UsePDU()

	dm.stage.laterx.Store(true)
	return dm.data.recv(hdr, reader, err)
}

func (dm *DM) wrapRecvACK(hdr *transport.ObjHdr, reader io.Reader, err error) error {
	dm.stage.laterx.Store(true)
	return dm.ack.recv(hdr, reader, err)
}
