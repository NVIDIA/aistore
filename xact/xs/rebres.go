// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"context"
	"fmt"
	"math"
	"sync"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs/mpather"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

// rebalance & resilver xactions

const fmtpend = "%s: rebalance[%s] is "

type (
	rebFactory struct {
		xctn *Rebalance
		xreg.RenewBase
	}
	resFactory struct {
		xctn *Resilver
		xreg.RenewBase
	}

	Rebalance struct {
		Args *xreg.RebArgs
		xact.Base

		// CtlMsg
		ctl struct {
			mu   sync.Mutex
			sb   cos.SB                   // guarded by ctl.mu when refreshed
			fn   func(core.Xact, *cos.SB) // guarded by ctl.mu; installed by reb.Run
			last int64                    // last-refresh mono nanos
		}
		NerrECMD atomic.Int64 // failed EC metadata updates (see reb.receiveCT)
	}
	Resilver struct {
		Args   *xreg.ResArgs
		jgroup ratomic.Pointer[mpather.Jgroup]
		xact.Base
		Nbusy   atomic.Int64
		nvisits atomic.Int64
	}
)

// interface guard
var (
	_ core.Xact      = (*Rebalance)(nil)
	_ xreg.Renewable = (*rebFactory)(nil)

	_ core.Xact      = (*Resilver)(nil)
	_ xreg.Renewable = (*resFactory)(nil)
)

var _rebID atomic.Int64

///////////////
// Rebalance //
///////////////

func (*rebFactory) New(args xreg.Args, _ *meta.Bck) xreg.Renewable {
	return &rebFactory{RenewBase: xreg.RenewBase{Args: args}}
}

func (p *rebFactory) Start() (err error) {
	p.xctn, err = newRebalance(p)
	return err
}

func (*rebFactory) Kind() string     { return apc.ActRebalance }
func (p *rebFactory) Get() core.Xact { return p.xctn }

func (p *rebFactory) WhenPrevIsRunning(prevEntry xreg.Renewable) (wpr xreg.WPR, err error) {
	prev := prevEntry.(*rebFactory)
	if prev.Args.UUID == p.Args.UUID {
		return xreg.WprUse, nil
	}

	//
	// NOTE: we always abort _previous_ (via `reb._preempt`) prior to starting a new one
	//
	nlog.Errorln(core.T.String(), "unexpected when-prev-running call:", prev.Args.UUID, p.Args.UUID)

	ic, ec := xact.S2RebID(p.Args.UUID)
	if ec != nil {
		nlog.Errorln("FATAL:", p.Args.UUID, ec)
		return xreg.WprAbort, ec // (unlikely)
	}
	ip, ep := xact.S2RebID(prev.Args.UUID)
	if ep != nil {
		nlog.Errorln("FATAL:", prev.Args.UUID, ep)
		return xreg.WprAbort, ep
	}
	debug.Assert(ip <= ic, "curr ", p.Args.UUID, "> prev ", prev.Args.UUID)
	return xreg.WprAbort, nil
}

func newRebalance(p *rebFactory) (xreb *Rebalance, err error) {
	xreb = &Rebalance{}

	xreb.Args = p.Args.Custom.(*xreg.RebArgs)
	debug.Assert(xreb.Args != nil)

	// init
	xreb.InitBase(context.Background(), p.Args.UUID, p.Kind(), nil)

	// ID
	id, err := xact.S2RebID(p.Args.UUID)
	if err != nil {
		return nil, err
	}
	rebID := _rebID.Load()
	if rebID > id {
		return nil, fmt.Errorf(fmtpend+"old", core.T.String(), p.Args.UUID)
	}
	if rebID == id {
		return nil, fmt.Errorf(fmtpend+"current", core.T.String(), p.Args.UUID)
	}
	_rebID.Store(id)

	// init CtlMsg
	debug.Assert(xreb.Args.CtlMsg != nil)
	xreb.ctl.fn = xreb.Args.CtlMsg
	xreb.ctl.sb.Init(ctlMsgBufSize)
	xreb.writeStatic(&xreb.ctl.sb)

	return xreb, nil
}

//
// CtlMsg begin ---------------------------------------
//

const (
	ctlMsgRefreshIval = 10 * time.Second // coarse refresh must be enough for `ais show job`
)

func (xreb *Rebalance) FinalCtlMsg() {
	xreb.ctl.mu.Lock()
	xreb.refreshLocked()
	xreb.ctl.last = math.MaxInt64 // sentinel
	xreb.ctl.mu.Unlock()
}

// implementation (via xreb.ctl.fn) - in reb/ctlmsg.go
// e.g.: "t[xyz]:<fin-streams> done trav:<1s post-trav:2s fin:46s fin-streams:12s errs:3"
func (xreb *Rebalance) CtlMsg() string {
	xreb.ctl.mu.Lock()

	if last := xreb.ctl.last; last != math.MaxInt64 {
		now := mono.NanoTime()
		if now-last >= int64(ctlMsgRefreshIval) {
			xreb.refreshLocked()
			xreb.ctl.last = now
		}
	}

	// safe enough here: refresh is serialized and throttled, and callers
	// consume CtlMsg immediately
	s := xreb.ctl.sb.String()
	xreb.ctl.mu.Unlock()
	return s
}

// must hold ctl.mu
func (xreb *Rebalance) refreshLocked() {
	xreb.ctl.sb.Reset(ctlMsgBufSize, false)
	xreb.writeStatic(&xreb.ctl.sb)
	if xreb.ctl.fn != nil {
		xreb.ctl.fn(xreb, &xreb.ctl.sb)
	}
}

func (xreb *Rebalance) writeStatic(sb *cos.SB) {
	if xreb.Args.Bck != nil {
		sb.WriteString(xreb.Args.Bck.Cname(xreb.Args.Prefix))
	}
	fl := xreb.Args.Flags
	if fl == 0 {
		return
	}
	if sb.Len() > 0 {
		sb.WriteString(", ")
	}
	sb.WriteString("flags:")
	first := true
	if fl&xact.FlagLatestVer != 0 {
		first = false
		sb.WriteString("latest")
		fl &^= xact.FlagLatestVer
	}
	if fl&xact.FlagSync != 0 {
		if !first {
			sb.WriteUint8(',')
		}
		first = false
		sb.WriteString("sync")
		fl &^= xact.FlagSync
	}
	if fl&xact.FlagRemoveMisplaced != 0 {
		if !first {
			sb.WriteUint8(',')
		}
		first = false
		sb.WriteString("cleanup")
		fl &^= xact.FlagRemoveMisplaced
	}
	if fl != 0 {
		if !first {
			sb.WriteUint8(',')
		}
		sb.WriteString("0x")
		sb.WriteUint64Base(uint64(fl), 16)
	}
}

func (xreb *Rebalance) Snap() (snap *core.Snap) {
	snap = xreb.Base.NewSnap(xreb)
	snap.CtlMsg = xreb.CtlMsg()
	return
}

//
// CtlMsg end ---------------------------------------
//

func (*Rebalance) Run(*sync.WaitGroup) { debug.Assert(false) }

func (xreb *Rebalance) RebID() int64 {
	id, err := xact.S2RebID(xreb.ID())
	debug.AssertNoErr(err)
	return id
}

//////////////
// Resilver //
//////////////

func (*resFactory) New(args xreg.Args, _ *meta.Bck) xreg.Renewable {
	return &resFactory{RenewBase: xreg.RenewBase{Args: args}}
}

func (p *resFactory) Start() error {
	p.xctn = newResilver(p)
	return nil
}

func (*resFactory) Kind() string                                       { return apc.ActResilver }
func (p *resFactory) Get() core.Xact                                   { return p.xctn }
func (*resFactory) WhenPrevIsRunning(xreg.Renewable) (xreg.WPR, error) { return xreg.WprAbort, nil }

func newResilver(p *resFactory) (xres *Resilver) {
	xres = &Resilver{}
	xres.InitBase(context.Background(), p.UUID(), p.Kind(), nil /*bck*/)

	xres.Args = p.Args.Custom.(*xreg.ResArgs)
	debug.Assert(xres.Args != nil)

	return xres
}

func (*Resilver) Run(*sync.WaitGroup) { debug.Assert(false) }

func (xres *Resilver) SetJgroup(jgroup *mpather.Jgroup) { xres.jgroup.Store(jgroup) }

func (xres *Resilver) CtlMsg() string {
	var (
		jgroup  = xres.jgroup.Load()
		nvisits = xres.nvisits.Load()
		sb      cos.SB
	)
	sb.Init(64)

	// visited so far
	if jgroup != nil {
		nvisits = jgroup.NumVisits()
		xres.nvisits.Store(nvisits)
	}
	if nvisits > 0 {
		sb.WriteString("visited:")
		sb.WriteInt64(nvisits)
	}

	// skipped busy
	if n := xres.Nbusy.Load(); n > 0 {
		if sb.Len() > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString("skipped-busy:")
		sb.WriteInt64(n)
	}
	return sb.String()
}

func (xres *Resilver) String() string {
	if xres == nil {
		return "<xres-nil>"
	}
	return xres.Base.String()
}

func (xres *Resilver) Snap() *core.Snap { return xres.Base.NewSnap(xres) }
