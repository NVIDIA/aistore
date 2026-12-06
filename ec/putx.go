// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec

import (
	"fmt"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

type (
	putFactory struct {
		xreg.RenewBase
		xctn *XactPut
	}
	// Erasure coding runner: accepts requests and dispatches them to
	// a correct mountpath runner. Runner uses dedicated to EC memory manager
	// inherited by dependent mountpath runners
	XactPut struct {
		xactECBase
		xactReqBase
		putJoggers map[string]*putJogger // mountpath joggers for PUT/DEL
	}
	// extended x-ec-put statistics
	ExtECPutStats struct {
		AvgEncodeTime  cos.Duration `json:"ec.encode.ns"`
		AvgDeleteTime  cos.Duration `json:"ec.delete.ns"`
		EncodeCount    int64        `json:"ec.encode.n,string"`
		DeleteCount    int64        `json:"ec.delete.n,string"`
		EncodeSize     int64        `json:"ec.encode.size,string"`
		EncodeErrCount int64        `json:"ec.encode.err.n,string"`
		DeleteErrCount int64        `json:"ec.delete.err.n,string"`
		AvgObjTime     cos.Duration `json:"ec.obj.process.ns"`
		AvgQueueLen    float64      `json:"ec.queue.len.f"`
		IsIdle         bool         `json:"is_idle"`
	}
)

// interface guard
var (
	_ xact.Demand    = (*XactPut)(nil)
	_ xreg.Renewable = (*putFactory)(nil)
)

////////////////
// putFactory //
////////////////

func (*putFactory) New(_ xreg.Args, bck *meta.Bck) xreg.Renewable {
	p := &putFactory{RenewBase: xreg.RenewBase{Bck: bck}}
	return p
}

// construct apc.ActECPut xaction (EC manager runs it via _renewXact => xact.GoRunW)
func (p *putFactory) Start() error {
	xec := ECM.NewPutXact(p.Bck.Bucket())
	xec.DemandBase.Init(cos.GenUUID(), p.Kind(), p.Bck, 0 /*use default*/)
	p.xctn = xec
	return nil
}

func (*putFactory) Kind() string     { return apc.ActECPut }
func (p *putFactory) Get() core.Xact { return p.xctn }

func (p *putFactory) WhenPrevIsRunning(xprev xreg.Renewable) (xreg.WPR, error) {
	debug.Func(func() { debug.Assertf(false, "%s vs %s", p.Str(p.Kind()), xprev) }) // xreg.usePrev() must've returned true
	return xreg.WprUse, nil
}

/////////////
// XactPut //
/////////////

func newPutXact(bck *cmn.Bck, mgr *Manager) *XactPut {
	xctn := &XactPut{}
	xctn.xactECBase.init(cmn.GCO.Get(), bck, mgr)
	xctn.xactReqBase.init()

	// construct all joggers
	avail, disabled := fs.Get()
	xctn.putJoggers = make(map[string]*putJogger, len(avail)+len(disabled))
	for _, mpi := range []fs.MPI{avail, disabled} {
		for _, mi := range mpi {
			xctn.putJoggers[mi.Path] = xctn.newPutJogger(mi)
		}
	}
	return xctn
}

func (r *XactPut) newPutJogger(mi *fs.Mountpath) *putJogger {
	j := &putJogger{
		parent:   r,
		mi:       mi,
		putCh:    make(chan *request, max(cmn.XactBurstDflt, r.config.EC.Burst)),
		xactCh:   make(chan *request, max(cmn.XactBurstDflt, r.config.EC.Burst)),
		commitCh: make(chan struct{}, 1),
	}
	j.adv.Init(
		load.FlMem|load.FlCla|load.FlDsk,
		&load.Extra{Mi: mi, Cfg: r.config.Disk, RW: true /* heavy IO */},
	)
	j.stopCh.Init()
	return j
}

func (r *XactPut) dispatchRequest(req *request, lom *core.LOM) error {
	debug.Assert(req.Action == ActDelete || req.Action == ActSplit, req.Action)
	debug.Assert(req.ErrCh == nil, "ec-put does not support ErrCh")
	if !r.ecRequestsEnabled() {
		return ErrorECDisabled
	}
	switch req.Action {
	case ActSplit:
		r.stats.updateEncode(lom.Lsize())
	case ActDelete:
		r.stats.updateDelete()
	default:
		return fmt.Errorf("%s: invalid action %q", r, req.Action)
	}

	jogger, ok := r.putJoggers[lom.Mountpath().Path]
	if !ok {
		err := errLossMpath(r, lom)
		debug.Assert(false, err)
		r.Abort(err)
		return err
	}
	if cmn.Rom.V(4, cos.ModEC) {
		nlog.Infof("ECPUT (bg queue = %d): dispatching object %s....", len(jogger.putCh), lom)
	}
	if req.rebuild {
		jogger.xactCh <- req
	} else {
		r.stats.updateQueue(len(jogger.putCh))
		jogger.putCh <- req
	}
	return nil
}

func (r *XactPut) Run(gowg *sync.WaitGroup) {
	nlog.Infoln(r.Name())

	var wg sync.WaitGroup
	for _, jog := range r.putJoggers {
		wg.Add(1)
		go jog.run(&wg)
	}

	ECM.incActive(r)
	gowg.Done()

	ticker := time.NewTicker(r.config.Periodic.StatsTime.D())
	r.mainLoop(ticker)
	ticker.Stop()
	wg.Wait()
	// not closing stream bundles as they are shared across EC xactions
	r.Finish()
}

func (r *XactPut) mainLoop(ticker *time.Ticker) {
	for {
		select {
		case <-ticker.C:
			if cmn.Rom.V(4, cos.ModEC) {
				if s := fmt.Sprintf("%v", r.Snap()); s != "" {
					nlog.Infoln(s)
				}
			}
		case <-r.IdleTimer():
			// It's OK not to notify ecmanager, it'll just have stopped xctn in a map.
			r.stop()
			return
		case msg := <-r.controlCh:
			if msg.Action == ActEnableRequests {
				r.setEcRequestsEnabled()
				break
			}
			debug.Assert(msg.Action == ActClearRequests, msg.Action)

			r.setEcRequestsDisabled()
			r.stop()
			return
		case <-r.ChanAbort():
			r.stop()
			return
		}
	}
}

func (r *XactPut) Stop(err error) { r.Abort(err) }

func (r *XactPut) stop() {
	r.DemandBase.Stop()
	for _, jog := range r.putJoggers {
		jog.stop()
	}

	// Don't close bundles, they are shared between bucket's EC actions
	r.Finish()
}

// Encode schedules FQN for erasure coding process
func (r *XactPut) encode(req *request, lom *core.LOM) {
	now := time.Now()
	req.putTime, req.tm = now, now
	if err := r.dispatchRequest(req, lom); err != nil {
		nlog.Errorf("failed to encode %s: %v", lom, err)
		freeReq(req)
	}
}

// Cleanup deletes all object slices or copies after the main object is removed
func (r *XactPut) cleanup(req *request, lom *core.LOM) {
	now := time.Now()
	req.putTime, req.tm = now, now

	if err := r.dispatchRequest(req, lom); err != nil {
		nlog.Errorf("failed to cleanup %s: %v", lom, err)
		freeReq(req)
	}
}

func (*XactPut) CtlMsg() string { return "" }

func (r *XactPut) Snap() (snap *core.Snap) {
	snap = r.Base.NewSnap(r)

	st := r.stats.stats()
	snap.Ext = &ExtECPutStats{
		AvgEncodeTime:  cos.Duration(st.EncodeTime),
		EncodeSize:     st.EncodeSize,
		EncodeCount:    st.PutReq,
		EncodeErrCount: st.EncodeErr,
		AvgDeleteTime:  cos.Duration(st.DeleteTime),
		DeleteErrCount: st.DeleteErr,
		DeleteCount:    st.DelReq,
		AvgObjTime:     cos.Duration(st.ObjTime),
		AvgQueueLen:    st.QueueLen,
		IsIdle:         r.Pending() == 0,
	}

	snap.Stats.Objs = st.PutReq + st.DelReq // TODO: support in and out
	snap.Stats.Bytes = st.EncodeSize
	return
}
