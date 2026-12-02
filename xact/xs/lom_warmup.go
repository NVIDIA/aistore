// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"sync"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/fs/mpather"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

type (
	llcFactory struct {
		xreg.RenewBase
		xctn *xactLLC
	}
	xactLLC struct {
		xact.BckJog
	}
)

// interface guard
var (
	_ core.Xact      = (*xactLLC)(nil)
	_ xreg.Renewable = (*llcFactory)(nil)
)

////////////////
// llcFactory //
////////////////

func (*llcFactory) New(args xreg.Args, bck *meta.Bck) xreg.Renewable {
	p := &llcFactory{RenewBase: xreg.RenewBase{Args: args, Bck: bck}}
	p.Bck = bck
	return p
}

func (p *llcFactory) Start() error {
	xctn := newXactLLC(p.UUID(), p.Bck)
	p.xctn = xctn
	go xctn.Run(nil)
	return nil
}

func (*llcFactory) Kind() string     { return apc.ActLoadLomCache }
func (p *llcFactory) Get() core.Xact { return p.xctn }

func (*llcFactory) WhenPrevIsRunning(xreg.Renewable) (xreg.WPR, error) { return xreg.WprUse, nil }

/////////////
// xactLLC //
/////////////

func newXactLLC(uuid string, bck *meta.Bck) (r *xactLLC) {
	r = &xactLLC{}
	mpopts := &mpather.JgroupOpts{
		Parent:   r,
		CTs:      []string{fs.ObjCT},
		VisitObj: r.visitObj,
	}
	mpopts.Bck.Copy(bck.Bucket())
	r.BckJog.Init(uuid, apc.ActLoadLomCache, bck, mpopts, cmn.GCO.Get())
	return
}

// cache HRW replicas only (lookups never reach the other mountpaths)
func (*xactLLC) visitObj(lom *core.LOM, _ []byte) error {
	if err := lom.Load(lom.IsHRW() /*cache it*/, false /*locked*/); err != nil {
		if cos.IsNotExist(err) {
			return nil
		}
		return err
	}
	return nil
}

func (r *xactLLC) Run(*sync.WaitGroup) {
	r.BckJog.Run()
	nlog.Infoln(r.Name())
	err := r.BckJog.Wait()
	if err != nil {
		r.AddErr(err)
	}
	r.Finish()
}

func (r *xactLLC) CtlMsg() string {
	nv := r.NumVisits()
	if nv == 0 {
		return ""
	}
	var sb cos.SB
	sb.Init(16)
	sb.WriteString(", visited:")
	sb.WriteInt64(nv)
	return sb.String()
}

func (r *xactLLC) Snap() *core.Snap { return r.Base.NewSnap(r) }
