//go:build etl

// Package etl provides utilities to initialize and use transformation pods.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package etl

import (
	"context"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/xact/xreg"
)

type (
	factory struct {
		xctn *XactETL
		xreg.RenewBase
	}
)

// interface guard
var _ xreg.Renewable = (*factory)(nil)

func (*factory) New(args xreg.Args, _ *meta.Bck) xreg.Renewable {
	return &factory{RenewBase: xreg.RenewBase{Args: args}}
}

func (p *factory) Start() error {
	debug.AssertFunc(func() bool { return cos.IsValidUUID(p.Args.UUID) }, p.Args.UUID)
	p.xctn = newETL(p)
	return nil
}

func (*factory) Kind() string     { return apc.ActETLInline }
func (p *factory) Get() core.Xact { return p.xctn }

func (*factory) WhenPrevIsRunning(xreg.Renewable) (xreg.WPR, error) {
	// always start a new ETL xaction for each ETL instance initialization
	return xreg.WprKeepAndStartNew, nil
}

// (tests only)

func newETL(p *factory) *XactETL {
	msg, ok := p.Args.Custom.(InitMsg)
	debug.Assert(ok)
	xctn := &XactETL{
		msg:            msg,
		InlineObjErrs:  cos.NewErrs(MaxObjErr),
		offlineObjErrs: make(map[string]*cos.Errs, 4),
		Vlabs: map[string]string{
			stats.VlabXkind:  p.Kind(),
			stats.VlabBucket: "",
		},
	}
	xctn.InitBase(context.Background(), p.Args.UUID, p.Kind(), nil)
	_ = xctn.CtlMsg()
	return xctn
}

func (r *XactETL) Abort(err error) (aborted bool) {
	aborted = r.Base.Abort(err)
	r.Base.Finish() // trigger proxy notification to abort on other targets
	if err := Stop(r.msg.Name(), err); err != nil {
		nlog.Errorln("ETL xaction aborted:", err)
	}
	return aborted
}

func (r *XactETL) AddObjErr(xid string, err *ObjErr) {
	debug.Assert(err != nil)
	r.m.Lock()
	defer r.m.Unlock()

	errs, ok := r.offlineObjErrs[xid]
	if !ok || errs == nil {
		newErrs := cos.NewErrs(MaxObjErr)
		r.offlineObjErrs[xid] = &newErrs
		errs = &newErrs
	}
	errs.Add(err)
}

func (r *XactETL) GetObjErrs(xid string) []error {
	if xid == "" {
		return nil
	}

	r.m.Lock()
	defer r.m.Unlock()

	errs, ok := r.offlineObjErrs[xid]
	if !ok || errs == nil {
		return nil
	}
	return errs.Unwrap()
}
