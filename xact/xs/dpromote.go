// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"os"
	"path/filepath"
	"sync"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/fs/mpather"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

// promotes (i.e., copies) locally accessible (within the cluster) directory => bucket

type (
	proFactory struct {
		xreg.RenewBase
		xctn *XactDirPromote
		args *apc.PromoteArgs
	}
	XactDirPromote struct {
		p       *proFactory
		smap    *meta.Smap
		srcRoot *os.Root
		xact.BckJog
		confirmedFshare bool // set separately in the commit phase prior to Run
	}
)

// interface guard
var (
	_ core.Xact      = (*XactDirPromote)(nil)
	_ xreg.Renewable = (*proFactory)(nil)
)

////////////////
// proFactory //
////////////////

func (*proFactory) New(args xreg.Args, bck *meta.Bck) xreg.Renewable {
	c := args.Custom.(*apc.PromoteArgs)
	p := &proFactory{RenewBase: xreg.RenewBase{Args: args, Bck: bck}, args: c}
	return p
}

func (p *proFactory) Start() error {
	var (
		r      = &XactDirPromote{p: p}
		opts   = mpather.JgroupOpts{Parent: r}
		config = cmn.GCO.Get()
	)
	r.BckJog.Init(p.Args.UUID /*global xid*/, apc.ActPromote, p.Bck, &opts, config)
	p.xctn = r
	return nil
}

func (*proFactory) Kind() string     { return apc.ActPromote }
func (p *proFactory) Get() core.Xact { return p.xctn }

func (*proFactory) WhenPrevIsRunning(xreg.Renewable) (xreg.WPR, error) {
	return xreg.WprKeepAndStartNew, nil
}

////////////////////
// XactDirPromote //
////////////////////

func (r *XactDirPromote) SetFshare(v bool) { r.confirmedFshare = v } // is called before Run()

func (r *XactDirPromote) CtlMsg() string {
	var sb cos.SB
	sb.Init(ctlMsgBufSize)
	r.p.args.Str(&sb)
	return sb.String()
}

func (r *XactDirPromote) Run(wg *sync.WaitGroup) {
	wg.Done()

	dir := r.p.args.SrcFQN
	nlog.Infof("%s(%s)", r.Name(), dir)

	r.smap = core.T.Sowner().Get()
	root, err := os.OpenRoot(apc.PromoteRoot)
	if err != nil {
		r.AddErr(err)
		r.Finish()
		return
	}
	defer root.Close()
	r.srcRoot = root
	err = fs.WalkRoot(root, dir, r.p.args.Recursive, r.walk)
	if err != nil {
		r.AddErr(err)
	}
	r.Finish()
}

func (r *XactDirPromote) walk(fqn string, de fs.DirEntry) error {
	if de.IsDir() {
		return nil
	}
	debug.AssertFunc(func() bool { return filepath.IsAbs(fqn) })
	bck := r.Bck()

	// promote
	args := r.p.args
	objName, err := PrmObjName(fqn, args.SrcFQN, args.ObjName)
	if err != nil {
		return err
	}
	// file share == true: promote only the part of the namespace that "lands" locally
	if r.confirmedFshare {
		si, err := r.smap.HrwObjName2T(bck, objName)
		if err != nil {
			return err
		}
		if si.ID() != core.T.SID() {
			return nil
		}
	}
	params := core.PromoteParams{
		Bck:     bck,
		Xact:    r,
		Config:  r.Config,
		SrcRoot: r.srcRoot,
		PromoteArgs: apc.PromoteArgs{
			SrcFQN:       fqn,
			ObjName:      objName,
			OverwriteDst: args.OverwriteDst,
			DeleteSrc:    args.DeleteSrc,
		},
	}
	// TODO: continue-on-error (unify w/ x-archive)
	ecode, err := core.T.Promote(&params)
	if err != nil {
		if abortBckErr(r, err) {
			return err
		}
		if cos.IsNotExist(err, ecode) {
			err = nil
		}
	}
	if cmn.Rom.V(5, cos.ModXs) {
		nlog.Infof("%s: %s => %s (over=%t, del=%t, share=%t): %v", r.Base.Name(), fqn, bck.Cname(objName),
			args.OverwriteDst, args.DeleteSrc, r.confirmedFshare, err)
	}
	return err
}

func (r *XactDirPromote) Snap() *core.Snap { return r.Base.NewSnap(r) }

//
// destination naming
//

func PrmObjName(objfqn, dirfqn, prefix string) (_ string, err error) {
	var baseName string
	if dirfqn == "" {
		if prefix != "" && !cos.IsLastB(prefix, filepath.Separator) {
			return prefix, nil
		}
		baseName = filepath.Base(objfqn)
	} else {
		baseName, err = filepath.Rel(dirfqn, objfqn)
		if err != nil {
			debug.Assert(false, err, dirfqn, objfqn)
			return "", err
		}
	}
	return prefix + baseName, nil
}
