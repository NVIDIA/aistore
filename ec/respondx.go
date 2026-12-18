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
	"os"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

type (
	rspFactory struct {
		xreg.RenewBase
		xctn *XactRespond
	}
	// Xaction responsible for responding to EC requests of other targets.
	// Should not be stopped if number of known targets is small.
	XactRespond struct {
		xactECBase
	}
)

// interface guard
var (
	_ xact.Demand    = (*XactRespond)(nil)
	_ xreg.Renewable = (*rspFactory)(nil)
)

////////////////
// rspFactory //
////////////////

func (*rspFactory) New(_ xreg.Args, bck *meta.Bck) xreg.Renewable {
	p := &rspFactory{RenewBase: xreg.RenewBase{Bck: bck}}
	return p
}

func (*rspFactory) Kind() string     { return apc.ActECRespond }
func (p *rspFactory) Get() core.Xact { return p.xctn }

func (p *rspFactory) WhenPrevIsRunning(xprev xreg.Renewable) (xreg.WPR, error) {
	debug.Func(func() { debug.Assertf(false, "%s vs %s", p.Str(p.Kind()), xprev) }) // xreg.usePrev() must've returned true
	return xreg.WprUse, nil
}

// construct apc.ActECRespond xaction (EC manager runs it via _renewXact => xact.GoRunW)
func (p *rspFactory) Start() error {
	xec := ECM.NewRespondXact(p.Bck.Bucket())
	xec.DemandBase.Init(cos.GenUUID(), p.Kind(), p.Bck, 0 /*use default*/)
	p.xctn = xec
	return nil
}

/////////////////
// XactRespond //
/////////////////

func newRespondXact(bck *cmn.Bck, mgr *Manager) *XactRespond {
	xctn := &XactRespond{}
	xctn.xactECBase.init(cmn.GCO.Get(), bck, mgr)
	return xctn
}

func (r *XactRespond) Run(gowg *sync.WaitGroup) {
	nlog.Infoln(r.Name())

	ECM.incActive(r)
	gowg.Done()

	ticker := time.NewTicker(r.config.Periodic.StatsTime.D())
	defer ticker.Stop()

	// as of now all requests are equal (TODO: throttle)
	for {
		select {
		case <-ticker.C:
			if s := r.stats.stats().String(); s != "" {
				nlog.Infoln(s)
			}
		case <-r.IdleTimer():
			r.stop()
			return
		case <-r.ChanAbort():
			r.stop()
			return
		}
	}
}

// Utility function to cleanup both object/slice and its meta on the local node
// Used when processing object deletion request
func (*XactRespond) removeObjAndMeta(bck *meta.Bck, objName string, expected *Metadata, bid uint64) error {
	if cmn.Rom.V(4, cos.ModEC) {
		nlog.Infof("Delete request for %s", bck.Cname(objName))
	}

	ct, err := core.NewCTFromBO(bck, objName, fs.ECSliceCT)
	if err != nil {
		return err
	}
	ct.Lock(true)
	defer ct.Unlock(true)
	if bid != 0 && bid != ct.Bck().Props.BID {
		return cmn.NewErrObjDefunct(ct.Cname(), bid, ct.Bck().Props.BID)
	}
	if expected != nil {
		md, err := (CT{ct}).LoadMetafile()
		if cos.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if md.Generation > expected.Generation {
			return nil
		}
	}

	// to be consistent with PUT, object's files are deleted in a reversed
	// order: first Metafile is removed, then Replica/Slice
	// Why: the main object is gone already, so we do not want any target
	// responds that it has the object because it has metafile. We delete
	// metafile that makes remained slices/replicas outdated and can be cleaned
	// up later by LRU or other runner
	for _, contentTy := range []string{fs.ECMetaCT, fs.ObjCT, fs.ECSliceCT} {
		ct, err := core.NewCTFromBO(bck, objName, contentTy)
		if err != nil {
			return err
		}
		if err := os.Remove(ct.FQN()); err != nil && !cos.IsNotExist(err) {
			return fmt.Errorf("error removing %q: %w", ct.Cname(), err)
		}
	}

	return nil
}

func (r *XactRespond) trySendCT(iReq intraReq, hdr *transport.ObjHdr, bck *meta.Bck) error {
	var (
		ct      *core.CT
		md      *Metadata
		objName = hdr.ObjName
	)
	if iReq.meta == nil {
		return fmt.Errorf("EC request for %s has no metadata", objName)
	}
	if cmn.Rom.V(4, cos.ModEC) {
		nlog.Infof("Received request for slice %d of %s", iReq.meta.SliceID, objName)
	}
	if iReq.isSlice {
		var err error
		if ct, err = core.NewCTFromBO(bck, objName, fs.ECSliceCT); err != nil {
			return err
		}
		// rlock: metadata and slice, through transmission (see newSliceResponse)
		ct.Lock(false)
		if md, err = (CT{ct}).LoadMetafile(); err != nil {
			ct.Unlock(false)
			if cos.IsNotExist(err) && fs.IsFntl(objName) {
				if key, ok := hdr.ObjAttrs.GetCustomKey(legacyKey); ok {
					return r.sendLegacyResponse(hdr, bck, key, iReq.meta, true)
				}
			}
			missing := newIntraReq(respPut, nil, bck)
			missing.exists = false
			return r.sendResponse(respPut, hdr, bck, objName, nil, cmn.ObjAttrs{}, missing)
		}
	}
	if ct != nil && (md.Generation != iReq.meta.Generation || md.SliceID == 0) {
		ct.Unlock(false)
		missing := newIntraReq(respPut, nil, bck)
		missing.exists = false
		return r.sendResponse(respPut, hdr, bck, objName, nil, cmn.ObjAttrs{}, missing)
	}

	return r.dataResponse(respPut, hdr, ct, bck, objName, md, iReq.meta)
}

// DispatchReq is responsible for handling request from other targets
func (r *XactRespond) dispatchReq(iReq intraReq, hdr *transport.ObjHdr, bck *meta.Bck) {
	switch hdr.Opcode {
	case reqDel:
		// object cleanup request: delete replicas, slices and metafiles
		if err := r.removeObjAndMeta(bck, hdr.ObjName, iReq.meta, iReq.bid); err != nil {
			err = cmn.NewErrFailedTo(core.T, "delete", bck.Cname(hdr.ObjName), err)
			r.AddErr(err, 0)
		}
	case reqGet:
		err := r.trySendCT(iReq, hdr, bck)
		if err != nil {
			r.AddErr(err, 0)
		}
	default:
		debug.Assert(false, invalOpcode, " ", hdr.Opcode)
		nlog.Errorln(r.Name(), invalOpcode, hdr.Opcode)
	}
}

func (r *XactRespond) dispatchResp(iReq intraReq, hdr *transport.ObjHdr, object io.Reader) {
	switch hdr.Opcode {
	case reqPut:
		// a remote target sent a replica/slice while it was
		// encoding or restoring an object. In this case it just saves
		// the sent replica or slice to a local file along with its metadata

		// Check if the request is valid: it must contain metadata
		var (
			err error
			md  = iReq.meta
		)
		if md == nil {
			nlog.Errorln(core.T.String(), "no metadata for", hdr.Cname())
			return
		}
		if cmn.Rom.V(4, cos.ModEC) {
			nlog.Infof("Got slice=%t from %s (#%d of %s) v%s, cksum: %s", iReq.isSlice, hdr.SID,
				iReq.meta.SliceID, hdr.Cname(), md.ObjVersion, md.CksumValue)
		}

		// the callback owns completion accounting, including a deferred commit
		size, cname := hdr.ObjAttrs.Size, hdr.Cname()
		r.IncPending()
		args := &WriteArgs{
			Reader: object, MD: md.NewPack(), BID: iReq.bid, Generation: md.Generation, Xact: r,
			onCommit: func(err error) {
				defer r.DecPending()
				if errors.Is(err, ErrorNewerGeneration) {
					return
				}
				if err != nil {
					r.AddErr(fmt.Errorf("save %s: %w", cname, err), 0)
					return
				}
				r.ObjsAdd(1, size)
			},
		}
		if iReq.isSlice {
			args.Cksum = hdr.ObjAttrs.Cksum
			_ = WriteSliceAndMeta(hdr, args)
		} else {
			var lom *core.LOM
			lom, err = AllocLomFromHdr(hdr)
			if err != nil {
				args.onCommit(err)
				return
			}
			args.Cksum = hdr.ObjAttrs.Cksum
			_ = WriteReplicaAndMeta(lom, args)
			core.FreeLOM(lom)
		}

	default:
		debug.Assert(false, "opcode", hdr.Opcode)
		nlog.Errorf("Invalid request type: %d", hdr.Opcode)
	}
}

func (r *XactRespond) Stop(err error) { r.Abort(err) }

func (r *XactRespond) stop() {
	r.DemandBase.Stop()
	r.Finish()
}

func (*XactRespond) CtlMsg() string     { return "" }
func (r *XactRespond) Snap() *core.Snap { return r.Base.NewSnap(r) }
