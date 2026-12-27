// Package core provides core metadata and in-cluster API
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package core

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
)

type (
	// ReadResp represents the status, attributes, and reader of an object from the source provider
	// - Ecode 200 (http.StatusOK): the object is successfully retrieved; content available in `R`.
	// - Ecode 204 (http.StatusNoContent): object has already been delivered directly to `daddr`, R is nil.
	// 	- ref: https://www.rfc-editor.org/rfc/rfc9110.html#name-204-no-content
	ReadResp struct {
		R      cos.ReadOpenCloser // Reader for the object content, may be nil if already delivered
		OAH    cos.OAH
		Err    error
		Ecode  int
		Remote bool
	}
	// GetROC defines a function that retrieves an object based on the given `lom` and flags.
	// If `Pipeline` are provided, the implementation may choose to deliver the object directly,
	// in which case the returned ReadResp will have R = nil and Ecode = 204.
	//
	// Implementations include:
	// - `core.DefaultGetROC`: fetches from local or remote backend
	// - `etl.HTTPCommunicator.OfflineTransform`: fetches transformed object from ETL pod through HTTP response
	// - `etl.statefulCommnicator.Transform`: fetches transformed object from ETL pod through WebSocket message
	ETLArgs struct {
		TransformArgs string          // optional and ETL-specific; can be used to indicate transformation on a per-object basis
		Pipeline      apc.ETLPipeline // intermediate ETL pod's address or destination target's address for direct put
	}
	GetROC func(lom *LOM, latestVer, sync bool, args *ETLArgs) ReadResp

	PutWOC func(lom *LOM, latestVer, sync bool, woc io.WriteCloser, args *ETLArgs) (written int64, ecode int, err error)

	// returned by lom.CheckRemoteMD
	CRMD struct {
		Err      error
		ObjAttrs *cmn.ObjAttrs
		ErrCode  int
		Eq       bool
	}
)

type (
	deferROC struct {
		cos.ReadOpenCloser
		lif LIF
	}
)

func (r *deferROC) Close() (err error) {
	err = r.ReadOpenCloser.Close()
	r.lif.Unlock(false)
	return
}

// is called under rlock; unlocks on fail
// NOTE: compare w/ lom.Open() returning cos.LomReader
func (lom *LOM) NewDeferROC(loaded bool) (cos.ReadOpenCloser, error) {
	lh, err := lom.NewHandle(loaded)
	if err == nil {
		return &deferROC{lh, lom.LIF()}, nil
	}
	lom.Unlock(false)
	return nil, cmn.NewErrFailedTo(T, "open", lom.Cname(), err)
}

func (lom *LOM) GetROC(latestVer, sync bool) (resp ReadResp) {
	bck := lom.Bck()

	lom.Lock(false)
	lom.SetAtimeUnix(time.Now().UnixNano())
	loadErr := lom.Load(false /*cache it*/, true /*locked*/)

	// loaded: check ver
	if loadErr == nil {
		if latestVer || sync {
			debug.Func(func() { debug.Assert(bck.IsRemote(), bck.String()) }) // caller's responsibility
			crmd := lom.CheckRemoteMD(true /* rlocked*/, sync, nil /*origReq*/)
			if crmd.Err != nil {
				lom.Unlock(false)
				resp.Err, resp.Ecode = crmd.Err, crmd.ErrCode
				if !cos.IsNotExist(crmd.Err, crmd.ErrCode) {
					resp.Err = cmn.NewErrFailedTo(T, "head-latest", lom.Cname(), crmd.Err)
				}
				return resp
			}
			if !crmd.Eq {
				// version changed
				lom.Unlock(false)
				goto remote // ---->
			}
		}

		resp.R, resp.Err = lom.NewDeferROC(true) // keeping lock, reading local
		resp.OAH = lom
		return resp
	}

	lom.Unlock(false)
	if !cos.IsNotExist(loadErr) {
		resp.Err = cmn.NewErrFailedTo(T, "ldp-load", lom.Cname(), loadErr)
		return resp
	}
	if !bck.IsRemote() {
		resp.Err, resp.Ecode = cos.NewErrNotFound(T, lom.Cname()), http.StatusNotFound
		return resp
	}

remote:
	// this remote path returns remote reader lock-free
	// it is the caller's responsibility to (w-lock) it, if need be
	//
	// uncache and drop custom MD map (as GetObjReader assigns into it)
	lom.UncacheDel()

	// GetObjReader and return remote (object) reader and the respective cmn.ObjAttrs
	// (compare w/ T.GetCold)
	// TODO: pass the job's BackendCtx so that abort interrupts backend token waits
	res := T.Backend(bck).GetObjReader(context.Background(), lom, 0, 0)

	if res.Err != nil {
		resp.Err, resp.Ecode = res.Err, res.ErrCode
		return resp
	}

	oah := &cmn.ObjAttrs{
		Cksum:    res.ExpCksum,
		CustomMD: lom.GetCustomMD(),
		Atime:    lom.AtimeUnix(),
		Size:     res.Size,
	}
	resp.OAH = oah
	resp.Remote = true

	// [NOTE] ref 6079834
	// non-trivial limitation: this reader cannot be transmitted to
	// multiple targets (where we actually rely on real re-opening);
	// current usage: tcb/tco
	resp.R = cos.NopOpener(res.R)
	return resp
}

func GetDefaultROC(lom *LOM, latestVer, sync bool, _ *ETLArgs) ReadResp {
	return lom.GetROC(latestVer, sync)
}

// NOTE:
// - [PRECONDITION]: `versioning.validate_warm_get` || QparamLatestVer
// - [Sync] when Sync option is used (via bucket config and/or `sync` argument) caller MUST take wlock or rlock
// - [MAY] delete remotely-deleted (non-existing) object and increment associated stats counter
//
// also returns `NotFound` after removing local replica - the Sync option
func (lom *LOM) CheckRemoteMD(locked, sync bool, origReq *http.Request) (res CRMD) {
	bck := lom.Bck()
	if !bck.HasVersioningMD() {
		// nothing to do with: in-cluster ais:// bucket, or a remote one
		// that doesn't provide any versioning metadata
		return CRMD{Eq: true}
	}

	oa, ecode, err := T.HeadCold(context.Background(), lom, origReq)
	if err == nil {
		e := lom.CheckEq(oa)
		if !lom.IsFeatureSet(feat.DisableColdGET) || e == nil {
			debug.Assert(ecode == 0, ecode)
			return CRMD{ObjAttrs: oa, Eq: e == nil, ErrCode: ecode}
		}
		// Cold Get disabled and metadata doesn't match, so we must treat
		// it as if the object doesn't really exist.
		err = cmn.NewErrRemoteMetadataMismatch(e)
		ecode = http.StatusNotFound
	} else if ecode == http.StatusNotFound {
		err = cos.NewErrNotFound(T, lom.Cname())
	}

	if !locked {
		// return info (neq and, possibly, not-found), and be done
		return CRMD{ObjAttrs: oa, ErrCode: ecode, Err: err}
	}

	// rm remotely-deleted
	if cos.IsNotExist(err, ecode) && (lom.VersionConf().Sync || sync) {
		errDel := lom.RemoveObj(locked /*force through rlock*/)
		if errDel != nil {
			ecode, err = 0, errDel
		} else {
			// TODO -- FIXME: cannot import `stats.VlabBucket`; optimize or remove
			vlabs := map[string]string{"bucket": lom.Bck().Cname("")}
			T.StatsUpdater().IncWith(RemoteDeletedDelCount, vlabs)
		}
		debug.Assert(err != nil)
		return CRMD{ErrCode: ecode, Err: err}
	}

	lom.Uncache()
	return CRMD{ObjAttrs: oa, ErrCode: ecode, Err: err}
}

func (lom *LOM) LoadLatest(latest bool) (oa *cmn.ObjAttrs, deleted bool, err error) {
	oa, ecode, err := lom.LoadLatestWithStatus(latest)
	return oa, ecode == http.StatusNotFound, err
}

// return the backend status on error (zero for a local miss)
func (lom *LOM) LoadLatestWithStatus(latest bool) (oa *cmn.ObjAttrs, ecode int, err error) {
	debug.Func(func() { debug.Assert(lom.IsLocked() > apc.LockNone, "must be locked: ", lom.Cname()) })

	err = lom.Load(true /*cache it*/, true /*locked*/)
	if !latest || (err != nil && !cmn.IsErrObjNought(err)) {
		return nil, 0, err
	}

	res := lom.CheckRemoteMD(true /*locked*/, false /*synchronize*/, nil /*origReq*/)
	if res.Eq {
		debug.AssertNoErr(res.Err)
		return nil, 0, err // no versioning metadata => return load err as is
	}
	if err == nil { // undo lom.Load
		lom.UncacheDel()
	}
	if res.Err != nil {
		if cos.IsNotExist(res.Err, res.ErrCode) {
			return nil, http.StatusNotFound, res.Err
		}
		return nil, res.ErrCode, res.Err
	}
	return res.ObjAttrs, 0, nil
}
