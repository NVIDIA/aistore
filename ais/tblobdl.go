// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"context"
	"fmt"
	"net/http"
	"strconv"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xs"
)

// return done=false when the caller should continue with regular GET
func (t *target) getBlob(w http.ResponseWriter, r *http.Request, dpq *dpq, lom *core.LOM,
	thresh string, explicit, s3conds bool) (done bool, ecode int, err error) {
	var minSize int64
	if thresh != "" {
		if minSize, err = strconv.ParseInt(thresh, 10, 64); err != nil {
			return true, http.StatusBadRequest, fmt.Errorf("blob-downloader: failed to parse %s=%s: %w",
				apc.HdrBlobThreshold, thresh, err)
		}
		if minSize < 0 {
			return true, http.StatusBadRequest, fmt.Errorf("blob-downloader: invalid %s=%s: expecting a non-negative value",
				apc.HdrBlobThreshold, thresh)
		}
	}
	if !explicit && minSize == 0 {
		return false, 0, nil
	}

	if r.Header.Get(cos.HdrRange) != "" || dpq.isArch() {
		if explicit {
			return true, http.StatusBadRequest, fmt.Errorf("blob-downloader: %s cannot be combined with range read or archive extraction",
				apc.HdrBlobDownload)
		}
		return false, 0, nil
	}
	if !lom.Bck().IsRemote() {
		return true, http.StatusBadRequest, fmt.Errorf("blob-downloader is not supported for local buckets: %s", lom.Bck().Cname(""))
	}

	if lom.IsFeatureSet(feat.DisableColdGET) {
		return false, 0, nil // regular GET serves warm objects and rejects cold misses
	}

	var msg apc.BlobMsg
	if err := msg.FromHeader(r.Header); err != nil {
		return true, http.StatusBadRequest, err
	}
	// apc.QparamLatestVer via api.GetArgs or bck.VersionConf().ValidateWarmGet
	msg.LatestVer = _validateWarmGet(lom, dpq.latestVer)

	// lock, check latest, HEAD(obj), blob-download
	var (
		args = &core.BlobParams{
			Context:       r.Context(),
			RespWriter:    w, // NOTE: make a blocking call
			Lom:           lom,
			Msg:           &msg,
			BlobThreshold: max(minSize, core.MinBlobDlGetSize),
			Parent:        xs.BlobParentGET,
		}
		resp  = &rsphdr{hdr: w.Header(), lom: lom, s3: dpq.isS3, ctype: true}
		conds = cos.Ternary(s3conds, r.Header, nil)
	)
	xid, ecode, err := t.blobdlLocked(args, resp, conds)
	if err == nil {
		if ecode != 0 { // 304 or 412
			writeS3ReadCond(w, r, resp.oa, *resp.v, ecode)
			return true, 0, nil
		}
		return xid != "", 0, nil
	}

	admission := xs.IsErrBlobDlAdmission(err)
	switch {
	case xs.IsErrBlobDlOneChunk(err) || (admission && !explicit):
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Infoln("GET", lom.Cname(), "falling back to regular GET:", err)
		}
		return false, 0, nil
	case admission:
		ecode = http.StatusTooManyRequests
		err = cmn.NewErrTooManyRequests(err, ecode)
	case cmn.IsErrBusy(err):
		ecode = http.StatusConflict
	}
	if xid != "" {
		// already streaming - avoid a second response
		nlog.Warningln("GET", lom.Cname(), "via blob-download["+xid+"]:", err)
		err = nil
	}
	return true, ecode, err
}

// compare running the same via (generic) t.xstart
// the caller owns retry/fallback policy for this terminal outcome.
func (t *target) blobdlBackground(params *core.BlobParams, oa *cmn.ObjAttrs) (string, core.Xact, error) {
	debug.Func(func() { debug.Assert(params.RespWriter == nil) })
	// destination is concatenated onto a mountpath (reject traversal)
	if err := cos.ValidateOname(params.Lom.ObjName); err != nil {
		return "", nil, fmt.Errorf("%s: %w", badBlobRequest, err)
	}
	if err := t.checkBlobdlCap(); err != nil {
		return "", nil, err
	}

	if oa != nil {
		if params.BlobThreshold > 0 && oa.Size < params.BlobThreshold {
			return "", nil, nil
		}
		return t.blobdlWlock(params, oa)
	}

	// TODO:
	// compare this background rlock -> unlock -> wlock sequence with
	// blobdlLocked's GET-path lock upgrade, and consider converging the two
	lom, latestVer := params.Lom, params.Msg.LatestVer
	if !lom.TryLock(false) {
		return "", nil, cmn.NewErrBusy("blob", lom.Cname())
	}

	oa, deleted, err := lom.LoadLatest(latestVer)
	lom.Unlock(false)

	// w/ assorted returns
	switch {
	case deleted: // remotely
		debug.Assert(latestVer && err != nil)
		return "", nil, err
	case oa != nil:
		debug.Assert(latestVer && err == nil)
		// not latest
	case err == nil:
		return "", nil, nil // nothing to do
	case !cmn.IsErrObjNought(err):
		return "", nil, err
	}

	if oa == nil {
		oa, _, err = t.HeadCold(context.Background(), lom, nil /*origReq*/)
		if err != nil {
			return "", nil, err
		}
	}

	if params.BlobThreshold > 0 && oa.Size < params.BlobThreshold {
		// below threshold, not qualified for blob-download
		return "", nil, nil
	}
	return t.blobdlWlock(params, oa)
}

// w-lock, re-check presence, and start:
// - the caller qualified this download without holding the w-lock
// - present and latest-ver: the caller's `oa` predates the w-lock
// - an empty xid ("") with no error => nothing to do
func (t *target) blobdlWlock(params *core.BlobParams, oa *cmn.ObjAttrs) (string, core.Xact, error) {
	lom := params.Lom
	if !lom.TryLock(true) {
		return "", nil, cmn.NewErrBusy("blob", lom.Cname())
	}

	switch err := lom.Load(false /*cache it*/, true /*locked*/); {
	case err == nil:
		if !params.Msg.LatestVer {
			lom.Unlock(true)
			return "", nil, nil // present
		}
		res := lom.CheckRemoteMD(true /*locked*/, false /*sync*/, nil /*origReq*/) // HeadCold
		if res.Eq {
			lom.Unlock(true)
			return "", nil, nil // nothing to do
		}
		if res.Err != nil {
			lom.Unlock(true)
			return "", nil, res.Err // (incl. remotely deleted)
		}
		oa = res.ObjAttrs // current remote
	case !cmn.IsErrObjNought(err):
		lom.Unlock(true)
		return "", nil, err
	}
	return t._blobdl(params, oa, nil)
}

// qualify under rlock, then upgrade and hold the wlock through the download
// - 304 or 412: return the remote validators in resp
// - empty xid without status or error: fall back to regular GET
func (t *target) blobdlLocked(params *core.BlobParams, resp *rsphdr, conds http.Header) (xid string, ecode int, err error) {
	debug.Func(func() { debug.Assert(params.RespWriter != nil && resp != nil && resp.hdr != nil) })
	var uplock *_uplock
	lom := params.Lom

	// policy: an explicit blob GET fails w/ ErrBusy when there's a write in progress
	if !lom.TryLock(false) {
		return "", 0, cmn.NewErrBusy("blob", lom.Cname())
	}
	debug.Func(func() { debug.Assert(lom.IsLocked() == apc.LockRead) })

do:
	oa, ecode, err := lom.LoadLatestWithStatus(params.Msg.LatestVer)
	switch {
	case oa != nil:
		debug.Func(func() { debug.Assert(params.Msg.LatestVer && err == nil) })
		// remotely newer
	case err == nil:
		lom.Unlock(false)
		return "", 0, nil // the object is already warm and can be served directly
	case ecode != 0 || !cmn.IsErrObjNought(err):
		lom.Unlock(false)
		return "", ecode, err
	default:
		oa, ecode, err = t.HeadCold(context.Background(), lom, nil /*origReq*/)
		if err != nil {
			lom.Unlock(false)
			return "", ecode, err
		}
	}
	if params.BlobThreshold > 0 && oa.Size < params.BlobThreshold {
		lom.Unlock(false)
		return "", 0, nil
	}

	if conds != nil {
		v := s3.GetValidators(oa)
		status, ready := s3.EvalColdReadConds(conds, v)
		if !ready || (status == 0 && !canPinBlob(lom.Bck().RemoteBck().Provider, oa)) {
			lom.Unlock(false)
			return "", 0, nil
		}
		resp.oa, resp.v = oa, &v // respond with the evaluated validators
		if status != 0 {
			lom.Unlock(false)
			return "", status, nil
		}
	}

	if err := t.checkBlobdlCap(); err != nil {
		lom.Unlock(false)
		return "", http.StatusInsufficientStorage, err
	}

	// see the `goi.lom.UpgradeLock()` path in tgtobj.go
	if !lom.UpgradeLock() {
		if uplock == nil {
			uplock = newUplock(cmn.GCO.Get(), mono.NanoTime())
			nlog.Warningln(uplockWarn, lom.String())
		}
		if err = uplock.do(lom); err != nil {
			lom.Unlock(false)
			return "", 0, err
		}
		goto do
	}
	xid, _, err = t._blobdl(params, oa, resp)
	return xid, 0, err
}

// a conditional GET must pin every range to the revision checked by HEAD
func canPinBlob(provider string, oa *cmn.ObjAttrs) bool {
	var pin core.ObjPin
	pin.Init(provider, oa)
	switch provider {
	case apc.AWS:
		return pin.ETag != "" || pin.Version != ""
	case apc.GCP:
		return pin.Version != ""
	case apc.AIS:
		return oa.Version() != "" // see AISbp.GetObjReader
	case apc.Azure, apc.OCI:
		return pin.ETag != ""
	default:
		return false
	}
}

// returns an empty xid ("") if nothing to do
// the caller owns retry/fallback policy for this terminal outcome.
// rsphdr: GET response header (nil when not via GET)
func (t *target) _blobdl(params *core.BlobParams, oa *cmn.ObjAttrs, rsphdr *rsphdr) (string, core.Xact, error) {
	debug.Func(func() {
		debug.Assertf(params.Lom.IsLocked() == apc.LockWrite,
			"%s must be w-locked (have %d)", params.Lom.Cname(), params.Lom.IsLocked())
	})
	xid := cos.GenUUID()
	rns := xs.RenewBlobDl(xid, params, oa)
	if !rns.IsNew() { // only a newly registered xaction may be started below
		if cmn.IsErrXactUsePrev(rns.Err) {
			rns.Err = cmn.NewErrBusy("blob", params.Lom.Cname())
		}
		return "", nil, rns.Err
	}

	xblob := rns.Entry.Get().(*xs.XactBlobDl)
	notif := &xact.NotifXact{
		Base: nl.Base{When: core.UponTerm, Dsts: []string{equalIC}, F: t.notifyTerm},
		Xact: xblob,
	}
	if params.TermCB != nil {
		notif.F = params.TermCB // (no IC)
	}
	xblob.AddNotif(notif)
	// a) via x-start, x-blob-download
	if params.RespWriter == nil {
		xact.GoRunW(xblob)
		return xblob.ID(), xblob, nil
	}
	// b) via GET (blocking w/ simultaneous transmission)
	debug.Func(func() { debug.Assert(rsphdr != nil && rsphdr.lom == params.Lom) })
	// Admission succeeded: object size is known and can now be published in response headers.
	rsphdr.oa, rsphdr.size = oa, oa.Size
	rsphdr.set()
	xblob.Run(nil)
	return xblob.ID(), nil, blobdlTermErr(xblob)
}

func (t *target) checkBlobdlCap() error {
	cs := fs.Cap()
	if cs.Err() != nil {
		cs = t.oos(cmn.GCO.Get())
	}
	return cs.Err()
}

func blobdlTermErr(xblob *xs.XactBlobDl) error {
	if err := xblob.AbortErr(); err != nil {
		return err
	}
	return xblob.Err()
}
