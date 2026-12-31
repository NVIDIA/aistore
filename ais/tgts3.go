// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
)

const fmtErrBckObj = "invalid %s request: expecting bucket and object (names) in the URL, have %v"

// [METHOD] /s3
func (t *target) s3Handler(w http.ResponseWriter, r *http.Request) {
	if cmn.Rom.V(5, cos.ModS3) {
		nlog.Infoln("s3Handler", t.String(), r.Method, r.URL)
	}

	apiItems, err := t.parseURL(w, r, apc.URLPathS3.L, 0, true)
	if err != nil {
		return
	}
	dpq := dpqAlloc()
	defer dpqFree(dpq)
	if err := dpq.parse(r.URL.RawQuery); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Code: s3.ErrCodeInvalidArgument})
		return
	}
	dpq.isS3 = true

	if ecode, err := t.checkObjVerb(r, dpq); err != nil {
		code := s3.ErrCodeInvalidRequest
		if ecode == http.StatusUnauthorized || ecode == http.StatusForbidden {
			ecode = http.StatusForbidden // S3 uses 403 AccessDenied, not 401
			code = s3.ErrCodeAccessDenied
		}
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode, Code: code})
		return
	}
	if len(apiItems) == 0 {
		// GET /s3 ListBuckets is currently proxy-local (see p.s3Handler); target-side root requests are unsupported.
		s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Req, Code: s3.ErrCodeInvalidRequest})
		return
	}

	// [backward compatibility] pre-5.3 proxies may redirect unsupported object subresources
	if len(apiItems) > 1 {
		for key := range dpq.m {
			if s3.RejectObjSub(w, r, apiItems, key) {
				return
			}
		}
	}

	switch r.Method {
	case http.MethodHead:
		t.headObjS3(w, r, apiItems, dpq)
	case http.MethodGet:
		t.getObjS3(w, r, apiItems, dpq)
	case http.MethodPut:
		t.putCopyMpt(w, r, dpq, apiItems)
	case http.MethodDelete:
		if dpq.has(s3.QparamMptUploadID) {
			t.abortMptS3(w, r, dpq, apiItems)
		} else {
			t.delObjS3(w, r, apiItems)
		}
	case http.MethodPost:
		t.postObjS3(w, r, apiItems, dpq)
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPost)
		return
	}
}

// PUT /s3/<bucket-name>/<object-name>
// [switch] mpt | put | copy
func (t *target) putCopyMpt(w http.ResponseWriter, r *http.Request, dpq *dpq, items []string) {
	cs := fs.Cap()
	if cs.IsOOS() {
		s3.WriteErr(w, r, s3.ErrInfo{Err: cs.Err(), Status: http.StatusInsufficientStorage})
		return
	}
	bck, ecode, err := meta.InitByNameOnly(items[0], t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	// handle AWS chunked content encoding (sigv4-streaming)
	if s3.IsAwsChunked(r) {
		s3.HandleAwsChunked(r)
	}

	switch {
	case dpq.has(s3.QparamMptPartNo) && dpq.has(s3.QparamMptUploadID):
		if r.Header.Get(cos.S3HdrObjSrc) != "" {
			// TODO:
			// copy another object (or its range) => part of the specified multipart upload.
			// (ref https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html)
			err := errors.New("UploadPartCopy not implemented yet")
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusNotImplemented})
			return
		}
		if cmn.Rom.V(5, cos.ModS3) {
			nlog.Infoln("putPartMpt", bck.String(), items, dpq.m)
		}
		t.putPartMptS3(w, r, dpq, bck, items)
	case r.Header.Get(cos.S3HdrObjSrc) == "":
		objName, errN := s3.JoinValidateOname(w, r, items)
		if errN != nil {
			return
		}
		lom := core.AllocLOM(objName)
		t.putObjS3(w, r, bck, lom, dpq)
		core.FreeLOM(lom)
	default:
		t.copyObjS3(w, r, items)
	}
}

// Copy object (maybe from another bucket)
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
// Note:
// S3 copy object API use the "destination" bucket in the URL path, but AIStore target use "source" bucket
// we need this extra `copyObjS3` handler at target to address the translation
func (t *target) copyObjS3(w http.ResponseWriter, r *http.Request, items []string) {
	// NOTE: may differ from the proxy-parsed object name - see s3.ParseCopyObjSrc
	srcBck, objSrc, versionID, err := s3.ParseCopyObjSrc(r.Header.Get(cos.S3HdrObjSrc))
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Code: s3.ErrCodeInvalidArgument})
		return
	}
	if versionID != "" {
		s3.WriteErr(w, r, s3.ErrCopyVersion(versionID))
		return
	}
	// src
	bckSrc, ecode, err := meta.InitByNameOnly(srcBck, t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	if err := cos.ValidateOname(objSrc); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	if err := bckSrc.Init(t.owner.bmd); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	lom := core.AllocLOM(objSrc)
	defer core.FreeLOM(lom)
	if err := lom.InitBck(bckSrc); err != nil {
		if cmn.IsErrRemoteBckNotFound(err) {
			t.BMDVersionFixup(r)
			err = lom.InitBck(bckSrc)
		}
		if err != nil {
			s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		}
		return
	}

	// dst
	bckTo, ecode, err := meta.InitByNameOnly(items[0], t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}

	// NOTE: lom will be safely loaded, locked, unlocked during the call
	objNameTo, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	config := cmn.GCO.Get()
	ecode, err = t.copyObject(lom, bckTo, objNameTo, nil /*dpq*/, config)
	if err != nil {
		if err == cmn.ErrSkip || ecode == http.StatusNotFound {
			err := cos.NewErrNotFound(t, lom.Cname())
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusNotFound, Code: s3.NoSuchKey})
		} else {
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		}
		return
	}

	// TODO -- FIXME: remote (source) get stats (t.rgetstats)

	var cksumValue string
	if cksum := lom.Checksum(); cksum != nil && cksum.Type() == cos.ChecksumMD5 {
		cksumValue = cksum.Value()
	}
	result := s3.CopyObjectResult{
		LastModified: cos.FormatNanoTime(lom.AtimeUnix(), cos.ISO8601),
		ETag:         cksumValue,
	}
	sgl := t.gmm.NewSGL(0)
	result.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

func (t *target) putObjS3(w http.ResponseWriter, r *http.Request, bck *meta.Bck, lom *core.LOM, dpq *dpq) {
	if err := lom.InitBck(bck); err != nil {
		if cmn.IsErrRemoteBckNotFound(err) {
			t.BMDVersionFixup(r)
			err = lom.InitBck(bck)
		}
		if err != nil {
			s3.WriteErr(w, r, s3.ErrInfo{Err: err})
			return
		}
	}
	if err := setS3ObjMetadata(lom, r.Header); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusBadRequest, Code: s3.ErrCodeInvalidArgument})
		return
	}
	started := time.Now()
	lom.SetAtimeUnix(started.UnixNano())

	poi := allocPOI()
	{
		poi.atime = started.UnixNano()
		poi.t = t
		poi.lom = lom
		poi.config = cmn.GCO.Get()
		poi.skipVC = cmn.Rom.Features().IsSet(feat.SkipVC) || dpq.skipVC // apc.QparamSkipVC
		poi.restful = true
	}
	ecode, err := poi.do(nil /*response hdr*/, r, dpq)
	freePOI(poi)
	if err != nil {
		t.FSHC(err, lom.Mountpath(), lom.FQN)
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
	} else {
		rsphdr := rsphdr{hdr: w.Header(), lom: lom, size: -1, s3: true}
		rsphdr.set()
	}
}

// object metadata shared by PUT and start-mpt
func setS3ObjMetadata(lom *core.LOM, hdr http.Header) error {
	bck := lom.Bck()
	// GCP distinguishes an omitted type (sniff it) from an explicit default.
	if v := hdr.Get(cos.HdrContentType); v != "" && (!cmn.IsDefaultContentType(v) || bck.IsRemoteGCP()) {
		lom.SetCustomKey(cos.HdrContentType, v)
	}
	if !bck.IsAIS() {
		return nil // cloud backends decode their user metadata
	}
	return setS3UserMetadata(lom, hdr)
}

func setS3UserMetadata(lom *core.LOM, hdr http.Header) error {
	metadata := make(cos.StrKVs)
	for k := range hdr {
		if strings.HasPrefix(k, s3.HeaderMetaPrefix) {
			metadata[k] = hdr.Get(k)
		}
	}
	if err := lom.ObjAttrs().AddCustomMD(metadata); err != nil {
		return fmt.Errorf("%s: %w", lom.Cname(), err)
	}
	return nil
}

// GET s3/<bucket-name[/<object-name>]
func (t *target) getObjS3(w http.ResponseWriter, r *http.Request, items []string, dpq *dpq) {
	bucket := items[0]
	bck, ecode, err := meta.InitByNameOnly(bucket, t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}

	if len(items) == 1 && dpq.has(s3.QparamMptUploads) {
		if cmn.Rom.V(5, cos.ModS3) {
			nlog.Infoln("listUploadsMpt", bck.String(), dpq.m)
		}
		t.listUploadsMptS3(w, r, bck, dpq)
		return
	}
	if len(items) < 2 {
		err := fmt.Errorf(fmtErrBckObj, r.Method, items)
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}
	if dpq.has(s3.QparamMptPartNo) {
		if cmn.Rom.V(5, cos.ModS3) {
			nlog.Infoln("getMptPart", bck.String(), objName, dpq.m)
		}
		lom := core.AllocLOM(objName)
		t.getPartMptS3(w, r, bck, lom, dpq)
		core.FreeLOM(lom)
		return
	}
	uploadID := dpq.get(s3.QparamMptUploadID)
	if uploadID != "" {
		if cmn.Rom.V(5, cos.ModS3) {
			nlog.Infoln("listPartsMpt", bck.String(), objName, dpq.m)
		}
		t.listPartsMptS3(w, r, bck, objName, dpq)
		return
	}

	lom := core.AllocLOM(objName)
	lom, ecode, err = t.getObject(w, r, dpq, bck, lom)
	core.FreeLOM(lom)

	if err != nil {
		ei := s3.ErrInfo{Err: err, Status: ecode}
		if cos.IsNotExist(err, ecode) {
			ei.Code = s3.NoSuchKey
		}
		s3.WriteErr(w, r, ei)
	}
}

// HEAD /s3/<bucket-name>/<object-name> (TODO: s3.HdrMptCnt)
// See: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html
func (t *target) headObjS3(w http.ResponseWriter, r *http.Request, items []string, dpq *dpq) {
	bucket := items[0]
	bck, ecode, err := meta.InitByNameOnly(bucket, t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}

	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}
	lom := core.AllocLOM(objName)
	defer core.FreeLOM(lom)
	if err := lom.InitBck(bck); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	var (
		hdr              = w.Header()
		resp             = rsphdr{hdr: hdr, lom: lom, s3: true, ctype: true}
		source    s3.OAH = lom
		op        cmn.ObjAttrs
		v         s3.Validators
		conds     = s3.HasReadConds(r.Header)
		versionID = dpq.get(s3.QparamVersionID)
		lock      = conds || versionID != ""
		cold      bool
	)
	// select the version and read its validators under the same read lock
	if lock {
		lom.Lock(false)
	}
	err = lom.Load(true /*cache it*/, lock /*locked*/)
	if err == nil {
		cold = versionID != "" && !versionMatches(lom.Bck(), lom, versionID)
		if !cold {
			op = *lom.ObjAttrs()
			if conds {
				v = s3.GetValidators(lom)
			}
		}
	}
	if lock {
		lom.Unlock(false)
	}
	if err != nil {
		cold = true
		if !cos.IsNotExist(err) {
			s3.WriteErr(w, r, s3.ErrInfo{Err: err})
			return
		}
		if bck.IsAIS() {
			err := cos.NewErrNotFound(t, lom.Cname())
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusNotFound, Code: s3.NoSuchKey})
			return
		}
	}

	if cold {
		var (
			objAttrs *cmn.ObjAttrs
			ecode    int
			err      error
		)
		if versionID != "" {
			objAttrs, ecode, err = t.headColdVersion(lom, r, versionID, dpq.latestVer)
		} else {
			objAttrs, ecode, err = t.HeadCold(context.Background(), lom, r)
		}
		if err != nil {
			ei := s3.ErrInfo{Err: err, Status: ecode}
			if ecode == http.StatusNotFound {
				ei.Code = s3.NoSuchKey
			}
			s3.WriteErr(w, r, ei)
			return
		}
		op = *objAttrs
		source, resp.oa = &op, &op
		if conds {
			v = s3.GetValidators(source)
		}
	}

	// set s3 response headers
	resp.size = op.Size
	if conds {
		if s3ReadConds(w, r, source, v) {
			return
		}
		resp.v = &v // respond with the validators that passed
	}
	resp.set()

	// - https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingMetadata.html
	// - https://docs.aws.amazon.com/AmazonS3/latest/API/RESTCommonResponseHeaders.html
	if cksum := op.Checksum(); cksum != nil && cksum.Ty() != cos.ChecksumNone {
		// lowercase on the wire (see s3.SetS3Headers)
		hdr[cos.S3MetadataChecksumType] = []string{cksum.Ty()}
		hdr[cos.S3MetadataChecksumVal] = []string{cksum.Val()}
	}
}

// S3 request with preconditions (If-Match et al.)
func (dpq *dpq) s3conds(rhdr http.Header) bool { return dpq.isS3 && s3.HasReadConds(rhdr) }

// HEAD with version ID when the in-cluster copy is absent or differs:
// check the current remote object (latest-ver only) and require an exact match
func (t *target) headColdVersion(lom *core.LOM, r *http.Request, versionID string, latestVer bool) (*cmn.ObjAttrs, int, error) {
	if !_validateWarmGet(lom, latestVer) || s3SignedVersionRead(lom, r) {
		return nil, http.StatusNotImplemented, errVersionNA(versionID)
	}
	// current object: do not forward the (versioned) request
	oa, ecode, err := t.HeadCold(context.Background(), lom, nil)
	if err != nil {
		return nil, ecode, err
	}
	if !versionMatches(lom.Bck(), oa, versionID) {
		return nil, http.StatusNotImplemented, errVersionNA(versionID)
	}
	return oa, 0, nil
}

func writeErrVersionS3(w http.ResponseWriter, r *http.Request, versionID string) {
	s3.WriteErr(w, r, s3.ErrInfo{Err: errVersionNA(versionID), Status: http.StatusNotImplemented})
}

// a backend signature for a specific version cannot authorize a read of the current version
func s3SignedVersionRead(lom *core.LOM, r *http.Request) bool {
	return lom.Bck().IsRemoteS3() && lom.IsFeatureSet(feat.S3PresignedRequest) && s3.HasSignatureV4(r)
}

// GET and HEAD: when a precondition does not hold, write 304 or 412 and return true
func s3ReadConds(w http.ResponseWriter, r *http.Request, oah s3.OAH, v s3.Validators) bool {
	return writeS3ReadCond(w, r, oah, v, s3.EvalReadConds(r.Header, v))
}

func writeS3ReadCond(w http.ResponseWriter, r *http.Request, oah s3.OAH, v s3.Validators, status int) bool {
	switch status {
	case http.StatusNotModified:
		s3.SetS3Headers(w.Header(), oah, v)
		w.WriteHeader(http.StatusNotModified)
	case http.StatusPreconditionFailed:
		s3.WriteErr(w, r, s3.PreconditionFailed())
	default:
		return false
	}
	return true
}

// DELETE /s3/<bucket-name>/<object-name>
func (t *target) delObjS3(w http.ResponseWriter, r *http.Request, items []string) {
	bck, ecode, err := meta.InitByNameOnly(items[0], t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}
	if s3.RejectDeleteConds(w, r) {
		return
	}
	lom := core.AllocLOM(objName)
	defer core.FreeLOM(lom)
	if err := lom.InitBck(bck); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	ecode, err = t.DeleteObject(lom, false)
	if err != nil {
		name := lom.Cname()
		if ecode == http.StatusNotFound {
			err := cos.NewErrNotFound(t, name)
			ei := s3.ErrInfo{Err: err, Status: http.StatusNotFound, Code: s3.NoSuchKey}
			s3.WriteErr(w, r, ei)
		} else {
			err := fmt.Errorf("error deleting %s: %v", name, err)
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		}
		return
	}
	// EC cleanup if EC is enabled
	ec.ECM.CleanupObject(lom)
}

// POST /s3/<bucket-name>/<object-name>
func (t *target) postObjS3(w http.ResponseWriter, r *http.Request, items []string, dpq *dpq) {
	bck, ecode, err := meta.InitByNameOnly(items[0], t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}

	if dpq.has(s3.QparamMptUploads) {
		if cmn.Rom.V(5, cos.ModS3) {
			nlog.Infoln("startMpt", bck.String(), items, dpq.m)
		}
		t.startMptS3(w, r, bck, items)
		return
	}

	if dpq.has(s3.QparamMptUploadID) {
		if cmn.Rom.V(5, cos.ModS3) {
			nlog.Infoln("completeMpt", bck.String(), items, dpq.m)
		}
		t.completeMptS3(w, r, dpq, bck, items)
		return
	}

	err = fmt.Errorf("set query parameter %q to start multipart upload or %q to complete the upload",
		s3.QparamMptUploads, s3.QparamMptUploadID)
	s3.WriteErr(w, r, s3.ErrInfo{Err: err})
}
