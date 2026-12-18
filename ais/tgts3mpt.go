// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
)

//
// S3 multipart upload API impl.: all method names with "MptS3" suffix
//

const (
	emptyUploadID          = "empty uploadId"
	maxCompleteMptBodySize = core.MaxChunkCount * cos.KiB // AIStore safety budget for completion XML
)

// Initialize multipart upload.
// - Generate UUID for the upload
// - Return the UUID to a caller
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html
func (t *target) startMptS3(w http.ResponseWriter, r *http.Request, bck *meta.Bck, items []string) {
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	lom := &core.LOM{ObjName: objName}
	err := lom.InitBck(bck)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	if err := setS3ObjMetadata(lom, r.Header); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusBadRequest, Code: s3.ErrCodeInvalidArgument})
		return
	}

	uploadID, err := t.ups.start(r, lom, false /*skipBackend*/)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	result := &s3.InitiateMptUploadResult{Bucket: bck.Name, Key: objName, UploadID: uploadID}

	nlog.Infoln("start", uploadID)

	sgl := t.gmm.NewSGL(0)
	result.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

// PUT a part of the multipart upload.
// Body is empty, everything in the query params and the header.
//
// "Content-MD5" in the part headers seems be to be deprecated:
// either not present (s3cmd) or cannot be trusted (aws s3api).
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html
func (t *target) putPartMptS3(w http.ResponseWriter, r *http.Request, dpq *dpq, bck *meta.Bck, items []string) {
	// 1. parse/validate
	uploadID := dpq.get(s3.QparamMptUploadID)
	if uploadID == "" {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errors.New(emptyUploadID)})
		return
	}
	part := dpq.get(s3.QparamMptPartNo)
	if part == "" {
		err := fmt.Errorf("upload %q: missing part number", uploadID)
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	partNum, err := t.ups.parsePartNum(part)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	// 2. init lom, load/create chunk manifest
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}
	lom := &core.LOM{ObjName: objName}
	if err := lom.InitBck(bck); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	args := partArgs{
		req:      r,
		size:     r.ContentLength,
		reader:   r.Body,
		lom:      lom,
		uploadID: uploadID,
		partNum:  int(partNum),
		isS3:     true,
	}
	etag, ecode, err := t.ups.putPart(&args)
	// convert to s3 error
	if cos.IsNotExist(err) {
		s3.WriteMptErr(w, r, s3.NewErrNoSuchUpload(uploadID, nil), ecode, lom, uploadID)
		return
	}
	if err != nil {
		s3.WriteMptErr(w, r, err, ecode, lom, uploadID)
		return
	}

	// s3 compliance
	if etag != "" {
		w.Header().Set(cos.S3CksumHeader, cmn.QuoteETag(etag))
	}
}

// Complete multipart upload.
// Body contains XML with the list of parts that must be on the storage already.
// 1. Check that all parts from request body present
// 2. Merge all parts into a single file and calculate its ETag
// 3. Return ETag to a caller
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
func (t *target) completeMptS3(w http.ResponseWriter, r *http.Request, dpq *dpq, bck *meta.Bck, items []string) {
	// parse/validate
	uploadID := dpq.get(s3.QparamMptUploadID)
	if uploadID == "" {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errors.New(emptyUploadID)})
		return
	}
	nlog.Infoln("complete", uploadID)

	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	body, ecode, err := s3.ReadBody(r, maxCompleteMptBodySize, "multipart completion body")
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}

	s3PartList, err := s3.DecodeXML[*s3.CompleteMptUpload](body)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusBadRequest})
		return
	}
	if s3PartList == nil || len(s3PartList.Parts) == 0 {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errors.New("no parts"), Status: http.StatusBadRequest})
		return
	}

	lom := &core.LOM{ObjName: objName} // TODO: use core.AllocLOM()
	if err := lom.InitBck(bck); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	// convert s3PartList to aistore native type
	partList := make(apc.MptCompletedParts, 0, len(s3PartList.Parts))
	for _, part := range s3PartList.Parts {
		if part.PartNumber == nil {
			continue
		}
		mptPart := apc.MptCompletedPart{
			PartNumber: int(*part.PartNumber),
		}
		if part.ETag != nil {
			mptPart.ETag = *part.ETag
		}
		partList = append(partList, mptPart)
	}

	cargs := completeArgs{
		r:        r,
		lom:      lom,
		uploadID: uploadID,
		body:     body,
		parts:    partList,
		isS3:     true,
	}
	etag, ecode, err := t.ups.complete(&cargs)
	if err != nil && cargs.uploadClosed {
		s3.WriteErr(w, r, s3.ErrInfo{Err: cargs.closedErr(err), Status: ecode, Code: "InternalError"})
		return
	}
	// convert generic error to s3 error
	if cos.IsNotExist(err) {
		s3.WriteMptErr(w, r, s3.NewErrNoSuchUpload(uploadID, nil), ecode, lom, uploadID)
		return
	}
	if err != nil {
		s3.WriteMptErr(w, r, err, ecode, lom, uploadID)
		return
	}

	// respond
	result := &s3.CompleteMptUploadResult{Bucket: bck.Name, Key: objName, ETag: etag}
	sgl := t.gmm.NewSGL(0)
	result.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	rsphdr := rsphdr{hdr: w.Header(), lom: lom, size: -1, s3: true}
	rsphdr.set()
	sgl.WriteTo2(w)
	sgl.Free()
}

// Abort an active multipart upload.
// Body is empty, only URL query contains uploadID
// 1. uploadID must exists
// 2. Remove all temporary files
// 3. Remove all info from in-memory structs
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html
func (t *target) abortMptS3(w http.ResponseWriter, r *http.Request, dpq *dpq, items []string) {
	bck, ecode, err := meta.InitByNameOnly(items[0], t.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}
	lom := &core.LOM{ObjName: objName}
	if err := lom.InitBck(bck); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	uploadID := dpq.get(s3.QparamMptUploadID)
	ecode, err = t.ups.abort(r, lom, uploadID, false /*force*/, false /*skipBackend*/, false /*locked*/)
	if cos.IsNotExist(err) {
		err = s3.NewErrNoSuchUpload(uploadID, nil)
	}
	if err != nil {
		s3.WriteMptErr(w, r, err, ecode, lom, uploadID)
		return
	}

	// Respond with status 204(!see the docs) and empty body.
	w.WriteHeader(http.StatusNoContent)
}

// List already stored parts of the active multipart upload by bucket name and uploadID.
// (NOTE: `s3cmd` lists upload parts before checking if any parts can be skipped.)
// s3cmd is OK to receive an empty body in response with status=200. In this
// case s3cmd sends all parts.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html
func (t *target) listPartsMptS3(w http.ResponseWriter, r *http.Request, bck *meta.Bck, objName string, dpq *dpq) {
	uploadID := dpq.get(s3.QparamMptUploadID)

	lom := &core.LOM{ObjName: objName}
	if err := lom.InitBck(bck); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	manifest, _ := t.ups.get(uploadID, lom)
	if manifest == nil {
		s3.WriteMptErr(w, r, s3.NewErrNoSuchUpload(uploadID, nil), http.StatusNotFound, lom, uploadID)
		return
	}

	parts, ecode, err := s3.ListParts(manifest)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	result := &s3.ListPartsResult{Bucket: bck.Name, Key: objName, UploadID: uploadID, Parts: parts}
	sgl := t.gmm.NewSGL(0)
	result.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

// List all active multipart uploads for a bucket.
// See https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
// GET /?uploads&delimiter=Delimiter&encoding-type=EncodingType&key-marker=KeyMarker&
// max-uploads=MaxUploads&prefix=Prefix&upload-id-marker=UploadIdMarker
func (t *target) listUploadsMptS3(w http.ResponseWriter, r *http.Request, bck *meta.Bck, dpq *dpq) {
	maxUploads, err := s3.ParseMptMaxUploads(dpq.get(s3.QparamMptMaxUploads))
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusBadRequest, Code: s3.ErrCodeInvalidArgument})
		return
	}
	all := t.ups.list(bck.Name)
	result := s3.PageUploads(all, s3.ListMptUploadsParams{
		BckName:        bck.Name,
		Prefix:         dpq.get(s3.QparamPrefix),
		KeyMarker:      dpq.get(s3.QparamMptKeyMarker),
		UploadIDMarker: dpq.get(s3.QparamMptUploadIDMarker),
		MaxUploads:     maxUploads,
	})
	sgl := t.gmm.NewSGL(0)
	result.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

func (ups *ups) list(bckName string) []s3.UploadInfoResult {
	ups.RLock()
	defer ups.RUnlock()
	all := make([]s3.UploadInfoResult, 0, len(ups.m))
	for id, up := range ups.m {
		lom := up.u.Lom()
		if bckName == "" || lom.Bck().Name == bckName {
			all = append(all, s3.UploadInfoResult{
				Key:       lom.ObjName,
				UploadID:  id,
				Initiated: up.u.Created(),
			})
		}
	}
	return all
}

// Acts on an already multipart-uploaded object, returns `partNumber` (URL query) part of the object
// (the object must have been multipart-uploaded beforehand).
// See:
// - https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
func (t *target) getPartMptS3(w http.ResponseWriter, r *http.Request, bck *meta.Bck, lom *core.LOM, dpq *dpq) {
	startTime := mono.NanoTime()
	if err := lom.InitBck(bck); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	partNum, err := t.ups.parsePartNum(dpq.get(s3.QparamMptPartNo))
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	manifest, err := core.NewUfest("", lom, true /*must-exist*/)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	lom.Lock(false)
	defer lom.Unlock(false)

	versionID := dpq.get(s3.QparamVersionID)
	if err := lom.Load(true, true); err != nil {
		if versionID != "" && cos.IsNotExist(err) && lom.Bck().IsRemote() {
			writeErrVersionS3(w, r, versionID)
		} else {
			s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		}
		return
	}
	if versionID != "" && !versionMatches(lom.Bck(), lom, versionID) {
		writeErrVersionS3(w, r, versionID)
		return
	}
	// load chunk manifest and find out the part num's offset & size
	if err := manifest.LoadCompleted(lom); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	// get specific chunk
	chunk, err := manifest.GetChunk(int(partNum))
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusNotFound})
		return
	}

	// preconditions apply to the (whole) object - evaluate under rlock, once the part is known to exist
	if dpq.s3conds(r.Header) && s3ReadConds(w, r, lom, s3.GetValidators(lom)) {
		return
	}

	// read chunk file
	fh, err := os.Open(chunk.Path())
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	defer cos.Close(fh)

	buf, slab := t.gmm.AllocSize(chunk.Size())
	defer slab.Free(buf)

	if g.netServ.pub.ktlsTx {
		ktlsRetire(ktlsFrom(r.Context()), w.Header(), chunk.Size())
	}
	if _, err := io.CopyBuffer(w, fh, buf); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
	}

	vlabs := map[string]string{stats.VlabBucket: bck.Cname("")}
	t.statsT.IncWith(stats.GetCount, vlabs)
	t.statsT.AddWith(
		cos.NamedVal64{Name: stats.GetSize, Value: chunk.Size(), VarLabs: vlabs},
		cos.NamedVal64{Name: stats.GetLatencyTotal, Value: mono.SinceNano(startTime), VarLabs: vlabs},
	)
}
