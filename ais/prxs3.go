// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
)

const (
	maxDeleteXMLSize     = 8 * cos.MiB // 1000 entries: 6x-escaped 1KiB key, 1KiB version ID, XML tags
	maxVersioningXMLSize = 4 * cos.KiB // Status and optional MFADelete only; ample XML headroom
)

var (
	errS3Req    = errors.New("invalid s3 request")
	errS3Obj    = errors.New("missing or empty object name")
	errS3BckObj = errors.New("missing or empty bucket and/or object name")
)

// [METHOD] /s3
func (p *proxy) s3Handler(w http.ResponseWriter, r *http.Request) {
	if !p.cluStartedWithRetry() {
		err := errors.New(http.StatusText(http.StatusServiceUnavailable))
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusServiceUnavailable})
		return
	}
	if cmn.Rom.V(5, cos.ModS3) {
		nlog.Infoln("s3Handler", p.String(), r.Method, r.URL)
	}

	// legacy TensorFlow workaround is opt-in only
	// https://github.com/tensorflow/tensorflow/issues/41798
	if cmn.Rom.Features().IsSet(feat.S3TensorFlowQuery) {
		cos.ReparseQuery(r)
	}
	apiItems, err := p.parseURL(w, r, apc.URLPathS3.L, 0, true)
	if err != nil {
		return
	}

	// reject empty path components
	if strings.Contains(r.URL.Path, "//") {
		err := fmt.Errorf("invalid URL %q: consecutive slashes (\"//\") are not supported", r.URL.Path)
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Code: s3.ErrCodeInvalidArgument})
		return
	}

	// reject before redirecting to a possibly older target
	if len(apiItems) > 1 && r.URL.RawQuery != "" && r.Method != http.MethodDelete {
		var (
			mpt            bool
			part, uploadID string
		)
		for param := range strings.SplitSeq(r.URL.RawQuery, "&") {
			key, value, _ := strings.Cut(param, "=")
			if s3.RejectObjSub(w, r, apiItems, key) {
				return
			}
			if r.Method == http.MethodPut {
				switch key {
				case s3.QparamMptPartNo:
					part, mpt = value, true
				case s3.QparamMptUploadID:
					uploadID, mpt = value, true
				}
			}
		}
		// incomplete UploadPart must never fall through to PutObject
		if mpt && (part == "" || uploadID == "") {
			err := errors.New("UploadPart requires both partNumber and uploadId")
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Code: s3.ErrCodeInvalidArgument})
			return
		}
	}

	switch r.Method {
	case http.MethodHead:
		if len(apiItems) == 0 {
			s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Req})
			return
		}
		if len(apiItems) == 1 {
			// perms: apc.AceBckHEAD
			p.headBckS3(w, r, apiItems[0])
			return
		}
		// perms: apc.AceObjHEAD
		p.headObjS3(w, r, apiItems)
	case http.MethodGet:
		if len(apiItems) == 0 {
			// Keep in sync with t.s3Handler; update its root-path handling if ListBuckets is delegated.
			// list all buckets; NOTE: compare with `p.easyURLHandler` and see
			// "list buckets for a given provider" comment there
			// perms: apc.AceListBuckets
			if err := p.access(r, nil, apc.AceListBuckets); err != nil {
				s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
				return
			}
			p.bckNamesFromBMD(w)
			return
		}

		var (
			q            = r.URL.Query()
			_, lifecycle = q[s3.QparamLifecycle]
			_, policy    = q[s3.QparamPolicy]
			_, cors      = q[s3.QparamCORS]
			_, acl       = q[s3.QparamACL]
		)
		if lifecycle || policy || cors || acl {
			if len(apiItems) > 1 {
				if _, err := s3.JoinValidateOname(w, r, apiItems); err != nil {
					return
				}
			}
			p.unsupported(w, r, apiItems[0])
			return
		}
		listMultipart := q.Has(s3.QparamMptUploads)
		if len(apiItems) == 1 && !listMultipart {
			_, versioning := q[s3.QparamVersioning]
			if versioning {
				p.getBckVersioningS3(w, r, apiItems[0])
				return
			}
			// perms: apc.AceObjLIST
			p.listObjectsS3(w, r, apiItems[0], q)
			return
		}
		// object data otherwise
		// perms: apc.AceGET
		p.getObjS3(w, r, apiItems, q, listMultipart)
	case http.MethodPut:
		if len(apiItems) == 0 {
			s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Req})
			return
		}
		if len(apiItems) == 1 {
			q := p._parseBckWriteQuery(w, r, apiItems[0])
			if q == nil {
				return
			}
			if q.Has(s3.QparamVersioning) {
				p.putBckVersioningS3(w, r, apiItems[0])
				return
			}
			// perms: apc.AceCreateBucket
			p.putBckS3(w, r, apiItems[0])
			return
		}
		// perms: apc.AcePUT
		p.putObjS3(w, r, apiItems)
	case http.MethodPost:
		q := r.URL.Query()
		if q.Has(s3.QparamMptUploadID) || q.Has(s3.QparamMptUploads) {
			p.handleMptUpload(w, r, apiItems)
			return
		}
		if len(apiItems) != 1 {
			s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Req})
			return
		}
		if _, multiple := q[s3.QparamMultiDelete]; !multiple {
			s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Req})
			return
		}
		// perms: apc.AceObjDELETE
		p.delMultipleObjs(w, r, apiItems[0])
	case http.MethodDelete:
		if len(apiItems) == 0 {
			s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Req})
			return
		}
		if len(apiItems) == 1 {
			q := p._parseBckWriteQuery(w, r, apiItems[0])
			if q == nil {
				return
			}
			if q.Has(s3.QparamMultiDelete) {
				p.delMultipleObjs(w, r, apiItems[0])
				return
			}
			// perms: apc.AceDestroyBucket
			p.delBckS3(w, r, apiItems[0])
			return
		}
		// perms: apc.AceObjDELETE
		p.delObjS3(w, r, apiItems)
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodHead,
			http.MethodPost, http.MethodPut)
	}
}

// NOTE: unlike native API, this one is limited to list only those that are currently present in the BMD.
// +gen:endpoint GET /s3
// List all buckets from the bucket metadata
func (p *proxy) bckNamesFromBMD(w http.ResponseWriter) {
	var (
		bmd  = p.owner.bmd.get()
		resp = s3.NewListBucketResult() // https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html
	)
	bmd.RangeProps(func(name, provider string, _ cmn.Ns, props *cmn.Bprops) bool {
		resp.Add(name, provider, props.Created)
		return false
	})
	sgl := p.gmm.NewSGL(0)
	resp.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

// methods (PUT, DELETE): check query params
func (p *proxy) _parseBckWriteQuery(w http.ResponseWriter, r *http.Request, bucket string) url.Values {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Code: s3.ErrCodeInvalidArgument, Status: http.StatusBadRequest})
		return nil
	}
	if !_validWriteQ(r.Method, q) {
		p.unsupported(w, r, bucket)
		return nil
	}
	return q
}

func _validWriteQ(method string, q url.Values) bool {
	var sub, op string
	if method == http.MethodPut {
		sub = s3.QparamVersioning
		op = cos.Ternary(q.Has(sub), "PutBucketVersioning", "CreateBucket")
	} else {
		debug.Assert(method == http.MethodDelete)
		sub = s3.QparamMultiDelete
		op = cos.Ternary(q.Has(sub), "DeleteObjects", "DeleteBucket")
	}
	for key, vals := range q {
		switch key {
		case sub, s3.QparamAccessKeyID, s3.QparamExpires, s3.QparamSignature:
		case s3.QparamXID:
			if len(vals) != 1 || vals[0] != op {
				return false
			}
		default:
			if !strings.HasPrefix(key, s3.HeaderPrefix) {
				return false
			}
		}
	}
	return true
}

// +gen:endpoint PUT /s3/{bucket-name}
// Create a new S3 bucket
func (p *proxy) putBckS3(w http.ResponseWriter, r *http.Request, bucket string) {
	if err := p.access(r, nil, apc.AceCreateBucket); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	msg := apc.ActMsg{Action: apc.ActCreateBck}
	if p.forwardCP(w, r, nil, msg.Action+"-"+bucket) {
		return
	}
	bck := meta.NewBck(bucket, apc.AIS, cmn.NsGlobal)
	if err := bck.Validate(); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	if err := meta.CheckCanCreateByNameOnly(bucket, p.owner.bmd); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}

	if err := p.createBucket(&msg, bck, nil); err != nil {
		status := crerrStatus(err)
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: status})
	}
}

// TODO: AWS allows to delete bucket only if it is empty
// +gen:endpoint DELETE /s3/{bucket-name}
// Delete an S3 bucket
func (p *proxy) delBckS3(w http.ResponseWriter, r *http.Request, bucket string) {
	bck := p.initByNameOnly(w, r, bucket)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AceDestroyBucket); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	msg := apc.ActMsg{Action: apc.ActDestroyBck}
	if p.forwardCP(w, r, nil, msg.Action+"-"+bucket) {
		return
	}
	if err := p.destroyBucket(&msg, bck); err != nil {
		ecode := http.StatusInternalServerError
		if _, ok := err.(*cmn.ErrBucketAlreadyExists); ok {
			// TODO: return http.StatusNoContent
			nlog.Infof("%s: %s already %q-ed, nothing to do", p, bck.String(), msg.Action)
			return
		}
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
	}
}

// +gen:endpoint POST /s3/{bucket-name}/{object-name} [s3.QparamMptUploads=string,s3.QparamMptUploadID=string]
// Handle S3 multipart upload operations
func (p *proxy) handleMptUpload(w http.ResponseWriter, r *http.Request, items []string) {
	if len(items) < 2 {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errS3BckObj})
		return
	}
	bck := p.initByNameOnly(w, r, items[0] /*bucket*/)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AcePUT); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	smap := p.owner.smap.get()
	tsi, netPub, err := smap.HrwObjMultiHome(bck, objName)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, netPub)
	p.s3Redirect(w, r, tsi, smap, redurl, bck.Name)
}

// DELETE /s3/<bucket-name>?delete
// +gen:endpoint DELETE /s3/{bucket-name} [s3.QparamMultiDelete=string] payload=s3-delete-multiple
// +gen:payload s3-delete-multiple=<?xml version="1.0" encoding="UTF-8"?><Delete>\
// <Object><Key>file1.txt</Key></Object>\
// <Object><Key>file2.txt</Key></Object>\
// </Delete>
// Delete a list of objects from an S3 bucket
func (p *proxy) delMultipleObjs(w http.ResponseWriter, r *http.Request, bucket string) {
	bck := p.initByNameOnly(w, r, bucket)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AceObjDELETE); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	if s3.RejectDeleteConds(w, r) {
		return
	}
	lst := &s3.Delete{}
	if ecode, err := s3.DecodeBodyXML(r, lst, maxDeleteXMLSize, "multi-object delete body"); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	if len(lst.Object) == 0 {
		return
	}

	var (
		msg      = apc.ActMsg{Action: apc.ActDeleteObjects}
		objNames = make([]string, 0, len(lst.Object))
		evdMsg   = &apc.EvdMsg{}
	)
	for _, obj := range lst.Object {
		if err := cos.ValidateOname(obj.Key); err != nil {
			s3.WriteErr(w, r, s3.ErrInfo{Err: err})
			return
		}
		if obj.Version != "" || obj.VersionID != nil || obj.ETag != nil || obj.LastModifiedTime != nil || obj.Size != nil {
			err := cmn.NewErrUnsupp("DeleteObjects", "versioned or conditional deletion")
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusNotImplemented})
			return
		}
		objNames = append(objNames, obj.Key)
	}

	evdMsg.ObjNames = objNames
	msg.Value = evdMsg

	query := bck.AddToQuery(nil)
	if _, err := p.bcastBckAction(http.MethodDelete, bucket, &msg, query); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
	}
	// TODO: The client wants the response containing two lists:
	//    - Successfully deleted objects
	//    - Failed delete calls with error message.
	// AIS targets do not track this info. They report a single result:
	// whether there were any errors while deleting objects.
	// So, we fill only "Deleted successfully" response part.
	// See: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
	all := &s3.DeleteResult{Objs: make([]s3.DeletedObjInfo, 0, len(evdMsg.ObjNames))}
	for _, name := range evdMsg.ObjNames {
		all.Objs = append(all.Objs, s3.DeletedObjInfo{Key: name})
	}
	sgl := p.gmm.NewSGL(0)
	all.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

// +gen:endpoint HEAD /s3/{bucket-name}
// Check if S3 bucket exists and retrieve metadata
func (p *proxy) headBckS3(w http.ResponseWriter, r *http.Request, bucket string) {
	bck := p.initByNameOnly(w, r, bucket)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AceBckHEAD); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	// From https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html:
	//
	// "This operation is useful to determine if a bucket exists and you have
	// permission to access it. The operation returns a 200 OK if the bucket
	// exists and you have permission to access it. Otherwise, the operation
	// might return responses such as 404 Not Found and 403 Forbidden."
	//
	// But it appears that Amazon always adds region to the response,
	// and AWS CLI uses it.
	w.Header().Set(cos.HdrServer, s3.AISServer)
	w.Header().Set(cos.S3HdrBckRegion, s3.AISRegion)
}

// +gen:endpoint GET /s3/{bucket-name} [s3.QparamMaxKeys=string,s3.QparamPrefix=string,\
// s3.QparamContinuationToken=string,s3.QparamStartAfter=string,s3.QparamDelimiter=string]
// List objects in an S3 bucket
func (p *proxy) listObjectsS3(w http.ResponseWriter, r *http.Request, bucket string, q url.Values) {
	bck := p.initByNameOnly(w, r, bucket)
	if bck == nil {
		return
	}
	smap := p.owner.smap.get()
	if err := smap.validate(); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusServiceUnavailable})
		return
	}
	c := &lsoCtx{w: w, r: r, p: p, bck: bck, smap: smap}
	if err := p.access(r, bck, apc.AceObjLIST); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	// e.g. <LastModified>2009-10-12T17:50:30.000Z</LastModified>
	lsmsg := &apc.LsoMsg{TimeFormat: time.RFC3339, Flags: apc.LsIsS3}

	//
	// NOTE (s3 api limitation): hard-coded props w/ apc.GetPropsCustom always included
	//
	lsmsg.AddProps(apc.GetPropsSize, apc.GetPropsChecksum, apc.GetPropsAtime, apc.GetPropsCustom)

	// as per API_ListObjectsV2.html, optional:
	// - "max-keys"
	// - "prefix"
	// - "start-after"
	// - "delimiter" (TODO: limited support: no recursion)
	// - "continuation-token"
	// TODO:
	// - "fetch-owner"
	// - "encoding-type"
	// - ListObjects "v1" ("marker"/"NextMarker")
	maxKeys, err := s3.FillLsoMsg(q, lsmsg, bck.MaxPageSize())
	if err != nil {
		p.statsT.IncBck(stats.ErrListCount, bck.Bucket())
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusBadRequest, Code: s3.ErrCodeInvalidArgument})
		return
	}

	// decode x-list UUID and original continuation token, while keeping the client-sent token
	// for the response (see below)
	token := lsmsg.ContinuationToken
	lsmsg.UUID, lsmsg.ContinuationToken = s3.DecodeToken(token)
	c.lsmsg, c.s3tok = lsmsg, &token

	// via NBI
	if err := _setupNBI(r.Header, lsmsg); err != nil {
		c.writeErr(err)
		return
	}

	// Zero-size S3 requests echo the wire token without starting a listing.
	if maxKeys > 0 {
		var psi *meta.Snode
		psi, err = c.owner()
		if err != nil {
			c.writeErr(err)
			return
		}
		if psi != nil {
			c.forwardLSO(psi)
			return
		}
	}
	c.s3Page()
}

// execute lsPageS3 locally or on behalf of a peer (compare with lsoCtx.nativePage)
func (c *lsoCtx) s3Page() {
	var (
		p       = c.p
		bck     = c.bck
		lsmsg   = c.lsmsg
		token   = *c.s3tok
		maxKeys = lsmsg.PageSize
		lst     *cmn.LsoRes
	)
	// when max-keys is omitted, s3.FillLsoMsg defaults it to min(bck.MaxPageSize(), 1000);
	// when max-keys is present and is 0 (zero) - skip this next-page block, but still return ListBucketResult w/ bucket name, etc.
	if maxKeys > 0 {
		var err error
		if lst, err = c.lsPageS3(); err != nil {
			c.writeErr(err)
			return
		}
		if cmn.Rom.V(5, cos.ModS3) {
			nlog.Infoln("lsoS3", bck.Cname(""), len(lst.Entries), lst.ContinuationToken)
		}
	}

	// Note:
	// - resp.FromLsoResult translates (using additional memory) list-objects
	//   results into S3 format, and then use xml encoding to serialize the entire thing;
	// - compare with native Go-based API that optimally utilizes message pack encoding with
	//   no translations;
	// - the implication: if, when working with very large remote datasets, list-objects performance
	//   may become an issue - consider using native API.

	resp := s3.NewListObjectResult(bck.Name, maxKeys)
	resp.FromLsoResult(lst, token)

	// encode x-list UUID and next continuation token
	resp.NextContinuationToken = s3.EncodeToken(lsmsg.UUID, resp.NextContinuationToken)

	sgl := p.gmm.NewSGL(0)
	resp.MustMarshal(sgl)
	c.w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(c.w)
	sgl.Free()

	// GC
	if lst != nil {
		clear(lst.Entries)
		lst.Entries = nil
	}
}

func _setupNBI(hdr http.Header, lsmsg *apc.LsoMsg) error {
	var (
		invName = hdr.Get(apc.HdrInvName)
		invUse  = hdr.Get(apc.HdrInventory)
	)
	if invName == "" {
		if !cos.IsParseBool(invUse) {
			return nil
		}
	} else {
		if invUse != "" && !cos.IsParseBool(invUse) {
			return fmt.Errorf("conflicting headers: '%s=%s' vs '%s=%s'", apc.HdrInventory, invUse, apc.HdrInvName, invName)
		}
		if err := cos.CheckAlphaPlus(invName, "inventory name"); err != nil {
			return err
		}
	}

	if err := lsmsg.ValidateNBI(); err != nil {
		return err
	}

	lsmsg.SetFlag(apc.LsNBI)
	return nil
}

func (c *lsoCtx) lsPageS3() (*cmn.LsoRes, error) {
	p, bck := c.p, c.bck
	beg := mono.NanoTime()
	page, err := c.lsPage()
	if err != nil {
		return nil, err
	}

	vlabs := map[string]string{stats.VlabBucket: bck.Cname("")}
	p.statsT.IncWith(stats.ListCount, vlabs)
	p.statsT.AddWith(
		cos.NamedVal64{Name: stats.ListLatency, Value: mono.SinceNano(beg), VarLabs: vlabs},
	)
	return page, nil
}

// +gen:endpoint PUT /s3/{bucket-name}/{object-name}
// Upload or copy an S3 object
func (p *proxy) putObjS3(w http.ResponseWriter, r *http.Request, items []string) {
	if r.Header.Get(cos.S3HdrObjSrc) == "" {
		p.directPutObjS3(w, r, items)
		return
	}
	p.copyObjS3(w, r, items)
}

// PUT /s3/<bucket-name>/<object-name> - with HeaderObjSrc in the request header
// (compare with p.directPutObjS3)
func (p *proxy) copyObjS3(w http.ResponseWriter, r *http.Request, items []string) {
	srcBck, objName, versionID, err := s3.ParseCopyObjSrc(r.Header.Get(cos.S3HdrObjSrc))
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Code: s3.ErrCodeInvalidArgument})
		return
	}
	if versionID != "" {
		s3.WriteErr(w, r, s3.ErrCopyVersion(versionID))
		return
	}
	// src
	bckSrc := p.initByNameOnly(w, r, srcBck)
	if bckSrc == nil {
		return
	}
	if err := p.access(r, bckSrc, apc.AceGET); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	// validate the destination before redirecting (older source target)
	if _, err := s3.JoinValidateOname(w, r, items); err != nil {
		return
	}
	bckDst := p.initByNameOnly(w, r, items[0])
	if bckDst == nil {
		return
	}
	if err := p.access(r, bckDst, apc.AcePUT); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}

	smap := p.owner.smap.get()
	tsi, err := smap.HrwObjName2T(bckSrc, objName)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	if cmn.Rom.V(5, cos.ModS3) {
		nlog.Infoln("COPY:", r.Method, bckSrc.Cname(objName), "=>", bckDst.Cname(""), items, tsi.StringEx())
	}
	// signed redirect (target /s3 on pub and intra-data); bind the parsed source bucket
	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, "", srcBck)
	p.s3Redirect(w, r, tsi, smap, redurl, bckDst.Name)
}

// PUT /s3/<bucket-name>/<object-name> - with empty `cos.S3HdrObjSrc`
// (compare with p.copyObjS3)
func (p *proxy) directPutObjS3(w http.ResponseWriter, r *http.Request, items []string) {
	bck := p.initByNameOnly(w, r, items[0] /*bucket*/)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AcePUT); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	if len(items) < 2 {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Obj})
		return
	}
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	smap := p.owner.smap.get()
	tsi, netPub, err := smap.HrwObjMultiHome(bck, objName)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	if cmn.Rom.V(5, cos.ModS3) {
		nlog.Infoln(r.Method, bck.Cname(objName), "=>", tsi.StringEx())
	}

	// signed redirect (and NOTE: target /s3 listens on pub and intra-data)
	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, netPub)
	p.s3Redirect(w, r, tsi, smap, redurl, bck.Name)
}

// +gen:endpoint GET /s3/{bucket-name}/{object-name}
// Download an S3 object or list multipart uploads
func (p *proxy) getObjS3(w http.ResponseWriter, r *http.Request, items []string, q url.Values, listMultipart bool) {
	bck := p.initByNameOnly(w, r, items[0] /*bucket*/)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AceGET); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	if listMultipart {
		if len(items) != 1 {
			err := errors.New("ListMultipartUploads requires a bucket path")
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Code: s3.ErrCodeInvalidArgument})
			return
		}
		p.listMultipart(w, r, bck, q)
		return
	}
	if len(items) < 2 {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errS3Obj})
		return
	}
	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	smap := p.owner.smap.get()
	tsi, netPub, err := smap.HrwObjMultiHome(bck, objName)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	if cmn.Rom.V(5, cos.ModS3) {
		nlog.Infoln(r.Method, bck.Cname(objName), "=>", tsi.StringEx())
	}

	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, netPub)
	p.s3Redirect(w, r, tsi, smap, redurl, bck.Name)
}

// GET /s3/<bucket-name>?uploads
func (p *proxy) listMultipart(w http.ResponseWriter, r *http.Request, bck *meta.Bck, q url.Values) {
	keyMarker := q.Get(s3.QparamMptKeyMarker)
	uploadIDMarker := q.Get(s3.QparamMptUploadIDMarker)
	maxUploads, err := s3.ParseMptMaxUploads(q.Get(s3.QparamMptMaxUploads))
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusBadRequest, Code: s3.ErrCodeInvalidArgument})
		return
	}
	smap := p.owner.smap.get()
	if err := smap.validate(); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusServiceUnavailable})
		return
	}

	// NOTE:
	// Target-side /s3 is served on the public and intra-data networks - not intra-control.
	// Although ListMultipartUploads is metadata-only, both the single-target redirect and
	// the internal fanout below must use intra-data when addressing a target's /s3 endpoint.
	if smap.CountActiveTs() == 1 {
		si, err := smap.HrwObjName2T(bck, "")
		if err != nil {
			s3.WriteErr(w, r, s3.ErrInfo{Err: err})
			return
		}
		redurl := p.redurl(r, si, smap.Version, cmn.NetIntraData, "")
		p.s3Redirect(w, r, si, smap, redurl, bck.Name)
		return
	}

	// Each target's first maxUploads matching entries contain every candidate
	// for the cluster-wide page. Keep the client filters and markers intact.

	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodGet, Path: r.URL.Path, Query: q}
	args.network = cmn.NetIntraData
	args.smap = smap
	args.to = core.Targets
	results := p.bcastGroup(args)
	freeBcArgs(args)
	defer freeBcastRes(results)

	all := make([]s3.UploadInfoResult, 0, len(results)*maxUploads)
	var truncated bool
	for _, res := range results {
		if res.err != nil {
			err := res.toErr()
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusServiceUnavailable})
			return
		}
		result := &s3.ListMptUploadsResult{}
		if err := xml.Unmarshal(res.bytes, result); err != nil {
			err = fmt.Errorf("failed to decode multipart uploads from %s: %w", res.si, err)
			s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusInternalServerError})
			return
		}
		all = append(all, result.Uploads...)
		truncated = truncated || result.IsTruncated
	}

	result := s3.PageUploads(all, s3.ListMptUploadsParams{
		BckName:    bck.Name,
		Prefix:     q.Get(s3.QparamPrefix),
		MaxUploads: maxUploads,
	})
	// Targets already applied the markers. Restore the response fields without
	// filtering again, and account for entries omitted by a target's limit.
	result.KeyMarker = keyMarker
	result.UploadIDMarker = uploadIDMarker
	if truncated {
		result.IsTruncated = true
		last := result.Uploads[len(result.Uploads)-1]
		result.NextKeyMarker = last.Key
		result.NextUploadIDMarker = last.UploadID
	}
	sgl := p.gmm.NewSGL(0)
	result.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

// +gen:endpoint HEAD /s3/{bucket-name}/{object-name}
// Retrieve S3 object metadata and headers
func (p *proxy) headObjS3(w http.ResponseWriter, r *http.Request, items []string) {
	if len(items) < 2 {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errS3BckObj})
		return
	}
	bck := p.initByNameOnly(w, r, items[0] /*bucket*/)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AceObjHEAD); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}

	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	smap := p.owner.smap.get()
	tsi, netPub, err := smap.HrwObjMultiHome(bck, objName)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusInternalServerError})
		return
	}

	if cmn.Rom.V(5, cos.ModS3) {
		nlog.Infoln(r.Method, bck.Cname(objName), "=>", tsi.StringEx())
	}

	if cmn.Rom.Features().IsSet(feat.S3RedirectRebuild) {
		// HEAD responses do not carry the XML <Endpoint> required by clients
		// that reconstruct redirected requests.
		// See also:
		// - s3Redirect below
		// - https://github.com/NVIDIA/aistore/blob/main/docs/s3compat.md#s3-clients-two-distinct-types
		p.s3ReverseRequest(w, r, tsi, smap)
		return
	}

	// signed redirect (and NOTE: target /s3 listens on pub and intra-data)
	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, netPub)
	p.s3Redirect(w, r, tsi, smap, redurl, bck.Name)
}

// +gen:endpoint DELETE /s3/{bucket-name}/{object-name}
// Delete an S3 object
func (p *proxy) delObjS3(w http.ResponseWriter, r *http.Request, items []string) {
	if len(items) < 2 {
		s3.WriteErr(w, r, s3.ErrInfo{Err: errS3BckObj})
		return
	}
	abort, ok := s3.CheckDeleteQuery(w, r, items)
	if !ok {
		return
	}
	bck := p.initByNameOnly(w, r, items[0] /*bucket*/)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AceObjDELETE); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}

	objName, errN := s3.JoinValidateOname(w, r, items)
	if errN != nil {
		return
	}

	if !abort && s3.RejectDeleteConds(w, r) {
		return
	}

	smap := p.owner.smap.get()
	tsi, err := smap.HrwObjName2T(bck, objName)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	if cmn.Rom.V(5, cos.ModS3) {
		nlog.Infoln(r.Method, bck.Cname(objName), "=>", tsi.StringEx())
	}
	// signed redirect (target /s3 on pub and intra-data)
	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, "")
	p.s3Redirect(w, r, tsi, smap, redurl, bck.Name)
}

// +gen:endpoint GET /s3/{bucket-name} [s3.QparamVersioning=string]
// Get S3 bucket versioning configuration
func (p *proxy) getBckVersioningS3(w http.ResponseWriter, r *http.Request, bucket string) {
	bck := p.initByNameOnly(w, r, bucket)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AceBckHEAD); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}
	resp := s3.NewVersioningConfiguration(bck.Props.Versioning.Enabled)
	sgl := p.gmm.NewSGL(0)
	resp.MustMarshal(sgl)
	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	sgl.WriteTo2(w)
	sgl.Free()
}

// GET /s3/<bucket-name>?lifecycle|cors|policy|acl
// PUT, DELETE /s3/<bucket-name>?<unsupported-subresource>
func (p *proxy) unsupported(w http.ResponseWriter, r *http.Request, bucket string) {
	if _, ecode, err := meta.InitByNameOnly(bucket, p.owner.bmd); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	w.WriteHeader(http.StatusNotImplemented)
}

// +gen:endpoint PUT /s3/{bucket-name} [s3.QparamVersioning=string] payload=s3-versioning
// +gen:payload s3-versioning=<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>
// Configure S3 bucket versioning settings
func (p *proxy) putBckVersioningS3(w http.ResponseWriter, r *http.Request, bucket string) {
	msg := &apc.ActMsg{Action: apc.ActSetBprops}
	if p.forwardCP(w, r, nil, msg.Action+"-"+bucket) {
		return
	}
	bck := p.initByNameOnly(w, r, bucket)
	if bck == nil {
		return
	}
	if err := p.access(r, bck, apc.AcePATCH); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusForbidden})
		return
	}

	vconf := &s3.VersioningConfiguration{}
	if ecode, err := s3.DecodeBodyXML(r, vconf, maxVersioningXMLSize, "bucket versioning body"); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return
	}
	enabled := vconf.Enabled()
	propsToUpdate := cmn.BpropsToSet{
		Versioning: &cmn.VersionConfToSet{Enabled: &enabled},
	}
	// make and validate new props
	nprops, err := p.makeNewBckProps(bck, &propsToUpdate)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
		return
	}
	if _, err := p.setBprops(msg, bck, nprops); err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err})
	}
}

//
// misc. utils
//

func (p *proxy) initByNameOnly(w http.ResponseWriter, r *http.Request, bucket string) *meta.Bck {
	bck, ecode, err := meta.InitByNameOnly(bucket, p.owner.bmd)
	if err != nil {
		s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: ecode})
		return nil
	}
	debug.Assert(bck != nil)
	return bck
}

// NOTE:
// 1. AuthN and intra-cluster signing do NOT require feat.S3ReverseProxy (see below) -
//    signed redirects let AIS targets verify proxy admission (while data flows directly client <=> target).
//    Clients must preserve redirected Location;  body-carrying requests (e.g., PUT(object))
//    also require replay support (net/http.GetBody).
//    Enable reverse proxy IFF the client or deployment requires it.
//
// 2. python/aistore/botocore_patch follows the Location header verbatim (never parses <Endpoint>)
//    so patched botocore/boto3 needs no change; the escaped <Endpoint> serves other XML-reading S3 clients.
//
// 3. when intra-cluster sign/verify enabled the proxy returns the signed target URL in both the HTTP Location header
//    and the XML <Endpoint> field. Both include the signature needed by the target to verify the redirected request.
//
// See docs/s3compat.md for redirect compatibility and feature flags.

func (p *proxy) s3Redirect(w http.ResponseWriter, r *http.Request, si *meta.Snode, smap *smapX, redurl, bucket string) {
	// Deprecated: reverse-proxy S3 API call to a designated target
	if cmn.Rom.Features().IsSet(feat.S3ReverseProxy) {
		p.s3ReverseRequest(w, r, si, smap)
		return
	}

	// redirect
	endpoint := redurl
	if cmn.Rom.Features().IsSet(feat.S3RedirectRebuild) {
		// making exception to support clients that reconstruct S3 endpoints
		// see https://github.com/NVIDIA/aistore/blob/main/docs/s3compat.md#s3-clients-two-distinct-types
		endpoint = extractEndpoint(redurl)
	}

	const xmlOverhead = 160 // XML literals below
	var (
		ll        = max(256, xmlOverhead+len(endpoint)+strings.Count(endpoint, "&")*4+len(bucket))
		size      = max(memsys.DefaultSmallBufSize /*1KB*/, ll)
		buf, slab = p.smm.AllocSize(int64(size))
		bb        = bytes.NewBuffer(buf[:0])
	)

	bb.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>")
	bb.WriteString("<Error><Code>TemporaryRedirect</Code><Message>Redirect</Message>")
	bb.WriteString("<Endpoint>")
	if strings.IndexByte(endpoint, '<') >= 0 || strings.IndexByte(endpoint, '>') >= 0 {
		// (rare) raw angle brackets in the original query; html escapes are valid XML
		bb.WriteString(html.EscapeString(endpoint))
	} else {
		xmlEscAmp(bb, endpoint)
	}
	bb.WriteString("</Endpoint>")
	bb.WriteString("<Bucket>")
	bb.WriteString(bucket)
	bb.WriteString("</Bucket></Error>")

	// for conforming HTTP clients:
	hdr := w.Header()
	hdr.Set(cos.HdrLocation, redurl)
	hdr.Set(cos.HdrContentType, "text/xml; charset=utf-8")
	hdr.Set(cos.HdrServer, s3.AISServer)

	w.WriteHeader(http.StatusTemporaryRedirect)
	w.Write(bb.Bytes())

	slab.Free(buf)
}

// forward using intra-data net (object payloads; see also reverseNodeRequest);
// stamp/sign via intra headers - svReq.payload() excludes query/host/scheme,
// so the URL rewrite below cannot invalidate the signature
func (p *proxy) s3ReverseRequest(w http.ResponseWriter, r *http.Request, si *meta.Snode, smap *smapX) {
	p.setIntraHdrs(r, smap, si != nil)
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		w = s3ResponseWriter{w} // user metadata
	}
	p.reverseRequest(w, r, si.ID(), si.URL(cmn.NetIntraData), p.rpErrHandlerS3)
}

// lowercase x-amz-meta-* after ReverseProxy copies (and canonicalizes) response headers
type s3ResponseWriter struct{ http.ResponseWriter }

func (w s3ResponseWriter) WriteHeader(status int) {
	s3.LowercaseMetadataHeaders(w.Header())
	w.ResponseWriter.WriteHeader(status)
}

func (w s3ResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// escape `&` for XML content; signed redurl query separators
func xmlEscAmp(bb *bytes.Buffer, s string) {
	for {
		i := strings.IndexByte(s, '&')
		if i < 0 {
			bb.WriteString(s)
			return
		}
		bb.WriteString(s[:i])
		bb.WriteString("&amp;")
		s = s[i+1:]
	}
}

// extractEndpoint returns the legacy XML <Endpoint> form used with
// feat.S3RedirectRebuild, for clients that reconstruct redirected requests
// instead of following Location verbatim.
//
// For http://host:port/s3/bck/obj?... it returns host:port/s3.
func extractEndpoint(redurl string) string {
	ep := redurl
	if idx := strings.Index(ep, "/"+apc.S3); idx > 0 {
		ep = ep[:idx+len(apc.S3)+1]
	}
	ep = strings.TrimPrefix(ep, "http://")
	ep = strings.TrimPrefix(ep, "https://")
	return ep
}
