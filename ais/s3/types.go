// Package s3 provides Amazon S3 compatibility layer
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/memsys"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// NOTE: for structs without an `XMLName` field, the Go struct name becomes the
// top-level tag of the resulting XML, and those tags S3-compatible clients require.
// Do not rename such structs.
//
// Where the spec's root element name differs from our struct name, we pin it
// explicitly via `XMLName xml.Name` (below) so the wire format stays AWS-spec
// compliant regardless of the Go identifier. Strict-parsing clients (e.g. the
// AWS Rust SDK, used by s3dlio) reject non-spec root tags.
type (
	// Response for object copy request — emits <CopyObjectResult> per AWS S3 CopyObject spec
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html#API_CopyObject_ResponseSyntax
	CopyObjectResult struct {
		LastModified string `xml:"LastModified"` // e.g. <LastModified>2009-10-12T17:50:30.000Z</LastModified>
		ETag         string `xml:"ETag"`
	}

	// Multipart upload start response — emits <InitiateMultipartUploadResult> per AWS S3 spec
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html#API_CreateMultipartUpload_ResponseSyntax
	InitiateMptUploadResult struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		UploadID string   `xml:"UploadId"`
	}

	// Multipart upload completion request
	CompleteMptUpload struct {
		Parts []types.CompletedPart `xml:"Part"`
	}

	// Multipart upload completion response — emits <CompleteMultipartUploadResult> per AWS S3 spec
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html#API_CompleteMultipartUpload_ResponseSyntax
	CompleteMptUploadResult struct {
		XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
		Bucket  string   `xml:"Bucket"`
		Key     string   `xml:"Key"`
		ETag    string   `xml:"ETag"`
	}

	// Multipart uploaded parts response — emits <ListPartsResult> per AWS S3 ListParts spec
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html#API_ListParts_ResponseSyntax
	ListPartsResult struct {
		Bucket   string                `xml:"Bucket"`
		Key      string                `xml:"Key"`
		UploadID string                `xml:"UploadId"`
		Parts    []types.CompletedPart `xml:"Part"`
	}

	// Active upload info
	UploadInfoResult struct {
		Initiated time.Time `xml:"Initiated"`
		Key       string    `xml:"Key"`
		UploadID  string    `xml:"UploadId"`
	}

	// List of active multipart uploads response — emits <ListMultipartUploadsResult> per AWS S3 spec
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html#API_ListMultipartUploads_ResponseSyntax
	ListMptUploadsResult struct {
		XMLName            xml.Name           `xml:"ListMultipartUploadsResult"`
		Bucket             string             `xml:"Bucket"`
		KeyMarker          string             `xml:"KeyMarker"`
		UploadIDMarker     string             `xml:"UploadIdMarker"`
		NextKeyMarker      string             `xml:"NextKeyMarker,omitempty"`
		NextUploadIDMarker string             `xml:"NextUploadIdMarker,omitempty"`
		Prefix             string             `xml:"Prefix"`
		Uploads            []UploadInfoResult `xml:"Upload"`
		MaxUploads         int                `xml:"MaxUploads"`
		IsTruncated        bool               `xml:"IsTruncated"`
	}

	// Deleted result: list of deleted objects and errors
	DeletedObjInfo struct {
		Key string `xml:"Key"`
	}
	// Multiple object delete response — emits <DeleteResult> per AWS S3 DeleteObjects spec
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html#API_DeleteObjects_ResponseSyntax
	DeleteResult struct {
		Objs []DeletedObjInfo `xml:"Deleted"`
	}
)

func ObjName(items []string) string { return path.Join(items[1:]...) }

// join S3 object-key path components and validate the resulting object name;
// on failure: write an S3 error response
func JoinValidateOname(w http.ResponseWriter, r *http.Request, items []string) (oname string, err error) {
	oname = ObjName(items)
	if cos.IsLastB(r.URL.Path, '/') {
		oname += "/" // restore trailing slash dropped by cmn.ParseURL and ObjName - to fail validation
	}
	if err = cos.ValidateOname(oname); err != nil {
		WriteErr(w, r, ErrInfo{Err: err, Code: ErrCodeInvalidArgument})
	}
	return
}

// validate DELETE query before redirecting; return abort = true if aborting multipart upload
func CheckDeleteQuery(w http.ResponseWriter, r *http.Request, items []string) (abort, ok bool) {
	raw := r.URL.RawQuery
	if raw == "" {
		return false, true
	}
	if strings.IndexByte(raw, ';') >= 0 {
		WriteErr(w, r, ErrInfo{Err: errors.New("invalid semicolon separator in query"), Code: ErrCodeInvalidArgument})
		return false, false
	}
	var version bool
	for param := range strings.SplitSeq(raw, "&") {
		key, value, _ := strings.Cut(param, "=")
		sub, err := url.QueryUnescape(key)
		if err == nil {
			value, err = url.QueryUnescape(value)
		}
		if err == nil {
			switch {
			case sub == QparamVersionID && version, sub == QparamMptUploadID && abort:
				err = fmt.Errorf("duplicate %s", sub)
			case sub == QparamVersionID, sub == QparamMptUploadID:
				err = apc.ValidateOpaqueID(sub, value)
			}
		}
		if err != nil {
			WriteErr(w, r, ErrInfo{Err: err, Code: ErrCodeInvalidArgument})
			return false, false
		}
		if sub == QparamVersionID {
			version = true // defer 501 until after checking for duplicates
			continue
		}
		if rejectObjSub(w, r, items, key, sub) {
			return false, false
		}
		if sub == QparamMptUploadID {
			abort = true
		}
	}
	if version {
		rejectObjSub(w, r, items, QparamVersionID, QparamVersionID)
		return false, false
	}
	return abort, true
}

// reject unsupported object subresources, version-specific deletes, and malformed query keys;
// reject escaped keys that are otherwise matched literally (e.g., escaped `uploadId` must not turn abort into delete)
// (POST ?restore and ?select are rejected by proxy)
func RejectObjSub(w http.ResponseWriter, r *http.Request, items []string, key string) bool {
	sub, err := url.QueryUnescape(key)
	if err != nil {
		WriteErr(w, r, ErrInfo{Err: err, Code: ErrCodeInvalidArgument})
		return true
	}
	return rejectObjSub(w, r, items, key, sub)
}

func rejectObjSub(w http.ResponseWriter, r *http.Request, items []string, key, sub string) bool {
	switch sub {
	case QparamACL, QparamAnnotation, QparamAttributes, QparamEncryption, QparamLegalHold,
		QparamPart, QparamRename, QparamRetention, QparamTagging, QparamTorrent:
		if _, err := JoinValidateOname(w, r, items); err == nil {
			err = cmn.NewErrUnsupp(r.Method, "object "+sub)
			WriteErr(w, r, ErrInfo{Err: err, Status: http.StatusNotImplemented})
		}
		return true
	case QparamVersionID:
		if r.Method == http.MethodDelete {
			err := cmn.NewErrUnsupp(r.Method, "object version")
			WriteErr(w, r, ErrInfo{Err: err, Status: http.StatusNotImplemented})
			return true
		}
		return rejectEscaped(w, r, key, sub)
	case QparamMptUploadID, QparamMptUploads, QparamMptPartNo:
		return rejectEscaped(w, r, key, sub)
	}
	return false
}

func rejectEscaped(w http.ResponseWriter, r *http.Request, key, sub string) bool {
	if key == sub {
		return false
	}
	WriteErr(w, r, ErrInfo{Err: fmt.Errorf("invalid query parameter %q (expecting %q)", key, sub), Code: ErrCodeInvalidArgument})
	return true
}

// parse S3 `x-amz-copy-source` header => (bucket, object name, version ID)
// - format: [/]bucket/object[?versionId=ID], URL-encoded
// - split off the query at the first literal '?' before unescaping (escaped "%3F" belongs to the name)
// - path-unescape ('+' is a literal plus); upon malformed escape sequence use the raw value
// - reject consecutive or trailing slashes and empty bucket or object
//
// NOTE:
// clients that re-escape the header **when following the redirect** make the target
// compute a different (still escaped) object name than the one the proxy used to select
// the target
func ParseCopyObjSrc(src string) (bucket, object, versionID string, err error) {
	src, query, hasQuery := strings.Cut(src, "?")
	if hasQuery {
		vals, e := url.ParseQuery(query)
		if e != nil {
			return "", "", "", fmt.Errorf("invalid %s query %q: %v", cos.S3HdrObjSrc, query, e)
		}
		for k := range vals {
			if k != QparamVersionID {
				return "", "", "", fmt.Errorf("invalid %s query %q: unexpected %q", cos.S3HdrObjSrc, query, k)
			}
		}
		if len(vals[QparamVersionID]) > 1 {
			return "", "", "", fmt.Errorf("%s: duplicate %s", cos.S3HdrObjSrc, QparamVersionID)
		}
		versionID = vals.Get(QparamVersionID)
		if err := apc.ValidateOpaqueID(QparamVersionID, versionID); err != nil {
			return "", "", "", fmt.Errorf("%s: %w", cos.S3HdrObjSrc, err)
		}
	}
	if unescaped, e := url.PathUnescape(src); e == nil {
		src = unescaped
	}
	if strings.Contains(src, "//") {
		return "", "", "", fmt.Errorf("invalid %s %q: consecutive slashes (\"//\") are not supported", cos.S3HdrObjSrc, src)
	}
	if strings.HasSuffix(src, "/") {
		return "", "", "", fmt.Errorf("invalid %s %q: object names cannot end with a slash", cos.S3HdrObjSrc, src)
	}
	var found bool
	bucket, object, found = strings.Cut(strings.TrimPrefix(src, "/"), "/")
	if !found || bucket == "" || object == "" {
		return "", "", "", fmt.Errorf("invalid %s %q: expecting bucket/object", cos.S3HdrObjSrc, src)
	}
	return bucket, object, versionID, nil
}

// copying a given object version is not supported
func ErrCopyVersion(versionID string) ErrInfo {
	err := fmt.Errorf("%s with %s=%s is not supported", cos.S3HdrObjSrc, QparamVersionID, versionID)
	return ErrInfo{Err: err, Status: http.StatusNotImplemented, Code: ErrCodeNotImplemented}
}

// source of S3 response headers:
// - core.LOM:     stored, or else derived (may execute syscall)
// - cmn.ObjAttrs: stored (custom) only
type OAH interface {
	cos.OAH
	LastModifiedStr() (string, time.Time)
	ETag(mtime time.Time, allowSyscall bool) string
}

var (
	_ OAH = (*core.LOM)(nil)
	_ OAH = (*cmn.ObjAttrs)(nil)
)

// - attrs: Last-Modified, ETag (see GetValidators), x-amz-version-id, x-amz-meta-*
// - callers: see rsphdr
func SetS3Headers(hdr http.Header, oah OAH, v Validators) {
	// 1. Last-Modified
	if v.LastModified != "" {
		hdr.Set(cos.HdrLastModified, v.LastModified)
	}

	// 2. ETag (must be a quoted string: https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/ETag)
	if etag := v.ETag; etag != "" {
		debug.AssertFunc(func() bool { return etag[0] != '"' }, etag)
		hdr.Set(cos.HdrETag, cmn.QuoteETag(etag))
	}

	// 3. x-amz-version-id
	if hdr.Get(cos.S3VersionHeader) == "" {
		if ver, ok := oah.GetCustomKey(cmn.VersionObjMD); ok {
			hdr.Set(cos.S3VersionHeader, ver)
		}
	}

	// 4. finally, user metadata (X-Amz-Meta-...)
	for k, val := range oah.GetCustomMD() {
		if strings.HasPrefix(k, HeaderMetaPrefix) {
			hdr[strings.ToLower(k)] = []string{val} // lowercase on the wire (Header.Set would canonicalize)
		}
	}
}

// lowercase x-amz-meta-* header names
func LowercaseMetadataHeaders(hdr http.Header) {
	l := len(HeaderMetaPrefix)
	for key, values := range hdr {
		if len(key) > l && strings.EqualFold(key[:l], HeaderMetaPrefix) {
			if lower := strings.ToLower(key); lower != key {
				delete(hdr, key)
				hdr[lower] = values
			}
		}
	}
}

func (r *CopyObjectResult) MustMarshal(sgl *memsys.SGL) {
	sgl.Write(cos.UnsafeB(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func (r *InitiateMptUploadResult) MustMarshal(sgl *memsys.SGL) {
	sgl.Write(cos.UnsafeB(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func (r *CompleteMptUploadResult) MustMarshal(sgl *memsys.SGL) {
	sgl.Write(cos.UnsafeB(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func (r *ListPartsResult) MustMarshal(sgl *memsys.SGL) {
	sgl.Write(cos.UnsafeB(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func (r *ListMptUploadsResult) MustMarshal(sgl *memsys.SGL) {
	sgl.Write(cos.UnsafeB(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func (r *DeleteResult) MustMarshal(sgl *memsys.SGL) {
	sgl.Write(cos.UnsafeB(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func DecodeXML[T any](body []byte) (result T, _ error) {
	if err := xml.Unmarshal(body, &result); err != nil {
		return result, err
	}
	return result, nil
}

// read request body bounded by maxSize;
// return (body, 0, nil) or (nil, http status, err)
func ReadBody(r *http.Request, maxSize int, tag string) ([]byte, int, error) {
	if r.ContentLength > int64(maxSize) {
		return nil, http.StatusRequestEntityTooLarge, fmt.Errorf("%s exceeds %d bytes", tag, maxSize)
	}
	body, err := cos.ReadAll(io.LimitReader(r.Body, int64(maxSize)+1)) // +1 detects overflow without Content-Length
	if err != nil {
		return nil, http.StatusBadRequest, err
	}
	if len(body) > maxSize {
		return nil, http.StatusRequestEntityTooLarge, fmt.Errorf("%s exceeds %d bytes", tag, maxSize)
	}
	return body, 0, nil
}

// ReadBody (above) followed by xml.Unmarshal into `v`
func DecodeBodyXML(r *http.Request, v any, maxSize int, tag string) (int, error) {
	body, ecode, err := ReadBody(r, maxSize, tag)
	if err != nil {
		return ecode, err
	}
	return 0, xml.Unmarshal(body, v)
}
