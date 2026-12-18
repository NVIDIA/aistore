// Package api provides native Go-based API/SDK over HTTP(S).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package api

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"

	jsoniter "github.com/json-iterator/go"
)

const (
	httpMaxRetries = 5                      // maximum number of retries for an HTTP request
	httpRetrySleep = 100 * time.Millisecond // a sleep between HTTP request retries

	// Sleep between HTTP retries for error[rate of change requests exceeds limit] - must be > 1s:
	// From https://cloud.google.com/storage/quotas#objects
	// * "There is an update limit on each object of once per second..."
	httpRetryRateSleep = 1500 * time.Millisecond
)

// GET(object)
type (
	GetArgs struct {
		Context context.Context // optional; defaults to context.Background()

		// If not specified (or same: if `nil`), Writer defaults to `io.Discard`
		// (in other words, with no writer the object that is being read will be discarded)
		Writer io.Writer

		// Currently, this optional Query field can (optionally) carry:
		// - `apc.QparamETLName`: named ETL to transform the object (i.e., perform "inline transformation")
		// - `apc.QparamSilent`: do not log errors
		// - `apc.QparamLatestVer`: get latest version from the associated Cloud bucket; see also: `ValidateWarmGet`
		// - and also a group of parameters used to read aistore-supported serialized archives ("shards"),
		//   namely:
		//   - `apc.QparamArchpath`
		//   - `apc.QparamArchmime`
		//   - `apc.QparamArchregx`
		//   - `apc.QparamArchmode`
		// - TODO: add `apc.QparamValidateCksum`
		Query url.Values

		// BlobThreshold enables server-side blob download for a remote object
		// whose size is greater than or equal to the specified threshold (bytes).
		// Zero (default) disables the optimization.
		BlobThreshold int64

		// The field is used to facilitate a) range read, and b) blob download
		// E.g. range:
		// * Header.Set(cos.HdrRange, fmt.Sprintf("bytes=%d-%d", fromOffset, toOffset))
		//   For range formatting, see https://www.rfc-editor.org/rfc/rfc7233#section-2.1
		// E.g. blob download:
		// * Header.Set(apc.HdrBlobDownload, "true")
		Header http.Header
	}

	// `ObjAttrs` represents object attributes and can be further used to retrieve
	// the object's size, checksum, version, and other metadata.
	//
	// Note that while `GetObject()` and related GET APIs return `ObjAttrs`,
	// `HeadObjectV2()` returns `cmn.ObjectPropsV2`.
	ObjAttrs struct {
		wrespHeader http.Header
		n           int64
	}
)

// PUT(object)
//   - Cksum is optional; when provided:
//     if object exists: load the object's metadata, compare checksums - skip writing if equal
//     otherwise, compare the two checksums upon writing (aka, "end-to-end protection")
//   - SkipVC:
//     skip loading existing object's metadata in order to
//     compare its Checksum and update its existing Version (if exists);
//     can be used to reduce PUT latency when massively writing new content (or simply don't care)
type (
	PutArgs struct {
		Context    context.Context // optional; defaults to context.Background()
		Reader     cos.ReadOpenCloser
		Cksum      *cos.Cksum
		Header     http.Header
		BaseParams BaseParams
		Bck        cmn.Bck
		ObjName    string
		Size       uint64
		SkipVC     bool
	}
)

// HEAD(object)
type (
	// optional
	HeadArgs struct {
		VersionID     string // `apc.QparamVersionID`    - exact version only (no multi-versioning); see docs/s3compat
		FltPresence   int    // `apc.QparamFltPresence`  - in-cluster vs remote; for enumerated values, see api/apc/query
		Silent        bool   // `apc.QparamSilent`       - when true, do not log (not-found) error
		LatestVer     bool   // `apc.QparamLatestVer`    - check (with remote backend) whether in-cluster version is the latest
		ValidateCksum bool   // `apc.QparamValidateCksum`- validate (ie., recompute and check) in-cluster object's checksums
	}
)

// APPEND, Archive, Promote (object)
type (
	// Archive files and directories
	PutApndArchArgs struct {
		ArchPath string // filename _in_ archive
		Mime     string // user-specified mime type, takes precedence if defined
		PutArgs
		Flags int64 // apc.ArchAppend and apc.ArchAppendIfExist (the former requires destination shard to exist)
	}

	// APPEND(object)
	AppendArgs struct {
		Reader     cos.ReadOpenCloser
		BaseParams BaseParams
		Bck        cmn.Bck
		Object     string
		Handle     string
		Size       int64
	}
	FlushArgs struct {
		Cksum      *cos.Cksum
		BaseParams BaseParams
		Bck        cmn.Bck
		Object     string
		Handle     string
	}
)

// Copy and Transform Object APIs
type (
	CopyArgs struct {
		FromBck     cmn.Bck
		FromObjName string
		ToBck       cmn.Bck
		ToObjName   string // if empty, defaults to FromObjName
		LatestVer   bool   // see also: QparamLatestVer
		Sync        bool   // see also: 'versioning.synchronize'
	}
	TransformArgs struct {
		CopyArgs
		ETL
	}
)

// GET(object) =========================================================================================
//
// If GetArgs.Writer is specified GetObject will use it to write the response body;
// otherwise, it'll `io.Discard` the latter.
// `io.Copy` is used internally to copy response bytes from the request to the writer.
// Returns `ObjAttrs` that can be further used to get the size and other object metadata.

func (args *GetArgs) ret() (w io.Writer, q url.Values, hdr http.Header) {
	w = io.Discard
	if args == nil {
		return
	}
	if args.Writer != nil {
		w = args.Writer
	}
	q, hdr = args.Query, args.Header
	return
}

func (args *GetArgs) blobThresholdHeader(hdr http.Header) (http.Header, error) {
	if args == nil || args.BlobThreshold == 0 {
		return hdr, nil
	}
	if args.BlobThreshold < 0 {
		return nil, fmt.Errorf("invalid blob threshold %d: expecting a non-negative value", args.BlobThreshold)
	}
	if _, ok := hdr[apc.HdrBlobThreshold]; ok {
		return nil, fmt.Errorf("cannot use blob threshold argument with %q header", apc.HdrBlobThreshold)
	}

	hdr = hdr.Clone()
	if hdr == nil {
		hdr = make(http.Header, 2)
	}
	hdr.Set(apc.HdrBlobThreshold, strconv.FormatInt(args.BlobThreshold, 10))
	return hdr, nil
}

func (oah *ObjAttrs) Size() int64 {
	if oah.n == 0 { // unlikely
		oah.n = oah.Attrs().Size
	}
	return oah.n
}

func (oah *ObjAttrs) Attrs() (out cmn.ObjAttrs) {
	var err error
	out.Cksum, err = out.FromHeader(oah.wrespHeader)
	debug.AssertNoErr(err)
	return out
}

// e.g. usage: range read response
func (oah *ObjAttrs) RespHeader() http.Header {
	return oah.wrespHeader
}

func GetObject(bp BaseParams, bck cmn.Bck, objName string, args *GetArgs) (oah ObjAttrs, err error) {
	if args == nil {
		args = &GetArgs{}
	}
	var (
		wresp     *wrappedResp
		w, q, hdr = args.ret()
		qall      = qalloc()
	)
	if hdr, err = args.blobThresholdHeader(hdr); err != nil {
		qfree(qall)
		return oah, err
	}

	bp.Method = http.MethodGet
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		bck.SetQuery(qall)
		reqParams.Query = qall
		reqParams.Header = hdr
		reqParams.ctx = args.Context
	}
	// copy qparams over, if any
	for k, vs := range q {
		var v string
		if len(vs) > 0 {
			v = vs[0]
		}
		reqParams.Query.Set(k, v)
	}
	wresp, err = reqParams.doWriter(w)

	FreeRp(reqParams)
	qfree(qall)
	if err == nil {
		oah.wrespHeader, oah.n = wresp.Header, wresp.n
	}
	return oah, err
}

// Same as above with checksum validation.
// Returns `cmn.ErrInvalidCksum` when the expected and actual checksum values
// are different.
//
// NOTE:
// - Do not use for Read Range requests (`cos.HdrRange`) unless the bucket's
//   checksum config has EnableReadRange=true (`enable_read_range = true`).
// - When EnableReadRange=false, the server returns the FULL-OBJECT checksum
//   even for a ranged GET; validating the range payload against that will fail
//   with `cmn.ErrInvalidCksum`.

func GetObjectWithValidation(bp BaseParams, bck cmn.Bck, objName string, args *GetArgs) (oah ObjAttrs, err error) {
	if args == nil {
		args = &GetArgs{}
	}
	w, q, hdr := args.ret()
	hdr, err = args.blobThresholdHeader(hdr)
	if err != nil {
		return oah, err
	}
	bp.Method = http.MethodGet
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		reqParams.Query = bck.AddToQuery(q)
		reqParams.Header = hdr
		reqParams.ctx = args.Context
	}

	var (
		resp  *http.Response
		wresp *wrappedResp
	)
	resp, err = reqParams.do()
	if err != nil {
		FreeRp(reqParams)
		return oah, err
	}

	wresp, err = reqParams.readValidate(resp, w)
	cos.DrainReader(resp.Body)
	resp.Body.Close()
	FreeRp(reqParams)
	if err == nil {
		oah.wrespHeader, oah.n = wresp.Header, wresp.n
	} else if errors.Is(err, errNilCksum) {
		err = fmt.Errorf("%s is not checksummed, cannot validate", bck.Cname(objName))
	}
	return oah, err
}

// Returns reader of the requested object. It does not read body
// bytes, nor validates a checksum. Caller is responsible for closing the reader.
func GetObjectReader(bp BaseParams, bck cmn.Bck, objName string, args *GetArgs) (r io.ReadCloser, size int64, err error) {
	r, oah, err := GetObjectReaderWithAttrs(bp, bck, objName, args)
	return r, oah.n, err
}

// return the reader and attributes from the same GET response
// - do not read the body or validate its checksum; caller must close the reader
func GetObjectReaderWithAttrs(bp BaseParams, bck cmn.Bck, objName string, args *GetArgs) (r io.ReadCloser, oah ObjAttrs, err error) {
	if args == nil {
		args = &GetArgs{}
	}
	_, q, hdr := args.ret()
	hdr, err = args.blobThresholdHeader(hdr)
	if err != nil {
		return nil, oah, err
	}
	q = bck.AddToQuery(q)
	bp.Method = http.MethodGet
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		reqParams.Query = q
		reqParams.Header = hdr
		reqParams.ctx = args.Context
	}
	var wresp *wrappedResp
	wresp, r, err = reqParams.doStream()
	if err == nil {
		oah.wrespHeader, oah.n = wresp.Header, wresp.ContentLength
	}
	FreeRp(reqParams)
	return r, oah, err
}

// PUT(object) ============================================================================================
//
// Uses the specified reader (`args.Reader`) to write a new object (or a new version of the object).
// Assumes that `args.Reader` is already opened and ready for usage.
// Returns `ObjAttrs` that can be further used to get the size and other object metadata.

func (args *PutArgs) getBody() (io.ReadCloser, error) { return args.Reader.Open() }

func (args *PutArgs) put(reqArgs *cmn.HreqArgs) (*http.Request, error) {
	if args.Context != nil {
		if err := args.Context.Err(); err != nil {
			return nil, err
		}
	}
	req, err := reqArgs.Req()
	if err != nil {
		return nil, cmn.NewErrCreateHreq(err)
	}
	if args.Context != nil {
		req = req.WithContext(args.Context)
	}
	// Go http doesn't automatically set this for files, so to handle redirect we do it here.
	req.GetBody = args.getBody

	// compute client-side checksum
	if cksum := args.Cksum; cksum != nil {
		var (
			typ = cksum.Ty()
			val = cksum.Val()
		)
		if typ != "" && typ != cos.ChecksumNone {
			req.Header.Set(apc.HdrObjCksumType, typ)
			if val == "" {
				rocs, ok := args.Reader.(io.Seeker)
				if !ok {
					err := fmt.Errorf("cannot compute client-side checksum: reader (%T) does not implement io.Seeker",
						args.Reader)
					return nil, cmn.NewErrCreateHreq(err)
				}
				_, ckhash, err := cos.ChecksumReader(args.Reader, typ)
				if err != nil {
					return nil, cmn.NewErrCreateHreq(err)
				}
				val = hex.EncodeToString(ckhash.Sum())
				if _, err := rocs.Seek(0, io.SeekStart); err != nil {
					return nil, cmn.NewErrCreateHreq(err)
				}
			}
			req.Header.Set(apc.HdrObjCksumVal, val)
		}
	}

	if args.Size != 0 {
		req.ContentLength = int64(args.Size) // as per https://tools.ietf.org/html/rfc7230#section-3.3.2
	}
	SetAuxHeaders(req, &args.BaseParams)
	return req, nil
}

func PutObject(args *PutArgs) (oah ObjAttrs, err error) {
	var (
		resp *http.Response
		q    = qalloc()
	)
	args.Bck.SetQuery(q)
	if args.SkipVC {
		q.Set(apc.QparamSkipVC, "true")
	}
	reqArgs := cmn.AllocHra()
	{
		reqArgs.Method = http.MethodPut
		reqArgs.Base = args.BaseParams.URL
		reqArgs.Path = apc.URLPathObjects.Join(args.Bck.Name, args.ObjName)
		reqArgs.Query = q
		reqArgs.BodyR = args.Reader
		reqArgs.Header = args.Header
	}
	resp, err = DoWithRetry(args.BaseParams.Client, args.put, reqArgs) //nolint:bodyclose // is closed inside
	cmn.FreeHra(reqArgs)
	qfree(q)
	if err == nil {
		oah.wrespHeader = resp.Header
	}
	return
}

func copyOrTransformObject(bp BaseParams, args *CopyArgs, etl *ETL) error {
	var (
		q         = qalloc()
		toObjName = cos.Left(args.ToObjName, args.FromObjName)
	)
	args.FromBck.SetQuery(q)
	args.ToBck.AddUnameToQuery(q, apc.QparamObjTo, toObjName)
	if etl != nil {
		if etl.ETLName != "" {
			q.Add(apc.QparamETLName, etl.ETLName)
		}
		if etl.TransformArgs != nil {
			s, err := jsoniter.MarshalToString(etl.TransformArgs)
			if err != nil {
				return err
			}
			q.Add(apc.QparamETLTransformArgs, s)
		}
		if etl.pipeline != nil {
			q.Add(apc.QparamETLPipeline, strings.Join(etl.pipeline, apc.ETLPipelineSeparator))
		}
	}
	if args.LatestVer {
		q.Set(apc.QparamLatestVer, "true")
	}
	if args.Sync {
		q.Set(apc.QparamSync, "true")
	}

	bp.Method = http.MethodPut
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(args.FromBck.Name, args.FromObjName)
		reqParams.Query = q
	}
	err := reqParams.DoRequest()

	FreeRp(reqParams)
	qfree(q)
	return err
}

// Copy an object from source bucket/object to destination bucket[/object].
// This is a synchronous, blocking operation.
// If ToObjName is empty, uses FromObjName as the destination.
func CopyObject(bp BaseParams, args *CopyArgs) error {
	return copyOrTransformObject(bp, args, nil /*etl*/)
}

// Same as CopyObject, but with an ETL transformation
func TransformObject(bp BaseParams, args *TransformArgs) error {
	return copyOrTransformObject(bp, &args.CopyArgs, &args.ETL)
}

// HeadObject returns legacy object properties; it can also establish in-cluster presence.
// - fltPresence:  as per QparamFltPresence enum (for values and comments, see api/apc/query.go)
// - silent==true: not to log (not-found) error
//
// Deprecated: Use HeadObjectV2. HeadObject sends a native HEAD request without
// `props`, which selects the legacy v1 server response.
func HeadObject(bp BaseParams, bck cmn.Bck, objName string, args HeadArgs) (op *cmn.ObjectProps, err error) {
	q := qalloc()
	bck.SetQuery(q)
	q.Set(apc.QparamFltPresence, strconv.Itoa(args.FltPresence))
	if args.Silent {
		q.Set(apc.QparamSilent, "true")
	}
	if args.LatestVer {
		q.Set(apc.QparamLatestVer, "true")
	}
	if args.ValidateCksum {
		q.Set(apc.QparamValidateCksum, "true")
	}
	if args.VersionID != "" {
		q.Set(apc.QparamVersionID, args.VersionID)
	}

	reqParams := AllocRp()
	bp.Method = http.MethodHead
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		reqParams.Query = q
	}
	op, err = headobj(reqParams, args.FltPresence == apc.FltPresentNoProps)

	FreeRp(reqParams)
	qfree(q)
	return op, err
}

func headobj(reqParams *ReqParams, noprops bool) (*cmn.ObjectProps, error) {
	hdr, _, err := reqParams.doReqHdr()
	if err != nil {
		return nil, err
	}
	if noprops {
		return nil, err
	}

	// first, cnm.ObjAttrs (compare with `t.objHead`)
	op := &cmn.ObjectProps{}
	op.Cksum, err = op.ObjAttrs.FromHeader(hdr)
	if err != nil {
		debug.AssertNoErr(err)
		return nil, err
	}

	// second, all the rest
	err = cmn.IterFields(op, func(tag string, field cmn.IterField) (error, bool) {
		name := apc.PropToHeader(tag) // internal (json) obj prop => canonical http header
		v, ok := hdr[name]
		if !ok {
			return nil, false // skip missing
		}
		// single-value
		return field.SetValue(v[0], true /*force*/), false
	}, cmn.IterOpts{OnlyRead: false})

	return op, err
}

// HeadObjectV2 performs HEAD request with selective property retrieval.
//
// Returns ObjectPropsV2 with only the requested properties populated (via `props` parameter).
// Use comma-separated property names from apc.GetProps* constants.
//
// Example:
//
//	props := apc.JoinProps(apc.GetPropsSize, apc.GetPropsChecksum)
//	opV2, err := api.HeadObjectV2(bp, bck, objName, props, args)
func HeadObjectV2(bp BaseParams, bck cmn.Bck, objName, props string, args HeadArgs) (op *cmn.ObjectPropsV2, err error) {
	q := qalloc()
	bck.SetQuery(q)
	q.Set(apc.QparamFltPresence, strconv.Itoa(args.FltPresence))
	if args.Silent {
		q.Set(apc.QparamSilent, "true")
	}
	if args.LatestVer {
		q.Set(apc.QparamLatestVer, "true")
	}
	if args.ValidateCksum {
		q.Set(apc.QparamValidateCksum, "true")
	}
	if args.VersionID != "" {
		q.Set(apc.QparamVersionID, args.VersionID)
	}

	if props == "" {
		props = apc.GetPropsNameSize // default
	}
	q.Set(apc.QparamProps, props)

	reqParams := AllocRp()
	bp.Method = http.MethodHead
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		reqParams.Query = q
	}
	op, err = headobjV2(reqParams, args.FltPresence == apc.FltPresentNoProps, props)

	FreeRp(reqParams)
	qfree(q)
	return op, err
}

func headobjV2(reqParams *ReqParams, noprops bool, props string) (*cmn.ObjectPropsV2, error) {
	hdr, _, err := reqParams.doReqHdr()
	if err != nil {
		return nil, err
	}
	if noprops {
		return nil, err
	}

	op := &cmn.ObjectPropsV2{}
	if err := op.FromHeaders(hdr, props); err != nil {
		return nil, err
	}
	return op, nil
}

// TODO: add CheckPresence(bp BaseParams, bck cmn.Bck, objName string) error
// as a convenience wrapper around HeadObjectV2 for presence-only checks (FltPresentNoProps).

// SetObjectCustomProps ================================================================================
//
// Given cos.StrKVs (map[string]string) keys and values, sets object's custom properties.
// By default, adds new or updates existing custom keys.
// Use `setNewCustomMDFlag` to _replace_ all existing keys with the specified (new) ones.
// See also: HeadObjectV2() and apc.HdrObjCustomMD

func SetObjectCustomProps(bp BaseParams, bck cmn.Bck, objName string, custom cos.StrKVs, setNew bool) error {
	var (
		actMsg = apc.ActMsg{Value: custom}
		q      = qalloc()
	)
	if setNew {
		q = bck.AddToQuery(q)
		q.Set(apc.QparamNewCustom, "true")
	} else {
		q = bck.AddToQuery(q)
	}
	bp.Method = http.MethodPatch
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		reqParams.Body = cos.MustMarshal(actMsg)
		reqParams.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
		reqParams.Query = q
	}
	err := reqParams.DoRequest()
	FreeRp(reqParams)
	qfree(q)
	return err
}

// DELETE(object) ======================================================================================

func DeleteObject(bp BaseParams, bck cmn.Bck, objName string) error {
	q := qalloc()
	bp.Method = http.MethodDelete
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		bck.SetQuery(q)
		reqParams.Query = q
	}
	err := reqParams.DoRequest()

	FreeRp(reqParams)
	qfree(q)
	return err
}

// Evict(object) ======================================================================================

func EvictObject(bp BaseParams, bck cmn.Bck, objName string) error {
	var (
		q      = qalloc()
		actMsg = apc.ActMsg{Action: apc.ActEvictObjects, Name: cos.JoinW0(bck.Name, objName)}
	)
	bp.Method = http.MethodDelete
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		reqParams.Body = cos.MustMarshal(actMsg)
		reqParams.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
		bck.SetQuery(q)
		reqParams.Query = q
	}
	err := reqParams.DoRequest()

	FreeRp(reqParams)
	qfree(q)
	return err
}

// Prefetch(object) ======================================================================================
//
// A convenience method added for "symmetry" with the evict (above)
// (compare with api.PrefetchList and api.PrefetchRange)

func PrefetchObject(bp BaseParams, bck cmn.Bck, objName string) (string, error) {
	var msg apc.PrefetchMsg
	msg.ObjNames = []string{objName}
	return Prefetch(bp, bck, &msg)
}

// Archive the content of a reader (`args.Reader` - e.g., an open file). =======================================
// Destination, depending on the options, can be an existing (.tar, .tgz or .tar.gz, .zip, .tar.lz4)
// formatted object (aka "shard") or a new one (or, a new version).
// ---
// For the updated list of supported archival formats -- aka MIME types -- see cmn/cos/archive.go.
// --
// See also:
// - api.ArchiveMultiObj(msg.AppendIfExists = true)
// - api.AppendObject

func PutApndArch(args *PutApndArchArgs) (err error) {
	q := qalloc()
	q = args.Bck.AddToQuery(q)
	q.Set(apc.QparamArchpath, args.ArchPath)
	q.Set(apc.QparamArchmime, args.Mime)

	reqArgs := cmn.AllocHra()
	{
		reqArgs.Method = http.MethodPut
		reqArgs.Base = args.BaseParams.URL
		reqArgs.Path = apc.URLPathObjects.Join(args.Bck.Name, args.ObjName)
		reqArgs.Query = q
		reqArgs.BodyR = args.Reader
	}
	if args.Flags != 0 {
		flags := strconv.FormatInt(args.Flags, 10)
		reqArgs.Header = http.Header{apc.HdrPutApndArchFlags: []string{flags}}
	}
	putArgs := &args.PutArgs
	_, err = DoWithRetry(args.BaseParams.Client, putArgs.put, reqArgs) //nolint:bodyclose // is closed inside
	cmn.FreeHra(reqArgs)
	qfree(q)
	return
}

// Append(object) ===============================================================================
// Uses specified reader (`args.Reader`) to append the corresponding content to an object.
// The API can be called multiple times - each call returns a handle
// that may be used for subsequent append requests.
// Once all the "appending" is done, the caller must call `api.FlushObject`
// to finalize the object.
// NOTE:
// object becomes visible (to clients) and accessible only _after_ the call to `api.FlushObject`.

func (args *AppendArgs) getBody() (io.ReadCloser, error) { return args.Reader.Open() }

func (args *AppendArgs) _append(reqArgs *cmn.HreqArgs) (*http.Request, error) {
	req, err := reqArgs.ReqDeprecated() // TODO: deprecated; use reqArgs.Req()
	if err != nil {
		return nil, cmn.NewErrCreateHreq(err)
	}
	// The HTTP package doesn't automatically set this for files, so it has to be done manually
	// If it wasn't set, we would need to deal with the redirect manually.
	req.GetBody = args.getBody
	if args.Size != 0 {
		req.ContentLength = args.Size // as per https://tools.ietf.org/html/rfc7230#section-3.3.2
	}
	SetAuxHeaders(req, &args.BaseParams)
	return req, nil
}

func AppendObject(args *AppendArgs) (string /*handle*/, error) {
	q := qalloc()
	q.Set(apc.QparamAppendType, apc.AppendOp)
	q.Set(apc.QparamAppendHandle, args.Handle)
	q = args.Bck.AddToQuery(q)

	reqArgs := cmn.AllocHra()
	{
		reqArgs.Method = http.MethodPut
		reqArgs.Base = args.BaseParams.URL
		reqArgs.Path = apc.URLPathObjects.Join(args.Bck.Name, args.Object)
		reqArgs.Query = q
		reqArgs.BodyR = args.Reader
	}
	wresp, err := DoWithRetry(args.BaseParams.Client, args._append, reqArgs) //nolint:bodyclose // it's closed inside
	cmn.FreeHra(reqArgs)
	qfree(q)
	if err != nil {
		return "", err
	}
	return wresp.Header.Get(apc.HdrAppendHandle), err
}

// FlushObject must be called after all the appends (via `api.AppendObject`).
// To "flush", it uses the handle returned by `api.AppendObject`.
// This call will create a fully operational and accessible object.
func FlushObject(args *FlushArgs) error {
	var (
		header http.Header
		q      = qalloc()
		method = args.BaseParams.Method
	)
	q.Set(apc.QparamAppendType, apc.FlushOp)
	q.Set(apc.QparamAppendHandle, args.Handle)
	q = args.Bck.AddToQuery(q)

	if args.Cksum != nil && args.Cksum.Ty() != cos.ChecksumNone {
		header = make(http.Header)
		header.Set(apc.HdrObjCksumType, args.Cksum.Ty())
		header.Set(apc.HdrObjCksumVal, args.Cksum.Val())
	}
	args.BaseParams.Method = http.MethodPut
	reqParams := AllocRp()
	{
		reqParams.BaseParams = args.BaseParams
		reqParams.Path = apc.URLPathObjects.Join(args.Bck.Name, args.Object)
		reqParams.Query = q
		reqParams.Header = header
	}
	err := reqParams.DoRequest()
	FreeRp(reqParams)
	qfree(q)
	args.BaseParams.Method = method
	return err
}

// Rename(object) ==============================================================================
// renames object name from `oldName` to `newName`. Works only within a given specified bucket.

func RenameObject(bp BaseParams, bck cmn.Bck, oldName, newName string) error {
	q := qalloc()
	bp.Method = http.MethodPost
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, oldName)
		reqParams.Body = cos.MustMarshal(apc.ActMsg{Action: apc.ActRenameObject, Name: newName})
		reqParams.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
		bck.SetQuery(q)
		reqParams.Query = q
	}
	err := reqParams.DoRequest()

	FreeRp(reqParams)
	qfree(q)
	return err
}

// Promote =========================================================================================
// Promote POSIX files and/or directories under apc.PromoteRoot to (become) in-cluster objects.

func Promote(bp BaseParams, bck cmn.Bck, args *apc.PromoteArgs) (xid string, err error) {
	var (
		q      = qalloc()
		actMsg = apc.ActMsg{Action: apc.ActPromote, Name: args.SrcFQN, Value: args}
	)

	bp.Method = http.MethodPost
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name)
		reqParams.Body = cos.MustMarshal(actMsg)
		reqParams.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
		bck.SetQuery(q)
		reqParams.Query = q
	}
	_, err = reqParams.doReqStr(&xid)

	FreeRp(reqParams)
	qfree(q)
	return xid, err
}

// Check if an object is currently locked by ongoing operations.
// Handles HTTP status from AIStore:
// - 200 OK:       object unlocked
// - 202 Accepted: read lock (NOTE: internal convention)
// - 423 Locked:   write lock
// Returns {apc.LockNone, ...} enum or an error
func CheckObjectLock(bp BaseParams, bck cmn.Bck, objName string) (int, error) {
	var (
		q      = qalloc()
		actMsg = apc.ActMsg{Action: apc.ActCheckLock}
	)

	bp.Method = http.MethodPost
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathObjects.Join(bck.Name, objName)
		reqParams.Body = cos.MustMarshal(actMsg)
		reqParams.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
		bck.SetQuery(q)
		reqParams.Query = q
	}

	resp, err := reqParams.do()
	FreeRp(reqParams)
	qfree(q)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()

	switch status := resp.StatusCode; status {
	case http.StatusAccepted: // NOTE convention
		return apc.LockRead, nil
	case http.StatusLocked:
		return apc.LockWrite, nil
	case http.StatusOK:
		return apc.LockNone, nil
	default:
		err := &cmn.ErrHTTP{Message: http.StatusText(status), Status: status}
		return 0, err
	}
}

//
// misc. helpers
//

// DoWithRetry executes `http-client.Do` and retries *retriable connection errors*,
// such as "broken pipe" and "connection refused".
// This function always closes the `reqArgs.BodR`, even in case of error.
// Usage: PUT and similar requests that transfer payload from the user side.
// NOTE: always closes request body reader (reqArgs.BodyR) - explicitly or via Do()
// TODO: refactor

type newRequestCB func(args *cmn.HreqArgs) (*http.Request, error)

func DoWithRetry(client *http.Client, cb newRequestCB, reqArgs *cmn.HreqArgs) (resp *http.Response, err error) {
	var (
		req    *http.Request
		doErr  error
		sleep  = httpRetrySleep
		reader = reqArgs.BodyR.(cos.ReadOpenCloser)
	)
	// first time
	if req, err = cb(reqArgs); err != nil {
		cos.Close(reader)
		return nil, err
	}
	resp, doErr = client.Do(req)
	err = doErr
	if !_retry(doErr, resp) {
		goto exit
	}
	if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
		sleep = httpRetryRateSleep
	}

	// retry
	for range httpMaxRetries {
		var r io.ReadCloser
		time.Sleep(sleep)
		sleep += sleep / 2
		if r, err = reader.Open(); err != nil {
			_close(resp, doErr)
			return resp, err
		}
		reqArgs.BodyR = r

		if req, err = cb(reqArgs); err != nil {
			cos.Close(r)
			_close(resp, doErr)
			return resp, err
		}
		_close(resp, doErr)
		resp, doErr = client.Do(req)
		err = doErr
		if !_retry(doErr, resp) {
			goto exit
		}
		runtime.Gosched() // poor man's jitter
	}
exit:
	if err == nil {
		reqParams := AllocRp()
		err = reqParams.checkResp(resp)
		cos.DrainReader(resp.Body)
		FreeRp(reqParams)
	}
	_close(resp, doErr)
	return resp, err
}

func _close(resp *http.Response, doErr error) {
	if resp != nil && doErr == nil {
		cos.Close(resp.Body)
	}
}

func _retry(err error, resp *http.Response) bool {
	if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
		return true
	}
	return err != nil && cos.IsErrRetriableConn(err)
}
