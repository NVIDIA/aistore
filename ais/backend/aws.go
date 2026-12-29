//go:build aws

// Package backend contains core/backend interface implementations for supported backend providers.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package backend

// ETag quoting:
// - S3 returns quoted, opaque ETags: "<md5>" or "<md5>-<number-of-parts>" (multipart)
// - store unquoted (see cmn.BackendHelpers.Amazon.EncodeETag)
// - quote when sending If-Match (cmn.QuoteETag)

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	aiss3 "github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/tracing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	s3manager "github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

type (
	s3bp struct {
		t  core.TargetPut
		mm *memsys.MMSA
		base
	}
	// sessConf resolves the (profile, region, endpoint) tuple used to build - or
	// look up in the `clients` cache - an *s3.Client for a given bucket.
	//
	// It is intentionally short-lived and local: one instance per backend call
	// (HeadBucket, GetObjReader, PutObj, and so on). Unlike `sessConf`, the resulting
	// *s3.Client is cached and shared across goroutines (SDK: concurrent-safe).
	sessConf struct {
		bck *cmn.Bck

		// selected S3 client (s3.Client) tuple
		profile  string
		region   string
		endpoint string
	}
)

var (
	// map[string]*s3.Client, with one s3.Client a.k.a. "svc"
	// per (profile, region, endpoint) triplet
	clients sync.Map

	s3Endpoint string
	awsProfile string
)

// per call: single attempt (see sdkRetryNone)
var (
	s3NoRetry     = sdkRetryNone.s3()
	s3NoRetryOpts = []func(*s3.Options){noRetryOpt}
)

// per-call options: single attempt when the caller retries on its own
func awsCallOpts(ctx context.Context) []func(*s3.Options) {
	if cmn.IsNoRetry(ctx) {
		return s3NoRetryOpts
	}
	return nil
}

// interface guard
var _ core.Backend = (*s3bp)(nil)

// environment variables => static defaults that can still be overridden via bck.Props.Extra.AWS
// in addition to these two (below), default bucket region = env.AwsDefaultRegion()
func NewAWS(t core.TargetPut, tstats stats.Tracker, startingUp bool) (core.Backend, error) {
	s3Endpoint = os.Getenv(env.AWSEndpoint)
	awsProfile = os.Getenv(env.AWSProfile)
	bp := &s3bp{
		t:    t,
		mm:   t.PageMM(),
		base: base{provider: apc.AWS},
	}
	// register metrics
	bp.base.init(t.Snode(), tstats, startingUp)
	// reset clients map
	clients.Clear()
	return bp, nil
}

// as core.Backend --------------------------------------------------------------

//
// HEAD BUCKET
//

// HeadBucket queries the backend S3 bucket and returns props
//
// `sessConf.region` is normally expected to come from bucket props or from
// AWS SDK config resolution (`sessConf.options()` back-fills it from
// `options.Region`).
//
// If the bucket's region is still unknown after creating the client, HeadBucket
// resolves it via `_location` and caches the client under the complete
// (profile, region, endpoint) tuple.
func (*s3bp) HeadBucket(_ context.Context, bck *meta.Bck) (cos.StrKVs, int, error) {
	const tag = "[svc.head_bucket]"
	var (
		cloudBck = bck.RemoteBck()
		sessConf = sessConf{bck: cloudBck}
	)
	svc, err := sessConf.s3client("")
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infoln(tag, cloudBck.String(), sessConf.detail())
	}

	var located bool
	if sessConf.region == "" {
		var region string
		if region, err = _location(svc, cloudBck.Name); err != nil {
			ecode, errV := awsErrorToAISError(err, cloudBck, "", sessConf.detail())
			return nil, ecode, errV
		}
		located = true
		if cmn.Rom.V(4, cos.ModBackend) {
			nlog.Infoln(tag, cloudBck.Name, "region", region)
		}
		sessConf.region = region
		svc, err = sessConf.s3client(tag)
		debug.AssertNoErr(err)
		if err != nil {
			return nil, http.StatusInternalServerError, err // (awsLoadConfig w/ error already normalized)
		}
	}

	// return a few assorted fields, specifically to fill-in vendor-specific `cmn.ExtraProps`
	bckProps := make(cos.StrKVs, 4)
	bckProps[apc.HdrBackendProvider] = apc.AWS
	bckProps[apc.HdrS3Region] = sessConf.region
	bckProps[apc.HdrS3Endpoint] = ""
	if bck.Props != nil {
		bckProps[apc.HdrS3Endpoint] = bck.Props.Extra.AWS.Endpoint
	}

	// bucket versioning
	const warnUnknown = "versioning unknown (proceeding without versioning metadata), err:"
	versioned, errV := _versioning(svc, cloudBck)
	if errV != nil {
		ecode, err := awsErrorToAISError(errV, cloudBck, "", sessConf.detail())
		// proceed anyway when s3.GetBucketVersioning returns "authorization failures" or
		// "not implemented"; anything else would be unlikely - hence error
		switch ecode {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusMethodNotAllowed,
			http.StatusNotImplemented /*compatibles*/ :
			if located {
				nlog.Warningln(tag, cloudBck.String(), warnUnknown, errV)
				return bckProps, 0, nil
			}
		default:
			return nil, ecode, err
		}

		if _, err = _location(svc, cloudBck.Name); err != nil {
			ecode, err = awsErrorToAISError(err, cloudBck, "", sessConf.detail())
			return nil, ecode, err
		}
		nlog.Warningln(tag, cloudBck.String(), warnUnknown, errV)
		return bckProps, 0, nil
	}
	bckProps[apc.HdrBucketVerEnabled] = strconv.FormatBool(versioned)
	return bckProps, 0, nil
}

func _location(svc *s3.Client, bckName string) (string, error) {
	resp, err := svc.HeadBucket(context.Background(), &s3.HeadBucketInput{
		Bucket: aws.String(bckName),
	})
	if err != nil {
		return "", err
	}
	if resp.BucketRegion != nil && *resp.BucketRegion != "" {
		return *resp.BucketRegion, nil
	}
	return env.AwsDefaultRegion(), nil // env "AWS_REGION" or "us-east-1" - in that order
}

func _versioning(svc *s3.Client, bck *cmn.Bck) (enabled bool, errV error) {
	input := &s3.GetBucketVersioningInput{Bucket: aws.String(bck.Name)}
	result, err := svc.GetBucketVersioning(context.Background(), input)
	if err != nil {
		return false, err
	}
	enabled = result.Status == types.BucketVersioningStatusEnabled
	return
}

//
// LIST OBJECTS
//

// NOTE: obtaining versioning info is extremely slow - to avoid timeouts, imposing a hard limit on the page size
const versionedPageSize = 20

func (*s3bp) ListObjects(ctx context.Context, bck *meta.Bck, msg *apc.LsoMsg, lst *cmn.LsoRes) (ecode int, _ error) {
	const tag = "list_objects"
	var (
		h          = cmn.BackendHelpers.Amazon
		cloudBck   = bck.RemoteBck()
		sessConf   = sessConf{bck: cloudBck}
		versioning bool
	)
	lst.ContinuationToken = ""

	svc, err := sessConf.s3client(tag)
	if err != nil {
		return 0, err
	}
	params := &s3.ListObjectsV2Input{Bucket: aws.String(cloudBck.Name)}

	// in re: `apc.LsNoDirs` and `apc.LsNoRecursion`, see:
	// https://github.com/NVIDIA/aistore/blob/main/docs/howto_virt_dirs.md

	if msg.IsFlagSet(apc.LsNoRecursion) {
		params.Delimiter = aws.String("/")
	}
	if prefix := msg.Prefix; prefix != "" {
		params.Prefix = aws.String(prefix)
	}
	if msg.ContinuationToken != "" {
		params.ContinuationToken = aws.String(msg.ContinuationToken)
	} else if msg.StartAfter != "" {
		params.StartAfter = aws.String(msg.StartAfter) // first page only
	}

	if bck.Props != nil && bck.Props.Versioning.Enabled {
		if msg.WantProp(apc.GetPropsVersion) {
			// listing s3 versions is expensive - moved it further behind the feature flag
			versioning = bck.Props.Features.IsSet(feat.S3ListObjectVersions)
			if !versioning && cloudBck.Provider != bck.Provider && cloudBck.Props != nil {
				versioning = cloudBck.Props.Features.IsSet(feat.S3ListObjectVersions)
			}
		}
	}
	msg.PageSize = calcPageSize(msg.PageSize, bck.MaxPageSize())
	if versioning {
		msg.PageSize = min(versionedPageSize, msg.PageSize)
	}
	params.MaxKeys = aws.Int32(int32(msg.PageSize))

	resp, err := svc.ListObjectsV2(ctx, params, awsCallOpts(ctx)...)
	if err != nil {
		if cmn.Rom.V(4, cos.ModBackend) {
			nlog.Infoln(tag, cloudBck.Name, err)
		}
		ecode, err = awsErrorToAISError(err, cloudBck, "", sessConf.detail())
		return ecode, err
	}

	var (
		wantCustom = msg.WantProp(apc.GetPropsCustom)
	)
	lst.Entries = lst.Entries[:0]
	for _, obj := range resp.Contents {
		en := cmn.LsoEnt{Name: *obj.Key, Size: *obj.Size}
		// rarely
		if en.Size == 0 && cos.IsLastB(en.Name, '/') {
			if msg.IsFlagSet(apc.LsNoDirs) { // do not return virtual subdirectories
				continue
			}
			en.Flags = apc.EntryIsDir
		} else if !msg.IsFlagSet(apc.LsNameOnly) && !msg.IsFlagSet(apc.LsNameSize) {
			if v, ok := h.EncodeCksum(obj.ETag); ok {
				en.Checksum = v
			}
			if wantCustom {
				etag, _ := h.EncodeETag(obj.ETag)
				mtime := *(obj.LastModified)
				en.Custom = cmn.CustomProps2S(cmn.ETag, etag, cmn.LsoLastModified, fmtLsoTime(mtime))
			}
		}
		lst.Entries = append(lst.Entries, &en)
	}

	// append virtual directories unless '--no-dirs'
	if !msg.IsFlagSet(apc.LsNoDirs) {
		for _, dir := range resp.CommonPrefixes {
			lst.Entries = append(lst.Entries, &cmn.LsoEnt{Name: *dir.Prefix, Flags: apc.EntryIsDir})
		}
	}

	if *resp.IsTruncated {
		lst.ContinuationToken = *resp.NextContinuationToken
	}

	if len(lst.Entries) == 0 || !versioning {
		if cmn.Rom.V(4, cos.ModBackend) {
			nlog.Infoln(tag, cloudBck.Name, len(lst.Entries))
		}
		return 0, nil
	}

	if cmn.Rom.V(4, cos.ModBackend) {
		nlog.Infoln(tag, cloudBck.Name, "proceed to list", len(lst.Entries), "versions")
	}
	// [slow path] for each already listed object:
	// - set the `ListObjectVersionsInput.Prefix` to the object's full name
	// - get the versions and lookup the latest one
	var (
		verParams = &s3.ListObjectVersionsInput{Bucket: aws.String(cloudBck.Name)}
		num       int
	)
	for _, en := range lst.Entries {
		verParams.Prefix = aws.String(en.Name)
		verResp, err := svc.ListObjectVersions(ctx, verParams, awsCallOpts(ctx)...)
		if err != nil {
			return awsErrorToAISError(err, cloudBck, "", sessConf.detail())
		}
		for i := range verResp.Versions {
			vers := &verResp.Versions[i]
			if latest := *(vers.IsLatest); !latest {
				continue
			}
			if key := *(vers.Key); key == en.Name {
				v, ok := h.EncodeVersion(vers.VersionId)
				debug.Func(func() { debug.Assert(ok, en.Name+": "+*(vers.VersionId)) })
				en.Version = v
				num++
			}
		}
	}
	if cmn.Rom.V(4, cos.ModBackend) {
		nlog.Infoln(tag, cloudBck.Name, len(lst.Entries), num)
	}
	return 0, nil
}

//
// LIST BUCKETS
//

func (*s3bp) ListBuckets(cmn.QueryBcks) (bcks cmn.Bcks, ecode int, _ error) {
	var (
		sessConf sessConf
		result   *s3.ListBucketsOutput
	)
	sessConf.region = env.AwsDefaultRegion()
	svc, err := sessConf.s3client("")
	if err != nil {
		ecode, err = awsErrorToAISError(err, &cmn.Bck{Provider: apc.AWS}, "")
		return nil, ecode, err
	}
	result, err = svc.ListBuckets(context.Background(), &s3.ListBucketsInput{})
	if err != nil {
		ecode, err = awsErrorToAISError(err, &cmn.Bck{Provider: apc.AWS}, "")
		return nil, ecode, err
	}

	bcks = make(cmn.Bcks, len(result.Buckets))
	for idx, bck := range result.Buckets {
		if cmn.Rom.V(4, cos.ModBackend) {
			nlog.Infoln("[bucket_names]", aws.ToString(bck.Name), "created", *bck.CreationDate)
		}
		bcks[idx] = cmn.Bck{
			Name:     aws.ToString(bck.Name),
			Provider: apc.AWS,
		}
	}
	return bcks, 0, nil
}

//
// HEAD OBJECT
//

func (*s3bp) HeadObj(ctx context.Context, lom *core.LOM, oreq *http.Request) (oa *cmn.ObjAttrs, ecode int, err error) {
	const tag = "[head_object]"
	var (
		svc        *s3.Client
		headOutput *s3.HeadObjectOutput
		h          = cmn.BackendHelpers.Amazon
		cloudBck   = lom.Bck().RemoteBck()
		sessConf   = sessConf{bck: cloudBck}
	)

	if lom.IsFeatureSet(feat.S3PresignedRequest) && oreq != nil {
		pts, ecode, err := newPresignedReq(oreq, lom, nil)
		if err != nil {
			return nil, ecode, err
		}
		resp, err := pts.DoHead(core.T.DataClient())
		if err != nil {
			return nil, _awsPresignedStatus(resp), err
		}
		if resp != nil {
			oa = resp.ObjAttrs()
			goto exit
		}
	}

	svc, err = sessConf.s3client(tag)
	if err != nil {
		return nil, 0, err
	}
	// (ctx: for call options only)
	headOutput, err = svc.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(cloudBck.Name),
		Key:    aws.String(lom.ObjName),
	}, awsCallOpts(ctx)...)
	if err != nil {
		ecode, err = awsErrorToAISError(err, cloudBck, lom.ObjName, sessConf.detail())
		return nil, ecode, err
	}

	oa = &cmn.ObjAttrs{}
	oa.CustomMD = make(cos.StrKVs, 6)
	oa.SetCustomKey(cmn.SourceObjMD, apc.AWS)
	oa.Size = *headOutput.ContentLength
	if v, ok := h.EncodeVersion(headOutput.VersionId); ok {
		oa.SetCustomKey(cmn.VersionObjMD, v)
		oa.SetVersion(v)
	}
	if v, ok := h.EncodeETag(headOutput.ETag); ok {
		oa.SetCustomKey(cmn.ETag, v)
	}
	if v, ok := h.EncodeCksum(headOutput.ETag); ok {
		oa.SetCustomKey(cmn.MD5ObjMD, v)
	}

	// AIS custom (see also: PutObject, GetObjReader)
	if cksumType, ok := headOutput.Metadata[cos.S3MetadataChecksumType]; ok {
		if cksumValue, ok := headOutput.Metadata[cos.S3MetadataChecksumVal]; ok {
			oa.SetCksum(cksumType, cksumValue)
		}
	}
	for k, v := range h.EncodeMetadata(headOutput.Metadata) {
		oa.SetCustomKey(k, v)
	}

	oa.SetContentType(aws.ToString(headOutput.ContentType))
	if v := headOutput.LastModified; v != nil {
		mtime := *(headOutput.LastModified)
		if oa.Atime == 0 {
			oa.Atime = mtime.UnixNano()
		}
		oa.SetCustomKey(cos.HdrLastModified, fmtHdrTime(mtime))
	}

exit:
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infoln(tag, cloudBck.Cname(lom.ObjName))
	}
	return oa, 0, nil
}

//
// GET OBJECT
//

func (s3bp *s3bp) GetObj(ctx context.Context, lom *core.LOM, owt cmn.OWT, oreq *http.Request) (int, error) {
	var res core.GetReaderResult

	if lom.IsFeatureSet(feat.S3PresignedRequest) && oreq != nil {
		pts, ecode, err := newPresignedReq(oreq, lom, nil)
		if err != nil {
			return ecode, err
		}
		resp, err := pts.DoReader(core.T.DataClient())
		if err != nil {
			res = core.GetReaderResult{Err: err, ErrCode: _awsPresignedStatus(resp)}
			goto finalize
		}
		if resp != nil {
			res = core.GetReaderResult{
				R:       resp.BodyR,
				Size:    resp.Size,
				ErrCode: resp.StatusCode,
			}
			goto finalize
		}
	}

	res = s3bp.GetObjReader(ctx, lom, 0, 0)

finalize:
	if res.Err != nil {
		return res.ErrCode, res.Err
	}
	params := allocPutParams(&res, owt)
	err := s3bp.t.PutObject(lom, params)
	core.FreePutParams(params)
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infoln("[get_object]", lom.String(), err)
	}
	return 0, err
}

func (s3bp *s3bp) GetObjReader(ctx context.Context, lom *core.LOM, offset, length int64, pin ...*core.ObjPin) (res core.GetReaderResult) {
	dl, ctx := newRdl(ctx, &s3bp.base, lom.Bck()) // read deadline (see rdl.go)
	defer dl.fini(&res)

	var (
		obj      *s3.GetObjectOutput
		cloudBck = lom.Bck().RemoteBck()
		sessConf = sessConf{bck: cloudBck}
		input    = s3.GetObjectInput{
			Bucket: aws.String(cloudBck.Name),
			Key:    aws.String(lom.ObjName),
		}
	)
	svc, err := sessConf.s3client("[get_obj_reader]")
	if err != nil {
		res.Err = err
		return res
	}
	if length > 0 {
		rng := cmn.MakeRangeHdr(offset, length)
		input.Range = aws.String(rng)
		// prefer If-Match: VersionId requires s3:GetObjectVersion (and S3-compatible stores may not support it)
		if p := core.RangePin(pin); p != nil {
			if p.ETag != "" {
				input.IfMatch = aws.String(cmn.QuoteETag(p.ETag))
			} else if p.Version != "" {
				input.VersionId = aws.String(p.Version)
			}
		}
		obj, err = svc.GetObject(ctx, &input, awsCallOpts(ctx)...)
		if err != nil {
			res.ErrCode, res.Err = awsErrorToAISError(err, cloudBck, lom.ObjName, sessConf.detail())
			switch res.ErrCode {
			case http.StatusRequestedRangeNotSatisfiable:
				res.Err = cos.NewErrRangeNotSatisfiable(res.Err, nil, 0)
			case http.StatusPreconditionFailed:
				res.Err = cos.NewErrPreconditionFailed(res.Err)
			}
			return res
		}
	} else {
		obj, err = svc.GetObject(ctx, &input, awsCallOpts(ctx)...)
		if err != nil {
			res.ErrCode, res.Err = awsErrorToAISError(err, cloudBck, lom.ObjName, sessConf.detail())
			return res
		}
		// custom metadata
		lom.SetCustomKey(cmn.SourceObjMD, apc.AWS)

		res.ExpCksum = _getCustom(lom, obj)
		res.Pin.Init(apc.AWS, lom.ObjAttrs())

		md := obj.Metadata
		if cksumType, ok := md[cos.S3MetadataChecksumType]; ok {
			if cksumValue, ok := md[cos.S3MetadataChecksumVal]; ok {
				cksum := cos.NewCksum(cksumType, cksumValue)
				lom.SetCksum(cksum)
				res.ExpCksum = cksum // precedence over md5 (<= ETag)
			}
		}
	}

	res.R = obj.Body
	res.Size = *obj.ContentLength
	return res
}

func _getCustom(lom *core.LOM, obj *s3.GetObjectOutput) (md5 *cos.Cksum) {
	h := cmn.BackendHelpers.Amazon
	if v, ok := h.EncodeVersion(obj.VersionId); ok {
		lom.SetVersion(v)
		lom.SetCustomKey(cmn.VersionObjMD, v)
	}
	if v, ok := h.EncodeETag(obj.ETag); ok {
		lom.SetCustomKey(cmn.ETag, v)
	}
	if v, ok := h.EncodeCksum(obj.ETag); ok {
		md5 = cos.NewCksum(cos.ChecksumMD5, v)
		lom.SetCustomKey(cmn.MD5ObjMD, v)
	}
	for k, v := range h.EncodeMetadata(obj.Metadata) {
		lom.SetCustomKey(k, v)
	}
	lom.ObjAttrs().SetContentType(aws.ToString(obj.ContentType))
	mtime := *(obj.LastModified)

	// double down
	lom.SetCustomKey(cmn.LsoLastModified, fmtLsoTime(mtime))
	lom.SetCustomKey(cos.HdrLastModified, fmtHdrTime(mtime))

	return md5
}

//
// PUT OBJECT
//

func (*s3bp) PutObj(ctx context.Context, r io.ReadCloser, lom *core.LOM, oreq *http.Request) (int, error) {
	var out *s3manager.UploadOutput
	if lom.IsFeatureSet(feat.S3PresignedRequest) && oreq != nil {
		o, ecode, err := putPresigned(oreq, lom, r)
		if err != nil {
			return ecode, err
		}
		out = o // nil: fall through to regular upload
	}
	if out == nil {
		o, ecode, err := putUpload(ctx, r, lom, oreq)
		if err != nil {
			return ecode, err
		}
		out = o
	}
	putSetCustom(lom, oreq, out)
	return 0, nil
}

func putPresigned(oreq *http.Request, lom *core.LOM, r io.ReadCloser) (*s3manager.UploadOutput, int, error) {
	pts, ecode, err := newPresignedReq(oreq, lom, r)
	if err != nil {
		cos.Close(r)
		return nil, ecode, err
	}
	resp, err := pts.Do(core.T.DataClient())
	if err != nil {
		return nil, _awsPresignedStatus(resp), err
	}
	if resp == nil {
		return nil, 0, nil
	}
	return &s3manager.UploadOutput{
		VersionID: aws.String(resp.Header.Get(cos.S3VersionHeader)),
		ETag:      aws.String(resp.Header.Get(cos.HdrETag)),
	}, 0, nil
}

func putUpload(ctx context.Context, r io.ReadCloser, lom *core.LOM, oreq *http.Request) (*s3manager.UploadOutput, int, error) {
	const tag = "[put_object]"
	var (
		cksumType, cksumValue = lom.Checksum().Get()
		cloudBck              = lom.Bck().RemoteBck()
		sessConf              = sessConf{bck: cloudBck}
		md                    = make(map[string]string, 2)
	)
	svc, err := sessConf.s3client(tag)
	if err != nil {
		return nil, 0, err
	}
	match, none, ecode, err := awsWriteConditions(oreq)
	if err != nil {
		cos.Close(r)
		return nil, ecode, err
	}

	md[cos.S3MetadataChecksumType] = cksumType
	md[cos.S3MetadataChecksumVal] = cksumValue
	if oreq != nil {
		dm := cmn.BackendHelpers.Amazon.DecodeMetadata(oreq.Header)
		maps.Copy(md, dm)
	}

	uploader := s3manager.NewUploader(svc)
	uploader.ClientOptions = append(uploader.ClientOptions, awsCallOpts(ctx)...) // all parts
	switch partSize := int64(lom.Bprops().Extra.AWS.MultiPartSize); partSize {
	case -1:
		uploader.PartSize = lom.Lsize() + 1 // forces single-part upload
	case 0:
		uploader.PartSize = aiss3.DefaultPartSize
	default:
		uploader.PartSize = partSize
	}

	input := &s3.PutObjectInput{
		Bucket:   aws.String(cloudBck.Name),
		Key:      aws.String(lom.ObjName),
		Body:     r,
		Metadata: md,
	}
	// the uploader copies conditions to CompleteMultipartUpload
	input.IfMatch, input.IfNoneMatch = match, none
	if v, ok := lom.GetCustomKey(cos.HdrContentType); ok {
		input.ContentType = aws.String(v)
	}
	out, err := uploader.Upload(ctx, input)
	cos.Close(r)
	if err != nil {
		ecode, e := awsWriteError(err, cloudBck, lom.ObjName, input.IfMatch != nil || input.IfNoneMatch != nil, sessConf.detail())
		return nil, ecode, e
	}
	return out, 0, nil
}

// compare with _getCustom() above
func putSetCustom(lom *core.LOM, oreq *http.Request, out *s3manager.UploadOutput) {
	h := cmn.BackendHelpers.Amazon
	if v, ok := h.EncodeVersion(out.VersionID); ok {
		lom.SetCustomKey(cmn.VersionObjMD, v)
		lom.SetVersion(v)
	}
	if v, ok := h.EncodeETag(out.ETag); ok {
		lom.SetCustomKey(cmn.ETag, v)
	}
	if v, ok := h.EncodeCksum(out.ETag); ok {
		lom.SetCustomKey(cmn.MD5ObjMD, v)
	}
	if oreq != nil {
		for header := range oreq.Header {
			if strings.HasPrefix(header, aiss3.HeaderMetaPrefix) {
				lom.SetCustomKey(header, oreq.Header.Get(header))
			}
		}
	}
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infoln("[put_object]", lom.String())
	}
}

//
// DELETE OBJECT
//

// [NOTE]
// - returns (0, nil) when the object does not exist
// - `s3.DeleteObjectOutput` does not help to differentiate
// - to fight it, specify some sort of matching criteria as per:
// - https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html#ExampleVersionObjectDelete
func (*s3bp) DeleteObj(ctx context.Context, lom *core.LOM) (ecode int, err error) {
	const tag = "[delete_object]"
	var (
		svc      *s3.Client
		cloudBck = lom.Bck().RemoteBck()
		sessConf = sessConf{bck: cloudBck}
	)
	svc, err = sessConf.s3client(tag)
	if err != nil {
		return
	}
	_, err = svc.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(cloudBck.Name),
		Key:    aws.String(lom.ObjName),
	}, awsCallOpts(ctx)...)
	if err != nil {
		ecode, err = awsErrorToAISError(err, cloudBck, lom.ObjName, sessConf.detail())
		return
	}
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infoln(tag, lom.String())
	}
	return
}

//
// static helpers
//

func newPresignedReq(oreq *http.Request, lom *core.LOM, body io.ReadCloser) (*aiss3.PresignedReq, int, error) {
	svc, err := getS3Svc(lom.Bck().RemoteBck(), "")
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	pts, err := aiss3.NewPresignedReq(oreq, lom, body, oreq.URL.Query(), svc.Options().Region)
	if err != nil {
		return nil, http.StatusBadRequest, err
	}
	return pts, 0, nil
}

// return bucket-configured endpoint, if any, or the default (see env.AWSEndpoint)
func awsEndpoint(bck *cmn.Bck) string {
	if bck != nil && bck.Props != nil && bck.Props.Extra.AWS.Endpoint != "" {
		return bck.Props.Extra.AWS.Endpoint
	}
	return s3Endpoint
}

// s3client creates or loads an existing S3 client for each triplet of profile/region/endpoint.
// Note that each property is configurable per-bucket.
// From S3 SDK:
// "S3 methods are safe to use concurrently. It is not safe to modify mutate
// any of the struct's properties though."
func (sc *sessConf) s3client(tag string) (*s3.Client, error) {
	sc.endpoint = awsEndpoint(sc.bck)
	sc.profile = awsProfile

	if sc.bck != nil && sc.bck.Props != nil {
		if sc.region == "" {
			sc.region = sc.bck.Props.Extra.AWS.CloudRegion
		}
		if sc.bck.Props.Extra.AWS.Profile != "" {
			sc.profile = sc.bck.Props.Extra.AWS.Profile
		}
	}

	cid := sc._cid()
	asvc, loaded := clients.Load(cid)
	if loaded {
		svc, ok := asvc.(*s3.Client)
		debug.Assert(ok)
		return svc, nil
	}

	// slow path
	cfg, err := sc.awsLoadConfig()
	if err != nil {
		// normalize s3 error
		_, errV := awsErrorToAISError(err, sc.bck, "", sc.detail())
		return nil, errV
	}

	// a negative limit leaves SDK retries unbounded
	if limit := cfg.RetryMaxAttempts; limit < 0 {
		return nil, fmt.Errorf("invalid AWS retry attempt limit %d (AWS_MAX_ATTEMPTS or profile max_attempts)", limit)
	}
	svc := s3.NewFromConfig(cfg, sc.options)

	if sc.region == "" {
		if tag != "" && cmn.Rom.V(4, cos.ModBackend) {
			nlog.Warningln(tag, "no region for bucket", sc.bck.Cname(""))
		}
		return svc, nil
	}

	// cache (without recomputing _cid and possibly an empty region)
	if cmn.Rom.V(4, cos.ModBackend) {
		nlog.Infoln("add s3client for tuple (profile, region, endpoint):", cid)
	}
	clients.Store(cid, svc) // race or no race, no particular reason to do LoadOrStore
	return svc, nil
}

func (sc *sessConf) options(options *s3.Options) {
	switch {
	case sc.region != "":
		// 1. Set in sc (from bucket props or HEAD)
		options.Region = sc.region
	case options.Region != "":
		// 2. AWS config file (parsed by SDK into options)
		sc.region = options.Region
	default:
		// 3. SDK uses "AWS_REGION" environment or global default
		// (note ListBuckets() special case)
	}
	if bck := sc.bck; bck != nil {
		if bck.Props != nil {
			options.UsePathStyle = bck.Props.Features.IsSet(feat.S3UsePathStyle)
		} else {
			options.UsePathStyle = cmn.Rom.Features().IsSet(feat.S3UsePathStyle)
		}
	}
	options.DisableLogOutputChecksumValidationSkipped = true
}

func (sc *sessConf) _cid() string {
	var (
		sb cos.SB
		l  = len(sc.profile) + 1 + len(sc.region) + 1 + len(sc.endpoint)
	)
	sb.Init(l)
	if sc.profile != "" {
		sb.WriteString(sc.profile)
	}
	sb.WriteUint8('#')
	if sc.region != "" {
		sb.WriteString(sc.region)
	}
	sb.WriteUint8('#')
	if sc.endpoint != "" {
		sb.WriteString(sc.endpoint)
	}
	return sb.String()
}

// awsLoadConfig create config using default creds from ~/.aws/credentials and environment variables.
func (sc *sessConf) awsLoadConfig() (aws.Config, error) {
	confFiles, credFiles := getS3ConfFiles()
	nlog.Infoln("Loading config for profile:", sc.profile, "config files:", confFiles, "credential files:", credFiles)

	// honor configured BackendIdleConnTimeout
	// (GET read deadline: see rdl.go; other transport limits remain cmn.NewClient defaults)
	cargs := cmn.TransportArgs{
		IdleConnTimeout: cmn.GCO.Get().Net.HTTP.BackendIdleConnTimeout.D(),
	}
	client := cmn.NewClient(cargs)
	cfg, err := config.LoadDefaultConfig(
		context.Background(),
		config.WithHTTPClient(tracing.NewTraceableClient(client)),
		config.WithSharedConfigFiles(confFiles),
		config.WithSharedCredentialsFiles(credFiles),
		config.WithSharedConfigProfile(sc.profile),
	)
	if err != nil {
		return cfg, err
	}
	// not using config.WithRetryer: it disables AWS_MAX_ATTEMPTS and profile's max_attempts
	// (when defined, cfg.RetryMaxAttempts takes precedence over sdkRetryDflt)
	cfg.Retryer = sdkRetryDflt.s3
	if sc.endpoint != "" {
		cfg.BaseEndpoint = aws.String(sc.endpoint)
	}

	// SSRF: bucket props are user-supplied, so a per-bucket endpoint must not reach
	// loopback or link-local.
	if sc.endpoint != "" && sc.endpoint != s3Endpoint {
		cargs.Egress = cmn.EgressAllowPrivate
		cfg.HTTPClient = tracing.NewTraceableClient(cmn.NewClient(cargs))
	}
	return cfg, nil
}

//
// sdkRetry => S3 retryer
//

type s3NoBackoff struct{}

func (s3NoBackoff) BackoffDelay(int, error) (time.Duration, error) { return 0, nil }

func (sr *sdkRetry) s3() aws.Retryer { return retry.NewStandard(sr.s3std) }

// no SDK rate limiting: rely on configured backend.rate_limit
func (sr *sdkRetry) s3std(o *retry.StandardOptions) {
	o.MaxAttempts = sr.maxAttempts
	o.RateLimiter = ratelimit.None
	o.Retryables = append([]retry.IsErrorRetryable{retry.IsErrorRetryableFunc(noRetryBlockedEgress)}, o.Retryables...)
	if sr.noBackoff {
		o.Backoff = s3NoBackoff{}
	}
}

func noRetryOpt(o *s3.Options) { o.Retryer = s3NoRetry }

func noRetryBlockedEgress(err error) aws.Ternary {
	if errors.Is(err, cmn.ErrBlockedEgress) {
		return aws.FalseTernary
	}
	return aws.UnknownTernary
}

func getS3ConfFiles() (confFiles, credFiles []string) {
	const (
		s3ConfigDir     = "AIS_S3_CONFIG_DIR"
		s3ConfIndicator = "conf"
		s3CredIndicator = "cred"
	)
	s3Dir := os.Getenv(s3ConfigDir)
	if s3Dir == "" {
		return
	}
	entries, err := os.ReadDir(s3Dir)
	if err != nil {
		nlog.Warningln("Failed to read S3 configuration directory:", s3Dir, "err:", err)
		return
	}
	confFiles = make([]string, 0, len(entries))
	credFiles = make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if strings.Contains(entry.Name(), s3ConfIndicator) {
			confFiles = append(confFiles, filepath.Join(s3Dir, entry.Name()))
		}
		if strings.Contains(entry.Name(), s3CredIndicator) {
			credFiles = append(credFiles, filepath.Join(s3Dir, entry.Name()))
		}
	}
	return
}

func (sc *sessConf) detail() string {
	if sc.profile == "" && sc.region == "" && sc.endpoint == "" {
		return ""
	}

	var sb cos.SB
	sb.Init(len(sc.profile) + len(sc.region) + len(sc.endpoint) + 48)

	sep := ""
	add := func(name, value string) {
		if value == "" {
			return
		}
		sb.WriteString(sep)
		sb.WriteString(name)
		sb.WriteUint8('=')
		sb.WriteString(strconv.Quote(value))
		sep = ", "
	}

	add("profile", sc.profile)
	add("region", sc.region)
	add("endpoint", sc.endpoint)
	return sb.String()
}

// For reference see https://github.com/aws/aws-sdk-go-v2/issues/1110#issuecomment-1054643716.
func awsErrorToAISError(awsError error, bck *cmn.Bck, objName string, details ...string) (int, error) {
	var detail string
	if len(details) != 0 {
		detail = details[0]
	}

	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.InfoDepth(1, "begin "+aiss3.ErrPrefix+" =========================")
		nlog.InfoDepth(1, awsError)
		nlog.InfoDepth(1, "end "+aiss3.ErrPrefix+" ===========================")
	}

	var reqErr smithy.APIError
	if !errors.As(awsError, &reqErr) {
		return http.StatusInternalServerError, _awsErr(awsError, "", detail)
	}

	code := reqErr.ErrorCode()
	switch reqErr.(type) {
	case *types.NoSuchBucket:
		return http.StatusNotFound, cmn.NewErrRemBckNotFound(bck, detail)
	case *types.NoSuchKey:
		e := fmt.Errorf("%s[%s: %s]", aiss3.ErrPrefix, code, bck.Cname(objName))
		return http.StatusNotFound, e
	default:
		var rspErr *awshttp.ResponseError
		if !errors.As(awsError, &rspErr) {
			return http.StatusBadRequest, _awsErr(awsError, code, detail)
		}

		// handle assorted status codes
		switch status := rspErr.HTTPStatusCode(); status {
		case http.StatusMovedPermanently:
			// NOTE:
			// - when bucket does not exist OR is not accessible AWS may return 301
			//   ("MovedPermanently") with code == "PermanentRedirect" (which is 308)
			// - cmn.NewErrRemBckNotFound() carries a fixed brief message; add some context
			err := cmn.NewErrRemBckNotFound(bck, detail)
			err.CannotCreate()
			return http.StatusNotFound, err
		case http.StatusTooManyRequests, http.StatusServiceUnavailable:
			if code == "" {
				debug.Func(func() { debug.Assert(false, "empty error code in ", awsError.Error()) }) // (unlikely)
				code = strconv.Itoa(status)
			}
			e := fmt.Errorf("%s[%s: %s]", aiss3.ErrPrefix, code, bck.Cname(objName))
			return status, cmn.NewErrTooManyRequests(e, status)
		default:
			return backendErrStatus(status), _awsErr(awsError, code, detail)
		}
	}
}

// Strip original AWS error to its essentials: type code and error message
// See also:
// * ais/s3/err.go WriteErr() that (NOTE) relies on the formatting below
// * aws-sdk-go/aws/awserr/types.go
func _awsErr(awsError error, code, detail string) error {
	var (
		origErrMsg = awsError.Error()
		msg        = origErrMsg
	)
	// Strip extra information
	if idx := strings.Index(msg, "\n\t"); idx > 0 {
		msg = msg[:idx]
	}
	// ...but preserve original error information.
	if idx := strings.Index(origErrMsg, "\ncaused"); idx > 0 {
		// `idx+1` because we want to remove `\n`.
		msg += " (" + origErrMsg[idx+1:] + ")"
	}
	if code != "" {
		if i := strings.Index(msg, code+": "); i > 0 {
			msg = msg[i:]
		}
	}

	msg = strings.TrimSuffix(msg, ".")
	if detail != "" {
		msg += " (" + detail + ")"
	}
	return errors.New(aiss3.ErrPrefix + "[" + msg + "]")
}

func _awsPresignedStatus(resp *aiss3.PresignedResp) int {
	if resp == nil {
		return 0
	}
	return backendErrStatus(resp.StatusCode)
}
