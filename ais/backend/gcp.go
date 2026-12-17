//go:build gcp

// Package backend contains core/backend interface implementations for supported backend providers.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package backend

// ETag quoting:
// - GCS ETags are opaque (not necessarily MD5)
// - store unquoted (see cmn.BackendHelpers.Google.EncodeETag)
// - use generation, not ETag, for preconditions (see gcpPin)

import (
	"cmp"
	"context"
	"encoding/json"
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

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/tracing"

	"cloud.google.com/go/storage"
	gax "github.com/googleapis/gax-go/v2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	htransport "google.golang.org/api/transport/http"
)

const (
	gcpXMLEndpoint  = "https://storage.googleapis.com"
	gcpChecksumType = "x-goog-meta-ais-cksum-type"
	gcpChecksumVal  = "x-goog-meta-ais-cksum-val"

	projectIDField  = "project_id"
	projectIDEnvVar = "GOOGLE_CLOUD_PROJECT"
	credPathEnvVar  = "GOOGLE_APPLICATION_CREDENTIALS" //nolint:gosec // false positive G101

	gcpMaxCredsSize = cos.MiB

	// external_account "credential_source" keys
	credSrcFile   = "file"
	credSrcFormat = "format"
)

const (
	fmtErrLoadCreds = "gcp: failed to load application creds"
)

type (
	gsbp struct {
		t        core.TargetPut
		dfltSess gcpSess
		dfltOnce sync.Once
		dfltErr  error
		base
	}
	// validated credentials file
	gcpCreds struct {
		json      []byte
		credType  option.CredentialsType
		projectID string // may be empty
	}
	gcpSess struct {
		client     *storage.Client
		httpClient *http.Client
		projectID  string
	}
)

var (
	appSess sync.Map // additional [credPath => *gcpSess]
)

// interface guard
var _ core.Backend = (*gsbp)(nil)

func NewGCP(t core.TargetPut, tstats stats.Tracker, startingUp bool) (core.Backend, error) {
	bp := &gsbp{
		t:    t,
		base: base{provider: apc.GCP},
	}
	// register metrics
	bp.base.init(t.Snode(), tstats, startingUp)

	// reset appSess (<= gcpCreateSess)
	if !startingUp {
		appSess.Clear()
	}

	return bp, nil
}

// lazy (on demand) initialization
func (gsbp *gsbp) initDfltSess() {
	var (
		projectID     string
		credProjectID string
		envProjectID  = os.Getenv(projectIDEnvVar)
		opts          = []option.ClientOption{option.WithScopes(storage.ScopeFullControl)}
	)
	credPath := os.Getenv(credPathEnvVar)
	if credPath != "" {
		creds, err := gcpLoadCreds(credPath)
		if err != nil {
			gsbp.dfltErr = fmt.Errorf("%s '%s=%s': %v", fmtErrLoadCreds, credPathEnvVar, credPath, err)
			return
		}
		credProjectID = creds.projectID
		opts = append(opts, option.WithAuthCredentialsJSON(creds.credType, creds.json))
	}
	if credProjectID != "" && envProjectID != "" && credProjectID != envProjectID {
		gsbp.dfltErr = fmt.Errorf("both %q and %q env vars cannot be defined (and not equal %s)",
			projectIDEnvVar, credPathEnvVar, projectIDField)
		return
	}

	switch {
	case credProjectID != "":
		projectID = credProjectID
		nlog.Infof("%s: %q (using %q env)", projectIDField, projectID, credPathEnvVar)
	case envProjectID != "":
		projectID = envProjectID
		nlog.Infof("%s: %q (using %q env)", projectIDField, projectID, projectIDEnvVar)
	}

	if projectID == "" && credPath == "" {
		nlog.Warningf("unauthenticated client: not set %s env and empty project ID", credPathEnvVar)
		opts = append(opts, option.WithoutAuthentication())
	}

	gsbp.dfltSess.projectID = projectID
	gsbp.dfltErr = gsbp.dfltSess.init(context.Background(), opts)
}

func (gsbp *gsbp) getDfltSess() (*gcpSess, error) {
	gsbp.dfltOnce.Do(gsbp.initDfltSess)
	return &gsbp.dfltSess, gsbp.dfltErr
}

// as core.Backend --------------------------------------------------------------

//
// HEAD BUCKET
//

func (gsbp *gsbp) HeadBucket(ctx context.Context, bck *meta.Bck) (cos.StrKVs, int, error) {
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infof("head_bucket %s", bck.Name)
	}
	cloudBck := bck.RemoteBck()
	client, e := gsbp.getClient(ctx, cloudBck)
	if e != nil {
		return nil, 0, e
	}
	if _, err := gcsBucket(ctx, client, cloudBck.Name).Attrs(ctx); err != nil {
		ecode, err := gcpErrorToAISError(err, cloudBck)
		return nil, ecode, err
	}
	//
	// NOTE: return a few assorted fields, specifically to fill-in vendor-specific `cmn.ExtraProps`
	//
	bckProps := make(cos.StrKVs)
	bckProps[apc.HdrBackendProvider] = apc.GCP
	// GCP always generates a versionid for an object even if versioning is disabled.
	// So, return that we can detect versionid change on getobj etc
	bckProps[apc.HdrBucketVerEnabled] = "true"
	return bckProps, 0, nil
}

//
// LIST OBJECTS
//

func (gsbp *gsbp) ListObjects(ctx context.Context, bck *meta.Bck, msg *apc.LsoMsg, lst *cmn.LsoRes) (int, error) {
	var (
		query    = storage.Query{Prefix: msg.Prefix}
		h        = cmn.BackendHelpers.Google
		cloudBck = bck.RemoteBck()
	)
	lst.ContinuationToken = ""

	client, e := gsbp.getClient(ctx, cloudBck)
	if e != nil {
		return 0, e
	}

	msg.PageSize = calcPageSize(msg.PageSize, bck.MaxPageSize())

	// in re: `apc.LsNoDirs` and `apc.LsNoRecursion`, see:
	// https://github.com/NVIDIA/aistore/blob/main/docs/howto_virt_dirs.md

	if msg.IsFlagSet(apc.LsNoRecursion) {
		query.Delimiter = "/"
	}
	if msg.ContinuationToken == "" {
		query.StartOffset = msg.StartAfter
	}

	var (
		it         = gcsBucket(ctx, client, cloudBck.Name).Objects(ctx, &query)
		pager      = iterator.NewPager(it, int(msg.PageSize), msg.ContinuationToken)
		objs       = make([]*storage.ObjectAttrs, 0, msg.PageSize)
		entries    = lst.Entries[:0]
		wantCustom = msg.WantProp(apc.GetPropsCustom)
	)
	nextPageToken, errPage := pager.NextPage(&objs)
	for i, skipped := 0, 0; errPage == nil && i < len(objs); i++ {
		attrs := objs[i]
		// GCS includes StartOffset and can return a directory prefix below it.
		switch {
		case query.StartOffset != "" && cmp.Or(attrs.Name, attrs.Prefix) <= query.StartOffset:
			skipped++
		case attrs.Prefix != "":
			if !msg.IsFlagSet(apc.LsNoDirs) {
				debug.Assert(attrs.Name == "", attrs.Prefix, " vs ", attrs.Name)
				debug.Assert(query.Delimiter != "")
				entries = append(entries, &cmn.LsoEnt{Name: attrs.Prefix, Size: attrs.Size, Flags: apc.EntryIsDir})
			}
		default:
			en := cmn.LsoEnt{Name: attrs.Name, Size: attrs.Size}
			if !msg.IsFlagSet(apc.LsNameOnly) && !msg.IsFlagSet(apc.LsNameSize) {
				if v, ok := h.EncodeCksum(attrs.MD5); ok {
					en.Checksum = v
				}
				if v, ok := h.EncodeVersion(attrs.Generation); ok {
					en.Version = v
				}
				if wantCustom {
					etag, _ := h.EncodeETag(attrs.Etag)
					custom := []string{cmn.ETag, etag, cmn.LsoLastModified, fmtLsoTime(attrs.Updated)}
					// S3 listings only use ETag and LastModified.
					if !msg.IsFlagSet(apc.LsIsS3) {
						custom = append(custom, cos.HdrContentType, attrs.ContentType)
					}
					en.Custom = cmn.CustomProps2S(custom...)
				}
			}
			entries = append(entries, &en)
		}
		if skipped == 0 {
			continue
		}
		if i+1 == len(objs) && nextPageToken != "" {
			// NewPager sets the iterator's token and limits this fetch to the skipped count.
			// NextPage appends the replacements for this loop to process.
			pager = iterator.NewPager(it, skipped, nextPageToken)
			nextPageToken, errPage = pager.NextPage(&objs)
			skipped = 0
		}
	}
	if errPage != nil {
		if cmn.Rom.V(4, cos.ModBackend) {
			nlog.Infof("list_objects %s: %v", cloudBck.Name, errPage)
		}
		return gcpErrorToAISError(errPage, cloudBck)
	}
	lst.Entries, lst.ContinuationToken = entries, nextPageToken

	if cmn.Rom.V(4, cos.ModBackend) {
		nlog.Infof("[list_objects] count %d", len(lst.Entries))
	}

	return 0, nil
}

//
// LIST BUCKETS
//

func (gsbp *gsbp) ListBuckets(_ cmn.QueryBcks) (cmn.Bcks, int, error) {
	sess, err := gsbp.getDfltSess()
	if err != nil {
		return nil, 0, err
	}
	if sess.projectID == "" {
		// NOTE: empty `projectID` results in obscure: "googleapi: Error 400: Invalid argument"
		return nil, http.StatusBadRequest,
			errors.New("empty project ID: cannot list GCP buckets without project ID")
	}
	var (
		bcks = make(cmn.Bcks, 0, 16)
		it   = sess.client.Buckets(context.Background(), sess.projectID)
	)
	for {
		battrs, err := it.Next()
		if err != nil {
			if err == iterator.Done {
				return bcks, 0, nil
			}
			ecode, errV := gcpErrorToAISError(err, &cmn.Bck{Provider: apc.GCP})
			return bcks, ecode, errV
		}

		bcks = append(bcks, cmn.Bck{Name: battrs.Name, Provider: apc.GCP})
		if cmn.Rom.V(4, cos.ModBackend) {
			nlog.Infof("[bucket_names] %s: created %v, versioning %t", battrs.Name, battrs.Created, battrs.VersioningEnabled)
		}
	}
}

//
// HEAD OBJECT
//

func (gsbp *gsbp) HeadObj(ctx context.Context, lom *core.LOM, _ *http.Request) (*cmn.ObjAttrs, int, error) {
	var (
		h        = cmn.BackendHelpers.Google
		cloudBck = lom.Bck().RemoteBck()
	)
	client, e := gsbp.getClient(ctx, cloudBck)
	if e != nil {
		return nil, 0, e
	}
	attrs, err := gcsBucket(ctx, client, cloudBck.Name).Object(lom.ObjName).Attrs(ctx)
	if err != nil {
		ecode, errV := gcpObjErr(ctx, client, err, cloudBck)
		return nil, ecode, errV
	}

	oa := &cmn.ObjAttrs{}
	oa.CustomMD = make(cos.StrKVs, 6)
	oa.SetCustomKey(cmn.SourceObjMD, apc.GCP)
	oa.Size = attrs.Size
	if v, ok := h.EncodeVersion(attrs.Generation); ok {
		oa.SetCustomKey(cmn.VersionObjMD, v)
		oa.SetVersion(v)
	}
	if v, ok := h.EncodeCksum(attrs.MD5); ok {
		oa.SetCustomKey(cmn.MD5ObjMD, v)
	}
	if v, ok := h.EncodeCksum(attrs.CRC32C); ok {
		oa.SetCustomKey(cmn.CRC32CObjMD, v)
	}
	if v, ok := h.EncodeETag(attrs.Etag); ok {
		oa.SetCustomKey(cmn.ETag, v)
	}

	if cksumType, ok := attrs.Metadata[gcpChecksumType]; ok {
		if cksumValue, ok := attrs.Metadata[gcpChecksumVal]; ok {
			oa.SetCksum(cksumType, cksumValue)
		}
	}
	for k, v := range h.EncodeMetadata(attrs.Metadata) {
		oa.SetCustomKey(k, v)
	}

	oa.SetCustomKey(cos.HdrLastModified, fmtHdrTime(attrs.Updated))

	oa.SetContentType(attrs.ContentType)
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infof("[head_object] %s", cloudBck.Cname(lom.ObjName))
	}

	return oa, 0, nil
}

//
// GET OBJECT
//

//nolint:dupl // GCP vs Azure: similar code, different BPs
func (gsbp *gsbp) GetObj(ctx context.Context, lom *core.LOM, owt cmn.OWT, _ *http.Request) (int, error) {
	res := gsbp.GetObjReader(ctx, lom, 0, 0)
	if res.Err != nil {
		return res.ErrCode, res.Err
	}
	params := allocPutParams(&res, owt)
	err := gsbp.t.PutObject(lom, params)
	core.FreePutParams(params)
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infoln("[get_object]", lom.String(), err)
	}
	return 0, err
}

func (gsbp *gsbp) GetObjReader(ctx context.Context, lom *core.LOM, offset, length int64, pin ...*core.ObjPin) (res core.GetReaderResult) {
	var (
		attrs    *storage.ObjectAttrs
		rc       *storage.Reader
		cloudBck = lom.Bck().RemoteBck()
	)
	client, e := gsbp.getClient(ctx, cloudBck)
	if e != nil {
		return core.GetReaderResult{Err: e}
	}

	// read deadline (see rdl.go); note: after getClient - session creation keeps the caller's ctx
	dl, ctx := newRdl(ctx, &gsbp.base, lom.Bck())
	defer dl.fini(&res)

	o := gcsBucket(ctx, client, cloudBck.Name).Object(lom.ObjName)
	if length > 0 {
		if o, res.Err = gcpPin(o, core.RangePin(pin)); res.Err != nil {
			return res
		}
	}
	attrs, res.Err = o.Attrs(ctx)
	if res.Err != nil {
		res.ErrCode, res.Err = gcpErrorToAISError(res.Err, cloudBck)
		if res.ErrCode == http.StatusPreconditionFailed {
			res.Err = cos.NewErrPreconditionFailed(res.Err)
		}
		return res
	}

	// range read
	if length > 0 {
		rc, res.Err = o.NewRangeReader(ctx, offset, length)
		if res.Err != nil {
			switch {
			case offset < 0 || offset >= attrs.Size || length > attrs.Size-offset:
				s := fmt.Sprintf("offset=%d,length=%d", offset, length)
				res.Err = cos.NewErrRangeNotSatisfiable(nil, []string{s}, attrs.Size)
				res.ErrCode = http.StatusRequestedRangeNotSatisfiable
			default:
				res.ErrCode, res.Err = gcpErrorToAISError(res.Err, cloudBck)
				if res.ErrCode == http.StatusPreconditionFailed {
					res.Err = cos.NewErrPreconditionFailed(res.Err)
				}
			}
			return res
		}
		// NOTE: for range reads, use the requested length, not rc.Attrs.Size (which is the full object size)
		rsize := rc.Remain()
		if rsize < 0 {
			cmn.CloseRemote(rc, lom, 4, cos.ModBackend)
			res.Err = errors.New("gcp: returned length is less than 0")
			return res
		}
		if length < rsize {
			cmn.CloseRemote(rc, lom, 4, cos.ModBackend)
			res.Err = errors.New("gcp: returned length is more than the requested range-read length")
			return res
		}
		debug.Assertf(offset+rsize <= attrs.Size, "offset + rsize %d > attrs.Size %d", offset+rsize, attrs.Size)
		res.Size = rsize
		res.R = rc
		return res
	}

	// full read
	rc, res.Err = o.NewReader(ctx)
	if res.Err != nil {
		if _, ok := errors.AsType[*googleapi.Error](res.Err); ok {
			res.ErrCode, res.Err = gcpErrorToAISError(res.Err, cloudBck)
		}
		return res
	}
	// an overwrite between Attrs and NewReader can give us metadata for different bytes
	if attrs.Generation != rc.Attrs.Generation || attrs.Metageneration != rc.Attrs.Metageneration {
		var err error
		attrs, err = o.Generation(rc.Attrs.Generation).Attrs(ctx)
		switch {
		case err == nil && attrs.Metageneration == rc.Attrs.Metageneration:
		case err == nil || errors.Is(err, storage.ErrObjectNotExist):
			// (not-exist: the generation being read has since been overwritten)
			cmn.CloseRemote(rc, lom, 4, cos.ModBackend)
			res.ErrCode = http.StatusServiceUnavailable
			res.Err = fmt.Errorf("%s: object changed during backend GET", lom.Cname())
			return res
		default:
			cmn.CloseRemote(rc, lom, 4, cos.ModBackend)
			res.ErrCode, res.Err = gcpErrorToAISError(err, cloudBck)
			return res
		}
	}
	// custom metadata
	lom.SetCustomKey(cmn.SourceObjMD, apc.GCP)
	if cksumType, ok := attrs.Metadata[gcpChecksumType]; ok {
		if cksumValue, ok := attrs.Metadata[gcpChecksumVal]; ok {
			cksum := cos.NewCksum(cksumType, cksumValue)
			lom.SetCksum(cksum)
			res.ExpCksum = cksum // Use custom checksum as expected checksum
		}
	}

	expCksum := gcpSetCustom(lom, attrs)
	if res.ExpCksum == nil {
		res.ExpCksum = expCksum
	}
	// only fan out when GET returns the stored bytes
	if !rc.Attrs.Decompressed {
		res.Pin.Init(apc.GCP, lom.ObjAttrs())
	}

	// For full reads, use rc.Attrs.Size
	res.Size = rc.Attrs.Size
	res.R = rc
	return res
}

func gcpSetCustom(lom *core.LOM, attrs *storage.ObjectAttrs) (expCksum *cos.Cksum) {
	h := cmn.BackendHelpers.Google
	if v, ok := h.EncodeVersion(attrs.Generation); ok {
		lom.SetVersion(v)
		lom.SetCustomKey(cmn.VersionObjMD, v)
	}
	if v, ok := h.EncodeCksum(attrs.MD5); ok {
		lom.SetCustomKey(cmn.MD5ObjMD, v)
		expCksum = cos.NewCksum(cos.ChecksumMD5, v)
	}
	if v, ok := h.EncodeCksum(attrs.CRC32C); ok {
		lom.SetCustomKey(cmn.CRC32CObjMD, v)
		if expCksum == nil {
			expCksum = cos.NewCksum(cos.ChecksumCRC32C, v)
		}
	}
	if v, ok := h.EncodeETag(attrs.Etag); ok {
		lom.SetCustomKey(cmn.ETag, v)
	}
	for k, v := range h.EncodeMetadata(attrs.Metadata) {
		lom.SetCustomKey(k, v)
	}

	lom.SetCustomKey(cmn.LsoLastModified, fmtLsoTime(attrs.Updated))
	lom.SetCustomKey(cos.HdrLastModified, fmtHdrTime(attrs.Updated))
	lom.ObjAttrs().SetContentType(attrs.ContentType)

	return expCksum
}

//
// PUT OBJECT
//

func (gsbp *gsbp) PutObj(ctx context.Context, r io.ReadCloser, lom *core.LOM, oreq *http.Request) (int, error) {
	var (
		cloudBck            = lom.Bck().RemoteBck()
		cksumType, cksumVal = lom.Checksum().Get()
		h                   = cmn.BackendHelpers.Google
	)
	client, e := gsbp.getClient(ctx, cloudBck)
	if e != nil {
		return 0, e
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wc := client.Bucket(cloudBck.Name).Object(lom.ObjName).Retryer(gcsWriteRetryOpts...).NewWriter(ctx)
	wc.Metadata = map[string]string{
		gcpChecksumType: cksumType,
		gcpChecksumVal:  cksumVal,
	}
	if oreq != nil {
		maps.Copy(wc.Metadata, h.DecodeMetadata(oreq.Header))
	}
	if v, ok := lom.GetCustomKey(cos.HdrContentType); ok {
		wc.ContentType = v
	} else if oreq != nil {
		// forward user-specified default (not stored) - GCP sniffs the type when omitted
		if v, ok := cmn.CustomKeyFromHeader(oreq.Header, cos.HdrContentType); ok {
			wc.ContentType = v
		}
	}

	buf, slab := gsbp.t.PageMM().Alloc()
	written, err := io.CopyBuffer(wc, r, buf)
	slab.Free(buf)
	cos.Close(r)

	if err != nil {
		if _, ok := errors.AsType[*googleapi.Error](err); ok {
			return gcpErrorToAISError(err, cloudBck)
		}
		return 0, err
	}
	if err := wc.Close(); err != nil {
		return gcpErrorToAISError(err, cloudBck)
	}

	_ = gcpSetCustom(lom, wc.Attrs())
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infof("[put_object] %s, size %d", lom, written)
	}
	return 0, nil
}

//
// DELETE OBJECT
//

func (gsbp *gsbp) DeleteObj(ctx context.Context, lom *core.LOM) (int, error) {
	cloudBck := lom.Bck().RemoteBck()
	client, e := gsbp.getClient(ctx, cloudBck)
	if e != nil {
		return 0, e
	}
	o := gcsBucket(ctx, client, cloudBck.Name).Object(lom.ObjName)
	if err := o.Delete(ctx); err != nil {
		return gcpObjErr(ctx, client, err, cloudBck)
	}
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.Infof("[delete_object] %s", lom)
	}
	return 0, nil
}

//
// session management & static helpers
//

func gcpLoadCreds(path string) (*gcpCreds, error) {
	// stat first: opening a FIFO would block
	if finfo, err := os.Stat(path); err != nil {
		return nil, err
	} else if !finfo.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	fh, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	// recheck via descriptor
	if finfo, err := fh.Stat(); err != nil {
		return nil, err
	} else if !finfo.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	b, err := cos.ReadAll(io.LimitReader(fh, gcpMaxCredsSize+1)) // +1 detects overflow
	if err != nil {
		return nil, err
	}
	if len(b) > gcpMaxCredsSize {
		return nil, fmt.Errorf("file exceeds %d bytes", gcpMaxCredsSize)
	}
	return gcpParseCreds(b)
}

// Object content is user-writable and lives under mountpaths: it must never be read as credentials.
// Returns the path with symlinks resolved.
func gcpResolveCredPath(path string) (string, error) {
	// follow symlinks: projected K8s Secret files are symlinks
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	avail, disabled := fs.Get()
	for _, mpis := range []fs.MPI{avail, disabled} {
		for mpath := range mpis {
			mp, err := filepath.EvalSymlinks(mpath)
			if err != nil {
				mp = mpath
			}
			if resolved == mp || strings.HasPrefix(resolved, mp+string(filepath.Separator)) {
				return "", fmt.Errorf("credentials file inside mountpath %q", mpath)
			}
		}
	}
	return resolved, nil
}

func gcpParseCreds(b []byte) (*gcpCreds, error) {
	var parsed struct {
		Type             string         `json:"type"`
		ProjectID        string         `json:"project_id"`
		CredentialSource map[string]any `json:"credential_source"`
	}
	// encoding/json, not jsoniter: jsoniter errors quote the surrounding file content
	if err := json.Unmarshal(b, &parsed); err != nil {
		return nil, fmt.Errorf("invalid credentials JSON file: %v", err)
	}
	creds := &gcpCreds{json: b, credType: option.CredentialsType(parsed.Type), projectID: parsed.ProjectID}
	if creds.credType == option.ServiceAccount {
		return creds, nil
	}
	if creds.credType == option.ExternalAccount {
		// never run executables or fetch tokens from URLs on behalf of a credentials file
		file, _ := parsed.CredentialSource[credSrcFile].(string)
		if file == "" {
			return nil, fmt.Errorf("external_account: only \"credential_source.%s\" is supported", credSrcFile)
		}
		for k := range parsed.CredentialSource {
			if k != credSrcFile && k != credSrcFormat {
				return nil, fmt.Errorf("external_account: unsupported \"credential_source.%s\"", k)
			}
		}
		return creds, nil
	}
	return nil, fmt.Errorf("unsupported credentials type %q (expecting %q or %q)",
		parsed.Type, option.ServiceAccount, option.ExternalAccount)
}

// loads credentials from a user-supplied path (bucket property)
func gcpLoadUserCreds(path string) (*gcpCreds, error) {
	resolved, err := gcpResolveCredPath(path)
	if err != nil {
		return nil, err
	}
	return gcpLoadCreds(resolved)
}

// once (on demand), via bprops "extra.gcp.application_creds"
func gcpCreateSess(ctx context.Context, credPath string, bck *cmn.Bck) (*gcpSess, error) {
	debug.Assert(credPath != "")

	creds, err := gcpLoadUserCreds(credPath)
	if err != nil {
		var s string
		if bck != nil {
			s = " for bucket " + bck.Cname("")
		}
		return nil, fmt.Errorf("%s from %q%s: %v", fmtErrLoadCreds, credPath, s, err)
	}

	opts := []option.ClientOption{
		option.WithScopes(storage.ScopeFullControl),
		option.WithAuthCredentialsJSON(creds.credType, creds.json),
	}
	sess := &gcpSess{projectID: creds.projectID}
	return sess, sess.init(ctx, opts)
}

func (sess *gcpSess) init(ctx context.Context, opts []option.ClientOption) error {
	// HTTP transport
	transport, err := htransport.NewTransport(ctx, cmn.NewTransport(cmn.TransportArgs{}), opts...)
	if err != nil {
		return cmn.NewErrFailedTo(nil, "gcp-backend: create", "http transport", err)
	}

	// HTTP client for raw (multipart upload) requests
	sess.httpClient = tracing.NewTraceableClient(&http.Client{Transport: transport})
	opts = append(opts, option.WithHTTPClient(sess.httpClient))

	// cloud.google.com/go/storage client
	client, err := gcsNewClient(ctx, opts)
	if err != nil {
		return cmn.NewErrFailedTo(nil, "gcp-backend: create", "client", err)
	}

	sess.client = client
	return nil
}

func (gsbp *gsbp) getClient(ctx context.Context, bck *cmn.Bck) (*storage.Client, error) {
	sess, err := gsbp.getSess(ctx, bck)
	if err != nil {
		return nil, err
	}
	return sess.client, nil
}

func (gsbp *gsbp) getSess(ctx context.Context, bck *cmn.Bck) (*gcpSess, error) {
	var credPath string
	if bck != nil && bck.Props != nil {
		credPath = bck.Props.Extra.GCP.ApplicationCreds
	}
	if credPath == "" {
		return gsbp.getDfltSess()
	}

	// fast path
	if v, loaded := appSess.Load(credPath); loaded {
		return v.(*gcpSess), nil
	}

	// slow path - once per unique creds
	sess, err := gcpCreateSess(ctx, credPath, bck)
	if err != nil {
		return nil, err
	}
	appSess.Store(credPath, sess)
	return sess, nil
}

//
// errors
//

const gcpErrPrefix = "gcp-error"

// condition range read on the pinned generation (GCP always has one)
func gcpPin(o *storage.ObjectHandle, p *core.ObjPin) (*storage.ObjectHandle, error) {
	if p == nil || p.Version == "" {
		return o, nil
	}
	gen, err := strconv.ParseInt(p.Version, 10, 64)
	if err != nil {
		return o, fmt.Errorf("gcp: invalid pinned generation %q: %w", p.Version, err)
	}
	return o.If(storage.Conditions{GenerationMatch: gen}), nil
}

func gcpErrorToAISError(gcpError error, bck *cmn.Bck) (int, error) {
	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.InfoDepth(1, "begin "+gcpErrPrefix+" =========================")
		nlog.InfoDepth(1, gcpError)
		nlog.InfoDepth(1, "end "+gcpErrPrefix+" ===========================")
	}
	if errors.Is(gcpError, storage.ErrBucketNotExist) {
		return http.StatusNotFound, cmn.NewErrRemBckNotFound(bck)
	}
	err := _gcpErr(gcpError)
	if errors.Is(gcpError, storage.ErrObjectNotExist) {
		return http.StatusNotFound, err
	}
	var apiErr *googleapi.Error
	ok := errors.As(gcpError, &apiErr)
	switch {
	case !ok:
		return http.StatusInternalServerError, err
	case apiErr.Code == http.StatusForbidden && strings.Contains(apiErr.Error(), "may not exist"):
		// HACK: "not found or misspelled" vs  "service not paid for" (the latter less likely)
		if cmn.Rom.V(4, cos.ModBackend) {
			nlog.Infoln(err)
		}
		return http.StatusNotFound, err
	case apiErr.Code == http.StatusTooManyRequests || apiErr.Code == http.StatusServiceUnavailable:
		return apiErr.Code, cmn.NewErrTooManyRequests(err, apiErr.Code)
	default:
		return backendErrStatus(apiErr.Code), err
	}
}

// (compare w/ _awsErr)
func _gcpErr(gcpError error) error {
	return errors.New(gcpErrPrefix + "[" + gcpError.Error() + "]")
}

func gcpObjErr(ctx context.Context, gcpClient *storage.Client, objErr error, bck *cmn.Bck) (int, error) {
	// TODO: consider additionally checking for `*googleapi.Error{Code:404}`
	if !errors.Is(objErr, storage.ErrObjectNotExist) {
		if e, ok := errors.AsType[*googleapi.Error](objErr); ok &&
			(e.Code == http.StatusTooManyRequests || e.Code == http.StatusServiceUnavailable) {
			return gcpErrorToAISError(objErr, bck)
		}
		return http.StatusBadRequest, _gcpErr(objErr)
	}

	// Object does not exist but in GCP it doesn't necessarily mean that the bucket does.
	if _, err := gcsBucket(ctx, gcpClient, bck.Name).Attrs(ctx); err != nil {
		return gcpErrorToAISError(err, bck)
	}
	return http.StatusNotFound, cos.NewErrNotFound(nil, _gcpErr(objErr).Error())
}

//
// sdkRetry => GCS retry options
//

// single attempt per API call
var gcsNoRetryOpts = []storage.RetryOption{storage.WithPolicy(storage.RetryNever)}

// pass the error predicate to the JSON upload client, including resumable chunks
// (RetryNever leaves the chunk uploader's default retry policy in place)
var gcsWriteRetryOpts = []storage.RetryOption{
	storage.WithPolicy(storage.RetryAlways),
	storage.WithErrorFunc(func(error) bool { return false }),
}

func gcsNewClient(ctx context.Context, opts []option.ClientOption) (*storage.Client, error) {
	client, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, err
	}
	client.SetRetry(sdkRetryDflt.gcs()...)
	return client, nil
}

// bucket handle; object handles and iterators inherit its retry settings
func gcsBucket(ctx context.Context, client *storage.Client, name string) *storage.BucketHandle {
	b := client.Bucket(name)
	if cmn.IsNoRetry(ctx) {
		b = b.Retryer(gcsNoRetryOpts...)
	}
	return b
}

func (sr *sdkRetry) gcs() []storage.RetryOption {
	opts := []storage.RetryOption{storage.WithMaxAttempts(sr.maxAttempts)}
	if sr.noBackoff {
		opts = append(opts, storage.WithBackoff(gax.Backoff{Initial: time.Nanosecond, Max: time.Nanosecond}))
	}
	return opts
}
