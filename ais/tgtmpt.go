// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"

	onexxh "github.com/OneOfOne/xxhash"
)

const (
	iniCapUploads = 8
	prefixUfestID = "~mpt-"
)

type (
	up struct {
		u        *core.Ufest
		metadata map[string]string // start-mpt metadata (nil when resumed)
	}
	ups struct {
		t *target
		m map[string]up // keyed by the client-facing upload ID
		sync.RWMutex
	}
	partArgs struct {
		ctx         context.Context // independent of per-part request headers
		req         *http.Request
		reader      io.ReadCloser
		lom         *core.LOM
		manifest    *core.Ufest
		chunk       *core.Uchunk
		expct       *cos.Cksum
		fh          *os.File // (need write, close, and fstat)
		uploadID    string
		wfqn        string // work file; empty when writing chunk in place (see putPart)
		partNum     int
		size        int64 // take precedence over req.ContentLength
		isS3        bool
		skipBackend bool
		inOrder     bool // true if this part reserved the streaming checksum writer
	}
	completeArgs struct {
		r           *http.Request
		lom         *core.LOM
		uploadID    string
		body        []byte
		parts       apc.MptCompletedParts
		expct       *cos.Cksum // if set, validated prior to completing
		compt       *cos.Cksum // to validate `expct`, when computed separately
		isS3        bool
		skipBackend bool
		locked      bool // true if the LOM is already locked by the caller
		// out
		backendCompleted bool
		uploadClosed     bool
	}
	// partCksums holds checksum state for a single part upload
	partCksums struct {
		crc32c  *cos.CksumHash // always computed for local/remote-AIS (for combination)
		md5     *cos.CksumHash // S3 ETag compatibility
		sha256  *cos.CksumHash // S3 content-SHA256 header validation
		compt   *cos.CksumHash // validate the client-supplied part checksum
		partSHA string         // expected SHA256 from request header
	}
)

// map client-facing upload ID to chunk-manifest ID:
// - return the upload ID as is when valid and dot-free (all AIS-generated IDs)
// - otherwise (e.g., Amazon S3 IDs: too long, may contain dots) return prefix + hex(xxhash)
func ufestID(uploadID string) string {
	if !strings.HasPrefix(uploadID, prefixUfestID) && strings.IndexByte(uploadID, '.') < 0 &&
		cos.ValidateManifestID(uploadID) == nil {
		return uploadID
	}
	var (
		buf [len(prefixUfestID) + 2*cos.SizeofI64]byte
		b8  [cos.SizeofI64]byte
	)
	binary.BigEndian.PutUint64(b8[:], onexxh.Checksum64S(cos.UnsafeB(uploadID), cos.MLCG32))
	copy(buf[:], prefixUfestID)
	hex.Encode(buf[len(prefixUfestID):], b8[:])
	return string(buf[:])
}

func (ups *ups) init(id string, lom *core.LOM) error {
	manifest, err := core.NewUfest(ufestID(id), lom, false /*must-exist*/)
	if err != nil {
		return err
	}
	// Initialize streaming checksum for bucket-configured type
	manifest.InitStreamingChecksum(lom.CksumType())
	// snapshot the initiating LOM, including encoded remote metadata (see _start)
	metadata := maps.Clone(lom.GetCustomMD())
	ups.Lock()
	err = ups._add(id, manifest, metadata)
	ups.Unlock()
	return err
}

func (ups *ups) _add(id string, manifest *core.Ufest, metadata map[string]string) (err error) {
	debug.AssertFunc(func() bool { return manifest.Lom() != nil })
	if _, ok := ups.m[id]; ok {
		err = fmt.Errorf("duplicated upload ID: %q", id)
		debug.AssertNoErr(err)
		return
	}
	if ups.m == nil {
		ups.m = make(map[string]up, iniCapUploads)
	}
	ups.m[id] = up{manifest, metadata}
	return
}

// - check and make sure that upload is bound to the requested bucket/object
// - return start-mpt metadata (snapshot taken at start)
// - if not in memory may try to load from persistence given feat.ResumeInterruptedMPU
// - and, if successful, will return metadata = nil
// TODO:
// - resumed uploads lose start-mpt metadata (not persisted with the partial manifest)
// - consider adding stats counter mpu.resume_partial_count
func (ups *ups) get(id string, lom *core.LOM) (manifest *core.Ufest, metadata map[string]string) {
	ups.RLock()
	up, ok := ups.m[id]
	ups.RUnlock()
	if ok {
		manifest = up.u
		if !lom.Has(manifest) {
			return nil, nil
		}
		return manifest, up.metadata
	}
	if !lom.IsFeatureSet(feat.ResumeInterruptedMPU) {
		return
	}
	manifest, _ = ups.loadPartial(id, lom)
	return
}

// load and register a partial manifest
// - call without holding the upload registry or lom lock
func (ups *ups) loadPartial(id string, lom *core.LOM) (*core.Ufest, error) {
	lom.Lock(false)
	defer lom.Unlock(false)
	saved := *lom // the registry outlives the pooled part-request LOM
	manifest, err := _loadPartial(id, &saved)

	ups.Lock()
	up, ok := ups.m[id]
	if !ok && err == nil {
		ups._add(id, manifest, nil /*start-mpt metadata not persisted*/)
	}
	ups.Unlock()
	if ok {
		// another request registered the upload while we were loading it
		if !lom.Has(up.u) {
			return nil, cos.NewErrNotFound(lom, id)
		}
		return up.u, nil
	}
	if err != nil {
		return nil, err
	}
	return manifest, nil
}

// NOTE: must be called with lom locked
func _loadPartial(id string, lom *core.LOM) (*core.Ufest, error) {
	manifest, err := core.NewUfest(ufestID(id), lom, true /*must-exist*/)
	if err != nil {
		return nil, err
	}
	err = manifest.LoadPartial(lom)
	if cos.IsNotExist(err) && strings.IndexByte(id, '.') >= 0 {
		// [backward compatibility] dotted partial manifest on disk
		if legacy, e := core.NewUfest(id, lom, true /*must-exist*/); e == nil {
			manifest = legacy
			err = manifest.LoadPartial(lom)
		}
	}
	if err != nil {
		return nil, err
	}
	return manifest, nil
}

func (ups *ups) del(id string) {
	ups.Lock()
	delete(ups.m, id)
	ups.Unlock()
}

//
// backend operations - encapsulate IsRemoteS3/IsRemoteOCI pattern
//

func (*ups) setRemoteMetadata(lom *core.LOM, metadata map[string]string) {
	var md map[string]string
	bck := lom.Bck()
	switch {
	case bck.IsRemoteS3():
		md = cmn.BackendHelpers.Amazon.EncodeMetadata(metadata)
	case bck.IsRemoteOCI():
		md = cmn.BackendHelpers.Amazon.EncodeMetadata(metadata)
	case bck.IsRemoteGCP():
		md = cmn.BackendHelpers.Google.EncodeMetadata(metadata)
	default:
		return
	}
	for k, v := range md {
		lom.SetCustomKey(k, v)
	}
}

//
// misc
//

func (*ups) parsePartNum(s string) (int32, error) {
	partNum, err := strconv.ParseInt(s, 10, 32)
	switch {
	case err != nil:
		return 0, fmt.Errorf("invalid part number %q: %v", s, err)
	case partNum < 1:
		return 0, fmt.Errorf("part number must be a positive integer, got: %d", partNum)
	default:
		return int32(partNum), nil
	}
}

// validate manifest + parts; optionally compute S3 MPU ETag
// must be called under manifest lock; does NOT touch LOM or reread data
func validatePartsEtag(lom *core.LOM, manifest *core.Ufest, parts apc.MptCompletedParts, isS3 bool) (etag string, err error) {
	if err := manifest.Check(true /*completed*/); err != nil {
		return "", err
	}
	if _, err := _checkParts(parts, manifest.Count()); err != nil {
		return "", err
	}

	// NOTE:
	// ETag is only needed for S3-compat MPU on local buckets.
	// For cloud buckets, backend is authoritative (and returns its own ETag).

	if !isS3 || lom.Bck().IsCloud() {
		return "", nil
	}
	return manifest.ETagS3()
}

// make sure that we have all parts in the right order
func _checkParts(parts apc.MptCompletedParts, count int) (int, error) {
	if parts == nil {
		return http.StatusBadRequest, errors.New("nil parts list")
	}
	if len(parts) != count {
		return http.StatusNotImplemented,
			fmt.Errorf("partial completion is not allowed: requested %d parts, have %d",
				len(parts), count)
	}
	// fast path
	for i := range count {
		p := parts[i]
		if p.PartNumber != i+1 {
			goto slow
		}
	}
	return 0, nil

slow: // slow path (same +sort)
	sort.Slice(parts, func(i, j int) bool {
		return parts[i].PartNumber < parts[j].PartNumber
	})
	for i := range count {
		p := parts[i]
		got := p.PartNumber
		if got != i+1 {
			return http.StatusBadRequest, fmt.Errorf("parts must be exactly 1..%d: got %d at position %d",
				count, got, i)
		}
	}
	return 0, nil
}

//
// upload API verbs: (start | putPart | complete | abort)
//

func (ups *ups) start(r *http.Request, lom *core.LOM, skipBackend bool) (uploadID string, err error) {
	uploadID, err = ups._start(r, lom, skipBackend)
	if err != nil {
		return
	}
	if err := apc.ValidateOpaqueID("backend multipart upload ID", uploadID); err != nil {
		return "", err
	}
	return uploadID, ups.init(uploadID, lom)
}

func (ups *ups) _start(r *http.Request, lom *core.LOM, skipBackend bool) (uploadID string, err error) {
	bck := lom.Bck()
	if bck.IsRemote() && !skipBackend {
		var metadata map[string]string
		if r != nil { // user metadata comes from client requests only (not copy, promote, etc.)
			switch {
			case bck.IsRemoteS3():
				metadata = cmn.BackendHelpers.Amazon.DecodeMetadata(r.Header)
			case bck.IsRemoteOCI():
				metadata = cmn.BackendHelpers.OCI.DecodeMetadata(r.Header)
				for k, v := range cmn.BackendHelpers.Amazon.DecodeMetadata(r.Header) {
					if metadata == nil {
						metadata = make(map[string]string)
					}
					metadata[k] = v
				}
			case bck.IsRemoteGCP():
				metadata = cmn.BackendHelpers.Google.DecodeMetadata(r.Header)
			}
		}
		ups.setRemoteMetadata(lom, metadata)
		if err := cmn.CheckCustMD(lom.GetCustomMD()); err != nil {
			return "", fmt.Errorf("%s: %w", lom.Cname(), err)
		}

		uploadID, _, err = ups.t.Backend(bck).StartMpt(mptRequestContext(r), lom, r)
		if err == nil {
			// forward explicit GCP default (see above), then normalize local metadata
			if v, ok := lom.GetCustomKey(cos.HdrContentType); ok {
				lom.ObjAttrs().SetContentType(v)
			}
		}
	} else {
		uploadID = cos.GenUUID()
	}

	return uploadID, err
}

func (ups *ups) putPart(args *partArgs) (etag string, ecode int, err error) {
	var (
		uploadID = args.uploadID
		lom      = args.lom
	)
	manifest, _ := ups.get(uploadID, lom)
	if manifest == nil {
		return "", http.StatusNotFound, cos.NewErrNotFound(lom, uploadID)
	}
	args.manifest = manifest

	// new chunk
	if args.chunk, err = manifest.NewChunk(args.partNum, lom); err != nil {
		return "", http.StatusInternalServerError, err
	}

	args.fh, err = lom.CreatePartExcl(args.chunk.Path())
	if os.IsExist(err) {
		// rare: same part again, with the previous attempt done or still in progress (e.g., retry upon timeout)
		if args.wfqn, err = manifest.GenWorkFQN(args.chunk); err == nil {
			args.fh, err = lom.CreatePart(args.wfqn)
		}
	}
	if err != nil {
		return "", http.StatusInternalServerError, err
	}

	etag, ecode, err = ups._put(args)
	if args.inOrder {
		if err != nil {
			// The running hash may already include bytes from the failed part.
			manifest.DiscardStreamChecksum()
		}
		manifest.StreamWriteDone()
	}
	if err != nil {
		var nerr error
		if args.wfqn != "" {
			nerr = cos.RemoveFile(args.wfqn)
		} else {
			nerr = manifest.RemovePart(args.chunk, args.fh)
		}
		if nerr != nil && !cos.IsNotExist(nerr) {
			nlog.Errorf(fmtNested, ups.t, err, "remove", cos.Left(args.wfqn, args.chunk.Path()), nerr)
		}
	}
	cos.Close(args.fh)
	return etag, ecode, err
}

func (ups *ups) _put(args *partArgs) (etag string, ecode int, err error) {
	var (
		ctx       = args.ctx
		lom       = args.lom
		reader    = args.reader
		rsize     = args.size
		startTime = mono.NanoTime()
	)

	if ctx == nil {
		ctx = mptRequestContext(args.req)
	}

	// Initialize checksums and get writers
	pc, writers, err := args.initPartChecksums()
	if err != nil {
		return "", http.StatusBadRequest, err
	}

	if rsize <= 0 {
		return "", http.StatusBadRequest, fmt.Errorf("%s: put-part invalid size (%d)", lom.Cname(), rsize)
	}

	// write
	// for remote buckets, use SGL buffering when memory is available
	var (
		backend          core.Backend
		rdr              *memsys.GuardReader
		remote           = lom.Bck().IsRemote()
		uploadID         = args.uploadID
		expectedSize     int64
		remotePutLatency int64
		t                = ups.t
		mw               = cos.IniWriterMulti(writers...)
	)
	switch {
	case !remote || args.skipBackend:
		// no need to write to backend
		buf, slab := t.gmm.AllocSize(rsize)
		expectedSize, err = io.CopyBuffer(mw, reader, buf)
		slab.Free(buf)
	case t.gmm.Pressure() < memsys.PressureHigh:
		// write 1) locally + sgl + checksums; 2) write sgl => backend
		backend = t.Backend(lom.Bck())
		sgl := t.gmm.NewSGL(rsize)
		mw.Append(sgl)
		expectedSize, err = io.Copy(mw, reader)
		// NOTE: memsys reader wrapper required:
		// - Azure: seekable (io.ReadSeekCloser) for SDK's seek-based retry
		// - remote AIS: retriable (cos.ReadOpenCloser) for DoWithRetry (reader.Open() on retry)
		// - guarded: the transport may still be reading the body when PutMptPart returns
		rdr = memsys.NewGuardReader(sgl)
	default:
		// high memory pressure
		time.Sleep(cos.PollSleepLong) // throttle
		if a := t.gmm.Pressure(); a >= memsys.PressureExtreme {
			s := cos.Ternary(a == memsys.PressureExtreme, "extreme memory pressure", "OOM")
			e := fmt.Errorf("%s: rejecting put-part [upload %q, part-num %d] => %s", s, uploadID, args.partNum, lom.Cname())
			err = cmn.NewErrTooManyRequests(e, http.StatusTooManyRequests)
			ecode = http.StatusTooManyRequests
			break
		}

		backend = t.Backend(lom.Bck())
		sgl := t.gmm.NewSGL(rsize)
		mw.Append(sgl)
		expectedSize, err = io.Copy(mw, reader)
		rdr = memsys.NewGuardReader(sgl)
	}

	if err == nil && pc.compt != nil {
		ecode, err = args.validateCksum(pc.compt)
	}
	if err == nil {
		err = pc.finalize(args.chunk, args.partNum)
	}
	if err != nil && cos.IsErrBadCksum(err) {
		t.statsT.IncWith(stats.ErrPutCksumCount, xvlabs(lom.Bck()))
		ecode = http.StatusBadRequest
	}

	// validate, finalize
	var (
		size  = mw.Size()
		chunk = args.chunk
	)
	if err == nil && size != expectedSize {
		err = fmt.Errorf("%s: part %d size mismatch (%d vs %d)", lom.Cname(), args.partNum, size, expectedSize)
		ecode = http.StatusBadRequest
	}
	// read vs declared part size, either direction:
	// - short: source ended early (e.g., truncated remote read via poi.chunk)
	// - long: client body exceeds its declared size (aws-chunked: x-amz-decoded-content-length)
	if err == nil && expectedSize != rsize {
		err = fmt.Errorf("%s: part %d: read %d bytes, expected %d", lom.Cname(), args.partNum, expectedSize, rsize)
		ecode = cos.Ternary(args.req != nil, http.StatusBadRequest, http.StatusInternalServerError)
	}
	if rdr != nil {
		if err == nil {
			remoteStart := mono.NanoTime()
			etag, ecode, err = backend.PutMptPart(ctx, lom, rdr, args.req, uploadID, expectedSize, int32(args.partNum))
			remotePutLatency = mono.SinceNano(remoteStart)
		}
		rdr.Free() // not sgl.Free
	}
	if err != nil {
		if ecode == 0 {
			ecode = http.StatusInternalServerError
		}
		return "", ecode, err
	}

	if etag == "" && chunk.MD5 != nil {
		etag = cmn.MD5ToQuotedETag(chunk.MD5)
	}
	chunk.SetETag(etag)

	if err := args.manifest.AddPart(chunk, args.fh, args.wfqn, size, int64(args.partNum)); err != nil {
		return "", http.StatusInternalServerError, err
	}

	// stats
	delta := mono.SinceNano(startTime)
	vlabs := xvlabs(lom.Bck())
	t.statsT.AddWith(
		cos.NamedVal64{Name: stats.PutSize, Value: size, VarLabs: vlabs},
		cos.NamedVal64{Name: stats.PutLatency, Value: delta, VarLabs: vlabs},
		cos.NamedVal64{Name: stats.PutLatencyTotal, Value: delta, VarLabs: vlabs},
	)
	if remotePutLatency > 0 {
		t.statsT.AddWith(
			cos.NamedVal64{Name: backend.MetricName(stats.PutSize), Value: size, VarLabs: vlabs},
			cos.NamedVal64{Name: backend.MetricName(stats.PutLatencyTotal), Value: remotePutLatency, VarLabs: vlabs},
			cos.NamedVal64{Name: backend.MetricName(stats.PutE2ELatencyTotal), Value: delta, VarLabs: vlabs},
		)
	}

	return etag, ecode, nil
}

// failed local completion has closed (retired) the upload - neither retry nor abort applies
func (args *completeArgs) closedErr(err error) error {
	debug.Assert(args.uploadClosed)
	if args.backendCompleted {
		return fmt.Errorf("upload %q completed on the backend but failed locally: %w", args.uploadID, err)
	}
	return fmt.Errorf("upload %q failed to complete locally; start a new upload: %w", args.uploadID, err)
}

// validate the expected checksum against the one computed separately, if any;
// otherwise, against the whole-object checksum or (CRC32C only) combined chunk checksums
func (args *completeArgs) validateCksum(manifest *core.Ufest, whole *cos.Cksum) (int, error) {
	compt := args.compt
	if compt == nil {
		compt = whole
		if args.expct.Type() == cos.ChecksumCRC32C && whole.Type() != cos.ChecksumCRC32C {
			var err error
			if compt, err = manifest.CombineCRC32C(); err != nil {
				return http.StatusInternalServerError, err
			}
		}
	}
	if compt.Type() != args.expct.Type() {
		return http.StatusBadRequest, fmt.Errorf("%s: cannot validate %s: have %s", args.lom.Cname(), args.expct, compt)
	}
	if !compt.Equal(args.expct) {
		return http.StatusBadRequest, cos.NewErrDataCksum(args.expct, compt, args.lom.Cname())
	}
	return 0, nil
}

func (ups *ups) complete(args *completeArgs) (string, int, error) {
	args.backendCompleted = false
	args.uploadClosed = false
	var (
		lom      = args.lom
		uploadID = args.uploadID
		t        = ups.t
	)
	manifest, metadata := ups.get(uploadID, lom)
	if manifest == nil {
		return "", http.StatusNotFound, cos.NewErrNotFound(lom, uploadID)
	}

	// 1. validate/enforce parts, compute etag
	manifest.Lock()
	etag, err := validatePartsEtag(lom, manifest, args.parts, args.isS3)
	manifest.Unlock()

	if err != nil {
		return "", http.StatusBadRequest, err
	}

	// 2. whole-object checksum (bucket-configured streaming or CRC32C)
	cksum, err := manifest.WholeChecksum()
	if err != nil {
		return "", http.StatusInternalServerError, err
	}
	if !cos.NoneC(args.expct) {
		if ecode, err := args.validateCksum(manifest, cksum); err != nil {
			return "", ecode, err
		}
	}

	for k, v := range metadata {
		lom.SetCustomKey(k, v)
	}

	// 3. complete remote
	remote := lom.Bck().IsRemote()
	if remote && !args.skipBackend { // skipBackend implies no need to write to backend
		// only OCI, AWS and GCP backends require ETag in the parts list
		if lom.Bck().IsRemoteS3() || lom.Bck().IsRemoteOCI() || lom.Bck().IsRemoteGCP() {
			for i := range args.parts {
				if args.parts[i].ETag == "" {
					c, err := manifest.GetChunk(args.parts[i].PartNumber)
					debug.AssertNoErr(err)
					args.parts[i].ETag = c.ETag
				}
			}
		}
		// do
		tag, ecode, err := ups._completeRemote(args.r, lom, uploadID, args.body, args.parts)
		if err != nil {
			return "", ecode, err
		}
		etag = tag
		args.backendCompleted = true
	}

	if etag != "" {
		lom.SetCustomKey(cmn.ETag, cmn.UnquoteCEV(etag))
	}

	lom.SetCksum(cksum)

	// 4. complete local (with referential integrity across all edges)
	err = lom.CompleteUfest(manifest, args.locked)
	ups.del(uploadID)
	args.uploadClosed = true

	vlabs := xvlabs(lom.Bck())
	if err != nil {
		if manifest.Completed() {
			// the same upload has been completed by a concurrent caller (idempotence)
			return cmn.QuoteETag(etag), 0, nil
		}
		nlog.Errorf("upload %q: failed to complete %s locally (backend completed: %t): %v",
			uploadID, lom.Cname(), args.backendCompleted, err)
		if args.backendCompleted {
			t.statsT.IncWith(t.Backend(lom.Bck()).MetricName(stats.PutCount), vlabs)
		}
		return "", http.StatusInternalServerError, err
	}

	if cmn.Rom.V(4, cos.ModAIS) {
		nlog.Infoln(uploadID, "completed")
	}

	// 5. stats
	// (the size is already counted via putPart)
	t.statsT.IncWith(stats.PutCount, vlabs)
	if args.backendCompleted {
		t.statsT.IncWith(t.Backend(lom.Bck()).MetricName(stats.PutCount), vlabs)
	}

	return cmn.QuoteETag(etag), 0, nil
}

func (ups *ups) _completeRemote(r *http.Request, lom *core.LOM, uploadID string, body []byte, partList apc.MptCompletedParts) (etag string, ecode int, err error) {
	var (
		version  string
		bck      = lom.Bck()
		provider = bck.Provider
	)

	// Finish backend completion despite client cancellation so local finalization can follow.
	ctx := context.WithoutCancel(mptRequestContext(r))
	version, etag, ecode, err = ups.t.Backend(bck).CompleteMpt(ctx, lom, r, uploadID, body, partList)
	if err != nil {
		return "", ecode, err
	}

	lom.SetCustomKey(cmn.SourceObjMD, provider)
	if version != "" {
		lom.SetCustomKey(cmn.VersionObjMD, version)
	}
	return etag, ecode, nil
}

// MPU callers retain local state on backend failure (to maybe retry)
// internal PUT/copy:
// - `force` - proceed to abort locally even if backend abort fails
// - `locked` - caller already holds the lom write lock
func (ups *ups) abort(r *http.Request, lom *core.LOM, uploadID string, force, skipBackend, locked bool) (int, error) {
	if uploadID == "" {
		return http.StatusBadRequest, errors.New("empty multipart upload ID")
	}
	remote := lom.Bck().IsRemote() && !skipBackend
	if remote {
		ctx := mptRequestContext(r)
		if force {
			// Preserve best-effort internal cleanup after request cancellation.
			ctx = context.Background()
		}
		ecode, err := ups.t.Backend(lom.Bck()).AbortMpt(ctx, lom, r, uploadID)

		if force || err == nil || ecode == http.StatusNotFound {
			if e := ups._abort(uploadID, lom, locked); e != nil && !cos.IsNotExist(e) {
				nlog.Warningln("failed to abort: [", uploadID, lom.Cname(), e, "]")
			}
		}
		if force && err != nil && ecode != http.StatusNotFound {
			nlog.Warningln("failed to abort backend upload: [", uploadID, lom.Cname(), err, "]")
		}
		return ecode, err
	}

	if err := ups._abort(uploadID, lom, locked); err != nil {
		if cos.IsNotExist(err) {
			return http.StatusNotFound, err
		}
		if force {
			nlog.Warningln("failed to abort: [", uploadID, lom.Cname(), err, "]")
		}
		return http.StatusInternalServerError, err
	}
	return 0, nil
}

func (ups *ups) _abort(id string, lom *core.LOM, locked bool) error {
	// exclude partial reload from registry removal through disk cleanup
	if !locked {
		lom.Lock(true)
		defer lom.Unlock(true)
	}
	debug.Func(func() { debug.Assert(lom.IsLocked() == apc.LockWrite, lom.Cname()) })

	ups.Lock()
	up, ok := ups.m[id]
	if ok && !lom.Has(up.u) {
		ups.Unlock()
		return cos.NewErrNotFound(lom, id)
	}
	delete(ups.m, id)
	ups.Unlock()

	manifest := up.u
	if !ok {
		var err error
		if manifest, err = _loadPartial(id, lom); err != nil {
			return err // may be a wrapped NotFound
		}
	}
	if manifest.Completed() {
		return cos.NewErrNotFound(lom, id)
	}
	manifest.Abort(lom)
	return nil
}

// An internal chunk carries context without carrying the whole-object headers.
func mptRequestContext(r *http.Request) context.Context {
	if r != nil {
		return r.Context()
	}
	return context.Background()
}

//
// part checksums
//

// initPartChecksums determines which checksums to compute and returns writers for them.
// Checksum strategy:
// - Always compute CRC32C for chunk combination (cheap, can be combined without re-reading)
// - If parts arrive in-order, also compute streaming bucket-configured checksum
func (args *partArgs) initPartChecksums() (pc partCksums, w []io.Writer, err error) {
	w = make([]io.Writer, 0, 4)
	w = append(w, args.fh)

	if args.req != nil {
		args.expct = cmn.CksumFromHeader(args.req.Header)
		if !cos.NoneC(args.expct) {
			if err = args.expct.Validate(); err != nil {
				return pc, nil, err
			}
		}

		// S3 content-SHA256 header validation
		pc.partSHA = args.req.Header.Get(cos.S3HdrContentSHA256)
		if pc.partSHA != "" && pc.partSHA != cos.S3UnsignedPayload {
			pc.sha256 = cos.NewCksumHash(cos.ChecksumSHA256)
			w = append(w, pc.sha256.H)
		}
	}

	// Always compute CRC32C for chunk combination
	pc.crc32c = cos.NewCksumHash(cos.ChecksumCRC32C)
	w = append(w, pc.crc32c.H)

	// Check if part arrives in-order for streaming bucket-configured checksum
	var streamWriter hash.Hash
	args.inOrder, streamWriter = args.manifest.CheckInOrder(args.partNum)
	if streamWriter != nil {
		w = append(w, streamWriter)
	}

	// S3 also needs MD5 for ETag compatibility
	if args.isS3 {
		pc.md5 = cos.NewCksumHash(cos.ChecksumMD5)
		w = append(w, pc.md5.H)
	}

	if !cos.NoneC(args.expct) {
		// Reuse the part hash when already computing the requested checksum.
		switch ty := args.expct.Ty(); {
		case ty == cos.ChecksumCRC32C:
			pc.compt = pc.crc32c
		case ty == cos.ChecksumMD5 && pc.md5 != nil:
			pc.compt = pc.md5
		case ty == cos.ChecksumSHA256 && pc.sha256 != nil:
			pc.compt = pc.sha256
		default:
			pc.compt = cos.NewCksumHash(ty)
			w = append(w, pc.compt.H)
		}
	}
	return pc, w, nil
}

// Validate before forwarding the part to the backend or adding it to the manifest.
func (args *partArgs) validateCksum(compt *cos.CksumHash) (int, error) {
	compt.Finalize()
	if compt.Equal(args.expct) {
		return 0, nil
	}
	return http.StatusBadRequest, cos.NewErrDataCksum(args.expct, &compt.Cksum, fmt.Sprintf("part %d", args.partNum))
}

// finalize validates and stores checksums in the chunk
func (pc *partCksums) finalize(chunk *core.Uchunk, partNum int) error {
	// Validate SHA256 if provided in request header
	if pc.sha256 != nil {
		if pc.sha256 != pc.compt {
			pc.sha256.Finalize()
		}
		expected := cos.NewCksum(cos.ChecksumSHA256, pc.partSHA)
		if !pc.sha256.Equal(expected) {
			return cos.NewErrDataCksum(&pc.sha256.Cksum, expected, fmt.Sprintf("part %d", partNum))
		}
	}

	// Store CRC32C in chunk for combination
	if pc.crc32c != nil {
		if pc.crc32c != pc.compt {
			pc.crc32c.Finalize()
		}
		chunk.SetCksum(&pc.crc32c.Cksum)
	}

	// Store the part MD5 for the S3 ETag.
	if pc.md5 != nil {
		chunk.MD5 = pc.md5.Sum()
		if chunk.MD5 == nil {
			chunk.MD5 = pc.md5.H.Sum(nil)
		}
		debug.Assert(len(chunk.MD5) == cos.LenMD5Hash, len(chunk.MD5))
	}
	return nil
}
