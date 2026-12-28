// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"archive/tar"
	"context"
	"encoding"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/mirror"
	"github.com/NVIDIA/aistore/reb"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact/xreg"
	"github.com/NVIDIA/aistore/xact/xs"

	onexxh "github.com/OneOfOne/xxhash"
)

//
// PUT, GET, APPEND (to file | to archive), and COPY object
//

// GET client-side transmit errors (mutually exclusive)
type txerrType uint8

const (
	txerrNone txerrType = iota
	txerrSlowClient
	txerrClientGone
)

type (
	putOI struct {
		oreq        *http.Request
		r           io.ReadCloser // content reader
		xctn        core.Xact     // xaction that puts
		t           *target       // this
		lom         *core.LOM     // obj
		cksumToUse  *cos.Cksum    // if available (not `none`), can be validated and will be stored
		config      *cmn.Config   // (during this request)
		resphdr     http.Header   // as implied
		workFQN     string        // temp fqn to be renamed
		atime       int64         // access time.Now()
		ltime       int64         // mono.NanoTime, to measure latency
		rltime      int64         // mono.NanoTime, to measure remote bucket latency
		size        int64         // aka Content-Length
		owt         cmn.OWT       // object write transaction enum { OwtPut, ..., OwtGet* }
		restful     bool          // being invoked via RESTful API
		t2t         bool          // by another target
		skipEC      bool          // do not erasure-encode when finalizing
		keepWork    bool          // keep workFQN on error (the caller removes it or rolls back)
		skipVC      bool          // skip loading existing Version and skip comparing Checksums (skip VC)
		skipBackend bool          // don't write to backend (e.g., cold-GET caching, rechunk)
		locked      bool          // true if the LOM is already locked by the caller
		remoteErr   bool          // to exclude `putRemote` errors when counting soft IO errors
	}

	getOI struct {
		req        *http.Request
		w          http.ResponseWriter
		wctrl      wdeadliner // non-nil: write deadline enabled (see initWdl)
		wtout      time.Duration
		ctx        context.Context // context used when getting object from remote backend (access creds)
		ktls       ktlsState       // connection-scoped TX state, if any
		t          *target         // this
		lom        *core.LOM       // obj
		dpq        *dpq
		ranges     byteRanges // range read (see https://www.rfc-editor.org/rfc/rfc7233#section-2.1)
		atime      int64      // access time.Now()
		ltime      int64      // mono.NanoTime, to measure latency
		unlocked   bool       // internal
		verchanged bool       // version changed
		retry      bool       // once
		cold       bool       // true if executed backend.Get
		hasS3Conds bool       // request has S3 read preconditions
		latestVer  bool       // QparamLatestVer || 'versioning.*_warm_get'
		isIOErr    bool       // to count GET error as a "IO error"; see `Trunner._softErrs()`
		rget       bool       // when reading remote source via backend.GetObjReader, scenarios including: cold-GET, copy, transform, blob
		txerr      txerrType  // client-side transmit error (one byte {client-gone, etc.} enum)
	}
	_uplock struct {
		timeout time.Duration
		elapsed time.Duration
		sleep   time.Duration
	}

	// textbook append: (packed) handle and control structure (see also `putA2I` arch below)
	aoHdl struct {
		partialCksum *cos.CksumHash
		nodeID       string
		workFQN      string
		tie          string
	}
	apndOI struct {
		r       io.ReadCloser // content reader
		t       *target       // this
		config  *cmn.Config   // (during this request)
		lom     *core.LOM     // append to or _as_
		cksum   *cos.Cksum    // checksum expected once Flush-ed
		hdl     aoHdl         // (packed)
		op      string        // enum {apc.AppendOp, apc.FlushOp}
		started int64         // start time (nanoseconds)
		size    int64         // Content-Length
	}

	coi xs.CoiParams

	sendArgs struct {
		reader    cos.ReadOpenCloser
		dm        *bundle.DM
		objAttrs  cos.OAH
		tsi       *meta.Snode
		bckTo     *meta.Bck
		objNameTo string
		owt       cmn.OWT
	}

	// put/append-to arch
	putA2I struct {
		r        io.ReadCloser // read bytes to append
		t        *target       // this
		lom      *core.LOM     // resulting shard
		filename string        // fqn inside
		mime     string        // format
		started  int64         // time of receiving
		size     int64         // aka Content-Length
		put      bool          // overwrite
	}
)

//
// PUT(object)
//

// poi.restful entry point
func (poi *putOI) do(resphdr http.Header, r *http.Request, dpq *dpq) (ecode int, err error) {
	poi.oreq = r
	poi.r = r.Body
	poi.resphdr = resphdr
	poi.workFQN = poi.lom.GenFQN(fs.WorkCT, fs.WorkfilePut)
	poi.owt = cmn.OwtPut // default

	if dpq.sys.owt != "" {
		poi.owt.FromS(dpq.sys.owt)
	}

	oah := poi.lom.ObjAttrs()
	_, custom := r.Header[apc.HdrObjCustomMD]
	switch {
	case poi.owt == cmn.OwtCopy:
		// replace, with or without source custom MD (compare w/ lom.CopyTo and lom.CopyAttrs; finalize restores orig_fntl)
		poi.lom.SetCustomMD(nil)
	case custom:
		// merge user-specified custom MD with the existing one, if any
		poi.lom.OwnCustomMD(true /*rlock*/)
	}
	if poi.cksumToUse, err = oah.FromHeader(r.Header); err != nil {
		return 0, err
	}
	if custom {
		// store non-default only; user-specified default resets the existing type
		if v, ok := oah.GetCustomKey(cos.HdrContentType); ok {
			oah.SetContentType(v)
		}
	}

	if dpq.sys.uuid != "" {
		// resolve cluster-wide xact "behind" this PUT (promote via a single target won't show up)
		xctn, err := xreg.GetXact(dpq.sys.uuid)
		if err != nil {
			nlog.Errorln(err)
			return 0, err
		}
		if xctn != nil {
			poi.xctn = xctn
		}
	}
	if sizeStr := r.Header.Get(cos.HdrContentLength); sizeStr != "" {
		if size, ers := strconv.ParseInt(sizeStr, 10, 64); ers == nil {
			poi.size = size
		}
	}
	return poi.putObject()
}

// poi.chunk() writes a single input reader (`poi.r`) in chunks
//
// Execution paths:
// - native/S3 single-object PUT: poi.do() => putObject() => chunk(bucket.ChunkSize)
//   when the known size exceeds the bucket's MaxMonolithicSize;
// - target.PutObject(): params.ChunkSize > 0 calls chunk() directly -
//   otherwise, putObject() applies the same hard-limit check;
// - local regular copy: coi._regular() => _chunk() for a monolithic source above
//   the destination's MaxMonolithicSize; excludes same-object replica copies;
// - copy through a reader: coi._reader() => putObject() => the same size check;
// and finally:
// - copy to another target: HTTP PUT or DM receiver => destination PUT machinery => the same size check.
//
// Ownership: chunk() owns and closes poi.r, and owns the internal upload ID. On failure,
// it preserves the original error and aborts unless complete() has retired the upload.
// Further:
// - force=true attempts local cleanup even if backend abort fails;
// - skipBackend=true also skips backend abort;
// - cleanup upon any failure - is best effort.
//
// Explicit native/S3 MPU clients own their upload IDs and call ups.abort(force=false):
// backend abort failure retains local upload state for retry, except for backend 404.

func (poi *putOI) chunk(chunkSize int64) (ecode int, err error) {
	var (
		lom      = poi.lom
		ckconf   = lom.CksumConf()
		src      = io.Reader(poi.r)
		expct    *cos.Cksum     // caller-provided (aka "end-to-end protection")
		compt    *cos.CksumHash // compute to validate `expct` - unless its type is the bucket's or CRC32C (see ups.complete)
		uploadID string
	)
	defer func() {
		if poi.r != nil {
			cmn.CloseRemote(poi.r, lom, 4, cos.ModAIS) // poi owns it (see "transfer ownership")
		}
	}()

	switch {
	case poi.size <= 0:
		return http.StatusInternalServerError, fmt.Errorf("%s: cannot chunk without object size (%d)", lom.Cname(), poi.size)
	case chunkSize == 0:
		chunkSize = cmn.ChunkSizeDflt
	case chunkSize < 0:
		return http.StatusInternalServerError, fmt.Errorf("%s: invalid chunk size %d", lom.Cname(), chunkSize)
	}

	if ckconf.Type != cos.ChecksumNone && !poi.skipVC && !cos.NoneC(poi.cksumToUse) && poi.validateCksum(ckconf) {
		expct = poi.cksumToUse
		if ty := expct.Type(); ty != ckconf.Type && ty != cos.ChecksumCRC32C {
			if err = cos.ValidateCksumType(ty); err != nil {
				return http.StatusBadRequest, err
			}
			compt = cos.NewCksumHash(ty)
			src = io.TeeReader(poi.r, compt.H)
		}
	}

	lom.OwnCustomMD(!poi.locked) // ups.start and ups.complete modify custom MD
	if uploadID, err = poi.t.ups.start(poi.oreq, lom, poi.skipBackend); err != nil {
		if uploadID != "" {
			poi.t.ups.abort(poi.oreq, lom, uploadID, true /*force*/, poi.skipBackend, poi.locked)
		}
		return http.StatusInternalServerError, err
	}

	// Loop through poi.r and divide it into chunks
	var (
		total          int64
		partNum        = 1
		completedParts = make(apc.MptCompletedParts, 0, poi.size/chunkSize)
	)
	for total < poi.size {
		// Determine how many bytes to read for this part
		remainingBytes := poi.size - total
		thisChunkSize := min(chunkSize, remainingBytes)

		// Create a limited reader for this chunk
		limitedReader := &io.LimitedReader{
			R: src,
			N: thisChunkSize,
		}
		chunkReader := io.NopCloser(limitedReader)

		args := partArgs{
			ctx:         mptRequestContext(poi.oreq),
			reader:      chunkReader,
			size:        thisChunkSize,
			lom:         lom,
			uploadID:    uploadID,
			partNum:     partNum,
			skipBackend: poi.skipBackend,
		}
		etag, ec, er := poi.t.ups.putPart(&args)
		if er != nil {
			poi.t.ups.abort(poi.oreq, lom, uploadID, true /*force*/, poi.skipBackend, poi.locked)
			return ec, er
		}

		total += thisChunkSize // exact: putPart fails on a short read

		// Track completed part
		completedParts = append(completedParts, apc.MptCompletedPart{
			ETag:       etag,
			PartNumber: partNum,
		})

		partNum++
	}

	cmn.CloseRemote(poi.r, lom, 4, cos.ModAIS) // ditto
	poi.r = nil

	cargs := completeArgs{
		r:           poi.oreq,
		lom:         lom,
		uploadID:    uploadID,
		body:        nil,
		parts:       completedParts,
		isS3:        false,
		skipBackend: poi.skipBackend,
		locked:      poi.locked,
		expct:       expct,
	}
	if compt != nil {
		compt.Finalize()
		cargs.compt = &compt.Cksum
	}
	_, ecode, err = poi.t.ups.complete(&cargs)
	if err != nil && !cargs.uploadClosed {
		if cos.IsErrBadCksum(err) {
			poi.t.statsT.IncWith(stats.ErrPutCksumCount, poi._vlabs(true /*detailed*/))
		}
		poi.t.ups.abort(poi.oreq, lom, uploadID, true /*force*/, poi.skipBackend, poi.locked)
	}
	return ecode, err
}

// true when the backend must evaluate client write conditions (and the PUT cannot be a no-op);
// backends that don't support conditional writes: no-op
//
// rejected conditions (412) leave the in-cluster copy as is, possibly stale; for read-modify-write
// with If-Match, see versioning.validate_warm_get, apc.QparamLatestVer, and (batch) LatestVer
func (poi *putOI) condWrite() bool {
	if poi.oreq == nil || !cos.IsCondWrite(poi.oreq.Header) {
		return false
	}
	bck := poi.lom.Bck()
	return bck.IsRemote() && poi.t.Backend(bck).CondWrite(bck)
}

func (poi *putOI) putObject() (ecode int, err error) {
	poi.ltime = mono.NanoTime()

	// Only regular PUTs can skip the write here. COPY may need to replace metadata.
	// TODO: consider whether rebalance and other internal writes can safely use this no-op check
	canSkip := poi.owt == cmn.OwtPut && !poi.skipVC && !poi.skipBackend
	if canSkip && poi.lom.EqCksum(poi.cksumToUse) && !poi.condWrite() {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Infoln(poi.lom.String(), "has identical", poi.cksumToUse.String(), "- PUT is a no-op")
		}
		cos.DrainReader(poi.r)
		cmn.CloseRemote(poi.r, poi.lom, 4, cos.ModAIS)
		return 0, nil
	}

	chunkSize := poi.lom.Bprops().Chunks.ChunkSizeFor(poi.size)
	// NOTE: if `poi.size` is not set, don't trigger chunking
	if chunkSize > 0 {
		if cmn.Rom.V(5, cos.ModAIS) {
			nlog.Infoln("PUT", poi.lom.Cname(), "size", poi.size, "requires chunking per bucket policy")
		}
		return poi.chunk(chunkSize)
	}

	buf, slab, lmfh, erw := poi.write()
	poi._cleanup(buf, slab, lmfh, erw)
	if erw != nil {
		err, ecode = erw, http.StatusInternalServerError
		goto rerr
	}

	if ecode, err = poi.finalize(); err != nil {
		goto rerr
	}

	// NOTE stats: counting xactions and user PUTs; not counting (cold-GET -> PUT)
	if poi.xctn != nil {
		poi.stats()
		if poi.owt == cmn.OwtPromote {
			poi.xctn.InObjsAdd(1, poi.lom.Lsize())
		}
		// from ETL direct put
		if poi.owt == cmn.OwtTransform && poi.restful {
			poi.xctn.InObjsAdd(1, poi.lom.Lsize())
		}
	} else if !poi.t2t && poi.owt == cmn.OwtPut && poi.restful {
		// user PUT
		debug.AssertFunc(func() bool { return cos.IsValidAtime(poi.atime) }, poi.atime)
		poi.stats()
		// response header
		if poi.resphdr != nil {
			rsphdr := rsphdr{hdr: poi.resphdr, lom: poi.lom, size: -1 /*skip setting content-length*/}
			rsphdr.set()
		}
	}

	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(poi.loghdr())
	}
	return 0, nil
rerr:
	if poi.owt == cmn.OwtPut && poi.restful && !poi.t2t {
		vlabs := poi._vlabs(true /*detailed*/)
		poi.t.statsT.IncWith(stats.ErrPutCount, vlabs)

		if err != cmn.ErrSkip && !poi.remoteErr && err != io.ErrUnexpectedEOF && !cos.IsErrRetriableConn(err) && !cos.IsErrMv(err) {
			poi.t.statsT.IncWith(stats.IOErrPutCount, vlabs)
			if cmn.Rom.V(4, cos.ModAIS) {
				nlog.Warningln("io-error [", err, "]", poi.loghdr())
			}
		}
	}
	return ecode, err
}

// when detailed metrics are disabled, returns pre-allocated empty map
func (poi *putOI) _vlabs(detailed bool) map[string]string {
	if !detailed {
		return stats.EmptyBckXlabs
	}
	var xkind string
	if poi.xctn != nil {
		xkind = poi.xctn.Kind()
	}
	vlabs := map[string]string{stats.VlabBucket: poi.lom.Bck().Cname(""), stats.VlabXkind: xkind}
	return vlabs
}

func (poi *putOI) stats() {
	var (
		bck   = poi.lom.Bck()
		size  = poi.lom.Lsize()
		delta = mono.SinceNano(poi.ltime)
		fl    = cmn.Rom.Features()
		vlabs = poi._vlabs(fl.IsSet(feat.EnableDetailedPromMetrics))
	)
	poi.t.statsT.IncWith(stats.PutCount, vlabs)
	poi.t.statsT.AddWith(
		cos.NamedVal64{Name: stats.PutSize, Value: size, VarLabs: vlabs},
		cos.NamedVal64{Name: stats.PutThroughput, Value: size, VarLabs: vlabs},
		cos.NamedVal64{Name: stats.PutLatency, Value: delta, VarLabs: vlabs},
		cos.NamedVal64{Name: stats.PutLatencyTotal, Value: delta, VarLabs: vlabs},
	)
	if poi.rltime > 0 {
		debug.AssertFunc(func() bool { return bck.IsRemote() })
		bp := poi.t.Backend(bck)
		poi.t.statsT.IncWith(bp.MetricName(stats.PutCount), vlabs)
		poi.t.statsT.AddWith(
			cos.NamedVal64{Name: bp.MetricName(stats.PutLatencyTotal), Value: poi.rltime, VarLabs: vlabs},
			cos.NamedVal64{Name: bp.MetricName(stats.PutE2ELatencyTotal), Value: delta, VarLabs: vlabs},
			cos.NamedVal64{Name: bp.MetricName(stats.PutSize), Value: size, VarLabs: vlabs},
		)
	}
}

// verbose only
func (poi *putOI) loghdr() string {
	var (
		sb cos.SB
		l  = 128
	)
	sb.Init(l)
	sb.WriteString(poi.owt.String())
	sb.WriteString(", ")
	sb.WriteString(poi.lom.Cname())
	if poi.xctn != nil {
		sb.WriteString(", ")
		sb.WriteString(poi.xctn.String())
	}
	if poi.skipVC {
		sb.WriteString(", skip-vc")
	}
	if poi.skipBackend {
		sb.WriteString(", skip-backend")
	}
	if poi.t2t {
		sb.WriteString(", t2t")
	}
	return sb.String()
}

func (poi *putOI) finalize() (ecode int, err error) {
	if ecode, err = poi.fini(); err != nil {
		rmWork := !poi.keepWork // (see FinalizeObj)
		if err1 := cos.Stat(poi.workFQN); rmWork && (err1 == nil || !cos.IsNotExist(err1)) {
			// cleanup: rm work-fqn
			if err1 == nil {
				err1 = err
			}
			if err2 := cos.RemoveFile(poi.workFQN); err2 != nil && !cos.IsNotExist(err2) {
				nlog.Errorf(fmtNested, poi.t, err1, "remove", poi.workFQN, err2)
			}
		}
		poi.lom.UncacheDel()
		if ecode != http.StatusInsufficientStorage && cmn.IsErrCapExceeded(err) {
			ecode = http.StatusInsufficientStorage
		}
		return ecode, err
	}
	if !poi.skipEC {
		if ecErr := ec.ECM.EncodeObject(poi.lom, nil); ecErr != nil && ecErr != ec.ErrorECDisabled {
			err = ecErr
			if ecode != http.StatusInsufficientStorage && cmn.IsErrCapExceeded(err) {
				ecode = http.StatusInsufficientStorage
			}
			return ecode, err
		}
	}
	poi.t.putMirror(poi.lom)
	return 0, nil
}

// poor man's retry when no rate-limit configured
// - only once
// - e.g. googleapi: "Error 503: We encountered an internal error. Please try again."
// - see docs/rate-limit
func (poi *putOI) _retry503() (ecode int, err error) {
	time.Sleep(time.Second)
	ecode, err = poi.putRemote(cmn.WithNoRetry(context.Background()))
	if err != nil {
		return ecode, err
	}
	nlog.Infoln("PUT [", poi.loghdr(), "] - retried 503 ok")
	return 0, nil
}

// poi.workFQN => LOM
func (poi *putOI) fini() (ecode int, err error) {
	var (
		lom = poi.lom
		bck = lom.Bck()
	)
	// put remote
	if bck.IsRemote() && poi.owt < cmn.OwtRebalance && !poi.skipBackend {
		ecode, err = poi.putRemote(context.Background())
		if err != nil {
			if cmn.Rom.V(5, cos.ModAIS) {
				loghdr := poi.loghdr()
				nlog.Errorln("PUT [", loghdr, err, ecode, "]")
			}
			if !bck.Props.RateLimit.Backend.On() {
				if ecode == http.StatusServiceUnavailable || ecode == http.StatusTooManyRequests {
					ecode, err = poi._retry503()
				}
			}
			if err != nil {
				return ecode, err
			}
		}
	}

	// locking strategies: optimistic and otherwise
	// (see GetCold() implementation and cmn.OWT enum)
	switch poi.owt {
	case cmn.OwtGetTryLock, cmn.OwtGetLock, cmn.OwtGet, cmn.OwtChunks:
		// do nothing: lom is already wlocked
		debug.Func(func() { debug.Assertf(lom.IsLocked() == apc.LockWrite, "lom %s is not write-locked", lom.Cname()) })
	case cmn.OwtGetPrefetchLock:
		if !lom.TryLock(true) {
			nlog.Warningln(poi.loghdr(), "is busy")
			return 0, cmn.ErrSkip // e.g. prefetch can skip it and keep on going // TODO: must be cmn.ErrBusy
		}
		defer lom.Unlock(true)
	default:
		debug.AssertFunc(func() bool { return cos.IsValidAtime(poi.atime) }, poi.atime) // expecting valid atime
		lom.Lock(true)
		defer lom.Unlock(true)
		lom.SetAtimeUnix(poi.atime)
	}

	// ais versioning
	if bck.IsAIS() && lom.VersionConf().Enabled {
		switch {
		case poi.owt >= cmn.OwtRebalance || poi.owt == cmn.OwtCopy:
			// rebalance, copy, get*: do nothing
		default:
			// best effort
			if remSrc, ok := lom.GetCustomKey(cmn.SourceObjMD); !ok || remSrc == "" {
				if err = lom.IncVersion(); err != nil {
					nlog.Errorln(err) // (unlikely)
				}
			}
		}
	}

	// done
	if err := lom.RenameFinalize(poi.workFQN); err != nil {
		return 0, err
	}
	if lom.HasCopies() {
		if errdc := lom.DelAllCopies(); errdc != nil {
			nlog.Errorf("PUT (%s): failed to delete old copies [%v], proceeding anyway...", poi.loghdr(), errdc)
		}
	}
	if lom.AtimeUnix() == 0 { // (is set when migrating within cluster; prefetch special case)
		lom.SetAtimeUnix(poi.atime)
	}
	return 0, lom.PersistMain(false /*isChunked*/)
}

// via backend.PutObj()
func (poi *putOI) putRemote(ctx context.Context) (int, error) {
	var (
		lom       = poi.lom
		startTime = mono.NanoTime()
	)
	lmfh, err := cos.NewFileHandle(poi.workFQN)
	if err != nil {
		return 0, cmn.NewErrFailedTo(poi.t, "open", poi.workFQN, err)
	}
	lom.OwnCustomMD(!poi.locked) // (below) and backend.PutObj() modify custom MD
	if poi.owt == cmn.OwtPut && !lom.Bck().IsRemoteAIS() {
		lom.ObjAttrs().DelStdCustom() // backend.PutObj() will set updated values
	}
	var (
		ecode int
		bp    = poi.t.Backend(lom.Bck())
	)
	ecode, err = bp.PutObj(ctx, lmfh, lom, poi.oreq)
	if err == nil {
		if !lom.Bck().IsRemoteAIS() {
			lom.SetCustomKey(cmn.SourceObjMD, bp.Provider())
		}
		poi.rltime = mono.SinceNano(startTime)
		return 0, nil
	}
	poi.remoteErr = true
	return ecode, err
}

// LOM is updated at the end of this call with size and checksum.
// `poi.r` (reader) is also closed upon exit.
func (poi *putOI) write() (buf []byte, slab *memsys.Slab, lmfh cos.LomWriter, err error) {
	var (
		written int64
		cksums  = struct {
			store     *cos.CksumHash // store with LOM
			expct     *cos.Cksum     // caller-provided (aka "end-to-end protection")
			compt     *cos.CksumHash // compute to validate `expct` - iff provided
			finalized bool           // to avoid computing the same checksum type twice
		}{}
		ckconf = poi.lom.CksumConf()
	)
	if lmfh, err = poi.lom.CreateWork(poi.workFQN); err != nil {
		return nil, nil, nil, err
	}
	if poi.size <= 0 {
		buf, slab = poi.t.gmm.Alloc()
	} else {
		buf, slab = poi.t.gmm.AllocSize(poi.size)
	}

	switch {
	case ckconf.Type == cos.ChecksumNone:
		poi.lom.SetCksum(cos.NoneCksum)
		// not using `ReadFrom` of the `*os.File` -
		// ultimately, https://github.com/golang/go/blob/master/src/internal/poll/copy_file_range_linux.go#L100
		written, err = cos.CopyBuffer(lmfh, poi.r, buf)
	case !cos.NoneC(poi.cksumToUse) && !poi.validateCksum(ckconf):
		// if the corresponding validation is not configured/enabled we just go ahead
		// and use the checksum that has arrived with the object
		poi.lom.SetCksum(poi.cksumToUse)
		// (ditto)
		written, err = cos.CopyBuffer(lmfh, poi.r, buf)
	default:
		writers := make([]io.Writer, 0, 3)
		writers = append(writers, lmfh)
		cksums.store = cos.NewCksumHash(ckconf.Type) // always according to the bucket
		writers = append(writers, cksums.store.H)
		if !poi.skipVC && !cos.NoneC(poi.cksumToUse) && poi.validateCksum(ckconf) {
			cksums.expct = poi.cksumToUse
			if poi.cksumToUse.Type() == cksums.store.Type() {
				cksums.compt = cksums.store
			} else {
				// otherwise, compute separately
				cksums.compt = cos.NewCksumHash(poi.cksumToUse.Type())
				writers = append(writers, cksums.compt.H)
			}
		}
		written, err = cos.CopyBuffer(cos.NewWriterMulti(writers...), poi.r, buf) // (ditto)
	}
	if err != nil {
		return buf, slab, lmfh, err
	}

	// validate
	if cksums.compt != nil {
		cksums.finalized = cksums.compt == cksums.store
		cksums.compt.Finalize()
		if !cksums.compt.Equal(cksums.expct) {
			err = cos.NewErrDataCksum(cksums.expct, &cksums.compt.Cksum, poi.lom.Cname())
			poi.t.statsT.IncWith(stats.ErrPutCksumCount, poi._vlabs(true /*detailed*/))
			return buf, slab, lmfh, err
		}
	}

	// ok
	if poi.lom.IsFeatureSet(feat.FsyncPUT) {
		err = lmfh.Sync() // compare w/ cos.FlushClose
		debug.AssertNoErr(err)
	}

	cos.Close(lmfh)

	poi.lom.SetSize(written) // TODO: compare with non-zero lom.Lsize() that may have been set via oa.FromHeader()
	if cksums.store != nil {
		if !cksums.finalized {
			cksums.store.Finalize()
		}
		poi.lom.SetCksum(&cksums.store.Cksum)
	}
	return buf, slab, nil /*closed lmfh*/, err
}

// post-write close & cleanup
func (poi *putOI) _cleanup(buf []byte, slab *memsys.Slab, lmfh cos.LomWriter, err error) {
	if buf != nil {
		slab.Free(buf)
	}
	if err != nil {
		cos.DrainReader(poi.r)
	}
	cmn.CloseRemote(poi.r, poi.lom, 4, cos.ModAIS)
	if err == nil {
		return
	}
	if lmfh != nil {
		if nerr := lmfh.Close(); nerr != nil {
			nlog.Errorf(fmtNested, poi.t, err, "close", poi.workFQN, nerr)
		}
	}
	if nerr := cos.RemoveFile(poi.workFQN); nerr != nil && !cos.IsNotExist(nerr) {
		nlog.Errorf(fmtNested, poi.t, err, "remove", poi.workFQN, nerr)
	}
}

func (poi *putOI) validateCksum(c *cmn.CksumConf) (v bool) {
	switch poi.owt {
	case cmn.OwtRebalance, cmn.OwtCopy:
		v = c.ValidateObjMove
	case cmn.OwtPut:
		v = true
	case cmn.OwtGetTryLock, cmn.OwtGetLock, cmn.OwtGet:
		v = c.ValidateColdGet
	case cmn.OwtGetPrefetchLock, cmn.OwtTransform:
	default:
		debug.Assert(false, poi.owt)
	}
	return
}

//
// GET(object)
//

func (goi *getOI) getObject() (ecode int, err error) {
	debug.Assert(!goi.unlocked)
	goi.lom.Lock(false)
	ecode, err = goi.get()
	if !goi.unlocked {
		goi.lom.Unlock(false)
	}
	return ecode, err
}

// GET error stats; check transmit errors first: an object that loaded with goi.isIOErr set
// (e.g., the rebalance double-check) and then failed during response transmission
// is still a client-side transmit error
func (goi *getOI) statsErr(err error, ecode int) {
	t, lom := goi.t, goi.lom
	switch goi.txerr {
	case txerrSlowClient:
		vlabs := map[string]string{stats.VlabBucket: lom.Bck().Cname("")}
		t.statsT.IncWith(stats.ErrGetSlowClientCount, vlabs)
		t.statsT.IncWith(stats.ErrGetCount, vlabs)
		cnt := t.statsT.Get(stats.ErrGetSlowClientCount)
		cos.SparseWarn(cmn.Rom.V(4, cos.ModAIS), cnt, "(transmit)", lom.Cname(), "err:", goi.slowClient())
		return
	case txerrClientGone:
		if lom.IsFeatureSet(feat.CountClientDisconnectStats) {
			t.statsT.IncBck(stats.ErrGetCount, lom.Bucket())
		}
		return
	}

	// I/O error by local context (see `goi.isIOErr = true`) or wrapped syscall/errno
	if goi.isIOErr || cos.IsIOError(err) {
		vlabs := map[string]string{stats.VlabBucket: lom.Bck().Cname("")}
		t.statsT.IncWith(stats.ErrGetCount, vlabs)
		t.statsT.IncWith(stats.IOErrGetCount, vlabs)
		cnt := t.statsT.Get(stats.IOErrGetCount)
		cos.SparseWarn(cmn.Rom.V(4, cos.ModAIS), cnt, t, "GET local I/O error:", lom.Cname(), "err:", err)
		return
	}
	if cos.IsNotExist(err, ecode) && !lom.IsFeatureSet(feat.CountObjectNotFoundStats) {
		return
	}
	t.statsT.IncBck(stats.ErrGetCount, lom.Bucket())
}

// respond with GET error unless benign or severe (already handled)
func (goi *getOI) writeErr(err error, ecode int) {
	if err == cmn.ErrGetTxBenign || isErrGetTxSevere(err) {
		return
	}
	// an unsupported request (e.g., version mismatch) leaves cached metadata valid
	if !cmn.IsErrUnsupp(err) {
		goi.lom.UncacheDel()
	}

	// remote backend stopped sending (see ais/backend/rdl.go); includes mid-body cold GET
	if cmn.IsErrRemoteGetTimeout(err) {
		ecode = http.StatusGatewayTimeout
	}
	if goi.dpq.isS3 {
		ei := s3.ErrInfo{Err: err, Status: ecode}
		if ecode == http.StatusNotFound {
			ei.Code = s3.NoSuchKey
		}
		s3.WriteErr(goi.w, goi.req, ei)
	} else {
		goi.t.writeErrSilentIf(goi.w, goi.req, err, ecode, !goi.isIOErr /*silent*/)
	}
}

// match the current version, or the backend version for a remote bucket
func versionMatches(bck *meta.Bck, oah cos.OAH, versionID string) bool {
	if ver := oah.VersionPtr(); ver != nil && *ver == versionID {
		return true
	}
	if bck.IsAIS() {
		return false
	}
	ver, _ := oah.GetCustomKey(cmn.VersionObjMD)
	return ver != "" && ver == versionID
}

func errVersionNA(versionID string) error {
	return cmn.NewErrUnsuppErr(fmt.Errorf("requested object version %q is not available", versionID))
}

// is under rlock
func (goi *getOI) get() (ecode int, err error) {
	var (
		versionID   = goi.dpq.get(apc.QparamVersionID)
		uplock      *_uplock
		cs          fs.CapStatus
		validators  *s3.Validators
		doubleCheck bool
		retried     bool
		cold        bool
	)
do: // retry uplock or ec-recovery, the latter only once
	goi.verchanged = false
	validators = nil

	err = goi.lom.Load(true /*cache it*/, true /*locked*/)
	if err != nil {
		cold = cos.IsNotExist(err)
		if !cold {
			goi.isIOErr = true
			return http.StatusInternalServerError, err
		}
		if versionID != "" && !goi.latestVer && goi.lom.Bck().IsRemote() {
			return http.StatusNotImplemented, errVersionNA(versionID)
		}
		if goi.lom.IsFeatureSet(feat.DisableColdGET) && goi.lom.Bck().IsRemote() {
			return http.StatusNotFound, fmt.Errorf("%w (cold GET disabled)", err)
		}
		cs = fs.Cap()
		if cs.IsOOS() {
			return http.StatusInsufficientStorage, cs.Err()
		}
	}

	switch {
	case cold && goi.lom.Bck().IsAIS():
		// ais bucket with no backend - try recover
		goi.lom.Unlock(false)
		doubleCheck, ecode, err = goi.restoreFromAny(false /*skipLomRestore*/)
		if doubleCheck && err != nil {
			lom2 := core.AllocLOM(goi.lom.ObjName)
			er2 := lom2.InitBck(goi.lom.Bck())
			if er2 == nil {
				er2 = lom2.Load(true /*cache it*/, false /*locked*/)
				goi.isIOErr = true
			}
			if er2 == nil {
				core.FreeLOM(goi.lom)
				goi.lom = lom2
				err = nil
			} else {
				core.FreeLOM(lom2)
			}
		}
		if err != nil {
			goi.unlocked = true
			return ecode, err
		}
		goi.lom.Lock(false)
		if err = goi.lom.Load(true /*cache it*/, true /*locked*/); err != nil {
			goi.isIOErr = true
			return 0, err
		}
		goto fin // ok, done
	case cold:
		// discard stale metadata and restore any shortened name before the backend GET.
		// cold PUT's RenameFinalize shortens it again for local storage if needed.
		goi.lom.Reset()
	case versionID != "":
		cold = !versionMatches(goi.lom.Bck(), goi.lom, versionID)
		goi.verchanged = cold
	case goi.latestVer:
		// apc.QparamLatestVer or 'versioning.validate_warm_get'
		res := goi.lom.CheckRemoteMD(true /* rlocked */, false /*synchronize*/, goi.req)
		if res.Err != nil {
			return res.ErrCode, res.Err
		}
		if !res.Eq {
			cold, goi.verchanged = true, true
		}
		// TODO: utilize res.ObjAttrs
	}

	// validate checksums and recover (a.k.a. self-heal) if corrupted
	if !cold && goi.lom.ValidateWarmGet() {
		cold, ecode, err = goi.validateRecover()
		if err != nil {
			if !cold {
				nlog.Errorln(err)
				return ecode, err
			}
			nlog.Errorln(err, "- proceeding to cold-GET from", goi.lom.Bck().Cname(""))
		}
	}

	// cold-GET: upgrade rlock => wlock and call t.Backend.GetObjReader
	if cold {
		if versionID != "" && (!goi.latestVer || goi.lom.IsFeatureSet(feat.DisableColdGET) ||
			s3SignedVersionRead(goi.lom, goi.req)) {
			return http.StatusNotImplemented, errVersionNA(versionID)
		}
		bp := goi.t.Backend(goi.lom.Bck())
		config := cmn.GCO.Get()
		if cs.IsNil() {
			cs = fs.Cap()
		}
		if cs.IsOOS() {
			return http.StatusInsufficientStorage, cs.Err()
		}

		// try upgrading rlock => wlock
		if !goi.lom.UpgradeLock() {
			if uplock == nil {
				uplock = newUplock(config, goi.ltime)
				nlog.Warningln(uplockWarn, goi.lom.String())
			}
			if err := uplock.do(goi.lom); err != nil {
				return http.StatusConflict, err
			}
			cold = false
			goto do // repeat
		}

		if validators, ecode, err = goi.coldGet(bp, config); err != nil || goi.unlocked {
			return ecode, err
		}
	}

	// read locally and stream back
fin:
	if versionID != "" && !versionMatches(goi.lom.Bck(), goi.lom, versionID) {
		return http.StatusNotImplemented, errVersionNA(versionID)
	}
	var fqn string
	fqn, ecode, err = goi.txfini(validators)
	if err == nil {
		err = goi.expostfacto(fqn)
	} else if goi.retry {
		goi.retry = false
		if !retried {
			goi.lom.UncacheDel()
			nlog.Warningln("retrying", goi.lom.String(), err)
			retried = true
			cold = false
			goto do
		}
	}
	return ecode, err
}

func (goi *getOI) expostfacto(fqn string) error {
	lom := goi.lom

	// apc.QparamIsGFNRequest: update GFN filter to skip _rebalancing_ this one
	if goi.dpq.isGFN {
		bname := cos.UnsafeBptr(lom.UnamePtr())
		goi.t.reb.FilterAdd(*bname)
		return nil
	}
	if goi.cold || goi.rget { // GFN & cold-GET: must be already loaded w/ atime set
		return nil
	}
	if err := lom.Load(false /*cache it*/, true /*locked*/); err != nil {
		if !cmn.IsErrObjNought(err) {
			fs.CleanPathErr(err)
			goi.isIOErr = true
			goi.t.FSHC(err, lom.Mountpath(), fqn)
		}
		return cmn.ErrGetTxBenign
	}
	lom.SetAtimeUnix(goi.atime)
	lom.Recache()
	return nil
}

func (goi *getOI) isStreamingColdGet() bool {
	if !goi.lom.IsFeatureSet(feat.StreamingColdGET) {
		return false
	}

	// assorted limitations each of which (or all together) can be lifted if need be
	switch {
	case goi.dpq.arch.path != "" || goi.dpq.arch.regx != "":
		return false
	case goi.ranges.Range != "":
		return false
	case goi.lom.ValidateColdGet():
		return false
	case goi.lom.Bprops().Chunks.AutoEnabled():
		return false
	}
	return true
}

// enter with the write lock; return with a read lock for local transmission, or unlocked on error or after responding
// - user GET only (native and S3); jobs (prefetch, copy, ETL) choose their own: blob download or sequential
func (goi *getOI) coldGet(bp core.Backend, config *cmn.Config) (*s3.Validators, int, error) {
	var (
		lom       = goi.lom
		versionID = goi.dpq.get(apc.QparamVersionID)
	)
	lom.SetAtimeUnix(goi.atime)
	// zero-out prev. version and its custom metadata, if any
	lom.SetCustomMD(nil)
	lom.SetVersion("")

	// get remote reader (compare w/ t.GetCold)
	goi.rget = true
	res, stopFirst := goi.coldReader(bp)
	if stopFirst != nil {
		defer stopFirst()
	}

	for {
		if res.Err != nil {
			lom.Unlock(true)
			goi.unlocked = true
			if !cos.IsNotExist(res.Err, res.ErrCode) {
				core.RR.Throttle(lom.Bprops(), config, res.ErrCode, res.Err)
				nlog.Infoln(ftcg, "(read)", lom.Cname(), res.Err, res.ErrCode)
			}
			return nil, res.ErrCode, res.Err
		}
		goi.cold = true
		if versionID != "" && !versionMatches(lom.Bck(), lom, versionID) {
			goi.closeColdReader(res.R, stopFirst)
			goi.t.rgetstats(bp, lom.Bck().Cname(""), "" /*xkind*/, 0, mono.SinceNano(goi.ltime))
			return nil, http.StatusNotImplemented, errVersionNA(versionID)
		}
		var validators *s3.Validators
		if goi.hasS3Conds {
			var handled bool
			validators, handled = goi.coldReadConds(bp, res.R, stopFirst)
			if handled {
				return nil, 0, nil
			}
		}

		if stopFirst != nil {
			used, code, err := goi.coldRangePut(bp, &res, stopFirst)
			if used {
				switch {
				case err == nil:
					return validators, 0, nil
				case cos.IsErrPreconditionFailed(err):
					nlog.Warningln(lom.Cname(), "changed during parallel cold GET, refetching:", err)
				case core.RR.Throttle(lom.Bprops(), config, code, err):
					nlog.Warningln(lom.Cname(), "throttled during parallel cold GET, refetching sequentially:", err)
				default:
					lom.Unlock(true)
					goi.unlocked = true
					return nil, code, err
				}
				// no response has been sent; evaluate the sequential GET against its own metadata
				res, stopFirst = goi.coldRefetch(bp), nil
				continue
			}
		}

		if (!goi.hasS3Conds || validators != nil) && goi.isStreamingColdGet() {
			err := goi.coldStream(&res, validators)
			goi.unlocked = true
			return nil, 0, err
		}

		// txfini evaluates any conditions that need validators derived after caching
		code, err := goi.coldPut(&res, config)
		if err != nil {
			goi.unlocked = true
		}
		return validators, code, err
	}
}

// check preconditions against backend metadata before reading the body
// return:
// - validators
// - whether handled (reader closed, write lock released, response sent)
func (goi *getOI) coldReadConds(bp core.Backend, reader io.ReadCloser, cancel context.CancelFunc) (v *s3.Validators, handled bool) {
	var (
		lom           = goi.lom
		validators    = s3.GetValidators(lom.ObjAttrs())
		status, ready = s3.EvalColdReadConds(goi.req.Header, validators)
	)
	switch {
	case !ready:
		return nil, false
	case status == 0:
		return &validators, false
	}

	goi.closeColdReader(reader, cancel)
	writeS3ReadCond(goi.w, goi.req, lom, validators, status)
	// backend GET without payload
	goi.t.rgetstats(bp, lom.Bck().Cname(""), "" /*xkind*/, 0, mono.SinceNano(goi.ltime))
	return nil, true
}

// stop a cold read before consuming the body and release the write lock
func (goi *getOI) closeColdReader(reader io.ReadCloser, cancel context.CancelFunc) {
	if cancel != nil {
		cancel()
	}
	cmn.CloseRemote(reader, goi.lom, 4, cos.ModAIS)
	goi.lom.Unlock(true)
	goi.unlocked = true
}

// drop the previous attempt's metadata (as in the initial cold GET) and read sequentially
func (goi *getOI) coldRefetch(bp core.Backend) core.GetReaderResult {
	goi.lom.Reset()
	goi.lom.SetAtimeUnix(goi.atime)
	return bp.GetObjReader(cmn.WithNoRetry(goi.ctx), goi.lom, 0, 0)
}

func (goi *getOI) coldPut(res *core.GetReaderResult, config *cmn.Config) (int, error) {
	var (
		t, lom = goi.t, goi.lom
		poi    = allocPOI()
	)
	{
		poi.t = t
		poi.lom = lom
		poi.config = config
		poi.r = res.R
		poi.size = res.Size
		poi.workFQN = lom.GenFQN(fs.WorkCT, fs.WorkfileColdget)
		poi.atime = goi.atime
		poi.owt = cmn.OwtGet
		poi.cksumToUse = res.ExpCksum // expected checksum (to validate if the bucket's `validate_cold_get == true`)
		poi.skipBackend = true
		poi.locked = true
	}
	code, err := poi.putObject()
	freePOI(poi)

	if err != nil {
		lom.Unlock(true)
		nlog.Infoln(ftcg, "(put)", lom.Cname(), err)
		return code, err
	}

	// load, downgrade lock, inc stats
	if err = lom.Load(true /*cache it*/, true /*locked*/); err != nil {
		lom.Unlock(true)
		err = fmt.Errorf("unexpected failure to load %s: %w", lom, err) // (unlikely)
		nlog.Errorln(err)
		return http.StatusInternalServerError, err
	}

	lom.DowngradeLock()
	return 0, nil
}

// validateRecover first validates and tries to recover a corrupted object:
//   - validate checksums
//   - if corrupted and IsAIS or coldGET not permitted, try to recover from redundant
//     replicas or EC slices
//   - otherwise, rely on the remote backend for recovery (tradeoff; TODO: make it configurable)
func (goi *getOI) validateRecover() (coldGet bool, ecode int, err error) {
	var (
		lom     = goi.lom
		retried bool
	)
validate:
	err = lom.ValidateMetaChecksum()
	if err == nil {
		err = lom.ValidateContentChecksum(true /*locked*/)
	}
	if err == nil {
		return false, 0, nil
	}
	ecode = http.StatusInternalServerError
	if !cos.IsErrBadCksum(err) {
		return false, ecode, err
	}
	if !lom.Bck().IsAIS() && !goi.lom.IsFeatureSet(feat.DisableColdGET) {
		return true, ecode, err
	}

	nlog.Warningln(err)
	redundant := lom.HasCopies() || lom.ECEnabled()
	//
	// return err if there's no redundancy OR already recovered once (and failed)
	//
	if retried || !redundant {
		// TODO: mark `deleted` and postpone actual deletion
		if erl := lom.RemoveObj(true /*force through rlock*/); erl != nil {
			nlog.Warningf("%s: failed to remove corrupted %s, err: %v", goi.t, lom, erl)
		}
		return false, ecode, err
	}
	//
	// try to recover from BAD CHECKSUM
	//
	lom.RemoveMain()

	if lom.HasCopies() {
		retried = true
		goi.lom.Unlock(false)
		// lookup and restore the object from local replicas
		restored := lom.RestoreToLocation()
		goi.lom.Lock(false)
		if restored {
			nlog.Warningf("%s: recovered corrupted %s from local replica", goi.t, lom)
			goto validate
		}
	}
	if lom.ECEnabled() {
		retried = true
		goi.lom.Unlock(false)
		lom.RemoveMain()
		_, ecode, err = goi.restoreFromAny(true /*skipLomRestore*/)
		goi.lom.Lock(false)
		if err == nil {
			nlog.Warningf("%s: recovered corrupted %s from EC slices", goi.t, lom)
			goto validate
		}
	}

	// TODO: ditto
	if erl := lom.RemoveObj(true /*force through rlock*/); erl != nil {
		nlog.Warningf("%s: failed to remove corrupted %s, err: %v", goi.t, lom, erl)
	}
	return false, ecode, err
}

// attempt to restore an object from any/all of the below:
// 1) local copies (other FSes on this target)
// 2) other targets (when resilvering or rebalancing is running (aka GFN))
// 3) other targets if the bucket erasure coded
// 4) Cloud
func (goi *getOI) restoreFromAny(skipLomRestore bool) (doubleCheck bool, ecode int, err error) {
	var (
		tsi  *meta.Snode
		smap = goi.t.owner.smap.get()
	)
	// NOTE: including targets 'in maintenance mode'
	tsi, err = smap.HrwObjHash2Tall(goi.lom.Bck(), goi.lom.Digest())
	if err != nil {
		return false, 0, err
	}
	if !skipLomRestore {
		// when resilvering:
		// (whether or not resilvering is active depends on the context: mountpath events vs GET)
		var (
			resMarked = xreg.GetResilverMarked()
			running   = resMarked.Xact != nil
			gfnActive = goi.t.res.IsActive(3 /*interval-of-inactivity multiplier*/)
		)
		if resMarked.Interrupted || running || gfnActive {
			if goi.lom.RestoreToLocation() { // from copies
				nlog.Infoln(goi.lom.String(), "restored to location")
				return false, 0, nil
			}
			doubleCheck = running
		}
	}

	// when rebalancing: cluster-wide lookup (aka "get from neighbor" or GFN)
	var (
		gfnNode   *meta.Snode
		marked    = xreg.GetRebMarked()
		running   = marked.Xact != nil
		gfnActive = reb.IsGFN() // GFN(global rebalance)
		ecEnabled = goi.lom.ECEnabled()
		// TODO: when not enough EC targets to restore a sliced object,
		// we might still be able to restore from the object's full replica
		enoughECRestoreTargets = goi.lom.Bprops().EC.RequiredRestoreTargets() <= smap.CountActiveTs()
	)
	if running {
		doubleCheck = true
	}
	if running && tsi.ID() != goi.t.SID() {
		if _, errH := goi.t.headt2t(goi.lom, tsi, smap, nil /*reqProps*/); errH == nil { // TODO: handle/nlog
			gfnNode = tsi
			goto gfn
		}
	}
	if running || !enoughECRestoreTargets ||
		((marked.Interrupted || marked.Restarted || gfnActive) && !ecEnabled) {
		gfnNode = goi.t.headObjBcast(goi.lom, smap)
	}
gfn:
	if gfnNode != nil {
		if goi.getFromNeighbor(goi.lom, gfnNode) {
			return false, 0, nil
		}
	}

	// restore from existing EC slices
	ecErr := ec.ECM.Recover(goi.lom)
	if ecErr == nil {
		ecErr = goi.lom.Load(true /*cache it*/, false /*locked*/) // TODO: optimize locking
		if ecErr == nil {
			nlog.Infoln(goi.t.String(), "EC-recovered", goi.lom.Cname())
			return false, 0, nil
		}
		err = cmn.NewErrFailedTo(goi.t, "load EC-recovered", goi.lom.Cname(), ecErr)
		nlog.Errorln(ecErr)
	} else if ecErr != ec.ErrorECDisabled {
		err = cmn.NewErrFailedTo(goi.t, "EC-recover", goi.lom.Cname(), ecErr)
		if cmn.IsErrCapExceeded(ecErr) {
			ecode = http.StatusInsufficientStorage
		}
		return doubleCheck, ecode, err
	}

	if err != nil {
		if _, ok := err.(*cmn.ErrFailedTo); !ok {
			err = cmn.NewErrFailedTo(goi.t, "goi-restore-any", goi.lom.Cname(), err)
		}
	} else {
		err = cos.NewErrNotFound(goi.t, goi.lom.Cname())
	}
	return doubleCheck, http.StatusNotFound, err
}

func (goi *getOI) getFromNeighbor(lom *core.LOM, tsi *meta.Snode) bool {
	config := cmn.GCO.Get()
	params := &core.GfnParams{
		Lom:    lom,
		Tsi:    tsi,
		Config: config,
		Size:   lom.Lsize(true),
	}
	resp, err := goi.t.GetFromNeighbor(params) //nolint:bodyclose // closed by poi.put()
	if err != nil {
		nlog.Warningln(err)
		return false
	}

	if _, ok := resp.Header[apc.HdrObjCustomMD]; ok {
		lom.OwnCustomMD(false) // RemoveMain keeps the cache entry
	}
	oah := lom.ObjAttrs()
	cksumToUse, err := oah.FromHeader(resp.Header)
	if err != nil { // unlikely
		debug.AssertNoErr(err)
		nlog.Errorln("invalid obj attrs from neighbor:", err)
	}
	workFQN := lom.GenFQN(fs.WorkCT, fs.WorkfileRemote)

	poi := allocPOI()
	{
		poi.t = goi.t
		poi.lom = lom
		poi.config = config
		poi.r = resp.Body
		poi.owt = cmn.OwtRebalance
		poi.workFQN = workFQN
		poi.atime = lom.ObjAttrs().Atime
		poi.cksumToUse = cksumToUse
	}
	if poi.atime == 0 {
		poi.atime = time.Now().UnixNano()
	}
	ecode, erp := poi.putObject()
	freePOI(poi)
	if erp == nil {
		if cmn.Rom.V(5, cos.ModAIS) {
			nlog.Infoln(goi.t.String(), "gfn", goi.lom.String(), "<=", tsi.StringEx())
		}
		return true
	}
	nlog.Errorf("%s: gfn-GET failed to PUT locally: %v(%d)", goi.t, erp, ecode)
	return false
}

func (goi *getOI) txfini(validators *s3.Validators) (fqn string, ecode int, err error) {
	var (
		lmfh cos.LomReader
		hrng *htrange
		dpq  = goi.dpq
		lom  = goi.lom
	)
	// S3 preconditions: before range, and before opening
	if goi.hasS3Conds {
		if validators == nil {
			v := s3.GetValidators(lom)
			if s3ReadConds(goi.w, goi.req, lom, v) {
				return lom.FQN, 0, nil
			}
			validators = &v
		} else {
			validators.FillMissing(lom)
		}
	}

	// open
	if cmn.Rom.Features().IsSet(feat.LoadBalanceGET) && !goi.cold && !dpq.isGFN && !lom.IsChunked() {
		// [feat] best-effort GET load balancing across mirrored copies
		if lmfh, fqn = lom.OpenCopy(); lmfh == nil {
			fqn = lom.FQN
			lmfh, err = lom.Open()
		}
	} else {
		fqn = lom.FQN
		lmfh, err = lom.Open()
	}

	if err != nil {
		if cos.IsNotExist(err) {
			// NOTE: retry only once and only when ec-enabled - see goi.restoreFromAny()
			ecode = http.StatusNotFound
			goi.retry = lom.ECEnabled()
		} else {
			goi.t.FSHC(err, lom.Mountpath(), fqn)
			ecode = http.StatusInternalServerError
			err = cmn.NewErrFailedTo(goi.t, "goi-finalize", lom.Cname(), err, ecode)
		}
		return fqn, ecode, err
	}

	whdr := goi.w.Header()

	// transmit (range, arch, regular)
	switch {
	case goi.ranges.Range != "":
		debug.AssertFunc(func() bool { return !dpq.isArch() })
		rsize := lom.Lsize()
		if goi.ranges.Size > 0 {
			rsize = goi.ranges.Size
		}
		if hrng, ecode, err = goi.rngToHeader(whdr, rsize); err != nil {
			break
		}
		err = goi._txrng(fqn, lmfh, whdr, hrng, validators)
	case dpq.isArch():
		err = goi._txarch(fqn, lmfh, whdr)
	default:
		err = goi._txreg(fqn, lmfh, whdr, validators)
	}

	cos.Close(lmfh)
	return fqn, ecode, err
}

const (
	checksumRangeSizeThreshold = 4 * cos.MiB // see goi._txrng
)

func (goi *getOI) _txrng(fqn string, lmfh cos.LomReader, whdr http.Header, hrng *htrange, v *s3.Validators) (err error) {
	var (
		r     io.Reader
		sgl   *memsys.SGL
		cksum = goi.lom.Checksum()
		size  = hrng.Length
	)
	if goi._shouldCksumRange(hrng) {
		r, sgl, cksum, err = goi._doCksumRange(lmfh, hrng, size)
		if err != nil {
			return err
		}
		if sgl != nil {
			defer sgl.Free()
		}
	}

	// sendfile path
	if sgl == nil && lmfh != nil && goi.canSendfile(lmfh, size) {
		rocs, ok := lmfh.(io.Seeker)
		debug.Assert(ok)
		if _, err := rocs.Seek(hrng.Start, io.SeekStart); err != nil {
			if cos.IsIOError(err) {
				goi.isIOErr = true
			}
			return err
		}
		goi.setwhdr(whdr, cksum, size, v)
		goi.w.WriteHeader(http.StatusPartialContent)

		// note: must be LimitedReader (not SectionReader)
		return goi.sendfile(&io.LimitedReader{R: lmfh, N: size}, fqn, size, true /*committed*/)
	}

	// regular path
	if r == nil {
		// monolithic or chunked (the latter via seekTo)
		r, err = goi.lom.NewSectionReader(lmfh, hrng.Start, size)
		if err != nil {
			if err != io.EOF && cos.IsIOError(err) {
				goi.isIOErr = true
			}
			return err
		}
	}
	goi.setwhdr(whdr, cksum, size, v)
	goi.w.WriteHeader(http.StatusPartialContent)

	buf, slab := goi.t.gmm.AllocSize(_txsize(size))
	err = goi.transmit(r, buf, fqn, size, true /*committed*/)
	slab.Free(buf)

	return err
}

func (goi *getOI) _shouldCksumRange(hrng *htrange) bool {
	// S3 GetObject does not support or define "range checksum"
	if goi.dpq.isS3 || goi.lom.CksumType() == cos.ChecksumNone {
		return false
	}
	return goi.lom.CksumConf().EnableReadRange && (hrng.Start > 0 || hrng.Length < goi.lom.Lsize())
}

func (goi *getOI) _doCksumRange(lmfh cos.LomReader, hrng *htrange, size int64) (io.Reader, *memsys.SGL, *cos.Cksum, error) {
	var (
		r     io.Reader
		sgl   *memsys.SGL
		cksum *cos.Cksum
		start = hrng.Start
	)
	if !goi.lom.IsChunked() {
		ra, ok := lmfh.(io.ReaderAt)
		debug.Assertf(ok, "expecting ReaderAt, got (%T)", lmfh)

		r = io.NewSectionReader(ra, start, size)
		if size <= checksumRangeSizeThreshold {
			_, cksumH, err := cos.ChecksumReader(r, goi.lom.CksumType())
			if err != nil {
				if err != io.EOF {
					goi.isIOErr = true
				}
				return nil, nil, nil, err
			}
			cksum = &cksumH.Cksum

			// reset
			r = io.NewSectionReader(ra, start, size)
			return r, nil, cksum, nil
		}

		sgl = goi.t.gmm.NewSGL(size)
		_, cksumH, err := cos.CopyAndChecksum(sgl, r, nil, goi.lom.CksumType())
		if err != nil {
			sgl.Free()
			goi.isIOErr = true
			return nil, nil, nil, err
		}
		cksum = &cksumH.Cksum
		return sgl, sgl, cksum, nil
	}

	r, err := goi.lom.NewSectionReader(lmfh, start, size)
	if err != nil {
		goi.isIOErr = true
		return nil, nil, nil, err
	}

	sgl = goi.t.gmm.NewSGL(size)
	_, cksumH, err := cos.CopyAndChecksum(sgl, r, nil, goi.lom.CksumType())
	if err != nil {
		sgl.Free()
		goi.isIOErr = true
		return nil, nil, nil, err
	}

	cksum = &cksumH.Cksum
	return sgl, sgl, cksum, nil
}

// buffer sizing for range and arch reads (compare w/ txreg)
func _txsize(size int64) int64 {
	if size <= 0 {
		return memsys.PageSize
	}
	if size >= 256*cos.KiB {
		return memsys.MaxPageSlabSize
	}
	return min(size, memsys.DefaultBuf2Size)
}

// GET response header: warm, cold (both regular and streaming), and range reads
// (cksum: range checksum, or nil for the object's own)
func (goi *getOI) setwhdr(whdr http.Header, cksum *cos.Cksum, size int64, v *s3.Validators) {
	rsphdr := rsphdr{hdr: whdr, lom: goi.lom, cksum: cksum, size: size, s3: goi.dpq.isS3, ctype: true, v: v}
	rsphdr.set()

	// when applicable, retire the kTLS-armed connection _after_ this response
	ktlsRetire(goi.ktls, whdr, size)
}

// in particular, setup reader and writer and set headers
func (goi *getOI) _txreg(fqn string, lmfh cos.LomReader, whdr http.Header, v *s3.Validators) (err error) {
	// set response header
	size := goi.lom.Lsize()
	sendfile := goi.canSendfile(lmfh, size)
	goi.setwhdr(whdr, goi.lom.Checksum(), size, v)

	// stalled client vs. (rlock, open file, goroutine)
	// TODO: range, arch, cold-stream
	goi.initWdl()

	// Tx
	if sendfile {
		// NOTE: net.sendFile unwraps io.LimitedReader before the syscall,
		// so the wrap is free; ktlsConn.ReadFrom requires it (see ais/ktls)
		err = goi.sendfile(&io.LimitedReader{R: lmfh, N: size}, fqn, size, false /*committed*/)
	} else {
		buf, slab := goi.t.gmm.AllocSize(min(size, memsys.MaxPageSlabSize))
		err = goi.transmit(lmfh, buf, fqn, size, false /*committed*/)
		slab.Free(buf)
	}
	return err
}

// TODO: checksum
func (goi *getOI) _txarch(fqn string, lmfh cos.LomReader, whdr http.Header) error {
	var (
		dpq = goi.dpq
		lom = goi.lom
	)
	// read single
	if dpq.arch.path != "" {
		// Note: This will use the shard index fast path if available.
		csl, err := lom.NewArchpathReader(lmfh, dpq.arch.path, dpq.arch.mime)
		if err != nil {
			return err
		}
		// found
		var (
			size = csl.Size()
		)
		debug.Func(func() { debug.Assert(size >= 0, "negative archive entry size for", lom.Cname(), "/", dpq.arch.path) })
		// (compare w/ goi.setwhdr)
		whdr.Set(cos.HdrContentType, cos.ContentBinary)
		whdr.Set(cos.HdrContentLength, strconv.FormatInt(size, 10))

		// see also: goi.setwhdr()
		ktlsRetire(goi.ktls, whdr, size)

		buf, slab := goi.t.gmm.AllocSize(_txsize(size))
		err = goi.transmit(csl, buf, fqn, size, false /*committed*/)
		slab.Free(buf)
		csl.Close()
		return err
	}

	// multi match; writing & streaming tar =>(directly)=> response writer
	debug.Assert(dpq.arch.mmode != "")
	mime, err := archive.MimeFile(lmfh, goi.t.smm, dpq.arch.mime, lom.ObjName)
	if err != nil {
		return err
	}

	var ar archive.Reader
	ar, err = archive.NewReader(mime, lmfh, lom.Lsize())
	if err != nil {
		return fmt.Errorf("failed to open %s: %w", lom.Cname(), err)
	}

	// (compare w/ goi.setwhdr) - size is not known until ReadUntil completes
	// TODO: might be too conservative for .tar; might be not enough for .tgz et al. compressed
	ktlsRetire(goi.ktls, whdr, lom.Lsize())

	rcb := _newRcb(goi.w)
	whdr.Set(cos.HdrContentType, cos.ContentTar)
	err = ar.ReadUntil(rcb, dpq.arch.regx, dpq.arch.mmode)

	if err != nil {
		if goi.isClientGone(err) {
			goi.txerr = txerrClientGone
			return cmn.ErrGetTxBenign
		}
		if rcb.committed || cos.IsErrRetriableConn(err) {
			return cmn.ErrGetTxBenign
		}
		return cmn.NewErrFailedTo(goi.t, "extract files that match "+dpq._archstr()+" from", lom.Cname(), err)
	}
	if rcb.num == 0 {
		return cos.NewErrNotFound(goi.t, dpq._archstr()+" in "+lom.Cname())
	}
	if errC := rcb.fini(); errC != nil {
		if goi.isClientGone(errC) {
			goi.txerr = txerrClientGone
		}
		return cmn.ErrGetTxBenign // (ReadUntil succeeded and num > 0) => committed
	}

	return nil
}

func (goi *getOI) transmit(r io.Reader, buf []byte, fqn string, size int64, committed bool) error {
	written, err := goi._copyWdl(r, buf, size)
	if err != nil || written != size {
		if errTx := goi._txerr(err, fqn /*lbget*/, written, size, committed); errTx != nil {
			return errTx
		}
	}

	//
	// stats
	//
	goi.stats(written)
	return nil
}

// same rule as _sendfileWdl: up to one renewal size, the initial deadline alone enforces
// the minimum transfer rate - no wrapper, no renewal
func (goi *getOI) _copyWdl(r io.Reader, buf []byte, size int64) (int64, error) {
	renewSize := cmn.XferRenewSize(goi.wtout)
	if goi.wctrl == nil || (size >= 0 && size <= renewSize) {
		return cos.CopyBuffer(goi.w, r, buf)
	}
	w := &wdlWriter{w: goi.w, rc: goi.wctrl, tout: goi.wtout, renewSize: renewSize}
	return cos.CopyBuffer(w, r, buf)
}

//
// fast (sendfile) path
//

// `lr` must be io.LimitedReader over file -  ktlsConn.ReadFrom requires it
// and _sendfileWdl splits it (see below)
func (goi *getOI) sendfile(lr *io.LimitedReader, fqn string, size int64, committed bool) error {
	var (
		written int64
		err     error
	)
	if goi.wctrl != nil {
		written, err = goi._sendfileWdl(lr)
	} else {
		written, err = cos.CopySendfile(goi.w, lr)
	}
	if err != nil || written != size {
		if errTx := goi._txerr(err, fqn, written, size, committed); errTx != nil {
			return errTx
		}
	}
	goi.stats(written)
	return nil
}

// initial write deadline: one window (timeout.send_file_time; terminology: see cmn.XferRenewSize)
// - net/http clears the write deadline after each request (keep-alive safe)
// - deadline exceeded => txerrSlowClient: counted and logged in target.getObject, returned as cmn.ErrGetTxBenign (see _txerr)
func (goi *getOI) initWdl() {
	if cmn.Rom.Features().IsSet(feat.DisableGetDeadline) {
		return
	}
	tout := cmn.Rom.SendFile()
	if tout <= 0 {
		return
	}

	// *http.response implements it directly - no allocation;
	// otherwise, ResponseController to unwrap (compare w/ x-moss)
	wd, ok := goi.w.(wdeadliner)
	if !ok {
		wd = http.NewResponseController(goi.w)
	}
	if err := wd.SetWriteDeadline(time.Now().Add(tout)); err != nil {
		// proceed w/o deadline: http.ErrNotSupported (wrapped writer w/o Unwrap(), test recorder)
		// or connection already closed - the latter fails at the first write anyway
		return
	}
	goi.wctrl, goi.wtout = wd, tout
}

// sendfile one renewal size at a time, renewing the deadline in between
// (a single ReadFrom would otherwise be bound by one absolute deadline);
// relies on initWdl's initial deadline for small responses and the first renewal size
func (goi *getOI) _sendfileWdl(lr *io.LimitedReader) (written int64, err error) {
	renewSize := cmn.XferRenewSize(goi.wtout)
	if lr.N <= renewSize {
		return cos.CopySendfile(goi.w, lr) // initial deadline covers the entire response
	}
	for lr.N > 0 {
		remaining := lr.N
		lr.N = min(remaining, renewSize)
		var n int64
		n, err = cos.CopySendfile(goi.w, lr)
		written += n
		lr.N = remaining - n
		if err != nil || n == 0 {
			break
		}
		if lr.N > 0 {
			if err = goi.wctrl.SetWriteDeadline(time.Now().Add(goi.wtout)); err != nil {
				return written, err
			}
		}
	}
	return written, err
}

// source must be monolithic file-backed (see assert);
// on HTTPS, also decides kTLS offload for the connection - once (see ktlsConn.tryArm)
func (goi *getOI) canSendfile(lmfh cos.LomReader, size int64) bool {
	if goi.lom.IsChunked() {
		return false
	}
	debug.Func(func() {
		_, ok := lmfh.(*os.File)
		debug.Assertf(ok, "expecting file-backed, got %T", lmfh)
	})

	_, ok := goi.w.(io.ReaderFrom)
	if !ok {
		return false
	}
	if !cmn.Rom.UseHTTPS() {
		return true
	}
	return goi.ktls != nil && goi.ktls.tryArm(size)
}

func (goi *getOI) _txerr(err error, fqn string, written, size int64, committed bool) error {
	const act = "(transmit)"
	lom := goi.lom
	cname := lom.Cname()

	committed = committed || written > 0

	// enforce transmit size
	if err == nil {
		if written == size {
			return nil
		}
		// [corruption?]
		goi.isIOErr = true
		lom.UncacheDel()
		errTx := &errGetTxSevere{
			msg: fmt.Sprintf("%s %s: invalid size %d != %d", act, cname, written, size),
		}
		nlog.ErrorDepth(1, errTx)
		return errTx
	}

	// [failure to transmit] return cmn.ErrGetTxBenign
	switch {
	case goi.wctrl != nil && errors.Is(err, os.ErrDeadlineExceeded):
		// installed write deadline expired
		// - see net.Conn.SetDeadline
		// - must be matched first - and prior to the connection errors below
		goi.txerr = txerrSlowClient
		return cmn.ErrGetTxBenign // client not keeping up is not a server-side error
	case goi.isClientGone(err):
		goi.txerr = txerrClientGone
		fallthrough
	case cos.IsErrRetriableConn(err):
		if cmn.Rom.V(5, cos.ModAIS) {
			nlog.WarningDepth(1, act, cname, "err:", err)
		}
		return cmn.ErrGetTxBenign // interrupted response transmission
	case cmn.IsErrObjNought(err):
		lom.UncacheDel()
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.WarningDepth(1, act, cname, "err:", err)
		}
	default: // notwithstanding
		goi.t.FSHC(err, lom.Mountpath(), fqn)
		lom.UncacheDel()
		nlog.ErrorDepth(1, act, cname, "err:", err)
	}

	if committed {
		return cmn.ErrGetTxBenign
	}
	return err
}

// return true when the client canceled, closed, or reset the connection (or HTTP/2 stream)
// - check canceled request context only when err is not a local I/O error
func (goi *getOI) isClientGone(err error) bool {
	debug.Assert(err != nil)
	if cos.IsClientGone(err) {
		return true
	}
	if cos.IsIOError(err) {
		return false
	}
	return goi.req != nil && goi.req.Context().Err() != nil
}

// client reading below minimum transfer rate (see target.getObject)
func (goi *getOI) slowClient() error {
	return cmn.NewErrSlowReadingClient(os.ErrDeadlineExceeded, goi.wtout, cmn.XferRenewSize(goi.wtout))
}

func (goi *getOI) stats(written int64) {
	var (
		bck   = goi.lom.Bck()
		delta = mono.SinceNano(goi.ltime)
		vlabs = bvlabs(bck)
	)
	goi.t.statsT.IncWith(stats.GetCount, vlabs)
	goi.t.statsT.AddWith(
		cos.NamedVal64{Name: stats.GetSize, Value: written, VarLabs: vlabs},
		cos.NamedVal64{Name: stats.GetThroughput, Value: written, VarLabs: vlabs}, // vis-à-vis user (as written m.b. range)
		cos.NamedVal64{Name: stats.GetLatency, Value: delta, VarLabs: vlabs},      // see also: per-backend *LatencyTotal below
		cos.NamedVal64{Name: stats.GetLatencyTotal, Value: delta, VarLabs: vlabs}, // ditto
	)

	if !goi.rget {
		debug.Assert(!goi.verchanged)
		return
	}

	// always provide non-empty vlabs for backend stats
	cname := bck.Cname("")
	if vlabs[stats.VlabBucket] == "" { // i.e. stats.EmptyBckVlabs
		vlabs = map[string]string{stats.VlabBucket: cname}
	}
	backend := goi.t.Backend(bck)
	goi.t.rgetstats(backend, cname, "" /*xkind*/, written, delta)

	if !goi.verchanged {
		return
	}

	goi.t.statsT.IncWith(stats.VerChangeCount, vlabs)
	goi.t.statsT.AddWith(
		cos.NamedVal64{Name: stats.VerChangeSize, Value: goi.lom.Lsize(), VarLabs: vlabs},
	)

	goi.t.statsT.IncWith(backend.MetricName(stats.VerChangeCount), vlabs)
	goi.t.statsT.AddWith(
		cos.NamedVal64{Name: backend.MetricName(stats.VerChangeSize), Value: goi.lom.Lsize(), VarLabs: vlabs},
	)
}

// - parse and validate user specified read range (goi.ranges)
// - set response header accordingly
func (goi *getOI) rngToHeader(resphdr http.Header, size int64) (hrng *htrange, ecode int, err error) {
	var ranges []htrange
	ranges, err = parseMultiRange(goi.ranges.Range, size)
	if err != nil {
		if cos.IsErrRangeNotSatisfiable(err) {
			// https://datatracker.ietf.org/doc/html/rfc7233#section-4.2
			resphdr.Set(cos.HdrContentRange, fmt.Sprintf("%s*/%d", cos.HdrContentRangeValPrefix, size))
		}
		ecode = http.StatusRequestedRangeNotSatisfiable
		return
	}
	if len(ranges) == 0 {
		return
	}
	if len(ranges) > 1 {
		err = cmn.NewErrUnsupp("multi-range read", goi.lom.Cname())
		ecode = http.StatusRequestedRangeNotSatisfiable
		return
	}
	if goi.dpq.arch.path != "" {
		err = cmn.NewErrUnsupp("range-read archived file", goi.dpq.arch.path)
		ecode = http.StatusRequestedRangeNotSatisfiable
		return
	}

	// set response header
	hrng = &ranges[0]
	resphdr.Set(cos.HdrAcceptRanges, "bytes")
	resphdr.Set(cos.HdrContentRange, hrng.contentRange(size))
	return
}

//
// errGetTx* (benign and severe)
//

type (
	errGetTxSevere struct {
		msg string
	}
)

func (e *errGetTxSevere) Error() string { return e.msg }

func isErrGetTxSevere(err error) bool {
	_, ok := err.(*errGetTxSevere)
	return ok
}

func newErrGetTxSevere(err error, lom *core.LOM, tag string) error {
	return &errGetTxSevere{fmt.Sprintf("failed to finalize GET response: %s %s [%v]", tag, lom.Cname(), err)}
}

//
// APPEND a file or multiple files:
// - as a new object, if doesn't exist
// - to an existing object, if exists
//

func (a *apndOI) do(r *http.Request) (packedHdl string, ecode int, err error) {
	var (
		cksumValue    = r.Header.Get(apc.HdrObjCksumVal)
		cksumType     = r.Header.Get(apc.HdrObjCksumType)
		contentLength = r.Header.Get(cos.HdrContentLength)
	)
	if contentLength != "" {
		if size, ers := strconv.ParseInt(contentLength, 10, 64); ers == nil {
			a.size = size
		}
	}
	if cksumValue != "" {
		cksumType = strings.ToLower(cksumType)
		a.cksum = cos.NewCksum(cksumType, cksumValue)
		if err := a.cksum.Validate(); err != nil {
			return "", 0, err
		}
	}

	switch a.op {
	case apc.AppendOp:
		buf, slab := a.t.gmm.Alloc()
		packedHdl, err = a.apnd(buf)
		slab.Free(buf)
	case apc.FlushOp:
		ecode, err = a.flush()
	default:
		err = fmt.Errorf("invalid operation %q (expecting either %q or %q) - check %q query",
			a.op, apc.AppendOp, apc.FlushOp, apc.QparamAppendType)
	}

	return packedHdl, ecode, err
}

func (a *apndOI) apnd(buf []byte) (packedHdl string, err error) {
	var (
		fh      cos.LomWriter
		workFQN = a.hdl.workFQN
	)
	if workFQN == "" {
		a.hdl.tie = cos.GenTie()
		workFQN = a.lom.GenFQN(fs.WorkCT, fs.WorkfileAppend, a.hdl.tie)
		a.lom.Lock(false)
		if a.lom.Load(false /*cache it*/, false /*locked*/) == nil {
			var reader cos.LomReader
			if reader, err = a.lom.Open(); err == nil {
				_, a.hdl.partialCksum, err = cos.CopyReader(reader, workFQN, buf, a.lom.CksumType())
				cos.Close(reader)
			}
			a.lom.Unlock(false)
			if err != nil {
				return "", err
			}
			fh, err = a.lom.AppendWork(workFQN)
		} else {
			a.lom.Unlock(false)
			a.hdl.partialCksum = cos.NewCksumHash(a.lom.CksumType())
			fh, err = a.lom.CreateWork(workFQN)
		}
	} else {
		fh, err = a.lom.AppendWork(workFQN)
		debug.Assert(a.hdl.partialCksum != nil)
	}
	if err != nil { // failed to open or create
		return "", err
	}

	w := cos.NewWriterMulti(fh, a.hdl.partialCksum.H)
	_, err = cos.CopyBuffer(w, a.r, buf)
	cos.Close(fh)
	if err != nil {
		return "", err
	}

	packedHdl = a.pack()

	// stats (TODO: add `stats.FlushCount` for symmetry)
	lat := time.Now().UnixNano() - a.started
	vlabs := map[string]string{stats.VlabBucket: a.lom.Bck().Cname("")}
	a.t.statsT.IncWith(stats.AppendCount, vlabs)
	a.t.statsT.AddWith(
		cos.NamedVal64{Name: stats.AppendLatency, Value: lat, VarLabs: vlabs},
	)
	if cmn.Rom.V(4, cos.ModAIS) {
		nlog.Infoln("APPEND", a.lom.String(), time.Duration(lat))
	}
	return packedHdl, nil
}

func (a *apndOI) flush() (int, error) {
	if a.hdl.workFQN == "" {
		return 0, fmt.Errorf("failed to finalize append-file operation: empty source in the %+v handle", a.hdl)
	}
	// finalize checksum
	debug.Assert(a.hdl.partialCksum != nil)
	a.hdl.partialCksum.Finalize()
	partialCksum := a.hdl.partialCksum.Clone()
	if !cos.NoneC(a.cksum) && !partialCksum.Equal(a.cksum) {
		return http.StatusInternalServerError, cos.NewErrDataCksum(partialCksum, a.cksum)
	}

	params := core.PromoteParams{
		Bck:    a.lom.Bck(),
		Cksum:  partialCksum,
		Config: a.config,
		PromoteArgs: apc.PromoteArgs{
			SrcFQN:       a.hdl.workFQN,
			ObjName:      a.lom.ObjName,
			OverwriteDst: true,
			DeleteSrc:    true, // NOTE: always overwrite and remove
		},
		SrcMustExist: true,
	}
	return a.t.Promote(&params)
}

func (a *apndOI) parse(packedHdl string) error {
	if packedHdl == "" {
		return nil
	}
	items, err := preParse(packedHdl)
	if err != nil {
		return err
	}
	if items[0] != a.t.SID() {
		return fmt.Errorf("invalid APPEND handle: %q is not %s", items[0], a.t.SID())
	}
	if !cos.ValidTie(items[1]) {
		return fmt.Errorf("invalid APPEND handle: bad work tie-breaker %q", items[1])
	}
	if err := cos.ValidateCksumType(items[2]); err != nil {
		return fmt.Errorf("invalid APPEND handle: %w", err)
	}
	buf, err := base64.StdEncoding.DecodeString(items[3])
	if err != nil {
		return fmt.Errorf("invalid APPEND handle: %w", err)
	}
	partialCksum := cos.NewCksumHash(items[2])
	unmarshaler, ok := partialCksum.H.(encoding.BinaryUnmarshaler)
	if !ok {
		return fmt.Errorf("invalid APPEND handle: cannot resume %q", items[2])
	}
	if err := unmarshaler.UnmarshalBinary(buf); err != nil {
		return fmt.Errorf("invalid APPEND handle: %w", err)
	}

	a.hdl.partialCksum = partialCksum
	a.hdl.nodeID = items[0]
	a.hdl.tie = items[1]
	a.hdl.workFQN = a.lom.GenFQN(fs.WorkCT, fs.WorkfileAppend, a.hdl.tie)
	return nil
}

func (a *apndOI) pack() string {
	buf, err := a.hdl.partialCksum.H.(encoding.BinaryMarshaler).MarshalBinary()
	debug.AssertNoErr(err)
	cksumTy := a.hdl.partialCksum.Type()
	cksumBinary := base64.StdEncoding.EncodeToString(buf)
	return a.t.SID() + appendHandleSepa + a.hdl.tie + appendHandleSepa + cksumTy +
		appendHandleSepa + cksumBinary
}

//
// COPY (object | reader)
//

// error context for copy/transform (TCB, TCO) destination name validation
const badTcRequest = "bad copy/transform request"

// main method
func (coi *coi) do(t *target, dm *bundle.DM, lom *core.LOM) (res xs.CoiRes) {
	// destination is concatenated onto a mountpath (reject traversal)
	if err := cos.ValidateOname(coi.ObjnameTo); err != nil {
		return xs.CoiRes{Err: fmt.Errorf("%s: %w", badTcRequest, err)}
	}
	if coi.ETLArgs == nil {
		coi.ETLArgs = &core.ETLArgs{}
	}

	if coi.DryRun {
		return coi._dryRun(lom, coi.ObjnameTo, coi.ETLArgs)
	}

	// (no-op transform) and (remote source) => same flow as actual transform but with default reader
	if coi.GetROC == nil && lom.Bck().IsRemote() {
		coi.GetROC = core.GetDefaultROC
	}

	// 1: dst location
	bckTo := coi.BckTo
	if bckTo.Props == nil {
		b := *coi.BckTo
		_ = b.InitFast(t.owner.bmd) // (not in BMD => no override => default placement)
		if b.Props != nil {
			bckTo = &b
		}
	}
	smap := t.owner.smap.Get()
	uname := bckTo.MakeUname(coi.ObjnameTo)
	tsi, err := smap.HrwObjHash2T(bckTo, onexxh.Checksum64S(uname, cos.MLCG32))
	if err != nil {
		return xs.CoiRes{Err: err}
	}

	// use escaped URL to simplify parsing on the ETL side)
	daddr, err := url.Parse(cos.JoinPath(tsi.URL(cmn.NetIntraData), url.PathEscape(cos.UnsafeS(uname))))
	if err != nil {
		return xs.CoiRes{Err: err}
	}
	if coi.Xact != nil {
		// include xid and owt for statistics on direct put
		q := daddr.Query()
		q.Set(apc.QparamUUID, coi.Xact.ID())
		q.Set(apc.QparamOWT, coi.OWT.ToS())
		daddr.RawQuery = q.Encode()
	}

	if tsi.ID() != t.SID() {
		if coi.ETLArgs.Pipeline == nil {
			coi.ETLArgs.Pipeline = make(apc.ETLPipeline, 0, 1)
		}
		coi.ETLArgs.Pipeline.Join(daddr.String()) // attach direct put destination target to the pipeline
		var r cos.ReadOpenCloser
		if coi.PutWOC != nil {
			_, ecode, err := coi.PutWOC(lom, coi.LatestVer, coi.Sync, nil, coi.ETLArgs)
			return xs.CoiRes{Err: err, Ecode: ecode}
		} else if coi.GetROC != nil {
			resp := coi.GetROC(lom, coi.LatestVer, coi.Sync, coi.ETLArgs)
			// skip t2t send if encounter error during GetROC, (etl direct put will return ErrSkip in this case)
			if resp.Err != nil {
				res = xs.CoiRes{Err: resp.Err, Ecode: resp.Ecode}
				if resp.Err == cmn.ErrSkip {
					res.Lsize = resp.OAH.Lsize() // size reported by the ETL
				}
				return res
			}
			coi.OAH = resp.OAH
			r = resp.R
		}
		return coi.send(t, dm, lom, r, tsi) // lom is the source of reader if no reader specified
	}

	// dst is this target
	// 2, 3: with transformation and without
	dst := core.AllocLOM(coi.ObjnameTo)
	defer core.FreeLOM(dst)

	if err := dst.InitBck(coi.BckTo); err != nil {
		return xs.CoiRes{Err: err}
	}
	nop, err := coi.isNOP(lom, dst, dm)
	switch {
	case err != nil && coi.Xact != nil && cmn.IsErrBucketLevel(err):
		return xs.CoiRes{Err: err}
	case nop:
		if cmn.Rom.V(5, cos.ModAIS) {
			nlog.Infoln("copying", lom.String(), "=>", dst.String(), "is a no-op: destination exists and is identical")
		}
	case coi.PutWOC != nil || coi.GetROC != nil:
		if coi.PutWOC != nil {
			res = coi._writer(t, lom, dst, coi.ETLArgs)
		} else {
			res = coi._reader(t, dm, lom, dst, coi.ETLArgs)
		}
		// preserve bucket errors for the caller
		if res.Ecode == http.StatusNotFound && res.Err != nil && !cos.IsNotExist(res.Err) && !cmn.IsErrBucketLevel(res.Err) {
			res.Err = cos.NewErrNotFound(t, res.Err.Error())
		}
	case lom.FQN == dst.FQN:
		if cmn.Rom.V(5, cos.ModAIS) {
			nlog.Infoln("copying", lom.String(), "=>", dst.String(), "is a no-op (resilvering with a single mountpath?)")
		}
	default:
		// fast path: destination is _this_ target
		// (note coi.send(=> another target) above)
		lcopy := lom.Uname() == dst.Uname() // n-way copy
		res = coi._regular(t, lom, dst, lcopy)
	}

	return res
}

func (coi *coi) isNOP(lom, dst *core.LOM, dm *bundle.DM) (bool, error) {
	if coi.LatestVer || coi.Sync {
		return false, nil
	}
	owt := coi.OWT
	if dm != nil {
		owt = dm.OWT()
	}
	if owt != cmn.OwtCopy {
		return false, nil
	}
	lom.Lock(false)
	err := lom.Load(true, true /*locked*/)
	lom.Unlock(false)
	if err != nil {
		return false, err
	}
	dst.Lock(false)
	err = dst.Load(true, true /*locked*/)
	dst.Unlock(false)
	if err != nil {
		return false, err
	}
	if lom.CheckEq(dst) != nil {
		return false, nil
	}
	res := dst.CheckRemoteMD(false /*locked*/, false, nil /*origReq*/)
	return res.Eq, res.Err
}

func (coi *coi) _dryRun(lom *core.LOM, objnameTo string, args *core.ETLArgs) (res xs.CoiRes) {
	if coi.GetROC == nil {
		uname := coi.BckTo.MakeUname(objnameTo)
		if lom.Uname() != cos.UnsafeS(uname) {
			res.Lsize = lom.Lsize(true)
		}
		return res
	}

	resp := coi.GetROC(lom, false /*latestVer*/, false /*sync*/, args)
	if resp.Err != nil {
		return xs.CoiRes{Err: resp.Err}
	}
	// discard the reader and be done
	size, err := io.Copy(io.Discard, resp.R)
	cmn.CloseRemote(resp.R, lom, 4, cos.ModAIS)
	return xs.CoiRes{Lsize: size, Err: err}
}

func (coi *coi) _writer(t *target, lom, dst *core.LOM, args *core.ETLArgs) (res xs.CoiRes) {
	workFQN := dst.GenFQN(fs.WorkCT, fs.WorkfileTransform)
	lomWriter, err := dst.CreateWork(workFQN) // closed in the `coi.PutWOC` call
	if err != nil {
		return xs.CoiRes{Err: err}
	}
	size, ecode, err := coi.PutWOC(lom, coi.LatestVer, coi.Sync, lomWriter, args)
	if err != nil {
		cos.RemoveFile(workFQN)
		return xs.CoiRes{Err: err, Ecode: ecode}
	}

	// finalize
	dst.SetSize(size)
	ecode, err = t.FinalizeObj(dst, workFQN, coi.Xact, coi.OWT, true /*rm work*/)
	if err != nil {
		return xs.CoiRes{Err: err, Ecode: ecode}
	}
	res.Lsize = size
	return res
}

// PUT lom => dst
// NOTE: no assumpions are being made on whether the source lom is present in cluster.
// (can be a "pure" metadata of a (non-existing) Cloud object; accordingly, GetROC must
// be able to handle cold get, warm get, etc.)
//
// If destination bucket is remote:
// - create a local replica of the object on one of the targets, and
// - putRemote (with one exception below)
//
// An option for _not_ storing the object _in_ the cluster would be a _feature_ that can be
// further debated.
func (coi *coi) _reader(t *target, dm *bundle.DM, lom, dst *core.LOM, args *core.ETLArgs) (res xs.CoiRes) {
	debug.Assertf(coi.GetROC != nil, "coi.GetROC is nil in _reader, object name: %s", coi.ObjnameTo)
	resp := coi.GetROC(lom, coi.LatestVer, coi.Sync, args)
	if resp.Err != nil {
		return xs.CoiRes{Ecode: resp.Ecode, Err: resp.Err}
	}
	poi := allocPOI()
	defer freePOI(poi)
	{
		poi.t = t
		poi.lom = dst
		poi.config = coi.Config
		poi.r = resp.R // transfer ownership
		poi.size = resp.OAH.Lsize()
		poi.xctn = coi.Xact // on behalf of
		poi.workFQN = dst.GenFQN(fs.WorkCT, "copy-dp")
		poi.atime = resp.OAH.AtimeUnix()
		poi.cksumToUse = resp.OAH.Checksum()

		poi.owt = coi.OWT
		if dm != nil {
			poi.owt = dm.OWT() // (precedence; cmn.OwtCopy, cmn.OwtTransform - what else?)
		}
	}
	if poi.owt == cmn.OwtCopy {
		// preserve src metadata when copying (vs. transforming)
		dst.CopyVersion(lom)
		custom := maps.Clone(lom.GetCustomMD()) // (source is rlocked via GetROC)
		delete(custom, cmn.OrigFntl)
		dst.SetCustomMD(custom)
	}

	ecode, err := poi.putObject()
	if err != nil {
		return xs.CoiRes{Ecode: ecode, Err: err}
	}
	res.Lsize = poi.lom.Lsize()

	return res
}

func (coi *coi) _regular(t *target, lom, dst *core.LOM, lcopy bool) (res xs.CoiRes) {
	lom.Lock(lcopy)
	if err := lom.Load(false /*cache it*/, true /*locked*/); err != nil {
		lom.Unlock(lcopy)
		if !cos.IsNotExist(err) {
			err = cmn.NewErrFailedTo(t, "coi-load", lom.Cname(), err)
		}
		return xs.CoiRes{Err: err}
	}

	// prevent same-uname deadlock and avoid rechunking an already-chunked source
	if !lcopy && !lom.IsChunked() {
		if chunkSize := dst.Bprops().Chunks.ChunkSizeFor(lom.Lsize()); chunkSize > 0 {
			lom.Unlock(lcopy) // _chunk acquires its own read lock via GetROC
			return coi._chunk(t, lom, dst, chunkSize)
		}
	}

	defer lom.Unlock(lcopy)

	// w-lock the destination unless already locked (above)
	if !lcopy {
		dst.Lock(true)
		defer dst.Unlock(true)
		if err := dst.Load(false /*cache it*/, true /*locked*/); err == nil {
			if lom.EqCksum(dst.Checksum()) {
				return xs.CoiRes{}
			}
		} else if cmn.IsErrBucketNought(err) {
			return xs.CoiRes{Err: err}
		}
	}

	// TODO: add a metric to count and size local copying
	if res.Err = lom.CopyTo(dst, coi.Buf); res.Err == nil {
		res.Lsize = lom.Lsize()
		if coi.Finalize {
			t.putMirror(dst)
		}
	}
	return res
}

func (coi *coi) _chunk(t *target, lom, dst *core.LOM, dstChunkSize int64) (res xs.CoiRes) {
	resp := lom.GetROC(coi.LatestVer, coi.Sync)
	if resp.Err != nil {
		return xs.CoiRes{Ecode: resp.Ecode, Err: resp.Err}
	}
	// preserve source version and custom metadata - same as lom.CopyTo in _regular
	// (CopyAttrs replaces custom MD key by key - dst must not alias the source's map;
	// size and atime get overwritten upon completion)
	dst.CopyAttrs(lom, true /*skip checksum: computed upon completion*/)

	poi := allocPOI()
	defer freePOI(poi)
	{
		poi.t = t
		poi.lom = dst
		poi.r = resp.R // transfer ownership
		poi.size = lom.Lsize()
		poi.cksumToUse = resp.OAH.Checksum()
		poi.xctn = coi.Xact // on behalf of
		poi.owt = coi.OWT
		poi.config = coi.Config
	}
	ecode, err := poi.chunk(dstChunkSize)
	if err != nil {
		return xs.CoiRes{Ecode: ecode, Err: err}
	}
	res.Lsize = poi.lom.Lsize()

	return res
}

// send object => designated target
// * source is a LOM or a reader (that may be reading from remote)
// * one of the two equivalent transmission mechanisms: PUT or transport Send
func (coi *coi) send(t *target, dm *bundle.DM, lom *core.LOM, reader cos.ReadOpenCloser, tsi *meta.Snode) (res xs.CoiRes) {
	debug.Assert(coi.OWT > 0)
	sargs := allocSnda()
	{
		sargs.objNameTo = coi.ObjnameTo
		sargs.bckTo = coi.BckTo
		sargs.reader = reader
		sargs.objAttrs = coi.OAH
		sargs.tsi = tsi
		sargs.dm = dm

		sargs.owt = coi.OWT
		if dm != nil {
			sargs.owt = dm.OWT() // (precedence; cmn.OwtCopy, cmn.OwtTransform - what else?)
		}
	}

	res = coi._send(t, lom, sargs)
	freeSnda(sargs)
	return res
}

func (coi *coi) _send(t *target, lom *core.LOM, sargs *sendArgs) (res xs.CoiRes) {
	if sargs.dm != nil {
		// clone the `lom` to use it in the async operation (free it via `_sendObjDM` callback)
		lom = lom.Clone()
	}

	if sargs.reader == nil {
		// migrate/replicate in-cluster lom
		lom.Lock(false)
		if err := lom.Load(false /*cache it*/, true /*locked*/); err != nil {
			lom.Unlock(false)
			return xs.CoiRes{Err: err}
		}
		reader, err := lom.NewDeferROC(true /*loaded*/)
		if err != nil {
			return xs.CoiRes{Err: err}
		}
		res.Lsize = lom.Lsize()
		sargs.reader, sargs.objAttrs = reader, lom
	}

	// do
	if sargs.dm != nil {
		res.Err = coi._dm(lom /*for attrs*/, sargs)
	} else {
		res.Err = coi.put(t, sargs)
	}
	return res
}

// use data mover to transmit objects to other targets
// (compare with coi.put())
func (*coi) _dm(lom *core.LOM, sargs *sendArgs) error {
	debug.AssertFunc(func() bool { return sargs.dm.OWT() == sargs.owt })
	o := transport.AllocSend()
	hdr, oa := &o.Hdr, sargs.objAttrs
	{
		hdr.Bck.Copy(sargs.bckTo.Bucket())
		hdr.ObjName = sargs.objNameTo
		hdr.ObjAttrs.CopyFrom(oa, false /*skip cksum*/)
	}
	o.SentCB = func(_ *transport.ObjHdr, _ io.ReadCloser, _ any, _ error) {
		core.FreeLOM(lom)
	}
	return sargs.dm.Send(o, sargs.reader, sargs.tsi)
}

// PUT(lom) => destination target (compare with coi.dm())
// always closes params.Reader, either explicitly or via Do()
func (coi *coi) put(t *target, sargs *sendArgs) error {
	var (
		hdr   = make(http.Header, 8)
		query = sargs.bckTo.NewQuery()
		size  = sargs.objAttrs.Lsize(true)
	)
	cmn.ToHeader(sargs.objAttrs, hdr, sargs.objAttrs.Checksum()) // (Content-Length: see req.ContentLength below)
	hdr.Set(cos.HdrContentType, cos.ContentBinary)

	query.Set(apc.QparamOWT, sargs.owt.ToS())
	if coi.Xact != nil {
		query.Set(apc.QparamUUID, coi.Xact.ID())
	}
	reqArgs := cmn.HreqArgs{
		Method: http.MethodPut,
		Base:   sargs.tsi.URL(cmn.NetIntraData),
		Path:   apc.URLPathObjects.Join(sargs.bckTo.Name, sargs.objNameTo),
		Query:  query,
		Header: hdr,
		BodyR:  sargs.reader,
	}
	req, _, cancel, errN := reqArgs.ReqWith(coi.Config.Timeout.SendFile.D())
	if errN != nil {
		cmn.CloseRemote(sargs.reader, sargs.objNameTo, 4, cos.ModAIS)
		return fmt.Errorf("unexpected failure to create request, err: %w", errN)
	}
	// HreqArgs cannot infer BodyR length; propagate it explicitly for correct
	// HTTP framing and size-dependent handling by the destination PUT.
	req.ContentLength = size

	// intra-cluster call on the public handler: consistent policy involves:
	// - setting respective system headers
	// - possibly, signing the request
	debug.Assert(sargs.tsi != nil)
	t.setIntraHdrs(req)

	resp, err := g.client.data.Do(req)
	if err != nil {
		err = cmn.NewErrFailedTo(t, "coi.put "+sargs.bckTo.Cname(sargs.objNameTo), sargs.tsi, err)
	} else {
		err = cmn.CheckResp(resp, req.Method, req.URL.Path)
		if herr := cmn.AsErrHTTP(err); herr != nil {
			herr.Message += " (" + t.String() + ": coi.put " + sargs.bckTo.Cname(sargs.objNameTo) + " " + sargs.tsi.String() + ")"
		}
		cos.DrainReader(resp.Body)
		resp.Body.Close()
	}

	cmn.HreqFree(req)
	cancel()
	return err
}

//
// PUT a new shard _or_ APPEND to an existing one (w/ read/write/list via cmn/archive)
//

// TODO -- FIXME: add support for chunks (lom.Open below)
func (a *putA2I) do() (int, error) {
	if a.filename == "" {
		return 0, errors.New("archive path is not defined")
	}
	// standard library does not support appending to tgz, zip, and such;
	// for TAR there is an optimizing workaround not requiring a full copy
	if a.mime == archive.ExtTar && !a.put /*append*/ && !a.lom.IsChunked() {
		var (
			err       error
			fh        *os.File
			offset    int64
			size      int64
			tarFormat tar.Format
			workFQN   = a.lom.GenFQN(fs.WorkCT, fs.WorkfileAppendToArch)
		)
		if err = a.lom.RenameMainTo(workFQN); err != nil {
			return http.StatusInternalServerError, err
		}
		fh, tarFormat, offset, err = archive.OpenTarForAppend(a.lom.Cname(), workFQN)
		if err != nil {
			if errV := a.lom.RenameToMain(workFQN); errV != nil {
				return http.StatusInternalServerError, errV
			}
			if err == archive.ErrTarIsEmpty {
				a.put = true
				goto cpap
			}
			return http.StatusInternalServerError, err
		}
		// do - fast
		if size, err = a.fast(fh, tarFormat, offset); err == nil {
			// TODO: checksum NIY
			if err = a.finalize(size, cos.NoneCksum, workFQN); err == nil {
				return http.StatusInternalServerError, nil // ok
			}
		} else if errV := a.lom.RenameToMain(workFQN); errV != nil {
			nlog.Errorf(fmtNested, a.t, err, "append and rename back", workFQN, errV)
		}
		return http.StatusInternalServerError, err
	}

cpap: // copy + append
	var (
		err, erc error
		wfh      *os.File
		lmfh     cos.LomReader
		workFQN  string
		cksum    cos.CksumHashSize
		aw       archive.Writer
	)
	workFQN = a.lom.GenFQN(fs.WorkCT, fs.WorkfileAppendToArch)
	wfh, err = os.OpenFile(workFQN, os.O_CREATE|os.O_WRONLY, cos.PermRWR)
	if err != nil {
		return http.StatusInternalServerError, err
	}
	// currently, arch writers only use size and time but it may change
	oah := cos.SimpleOAH{Size: a.size, Atime: a.started}
	if a.put {
		// when append becomes PUT (TODO: checksum type)
		cksum.Init(cos.ChecksumCesXxh)
		aw = archive.NewWriter(a.mime, wfh, &cksum, nil /*opts*/)
		err = aw.Write(a.filename, oah, a.r)
		erc = aw.Fini()
	} else {
		// copy + append
		lmfh, err = a.lom.Open()
		if err != nil {
			cos.Close(wfh)
			return http.StatusNotFound, err
		}
		cksum.Init(a.lom.CksumType())
		aw = archive.NewWriter(a.mime, wfh, &cksum, nil)
		err = aw.Copy(lmfh, a.lom.Lsize())
		if err == nil {
			err = aw.Write(a.filename, oah, a.r)
		}
		erc = aw.Fini() // in that order
		cos.Close(lmfh)
	}

	// finalize
	cos.Close(wfh)
	if err == nil {
		err = erc
	}
	if err == nil {
		cksum.Finalize()
		err = a.finalize(cksum.Size, cksum.Clone(), workFQN)
	} else {
		cos.RemoveFile(workFQN)
	}
	return a.reterr(err)
}

// TAR only - fast & direct
func (a *putA2I) fast(rwfh *os.File, tarFormat tar.Format, offset int64) (size int64, err error) {
	var (
		buf, slab = a.t.gmm.AllocSize(a.size)
		tw        = tar.NewWriter(rwfh)
		hdr       = tar.Header{
			Typeflag: tar.TypeReg,
			Name:     a.filename,
			Size:     a.size,
			ModTime:  time.Unix(0, a.started),
			Mode:     int64(cos.PermRWRR),
			Format:   tarFormat,
		}
	)
	tw.WriteHeader(&hdr)
	_, err = io.CopyBuffer(tw, a.r, buf) // append
	cos.Close(tw)
	if err == nil {
		size, err = rwfh.Seek(0, io.SeekCurrent)
		debug.Assert(err != nil || size > offset, size, " vs ", offset)
	}
	slab.Free(buf)
	cos.Close(rwfh)
	return
}

func (*putA2I) reterr(err error) (int, error) {
	if err == nil {
		return 0, nil
	}
	ecode := cos.Ternary(cmn.IsErrCapExceeded(err), http.StatusInsufficientStorage, http.StatusInternalServerError)
	return ecode, err
}

func (a *putA2I) finalize(size int64, cksum *cos.Cksum, fqn string) error {
	debug.Func(func() {
		finfo, err := os.Stat(fqn)
		debug.AssertNoErr(err)
		debug.Assertf(finfo.Size() == size, "%d != %d", finfo.Size(), size)
	})
	// done
	if err := a.lom.RenameFinalize(fqn); err != nil {
		return err
	}
	a.lom.SetSize(size)
	a.lom.SetCksum(cksum)
	a.lom.SetAtimeUnix(a.started)
	if err := a.lom.Persist(); err != nil {
		return err
	}
	if a.lom.ECEnabled() {
		if err := ec.ECM.EncodeObject(a.lom, nil); err != nil && err != ec.ErrorECDisabled {
			return err
		}
	}
	a.t.putMirror(a.lom)
	return nil
}

//
// put mirror (main)
//

func (t *target) putMirror(lom *core.LOM) {
	mconfig := lom.MirrorConf()
	if !mconfig.Enabled {
		return
	}
	if mpathCnt := fs.NumAvail(); mpathCnt < int(mconfig.Copies) {
		// removed: inc stats.ErrPutMirrorCount
		nanotim := mono.NanoTime()
		if nanotim&0x7 == 7 {
			if mpathCnt == 0 {
				nlog.Errorf("%s: %v", t, cmn.ErrNoMountpaths)
			} else {
				nlog.Errorf(fmtErrInsuffMpaths2, t, mpathCnt, lom, mconfig.Copies)
			}
		}
		return
	}
	rns := xreg.RenewPutMirror(lom)
	if rns.Err != nil {
		nlog.Errorf("%s: %s %v", t, lom, rns.Err)
		debug.AssertNoErr(rns.Err)
		return
	}
	xctn := rns.Entry.Get()
	xputlrep := xctn.(*mirror.XactPut)
	xputlrep.Repl(lom)
}

//
// uplock
//

const uplockWarn = "conflict getting remote"

func newUplock(c *cmn.Config, ltime int64) (u *_uplock) {
	u = &_uplock{sleep: cmn.ColdGetConflictMin}

	// jitter
	j := (ltime & 0x7) - 3
	jitter := time.Millisecond * time.Duration(j<<1)
	u.sleep += jitter

	u.timeout = cos.NonZero(c.Timeout.ColdGetConflict.D(), cmn.ColdGetConflictDflt)
	return u
}

func (u *_uplock) do(lom *core.LOM) error {
	if u.elapsed > u.timeout {
		err := cmn.NewErrBusy("node", core.T.String(), uplockWarn+" '"+lom.Cname()+"'")
		nlog.ErrorDepth(1, err)
		return err
	}

	lom.Unlock(false)
	time.Sleep(u.sleep)
	lom.Lock(false) // all over again: try load and check all respective conditions

	u.elapsed += u.sleep
	if u.sleep < u.timeout>>1 {
		u.sleep += u.sleep >> 1
	}
	return nil
}

// TODO:
// - CopyBuffer
// - currently, only tar - add message pack (what else?)
// - Call(..., *tar.Header) to avoid typecast

type rcbCtx struct {
	w         io.Writer
	tw        *tar.Writer
	num       int
	committed bool
}

var _ archive.ArchRCB = (*rcbCtx)(nil)

func _newRcb(w io.Writer) (c *rcbCtx) {
	c = &rcbCtx{w: w}
	return c
}

func (c *rcbCtx) Call(_ string, reader cos.ReadCloseSizer, hdr any) (_ bool /*stop*/, err error) {
	if c.tw == nil {
		debug.Assert(c.num == 0)
		c.tw = tar.NewWriter(c.w)
	}
	c.num++
	tarHdr, ok := hdr.(*tar.Header)
	debug.Assert(ok)
	if err = c.tw.WriteHeader(tarHdr); err == nil {
		c.committed = true
		_, err = io.Copy(c.tw, reader)
	}
	return false, err
}

func (c *rcbCtx) fini() error {
	if c.tw == nil || !c.committed /*nothing written - cannot write padding*/ {
		return nil
	}
	debug.Assert(c.num > 0)
	return c.tw.Close()
}

//
// mem pools
//

var (
	goiPool = sync.Pool{New: func() any { return new(getOI) }}
	poiPool = sync.Pool{New: func() any { return new(putOI) }}
	sndPool = sync.Pool{New: func() any { return new(sendArgs) }}

	goi0 getOI
	poi0 putOI
	snd0 sendArgs
)

func allocGOI() *getOI {
	return goiPool.Get().(*getOI)
}

func freeGOI(a *getOI) {
	*a = goi0
	goiPool.Put(a)
}

func allocPOI() *putOI {
	return poiPool.Get().(*putOI)
}

func freePOI(a *putOI) {
	*a = poi0
	poiPool.Put(a)
}

func allocSnda() *sendArgs {
	return sndPool.Get().(*sendArgs)
}

func freeSnda(a *sendArgs) {
	*a = snd0
	sndPool.Put(a)
}

///////////////
// wdlWriter //
///////////////

type wdeadliner interface {
	SetWriteDeadline(time.Time) error // *http.response, *http.ResponseController
}

// buffered transmit:
// - renew the deadline once per renewal size (cmn.XferRenewSize bytes) written (compare w/ backend rdl.Read)
// - intentionally Write-only - masks the underlying writer's io.ReaderFrom, http.Flusher, etc.
type wdlWriter struct {
	w         io.Writer
	rc        wdeadliner
	tout      time.Duration
	renewSize int64
	n         int64 // bytes past the last renewal boundary (overshoot carries over; see Write)
}

func (d *wdlWriter) Write(p []byte) (n int, err error) {
	n, err = d.w.Write(p)
	if d.n += int64(n); err == nil && d.n >= d.renewSize {
		d.n %= d.renewSize // keep the bytes past the boundary: renewal k at cumulative k*renewSize
		err = d.rc.SetWriteDeadline(time.Now().Add(d.tout))
	}
	return n, err
}
