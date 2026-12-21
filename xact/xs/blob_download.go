// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

// TODO:
// 1. support io-errors (higher severity)
// 2. track each chunk reader with 'started' timestamp; abort/retry individual chunks
//    (chunk read timeout is done - see `apc.BlobMsg.ChunkReadTimeout`)
// 3. validate `res.ExpCksum`: blob-downloaded objects bypass `validate_cold_get`
//    (compare with regular cold GET)
// 4. used-memory accounting: a work item releases the whole per-worker share
//    (chunk SGL + one copy buffer), but the buffer belongs to a worker and workers
//    are not pinned to items
// 5. read/write starvation: blob-downloader currently takes the write-lock across the entire downloading
// 6. the window between this write-lock and entering Run() - and the associated risk

const (
	BlobParentGET      = "GET"
	BlobParentAPI      = "api-blobdl"
	BlobParentXStart   = "x-start"
	BlobParentPrefetch = "prefetch"
)

type (
	// pairs a metric name with its variable-labels map so the hot path can
	// call .inc()/.add() without re-specifying both at every update site.
	// (replaceable when handle-based stats lands for xactions.)
	bdMetric struct {
		name  string
		vlabs map[string]string
	}
	bdMetrics struct {
		getCnt  bdMetric // per-backend GET count (e.g., aws.get.n)
		getLat  bdMetric // per-backend GET latency
		getSz   bdMetric // per-backend GET size
		blobCnt bdMetric // blob-download count
		blobSz  bdMetric // blob-download size
		errGet  bdMetric // generic GET error
		errBlob bdMetric // blob-download error
	}

	XactBlobDl struct {
		bp       core.Backend
		pending  blobPending      // map[roff => work item]
		args     *core.BlobParams // including the resulting LOM and control message (apc.BlobMsg)
		config   *cmn.Config
		workCh   chan *blobWI
		doneCh   chan *blobWI
		manifest *core.Ufest
		uploadID string
		cname    string
		workers  []*blobWorker
		adv      load.Advice
		xact.Base
		bdm         bdMetrics   // resolved once in factory.Start
		finalizing  atomic.Bool // only one goroutine finalizes
		wg          sync.WaitGroup
		pin         *core.ObjPin // remote version to match (see RenewBlobDl)
		remCksum    *cos.Cksum   // remote checksum, if any, to store as is (see useRemCksum)
		nextRoff    int64
		fullSize    int64
		chunkSize   int64         // not necessarily user-provided values (chunk size & num workers might be adjusted based on resources)
		timeout     time.Duration // chunk read timeout
		woff        int64
		memInflight int64 // admitted-but-unallocated streaming memory; see blobMemInflight
		numWorkers  int
		nreaders    int             // extra range readers counted in core.RR
		rctx        context.Context // range reads (see runWorkers)
	}
)

func (m *bdMetric) inc(tstats cos.StatsUpdater) {
	tstats.IncWith(m.name, m.vlabs)
}

func (m *bdMetric) add(tstats cos.StatsUpdater, val int64) {
	tstats.AddWith(cos.NamedVal64{Name: m.name, Value: val, VarLabs: m.vlabs})
}

// internal
type (
	blobWorker struct {
		parent  *XactBlobDl
		cw      core.ChunkWriter
		adv     load.Advice
		nchunks int64 // per-worker sequential counter for ShouldCheck
	}
	blobWI struct {
		err         error
		sgl         *memsys.SGL
		name        string // for logging and debug assertions
		roff        int64
		written     int64
		memInflight int64 // streaming: released after the first successful write into the SGL
		code        int
	}
	blobPending map[int64]*blobWI // map[roff => work item]
)

type (
	blobFactory struct {
		pre  *XactBlobDl
		xctn *XactBlobDl
		xreg.RenewBase
	}
)

// Streaming (SGL + copy-buffer) memory that has been admitted but not yet allocated.
//
// A per-job cost estimate bounds nothing on its own: N concurrent streaming GETs on
// distinct objects each read the same "free" and each conclude they fit. The claim
// covers exactly that window - from sampling free memory to touching the SGLs.
var (
	blobMemInflight atomic.Int64
)

// interface guard
var (
	_ core.Xact      = (*XactBlobDl)(nil)
	_ xreg.Renewable = (*blobFactory)(nil)
)

var (
	errBlobDlAdmission  = &cmn.ErrXactAdmission{Xact: apc.ActBlobDl, Reason: "admission rejected"}
	errBlobDlChunkLimit = errors.New(apc.ActBlobDl + " exceeds manifest chunk limit")
	errBlobDlEmpty      = errors.New(apc.ActBlobDl + " zero-size object")
	errBlobDlOneChunk   = errors.New(apc.ActBlobDl + " single-chunk object")
)

// IsErrBlobDlAdmission reports whether blob download was rejected before starting.
func IsErrBlobDlAdmission(err error) bool { return errors.Is(err, errBlobDlAdmission) }

// nothing to parallelize: the object fits in a single chunk
func IsErrBlobDlOneChunk(err error) bool { return errors.Is(err, errBlobDlOneChunk) }

func isErrBlobDlColdFallback(err error) bool {
	return IsErrBlobDlAdmission(err) || IsErrBlobDlOneChunk(err) ||
		errors.Is(err, errBlobDlChunkLimit) || errors.Is(err, errBlobDlEmpty)
}

// Blob Download Flow =================================================================
//
// Main goroutine coordinates reusable blobWI instances over workCh/doneCh.
// Workers perform backend range reads, write chunk files, optionally fill SGLs
// for streaming, and add completed chunks to the manifest.
//
// Ordering is enforced by the coordinator:
//   - completed chunks with roff > woff are kept in pending;
//   - chunks at roff == woff advance the ordered stream;
//   - SGLs are written to RespWriter sequentially, when streaming;
//   - blobWI/SGL cleanup and reuse are coordinator-owned.
//
// Abort/cancelation:
//   - Abort() marks the xaction aborted and cancels the blob-download context;
//   - range-read contexts derive from that context, so abort interrupts active
//     GetObjReader/body-copy operations;
//   - finalize() runs only after range-read I/O has stopped;
//   - on success it completes the manifest; on error/abort it aborts it.
//
// Lock ownership contract: the caller must hold the LOM write lock and transfers
// ownership with this call. A registered xaction releases the lock exactly once
// after success, runtime failure, or abort; if none is registered, RenewBlobDl
// releases it before returning.
// =====================================================================================
func RenewBlobDl(xid string, params *core.BlobParams, oa *cmn.ObjAttrs) xreg.RenewRes {
	debug.Func(func() {
		debug.Assert(params.Lom.IsLocked() == apc.LockWrite)
		debug.Assert(oa != nil)
	})

	// validate size - all paths:
	// - size policy (core.MinBlobDlGetSize, core.MinBlobDlPrefetchSize) is applied by the callers that _select_
	//   blob-downloading (GET, prefetch); explicit requests (x-start, api.BlobDownload) are honored
	// - zero size cannot be blob-downloaded: prefetch falls back to cold GET; explicit requests fail
	// - same for a single chunk (see validateChunkCount), except that GET falls back as well
	lom := params.Lom
	if err := apc.ValidateBlobWorkers(params.Msg.NumWorkers); err != nil {
		lom.Unlock(true)
		return xreg.RenewRes{Err: err}
	}
	if oa.Size <= 0 {
		err := fmt.Errorf("%w: %s", errBlobDlEmpty, lom.Cname())
		lom.Unlock(true)
		return xreg.RenewRes{Err: err}
	}

	pre := &XactBlobDl{args: params} // preliminary ("keep filling" below)
	pre.chunkSize = params.Msg.ChunkSize
	pre.numWorkers = params.Msg.NumWorkers
	// fill-in custom MD
	lom.SetCustomMD(oa.CustomMD)
	lom.CopyVersion(oa)
	lom.SetAtimeUnix(oa.Atime)
	lom.SetCksum(cos.NoneCksum) // clear old checksum, if any (_fini sets it upon success)
	// and separately:
	pre.fullSize = oa.Size
	pre.pin = core.NewObjPin(lom.Bck().Provider, oa)
	if !cos.NoneC(oa.Cksum) {
		pre.remCksum = oa.Cksum
	}

	if params.Msg.FullSize > 0 && params.Msg.FullSize != pre.fullSize {
		name := xact.Cname(apc.ActBlobDl, xid) + "/" + lom.Cname()
		err := fmt.Errorf("%s: user-specified size %d, have %d", name, params.Msg.FullSize, pre.fullSize)
		lom.Unlock(true)
		return xreg.RenewRes{Err: err}
	}

	// Store user preference (or default if unspecified)
	// Actual chunk size will be determined in factory.Start() based on load conditions
	if pre.chunkSize == 0 {
		pre.chunkSize = core.BlobDlChunkSize
	}

	rns := xreg.RenewBucketXact(apc.ActBlobDl, lom.Bck(), xreg.Args{UUID: xid, Custom: pre})
	if !rns.IsNew() {
		// This candidate will never run: renewal either failed or reused another xaction.
		lom.Unlock(true)
	}
	return rns
}

//
// blobFactory
//

func (*blobFactory) New(args xreg.Args, bck *meta.Bck) xreg.Renewable {
	debug.AssertFunc(func() bool { return bck.IsRemote() })
	p := &blobFactory{
		RenewBase: xreg.RenewBase{Args: args, Bck: bck},
		pre:       args.Custom.(*XactBlobDl),
	}
	return p
}

func (p *blobFactory) Start() (err error) {
	// reuse the same args-carrying structure and keep initializing
	r := p.pre
	p.xctn = r

	lom := r.args.Lom
	debug.Func(func() { debug.Assert(lom.IsLocked() == apc.LockWrite) })
	r.cname = lom.Cname()
	bck := lom.Bck()
	r.InitBase(nil, p.Args.UUID, p.Kind(), bck) //nolint:staticcheck // no parent here

	r.bp = core.T.Backend(bck)

	// resolve (metric, vlabs) pairings once; reuse on the hot path
	vlabs := map[string]string{stats.VlabBucket: bck.Cname("")}
	xlabs := map[string]string{stats.VlabBucket: bck.Cname(""), stats.VlabXkind: r.Kind()}
	r.bdm = bdMetrics{
		getCnt:  bdMetric{r.bp.MetricName(stats.GetCount), xlabs},
		getLat:  bdMetric{r.bp.MetricName(stats.GetLatencyTotal), xlabs},
		getSz:   bdMetric{r.bp.MetricName(stats.GetSize), xlabs},
		blobCnt: bdMetric{stats.GetBlobCount, vlabs},
		blobSz:  bdMetric{stats.GetBlobSize, vlabs},
		errGet:  bdMetric{stats.ErrGetCount, vlabs},
		errBlob: bdMetric{stats.ErrGetBlobCount, vlabs},
	}

	r.config = cmn.GCO.Get()
	r.adv.Init(load.FlMem|load.FlCla|load.FlDsk, &load.Extra{
		Cfg: r.config.Disk,
		RW:  true, // data I/O operation
	})

	// 1. adjust chunk size and apply default
	r.setChunkSize()

	// 2. require multiple chunks within the manifest limit
	nchunks, err := r.chunkCount()
	if err != nil {
		return err
	}

	streaming := r.args.RespWriter != nil

	// 3. when memory pressure is critical - reject up front, before any further work
	if memLoad := r.adv.MemLoad(); memLoad == load.Critical {
		return r.memErr(memLoad, streaming, 0, 0)
	}

	// 4. adjust num-workers parallelism (nwp)
	l := fs.NumAvail()
	numWorkers, err := TuneBlobDlWorkers(r.Name(), r.numWorkers, l, r.fullSize)
	if err != nil {
		return fmt.Errorf("%w: %w", errBlobDlAdmission, err)
	}
	r.numWorkers = min(numWorkers, nchunks)

	// 4a. target-wide range readers (shared w/ parallel cold GET); may reduce num workers
	if err = r.reserveReaders(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			r.releaseReaders()
		}
	}()

	// 5. memory admission: one sample grades pressure and makes the reservation
	var mem sys.MemStat
	if e := mem.Get(); e != nil {
		return fmt.Errorf("%w: %s: cannot assess memory: %w", errBlobDlAdmission, r.Name(), e)
	}
	memLoad := load.Mem(&mem)
	sglCost, bufCost := r.estMemCost()
	if err := r.memErr(memLoad, streaming, sglCost, bufCost); err != nil {
		return err
	}
	if memLoad == load.High {
		nlog.Warningf("%s: proceeding background downloads under %s memory pressure (estimated copy-buffer cost: %s)",
			r.Name(), load.Text[memLoad], cos.IEC(bufCost, 0))
	}

	// 6. start downloading
	// Generate uploadID and initialize manifest
	r.uploadID = cos.GenUUID()
	r.manifest, err = core.NewUfest(r.uploadID, lom, false /*must-exist*/)
	if err != nil {
		return err
	}
	if !r.useRemCksum(lom) {
		r.manifest.InitStreamingChecksum(lom.CksumType())
	}

	r.workers = make([]*blobWorker, r.numWorkers)
	r.adv.Refresh() // refresh advice one more time before copying to workers
	for i := range r.workers {
		r.workers[i] = r.newWorker()
	}
	// open channels
	r.workCh = make(chan *blobWI, r.numWorkers)
	r.doneCh = make(chan *blobWI, r.numWorkers)
	r.pending = make(blobPending, r.numWorkers)

	r.setChunkReadTimeout()

	// 7. claim last, after all checks and validations above
	return r.claimMem(&mem, sglCost, bufCost)
}

func (*blobFactory) Kind() string     { return apc.ActBlobDl }
func (p *blobFactory) Get() core.Xact { return p.xctn }

func (p *blobFactory) WhenPrevIsRunning(prev xreg.Renewable) (xreg.WPR, error) {
	var (
		xprev   = prev.Get().(*XactBlobDl)
		lomPrev = xprev.args.Lom
		xcurr   = p.pre
		lomCurr = xcurr.args.Lom
	)
	if lomPrev.Bucket().Equal(lomCurr.Bucket()) && lomPrev.ObjName == lomCurr.ObjName {
		return xreg.WprUse, cmn.NewErrXactUsePrev(prev.Get().String())
	}
	return xreg.WprKeepAndStartNew, nil
}

////////////////
// XactBlobDl //
////////////////

func (r *XactBlobDl) Name() string { return r.cname }
func (r *XactBlobDl) Size() int64  { return r.fullSize }

func (r *XactBlobDl) Run(wg *sync.WaitGroup) {
	var (
		err      error
		returned bool
		lom      = r.args.Lom
		now      = mono.NanoTime()
	)
	if wg != nil {
		wg.Done() // signal that xaction has started, including if it panics below
	}

	defer func() {
		if !returned {
			err = fmt.Errorf("%s: download interrupted during Run", r.Name())
		}
		r.finalize(err, lom, now)
	}()

	debug.Func(func() {
		debug.Assertf(lom.IsLocked() == apc.LockWrite,
			"%s must be w-locked (have %d)", lom.Cname(), lom.IsLocked())
	})
	if cmn.Rom.V(5, cos.ModXs) {
		nlog.Infoln(r.String())
	}
	// throttle
	if r.adv.Sleep > 0 {
		time.Sleep(r.adv.Sleep)
	}

	err = r.runWorkers()

	returned = true // ok
}

func (r *XactBlobDl) Abort(err error) bool {
	return r.Base.Abort(err)
}

func (r *XactBlobDl) estMemCost() (sglCost, bufCost int64) {
	n := int64(r.numWorkers)
	bufCost = n * memsys.DefaultBufSize
	if r.args.RespWriter != nil {
		sglCost = n * r.chunkSize
	}
	debug.Assert(r.args.RespWriter != nil || sglCost == 0)
	return
}

func (r *XactBlobDl) chunkCount() (int, error) {
	n := cos.DivCeil(r.fullSize, r.chunkSize)
	if n < 2 {
		return 0, fmt.Errorf("%w: %s: size %s with chunk size %s", errBlobDlOneChunk, r.Name(),
			cos.IEC(r.fullSize, 0), cos.IEC(r.chunkSize, 0))
	}
	if n <= core.MaxChunkCount {
		return int(n), nil
	}
	return 0, fmt.Errorf("%w: %s: size %s with chunk size %s requires %d chunks, exceeds maximum %d",
		errBlobDlChunkLimit, r.Name(), cos.IEC(r.fullSize, 0), cos.IEC(r.chunkSize, 0), n, core.MaxChunkCount)
}

func (r *XactBlobDl) memErr(memLoad load.Load, streaming bool, sglCost, bufCost int64) error {
	switch {
	case memLoad == load.Critical:
		return fmt.Errorf("%w: %s: all downloads rejected under %s memory pressure",
			errBlobDlAdmission, r.Name(), load.Text[memLoad])
	case memLoad == load.High && streaming:
		warn := fmt.Sprintf("streaming download under %s memory pressure (estimated SGL/copy-buffer cost: %s/%s)",
			load.Text[memLoad], cos.IEC(sglCost, 0), cos.IEC(bufCost, 0))
		if !cmn.Rom.TestingEnv() {
			return fmt.Errorf("%w: %s: %s", errBlobDlAdmission, r.Name(), warn)
		}
		nlog.Warningln(warn, "- proceeding anyway")
	}
	return nil
}

// same view of "free" that memsys grades pressure against (cf. memsys.memFree):
// the more conservative of (free + buff/cache) and actual-free
func blobMemFree(mem *sys.MemStat) uint64 {
	return min(mem.Free+mem.BuffCache, mem.ActualFree)
}

// claim this job's streaming cost against the node-wide in-flight total,
// or reject
func (r *XactBlobDl) claimMem(mem *sys.MemStat, sglCost, bufCost int64) error {
	if sglCost == 0 {
		debug.Assert(r.args.RespWriter == nil)
		return nil
	}
	var (
		cost     = sglCost + bufCost
		headroom = _headroom(mem)
	)
	for {
		inflight := blobMemInflight.Load()
		if inflight+cost > headroom {
			err := fmt.Errorf("%w: %s: streaming memory cost %s exceeds headroom %s (%s in flight)",
				errBlobDlAdmission, r.Name(), cos.IEC(cost, 0), cos.IEC(headroom, 0), cos.IEC(inflight, 0))
			return err
		}
		if blobMemInflight.CompareAndSwap(inflight, inflight+cost) {
			r.memInflight = cost
			return nil
		}
	}
}

func _headroom(mem *sys.MemStat) int64 {
	var (
		free  = blobMemFree(mem)
		lowWM = core.T.PageMM().LowWM()
	)
	if free <= lowWM {
		return 0
	}
	return int64(free - lowWM)
}

// drop whatever is left, if anything
func (r *XactBlobDl) releaseMem() {
	if cost := r.memInflight; cost > 0 {
		r.memInflight = 0
		remaining := blobMemInflight.Add(-cost)
		debug.Assert(remaining >= 0)
	}
}

// count extra workers (all but one) as target-wide range readers (see core.RR)
// - applies to explicitly requested number of workers as well
// - jobs (no RespWriter): only while in-flight readers are below half the cap
// - during remote backoff or when the cap is reached: reject admission
// - (sequential range reads cost more backend requests than a regular cold GET)
func (r *XactBlobDl) reserveReaders() error {
	if core.RR.BackingOff(r.args.Lom.Bprops()) {
		return fmt.Errorf("%w: %s: backing off after remote 429/503", errBlobDlAdmission, r.Name())
	}
	want := r.numWorkers - 1
	if r.numWorkers == xact.NwpNone || want <= 0 {
		return nil
	}
	limit := core.RR.Limit()
	if r.args.RespWriter == nil {
		limit >>= 1
	}
	n := core.RR.Reserve(want, limit)
	if n == 0 {
		return fmt.Errorf("%w: %s: no range readers available (in-flight %d, limit %d)",
			errBlobDlAdmission, r.Name(), core.RR.Inflight(), limit)
	}
	if n < want && cmn.Rom.V(4, cos.ModXs) {
		nlog.Infof("%s: reduced num workers %d => %d (range readers in-flight %d, limit %d)",
			r.Name(), r.numWorkers, n+1, core.RR.Inflight(), limit)
	}
	r.numWorkers, r.nreaders = n+1, n
	return nil
}

func (r *XactBlobDl) releaseReaders() {
	if n := r.nreaders; n > 0 {
		r.nreaders = 0
		core.RR.Release(n)
	}
}

// a chunk has been copied into the SGL - now reflected in sys.MemStat,
// so this work item's claim can be dropped
func (r *XactBlobDl) releaseWIMem(wi *blobWI) {
	if wi.written == 0 {
		return
	}
	if cost := wi.memInflight; cost > 0 {
		wi.memInflight = 0
		r.memInflight -= cost
		remaining := blobMemInflight.Add(-cost)
		debug.Assert(r.memInflight >= 0 && remaining >= 0)
	}
}

// setChunkSize applies the default and clamps the requested size to supported bounds.
// Start validates manifest fit and memory-pressure admission for the effective size.
func (r *XactBlobDl) setChunkSize() {
	maxChunkSize := int64(cmn.ChunkSizeMax) // cache-only: no chunk-sized SGL
	if r.args.RespWriter != nil || cmn.Rom.TestingEnv() {
		maxChunkSize = core.BlobDlMaxStreamingChunkSize
	}
	switch {
	case r.chunkSize == 0:
		r.chunkSize = core.BlobDlChunkSize
	case r.chunkSize < cmn.ChunkSizeMin:
		nlog.Warningln("chunk size", cos.IEC(r.chunkSize, 1), "is below permitted minimum", cos.IEC(cmn.ChunkSizeMin, 0))
		r.chunkSize = cmn.ChunkSizeMin
	case r.chunkSize > maxChunkSize:
		nlog.Warningln("chunk size", cos.IEC(r.chunkSize, 1), "exceeds permitted maximum", cos.IEC(maxChunkSize, 0))
		r.chunkSize = maxChunkSize
	}
}

func (r *XactBlobDl) setChunkReadTimeout() {
	r.timeout = r.args.Msg.ChunkReadTimeout.D()
	// SendFile is both the default and the global maximum for a chunk read.
	if limit := r.config.Timeout.SendFile.D(); r.timeout <= 0 || r.timeout > limit {
		r.timeout = limit
	}
}

const blwipref = "_wi_"

// runWorkers downloads chunks concurrently using multiple workers.
// Main thread coordinates: seeds work, receives completions, handles out-of-order chunks.
// Note: All work-items are returned to the main thread through `doneCh` and are cleaned up either
// during deferred shutdown or within `scheduleNextChunk`.
func (r *XactBlobDl) runWorkers() (err error) {
	var (
		done      *blobWI
		completed bool
	)

	// range reads: canceled upon abort and finish (see BackendCtx) and when the caller's
	// context is canceled
	rctx, cancel := context.WithCancel(r.BackendCtx())
	r.rctx = rctx
	if parent := r.args.Context; parent != nil { // (see "no parent" above)
		stop := context.AfterFunc(parent, cancel)
		defer stop()
	}

	// resilient shutdown: cancel, close workCh, wait for workers, close doneCh
	defer func() {
		if !completed {
			cancel() // stop in-flight range reads
		}
		close(r.workCh)
		r.wg.Wait()
		close(r.doneCh)
		cancel()
		if !completed && done != nil {
			done.cleanup()
		}
	}()

	r.startWorkers()

	if cmn.Rom.V(5, cos.ModXs) {
		nlog.Infof("started workers: %s, chunk size: %s, num workers: %d", r.Name(), cos.IEC(r.chunkSize, 0), r.numWorkers)
	}

	for {
		select {
		case done = <-r.doneCh:
			written := done.written
			if done.err != nil {
				err = done.err
				goto cleanup
			}
			if done.code == http.StatusRequestedRangeNotSatisfiable && r.fullSize > done.roff+written {
				err = fmt.Errorf("%s: premature eof: expected size %d, have %d", r.Name(), r.fullSize, done.roff+written)
				goto cleanup
			}
			if written > 0 && r.fullSize < done.roff+written {
				err = fmt.Errorf("%s: detected size increase during download: expected %d, have (%d + %d)", r.Name(),
					r.fullSize, done.roff, written)
				goto cleanup
			}
			eof := r.fullSize <= done.roff+written
			debug.Assert(written > 0 || eof)
			r.releaseWIMem(done)

			// out-of-order chunks: temporarily store in map and wait for the next sequential chunk
			if done.roff != r.woff {
				debug.Assertf(done.roff > r.woff, "out-of-order chunk's offset should be greater than the current write offset: %d vs %d",
					done.roff, r.woff)
				debug.Func(func() {
					debug.Assertf((done.roff-r.woff)%r.chunkSize == 0, "out-of-order chunk's offset should be a multiple of chunk size: %d, %d",
						done.roff-r.woff, r.chunkSize)
				})

				debug.AssertFunc(func() bool { return r.pending[done.roff] == nil },
					"out-of-order chunk should not be already in the pending map")
				r.pending[done.roff] = done
				done = nil // transfer ownership => pending

				continue
			}

			// type #1 write: chunk arrived in order
			if err = r.write(done.sgl, written); err != nil {
				goto cleanup
			}

			r.scheduleNextChunk(done)
			done = nil // nothing to cleanup here (see scheduleNextChunk)

			// type #2 write: drain consecutive pending chunks that are now ready
			if err = r.drainPendingChunks(); err != nil {
				goto cleanup
			}

			if r.woff >= r.fullSize {
				debug.Assertf(r.woff == r.fullSize, "%d > %d", r.woff, r.fullSize)
				goto cleanup
			}
			if eof && cmn.Rom.V(5, cos.ModXs) {
				nlog.Errorf("%s eof w/pending: woff=%d, next=%d, size=%d", r.Name(), r.woff, r.nextRoff, r.fullSize)
				for roff := range r.pending {
					nlog.Errorf("   roff %d", roff)
				}
			}
		case <-r.ChanAbort():
			err = cmn.ErrXactUserAbort
			goto cleanup
		}
	}

cleanup:
	completed = err == nil
	return err
}

// finalize handles post-download work-items: checksum, stats, cleanup
func (r *XactBlobDl) finalize(err error, lom *core.LOM, startTime int64) {
	if !r.finalizing.CompareAndSwap(false, true) {
		return
	}
	var (
		committed bool
		done      bool
	)

	// runs last
	defer func() {
		lom.Unlock(true)
		r.Finish()
	}()
	// teardown, under w-lock
	defer func() {
		if !done {
			r.AddErr(fmt.Errorf("%s: finalization interrupted", r.Name()))
		}
		if !committed && r.manifest != nil {
			r.manifest.Abort(lom)
		}
		r.cleanup()
	}()

	debug.Func(func() {
		debug.Assertf(lom.IsLocked() == apc.LockWrite,
			"%s must be w-locked (have %d)", lom.Cname(), lom.IsLocked())
	})
	if err == nil {
		if r.fullSize != r.woff {
			err = fmt.Errorf("%s: exp size %d != %d off", r.Name(), r.fullSize, r.woff)
			debug.AssertNoErr(err)
		} else {
			debug.Func(func() {
				debug.Assertf(len(r.pending) == 0, "%s: pending work-items should be all drained, got %d", r.Name(), len(r.pending))
			})

			err = r._fini(lom)
			committed = err == nil
		}
	}

	if err == nil {
		// stats
		tstats := core.T.StatsUpdater()
		r.bdm.getCnt.inc(tstats)
		r.bdm.getLat.add(tstats, mono.SinceNano(startTime))

		debug.AssertFunc(func() bool { return lom.Lsize() == r.woff })
		r.bdm.blobCnt.inc(tstats)
		r.bdm.blobSz.add(tstats, lom.Lsize())

		r.ObjsAdd(1, 0)

		// every work item wrote at least one chunk, so each released its share
		debug.Assertf(r.memInflight == 0, "%s: leftover claim %d", r.cname, r.memInflight)
	} else {
		r.AddErr(err)
		r._errStats()
	}
	done = true
}

// bump both generic and blob-downloader's own error counters
// (compare w/ ais/target.go getObject() but note: 404 here implies runtime race)
func (r *XactBlobDl) _errStats() {
	tstats := core.T.StatsUpdater()
	r.bdm.errGet.inc(tstats)
	r.bdm.errBlob.inc(tstats)
}

// unless validating, store the checksum that arrived with the object
// (compare with goi.coldGet)
func (r *XactBlobDl) useRemCksum(lom *core.LOM) bool {
	return r.remCksum != nil && lom.CksumType() != cos.ChecksumNone && !lom.ValidateColdGet()
}

func (r *XactBlobDl) _fini(lom *core.LOM) (err error) {
	switch {
	case lom.CksumType() == cos.ChecksumNone:
	case r.useRemCksum(lom):
		lom.SetCksum(r.remCksum)
	default:
		var cksum *cos.Cksum
		if cksum, err = r.manifest.WholeChecksum(); err == nil {
			lom.SetCksum(cksum)
		}
	}
	if err == nil {
		err = lom.CompleteUfest(r.manifest, true /*locked*/)
	}
	return err
}

// work item and, when streaming, its reusable object-data SGL
func (r *XactBlobDl) newWI(name string, roff int64) *blobWI {
	wi := &blobWI{name: name, roff: roff}
	if r.args.RespWriter != nil {
		wi.sgl = core.T.PageMM().NewSGL(r.chunkSize)
		wi.memInflight = r.chunkSize + memsys.DefaultBufSize // per-worker share of estMemCost
		debug.IncCounter(wi.name)
	}
	debug.Assert(r.args.RespWriter != nil || wi.sgl == nil)
	return wi
}

func (r *XactBlobDl) newWorker() *blobWorker {
	w := &blobWorker{parent: r, adv: r.adv} // note: load-advice is copied by value
	w.cw.Init(r.args.Lom, r.manifest)
	return w
}

func (r *XactBlobDl) startWorkers() {
	for i := range r.workers {
		if r.nextRoff >= r.fullSize {
			break
		}
		r.wg.Add(1)
		go r.workers[i].run()

		// Seed initial work items (chunks) to workCh (one per worker)
		r.workCh <- r.newWI(r.Name()+blwipref+strconv.Itoa(i), r.nextRoff)
		r.nextRoff += r.chunkSize
	}
}

func (r *XactBlobDl) scheduleNextChunk(wi *blobWI) {
	debug.Assert(r.args.RespWriter != nil || wi.sgl == nil)
	if cmn.Rom.V(5, cos.ModXs) {
		nlog.Infoln("scheduling next chunk:", wi.name, r.nextRoff, r.fullSize)
	}
	if r.nextRoff < r.fullSize {
		r.workCh <- wi.advance(r.nextRoff)
		r.nextRoff += r.chunkSize
	} else {
		// last chunk, cleanup the work-item struct
		wi.cleanup()
	}
}

func (r *XactBlobDl) write(sgl *memsys.SGL, size int64) (err error) {
	debug.Assert(r.args.RespWriter != nil || sgl == nil)
	r.woff += size

	// Write to RespWriter (streaming GET)
	if r.args.RespWriter != nil {
		written, err := io.Copy(r.args.RespWriter, sgl) // utilizing sgl.ReadFrom
		if err != nil {
			if cmn.Rom.V(4, cos.ModXs) {
				nlog.Errorf("%s: failed to write to RespWriter (woff=%d, next=%d, sgl-size=%d): %v",
					r.Name(), r.woff, r.nextRoff, size, err)
			}
			return err
		}
		debug.Func(func() {
			debug.Assertf(written == size, "%s: expected written size=%d, got %d (at woff %d)", r.Name(), size, written, r.woff)
		})
	}

	// stats
	r.bdm.getSz.add(core.T.StatsUpdater(), size)
	r.ObjsAdd(0, size)

	return nil
}

// drainPendingChunks processes consecutive pending chunks that are now ready to write.
// It continuously checks if the next expected chunk (at r.woff) is available in the
// pending map, and if so, writes it and schedules the next download.
func (r *XactBlobDl) drainPendingChunks() error {
	for {
		var (
			woff         = r.woff
			next, exists = r.pending[woff]
		)
		if !exists {
			break // gap in sequence, wait for more chunks
		}
		if err := r.write(next.sgl, next.written); err != nil {
			return err // still in pending - freed by r.cleanup
		}
		delete(r.pending, woff) // using its own `woff` (< current r.woff)
		r.scheduleNextChunk(next)
	}
	return nil
}

func (r *XactBlobDl) cleanup() {
	r.releaseMem()
	r.releaseReaders()

	r.drainWich(r.workCh)
	r.drainWich(r.doneCh)

	for _, wi := range r.pending {
		debug.Assert(r.args.RespWriter != nil || wi.sgl == nil)
		wi.cleanup()
	}

	debug.Func(func() {
		// make sure all chunk tasks are cleaned up
		for i := range r.workers {
			debug.AssertCounterEquals(r.Name()+blwipref+strconv.Itoa(i), 0)
		}
	})
}

func (r *XactBlobDl) drainWich(ch chan *blobWI) {
	for {
		select {
		case wi, ok := <-ch:
			if !ok {
				return
			}
			debug.Assert(r.args.RespWriter != nil || wi.sgl == nil)
			wi.cleanup()
		default:
			return
		}
	}
}

// TODO: remove; use CtlMsg() instead
func (r *XactBlobDl) String() string {
	var sb cos.SB
	sb.Init(len(r.cname) + 3*16)
	sb.WriteString("-[")
	sb.WriteString(r.cname)
	sb.WriteUint8('-')
	sb.WriteInt64(r.fullSize)
	sb.WriteUint8('-')
	sb.WriteInt64(r.chunkSize)
	sb.WriteUint8('-')
	sb.WriteInt(r.numWorkers)
	sb.WriteUint8(']')
	return r.Base.String() + sb.String()
}

func (r *XactBlobDl) CtlMsg() string {
	if r.args == nil {
		return ""
	}

	var sb cos.SB
	sb.Init(ctlMsgBufSize)

	sb.WriteString(r.cname)

	debug.Assert(r.args.Parent != "") // (convention)
	if r.args.Parent != "" {
		sb.WriteString(" parent:")
		sb.WriteString(r.args.Parent)
	}

	sb.WriteString(" chunk-size:")
	sb.WriteString(cos.IEC(r.chunkSize, 0))

	sb.WriteString(", workers:")
	sb.WriteInt(r.numWorkers)

	// progress
	woff := atomic.LoadInt64(&r.woff)
	if woff > 0 && r.fullSize > 0 {
		pct := (woff * 100) / r.fullSize

		sb.WriteString(", downloaded:")
		sb.WriteString(cos.IEC(woff, 1))
		sb.WriteString("/")
		sb.WriteString(cos.IEC(r.fullSize, 1))
		sb.WriteString(" (")
		sb.WriteInt64(pct)
		sb.WriteString("%)")
	}

	return sb.String()
}

func (r *XactBlobDl) Snap() (snap *core.Snap) {
	snap = r.Base.NewSnap(r)

	// HACK shortcut to support progress bar
	snap.Stats.InBytes = r.fullSize
	return
}

////////////////
// blobWorker //
////////////////

func (w *blobWorker) do(wi *blobWI, buf []byte) (int, error) {
	var (
		chunkSize  = w.parent.chunkSize
		lom        = w.parent.args.Lom
		manifest   = w.parent.manifest
		respWriter = w.parent.args.RespWriter
	)
	debug.Func(func() {
		debug.Assert(w.parent.args.RespWriter != nil || wi.sgl == nil)
		debug.Assertf(lom.IsLocked() == apc.LockWrite,
			"%s must be w-locked (have %d)", lom.Cname(), lom.IsLocked())
	})

	partNum := wi.roff/chunkSize + 1

	// 1. Throttle under high disk pressure; reject under critical resource pressure.
	if err := w.throttle(); err != nil {
		return 0, err
	}

	// 2. Get object range reader. The context covers both reader acquisition and response-body copy.
	parentCtx := w.parent.rctx
	debug.Assert(parentCtx != nil)

	ctx, cancel := context.WithTimeout(parentCtx, w.parent.timeout)
	defer cancel()

	size := min(chunkSize, w.parent.fullSize-wi.roff) // exact range, incl. the last one
	res := w.parent.bp.GetObjReader(ctx, lom, wi.roff, size, w.parent.pin)
	if res.Err != nil {
		core.RR.Throttle(lom.Bprops(), w.parent.config, res.ErrCode, res.Err)
		if res.R != nil {
			cmn.CloseRemote(res.R, w.parent, 4, cos.ModXs)
		}
		return res.ErrCode, res.Err
	}
	debug.Assert(res.R != nil)
	if res.Size != size {
		cmn.CloseRemote(res.R, w.parent, 4, cos.ModXs)
		return http.StatusBadGateway, fmt.Errorf("%s: range at %d: expected %d bytes, got %d", lom.Cname(), wi.roff, size, res.Size)
	}

	// 3. read remote, write local chunk (+ SGL for RespWriter, if any; + in-order streaming checksum)
	// - chunk SGLs are later stitched together and sequentially written to RespWriter (see `XactBlobDl.write()`)
	var extra []io.Writer
	if respWriter != nil {
		extra = append(extra, wi.sgl)
	}
	// TODO: streaming GETs could hash in write(), where chunks are already ordered
	if inOrder, stream := manifest.CheckInOrder(int(partNum)); inOrder {
		extra = append(extra, stream)
		defer manifest.StreamWriteDone()
	}
	chwritten, err := w.cw.WriteChunk(int(partNum), res.R, size, buf, extra...)
	cmn.CloseRemote(res.R, w.parent, 4, cos.ModXs)
	if err != nil {
		return 0, err
	}

	debug.Assertf(res.Size == chwritten, "%d != %d (at woff %d)", res.Size, chwritten, wi.roff)
	wi.written = chwritten

	return 0, nil
}

func (w *blobWorker) throttle() error {
	w.nchunks++
	if !w.adv.ShouldCheck(w.nchunks) {
		return nil
	}

	w.adv.Refresh()

	memLoad := w.adv.MemLoad()
	dskLoad := w.adv.DskLoad()

	if memLoad == load.Critical || (dskLoad == load.Critical && !cmn.Rom.TestingEnv()) {
		return fmt.Errorf("%s: resource pressure (%s)", w.parent.Name(), w.adv.String())
	}

	// Note: disk load checks utilization across all mountpaths.
	if dskLoad >= load.High {
		debug.Assert(w.adv.Sleep > 0)
		time.Sleep(w.adv.Sleep)
	}
	return nil
}

func (w *blobWorker) run() {
	var (
		workCh, doneCh = w.parent.workCh, w.parent.doneCh
		err            error
		ecode          int
	)

	defer w.parent.wg.Done()

	buf, slab := core.T.PageMM().AllocSize(memsys.DefaultBufSize)
	defer slab.Free(buf)

loop:
	for {
		select {
		case wi, ok := <-workCh:
			if !ok {
				break loop
			}

			ecode, err = w.do(wi, buf)
			debug.Assert(w.parent.args.RespWriter != nil || wi.sgl == nil)

			wi.err, wi.code = err, ecode
			doneCh <- wi

			if err != nil {
				break loop
			}
		case <-w.parent.ChanAbort():
			break loop
		}
	}

	// do not override the root cause, if exists
	// (failed work-item has already been returned via doneCh)
	if err != nil && w.parent.rctx.Err() == nil {
		w.parent.AddErr(err, ecode)
	}
}

////////////
// blobWI //
////////////

func (wi *blobWI) advance(nextRoff int64) *blobWI {
	if wi.sgl != nil {
		wi.sgl.Reset() // reuse the SGL for the next chunk
	}
	wi.written = 0
	wi.roff = nextRoff
	return wi
}

func (wi *blobWI) cleanup() {
	if wi.sgl != nil {
		sgl := wi.sgl
		wi.sgl = nil // do not retry Free if cleanup is interrupted by a panic
		sgl.Free()
		debug.DecCounter(wi.name)
	}
}

// Effective workers = min(tuned, objCap, core.BlobDlMaxWorkers), where
//   - tuned  = TuneNumWorkers(requested, mpaths) -- folds in user request, media, system load;
//   - objCap = max(2, ceil(fullSize / core.BlobDlMinBytesPerWorker)) -- one worker per ~256MiB, at least two.
//
// Default request (zero) is the media default but no less than two (e.g., single HDD mountpath);
// system load may still reduce it.
// Fewer than two workers is an error (admission rejected): sequential range reads
// cost more backend requests than a regular cold GET.
// Examples (auto request, 4 mountpaths):
//   - 64 MiB, SSD : tuned=16, objCap=2  -> 2   (minimum parallelism)
//   - 2 GiB, NVMe : tuned=32, objCap=8  -> 8   (object-size cap binds)
//   - 8 GiB, NVMe : tuned=32, objCap=32 -> 32  (hits hard cap)
//   - 16 GiB, NVMe: tuned=32, objCap=64 -> 32  (clamped by core.BlobDlMaxWorkers)
//   - 1 GiB, HDD, single mountpath: tuned=2, objCap=4 -> 2
func TuneBlobDlWorkers(xname string, requestedWorkers, numMpaths int, fullSize int64) (int, error) {
	if requestedWorkers == xact.NwpDflt {
		requestedWorkers = max(xact.DefaultNW(numMpaths), apc.MinBlobWorkers)
	}
	tunedWorkers, err := xact.TuneNumWorkers(xname, requestedWorkers, numMpaths)
	if err != nil {
		return 0, err
	}
	if tunedWorkers < apc.MinBlobWorkers {
		return 0, fmt.Errorf("%s: requires at least %d workers (tuned %d)", xname, apc.MinBlobWorkers, tunedWorkers)
	}
	debug.Assert(fullSize > 0)
	workerSizeCap := max(apc.MinBlobWorkers, int(cos.DivCeil(fullSize, core.BlobDlMinBytesPerWorker)))
	return min(tunedWorkers, workerSizeCap, core.BlobDlMaxWorkers), nil
}
