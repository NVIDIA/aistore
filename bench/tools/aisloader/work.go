// Package aisloader
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */

package aisloader

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/bench/tools/aisloader/stats"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/xoshiro256"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/tools/readers"
)

// GET(batch): an operation that gets a batch of objects (or archived files) in one shot.
//
// TODO:
// * stats - to compare get-batch vs GET
// * features
//   - plain vs archive
//   - multipart mode (w/ streaming default)
//   - continue-on-error
//   - multiple buckets
//   - supported input and output formats (other than TAR)
// * documentation
//   - update docs/aisloader.md; add usage examples
// ---------------------------------------------------------------------------------------

const (
	opFree = iota
	opPut
	opPutShard
	opGet
	opUpdateExisting // {GET followed by PUT(same name, same size)} combo
	opPutMultipart   // multipart upload operation
	opGetBatch       // get-batch
	opGetMpdStream   // multipart download stream
)

type (
	workOrder struct {
		err       error
		sgl       *memsys.SGL
		moss      *apc.MossReq // <= name-getter.PickBatch()
		objName   string
		archpath  string
		cksumType string
		latencies *httpLatencies
		op        int
		size      int64
		readOff   int64 // read range offset (when -readlen > 0)
		objSize   int64 // object size from GET Content-Range (-readoff=random); 0 if absent
		start     int64
		end       int64
		startPut  int64 // PUT in `opUpdateExisting`
	}
)

func postNewWorkOrder() (err error) {
	totalWOs++

	// operation
	op := opGet
	switch {
	case shouldUsePercentage(runParams.putPct):
		// when a certain percentage of PUTs becomes PUT(multi-part)
		op = opPut
		debug.Assert(runParams.multipartChunks*runParams.archParams.pct == 0, "multipart uploads of shards not yet supported")

		if runParams.multipartChunks > 0 && shouldUsePercentage(runParams.multipartPct) {
			op = opPutMultipart
		}
		if runParams.archParams.pct > 0 && shouldUsePercentage(runParams.archParams.pct) {
			op = opPutShard
		}
	case runParams.getBatchSize > 0:
		// when GET becomes GET(batch)
		op = opGetBatch
	case runParams.mpdStreamPct > 0 && shouldUsePercentage(runParams.mpdStreamPct):
		// when a percentage of GETs becomes MPD stream
		op = opGetMpdStream
	case runParams.updateExistingPct > 0 && shouldUsePercentage(runParams.updateExistingPct):
		// when a percentage of GET(foo) is followed up by PUT(foo)
		op = opUpdateExisting
	}

	// work order
	var wo *workOrder
	switch op {
	case opPut, opPutShard:
		wo, err = newPutWorkOrder(op)
	case opPutMultipart:
		wo, err = newMultipartWorkOrder()
	case opGet, opUpdateExisting:
		wo, err = newGetWorkOrder(op)
	case opGetMpdStream:
		wo, err = newMpdStreamWorkOrder()
	case opGetBatch:
		wo, err = newGetBatchWorkOrder()
	}
	if err != nil {
		return err
	}

	if runParams.numEpochs > 0 {
		switch op {
		case opGet, opGetMpdStream:
			epochReadsPosted++
		case opGetBatch:
			epochReadsPosted += int64(len(wo.moss.In))
		}
	}
	workCh <- wo
	return nil
}

func completeWorkOrder(wo *workOrder, terminating bool) {
	if wo.err == nil && traceHTTPSig.Load() {
		var lat *stats.MetricLatsAgg
		switch wo.op {
		case opGet:
			lat = &intervalStats.statsd.GetLat
		case opPut, opPutShard:
			lat = &intervalStats.statsd.PutLat
		}
		if lat != nil {
			lat.Add("latency.proxyconn", wo.latencies.ProxyConn)
			lat.Add("latency.proxy", wo.latencies.Proxy)
			lat.Add("latency.targetconn", wo.latencies.TargetConn)
			lat.Add("latency.target", wo.latencies.Target)
			lat.Add("latency.posthttp", wo.latencies.PostHTTP)
			lat.Add("latency.proxyheader", wo.latencies.ProxyWroteHeader)
			lat.Add("latency.proxyrequest", wo.latencies.ProxyWroteRequest)
			lat.Add("latency.targetheader", wo.latencies.TargetWroteHeader)
			lat.Add("latency.proxyresponse", wo.latencies.ProxyFirstResponse)
			lat.Add("latency.targetrequest", wo.latencies.TargetWroteRequest)
			lat.Add("latency.targetresponse", wo.latencies.TargetFirstResponse)
		}
	}

	elapsed := time.Duration(wo.end - wo.start)
	if elapsed <= 0 {
		err := fmt.Errorf("unexpected: non-positive latency %v: %s", elapsed, wo.String())
		debug.AssertNoErr(err)
		elapsed = 0
	}

	switch wo.op {
	case opUpdateExisting:
		if wo.startPut != 0 {
			elapsed = time.Duration(wo.startPut - wo.start)
			debug.Assert(elapsed >= 0)
		}
		fallthrough
	case opGet:
		getPending--
		intervalStats.statsd.Get.AddPending(getPending)
		if runParams.readOffRandom && wo.objSize > 0 {
			objSizes[wo.objName] = wo.objSize
		}
		if wo.err != nil {
			fmt.Fprintln(os.Stderr, "GET failed:", wo.err)
			intervalStats.statsd.Get.AddErr()
			intervalStats.get.AddErr()
			return
		}
		intervalStats.get.Add(wo.size, elapsed)
		intervalStats.statsd.Get.Add(wo.size, elapsed)
		if wo.op == opGet {
			return
		}

		elapsed = time.Duration(wo.end - wo.startPut)
		putPending++
		fallthrough
	case opPut, opPutShard:
		putPending--
		intervalStats.statsd.Put.AddPending(putPending)
		if wo.err == nil {
			if wo.op != opUpdateExisting {
				if putNames != nil {
					putNames = append(putNames, wo.objName)
				}
				if !stopping.Load() {
					addObjName(wo)
				}
			}
			intervalStats.put.Add(wo.size, elapsed)
			intervalStats.statsd.Put.Add(wo.size, elapsed)
		} else {
			fmt.Fprintln(os.Stderr, "PUT failed:", wo.err)
			intervalStats.put.AddErr()
			intervalStats.statsd.Put.AddErr()
		}
		if wo.sgl == nil || terminating {
			return
		}

		now, l := mono.NanoTime(), len(wo2Free)

		// cleanup: free previously executed PUT SGLs
		for i := 0; i < l; i++ {
			if terminating {
				return
			}
			w := wo2Free[i]
			// delaying freeing sgl for `wo2FreeDelay`
			// (background at https://github.com/golang/go/issues/30597)
			if time.Duration(now-w.end) < wo2FreeDelay {
				break
			}
			if w.sgl != nil && !w.sgl.IsNil() {
				w.sgl.Free()
				w.sgl = nil
				freeWO(w)
				copy(wo2Free[i:], wo2Free[i+1:])
				i--
				l--
				wo2Free = wo2Free[:l]
			}
		}
		// append to free later
		wo2Free = append(wo2Free, wo)
	case opPutMultipart:
		putPending--
		intervalStats.statsd.Put.AddPending(putPending)
		if wo.err == nil {
			if putNames != nil {
				putNames = append(putNames, wo.objName)
			}
			if !stopping.Load() {
				addObjName(wo)
			}
			intervalStats.putMPU.Add(wo.size, elapsed)
			intervalStats.statsd.Put.Add(wo.size, elapsed)
		} else {
			fmt.Fprintln(os.Stderr, "Multipart PUT failed:", wo.err)
			intervalStats.putMPU.AddErr()
			intervalStats.statsd.Put.AddErr()
		}
		// No SGL cleanup needed for multipart operations

	case opGetMpdStream:
		mpdStreamPending--
		intervalStats.statsd.GetMpdStream.AddPending(mpdStreamPending)
		if wo.err == nil {
			intervalStats.getMpdStream.Add(wo.size, elapsed)
			intervalStats.statsd.GetMpdStream.Add(wo.size, elapsed)
		} else {
			fmt.Fprintln(os.Stderr, "MPD stream failed:", wo.err)
			intervalStats.getMpdStream.AddErr()
			intervalStats.statsd.GetMpdStream.AddErr()
		}

	case opGetBatch:
		getBatchPending--
		intervalStats.statsd.GetBatch.AddPending(getBatchPending)
		if wo.err == nil {
			intervalStats.getBatch.Add(wo.size, elapsed)
			intervalStats.statsd.GetBatch.Add(wo.size, elapsed)

			// TODO: possibly, check unusually long `elapsed`
		} else {
			fmt.Fprintln(os.Stderr, "GetBatch failed:", wo.err)
			intervalStats.getBatch.AddErr()
			intervalStats.statsd.GetBatch.AddErr()
		}

	default:
		debug.Assert(false, wo.op)
	}
}

func addObjName(wo *workOrder) {
	objnameGetter.Add(wo.objName)
	if runParams.readOffRandom {
		objSizes[wo.objName] = wo.size
	}
}

func doPut(wo *workOrder) {
	var readParams = readers.Arg{
		Type:      runParams.readerType,
		Path:      runParams.tmpDir,
		Name:      wo.objName,
		Size:      wo.size,
		CksumType: wo.cksumType,
	}
	if runParams.readerType == readers.SG {
		wo.sgl = gmm.NewSGL(wo.size)
		readParams.SGL = wo.sgl
	}

	// PUT(shard)
	if wo.op == opPutShard {
		mime, err := archive.Mime(runParams.archParams.format, wo.objName)
		if err != nil {
			wo.err = err
			return
		}
		readParams.Arch = &readers.Arch{
			Mime:    mime,
			Prefix:  runParams.archParams.prefix,
			MinSize: runParams.archParams.minSz,
			MaxSize: runParams.archParams.maxSz,
			Num:     runParams.archParams.numFiles,
		}
	}

	r, err := readers.New(&readParams)
	if err != nil {
		wo.err = err
		return
	}

	url := getProxyURL("PUT", wo.String())
	if !traceHTTPSig.Load() {
		if isDirectS3() {
			wo.err = s3put(runParams.bck, wo.objName, r)
		} else {
			wo.err = put(url, runParams.bck, wo.objName, r.Cksum(), r)
		}
	} else {
		debug.AssertFunc(func() bool { return !isDirectS3() })
		wo.latencies = new(httpLatencies)
		wo.err = putWithTrace(url, runParams.bck, wo.objName, wo.latencies, r.Cksum(), r)
	}
	if runParams.readerType == readers.File {
		r.Close()
		os.Remove(path.Join(runParams.tmpDir, wo.objName))
	}
}

func doMultipart(wo *workOrder) {
	url := getProxyURL("Multipart PUT", wo.String())
	wo.err = putMultipart(url, runParams.bck, wo.objName, wo.size, runParams.multipartChunks, wo.cksumType)
}

func doGet(wo *workOrder) {
	url := getProxyURL("GET", wo.String())
	if !traceHTTPSig.Load() {
		if isDirectS3() {
			wo.size, wo.err = s3getDiscard(runParams.bck, wo.objName)
		} else {
			wo.size, wo.err = getDiscard(url, wo, runParams)
		}
	} else {
		debug.AssertFunc(func() bool { return !isDirectS3() })
		wo.latencies = new(httpLatencies)
		wo.size, wo.err = getTraceDiscard(url, wo, runParams)
	}
}

func doGetBatch(wo *workOrder) {
	url := getProxyURL("GetBatch", wo.String())
	// build GetBatch request from wo.batch
	// (earlier objnameGetter.PickBatch())
	debug.Assert(wo.moss != nil && len(wo.moss.In) > 0)

	// TODO: command-line to support multipart
	wo.moss.StreamingGet = true

	// do
	wo.size, wo.err = getBatchDiscard(url, runParams.bck, wo.moss)
}

func doGetMpdStream(wo *workOrder) {
	url := getProxyURL("GET(MPD stream)", wo.String())
	wo.size, wo.err = getMpdStreamDiscard(url, wo, runParams)
}

func worker(wos <-chan *workOrder, results chan<- *workOrder, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		wo, more := <-wos
		if !more {
			return
		}

		wo.start = mono.NanoTime()

		switch wo.op {
		case opPut, opPutShard:
			doPut(wo)
		case opGet:
			doGet(wo)
		case opUpdateExisting:
			// TODO: fix latency stats
			doGet(wo)
			if wo.err == nil {
				wo.startPut = mono.NanoTime()
				doPut(wo)
			}
		case opPutMultipart:
			doMultipart(wo)
		case opGetBatch:
			doGetBatch(wo)
		case opGetMpdStream:
			doGetMpdStream(wo)
		default:
			debug.Assert(false, wo.op)
		}

		wo.end = mono.NanoTime()
		results <- wo
	}
}

///////////////
// workOrder //
///////////////

func newPutWorkOrder(op int) (*workOrder, error) { return _newPutWO(op) }
func newMultipartWorkOrder() (*workOrder, error) { return _newPutWO(opPutMultipart) }

func _randInRange(minSize, maxSize int64) int64 {
	span := uint64(maxSize - minSize + 1)
	v := xoshiro256.Hash(totalWOs) % span
	return minSize + int64(v)
}

func _newPutWO(op int) (*workOrder, error) {
	size := runParams.minSize
	if runParams.maxSize != runParams.minSize {
		size = _randInRange(runParams.minSize, runParams.maxSize)
	}
	putPending++

	wo := allocWO(op)
	wo.size = size
	wo.cksumType = runParams.cksumType

	err := wo.genObjName()
	return wo, err
}

func (wo *workOrder) genObjName() error {
	cnt := objNameCnt.Inc()
	if runParams.maxputs != 0 && cnt-1 == runParams.maxputs {
		return fmt.Errorf("number of PUT objects reached '--maxputs' limit (%d)", runParams.maxputs)
	}

	var (
		comps [3]string
		idx   = 0
	)

	if runParams.subDir != "" {
		comps[idx] = runParams.subDir
		idx++
	}

	if runParams.numVirtDirs != 0 {
		comps[idx] = fmt.Sprintf("%05x", cnt%runParams.numVirtDirs)
		idx++
	}

	if useRandomObjName {
		comps[idx] = cos.RandStringWithSrc(rnd, randomObjNameLen)
		idx++
	} else {
		objectNumber := (cnt - 1) << suffixIDMaskLen
		objectNumber |= suffixID
		comps[idx] = strconv.FormatUint(objectNumber, 16)
		idx++
	}

	name := path.Join(comps[0:idx]...)

	// PUT(shard): add extension
	if wo.op == opPutShard && cos.Ext(name) == "" {
		if f := runParams.archParams.format; f != "" {
			mime, err := archive.Mime(f, name)
			if err != nil {
				return fmt.Errorf("failed to generate object name: %v", err)
			}
			name += mime
		} else {
			name += archive.ExtTar // default .tar
		}
	}

	wo.objName = name
	return nil
}

func newGetWorkOrder(op int) (*workOrder, error) {
	debug.Assert(op == opGet || op == opUpdateExisting, op)
	if objnameGetter.Len() == 0 {
		return nil, errors.New("no objects in bucket")
	}

	getPending++
	wo := allocWO(op)
	name := objnameGetter.Pick()
	wo.objName, wo.archpath = decodeArchName(name)
	wo.readOff = runParams.readOff
	if runParams.readOffRandom {
		if size, readLen := objSizes[wo.objName], runParams.readLen; size > readLen {
			wo.readOff = readOffRnd.Int64N(size - readLen + 1)
		}
	}

	return wo, nil
}

func newGetBatchWorkOrder() (*workOrder, error) {
	if objnameGetter.Len() == 0 {
		err := errors.New("no objects in bucket")
		fmt.Fprintln(os.Stderr, "newGetBatchWorkOrder:", err)
		return nil, err
	}

	getBatchPending++
	batchSize := runParams.getBatchSize
	if runParams.numEpochs > 0 {
		batchSize = int(min(int64(batchSize), runParams.epochReadLimit-epochReadsPosted))
	}
	wo := allocGetBatchWO(batchSize)

	var i int
	objnameGetter.IterBatch(batchSize, func(name string) bool {
		wo.moss.In[i].ObjName, wo.moss.In[i].ArchPath = decodeArchName(name)
		i++
		return true
	})

	wo.moss.ContinueOnErr = runParams.continueOnErr

	return wo, nil
}

func newMpdStreamWorkOrder() (*workOrder, error) {
	if objnameGetter.Len() == 0 {
		return nil, errors.New("no objects in bucket")
	}

	mpdStreamPending++
	wo := allocWO(opGetMpdStream)
	name := objnameGetter.Pick()
	wo.objName, wo.archpath = decodeArchName(name)

	return wo, nil
}

// getProxyURL returns the proxy URL for I/O; when randomProxy is set, picks a random gateway.
func getProxyURL(opLabel, woStr string) string {
	url := runParams.proxyURL
	if runParams.randomProxy {
		debug.AssertFunc(func() bool { return !isDirectS3() })
		psi, err := runParams.smap.GetRandProxy(false /*excl. primary*/)
		if err != nil {
			fmt.Fprintln(os.Stderr, opLabel+"(wo) err:", err, woStr)
			os.Exit(1)
		}
		url = psi.URL(cmn.NetPublic)
	}
	return url
}

func (wo *workOrder) String() string {
	var opName, s string
	switch wo.op {
	case opPut, opPutShard:
		opName = opLabelPut
	case opGet:
		opName = opLabelGet
	case opPutMultipart:
		opName = opLabelMPU
	case opUpdateExisting:
		opName = "GET-PUT(new-version)"
	case opGetBatch:
		opName = opLabelGBT
		if wo.moss != nil && len(wo.moss.In) > 0 {
			s = ", batch " + strconv.Itoa(len(wo.moss.In))
		}
	case opGetMpdStream:
		opName = "GET-MPDSTREAM"
	}
	cname := runParams.bck.Cname(wo.objName)
	if wo.start == 0 {
		return fmt.Sprintf("wo[%s %s%s]", opName, cname, s)
	}
	lat := time.Duration(wo.end - wo.start)
	return fmt.Sprintf("wo[%s %s, %v, size: %d%s]", opName, cname, lat, wo.size, s)
}

// returns true based on the given PUT percentage (0-100)
// uses totalWOs counter with xoshiro256 hash for deterministic, well-distributed decisions
func shouldUsePercentage(pct int) bool {
	if pct <= 0 {
		return false
	}
	if pct >= 100 {
		return true
	}
	v := xoshiro256.Hash(totalWOs) % 100
	return v < uint64(pct)
}

//
// within bucket conversions: {objname[, archpath]} <=> FQN
//

const (
	archSepB = '\x00'
	archSepS = "\x00"
)

func encodeArchName(objName, archpath string) string {
	if archpath == "" {
		return objName
	}
	debug.AssertFunc(func() bool { return !strings.ContainsRune(objName, archSepB) })
	debug.AssertFunc(func() bool { return !strings.ContainsRune(archpath, archSepB) })
	return objName + archSepS + archpath
}

func decodeArchName(s string) (objName, archpath string) {
	before, after, ok := strings.Cut(s, archSepS)
	if !ok {
		return s, ""
	}
	return before, after
}
