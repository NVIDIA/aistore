// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tarch"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

// [TODO]
// - get-batch() to return something other than .tar
// - multi-node (rm 'Skipf(max-targets)')

const (
	mossMissingPrefix = "missing-"
	mossMissingSuffix = ".nonexistent"
	mossMissingRatio  = 3 // as in: every 3rd
)

type mossConfig struct {
	inputFormat        string // AIStore to read (and serialize) plain objects or sharded files ("" defaults to plain)
	outputFormat       string // AIStore to return result as TAR or any other supported serialization format ("" defaults to TAR)
	continueOnErr      bool   // GetBatch ContinueOnErr flag
	onlyObjName        bool   // GetBatch OnlyObjName flag
	withMissing        bool   // inject missing objects
	nested             bool   // subdirs in archives
	streaming          bool   // streaming GET (w/ no out-of-band apc.MossResp metadata)
	emptyDefaultBucket bool   // use empty default bucket, specify bucket (or multiple different buckets) explicitly via `apc.MossIn` entries
	uname              bool   // specify bucket via `apc.MossIn.Uname` (and nothing else)
	// idx: shard-index state at moss-GET time (TAR input only; no-op otherwise)
	//   "" / "none" — no index; sequential scan
	//   "fresh"     — index built and matching; fast-path seek
	//   "stale"     — index built, then archives re-PUT with fresh seed; IsStale + fallback
	idx string
}

func (c *mossConfig) name() (s string) {
	s = "plain"
	if c.inputFormat != "" {
		s = c.inputFormat
	}
	if c.streaming {
		s += "/streaming"
	}
	if c.continueOnErr {
		s += "/continue-on-err"
	}
	if c.onlyObjName {
		s += "/only-objname"
	}
	if c.withMissing {
		s += "/with-missing"
	}
	if c.nested {
		s += "/nested"
	}
	if c.uname {
		s += "/uname"
	}
	if c.emptyDefaultBucket {
		s += "/empty-default-bck"
	}
	if c.idx != "" && c.idx != "none" {
		s += "/idx=" + c.idx
	}
	if c.outputFormat != "" {
		s += "=>" + c.outputFormat
	}
	return s
}

// [NOTE]
// Compressed archives may vary slightly in size when identical requests are processed
// by different AIS targets due to compression: timing, buffer states, and metadata differences.
// Allow 1% tolerance for compressed TAR formats while requiring exact equality for the rest.
func equalSize(outputFormat string, size1, size2 int) bool {
	switch outputFormat {
	case archive.ExtTgz, archive.ExtTarGz, archive.ExtTarLz4:
		if size1 == size2 {
			return true
		}
		d := size1 - size2
		if d < 0 {
			d = -d
		}
		return d*100 < min(size1, size2)
	default:
		return size1 == size2
	}
}

// Helper function to get the default bucket for API calls
func getDefaultBucket(m *ioContext, test *mossConfig) cmn.Bck {
	if test.emptyDefaultBucket {
		return cmn.Bck{} // Empty bucket
	}
	return m.bck // Use the existing bucket
}

// specify bucket on a per-entry basis, if need be
func (c *mossConfig) setBck(in *apc.MossIn, bck cmn.Bck) {
	switch {
	case c.uname:
		in.Uname = string(bck.MakeUname(""))
	case c.emptyDefaultBucket:
		in.Bucket = bck.Name
		in.Provider = bck.Provider
	}
}

func TestMoss(t *testing.T) {
	var (
		numPlainObjs = 300 // plain objects to create
		numArchives  = 100 // num shards to create
		numInArch    = 20  // files per archive (shard)
		fileSize     = 128 * cos.KiB
	)
	if testing.Short() {
		numPlainObjs = 50
		numArchives = 10
		numInArch = 10
		fileSize = cos.KiB
	}

	tests := []mossConfig{
		// (multi-part w/ out-of-band metadata; read objects) tests
		{inputFormat: "", continueOnErr: false, onlyObjName: false},
		{inputFormat: "", continueOnErr: true, onlyObjName: false},
		{inputFormat: "", continueOnErr: true, onlyObjName: true},
		{inputFormat: "", continueOnErr: true, onlyObjName: false, withMissing: true},

		// (multi-part w/ out-of-band metadata; read from archives (shards)) tests
		{inputFormat: archive.ExtTar, continueOnErr: false, onlyObjName: false},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, withMissing: true},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: true, withMissing: true},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, nested: true},
		{inputFormat: archive.ExtTgz, continueOnErr: true, onlyObjName: false, withMissing: true},
		{inputFormat: archive.ExtZip, continueOnErr: false, onlyObjName: false, nested: true},

		// (multi-part; read plain objects and format output as something other than TAR)
		{inputFormat: "", outputFormat: archive.ExtTgz, continueOnErr: false, onlyObjName: false},
		{inputFormat: "", outputFormat: archive.ExtTgz, continueOnErr: true, onlyObjName: false, withMissing: true},
		{inputFormat: "", outputFormat: archive.ExtZip, continueOnErr: false, onlyObjName: true},
		{inputFormat: "", outputFormat: archive.ExtTarLz4, continueOnErr: true, onlyObjName: true, withMissing: true},

		// (multi-part; read archived files and format output as specified)
		{inputFormat: archive.ExtTar, outputFormat: archive.ExtTgz, continueOnErr: false, onlyObjName: false},
		{inputFormat: archive.ExtTgz, outputFormat: archive.ExtTgz, continueOnErr: true, onlyObjName: false, withMissing: true},
		{inputFormat: archive.ExtTar, outputFormat: archive.ExtZip, continueOnErr: false, onlyObjName: true},

		// (streaming; read objects) tests
		{inputFormat: "", streaming: true},
		{inputFormat: "", continueOnErr: true, withMissing: true, streaming: true},
		{inputFormat: "", continueOnErr: true, onlyObjName: true, withMissing: true, streaming: true},
		{inputFormat: archive.ExtTgz, continueOnErr: true, onlyObjName: false, withMissing: true, streaming: true},

		// (streaming, read from archives (shards)) tests
		{inputFormat: archive.ExtTar, streaming: true},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, withMissing: true, streaming: true},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: true, withMissing: true, streaming: true},
		{inputFormat: archive.ExtZip, continueOnErr: false, onlyObjName: false, nested: true, streaming: true},

		// (streaming; read plain objects and format output as something other than TAR)
		{inputFormat: "", outputFormat: archive.ExtTgz, streaming: true},
		{inputFormat: "", outputFormat: archive.ExtTarLz4, continueOnErr: true, withMissing: true, streaming: true},
		{inputFormat: "", outputFormat: archive.ExtZip, continueOnErr: true, onlyObjName: true, withMissing: true, streaming: true},

		// (streaming; read from shards and format output as ...)
		{inputFormat: archive.ExtTar, outputFormat: archive.ExtTgz, streaming: true},
		{inputFormat: archive.ExtTar, outputFormat: archive.ExtTarLz4, continueOnErr: true, withMissing: true, streaming: true},
		{inputFormat: archive.ExtTarLz4, outputFormat: archive.ExtZip, continueOnErr: true, onlyObjName: true, withMissing: true, streaming: true},

		// Indexed TAR variants: exercise NewArchpathReader's shard-index paths in moss.
		// "fresh" hits the fast-path seek; "stale" hits IsStale + fallback to scan.
		// Output must be byte-identical to the non-indexed counterparts in both modes.
		{inputFormat: archive.ExtTar, continueOnErr: false, onlyObjName: false, idx: "fresh"},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, withMissing: true, idx: "fresh"},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, nested: true, idx: "fresh"},
		{inputFormat: archive.ExtTar, streaming: true, idx: "fresh"},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, withMissing: true, streaming: true, idx: "fresh"},
		{inputFormat: archive.ExtTar, continueOnErr: false, onlyObjName: false, idx: "stale"},
		{inputFormat: archive.ExtTar, streaming: true, idx: "stale"},

		// NEW: Test case - empty default bucket with explicit bucket specification in each entry
		{inputFormat: "", continueOnErr: false, onlyObjName: false, emptyDefaultBucket: true},
		{inputFormat: "", continueOnErr: true, onlyObjName: false, emptyDefaultBucket: true},
		{inputFormat: "", continueOnErr: true, onlyObjName: true, emptyDefaultBucket: true},
		{inputFormat: "", continueOnErr: true, onlyObjName: false, withMissing: true, emptyDefaultBucket: true},

		// Test with archives too
		{inputFormat: archive.ExtTar, continueOnErr: false, onlyObjName: false, emptyDefaultBucket: true},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, withMissing: true, emptyDefaultBucket: true},

		// Streaming with empty default bucket
		{inputFormat: "", streaming: true, emptyDefaultBucket: true},
		{inputFormat: "", continueOnErr: true, withMissing: true, streaming: true, emptyDefaultBucket: true},
		{inputFormat: archive.ExtTar, streaming: true, emptyDefaultBucket: true},
		{inputFormat: archive.ExtTar, continueOnErr: true, onlyObjName: false, withMissing: true, streaming: true, emptyDefaultBucket: true},

		// Uname in each entry, with and without default bucket
		{inputFormat: "", uname: true},
		{inputFormat: "", continueOnErr: true, withMissing: true, uname: true, emptyDefaultBucket: true},
		{inputFormat: "", continueOnErr: true, onlyObjName: true, uname: true, emptyDefaultBucket: true},
		{inputFormat: archive.ExtTar, continueOnErr: true, withMissing: true, uname: true, emptyDefaultBucket: true},
		{inputFormat: "", streaming: true, uname: true, emptyDefaultBucket: true},
		{inputFormat: archive.ExtTar, streaming: true, uname: true},
	}

	t.Cleanup(stopMossJobs) // in re: ErrLimitedCoexistence

	oconfig := tools.GetClusterConfig(t)

	t.Cleanup(func() {
		s := strconv.Itoa(oconfig.GetBatch.MaxSoftErrs)
		tools.SetClusterConfig(t, cos.StrKVs{"get_batch.max_soft_errs": s})
	})

	for _, test := range tests {
		t.Run(test.name(), func(t *testing.T) {
			m := ioContext{
				t:        t,
				bck:      cmn.Bck{Name: trand.String(15), Provider: apc.AIS},
				fileSize: uint64(fileSize),
				prefix:   "moss/",
				ordered:  true,
			}

			// randomize file sizes
			if fileSize > 10 {
				m.fileSizeRange[0] = m.fileSize - m.fileSize/2
				m.fileSizeRange[1] = m.fileSize + m.fileSize/2
			}

			tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)
			m.init(true /*cleanup*/)

			// when injecting missing entries:
			// - compute expected soft errors
			// - update 'get_batch.max_soft_errs' config
			if test.withMissing {
				var n int
				if test.inputFormat == "" {
					// start with numPlainObjs and inject missing -
					// every mossMissingRatio-th entry.
					n = numPlainObjs
				} else {
					// the name must be self-explanatory
					n = numArchives * _numPerArchToRequest(numInArch)
				}

				limit := cos.DivRound(n, mossMissingRatio) + 1
				s := strconv.Itoa(limit)
				tools.SetClusterConfig(t, cos.StrKVs{"get_batch.max_soft_errs": s})
				tlog.Logfln("Set get_batch.max_soft_errs=%s", s)
			}
			if test.inputFormat == "" {
				testMossPlainObjects(t, &m, &test, numPlainObjs)
			} else {
				testMossArchives(t, &m, &test, numArchives, numInArch)
			}
		})
	}
}

func stopMossJobs() {
	time.Sleep(time.Second >> 1)
	flt := xact.ArgsMsg{Kind: apc.ActGetBatch}
	fmt.Fprintln(os.Stdout)
	tlog.Logfln("Stopping all (idle) '%s' jobs...", apc.ActGetBatch)
	api.AbortXaction(baseParams, &flt)
	time.Sleep(time.Second >> 1)
}

func testMossPlainObjects(t *testing.T, m *ioContext, test *mossConfig, numObjs int) {
	m.num = numObjs
	m.puts()

	// Build MossIn
	mossIn := make([]apc.MossIn, 0, numObjs)
	for i := range numObjs {
		entry := apc.MossIn{
			ObjName: m.objNames[i],
			Opaque:  []byte(cos.GenTie()),
		}

		test.setBck(&entry, m.bck)

		mossIn = append(mossIn, entry)
	}

	// Inject missing objects if requested
	if test.withMissing {
		originalEntries := mossIn
		mossIn = make([]apc.MossIn, 0, len(originalEntries)+len(originalEntries)/mossMissingRatio)

		for i, entry := range originalEntries {
			mossIn = append(mossIn, entry)
			if i%mossMissingRatio == 0 {
				missingEntry := apc.MossIn{
					ObjName: mossMissingPrefix + trand.String(8),
				}
				test.setBck(&missingEntry, m.bck) // same as above
				mossIn = append(mossIn, missingEntry)
			}
		}
	}

	if test.streaming {
		testMossStreaming(t, m, test, mossIn)
	} else {
		testMossMultipart(t, m, test, mossIn)
	}
}

func _numPerArchToRequest(numInArch int) int { return max(numInArch/5, 3) }

func testMossArchives(t *testing.T, m *ioContext, test *mossConfig, numArchives, numInArch int) {
	// Track actual files created in each archive for accurate retrieval
	type archiveInfo struct {
		name      string
		filePaths []string
	}

	// Collect all archive info
	archives := make([]archiveInfo, 0, numArchives)

	// Create archives
	var (
		errCh      = make(chan error, numArchives)
		wg         = cos.NewLimitedWaitGroup(10, 0)
		archInfoCh = make(chan archiveInfo, numArchives)
	)
	for i := range numArchives {
		archName := fmt.Sprintf("archive%02d%s", i, test.inputFormat)

		wg.Add(1)
		go func(archName string) {
			randomNames, err := _createMossArch(m, test, archName, numInArch)
			if err != nil {
				errCh <- err
			} else {
				archInfoCh <- archiveInfo{
					name:      archName,
					filePaths: randomNames,
				}
			}
			wg.Done()
		}(archName)
	}

	wg.Wait()
	close(archInfoCh)
	tassert.SelectErr(t, errCh, "create and upload archives", true)

	// Collect all archive info
	for info := range archInfoCh {
		archives = append(archives, info)
	}

	// Optionally index the shards, and optionally re-PUT with different bytes
	// to make the index stale. moss must produce byte-identical output in all
	// three modes (none/fresh/stale) — none hits sequential scan, fresh hits
	// the fast-path seek, stale hits IsStale + fallback to scan.
	if test.idx == "fresh" || test.idx == "stale" {
		bp := tools.BaseAPIParams(m.proxyURL)
		idxRunAndWait(t, bp, m.bck, &apc.IndexShardMsg{})
	}
	if test.idx == "stale" {
		// re-PUT each archive with a different seed → different bytes, same
		// names. HasShardIdx preserved by PUT; new cksum != indexed cksum =>
		// IsStale fires; moss falls back to sequential scan.
		for _, archInfo := range archives {
			_, err := _createMossArchSeeded(m, test, archInfo.name, numInArch, uint64(time.Now().UnixNano()))
			tassert.CheckFatal(t, err)
		}
	}

	// Build apc.MossIn entries
	var mossIn []apc.MossIn
	for _, archInfo := range archives {
		// Add a few files from each archive
		numToRequest := min(len(archInfo.filePaths), _numPerArchToRequest(numInArch))
		for j := range numToRequest {
			entry := apc.MossIn{
				ObjName:  archInfo.name,
				ArchPath: archInfo.filePaths[j],
				Opaque:   []byte(cos.GenTie()),
			}

			test.setBck(&entry, m.bck)

			mossIn = append(mossIn, entry)
		}
	}

	// Inject missing archive paths if requested
	if test.withMissing {
		for i := range mossIn {
			if i%mossMissingRatio == 0 {
				mossIn[i].ArchPath = trand.String(8) + mossMissingSuffix
			}
		}
	}
	if test.streaming {
		testMossStreaming(t, m, test, mossIn)
	} else {
		testMossMultipart(t, m, test, mossIn)
	}
}

func _createMossArch(m *ioContext, test *mossConfig, archName string, numInArch int) ([]string, error) {
	return _createMossArchSeeded(m, test, archName, numInArch, 1 /*deterministic*/)
}

func _createMossArchSeeded(m *ioContext, test *mossConfig, archName string, numInArch int, seed uint64) ([]string, error) {
	// 1) generate filenames for archive content
	randomNames := make([]string, 0, numInArch)
	for j := range numInArch {
		name := fmt.Sprintf("file%d.txt", j)
		if test.nested {
			// Use deterministic directory assignment
			dirs := []string{"a", "b", "c", "a/b", "a/c", "b/c"}
			dir := dirs[j%len(dirs)] // deterministic, not random
			name = dir + "/" + name
		}
		randomNames = append(randomNames, name)
	}

	// 2) build shard in-memory via SG reader
	sgl := memsys.PageMM().NewSGL(0)
	defer sgl.Free() // free after PUT

	arg := &readers.Arg{
		Type:      readers.SG,
		SGL:       sgl,
		CksumType: cos.ChecksumNone,
		Arch: &readers.Arch{
			Mime:      test.inputFormat, // e.g., archive.ExtTar/ExtTgz/ExtZip
			TarFormat: tar.FormatUnknown,
			MinSize:   int64(m.fileSize), // fixed per-entry size
			MaxSize:   int64(m.fileSize),
			Seed:      seed,
			Num:       numInArch,
			Names:     randomNames, // use explicit names
		},
	}
	reader, err := readers.New(arg)
	if err != nil {
		return nil, err
	}

	// 3) PUT
	bp := tools.BaseAPIParams(m.proxyURL)
	putArgs := api.PutArgs{
		BaseParams: bp,
		Bck:        m.bck,
		ObjName:    archName,
		Cksum:      reader.Cksum(),
		Reader:     reader,
	}
	_, err = api.PutObject(&putArgs)
	return randomNames, err
}

func testMossMultipart(t *testing.T, m *ioContext, test *mossConfig, mossIn []apc.MossIn) {
	type result struct {
		resp     apc.MossResp
		err      error
		duration time.Duration
		tarSize  int
		tarData  []byte
	}

	// Concurrency settings
	numConcurrentCalls := 5
	if testing.Short() {
		numConcurrentCalls = 2
	}

	tlog.Logfln("GetBatch: %d objects, %d concurrent calls, continueOnErr=%t, onlyObjName=%t, withMissing=%t",
		len(mossIn), numConcurrentCalls, test.continueOnErr, test.onlyObjName, test.withMissing)

	// Prepare apc.MossReq
	req := &apc.MossReq{
		In:            mossIn,
		ContinueOnErr: test.continueOnErr,
		OnlyObjName:   test.onlyObjName,
		StreamingGet:  false,
		OutputFormat:  test.outputFormat,
	}

	// Execute concurrent GetBatch calls
	var (
		results    = make([]result, numConcurrentCalls)
		wg         sync.WaitGroup
		baseParams = tools.BaseAPIParams(m.proxyURL)
		start      = mono.NanoTime()
	)
	for i := range numConcurrentCalls {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var (
				callStart = mono.NanoTime()
				buf       strings.Builder
			)
			resp, err := api.GetBatch(baseParams, getDefaultBucket(m, test), req, &buf)
			callDuration := mono.Since(callStart)

			tarData := []byte(buf.String())
			results[idx] = result{
				resp:     resp,
				err:      err,
				duration: callDuration,
				tarSize:  len(tarData),
				tarData:  tarData,
			}
		}(i)
	}

	wg.Wait()
	totalDuration := mono.Since(start)

	// Log latencies
	var (
		successCount, errorCount int
		totalTarSize             int64
		minDuration, maxDuration time.Duration
		sumDuration              time.Duration
	)
	minDuration = time.Hour // initialize to large value

	for i, result := range results {
		if result.err != nil {
			errorCount++
			tlog.Logfln("  Call %d: ERROR in %v - %v", i, result.duration, result.err)
		} else {
			successCount++
			totalTarSize += int64(result.tarSize)
			sumDuration += result.duration
			if result.duration < minDuration {
				minDuration = result.duration
			}
			if result.duration > maxDuration {
				maxDuration = result.duration
			}
		}
	}

	tassert.Fatalf(t, successCount > 0, "Expected at least some GetBatch calls to succeed (multipart mode)")

	avgDuration := sumDuration / time.Duration(successCount)
	tlog.Logfln("GetBatch micro-bench: total=%v, min=%v, max=%v, avg=%v",
		totalDuration, minDuration, maxDuration, avgDuration)
	tlog.Logfln("Success: %d/%d calls, Total TAR: %s",
		successCount, numConcurrentCalls, cos.IEC(totalTarSize, 2))

	// Find first successful result for validation
	var firstSuccess *result
	for i := range results {
		if results[i].err == nil {
			firstSuccess = &results[i]
			break
		}
	}

	if test.withMissing && !test.continueOnErr {
		tassert.Errorf(t, errorCount > 0, "Expected GetBatch calls to fail but they succeeded")
		return
	}

	tassert.Fatalf(t, firstSuccess != nil, "Expected at least one successful call")

	tassert.Fatalf(t, len(firstSuccess.resp.Out) == len(mossIn),
		"Expected %d results, got %d", len(mossIn), len(firstSuccess.resp.Out))

	// Count success/error
	var objSuccessCount, objErrorCount int
	for i, objResult := range firstSuccess.resp.Out {
		if objResult.ErrMsg != "" {
			objErrorCount++
		} else {
			objSuccessCount++
			// Validate successful entries
			if test.onlyObjName {
				tassert.Errorf(t, objResult.ObjName != "", "Missing ObjName in result")
			}
			tassert.Errorf(t, objResult.Size > 0, "Expected positive size but got %d for %s",
				objResult.Size, mossIn[i].ObjName)
		}
	}

	// Validate error expectations
	if test.withMissing && test.continueOnErr {
		tassert.Fatalf(t, objErrorCount > 0, "Expected some object errors but got none")
		tassert.Fatalf(t, objSuccessCount > 0, "Expected some object successes but got none")
		tlog.Logfln("Object results: %d success, %d errors", objSuccessCount, objErrorCount)
	} else {
		// No missing files expected - all should succeed
		for i, objResult := range firstSuccess.resp.Out {
			tassert.Errorf(t, objResult.ErrMsg == "", "Unexpected error for %s: %s",
				mossIn[i].ObjName, objResult.ErrMsg)
		}
	}

	// Always validate TAR contents for successful responses
	validateTarMultipartWithArchive(t, m.bck, req, firstSuccess.resp, bytes.NewReader(firstSuccess.tarData), len(firstSuccess.tarData))

	// Validate consistency across concurrent calls
	for i := 1; i < len(results); i++ {
		if results[i].err == nil {
			tassert.Errorf(t, len(results[i].resp.Out) == len(firstSuccess.resp.Out),
				"Inconsistent result count between concurrent calls")
			tassert.Errorf(t, equalSize(test.outputFormat, firstSuccess.tarSize, results[i].tarSize),
				"Inconsistent TAR size between concurrent calls: %d vs %d",
				results[i].tarSize, firstSuccess.tarSize)
		}
	}
}

// Helper function to determine if a file is expected to be missing based on request patterns
func isMissingFile(mossIn *apc.MossIn) bool {
	// Missing objects have "missing-" prefix
	if strings.HasPrefix(mossIn.ObjName, mossMissingPrefix) {
		return true
	}
	// Missing archive paths have ".nonexistent" suffix
	return mossIn.ArchPath != "" && strings.HasSuffix(mossIn.ArchPath, mossMissingSuffix)
}

func testMossStreaming(t *testing.T, m *ioContext, test *mossConfig, mossIn []apc.MossIn) {
	type streamResult struct {
		err      error
		duration time.Duration
		tarSize  int
		tarData  []byte
	}

	// Concurrency settings - same as multipart
	numConcurrentCalls := 5
	if testing.Short() {
		numConcurrentCalls = 2
	}

	tlog.Logfln("Streaming GetBatch: %d objects, %d concurrent calls, continueOnErr=%t, onlyObjName=%t, withMissing=%t",
		len(mossIn), numConcurrentCalls, test.continueOnErr, test.onlyObjName, test.withMissing)

	var (
		req = &apc.MossReq{
			In:            mossIn,
			ContinueOnErr: test.continueOnErr,
			OnlyObjName:   test.onlyObjName,
			StreamingGet:  true,
			OutputFormat:  test.outputFormat,
		}
		baseParams = tools.BaseAPIParams(m.proxyURL)
		results    = make([]streamResult, numConcurrentCalls)
		wg         sync.WaitGroup
		start      = mono.NanoTime()
	)

	// Execute concurrent streaming GetBatch calls
	for i := range numConcurrentCalls {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var (
				callStart = mono.NanoTime()
				buf       bytes.Buffer
			)
			_, err := api.GetBatch(baseParams, getDefaultBucket(m, test), req, &buf)
			callDuration := mono.Since(callStart)

			tarData := buf.Bytes()
			results[idx] = streamResult{
				err:      err,
				duration: callDuration,
				tarSize:  len(tarData),
				tarData:  tarData,
			}
		}(i)
	}

	wg.Wait()
	totalDuration := mono.Since(start)

	// Log latencies (compare w/ multipart)
	var (
		successCount, errorCount int
		totalTarSize             int64
		minDuration, maxDuration time.Duration
		sumDuration              time.Duration
	)
	minDuration = time.Hour // initialize to large value

	for i, result := range results {
		if result.err != nil {
			errorCount++
			tlog.Logfln("  Streaming Call %d: ERROR in %v - %v", i, result.duration, result.err)
		} else {
			successCount++
			totalTarSize += int64(result.tarSize)
			sumDuration += result.duration
			if result.duration < minDuration {
				minDuration = result.duration
			}
			if result.duration > maxDuration {
				maxDuration = result.duration
			}
		}
	}

	tassert.Fatalf(t, successCount > 0, "Expected at least some GetBatch calls to succeed (streaming mode)")
	avgDuration := sumDuration / time.Duration(successCount)

	tlog.Logfln("Streaming GetBatch micro-bench: total=%v, min=%v, max=%v, avg=%v",
		totalDuration, minDuration, maxDuration, avgDuration)
	tlog.Logfln("Streaming Success: %d/%d calls, Total TAR: %s",
		successCount, numConcurrentCalls, cos.IEC(totalTarSize, 2))

	// Validate results
	switch {
	case test.withMissing && !test.continueOnErr:
		// Should fail fast on first error
		tassert.Errorf(t, errorCount > 0, "Expected streaming GetBatch calls to fail but they succeeded")
	default:
		// Should succeed - validate first successful result with ORDER ENFORCEMENT
		var firstSuccess *streamResult
		for i := range results {
			if results[i].err == nil {
				firstSuccess = &results[i]
				break
			}
		}
		tassert.Fatalf(t, firstSuccess != nil, "Expected at least one successful streaming call")

		// NEW: Use positional validation instead of set-based validation
		validateTarStreamingWithArchive(t, m, req, bytes.NewReader(firstSuccess.tarData))

		// Validate consistency across concurrent calls
		for i := 1; i < len(results); i++ {
			if results[i].err == nil {
				tassert.Errorf(t, equalSize(test.outputFormat, firstSuccess.tarSize, results[i].tarSize),
					"Inconsistent TAR size between concurrent streaming calls: %d vs %d",
					results[i].tarSize, firstSuccess.tarSize)
			}
		}
	}
}

//
// --------------------------------------------
//

// Enhanced validation using cmn/archive package for proper format support

// Archive validation callback for collecting TAR entries
type tarValidationCallback struct {
	entries []tarEntry
	req     *apc.MossReq
	resp    *apc.MossResp // nil for streaming validation
	t       *testing.T
	mode    string // "multipart" or "streaming"
}

type tarEntry struct {
	name string
	size int64
	data []byte // only populated for multipart validation
}

// Implement archive.ArchRCB interface
func (cb *tarValidationCallback) Call(filename string, reader cos.ReadCloseSizer, _ any) (bool, error) {
	entry := tarEntry{
		name: filename,
		size: reader.Size(),
	}

	// For multipart validation, read the data to validate content
	if cb.mode == "multipart" {
		data, err := io.ReadAll(reader)
		if err != nil {
			return true, fmt.Errorf("failed to read TAR entry %s: %w", filename, err)
		}
		entry.data = data

		// Validate data length matches size
		if len(data) != int(entry.size) {
			return true, fmt.Errorf("data length mismatch for %s: expected %d, got %d",
				filename, entry.size, len(data))
		}
	} else {
		// For streaming validation, just discard data (we only care about names and order)
		_, _ = io.Copy(io.Discard, reader)
	}

	cb.entries = append(cb.entries, entry)
	return false, nil // continue processing
}

// Enhanced TAR validation for multipart
func validateTarMultipartWithArchive(t *testing.T, bck cmn.Bck, req *apc.MossReq, resp apc.MossResp, tarReader io.Reader, tarSize int) {
	tlog.Logln("Validating TAR contents with archive package: " + cos.IEC(int64(tarSize), 2))

	// Determine archive format - default to plain TAR if not specified
	format := req.OutputFormat
	if format == "" {
		format = archive.ExtTar
	}

	// Create archive reader with proper format detection
	ar, err := archive.NewReader(format, tarReader, int64(tarSize))
	tassert.CheckFatal(t, err)

	// Create validation callback
	callback := &tarValidationCallback{
		entries: make([]tarEntry, 0, len(req.In)),
		req:     req,
		resp:    &resp,
		t:       t,
		mode:    "multipart",
	}

	// Process all TAR entries
	err = ar.ReadUntil(callback, cos.EmptyMatchAll, "")
	tassert.CheckFatal(t, err)

	// Contract validation: same number of entries
	tassert.Fatalf(t, len(callback.entries) == len(resp.Out),
		"TAR entries (%d) != MossResp entries (%d)", len(callback.entries), len(resp.Out))

	// Contract validation: precise order - validate each position
	for i := range resp.Out {
		var (
			expectedName string
			mossOut      = &resp.Out[i]
			tarEntry     = &callback.entries[i]
		)
		// tlog.Logfln("DEBUG: mossOut.Bucket = %q, ObjName = %q", mossOut.Bucket, mossOut.ObjName)

		// Calculate expected name based on onlyObjName setting
		if req.OnlyObjName {
			expectedName = mossOut.ObjName
			if mossOut.ArchPath != "" {
				expectedName += "/" + mossOut.ArchPath
			}
		} else {
			expectedName = mossOut.Bucket + "/" + mossOut.ObjName
			if mossOut.ArchPath != "" {
				expectedName += "/" + mossOut.ArchPath
			}
		}

		// Determine missing status
		var (
			mossIn    = &req.In[i]
			isMissing = isMissingFile(mossIn)
		)
		tassert.Errorf(t, mossOut.ObjName == mossIn.ObjName && mossOut.ArchPath == mossIn.ArchPath,
			"name mismatch at position %d: in %+v, out %+v", i, mossIn, mossOut)
		tassert.Errorf(t, mossOut.Bucket == bck.Name && mossOut.Provider == bck.Provider,
			"bucket mismatch at position %d: expected %s, out %+v", i, bck.Cname(""), mossOut)
		if isMissing {
			expectedName = apc.MossMissingDir + "/" + expectedName
		}

		// Enforce ordering contract: tarEntries[i] must match req.In[i]
		tassert.Errorf(t, tarEntry.name == expectedName,
			"Order violation at position %d: expected '%s', got '%s'", i, expectedName, tarEntry.name)

		// Additional validation based on file type
		if isMissing {
			// Missing files should have zero size in TAR
			tassert.Errorf(t, tarEntry.size == 0,
				"Missing file should have zero size, got %d for %s", tarEntry.size, tarEntry.name)
			// Missing files should have zero content length
			tassert.Errorf(t, len(tarEntry.data) == 0,
				"Missing file should have zero content, got %d bytes for %s", len(tarEntry.data), tarEntry.name)
		} else {
			// Valid files: validate size contract
			tassert.Errorf(t, mossOut.Size == tarEntry.size,
				"Size mismatch for %s: MossOut.Size=%d, TAR size=%d",
				mossOut.ObjName, mossOut.Size, tarEntry.size)

			// Size should be positive for valid files
			tassert.Errorf(t, mossOut.Size > 0, "Expected positive size but got %d", mossOut.Size)
		}

		// Opaque must be identical
		tassert.Errorf(t, bytes.Equal(mossOut.Opaque, mossIn.Opaque),
			"Opaque mismatch for %s: MossOut.Opaque=%s, MossIn.Opaque=%s",
			mossOut.ObjName, cos.BHead(mossOut.Opaque), cos.BHead(mossIn.Opaque))
	}

	tlog.Logfln("Archive validation passed: %d entries, correct order and naming (format: %s)",
		len(callback.entries), format)
}

// Enhanced streaming validation
func validateTarStreamingWithArchive(t *testing.T, m *ioContext, req *apc.MossReq, tarReader io.Reader) {
	// Determine archive format
	format := req.OutputFormat
	if format == "" {
		format = archive.ExtTar
	}

	// Create archive reader - for streaming we need to read all data first to get size
	tarData, err := io.ReadAll(tarReader)
	tassert.CheckFatal(t, err)

	ar, err := archive.NewReader(format, bytes.NewReader(tarData), int64(len(tarData)))
	tassert.CheckFatal(t, err)

	// Create validation callback for streaming (no data reading)
	callback := &tarValidationCallback{
		entries: make([]tarEntry, 0, len(req.In)),
		req:     req,
		resp:    nil, // streaming has no response metadata
		t:       t,
		mode:    "streaming",
	}

	// Process all TAR entries
	err = ar.ReadUntil(callback, cos.EmptyMatchAll, "")
	tassert.CheckFatal(t, err)

	// Build expected entries in order from request (same logic as before)
	expectedEntries := make([]string, 0, len(req.In))
	for i := range req.In {
		var (
			expectedName string
			mossIn       = &req.In[i]
		)

		// Calculate expected name based on onlyObjName setting
		if req.OnlyObjName {
			expectedName = mossIn.ObjName
			if mossIn.ArchPath != "" {
				expectedName += "/" + mossIn.ArchPath
			}
		} else {
			expectedName = m.bck.Name + "/" + mossIn.ObjName
			if mossIn.ArchPath != "" {
				expectedName += "/" + mossIn.ArchPath
			}
		}

		// Handle missing files
		if isMissingFile(mossIn) {
			expectedName = apc.MossMissingDir + "/" + expectedName
		}

		expectedEntries = append(expectedEntries, expectedName)
	}

	// Validate count matches expected
	tassert.Fatalf(t, len(callback.entries) == len(expectedEntries),
		"TAR entry count mismatch: expected %d, got %d", len(expectedEntries), len(callback.entries))

	// Validate precise positional order
	for i, expectedName := range expectedEntries {
		actualName := callback.entries[i].name
		tassert.Errorf(t, actualName == expectedName,
			"Streaming order violation at position %d: expected '%s', got '%s'", i, expectedName, actualName)
	}

	tlog.Logfln("Streaming archive validation passed: %d entries, correct order (format: %s)",
		len(callback.entries), format)
}

func TestGetBatchStream_DrainTar(t *testing.T) {
	proxyURL := tools.GetPrimaryURL()
	bp := tools.BaseAPIParams(proxyURL)

	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// few objects
	names := []string{"s1", "s2", "sbig", "s3"}
	sizes := []int64{8*cos.KiB + 123, 12*cos.KiB + 456, 3*cos.MiB + 789, 4*cos.KiB + 0xabc}
	for i, n := range names {
		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: sizes[i], CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)

		_, err = api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        bck,
			ObjName:    n,
			Reader:     reader,
		})
		tassert.CheckFatal(t, err)
	}

	// Build Moss request.
	in := make([]apc.MossIn, 0, len(names))
	for _, n := range names {
		in = append(in, apc.MossIn{ObjName: n})
	}
	// prep. tarch.DrainVerify
	var (
		wantNames = make([]string, len(in))
		sum       int64
	)
	for i, n := range names {
		wantNames[i] = path.Join(bck.Name, n) // NOTE: must be api/ml.go documented naming
		sum += sizes[i]
	}

	// TAR is the default output format
	for _, test := range []struct{ of, mime string }{{"", archive.ExtTar}, {cos.ContentGzip, archive.ExtTgz}} {
		t.Run(test.mime, func(t *testing.T) {
			req := &apc.MossReq{In: in, StreamingGet: true, OutputFormat: test.of}
			rc, _, err := api.GetBatchStream(bp, bck, req)
			tassert.CheckFatal(t, err)
			defer rc.Close()

			ar, err := archive.NewReader(test.mime, rc)
			tassert.CheckFatal(t, err)

			drain := tarch.NewDrainVerify(t, wantNames, sizes)
			err = ar.ReadUntil(drain, "" /*match all*/, cos.EmptyMatchAll)
			tassert.CheckFatal(t, err)
		})
	}
}

//
// --------------------------------------------
// get-batch: ranged reads (apc.MossIn Start/Length), including open-ended (-1)
//

func _rngBytes(size int, seed byte) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i) + seed
	}
	return b
}

// read all archive entries (name, size, data) in order
func _rngEntries(t *testing.T, format string, data []byte) []tarEntry {
	if format == "" {
		format = archive.ExtTar
	}
	ar, err := archive.NewReader(format, bytes.NewReader(data), int64(len(data)))
	tassert.CheckFatal(t, err)
	cb := &tarValidationCallback{mode: "multipart", t: t}
	tassert.CheckFatal(t, ar.ReadUntil(cb, cos.EmptyMatchAll, ""))
	return cb.entries
}

// build an in-memory shard (TAR/TGZ/ZIP) from name->content; content is known for verification
func _rngMkShard(t *testing.T, ext string, files map[string][]byte) []byte {
	var buf bytes.Buffer
	aw := archive.NewWriter(ext, &buf, nil, &archive.Opts{TarFormat: tar.FormatUnknown})
	for name, data := range files {
		err := aw.Write(name, cos.SimpleOAH{Size: int64(len(data))}, bytes.NewReader(data))
		tassert.CheckFatal(t, err)
	}
	tassert.CheckFatal(t, aw.Fini())
	return buf.Bytes()
}

// TestMossRangeReadSmoke byte-verifies ranged GetBatch reads across permutations: plain-object vs
// archived-file ranges, input/output formats, multipart vs streaming, mono vs large objects, and
// mixed range forms (mid-object, leading, open-ended -1, whole-object).
func TestMossRangeReadSmoke(t *testing.T) {
	proxyURL := tools.GetPrimaryURL()
	bp := tools.BaseAPIParams(proxyURL)
	t.Cleanup(stopMossJobs)

	numObjs := 100
	if testing.Short() {
		numObjs = 20
	}

	cases := []struct {
		desc         string
		inputFormat  string // "" => plain-object range; else shard ext => archived-file range
		outputFormat string // "" => .tar
		streaming    bool
		count        int
		objSize      int // plain-object size (ignored for archived cases)
	}{
		{"plain/mono => tar (multipart)", "", "", false, numObjs, 4 * cos.KiB},
		{"plain/mono => tar (streaming)", "", "", true, numObjs, 4 * cos.KiB},
		{"plain/mono => tgz (multipart)", "", archive.ExtTgz, false, numObjs, 4 * cos.KiB},
		{"plain/mono => zip (multipart)", "", archive.ExtZip, false, numObjs, 4 * cos.KiB},
		{"plain/large => tar (multipart)", "", "", false, min(numObjs, 8), 2*cos.MiB + 17},
		{"arch:tar => tar (multipart)", archive.ExtTar, "", false, numObjs, 0},
		{"arch:tgz => tar (multipart)", archive.ExtTgz, "", false, numObjs, 0},
		{"arch:zip => tar (multipart)", archive.ExtZip, "", false, numObjs, 0},
		{"arch:tar => tgz (streaming)", archive.ExtTar, archive.ExtTgz, true, numObjs, 0},
	}

	for i := range cases {
		c := &cases[i]
		t.Run(c.desc, func(t *testing.T) {
			bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
			tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

			var (
				in    []apc.MossIn
				want  [][]byte
				names []string
			)

			// _rng builds a (MossIn, expected-bytes) pair from source bytes, rotating the range
			// form by index: mid-object range, leading range, open-ended (-1), whole object.
			_rng := func(j int, src []byte, mossIn *apc.MossIn) []byte {
				sz := int64(len(src))
				switch j % 4 {
				case 0: // mid-object bounded range
					mossIn.Start, mossIn.Length = sz/3, sz/4
					return src[mossIn.Start : mossIn.Start+mossIn.Length]
				case 1: // leading bounded range
					mossIn.Start, mossIn.Length = 0, sz/2
					return src[:mossIn.Length]
				case 2: // open-ended: from sz/3 to EOF
					mossIn.Start, mossIn.Length = sz/3, cos.ContentLengthUnknown
					return src[mossIn.Start:]
				default: // whole object (no range)
					return src
				}
			}

			for j := range c.count {
				if c.inputFormat == "" {
					// plain-object range
					data := _rngBytes(c.objSize, byte(j+1))
					objName := fmt.Sprintf("robj-%05d.bin", j)
					_, err := api.PutObject(&api.PutArgs{
						BaseParams: bp, Bck: bck, ObjName: objName, Reader: readers.NewBytes(data),
					})
					tassert.CheckFatal(t, err)

					mossIn := apc.MossIn{ObjName: objName}
					exp := _rng(j, data, &mossIn)
					in = append(in, mossIn)
					want = append(want, exp)
					names = append(names, bck.Name+"/"+objName)
				} else {
					// archived-file range
					fileName := "data/file.bin"
					fileData := _rngBytes(2*cos.KiB+j, byte(j+1))
					shard := _rngMkShard(t, c.inputFormat, map[string][]byte{fileName: fileData})
					shardName := fmt.Sprintf("rshard-%05d%s", j, c.inputFormat)
					_, err := api.PutObject(&api.PutArgs{
						BaseParams: bp, Bck: bck, ObjName: shardName, Reader: readers.NewBytes(shard),
					})
					tassert.CheckFatal(t, err)

					mossIn := apc.MossIn{ObjName: shardName, ArchPath: fileName}
					exp := _rng(j, fileData, &mossIn)
					in = append(in, mossIn)
					want = append(want, exp)
					names = append(names, bck.Name+"/"+shardName+"/"+fileName)
				}
			}

			outFmt := c.outputFormat
			if outFmt == "" {
				outFmt = archive.ExtTar
			}
			req := &apc.MossReq{In: in, OutputFormat: c.outputFormat, StreamingGet: c.streaming}

			var (
				tarData []byte
				resp    apc.MossResp
			)
			if c.streaming {
				rc, _, err := api.GetBatchStream(bp, bck, req)
				tassert.CheckFatal(t, err)
				tarData, err = io.ReadAll(rc)
				_ = rc.Close()
				tassert.CheckFatal(t, err)
			} else {
				var buf bytes.Buffer
				var err error
				resp, err = api.GetBatch(bp, bck, req, &buf)
				tassert.CheckFatal(t, err)
				tarData = buf.Bytes()
			}

			got := _rngEntries(t, outFmt, tarData)
			tassert.Fatalf(t, len(got) == len(in), "%s: tar entries=%d, want %d", c.desc, len(got), len(in))
			for j := range in {
				tassert.Errorf(t, got[j].name == names[j], "[%s] pos %d: name=%q, want %q", c.desc, j, got[j].name, names[j])
				tassert.Errorf(t, int(got[j].size) == len(want[j]), "[%s] pos %d: tar size=%d, want %d", c.desc, j, got[j].size, len(want[j]))
				tassert.Errorf(t, bytes.Equal(got[j].data, want[j]), "[%s] pos %d: range bytes mismatch", c.desc, j)
				if !c.streaming {
					tassert.Errorf(t, resp.Out[j].Size == int64(len(want[j])),
						"[%s] pos %d: MossOut.Size=%d, want %d", c.desc, j, resp.Out[j].Size, len(want[j]))
				}
			}
		})
	}
}

const mossZeroPrefix = "zerosize-"

// PUT body. cos.NopReader for the zero-size case - nothing to allocate or fill client-side.
func _mossBody(size int, seed byte) cos.ReadOpenCloser {
	if size == 0 {
		return cos.NopOpener(io.NopCloser(cos.NopReader(0)))
	}
	return readers.NewBytes(_rngBytes(size, seed))
}

// retrieve N plain objects, every other one zero-size, once per response mode
func TestMossZeroSizeObjects(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2})

	bp := tools.BaseAPIParams()
	t.Cleanup(stopMossJobs)

	numObjs := 1000
	if testing.Short() {
		numObjs = 100
	}
	const objSize = 4 * cos.KiB

	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)

	var (
		in       = make([]apc.MossIn, 0, numObjs)
		names    = make([]string, 0, numObjs)
		sizes    = make([]int, 0, numObjs)
		zeroName string
		numZero  int
	)
	for j := range numObjs {
		var size int
		if j%2 == 1 {
			size = objSize
		} else {
			numZero++
		}
		objName := fmt.Sprintf("%s%05d.bin", mossZeroPrefix, j)
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        bck,
			ObjName:    objName,
			Reader:     _mossBody(size, byte(j+1)),
			Size:       uint64(size),
		})
		tassert.CheckFatal(t, err)

		if size == 0 && zeroName == "" {
			zeroName = objName
		}
		in = append(in, apc.MossIn{ObjName: objName})
		names = append(names, bck.Name+"/"+objName)
		sizes = append(sizes, size)
	}

	// double-check: PUT must have actually produced a zero-size object
	op, err := api.HeadObjectV2(bp, bck, zeroName, apc.GetPropsSize, api.HeadArgs{FltPresence: apc.FltPresent})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, op.Size == 0, "%s: expected zero-size object, got %d", zeroName, op.Size)

	for _, streaming := range []bool{false, true} {
		desc := "multipart"
		if streaming {
			desc = "streaming"
		}
		t.Run(desc, func(t *testing.T) {
			tlog.Logfln("get-batch/%s: %d objects, %d zero-size", desc, numObjs, numZero)

			req := &apc.MossReq{In: in, StreamingGet: streaming}

			var (
				tarData []byte
				resp    apc.MossResp
			)
			if streaming {
				rc, _, err := api.GetBatchStream(bp, bck, req)
				tassert.CheckFatal(t, err)
				tarData, err = io.ReadAll(rc)
				_ = rc.Close()
				tassert.CheckFatal(t, err)
			} else {
				var buf bytes.Buffer
				var err error
				resp, err = api.GetBatch(bp, bck, req, &buf)
				tassert.CheckFatal(t, err)
				tarData = buf.Bytes()
				tassert.Fatalf(t, len(resp.Out) == numObjs,
					"%s: MossResp entries=%d, want %d", desc, len(resp.Out), numObjs)
			}

			got := _rngEntries(t, archive.ExtTar, tarData)
			tassert.Fatalf(t, len(got) == numObjs, "%s: tar entries=%d, want %d", desc, len(got), numObjs)

			for j := range in {
				// strict input order preserved across the empty/non-empty alternation
				tassert.Errorf(t, got[j].name == names[j], "[%s] pos %d: name=%q, want %q", desc, j, got[j].name, names[j])

				// a zero-size object is not a missing one
				tassert.Errorf(t, !strings.HasPrefix(got[j].name, apc.MossMissingDir+"/"),
					"[%s] pos %d: zero-size entry misfiled as missing: %q", desc, j, got[j].name)

				tassert.Errorf(t, int(got[j].size) == sizes[j],
					"[%s] pos %d: tar size=%d, want %d", desc, j, got[j].size, sizes[j])
				tassert.Errorf(t, len(got[j].data) == sizes[j],
					"[%s] pos %d: tar payload=%d bytes, want %d", desc, j, len(got[j].data), sizes[j])

				if !streaming {
					tassert.Errorf(t, resp.Out[j].Size == int64(sizes[j]),
						"[%s] pos %d: MossOut.Size=%d, want %d", desc, j, resp.Out[j].Size, sizes[j])
					tassert.Errorf(t, resp.Out[j].ErrMsg == "", "[%s] pos %d: unexpected ErrMsg %q", desc, j, resp.Out[j].ErrMsg)
				}
			}
		})
	}
}

// retrieve N archived files from TAR shards, every other one zero-size, once per response mode
func TestMossZeroSizeArchivedFiles(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2})

	bp := tools.BaseAPIParams()
	t.Cleanup(stopMossJobs)

	numShards := 1000
	if testing.Short() {
		numShards = 100
	}
	const (
		prefixName = "data/prefix.bin"
		fileName   = "data/archived-file.bin"
		fileSize   = cos.KiB
	)

	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)

	var (
		in      = make([]apc.MossIn, 0, numShards)
		names   = make([]string, 0, numShards)
		want    = make([][]byte, 0, numShards)
		numZero int
	)
	for j := range numShards {
		var prefix, data []byte
		if j%2 == 1 {
			// Empty prefix followed by the requested non-empty member.
			data = _rngBytes(fileSize, byte(j+1))
		} else {
			// Non-empty prefix followed by the requested empty member.
			prefix = _rngBytes(fileSize, byte(j+1))
			numZero++
		}

		var shard bytes.Buffer
		aw := archive.NewWriter(
			archive.ExtTar,
			&shard,
			nil,
			&archive.Opts{TarFormat: tar.FormatUnknown},
		)

		// Keep the requested member second. Across the shards, ReadOne must
		// advance past both empty and non-empty preceding members.
		err := aw.Write(
			prefixName,
			cos.SimpleOAH{Size: int64(len(prefix))},
			bytes.NewReader(prefix),
		)
		tassert.CheckFatal(t, err)

		err = aw.Write(
			fileName,
			cos.SimpleOAH{Size: int64(len(data))},
			bytes.NewReader(data),
		)
		tassert.CheckFatal(t, err)
		tassert.CheckFatal(t, aw.Fini())

		shardName := fmt.Sprintf("%sarch-%05d%s", mossZeroPrefix, j, archive.ExtTar)
		_, err = api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        bck,
			ObjName:    shardName,
			Reader:     readers.NewBytes(shard.Bytes()),
			Size:       uint64(shard.Len()),
		})
		tassert.CheckFatal(t, err)

		in = append(in, apc.MossIn{ObjName: shardName, ArchPath: fileName})
		names = append(names, bck.Name+"/"+shardName+"/"+fileName)
		want = append(want, data)
	}

	for _, streaming := range []bool{false, true} {
		desc := "multipart"
		if streaming {
			desc = "streaming"
		}
		t.Run(desc, func(t *testing.T) {
			tlog.Logfln("get-batch/%s: %d archived files, %d zero-size", desc, numShards, numZero)
			var (
				req     = &apc.MossReq{In: in, StreamingGet: streaming}
				tarData []byte
				resp    apc.MossResp
			)
			if streaming {
				rc, _, err := api.GetBatchStream(bp, bck, req)
				tassert.CheckFatal(t, err)
				tarData, err = io.ReadAll(rc)
				_ = rc.Close()
				tassert.CheckFatal(t, err)
			} else {
				var (
					buf bytes.Buffer
					err error
				)
				resp, err = api.GetBatch(bp, bck, req, &buf)
				tassert.CheckFatal(t, err)
				tarData = buf.Bytes()
				tassert.Fatalf(t, len(resp.Out) == numShards, "%s: MossResp entries=%d, want %d", desc, len(resp.Out), numShards)
			}

			got := _rngEntries(t, archive.ExtTar, tarData)
			tassert.Fatalf(t, len(got) == numShards, "%s: tar entries=%d, want %d", desc, len(got), numShards)

			for j := range in {
				tassert.Errorf(t, got[j].name == names[j], "[%s] pos %d: name=%q, want %q", desc, j, got[j].name, names[j])
				tassert.Errorf(
					t,
					!strings.HasPrefix(got[j].name, apc.MossMissingDir+"/"),
					"[%s] pos %d: zero-size entry misfiled as missing: %q",
					desc, j, got[j].name,
				)
				tassert.Errorf(
					t,
					got[j].size == int64(len(want[j])),
					"[%s] pos %d: tar size=%d, want %d",
					desc, j, got[j].size, len(want[j]),
				)
				tassert.Errorf(t, bytes.Equal(got[j].data, want[j]), "[%s] pos %d: archived-file payload mismatch", desc, j)

				if !streaming {
					tassert.Errorf(
						t,
						resp.Out[j].Size == int64(len(want[j])),
						"[%s] pos %d: MossOut.Size=%d, want %d",
						desc, j, resp.Out[j].Size, len(want[j]),
					)
					tassert.Errorf(t, resp.Out[j].ErrMsg == "", "[%s] pos %d: unexpected ErrMsg %q", desc, j, resp.Out[j].ErrMsg)
				}
			}
		})
	}
}

// x-moss (cumulative) Tx/Rx object counters for `bck`
func _mossSnapObjs(t *testing.T, bck cmn.Bck) (inObjs, outObjs int64) {
	t.Helper()
	snaps, err := api.QueryXactionSnaps(baseParams, &xact.ArgsMsg{Kind: apc.ActGetBatch, Bck: bck})
	if err != nil {
		if isErrNotFound(err) {
			return 0, 0 // not running yet
		}
		tassert.CheckFatal(t, err)
	}
	for _, tsnaps := range snaps {
		for _, snap := range tsnaps {
			if !snap.Bck.Equal(&bck) {
				continue
			}
			inObjs += snap.Stats.InObjs
			outObjs += snap.Stats.OutObjs
		}
	}
	return inObjs, outObjs
}

// get-batch target metrics, summed cluster-wide
func _mossCounters(t *testing.T) map[string]int64 {
	t.Helper()
	names := [...]string{
		stats.GetBatchObjCount, stats.GetBatchObjSize,
		stats.GetBatchFileCount, stats.GetBatchFileSize,
		stats.GetBatchSoftErrCount,
	}
	m := make(map[string]int64, len(names))
	cluStats := tools.GetClusterStats(t, proxyURL)
	for _, tstats := range cluStats.Target {
		for _, name := range names {
			m[name] += tools.GetNamedStatsVal(tstats, name)
		}
	}
	return m
}

// wait for the above to flush
func _mossWaitCounters(t *testing.T, base map[string]int64, name string, want int64) (delta map[string]int64) {
	t.Helper()
	for range 20 {
		delta = _mossCounters(t)
		for k, v := range base {
			delta[k] -= v
		}
		if delta[name] >= want {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	return delta
}

func _mossGetBatch(t *testing.T, bck cmn.Bck, in []apc.MossIn, streaming, continueOnErr bool) {
	t.Helper()
	req := &apc.MossReq{In: in, StreamingGet: streaming, ContinueOnErr: continueOnErr}
	if streaming {
		rc, _, err := api.GetBatchStream(baseParams, bck, req)
		tassert.CheckFatal(t, err)
		_, err = io.Copy(io.Discard, rc)
		_ = rc.Close()
		tassert.CheckFatal(t, err)
		return
	}
	var buf bytes.Buffer
	resp, err := api.GetBatch(baseParams, bck, req, &buf)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(resp.Out) == len(in), "MossResp entries=%d, want %d", len(resp.Out), len(in))
}

// fresh bucket: zero-size objects, single-member zero-size shards, and missing names
func _mossZeroSetup(t *testing.T, bp api.BaseParams, numObjs, numMissing int) (cmn.Bck, []apc.MossIn) {
	t.Helper()
	const emptyMember = "data/empty.bin"
	var (
		bck     = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		in      = make([]apc.MossIn, 0, 2*numObjs+numMissing)
		emptyAr bytes.Buffer
	)
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)

	// 1. zero-size objects
	for j := range numObjs {
		objName := fmt.Sprintf("%szero-%02d.bin", mossZeroPrefix, j)
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp, Bck: bck, ObjName: objName, Reader: _mossBody(0, byte(j+1)), Size: 0,
		})
		tassert.CheckFatal(t, err)
		in = append(in, apc.MossIn{ObjName: objName})
	}

	// 2. shards, each with a single zero-size member
	aw := archive.NewWriter(archive.ExtTar, &emptyAr, nil, &archive.Opts{TarFormat: tar.FormatUnknown})
	tassert.CheckFatal(t, aw.Write(emptyMember, cos.SimpleOAH{Size: 0}, bytes.NewReader(nil)))
	tassert.CheckFatal(t, aw.Fini())

	for j := range numObjs {
		shardName := fmt.Sprintf("%szero-arch-%02d%s", mossZeroPrefix, j, archive.ExtTar)
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp, Bck: bck, ObjName: shardName,
			Reader: readers.NewBytes(emptyAr.Bytes()), Size: uint64(emptyAr.Len()),
		})
		tassert.CheckFatal(t, err)
		in = append(in, apc.MossIn{ObjName: shardName, ArchPath: emptyMember})
	}

	// 3. missing: header-only on the wire as well
	for j := range numMissing {
		in = append(in, apc.MossIn{ObjName: fmt.Sprintf("%s%02d%s", mossMissingPrefix, j, mossMissingSuffix)})
	}

	// PUT must have actually produced a zero-size object
	op, err := api.HeadObjectV2(bp, bck, in[0].ObjName, apc.GetPropsSize, api.HeadArgs{FltPresence: apc.FltPresent})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, op.Size == 0, "expected zero-size object, got %d", op.Size)

	return bck, in
}

func TestMossZeroSizeCounters(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2})

	const (
		numObjs    = 20
		numMissing = 3
	)
	bp := tools.BaseAPIParams()
	t.Cleanup(stopMossJobs)

	for _, streaming := range []bool{false, true} {
		desc := "multipart"
		if streaming {
			desc = "streaming"
		}
		t.Run(desc, func(t *testing.T) {
			bck, in := _mossZeroSetup(t, bp, numObjs, numMissing)

			base := _mossCounters(t)

			_mossGetBatch(t, bck, in, streaming, true /*continueOnErr*/)

			// per-work-item counters
			delta := _mossWaitCounters(t, base, stats.GetBatchObjCount, numObjs)

			tassert.Errorf(t, delta[stats.GetBatchObjCount] == numObjs,
				"[%s] %s delta=%d, want %d (zero-size objects must count)",
				desc, stats.GetBatchObjCount, delta[stats.GetBatchObjCount], numObjs)
			tassert.Errorf(t, delta[stats.GetBatchFileCount] == numObjs,
				"[%s] %s delta=%d, want %d (zero-size archived files must count)",
				desc, stats.GetBatchFileCount, delta[stats.GetBatchFileCount], numObjs)
			tassert.Errorf(t, delta[stats.GetBatchSoftErrCount] == numMissing,
				"[%s] %s delta=%d, want %d",
				desc, stats.GetBatchSoftErrCount, delta[stats.GetBatchSoftErrCount], numMissing)

			tassert.Errorf(t, delta[stats.GetBatchObjSize] == 0, "[%s] %s delta=%d, want 0",
				desc, stats.GetBatchObjSize, delta[stats.GetBatchObjSize])
			tassert.Errorf(t, delta[stats.GetBatchFileSize] == 0, "[%s] %s delta=%d, want 0",
				desc, stats.GetBatchFileSize, delta[stats.GetBatchFileSize])

			// generic (xaction-level) counters
			inObjs, outObjs := _mossSnapObjs(t, bck)
			tassert.Errorf(t, inObjs > 0, "[%s] x-moss InObjs=%d, want > 0 (zero-size Rx must count)", desc, inObjs)
			tassert.Errorf(t, outObjs > 0, "[%s] x-moss OutObjs=%d, want > 0 (zero-size Tx must count)", desc, outObjs)
		})
	}
}

// fail on a missing peer entry when ContinueOnErr is false
func TestMossMissingNoContinueOnErr(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2})

	var (
		bp      = tools.BaseAPIParams()
		bck     = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		present = "present.bin"
		missing string
	)
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)
	_, err := api.PutObject(&api.PutArgs{
		BaseParams: bp, Bck: bck, ObjName: present, Reader: _mossBody(cos.KiB, 1), Size: cos.KiB,
	})
	tassert.CheckFatal(t, err)

	smap := tools.GetClusterMap(t, bp.URL)
	owner, err := smap.HrwObjName2T(meta.CloneBck(&bck), present)
	tassert.CheckFatal(t, err)
	for j := 0; ; j++ {
		missing = fmt.Sprintf("missing-%d.tgz", j)
		peer, err := smap.HrwObjName2T(meta.CloneBck(&bck), missing)
		tassert.CheckFatal(t, err)
		if peer.ID() != owner.ID() {
			break
		}
	}

	// colocation breaks ties in input order, assemble on the present object owner
	req := &apc.MossReq{
		In:         []apc.MossIn{{ObjName: present}, {ObjName: missing}},
		Colocation: apc.ColocOne,
	}
	t.Run("multipart", func(t *testing.T) {
		_, err := api.GetBatch(bp, bck, req, io.Discard)
		tassert.Errorf(t, cmn.IsErrHTTPNotFound(err), "expected missing peer entry to fail, got %v", err)
	})
	t.Run("streaming", func(t *testing.T) {
		req.StreamingGet = true
		rc, _, err := api.GetBatchStream(bp, bck, req)
		tassert.CheckFatal(t, err)
		defer rc.Close()

		tr := tar.NewReader(rc)
		hdr, err := tr.Next()
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, hdr.Name == bck.Name+"/"+present, "unexpected first entry %q", hdr.Name)
		n, err := io.Copy(io.Discard, tr)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, n == cos.KiB, "expected complete present object, got %d bytes", n)
		// failure must omit the missing entry, including its placeholder
		hdr, err = tr.Next()
		tassert.Errorf(t, err != nil, "expected stream to end before missing entry, got %v", hdr)
	})
	t.Run("archive", func(t *testing.T) {
		req := &apc.MossReq{
			In:         []apc.MossIn{{ObjName: present}, {ObjName: missing, ArchPath: "file.txt"}},
			Colocation: apc.ColocOne,
		}
		_, err = api.GetBatch(bp, bck, req, io.Discard)
		tassert.Errorf(t, cmn.IsErrHTTPNotFound(err), "expected missing peer archive to return 404, got %v", err)

		var buf bytes.Buffer
		aw := archive.NewWriter(archive.ExtTgz, &buf, nil, &archive.Opts{TarFormat: tar.FormatUnknown})
		tassert.CheckFatal(t, aw.Write("other.txt", cos.SimpleOAH{Size: 0}, bytes.NewReader(nil)))
		tassert.CheckFatal(t, aw.Fini())
		_, err = api.PutObject(&api.PutArgs{
			BaseParams: bp, Bck: bck, ObjName: missing, Reader: readers.NewBytes(buf.Bytes()), Size: uint64(buf.Len()),
		})
		tassert.CheckFatal(t, err)
		_, err = api.GetBatch(bp, bck, req, io.Discard)
		tassert.Errorf(t, cmn.IsErrHTTPNotFound(err), "expected missing peer archive member to return 404, got %v", err)

		_, err = api.PutObject(&api.PutArgs{
			BaseParams: bp, Bck: bck, ObjName: missing, Reader: _mossBody(cos.KiB, 1), Size: cos.KiB,
		})
		tassert.CheckFatal(t, err)
		_, err = api.GetBatch(bp, bck, req, io.Discard)
		tassert.Fatalf(t, err != nil, "expected corrupt peer archive to fail")
		tassert.Errorf(t, !cmn.IsErrHTTPNotFound(err), "corrupt peer archive reported as missing: %v", err)
		tassert.Errorf(t, strings.Contains(err.Error(), gzip.ErrHeader.Error()), "unexpected archive error: %v", err)
	})
}

// phase two must use the proxy-validated request, not decode a second client payload
func TestMossRedirectBody(t *testing.T) {
	bp := tools.BaseAPIParams()
	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)
	const objName = "original"
	data := bytes.Repeat([]byte("stored-data"), 1024)
	_, err := api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: objName, Reader: readers.NewBytes(data)})
	tassert.CheckFatal(t, err)

	for _, streaming := range []bool{false, true} {
		t.Run(fmt.Sprintf("streaming=%t", streaming), func(t *testing.T) {
			client := *bp.Client
			redirected := false
			client.CheckRedirect = func(req *http.Request, _ []*http.Request) error {
				redirected = true
				body := strings.Repeat("x", int(req.ContentLength)) // preserve signed length, invalidate JSON
				req.Body = io.NopCloser(strings.NewReader(body))
				return nil
			}
			params := bp
			params.Client = &client
			req := &apc.MossReq{In: []apc.MossIn{{ObjName: objName}}, StreamingGet: streaming}
			var output bytes.Buffer
			_, err := api.GetBatch(params, bck, req, &output)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, redirected, "get-batch was not redirected")
			tr := tar.NewReader(&output)
			hdr, err := tr.Next()
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, hdr.Name == bck.Name+"/"+objName, "unexpected archive entry %q", hdr.Name)
			got, err := io.ReadAll(tr)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, bytes.Equal(got, data), "stored data changed")
		})
	}
}

// bucket specified in MossIn is final: default bucket, including its namespace, applies only when there's none
func TestMossNamespace(t *testing.T) {
	var (
		name = trand.String(10)
		glob = ioContext{t: t, bck: cmn.Bck{Name: name, Provider: apc.AIS}, fileSize: cos.KiB}
		ns   = ioContext{t: t, bck: cmn.Bck{Name: name, Provider: apc.AIS, Ns: cmn.Ns{Name: trand.String(6)}}, fileSize: 2 * cos.KiB}
	)
	// same bucket name, same object names, different sizes
	for _, m := range []*ioContext{&glob, &ns} {
		m.num, m.prefix, m.ordered, m.fixedSize = 30, "moss/", true, true
		tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)
		m.init(true /*cleanup*/)
		m.puts()
	}
	t.Cleanup(stopMossJobs)

	for _, test := range []struct{ dflt, other *ioContext }{{&glob, &ns}, {&ns, &glob}} {
		for _, streaming := range []bool{false, true} {
			t.Run(fmt.Sprintf("default=%s/streaming=%t", test.dflt.bck.Cname(""), streaming), func(t *testing.T) {
				var (
					req   = &apc.MossReq{StreamingGet: streaming}
					sizes = make([]int64, 0, glob.num)
				)
				for i, objName := range glob.objNames {
					in := apc.MossIn{ObjName: objName}
					m := test.dflt
					switch i % 3 {
					case 1:
						m = test.other
						in.Uname = string(m.bck.MakeUname(""))
					case 2:
						m = &glob // (no namespace)
						in.Bucket, in.Provider = m.bck.Name, m.bck.Provider
					}
					req.In = append(req.In, in)
					sizes = append(sizes, int64(m.fileSize))
				}

				var buf bytes.Buffer
				resp, err := api.GetBatch(tools.BaseAPIParams(), test.dflt.bck, req, &buf)
				tassert.CheckFatal(t, err)

				tr := tar.NewReader(&buf)
				for i := range req.In {
					hdr, err := tr.Next()
					tassert.CheckFatal(t, err)
					tassert.Errorf(t, hdr.Name == name+"/"+req.In[i].ObjName, "unexpected name %q at position %d", hdr.Name, i)
					tassert.Errorf(t, hdr.Size == sizes[i], "wrong bucket at position %d: expected size %d, got %d (%+v)",
						i, sizes[i], hdr.Size, req.In[i])
				}
				if !streaming {
					tassert.Errorf(t, len(resp.Out) == len(req.In), "expected %d entries, got %d", len(req.In), len(resp.Out))
				}
			})
		}
	}
}
