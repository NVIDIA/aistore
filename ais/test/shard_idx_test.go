// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"archive/tar"
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tarch"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

// all tests in this source must have "TestIndexShard" prefix

func TestIndexShardSmoke(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-" + trand.String(6), Provider: apc.AIS}
		numShards  = 5
		numFiles   = 10
		fileSize   = 4 * cos.KiB
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()
	tarNames := idxUploadTarShards(t, baseParams, bck, tmpDir, "" /*prefix*/, numShards, numFiles, fileSize)

	// Also upload a non-TAR object — must not be indexed.
	nonTarName := trand.String(8) + ".txt"
	r, err := readers.New(&readers.Arg{Type: readers.Rand, Size: cos.KiB, CksumType: cos.ChecksumNone})
	tassert.CheckFatal(t, err)
	_, err = api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nonTarName, Reader: r, Size: cos.KiB})
	tassert.CheckFatal(t, err)

	tlog.Logf("Uploaded %d TAR shards and 1 non-TAR object to %s\n", numShards, bck)

	for _, tc := range []struct {
		name string
		nw   int
	}{
		{"nw=none", xact.NwpNone},
		{"nw=default", xact.NwpDflt},
		{"nw=2", 2},
		{"nw=8", 8},
		{"nw=32", 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tlog.Logf("Starting %s (workers=%d)\n", apc.ActIndexShard, tc.nw)
			idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw})
			idxValidate(t, bck, tarNames, nonTarName, numFiles)
		})
	}
}

// verify cached reads after successful best-effort admission, not the admission policy
// if admission is denied, validate a regular archived-file GET instead
func TestIndexShardCache(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal})
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-cache-" + trand.String(6), Provider: apc.AIS}
		payload    = []byte("cached shard index payload")
		shard      bytes.Buffer
	)
	tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh), ValidateWarmGet: apc.Ptr(false)},
	}, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tw := tar.NewWriter(&shard)
	tassert.CheckFatal(t, tw.WriteHeader(&tar.Header{Name: "payload.txt", Mode: 0o644, Size: int64(len(payload))}))
	_, err := tw.Write(payload)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, tw.Close())

	for _, state := range []string{"new", "warm-up", "stale", "corrupt"} {
		t.Run(state, func(t *testing.T) {
			objName := state + ".tar"
			tools.PutObject(t, bck, objName, readers.NewBytes(shard.Bytes()), uint64(shard.Len()))
			t.Cleanup(func() { idxDeleteObjects(t, baseParams, bck, []string{objName}) })
			if state != "new" {
				idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{Prefix: objName})
			}
			var existing os.FileInfo
			switch state {
			case "warm-up":
				info, err := os.Stat(idxFindFile(bck, objName))
				tassert.CheckFatal(t, err)
				existing = info
			case "stale":
				idxMakeShardIndexStale(t, bck, objName)
			case "corrupt":
				idxCorruptShardIndex(t, bck, objName)
			}

			xid := idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{Prefix: objName, Cache: true})
			snaps, err := api.QueryXactionSnaps(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActIndexShard, Bck: bck})
			tassert.CheckFatal(t, err)
			var (
				denied   bool
				finished int
			)
			for _, tsnaps := range snaps {
				for _, snap := range tsnaps {
					if snap.ID != xid {
						continue
					}
					tassert.Fatalf(t, snap.IsFinished() && !snap.AbortedX, "warm-up did not finish: %+v", snap)
					// match only the admission error (any additional errors must fail the test)
					if snap.Err == core.ErrShardIdxNotCached.Error() {
						denied = true
					} else {
						tassert.Fatalf(t, snap.Err == "", "warm-up failed: %s", snap.Err)
					}
					finished++
				}
			}
			tassert.Fatalf(t, finished > 0, "no completed snapshots for %s", xid)
			idxPath := idxFindFile(bck, objName)
			tassert.Fatalf(t, idxPath != "", "index for %q not found", objName)
			if existing != nil {
				info, err := os.Stat(idxPath)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, os.SameFile(existing, info), "warm-up rebuilt the index for %q", objName)
			}
			data, err := os.ReadFile(idxPath)
			tassert.CheckFatal(t, err)
			idx, err := archive.ReadShardIndex(bytes.NewReader(data), int64(len(data)), nil)
			tassert.CheckFatal(t, err)
			defer idx.Free()
			op, err := api.HeadObjectV2(baseParams, bck, objName, apc.JoinProps(apc.GetPropsSize, apc.GetPropsChecksum), api.HeadArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, !idx.IsStale(op.Checksum(), op.Size), "index for %q is stale", objName)
			if denied {
				tlog.Logfln("%s: cache admission denied under memory pressure; verifying GET with the persisted index intact", objName)
			} else {
				// remove the saved index before the first archived-file GET
				tassert.CheckFatal(t, os.Remove(idxPath))

				// block sequential scanning while preserving payload and metadata
				m := ioContext{t: t, proxyURL: proxyURL}
				srcPath := m.findObjOnDisk(bck, objName)
				tassert.Fatalf(t, srcPath != "", "TAR object %q not found on disk", objName)
				badTar := bytes.Clone(shard.Bytes())
				clear(badTar[:archive.TarBlockSize])
				tassert.CheckFatal(t, os.WriteFile(srcPath, badTar, cos.PermRWR))
			}

			var got bytes.Buffer
			_, err = api.GetObject(baseParams, bck, objName, &api.GetArgs{
				Writer: &got,
				Query:  url.Values{apc.QparamArchpath: []string{"payload.txt"}},
			})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, bytes.Equal(got.Bytes(), payload), "archived-file GET returned unexpected payload: %q", got.Bytes())
		})
	}
}

func TestIndexShardZeroSizeFile(t *testing.T) {
	const (
		objName    = "zero-size.tar"
		prefixName = "data/prefix.bin"
		fileName   = "data/empty.bin"
	)
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-zero-" + trand.String(6), Provider: apc.AIS}
		shard      bytes.Buffer
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tw := tar.NewWriter(&shard)

	// non-empty member
	tassert.CheckFatal(t, tw.WriteHeader(&tar.Header{Name: prefixName, Mode: 0o644, Size: 1, Typeflag: tar.TypeReg}))
	_, err := tw.Write([]byte{1})
	tassert.CheckFatal(t, err)

	// zero-size member: size is explicitly zero and it has no body Write
	tassert.CheckFatal(t, tw.WriteHeader(&tar.Header{Name: fileName, Mode: 0o644, Size: 0, Typeflag: tar.TypeReg}))
	tassert.CheckFatal(t, tw.Close())

	// upload the TAR and build its persisted shard index.
	tools.PutObject(t, bck, objName, readers.NewBytes(shard.Bytes()), uint64(shard.Len()))
	processed := idxRunAndWaitCounts(t, baseParams, bck, &apc.IndexShardMsg{})
	tassert.Fatalf(t, processed == 1, "expected one indexed shard, got %d", processed)

	// inspect the stored index directly so a sequential-scan fallback cannot mask
	// a missing entry: the empty member must be present with Size=0.
	idxPath := idxFindFile(bck, objName)
	tassert.Fatalf(t, idxPath != "", "index for %q not found", objName)
	data, err := os.ReadFile(idxPath)
	tassert.CheckFatal(t, err)
	idx, err := archive.ReadShardIndex(bytes.NewReader(data), int64(len(data)), nil)
	tassert.CheckFatal(t, err)
	t.Cleanup(idx.Free)
	entry, ok := idx.Lookup(fileName)
	tassert.Fatalf(t, ok && entry.Size == 0, "zero-size index entry: present=%t, size=%d", ok, entry.Size)

	// the valid stored index makes this archived-file GET use the indexed fast path;
	// the resulting zero-length section must return an empty response successfully.
	var got bytes.Buffer
	oah, err := api.GetObject(baseParams, bck, objName, &api.GetArgs{
		Writer: &got,
		Query:  url.Values{apc.QparamArchpath: []string{fileName}},
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, oah.Size() == 0 && got.Len() == 0,
		"indexed zero-size GET: size/body=%d/%d, want 0/0", oah.Size(), got.Len())
}

func TestIndexShardDeleteObjectCleanup(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-del-" + trand.String(6), Provider: apc.AIS}
		numShards  = 20
		numFiles   = 10
		fileSize   = 4 * cos.KiB
	)
	if testing.Short() {
		numShards = 12
	}

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()

	for _, tc := range []struct {
		name string
		nw   int
	}{
		{"nw=none", xact.NwpNone},
		{"nw=default", xact.NwpDflt},
		{"nw=2", 2},
		{"nw=8", 8},
		{"nw=32", 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pfx := tc.name + "/"
			names := idxUploadTarShards(t, baseParams, bck, tmpDir, pfx, numShards, numFiles, fileSize)
			processed := idxRunAndWaitCounts(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw, Prefix: pfx})
			tassert.Fatalf(t, processed == int64(numShards), "index run: want processed=%d, got %d", numShards, processed)
			idxValidate(t, bck, names, "" /*nonTarName*/, numFiles)

			third := numShards / 3
			deleteFresh := names[:third]
			replaceThenDelete := names[third : 2*third]
			keep := names[2*third:]

			idxDeleteObjects(t, baseParams, bck, deleteFresh)
			idxAssertNoIndex(t, bck, deleteFresh)

			// Replacement removes the old index before the new object is persisted.
			idxReplaceShards(t, baseParams, bck, tmpDir, replaceThenDelete, numFiles+3, fileSize+cos.KiB)
			idxAssertNoIndex(t, bck, replaceThenDelete)
			idxDeleteObjects(t, baseParams, bck, replaceThenDelete)
			idxAssertNoIndex(t, bck, replaceThenDelete)

			idxValidate(t, bck, keep, "" /*nonTarName*/, numFiles)
			tlog.Logf("Cleanup OK: deleted %d indexed shards, replaced and deleted %d, kept %d valid\n",
				len(deleteFresh), len(replaceThenDelete), len(keep))
		})
	}
}

func TestIndexShardPrefix(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-pfx-" + trand.String(6), Provider: apc.AIS}
		numShards  = 5
		numFiles   = 10
		fileSize   = 4 * cos.KiB
		pfxA       = "shard-a/"
		pfxB       = "shard-b/"
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()
	namesA := idxUploadTarShards(t, baseParams, bck, tmpDir, pfxA, numShards, numFiles, fileSize)
	namesB := idxUploadTarShards(t, baseParams, bck, tmpDir, pfxB, numShards, numFiles, fileSize)
	tlog.Logf("Uploaded %d shards under %q and %d shards under %q\n", numShards, pfxA, numShards, pfxB)

	// Index only prefix A — prefix B shards must remain unindexed.
	tlog.Logf("Indexing prefix %q only\n", pfxA)
	idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{Prefix: pfxA})

	for _, name := range namesA {
		tassert.Fatalf(t, idxFindFile(bck, name) != "",
			"shard %q (prefix A): expected index, found none", name)
	}
	for _, name := range namesB {
		tassert.Fatalf(t, idxFindFile(bck, name) == "",
			"shard %q (prefix B): unexpected index found before indexing", name)
	}
	tlog.Logf("Prefix filter OK: %d/%d indexed, %d/%d untouched\n", numShards, numShards, numShards, numShards)

	// Index everything (no prefix) — prefix B shards must now be indexed too.
	tlog.Logln("Indexing all shards (no prefix)")
	idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{})

	for _, name := range namesA {
		tassert.Fatalf(t, idxFindFile(bck, name) != "",
			"shard %q (prefix A): index missing after full run", name)
	}
	for _, name := range namesB {
		tassert.Fatalf(t, idxFindFile(bck, name) != "",
			"shard %q (prefix B): index missing after full run", name)
	}
	tlog.Logf("Full-bucket index OK: all %d shards indexed\n", numShards*2)
}

func TestIndexShardSummaryCallback(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-summary-" + trand.String(6), Provider: apc.AIS}
		spec       = idxShardSummarySpec{
			numIndexed:   16,
			numUnindexed: 4,
			numFiles:     20,
			fileSize:     4 * cos.KiB,
			numStale:     3,
			numInvalid:   2,
		}
	)
	if !testing.Short() {
		spec.numFiles = 100
		spec.numIndexed = 80
		spec.numUnindexed = 20
		spec.fileSize = 64 * cos.KiB
	}

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()

	for _, tc := range idxFormats {
		t.Run(tc.name, func(t *testing.T) {
			prefix := "summary/" + tc.name + "/"
			want := idxPrepareShardSummary(t, baseParams, bck, tmpDir, prefix, tc.format, spec)

			var callbacks int
			xid, got, err := api.GetBucketShardSummary(baseParams, bck, &apc.ShardSummMsg{Prefix: prefix}, api.ShardSummArgs{
				Callback: func(res *apc.ShardSummResult, _ bool) {
					callbacks++
					tassert.Fatalf(t, res.TarObjs <= want.TarObjs, "callback: tar objects %d > %d", res.TarObjs, want.TarObjs)
					tassert.Fatalf(t, res.Shards <= want.Shards, "callback: shards %d > %d", res.Shards, want.Shards)
				},
			})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, xid != "", "expected non-empty shard-summary xaction ID")
			tassert.Fatalf(t, callbacks > 0, "expected at least one shard-summary callback")
			idxAssertShardSummary(t, got, want)
		})
	}
}

func TestIndexShardSummaryDontWait(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-summary-dw-" + trand.String(6), Provider: apc.AIS}
		spec       = idxShardSummarySpec{
			numIndexed:   16,
			numUnindexed: 4,
			numFiles:     20,
			fileSize:     4 * cos.KiB,
			numStale:     3,
			numInvalid:   2,
		}
	)
	if !testing.Short() {
		spec.numFiles = 100
		spec.numIndexed = 80
		spec.numUnindexed = 20
		spec.fileSize = 64 * cos.KiB
	}

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()

	for _, tc := range idxFormats {
		t.Run(tc.name, func(t *testing.T) {
			prefix := "summary-dw/" + tc.name + "/"
			want := idxPrepareShardSummary(t, baseParams, bck, tmpDir, prefix, tc.format, spec)
			msg := &apc.ShardSummMsg{Prefix: prefix}
			xid, got, err := api.GetBucketShardSummary(baseParams, bck, msg, api.ShardSummArgs{DontWait: true})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, xid != "", "expected non-empty shard-summary xaction ID")
			tassert.Fatalf(t, got.IsEmpty(), "new dont-wait request: expected empty summary, got %+v", got)

			msg.UUID = xid
			var pollErr error
			err = tools.WaitForCondition(func() bool {
				_, got, pollErr = api.GetBucketShardSummary(baseParams, bck, msg, api.ShardSummArgs{DontWait: true})
				if pollErr == nil {
					return true
				}
				herr := cmn.AsErrHTTP(pollErr)
				if herr == nil {
					return true
				}
				switch herr.Status {
				case http.StatusAccepted, http.StatusPartialContent:
					pollErr = nil
					return false
				default:
					return true
				}
			}, tools.WaitRetryOpts{MaxRetries: 100, Interval: 100 * time.Millisecond})
			tassert.CheckFatal(t, err)
			tassert.CheckFatal(t, pollErr)
			idxAssertShardSummary(t, got, want)
		})
	}
}

func TestIndexShardAbort(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-abort-" + trand.String(6), Provider: apc.AIS}
		numShards  = 20 // enough to keep indexing busy; fresh set uploaded per sub-test
		numFiles   = 20
		fileSize   = 8 * cos.KiB
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	tmpDir := t.TempDir()

	for i, tc := range []struct {
		name string
		nw   int
	}{
		{"nw=none", xact.NwpNone},
		{"nw=default", xact.NwpDflt},
		{"nw=2", 2},
		{"nw=8", 8},
		{"nw=32", 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Upload a fresh set of shards per sub-test under a unique prefix.
			// This ensures the xaction always has unindexed objects to process,
			// without relying on a Force flag.
			pfx := fmt.Sprintf("run%d/", i)
			idxUploadTarShards(t, baseParams, bck, tmpDir, pfx, numShards, numFiles, fileSize)
			tlog.Logf("Uploaded %d TAR shards under %q\n", numShards, pfx)

			tlog.Logf("Starting %s (workers=%d) — will abort\n", apc.ActIndexShard, tc.nw)
			xid, err := api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{
				NumWorkers: tc.nw,
				Prefix:     pfx,
			})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, xid != "", "expected non-empty xaction ID")

			// Wait until the xaction is actually running before aborting.
			startArgs := &xact.ArgsMsg{ID: xid, Kind: apc.ActIndexShard, Bck: bck, Timeout: 30 * time.Second}
			_, err = api.WaitForSnaps(baseParams, startArgs, startArgs.Started())
			tassert.CheckFatal(t, err)

			tlog.Logf("Aborting %s xid=%s\n", apc.ActIndexShard, xid)
			abortArgs := &xact.ArgsMsg{ID: xid, Kind: apc.ActIndexShard, Bck: bck, Timeout: 30 * time.Second}
			err = api.AbortXaction(baseParams, abortArgs)
			tassert.CheckFatal(t, err)
			tlog.Logf("  xid=%s abort sent OK\n", xid)

			// Wait for the xaction to reach a terminal state (aborted or completed before abort took effect).
			snaps, err := api.WaitForSnaps(baseParams, abortArgs, abortArgs.Finished())
			tassert.CheckFatal(t, err)
			aborted, _, _ := snaps.AggregateState(xid)
			if aborted {
				tlog.Logf("  xid=%s aborted OK\n", xid)
			} else {
				tlog.Logf("  xid=%s completed before abort took effect\n", xid)
			}
		})
	}
}

// TestIndexShardConflict verifies WhenPrevIsRunning prefix-overlap logic:
//   - same prefix → blocked
//   - non-overlapping prefixes → allowed in parallel
//   - parent prefix running → child blocked (and vice versa)
//
// Timing note: numShards must be large enough that the first xaction is still
// running when the second request arrives. NwpNone spreads work across all
// mountpath joggers in parallel; 2000 shards safely exceeds the ~10ms
// network round-trip for the second request.
func TestIndexShardConflict(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})
	const (
		expectedErrMsg = "abort it first"
		numShards      = 2000
		numFiles       = 5
		fileSize       = 4 * cos.KiB
	)
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-conflict-" + trand.String(6), Provider: apc.AIS}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	tmpDir := t.TempDir()

	// same prefix: second start must be rejected
	t.Run("same-prefix", func(t *testing.T) {
		pfx := "conflict-same/"
		idxUploadTarShards(t, baseParams, bck, tmpDir, pfx, numShards, numFiles, fileSize)
		tlog.Logf("Uploaded %d shards under %q\n", numShards, pfx)

		xid, err := api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{NumWorkers: xact.NwpNone, Prefix: pfx})
		tassert.CheckFatal(t, err)
		tlog.Logf("Started xid=%s\n", xid)

		_, err = api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{NumWorkers: xact.NwpNone, Prefix: pfx})
		tassert.Fatalf(t, err != nil, "same prefix %q must be blocked while running", pfx)
		herr, ok := err.(*cmn.ErrHTTP)
		tassert.Fatalf(t, ok && strings.Contains(herr.Message, expectedErrMsg),
			"expected %q in error, got: %v", expectedErrMsg, err)
		tlog.Logf("Same-prefix correctly blocked: %v\n", err)

		err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActIndexShard, Bck: bck, Timeout: 2 * time.Minute})
		tassert.CheckFatal(t, err)
	})

	// non-overlapping prefixes: both must start successfully
	t.Run("non-overlapping-parallel", func(t *testing.T) {
		pfxA, pfxB := "conflict-a/", "conflict-b/"
		idxUploadTarShards(t, baseParams, bck, tmpDir, pfxA, numShards, numFiles, fileSize)
		tlog.Logf("Uploaded %d shards under %q; %q has no shards\n", numShards, pfxA, pfxB)

		xidA, err := api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{NumWorkers: xact.NwpNone, Prefix: pfxA})
		tassert.CheckFatal(t, err)

		xidB, err := api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{NumWorkers: xact.NwpNone, Prefix: pfxB})
		tassert.CheckFatal(t, err) // must NOT be blocked
		tassert.Fatalf(t, xidA != xidB, "parallel xactions must have distinct IDs")
		tlog.Logf("Non-overlapping prefixes running in parallel: xidA=%s xidB=%s\n", xidA, xidB)

		err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xidA, Kind: apc.ActIndexShard, Bck: bck, Timeout: 2 * time.Minute})
		tassert.CheckFatal(t, err)
		err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xidB, Kind: apc.ActIndexShard, Bck: bck, Timeout: 2 * time.Minute})
		tassert.CheckFatal(t, err)
	})

	// running parent prefix blocks a child prefix start
	t.Run("parent-blocks-child", func(t *testing.T) {
		pfxParent, pfxChild := "conflict-par/", "conflict-par/sub/"
		idxUploadTarShards(t, baseParams, bck, tmpDir, pfxParent, numShards, numFiles, fileSize)

		xid, err := api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{NumWorkers: xact.NwpNone, Prefix: pfxParent})
		tassert.CheckFatal(t, err)

		_, err = api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{Prefix: pfxChild})
		tassert.Fatalf(t, err != nil, "child prefix %q must be blocked by running parent %q", pfxChild, pfxParent)
		herr, ok := err.(*cmn.ErrHTTP)
		tassert.Fatalf(t, ok && strings.Contains(herr.Message, expectedErrMsg),
			"expected %q in error, got: %v", expectedErrMsg, err)
		tlog.Logf("Child prefix correctly blocked by running parent: %v\n", err)

		err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActIndexShard, Bck: bck, Timeout: 2 * time.Minute})
		tassert.CheckFatal(t, err)
	})

	// running child prefix blocks a parent prefix start
	t.Run("child-blocks-parent", func(t *testing.T) {
		pfxChild, pfxParent := "conflict-chi/sub/", "conflict-chi/"
		idxUploadTarShards(t, baseParams, bck, tmpDir, pfxChild, numShards, numFiles, fileSize)

		xid, err := api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{NumWorkers: xact.NwpNone, Prefix: pfxChild})
		tassert.CheckFatal(t, err)

		_, err = api.IndexBucketShards(baseParams, bck, &apc.IndexShardMsg{Prefix: pfxParent})
		tassert.Fatalf(t, err != nil, "parent prefix %q must be blocked by running child %q", pfxParent, pfxChild)
		herr, ok := err.(*cmn.ErrHTTP)
		tassert.Fatalf(t, ok && strings.Contains(herr.Message, expectedErrMsg),
			"expected %q in error, got: %v", expectedErrMsg, err)
		tlog.Logf("Parent prefix correctly blocked by running child: %v\n", err)

		err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActIndexShard, Bck: bck, Timeout: 2 * time.Minute})
		tassert.CheckFatal(t, err)
	})
}

// TestIndexShardSkipVerify validates the SkipVerify flag semantics:
// SkipVerify=true means "trust HasShardIdx — skip the shard without loading or
// verifying the existing index". This is the fast-rebuild mode: the user asserts
// that all existing indexes are good and just wants the missing ones filled in.
//
// Test sequence (repeated across all worker configs):
//  1. Fresh shards — no existing index → SkipVerify has no effect; all are indexed.
//  2. Make the persisted indexes stale while leaving HasShardIdx set.
//  3. SkipVerify=true → processed=0 (every shard skipped via HasShardIdx flag).
//  4. SkipVerify=false (default) → processed=N (stale detected, all re-indexed).
//     This confirms step 3 did NOT update the indexes.
func TestIndexShardSkipVerify(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-skipverify-" + trand.String(6), Provider: apc.AIS}
		numShards  = 50
		numFiles   = 10
		fileSize   = 4 * cos.KiB
	)
	if testing.Short() {
		numShards = 10
	}

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)
	tmpDir := t.TempDir()

	for _, tc := range []struct {
		name string
		nw   int
	}{
		{"nw=none", xact.NwpNone},
		{"nw=default", xact.NwpDflt},
		{"nw=2", 2},
		{"nw=8", 8},
		{"nw=32", 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pfx := tc.name + "/"
			names := idxUploadTarShards(t, baseParams, bck, tmpDir, pfx, numShards, numFiles, fileSize)
			tlog.Logf("Uploaded %d shards under %q\n", numShards, pfx)

			// Step 1: no existing indexes — SkipVerify is irrelevant; all shards indexed.
			processed := idxRunAndWaitCounts(t, baseParams, bck,
				&apc.IndexShardMsg{NumWorkers: tc.nw, Prefix: pfx, SkipVerify: true})
			tassert.Fatalf(t, processed == int64(numShards),
				"first run: want %d processed, got %d", numShards, processed)
			tlog.Logf("Step 1 OK: all %d shards indexed\n", numShards)

			// Step 2: make the indexes stale without going through object replacement,
			// which intentionally removes them.
			for _, name := range names {
				idxMakeShardIndexStale(t, bck, name)
			}

			// Step 3: SkipVerify=true — trust HasShardIdx, skip stale-check entirely.
			processed = idxRunAndWaitCounts(t, baseParams, bck,
				&apc.IndexShardMsg{NumWorkers: tc.nw, Prefix: pfx, SkipVerify: true})
			tassert.Fatalf(t, processed == 0,
				"SkipVerify=true: want 0 processed (all skipped), got %d", processed)
			tlog.Logf("Step 3 OK: SkipVerify=true skipped all %d stale shards\n", numShards)

			// Step 4: SkipVerify=false (default) — detect stale and re-index all.
			// Also proves step 3 left the indexes untouched (still stale).
			processed = idxRunAndWaitCounts(t, baseParams, bck,
				&apc.IndexShardMsg{NumWorkers: tc.nw, Prefix: pfx})
			tassert.Fatalf(t, processed == int64(numShards),
				"SkipVerify=false after stale: want %d re-indexed, got %d", numShards, processed)
			tlog.Logf("Step 4 OK: SkipVerify=false re-indexed all %d stale shards\n", numShards)
		})
	}
}

// TestIndexShardConcurrentRead verifies that shard indexing does not block concurrent
// readers on the TARs: GETs must succeed during indexing, and busy skips must succeed
// once the readers finish.
func TestIndexShardConcurrentRead(t *testing.T) {
	var (
		proxyURL     = tools.RandomProxyURL(t)
		baseParams   = tools.BaseAPIParams(proxyURL)
		bck          = cmn.Bck{Name: "test-shard-idx-rdconc-" + trand.String(6), Provider: apc.AIS}
		numShards    = 1000
		numFiles     = 10
		fileSize     = 16 * cos.KiB
		numWorkers   = 8
		getsPerShard = 10
	)
	if testing.Short() {
		numShards = 20
	}

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()
	names := idxUploadTarShards(t, baseParams, bck, tmpDir, "" /*prefix*/, numShards, numFiles, fileSize)
	tlog.Logf("Uploaded %d TAR shards (%d files x %s, formats: GNU/PAX/USTAR)\n",
		numShards, numFiles, cos.ToSizeIEC(int64(fileSize), 0))

	for _, tc := range []struct {
		name string
		nw   int
	}{
		{"nw=none", xact.NwpNone},
		{"nw=default", xact.NwpDflt},
		{"nw=2", 2},
		{"nw=8", 8},
		{"nw=32", 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Pre-populate objCh so workers stay busy through the full xaction duration.
			objCh := make(chan string, numShards*getsPerShard)
			for range getsPerShard {
				for _, name := range names {
					objCh <- name
				}
			}
			close(objCh)

			errCh := make(chan error, numWorkers)
			var wg sync.WaitGroup
			for i := range numWorkers {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for name := range objCh {
						if _, gerr := api.GetObjectWithValidation(baseParams, bck, name, nil); gerr != nil {
							errCh <- fmt.Errorf("worker-%d GET %s: %w", id, name, gerr)
							return
						}
					}
				}(i)
			}

			tlog.Logf("Starting indexing xaction (workers=%d); %d GET workers running concurrently\n",
				tc.nw, numWorkers)
			idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw})
			wg.Wait()
			close(errCh)
			for gerr := range errCh {
				tassert.CheckFatal(t, gerr)
			}
			// The contended pass may skip a _busy_ shard
			idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw})
			idxValidate(t, bck, names, "" /*nonTarName*/, numFiles)
		})
	}
}

func TestIndexShardConcurrentGetBatch(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})
	const (
		numShards = 1
		numFiles  = 4096
		fileSize  = 512 * cos.KiB // ~2GiB shard. It must exceed the response buffering so that, with the
		// DT colocated below, the slow drainer keeps local assembly mid-transfer and the shard read-locked.
	)
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-gb-" + trand.String(6), Provider: apc.AIS}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()
	names := idxUploadTarShards(t, baseParams, bck, tmpDir, "" /*prefix*/, numShards, numFiles, fileSize)
	tlog.Logf("Uploaded %d TAR shards (%d files x %s)\n", numShards, numFiles, cos.ToSizeIEC(int64(fileSize), 0))

	// ColocOne pins the DT to the sole shard's HRW owner. Local assembly then keeps the shard
	// read-locked until we drain, so index-shard must skip it (busy) instead of blocking forever.
	in := make([]apc.MossIn, len(names))
	for i, name := range names {
		in[i] = apc.MossIn{ObjName: name}
	}
	req := &apc.MossReq{In: in, StreamingGet: true, Colocation: apc.ColocOne}
	rc, _, err := api.GetBatchStream(baseParams, bck, req)
	tassert.CheckFatal(t, err)
	defer rc.Close()

	stopDrain := cos.NewStopCh()
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		buf := make([]byte, cos.MiB)
		for {
			select {
			case <-stopDrain.Listen():
				return
			default:
			}
			if _, rerr := rc.Read(buf); rerr != nil {
				return
			}
			time.Sleep(50 * time.Millisecond) // throttle => stream stays mid-transfer => lock held
		}
	}()
	time.Sleep(2 * time.Second) // let the slow drain engage and the source read lock settle

	tlog.Logf("Indexing while a slow-reading %d-shard get-batch holds read locks\n", numShards)
	contended := idxRunAndWaitCounts(t, baseParams, bck, &apc.IndexShardMsg{})
	tassert.Fatalf(t, contended < int64(numShards),
		"expected >=1 shard left unindexed under the slow get-batch, but all %d were indexed", numShards)

	stopDrain.Close()
	drainWG.Wait()
	cos.DrainReader(rc)

	// Uncontended pass indexes exactly the shards skipped above. contended+clean == numShards
	clean := idxRunAndWaitCounts(t, baseParams, bck, &apc.IndexShardMsg{})
	tassert.Fatalf(t, contended+clean == int64(numShards),
		"busy-skipped shards must index once the lock is released: contended=%d + clean=%d != %d",
		contended, clean, numShards)
	idxValidate(t, bck, names, "" /*nonTarName*/, numFiles)
}

// TestIndexShardStress indexes a large set of shards and validates all indices.
// Scales with -short (reduced count) to fit in the regular test-short/test-long runs.
func TestIndexShardStress(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-stress-" + trand.String(6), Provider: apc.AIS}
		numShards  = 100
		numFiles   = 50
		fileSize   = 8 * cos.KiB
	)
	if testing.Short() {
		numShards = 10
		numFiles = 30
		fileSize = 4 * cos.KiB
	}

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()
	names := idxUploadTarShards(t, baseParams, bck, tmpDir, "" /*prefix*/, numShards, numFiles, fileSize)
	tlog.Logf("Uploaded %d TAR shards (%d files x %s each)\n",
		numShards, numFiles, cos.ToSizeIEC(int64(fileSize), 0))

	for _, tc := range []struct {
		name string
		nw   int
	}{
		{"nw=none", xact.NwpNone},
		{"nw=default", xact.NwpDflt},
		{"nw=2", 2},
		{"nw=8", 8},
		{"nw=32", 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Each sub-test has fresh data: the first gets the initial upload; subsequent
			// ones get data left re-uploaded at the end of the previous sub-test.
			idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw})
			tlog.Logf("Indexed %d shards; validating...\n", numShards)
			idxValidate(t, bck, names, "" /*nonTarName*/, numFiles)

			// Re-upload removes the previous indexes; the next run rebuilds them.
			tlog.Logln("Re-uploading shards (removes previous shard indexes)")
			idxReplaceShards(t, baseParams, bck, tmpDir, names, numFiles, fileSize)
			idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw})
			tlog.Logf("Re-indexed %d shards; validating...\n", numShards)
			idxValidate(t, bck, names, "" /*nonTarName*/, numFiles)
		})
	}
}

// TestIndexShardPartialReupload verifies index invalidation when only a subset of shards
// is re-uploaded between indexing passes.
//
// Key invariant: PUT clears HasShardIdx and removes the previous index object.
//
// Expected Stats.Objs progression (locally processed = indexed + reindexed; skipped excluded):
//   - first run:  N   — all shards fresh, all indexed
//   - second run: N/2 — re-uploaded half rebuilt; untouched half skipped
func TestIndexShardPartialReupload(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: "test-shard-idx-partial-" + trand.String(6), Provider: apc.AIS}
		numShards  = 200
		numFiles   = 10
		fileSize   = 4 * cos.KiB
	)
	if testing.Short() {
		numShards = 10
	}
	halved := numShards / 2

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	tmpDir := t.TempDir()

	for _, tc := range []struct {
		name string
		nw   int
	}{
		{"nw=none", xact.NwpNone},
		{"nw=default", xact.NwpDflt},
		{"nw=2", 2},
		{"nw=8", 8},
		{"nw=32", 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Fresh names per variant — ensures HasShardIdx=false at the start of each first run.
			pfx := tc.name + "/"
			names := idxUploadTarShards(t, baseParams, bck, tmpDir, pfx, numShards, numFiles, fileSize)

			// First run: all shards are fresh (never indexed) → all processed, none skipped.
			processed := idxRunAndWaitCounts(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw, Prefix: pfx})
			tlog.Logf("First run:  processed=%d\n", processed)
			tassert.Fatalf(t, processed == int64(numShards), "first run: want processed=%d, got %d", numShards, processed)

			// Re-upload half the shards, removing their previous indexes.
			idxReplaceShards(t, baseParams, bck, tmpDir, names[:halved], numFiles, fileSize)

			// Second run: replaced half is re-indexed; untouched half is skipped.
			processed = idxRunAndWaitCounts(t, baseParams, bck, &apc.IndexShardMsg{NumWorkers: tc.nw, Prefix: pfx})
			tlog.Logf("Second run: processed=%d\n", processed)
			tassert.Fatalf(t, processed == int64(halved), "second run: want processed=%d, got %d", halved, processed)

			idxValidate(t, bck, names, "" /*nonTarName*/, numFiles)
		})
	}
}

//
// helpers
//

type idxShardSummarySpec struct {
	numIndexed   int
	numUnindexed int
	numFiles     int
	fileSize     int
	numStale     int
	numInvalid   int
}

func idxPrepareShardSummary(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, tmpDir, prefix string,
	format tar.Format, spec idxShardSummarySpec) *apc.ShardSummResult {
	t.Helper()
	tassert.Fatalf(t, spec.numIndexed >= spec.numStale+spec.numInvalid,
		"summary test requires indexed=%d >= stale=%d + invalid=%d", spec.numIndexed, spec.numStale, spec.numInvalid)

	indexedPfx := prefix + "indexed/"
	unindexedPfx := prefix + "unindexed/"
	skipPfx := "skip/" + prefix

	indexed, indexedSizes := idxUploadTarShardsOneFormat(t, baseParams, bck, tmpDir, indexedPfx, spec.numIndexed, spec.numFiles, spec.fileSize, format)
	_, unindexedSizes := idxUploadTarShardsOneFormat(t, baseParams, bck, tmpDir, unindexedPfx, spec.numUnindexed, spec.numFiles, spec.fileSize, format)
	idxUploadTarShardsOneFormat(t, baseParams, bck, tmpDir, skipPfx, 1, spec.numFiles, spec.fileSize, format)

	idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{Prefix: indexedPfx})
	idxRunAndWait(t, baseParams, bck, &apc.IndexShardMsg{Prefix: skipPfx})

	tarSize := idxSumSizes(indexedSizes) + idxSumSizes(unindexedSizes)
	shardSize := idxSumSizes(indexedSizes)
	archivedObjs := uint64(spec.numIndexed) * uint64(spec.numFiles)
	for i := range spec.numStale {
		idxMakeShardIndexStale(t, bck, indexed[i])
		shardSize -= uint64(indexedSizes[i])
		archivedObjs -= uint64(spec.numFiles)
	}
	for i := spec.numStale; i < spec.numStale+spec.numInvalid; i++ {
		idxCorruptShardIndex(t, bck, indexed[i])
		shardSize -= uint64(indexedSizes[i])
		archivedObjs -= uint64(spec.numFiles)
	}
	return &apc.ShardSummResult{
		TarObjs:        uint64(spec.numIndexed + spec.numUnindexed),
		TarSize:        tarSize,
		Shards:         uint64(spec.numIndexed - spec.numStale - spec.numInvalid),
		ShardSize:      shardSize,
		ArchivedObjs:   archivedObjs,
		StaleIndexes:   uint64(spec.numStale),
		InvalidIndexes: uint64(spec.numInvalid),
	}
}

func idxAssertShardSummary(t *testing.T, got, want *apc.ShardSummResult) {
	t.Helper()
	tassert.Fatalf(t, *got == *want, "unexpected shard summary: got %+v, want %+v", got, want)
}

func idxCorruptShardIndex(t *testing.T, bck cmn.Bck, objName string) {
	t.Helper()
	idxPath := idxFindFile(bck, objName)
	tassert.Fatalf(t, idxPath != "", "TAR object %q: index file not found on any mountpath", objName)
	st, err := os.Stat(idxPath)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, os.WriteFile(idxPath, bytes.Repeat([]byte{'x'}, int(st.Size())), 0o644))
}

// idxMakeShardIndexStale changes only the index's recorded source checksum.
// Object replacement cannot be used: it intentionally removes the index.
func idxMakeShardIndexStale(t *testing.T, bck cmn.Bck, objName string) {
	t.Helper()

	idxPath := idxFindFile(bck, objName)
	tassert.Fatalf(t, idxPath != "", "TAR object %q: index file not found on any mountpath", objName)
	data, err := os.ReadFile(idxPath)
	tassert.CheckFatal(t, err)

	idx, err := archive.ReadShardIndex(bytes.NewReader(data), int64(len(data)), nil)
	tassert.CheckFatal(t, err)
	defer idx.Free()

	entries := make(map[string]archive.ShardIndexEntry, idx.Len())
	for name, entry := range idx.AllTestOnly() {
		entries[name] = entry
	}
	// keep the checksum type and value length: the in-place rewrite below
	// must preserve the size recorded in the index object's metadata
	src := idx.SrcCksum()
	val := []byte(src.Val())
	tassert.Fatalf(t, len(val) > 0, "TAR object %q: index has no source checksum", objName)
	val[0] = cos.Ternary(val[0] == '0', byte('1'), byte('0'))
	stale, err := archive.NewShardIndexTestOnly(cos.NewCksum(src.Ty(), string(val)), idx.SrcSize(), entries)
	tassert.CheckFatal(t, err)
	defer stale.Free()
	packed, err := stale.Pack()
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(packed) == len(data), "TAR object %q: stale index size changed from %d to %d", objName, len(data), len(packed))

	tassert.CheckFatal(t, os.WriteFile(idxPath, packed, cos.PermRWR))
}

// idxFindFile returns the on-disk FQN of the shard index for objName in bck.
// Requires initMountpaths to have been called in the test.
func idxFindFile(bck cmn.Bck, objName string) string {
	sysBck := cmn.Bck(*meta.SysBckShardIdx())
	idxObjName := string(bck.MakeUname(objName + core.IdxSuffix))
	for _, mi := range fs.GetAvail() {
		fqn := mi.MakePathFQN(&sysBck, fs.ObjCT, idxObjName)
		if cos.Stat(fqn) == nil {
			return fqn
		}
	}
	return ""
}

func idxAssertNoIndex(t *testing.T, bck cmn.Bck, names []string) {
	t.Helper()
	for _, name := range names {
		tassert.Fatalf(t, idxFindFile(bck, name) == "", "shard %q: index file still exists", name)
	}
}

// idxValidate checks that every name in tarNames has a valid index with numFiles entries,
// and that nonTarName (if non-empty) has no index.
func idxValidate(t *testing.T, bck cmn.Bck, tarNames []string, nonTarName string, numFiles int) {
	t.Helper()

	for _, name := range tarNames {
		idxPath := idxFindFile(bck, name)
		tassert.Fatalf(t, idxPath != "", "TAR object %q: index file not found on any mountpath", name)

		data, err := os.ReadFile(idxPath)
		tassert.CheckFatal(t, err)

		idx, err := archive.ReadShardIndex(bytes.NewReader(data), int64(len(data)), nil)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, idx.Len() == numFiles,
			"TAR object %q: expected %d index entries, got %d", name, numFiles, idx.Len())
		idx.Free()
	}
	tlog.Logf("Validated %d shard indices (%d entries each)\n", len(tarNames), numFiles)
	if nonTarName != "" {
		tassert.Fatalf(t, idxFindFile(bck, nonTarName) == "",
			"non-TAR object %q: unexpected index file found", nonTarName)
	}
}

// idxRunAndWait starts an ActIndexShard xaction with the given msg and waits for completion.
func idxRunAndWait(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, msg *apc.IndexShardMsg) string {
	t.Helper()
	xid, err := api.IndexBucketShards(baseParams, bck, msg)
	tassert.CheckFatal(t, err)
	err = api.WaitForXaction(baseParams, &xact.ArgsMsg{
		ID:      xid,
		Kind:    apc.ActIndexShard,
		Bck:     bck,
		Timeout: 2 * time.Minute,
	})
	tassert.CheckFatal(t, err)
	return xid
}

// idxRunAndWaitCounts starts an ActIndexShard xaction, waits for completion, and returns
// the cluster-wide aggregate of snap.Stats.Objs — the count of shards that were actually
// indexed or re-indexed (skipped shards do not contribute to Stats.Objs).
func idxRunAndWaitCounts(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, msg *apc.IndexShardMsg) (processed int64) {
	t.Helper()
	xid, err := api.IndexBucketShards(baseParams, bck, msg)
	tassert.CheckFatal(t, err)
	args := &xact.ArgsMsg{ID: xid, Kind: apc.ActIndexShard, Bck: bck, Timeout: 2 * time.Minute}
	err = api.WaitForXaction(baseParams, args)
	tassert.CheckFatal(t, err)
	snaps, err := api.QueryXactionSnaps(baseParams, args)
	tassert.CheckFatal(t, err)
	for _, tsnaps := range snaps {
		for _, snap := range tsnaps {
			if snap.ID == xid {
				processed += snap.Stats.Objs
			}
		}
	}
	return
}

func idxDeleteObjects(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, names []string) {
	t.Helper()
	for _, name := range names {
		err := api.DeleteObject(baseParams, bck, name)
		tassert.CheckFatal(t, err)
	}
}

var idxFormats = []struct {
	name   string
	format tar.Format
}{
	{"gnu", tar.FormatGNU},
	{"pax", tar.FormatPAX},
	{"ustar", tar.FormatUSTAR},
}

// idxUploadTarShards uploads numShards TAR archives and returns object names.
// It rotates through GNU/PAX/USTAR formats.
func idxUploadTarShards(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, tmpDir, prefix string, numShards, numFiles, fileSize int) []string {
	t.Helper()
	names := make([]string, numShards)
	for i := range numShards {
		objName := prefix + trand.String(8) + archive.ExtTar
		names[i] = objName
		idxPutOneTar(t, baseParams, bck, tmpDir, objName, numFiles, fileSize, idxFormats[i%len(idxFormats)].format)
	}
	return names
}

func idxUploadTarShardsOneFormat(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, tmpDir, prefix string,
	numShards, numFiles, fileSize int, format tar.Format) ([]string, []int64) {
	t.Helper()
	names := make([]string, numShards)
	sizes := make([]int64, numShards)
	for i := range numShards {
		objName := prefix + trand.String(8) + archive.ExtTar
		names[i] = objName
		sizes[i] = idxPutOneTar(t, baseParams, bck, tmpDir, objName, numFiles, fileSize, format)
	}
	return names, sizes
}

// idxReplaceShards re-uploads new TAR content under each name in names, rotating formats.
func idxReplaceShards(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, tmpDir string, names []string, numFiles, fileSize int) {
	t.Helper()
	for i, name := range names {
		idxPutOneTar(t, baseParams, bck, tmpDir, name, numFiles, fileSize, idxFormats[i%len(idxFormats)].format)
	}
}

// idxPutOneTar creates a random TAR archive (in the given format) and PUTs it to bck.
// Uses xxhash so that GetObjectWithValidation can verify object integrity.
func idxPutOneTar(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, tmpDir, objName string, numFiles, fileSize int, format tar.Format) int64 {
	t.Helper()
	localPath := filepath.Join(tmpDir, trand.String(8)+archive.ExtTar)
	err := tarch.CreateArchRandomFiles(localPath, format, archive.ExtTar, numFiles, fileSize,
		nil /*recExts*/, nil /*randNames*/, false /*dup*/, true /*randDir*/, false /*exactSize*/)
	tassert.CheckFatal(t, err)

	fi, err := os.Stat(localPath)
	tassert.CheckFatal(t, err)

	r, err := readers.New(&readers.Arg{
		Type:      readers.File,
		Path:      localPath,
		Size:      readers.ExistingFileSize,
		CksumType: cos.ChecksumOneXxh,
	})
	tassert.CheckFatal(t, err)

	_, err = api.PutObject(&api.PutArgs{
		BaseParams: baseParams,
		Bck:        bck,
		ObjName:    objName,
		Reader:     r,
		Size:       uint64(fi.Size()),
	})
	r.Close()
	tassert.CheckFatal(t, err)
	return fi.Size()
}

func idxSumSizes(sizes []int64) (total uint64) {
	for _, size := range sizes {
		total += uint64(size)
	}
	return
}
