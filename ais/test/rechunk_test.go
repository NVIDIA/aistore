// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

// TODO: on partial admission failure, have the proxy abort the failed attempt's UUID
// on started targets and confirm stopping before returning a retryable error.
// Otherwise, a retry can collide with the surviving job and fail with ErrXactUsePrev.
func rechunkBucket(bp api.BaseParams, bck cmn.Bck, msg *apc.RechunkMsg) (string, error) {
	return retryOnLoad(func() (string, error) { return api.RechunkBucket(bp, bck, msg) })
}

func TestRechunk(t *testing.T) {
	runProviderTests(t, testRechunk)
}

func testRechunk(t *testing.T, bck *meta.Bck) {
	// Skip mirrored buckets - mirroring and chunking are mutually exclusive
	if bck.Props.Mirror.Enabled {
		t.Skip("skipping: mirroring and chunking cannot be enabled together")
	}

	// 1) provision small and large sized objects in the same bucket with `ioContexts.chunksConf` set to `initialLimit`
	// 2) rechunk using api.RechunkBucket (direct POST approach)
	// 3) verify the chunking state of the objects
	tests := []struct {
		name         string
		initialLimit int64 // initial ObjSizeLimit (0 = infinite, all monolithic)
		finalLimit   int64 // final ObjSizeLimit after rechunk
		smallSize    int64 // small object size
		largeSize    int64 // large object size
		chunkSize    int64 // chunk size to use
		auto         bool  // whether the props change itself starts rechunk
	}{
		{
			name:         "disabled-to-chunked",
			initialLimit: 0,
			finalLimit:   50 * cos.KiB,
			chunkSize:    cmn.ChunkSizeMin,
			smallSize:    10 * cos.KiB,  // monolithic => monolithic
			largeSize:    100 * cos.KiB, // monolithic => chunked
			auto:         true,
		},
		{
			name:         "chunked-to-disabled",
			initialLimit: 50 * cos.KiB,
			finalLimit:   0, // change to no chunking (all monolithic)
			chunkSize:    cmn.ChunkSizeMin,
			smallSize:    10 * cos.KiB,  // monolithic => monolithic
			largeSize:    100 * cos.KiB, // chunked => monolithic
		},
		{
			name:         "monolithic-to-chunked",
			initialLimit: 1 * cos.MiB,
			finalLimit:   50 * cos.KiB,
			chunkSize:    cmn.ChunkSizeMin,
			smallSize:    10 * cos.KiB,  // monolithic => monolithic
			largeSize:    100 * cos.KiB, // monolithic => chunked
			auto:         true,
		},
		{
			name:         "chunked-to-monolithic",
			initialLimit: 50 * cos.KiB,
			finalLimit:   1 * cos.MiB,
			chunkSize:    cmn.ChunkSizeMin,
			smallSize:    10 * cos.KiB,  // monolithic => monolithic
			largeSize:    100 * cos.KiB, // chunked => monolithic
		},
		{
			name:         "rechunk-smaller-chunks",
			initialLimit: 50 * cos.KiB,
			finalLimit:   60 * cos.KiB,
			chunkSize:    cmn.ChunkSizeMin,
			smallSize:    10 * cos.KiB,  // monolithic => monolithic
			largeSize:    100 * cos.KiB, // chunked => chunked
		},
	}

	for _, tt := range tests {
		for _, approach := range []string{"xaction", "post"} {
			t.Run(tt.name+"/"+approach, func(t *testing.T) {
				testRechunkScenario(t, bck, tt.smallSize, tt.largeSize, tt.initialLimit, tt.finalLimit, tt.chunkSize, approach, tt.auto)
			})
		}
	}
}

// startRechunk triggers rechunk using one of two approaches:
// - "xaction": Change bucket props, which starts rechunk when the change requires chunking monolithic objects
// - "post": Change bucket props, wait for the automatic rechunk, and start another via `api.RechunkBucket`
func startRechunk(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, objSizeLimit, chunkSize int64, prefix, approach string) (xid string, err error) {
	t.Helper()

	switch approach {
	case "xaction":
		return setRechunkProps(baseParams, bck, objSizeLimit, chunkSize)

	case "post":
		if err := setRechunkPropsAndWait(baseParams, bck, objSizeLimit, chunkSize); err != nil {
			return "", err
		}
		return rechunkBucket(baseParams, bck, &apc.RechunkMsg{Prefix: prefix})

	default:
		t.Fatalf("unknown rechunk approach: %q (must be 'xaction' or 'post')", approach)
		return "", nil
	}
}

func setRechunkProps(bp api.BaseParams, bck cmn.Bck, objSizeLimit, chunkSize int64) (string, error) {
	return setBucketChunks(bp, bck, &cmn.ChunksConfToSet{
		ObjSizeLimit: apc.Ptr(cos.SizeIEC(objSizeLimit)), ChunkSize: apc.Ptr(cos.SizeIEC(chunkSize)),
	})
}

func setRechunkPropsAndWait(bp api.BaseParams, bck cmn.Bck, objSizeLimit, chunkSize int64) error {
	return setBucketChunksAndWait(bp, bck, &cmn.ChunksConfToSet{
		ObjSizeLimit: apc.Ptr(cos.SizeIEC(objSizeLimit)), ChunkSize: apc.Ptr(cos.SizeIEC(chunkSize)),
	})
}

func testRechunkScenario(t *testing.T, bckMeta *meta.Bck, smallSize, largeSize, initialLimit, finalLimit, chunkSize int64, approach string, auto bool) {
	var (
		numSmall   = 5
		numLarge   = 5
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		err        error
	)

	// For file size range calculation, use the original chunkSize to keep object sizes small
	fileSizeDelta := chunkSize

	// For cloud backends, use 5MiB chunk size (minimum) to avoid exceeding 9999 chunk limit
	// when adjustFileSizeRange bumps object sizes to 70-140MiB
	provider := bckMeta.Provider
	if bckMeta.Backend() != nil {
		provider = bckMeta.Backend().Provider
	}
	if provider == apc.AWS || provider == apc.GCP || provider == apc.OCI {
		chunkSize = 5 * cos.MiB
	}

	initMountpaths(t, proxyURL)

	// Save original bucket props for cleanup
	origChunks := bckMeta.Props.Chunks
	bck := bckMeta.Clone()

	t.Cleanup(func() {
		err := setBucketChunksAndWait(baseParams, bck, &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(origChunks.ObjSizeLimit),
			ChunkSize:    apc.Ptr(origChunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})

	// Set initial chunk config
	tlog.Logfln("Setting initial chunk config (limit=%s, chunkSize=%s)...", cos.ToSizeIEC(initialLimit, 0), cos.ToSizeIEC(chunkSize, 0))
	err = setRechunkPropsAndWait(baseParams, bck, initialLimit, chunkSize)
	tassert.CheckFatal(t, err)

	// Create objects with initial config
	tlog.Logfln("Creating %d small objects (size=%s) and %d large objects (size=%s)...",
		numSmall, cos.ToSizeIEC(smallSize, 0), numLarge, cos.ToSizeIEC(largeSize, 0))

	// Use unique prefix for isolation in shared remote buckets
	testPrefix := "rechunk/" + trand.String(8) + "/"
	mSmall := ioContext{
		t:             t,
		bck:           bck,
		num:           numSmall,
		fileSizeRange: [2]uint64{uint64(smallSize + 1), uint64(smallSize + fileSizeDelta - 1)},
		prefix:        testPrefix + "small-",
		chunksConf:    &ioCtxChunksConf{multipart: false},
	}
	mSmall.init(true /*cleanup*/)
	mSmall.puts()

	mLarge := ioContext{
		t:             t,
		bck:           bck,
		num:           numLarge,
		fileSizeRange: [2]uint64{uint64(largeSize + 1), uint64(largeSize + fileSizeDelta - 1)},
		prefix:        testPrefix + "large-",
		chunksConf:    &ioCtxChunksConf{multipart: false},

		skipRemoteEvict: true, // don't evict cached objects from mSmall
	}
	mLarge.init(true /*cleanup*/)
	mLarge.puts()

	// Verify initial state
	validateChunking(t, baseParams, bck, initialLimit, chunkSize, &mSmall, &mLarge, testPrefix, "initial")

	if approach == "xaction" && !auto {
		// raising the threshold applies to subsequent writes only: no rechunk, no layout change
		tlog.Logfln("Setting limit=%s (expecting no rechunk)...", cos.ToSizeIEC(finalLimit, 0))
		xid, err := setRechunkProps(baseParams, bck, finalLimit, chunkSize)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, xid == "", "expected no rechunk, got %q", xid)
		validateChunking(t, baseParams, bck, initialLimit, chunkSize, &mSmall, &mLarge, testPrefix, "unchanged")
		return
	}

	// Start rechunk with new config (only objects with our test prefix)
	tlog.Logfln("Starting rechunk (approach=%s, limit=%s, chunkSize=%s, prefix=%s)...", approach, cos.ToSizeIEC(finalLimit, 0), cos.ToSizeIEC(chunkSize, 0), testPrefix)
	xid, err := startRechunk(t, baseParams, bck, finalLimit, chunkSize, testPrefix, approach)
	if err != nil && ensurePrevRebalanceIsFinished(baseParams, err) {
		// can retry
		xid, err = startRechunk(t, baseParams, bck, finalLimit, chunkSize, testPrefix, approach)
	}

	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, xid != "", "rechunk xaction ID should not be empty")

	// Wait for rechunk to complete
	tlog.Logfln("Waiting for rechunk xaction %s to complete...", xid)
	err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActRechunk, Bck: bck, Timeout: 2 * time.Minute})
	tassert.CheckFatal(t, err)

	// Verify final state after rechunk
	validateChunking(t, baseParams, bck, finalLimit, chunkSize, &mSmall, &mLarge, testPrefix, "after rechunk")

	tlog.Logfln("SUCCESS: Rechunk completed and validated")
}

func TestRechunkAbort(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})
	var (
		numObjs    = 10000         // large enough to ensure rechunk takes time
		objSize    = 100 * cos.KiB // objects that will be chunked
		chunkSize  = cmn.ChunkSizeMin
		sizeLimit  = 50 * cos.KiB // chunk objects > 50KiB
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	// Save original bucket props for cleanup
	p, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		err := setBucketChunksAndWait(baseParams, bck, &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(p.Chunks.ObjSizeLimit),
			ChunkSize:    apc.Ptr(p.Chunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})

	testPrefix := "rechunk-abort/" + trand.String(8) + "/"
	m := ioContext{
		t:             t,
		bck:           bck,
		num:           numObjs,
		fileSizeRange: [2]uint64{uint64(objSize), uint64(objSize + chunkSize - 1)},
		prefix:        testPrefix,
		chunksConf:    &ioCtxChunksConf{multipart: false},
	}
	m.init(true /*cleanup*/)
	m.puts()

	// Start rechunk with xaction approach
	tlog.Logfln("Starting rechunk (limit=%s, chunkSize=%s)...", cos.ToSizeIEC(int64(sizeLimit), 0), cos.ToSizeIEC(int64(chunkSize), 0))
	xid, err := startRechunk(t, baseParams, bck, int64(sizeLimit), int64(chunkSize), testPrefix, "xaction")
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, xid != "", "rechunk xaction ID should not be empty")
	tlog.Logfln("Rechunk xaction started with ID: %s", xid)

	// Wait a bit to let rechunk start processing some objects
	time.Sleep(500 * time.Millisecond)

	// Abort the rechunk xaction
	tlog.Logfln("Aborting rechunk xaction %s...", xid)
	abortArgs := &xact.ArgsMsg{
		ID:   xid,
		Kind: apc.ActRechunk,
		Bck:  bck,
	}
	err = api.AbortXaction(baseParams, abortArgs)
	tassert.CheckFatal(t, err)
	err = api.WaitForXaction(baseParams, abortArgs)
	tassert.CheckFatal(t, err)
	tlog.Logln("Rechunk xaction aborted successfully")

	// Abort signals the workers; wait for Finish before listing their rewritten objects.
	numTargets := tools.GetClusterMap(t, proxyURL).CountActiveTs()
	_, err = api.WaitForSnaps(baseParams, abortArgs, func(snaps xact.MultiSnap) (bool, bool, error) {
		return allTargetsFinished(snaps, numTargets), false, nil
	})
	tassert.CheckFatal(t, err)

	// List objects and count how many are chunked (informational)
	tlog.Logln("Listing objects to check chunking state after abort...")
	lsmsg := &apc.LsoMsg{Props: apc.GetPropsChunked}
	lst, err := api.ListObjects(baseParams, bck, lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(lst.Entries) == numObjs, "expected %d total objects, got %d", numObjs, len(lst.Entries))

	var chunkedCount int
	for _, entry := range lst.Entries {
		if (entry.Flags & apc.EntryIsChunked) != 0 {
			chunkedCount++
		}
	}
	tlog.Logfln("After abort: %d/%d objects are chunked (partial rechunk completed)", chunkedCount, len(lst.Entries))
	if chunkedCount == 0 || chunkedCount == numObjs {
		tlog.Logfln("Warning: all objects are chunked or none are chunked after abort")
	}

	// Validate all objects are accessible and not corrupted
	tlog.Logln("Validating object data integrity after abort...")
	m.gets(nil, true /*withValidation*/)
	tlog.Logfln("SUCCESS: All %d objects validated successfully after rechunk abort", m.num)
}

// IC abort carries the cause to the peers
func TestRechunkPeerAbort(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal, MinTargets: 2, Long: true, NonRoot: true})
	var (
		bck      = cmn.Bck{Name: "rechunk-abort" + cos.GenTie(), Provider: apc.AIS}
		m        = &ioContext{t: t, num: 1, fileSize: 8 * cos.MiB, bck: bck, chunksConf: &ioCtxChunksConf{multipart: true, numChunks: 8}}
		proxyURL = tools.RandomProxyURL(t)
		bp       = tools.BaseAPIParams(proxyURL)
		props    = &cmn.BpropsToSet{Chunks: &cmn.ChunksConfToSet{ObjSizeLimit: apc.Ptr(cos.SizeIEC(0))}}
	)
	tools.CreateBucket(t, proxyURL, bck, props, true /*cleanup*/)
	m.initAndSaveState(true /*cleanup*/)
	m.puts()

	tsi, err := m.smap.HrwObjName2T(meta.CloneBck(&bck), m.objNames[0])
	tassert.CheckFatal(t, err)
	mpathsReadOnly(t, bp, tsi, &bck, fs.WorkCT)

	// keep the peers running until the IC abort
	rcs := holdPeerObjs(t, bp, m.smap, bck, tsi.ID())

	xid, err := rechunkBucket(bp, bck, &apc.RechunkMsg{})
	tassert.CheckFatal(t, err)
	args := &xact.ArgsMsg{ID: xid, Kind: apc.ActRechunk, Timeout: 30 * time.Second}
	_, err = api.WaitForSnaps(bp, args, func(snaps xact.MultiSnap) (bool, bool, error) {
		return peersAborted(snaps, tsi.ID(), len(rcs)), false, nil
	})
	tassert.Fatalf(t, err == nil, "peers did not abort after %s failed: %v", tsi.StringEx(), err)
	for _, rc := range rcs {
		rc.Close()
	}
	snaps, err := api.WaitForSnaps(bp, args, func(snaps xact.MultiSnap) (bool, bool, error) {
		return allTargetsFinished(snaps, m.smap.CountActiveTs()), false, nil
	})
	tassert.CheckFatal(t, err)

	checkPeerAbortCause(t, snaps, tsi, os.ErrPermission.Error())
	checkICAbortCause(t, bp, args, snaps, tsi)
}

func holdPeerObjs(t *testing.T, bp api.BaseParams, smap *meta.Smap, bck cmn.Bck, tid string) (rcs []io.ReadCloser) {
	const size = 64 * cos.MiB // > socket buffers (the GET blocks)
	for _, si := range smap.Tmap {
		if si.ID() == tid || si.InMaintOrDecomm() {
			continue
		}
		objName := tools.GenerateObjectNameOnTarget("held-", bck, smap, si)
		r, err := readers.New(&readers.Arg{Type: readers.Rand, Size: size, CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		_, err = api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: objName, Reader: r})
		tassert.CheckFatal(t, err)
		rc, _, err := api.GetObjectReader(bp, bck, objName, nil)
		tassert.CheckFatal(t, err)
		t.Cleanup(func() { rc.Close() })
		rcs = append(rcs, rc)
	}
	return rcs
}

type chunkProps struct {
	sizeLimit int64
	chunkSize int64
}

func TestRechunkTwice(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	tests := []struct {
		name                 string
		firstProps           chunkProps
		secondProps          chunkProps
		expectedErrorMessage string
	}{
		{
			name:                 "same-args",
			firstProps:           chunkProps{sizeLimit: 50 * cos.KiB, chunkSize: cmn.ChunkSizeMin},
			secondProps:          chunkProps{sizeLimit: 50 * cos.KiB, chunkSize: cmn.ChunkSizeMin},
			expectedErrorMessage: "is already running - not starting",
		},
		{
			name:        "different-args",
			firstProps:  chunkProps{sizeLimit: 50 * cos.KiB, chunkSize: cmn.ChunkSizeMin},
			secondProps: chunkProps{sizeLimit: 30 * cos.KiB, chunkSize: cmn.ChunkSizeMin},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testRechunkTwiceScenario(t, tt.firstProps, tt.secondProps, tt.expectedErrorMessage)
		})
	}
}

func testRechunkTwiceScenario(t *testing.T, firstProps, secondProps chunkProps, expectedErrorMsg string) {
	var (
		numObjs    = 5000 // large enough to ensure rechunk takes time
		objSize    = 100 * cos.KiB
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	// Save original bucket props for cleanup
	p, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		err := setBucketChunksAndWait(baseParams, bck, &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(p.Chunks.ObjSizeLimit), ChunkSize: apc.Ptr(p.Chunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})

	testPrefix := "rechunk-twice/" + trand.String(8) + "/"
	tlog.Logfln("Creating %d objects (size=%s) as monolithic...", numObjs, cos.ToSizeIEC(int64(objSize), 0))
	m := ioContext{
		t:             t,
		bck:           bck,
		num:           numObjs,
		fileSizeRange: [2]uint64{uint64(objSize), uint64(objSize + int(firstProps.chunkSize) - 1)},
		prefix:        testPrefix,
		chunksConf:    &ioCtxChunksConf{multipart: false},
	}
	m.init(true /*cleanup*/)
	m.puts()

	tlog.Logfln("Starting first rechunk (limit=%s, chunkSize=%s)...",
		cos.ToSizeIEC(firstProps.sizeLimit, 0), cos.ToSizeIEC(firstProps.chunkSize, 0))
	xid1, err := startRechunk(t, baseParams, bck, firstProps.sizeLimit, firstProps.chunkSize, testPrefix, "xaction")
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, xid1 != "", "first rechunk xaction ID should not be empty")
	args1 := xact.ArgsMsg{ID: xid1, Kind: apc.ActRechunk, Bck: bck, Timeout: 2 * time.Minute}
	snaps, err := api.WaitForSnaps(baseParams, &args1, args1.Started())
	tassert.CheckFatal(t, err)
	_, running, err := snaps.RunningTarget(xid1)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, running != nil, "rechunk %s finished before duplicate-start check", xid1)

	var xid2 string
	if expectedErrorMsg != "" {
		xid2, err = api.RechunkBucket(baseParams, bck, &apc.RechunkMsg{})
		tassert.Fatalf(t, err != nil, "expected error when starting duplicate rechunk, got xid=%q", xid2)
		herr, ok := err.(*cmn.ErrHTTP)
		tassert.Fatalf(t, ok && strings.Contains(herr.Message, expectedErrorMsg),
			"expected error containing %q, got: %v", expectedErrorMsg, err)
		xid2 = xid1
	} else {
		xid2, err = setRechunkProps(baseParams, bck, secondProps.sizeLimit, secondProps.chunkSize)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, xid2 != "" && xid2 != xid1, "expected replacement rechunk, got %q after %q", xid2, xid1)
		status, err := api.WaitForXactionIC(baseParams, &args1)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, status.AbortedX, "expected rechunk %s to be aborted, got %+v", xid1, status)
	}

	status, err := api.WaitForXactionIC(baseParams,
		&xact.ArgsMsg{ID: xid2, Kind: apc.ActRechunk, Bck: bck, Timeout: 5 * time.Minute})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, !status.AbortedX && status.ErrMsg == "", "expected rechunk %s to succeed, got %+v", xid2, status)

	lsmsg := &apc.LsoMsg{Props: apc.GetPropsChunked}
	lst, err := api.ListObjects(baseParams, bck, lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(lst.Entries) == numObjs, "expected %d total objects, got %d", numObjs, len(lst.Entries))
	for _, entry := range lst.Entries {
		tassert.Fatalf(t, entry.Flags&apc.EntryIsChunked != 0, "expected %q to be chunked", entry.Name)
	}
	for _, objName := range m.objNames {
		op, err := api.HeadObjectV2(baseParams, bck, objName, apc.JoinProps(apc.GetPropsChunked, apc.GetPropsSize), api.HeadArgs{})
		tassert.CheckFatal(t, err)
		wantCount := int((op.Size + secondProps.chunkSize - 1) / secondProps.chunkSize)
		tassert.Fatalf(t, op.Chunks != nil && op.Chunks.ChunkCount == wantCount && op.Chunks.MaxChunkSize == secondProps.chunkSize,
			"expected %q to have %d chunks of up to %s, got %+v", objName, wantCount, cos.ToSizeIEC(secondProps.chunkSize, 0), op.Chunks)
	}
	m.gets(nil, true /*withValidation*/)
}

func TestRechunkWhenRebRes(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	var (
		numObjs   = 20000 // large enough to ensure rebalance takes time
		objSize   = 200 * cos.KiB
		chunkSize = cmn.ChunkSizeMin
		sizeLimit = 50 * cos.KiB
		m         = ioContext{
			t:             t,
			num:           numObjs,
			fileSizeRange: [2]uint64{uint64(objSize), uint64(objSize + chunkSize - 1)},
			chunksConf:    &ioCtxChunksConf{multipart: false},
		}
	)

	m.initAndSaveState(true /*cleanup*/)
	m.expectTargets(2)

	// Prepare for rebalance
	target := m.startMaintenanceNoRebalance()
	tools.CreateBucket(t, m.proxyURL, m.bck, nil, true /*cleanup*/)
	m.puts()

	baseParams := tools.BaseAPIParams(m.proxyURL)

	// Save original bucket props for cleanup
	p, err := api.HeadBucket(baseParams, m.bck, false)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		err := setBucketChunksAndWait(baseParams, m.bck, &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(p.Chunks.ObjSizeLimit),
			ChunkSize:    apc.Ptr(p.Chunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})

	// Configure chunking on the bucket BEFORE triggering rebalance
	tlog.Logfln("Setting chunk config (limit=%s, chunkSize=%s)...",
		cos.ToSizeIEC(int64(sizeLimit), 0), cos.ToSizeIEC(int64(chunkSize), 0))
	err = setRechunkPropsAndWait(baseParams, m.bck, int64(sizeLimit), int64(chunkSize))
	tassert.CheckFatal(t, err)

	// Trigger rebalance right before attempting rechunk
	rebID := m.stopMaintenance(target)
	defer func() {
		args := xact.ArgsMsg{ID: rebID, Kind: apc.ActRebalance, Timeout: tools.RebalanceTimeout}
		tools.WaitForRebalance(baseParams, &args)
	}()

	xargs := xact.ArgsMsg{Kind: apc.ActRebalance, Timeout: tools.RebalanceStartTimeout}
	_, err = api.WaitForSnaps(baseParams, &xargs, xargs.Started())
	tassert.CheckFatal(t, err)
	tlog.Logln("Rebalance is now running")
	before, err := api.HeadBucket(baseParams, m.bck, false)
	tassert.CheckFatal(t, err)
	validateWarmGet := !before.Cksum.ValidateWarmGet
	newChunkSize := cos.SizeIEC(2 * chunkSize)
	xid, err := api.SetBucketProps(baseParams, m.bck, &cmn.BpropsToSet{
		Cksum:  &cmn.CksumConfToSet{ValidateWarmGet: apc.Ptr(validateWarmGet)},
		Chunks: &cmn.ChunksConfToSet{ChunkSize: &newChunkSize},
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, xid == "", "chunk-size update started rechunk %q", xid)
	before, err = api.HeadBucket(baseParams, m.bck, false)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, before.Cksum.ValidateWarmGet == validateWarmGet && before.Chunks.ChunkSize == newChunkSize,
		"expected checksum and chunk-size updates to succeed during rebalance")
	_, err = api.SetBucketProps(baseParams, m.bck, &cmn.BpropsToSet{Chunks: &cmn.ChunksConfToSet{
		ObjSizeLimit: apc.Ptr(cos.SizeIEC(sizeLimit / 2)),
	}})
	tassert.Fatalf(t, err != nil, "expected lowering the chunking threshold to fail during rebalance")
	after, err := api.HeadBucket(baseParams, m.bck, false)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, before.Chunks == after.Chunks,
		"chunk properties changed after rejected update: %+v => %+v", before.Chunks, after.Chunks)

	// Try to start rechunk while rebalance is running - should fail immediately
	tlog.Logln("Attempting to start rechunk while rebalance is running...")
	rechunkArgs := &xact.ArgsMsg{
		Kind: apc.ActRechunk,
		Bck:  m.bck,
	}
	_, err = api.StartXaction(baseParams, rechunkArgs, "")

	tassert.Fatalf(t, err != nil, "expected error when starting rechunk during rebalance, but got none")
}

func TestRechunkPrefix(t *testing.T) {
	var (
		numPrefixed    = 50
		numNonPrefixed = 50
		objSize        = 100 * cos.KiB
		chunkSize      = cmn.ChunkSizeMin
		sizeLimit      = int64(0) // restore explicitly chunked objects to monolithic
		targetPrefix   = "prefixed-"
		otherPrefix    = "other-"
		proxyURL       = tools.RandomProxyURL(t)
		baseParams     = tools.BaseAPIParams(proxyURL)
		bck            = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	// Save original bucket props for cleanup
	p, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		err := setBucketChunksAndWait(baseParams, bck, &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(p.Chunks.ObjSizeLimit),
			ChunkSize:    apc.Ptr(p.Chunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})

	// Establish the desired layout before creating deliberately non-conforming objects.
	err = setRechunkPropsAndWait(baseParams, bck, sizeLimit, int64(chunkSize))
	tassert.CheckFatal(t, err)
	maxSize := objSize + chunkSize - 1
	numChunks := (maxSize + chunkSize - 1) / chunkSize

	// Explicit multipart upload remains a per-object override when auto-chunking is disabled.
	tlog.Logfln("Creating %d objects with prefix %q (size=%s)...", numPrefixed, targetPrefix, cos.ToSizeIEC(int64(objSize), 0))
	mPrefixed := ioContext{
		t:             t,
		bck:           bck,
		num:           numPrefixed,
		fileSizeRange: [2]uint64{uint64(objSize), uint64(objSize + chunkSize - 1)},
		prefix:        targetPrefix,
		chunksConf:    &ioCtxChunksConf{multipart: true, numChunks: numChunks},
	}
	mPrefixed.init(true /*cleanup*/)
	mPrefixed.puts()

	// Create objects with different prefix
	tlog.Logfln("Creating %d objects with prefix %q (size=%s)...", numNonPrefixed, otherPrefix, cos.ToSizeIEC(int64(objSize), 0))
	mOther := ioContext{
		t:             t,
		bck:           bck,
		num:           numNonPrefixed,
		fileSizeRange: [2]uint64{uint64(objSize), uint64(objSize + chunkSize - 1)},
		prefix:        otherPrefix,
		chunksConf:    &ioCtxChunksConf{multipart: true, numChunks: numChunks},
	}
	mOther.init(true /*cleanup*/)
	mOther.puts()

	// Run rechunk with prefix filter using api.RechunkBucket
	tlog.Logfln("Starting rechunk with prefix filter %q (limit=%s, chunkSize=%s)...",
		targetPrefix, cos.ToSizeIEC(sizeLimit, 0), cos.ToSizeIEC(int64(chunkSize), 0))
	xid, err := rechunkBucket(baseParams, bck, &apc.RechunkMsg{Prefix: targetPrefix})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, xid != "", "rechunk xaction ID should not be empty")
	tlog.Logfln("Rechunk xaction started with ID: %s", xid)

	// Wait for rechunk to complete
	tlog.Logln("Waiting for rechunk to complete...")
	err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActRechunk, Bck: bck, Timeout: 5 * time.Minute})
	tassert.CheckFatal(t, err)
	tlog.Logln("Rechunk completed")

	// List objects and validate chunking state
	tlog.Logln("Validating chunking state - only non-prefixed objects should remain chunked...")
	lsmsg := &apc.LsoMsg{Props: apc.GetPropsChunked}
	lst, err := api.ListObjects(baseParams, bck, lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	expectedTotal := numPrefixed + numNonPrefixed
	tassert.Fatalf(t, len(lst.Entries) == expectedTotal,
		"expected %d total objects, got %d", expectedTotal, len(lst.Entries))

	var prefixedChunked, otherChunked int
	var prefixedTotal, otherTotal int

	for _, entry := range lst.Entries {
		isChunked := (entry.Flags & apc.EntryIsChunked) != 0
		hasPrefixed := strings.HasPrefix(entry.Name, targetPrefix)
		hasOther := strings.HasPrefix(entry.Name, otherPrefix)

		if hasPrefixed {
			prefixedTotal++
			if isChunked {
				prefixedChunked++
			}
		} else if hasOther {
			otherTotal++
			if isChunked {
				otherChunked++
			}
		}
	}

	tlog.Logfln("Prefixed objects (%s): %d/%d chunked", targetPrefix, prefixedChunked, prefixedTotal)
	tlog.Logfln("Other objects (%s): %d/%d chunked", otherPrefix, otherChunked, otherTotal)

	// Validate counts
	tassert.Fatalf(t, prefixedTotal == numPrefixed, "expected %d prefixed objects, found %d", numPrefixed, prefixedTotal)
	tassert.Fatalf(t, otherTotal == numNonPrefixed, "expected %d other objects, found %d", numNonPrefixed, otherTotal)

	// Validate that prefixed objects were restored to monolithic.
	tassert.Fatalf(t, prefixedChunked == 0, "expected 0 prefixed objects to remain chunked, but %d are", prefixedChunked)

	// Validate that non-prefixed objects retain their explicit multipart layout.
	tassert.Fatalf(t, otherChunked == numNonPrefixed, "expected all %d other objects to remain chunked, but only %d are", numNonPrefixed, otherChunked)

	// Validate chunks on disk
	tlog.Logfln("Validating chunk files on disk for prefixed objects...")
	validateChunksOnDisk(t, &mPrefixed, false /*shouldBeChunked*/, int64(chunkSize))

	tlog.Logfln("Validating chunk files on disk for other objects...")
	validateChunksOnDisk(t, &mOther, true /*shouldBeChunked*/, int64(chunkSize))
}

func TestRechunkIdempotent(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	var (
		numSmall  = 50
		numLarge  = 50
		smallSize = 30 * cos.KiB
		largeSize = 100 * cos.KiB
		chunkSize = cmn.ChunkSizeMin
		sizeLimit = 50 * cos.KiB // between small and large
		proxyURL  = tools.RandomProxyURL(t)
		bck       = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	initMountpaths(t, proxyURL)

	baseParams := tools.BaseAPIParams(proxyURL)

	// Save original bucket props for cleanup
	p, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		err := setBucketChunksAndWait(baseParams, bck, &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(p.Chunks.ObjSizeLimit),
			ChunkSize:    apc.Ptr(p.Chunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})

	// Create small objects
	testPrefix := "rechunk-idempotent/" + trand.String(8) + "/"
	tlog.Logfln("Creating %d small objects (size=%s)...", numSmall, cos.ToSizeIEC(int64(smallSize), 0))
	mSmall := ioContext{
		t:             t,
		bck:           bck,
		num:           numSmall,
		fileSizeRange: [2]uint64{uint64(smallSize), uint64(smallSize + cos.KiB - 1)},
		prefix:        testPrefix + "small-",
		chunksConf:    &ioCtxChunksConf{multipart: false},
	}
	mSmall.init(true /*cleanup*/)
	mSmall.puts()

	// Create large objects
	tlog.Logfln("Creating %d large objects (size=%s)...", numLarge, cos.ToSizeIEC(int64(largeSize), 0))
	mLarge := ioContext{
		t:             t,
		bck:           bck,
		num:           numLarge,
		fileSizeRange: [2]uint64{uint64(largeSize), uint64(largeSize + cos.KiB - 1)},
		prefix:        testPrefix + "large-",
		chunksConf:    &ioCtxChunksConf{multipart: false},
	}
	mLarge.init(true /*cleanup*/)
	mLarge.puts()

	// First rechunk with xaction approach
	tlog.Logfln("Starting first rechunk (limit=%s, chunkSize=%s)...",
		cos.ToSizeIEC(int64(sizeLimit), 0), cos.ToSizeIEC(int64(chunkSize), 0))
	xid1, err := startRechunk(t, baseParams, bck, int64(sizeLimit), int64(chunkSize), testPrefix, "xaction")
	tassert.CheckFatal(t, err)
	tlog.Logfln("First rechunk xaction started with ID: %s", xid1)

	// Wait for first rechunk to complete
	tlog.Logln("Waiting for first rechunk to complete...")
	err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid1, Kind: apc.ActRechunk, Bck: bck, Timeout: 5 * time.Minute})
	tassert.CheckFatal(t, err)
	tlog.Logln("First rechunk completed")

	// Validate: only large objects should be chunked
	tlog.Logln("Validating chunking state after first rechunk...")
	validateChunking(t, baseParams, bck, int64(sizeLimit), int64(chunkSize), &mSmall, &mLarge, testPrefix, "after first rechunk")

	// Capture first rechunk state
	lsmsg := &apc.LsoMsg{Props: apc.GetPropsChunked}
	lst1, err := api.ListObjects(baseParams, bck, lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	var chunkedCount1 int
	for _, entry := range lst1.Entries {
		if (entry.Flags & apc.EntryIsChunked) != 0 {
			chunkedCount1++
		}
	}
	tlog.Logfln("After first rechunk: %d/%d objects are chunked", chunkedCount1, len(lst1.Entries))
	chunkPaths := make(map[string][]string, len(mLarge.objNames))
	for _, objName := range mLarge.objNames {
		chunkPaths[objName] = mLarge.findObjChunksOnDisk(mLarge.bck, objName)
	}

	// Second rechunk (idempotent - same config, xaction approach)
	tlog.Logln("Starting second rechunk xaction (idempotent)...")
	xid2, err := rechunkBucket(baseParams, bck, &apc.RechunkMsg{Prefix: testPrefix})
	tassert.CheckFatal(t, err)
	tlog.Logfln("Second rechunk xaction started with ID: %s", xid2)

	// Wait for second rechunk to complete
	tlog.Logln("Waiting for second rechunk to complete...")
	err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid2, Kind: apc.ActRechunk, Bck: bck, Timeout: 5 * time.Minute})
	tassert.CheckFatal(t, err)
	tlog.Logln("Second rechunk completed")

	// Validate: chunking state should be identical
	tlog.Logln("Validating chunking state after second rechunk (should be identical)...")
	validateChunking(t, baseParams, bck, int64(sizeLimit), int64(chunkSize), &mSmall, &mLarge, testPrefix, "after second rechunk")

	// Capture second rechunk state
	lst2, err := api.ListObjects(baseParams, bck, lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	var chunkedCount2 int
	for _, entry := range lst2.Entries {
		if (entry.Flags & apc.EntryIsChunked) != 0 {
			chunkedCount2++
		}
	}
	tlog.Logfln("After second rechunk: %d/%d objects are chunked", chunkedCount2, len(lst2.Entries))

	// Compare states
	tassert.Fatalf(t, chunkedCount1 == chunkedCount2,
		"chunked count mismatch: first=%d, second=%d", chunkedCount1, chunkedCount2)
	tassert.Fatalf(t, len(lst1.Entries) == len(lst2.Entries),
		"object count mismatch: first=%d, second=%d", len(lst1.Entries), len(lst2.Entries))
	for _, objName := range mLarge.objNames {
		got := mLarge.findObjChunksOnDisk(mLarge.bck, objName)
		tassert.Fatalf(t, slices.Equal(got, chunkPaths[objName]),
			"expected conforming object %q to retain chunk paths: %v vs %v", objName, chunkPaths[objName], got)
	}

	// Verify all objects are still accessible
	tlog.Logln("Validating object data integrity...")
	mSmall.gets(nil, true /*withValidation*/)
	mLarge.gets(nil, true /*withValidation*/)

	tlog.Logfln("SUCCESS: Rechunk is idempotent - %d objects chunked in both runs", chunkedCount1)
}

// validateChunking validates chunking state via both list API and disk inspection
func validateChunking(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, sizeLimit, chunkSize int64,
	mSmall, mLarge *ioContext, testPrefix, stage string) {
	t.Helper()

	tlog.Logfln("Validating chunking state (%s)...", stage)

	// Use LsCached to get local metadata (including chunked flag) for remote/backend buckets
	lsmsg := &apc.LsoMsg{Props: apc.GetPropsChunked, Prefix: testPrefix}
	if bck.IsRemote() {
		lsmsg.Flags = apc.LsCached
	}
	lst, err := api.ListObjects(baseParams, bck, lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	expectedTotal := mSmall.num + mLarge.num
	tassert.Fatalf(t, len(lst.Entries) == expectedTotal,
		"expected %d total objects, got %d", expectedTotal, len(lst.Entries))

	// Validate chunking via list API
	var (
		smallChunked, largeChunked int
		smallTotal, largeTotal     int
	)

	for _, entry := range lst.Entries {
		isChunked := (entry.Flags & apc.EntryIsChunked) != 0
		// Check if entry name starts with the small/large prefix from ioContext
		isSmall := strings.HasPrefix(entry.Name, mSmall.prefix)
		isLarge := strings.HasPrefix(entry.Name, mLarge.prefix)

		if isSmall {
			smallTotal++
			if isChunked {
				smallChunked++
			}
		} else if isLarge {
			largeTotal++
			if isChunked {
				largeChunked++
			}
		}
	}

	tassert.Fatalf(t, smallTotal == mSmall.num, "expected %d small objects, found %d", mSmall.num, smallTotal)
	tassert.Fatalf(t, largeTotal == mLarge.num, "expected %d large objects, found %d", mLarge.num, largeTotal)

	// Determine expected chunking based on size limit
	// Note: sizeLimit = 0 means no chunking (infinite limit)
	smallShouldChunk := sizeLimit > 0 && mSmall.fileSizeRange[0] > uint64(sizeLimit)
	largeShouldChunk := sizeLimit > 0 && mLarge.fileSizeRange[0] > uint64(sizeLimit)

	tlog.Logfln("Small objects: %d/%d chunked (expected: %v)", smallChunked, smallTotal, smallShouldChunk)
	tlog.Logfln("Large objects: %d/%d chunked (expected: %v)", largeChunked, largeTotal, largeShouldChunk)

	if smallShouldChunk {
		tassert.Fatalf(t, smallChunked == smallTotal, "expected all %d small objects to be chunked, but only %d are", smallTotal, smallChunked)
	} else {
		tassert.Fatalf(t, smallChunked == 0, "expected 0 small objects to be chunked, but %d are", smallChunked)
	}

	if largeShouldChunk {
		tassert.Fatalf(t, largeChunked == largeTotal, "expected all %d large objects to be chunked, but only %d are", largeTotal, largeChunked)
	} else {
		tassert.Fatalf(t, largeChunked == 0, "expected 0 large objects to be chunked, but %d are", largeChunked)
	}

	// Validate chunking via disk inspection
	validateChunksOnDisk(t, mSmall, smallShouldChunk, chunkSize)
	validateChunksOnDisk(t, mLarge, largeShouldChunk, chunkSize)
}

// validateChunksOnDisk validates chunk files on disk
func validateChunksOnDisk(t *testing.T, m *ioContext, shouldBeChunked bool, chunkSize int64) {
	t.Helper()

	// Skip on-disk validation for remote buckets - chunk sizes are adjusted
	// by adjustFileSizeRange() for cloud backends (AWS/GCP require 5MiB minimum)
	if m.bck.IsRemote() {
		return
	}

	for _, objName := range m.objNames {
		chunks := m.findObjChunksOnDisk(m.bck, objName)

		if !shouldBeChunked {
			// Object should be monolithic (no chunk files)
			tassert.Fatalf(t, len(chunks) == 0,
				"object %s should be monolithic but has %d chunk files", objName, len(chunks))
		} else {
			// Object should be chunked
			tassert.Fatalf(t, len(chunks) > 0,
				"object %s should be chunked but has no chunk files", objName)

			// Validate each chunk file size
			for _, chunkPath := range chunks {
				fi, err := os.Stat(chunkPath)
				tassert.CheckFatal(t, err)

				// Each chunk (except possibly the last) should be <= chunkSize
				tassert.Fatalf(t, fi.Size() <= chunkSize,
					"chunk file %s has size %s, expected <= %s",
					chunkPath, cos.ToSizeIEC(fi.Size(), 0), cos.ToSizeIEC(chunkSize, 0))
			}
		}
	}
}

// TestRechunkSyncRemote tests rechunk with SyncRemote option on remote buckets.
// For remote buckets: rechunk with SyncRemote=true should upload chunks to remote via multipart.
//
// Validation strategy varies by backend:
//   - S3: Check ETag format (multipart ETags have "-<partcount>" suffix)
//   - remais: HEAD remote cluster directly to verify chunked status
//   - Others: Validate operation completes successfully
func TestRechunkSyncRemote(t *testing.T) {
	runProviderTests(t, testRechunkSyncRemote)
}

func testRechunkSyncRemote(t *testing.T, bck *meta.Bck) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		// Use unique prefix for isolation in shared remote buckets
		testPrefix = "rechunk-sync/" + trand.String(8) + "/"
		objName    = testPrefix + trand.String(10)
		// Default sizes for remais (local AIS remote)
		objSize   = int64(100 * cos.KiB)
		chunkSize = int64(cmn.ChunkSizeMin)
		sizeLimit = int64(50 * cos.KiB)
	)

	// Only test SyncRemote on remote buckets (remote or has backend)
	isRemote := bck.IsRemote() || bck.Backend() != nil
	if !isRemote {
		tlog.Logln("Skipping SyncRemote test for local bucket (no remote to sync to)")
		return
	}
	props, err := api.HeadBucket(baseParams, bck.Clone(), false)
	tassert.CheckFatal(t, err)
	defer restoreRechunkChunks(t, baseParams, bck.Clone(), &props.Chunks)

	// Determine effective provider (for backend buckets, use the backend provider)
	provider := bck.Provider
	if bck.Backend() != nil {
		provider = bck.Backend().Provider
	}

	// S3/OCI require minimum 5MB part size for multipart uploads
	if provider == apc.AWS || provider == apc.OCI {
		objSize = int64(12 * cos.MiB)  // ~12MB object
		chunkSize = int64(5 * cos.MiB) // 5MB minimum part size
		sizeLimit = int64(6 * cos.MiB) // trigger chunking for objects > 6MB
	}

	tlog.Logfln("Testing SyncRemote on bucket %s (provider=%s, objSize=%s, chunkSize=%s)",
		bck.Cname(""), provider, cos.ToSizeIEC(objSize, 0), cos.ToSizeIEC(chunkSize, 0))
	err = setRechunkPropsAndWait(baseParams, bck.Clone(), sizeLimit, chunkSize)
	tassert.CheckFatal(t, err)

	// Put a large object (will be chunked after rechunk)
	reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: objSize, CksumType: cos.ChecksumNone})
	_, err = api.PutObject(&api.PutArgs{
		BaseParams: baseParams,
		Bck:        bck.Clone(),
		ObjName:    objName,
		Reader:     reader,
		Size:       uint64(objSize),
	})
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		api.DeleteObject(baseParams, bck.Clone(), objName)
	})

	// Rechunk with SyncRemote=true (only objects with our test prefix)
	tlog.Logfln("Rechunking with SyncRemote=true (limit=%s, chunkSize=%s, prefix=%s)...",
		cos.ToSizeIEC(sizeLimit, 0), cos.ToSizeIEC(chunkSize, 0), testPrefix)
	xid, err := rechunkBucket(baseParams, bck.Clone(), &apc.RechunkMsg{
		Prefix:     testPrefix, // only rechunk objects with our test prefix
		SyncRemote: true,       // sync to remote backend
	})
	tassert.CheckFatal(t, err)

	// Wait for rechunk to complete
	err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActRechunk, Bck: bck.Clone(), Timeout: 2 * time.Minute})
	tassert.CheckFatal(t, err)

	// Verify object is chunked locally
	// Use LsCached to request local/cached metadata (including chunked flag) for cloud buckets
	lsmsg := &apc.LsoMsg{Props: apc.GetPropsChunked, Prefix: objName, Flags: apc.LsCached}
	lst, err := api.ListObjects(baseParams, bck.Clone(), lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(lst.Entries) == 1, "expected 1 object, got %d", len(lst.Entries))
	entry := lst.Entries[0]
	tassert.Fatalf(t, (entry.Flags&apc.EntryIsChunked) != 0, "object should be chunked after rechunk")

	tlog.Logln("SyncRemote rechunk completed successfully")

	// Provider-specific validation for multipart upload to remote
	validateSyncRemote(t, baseParams, bck, objName, objSize, chunkSize)
}

func restoreRechunkChunks(t *testing.T, bp api.BaseParams, bck cmn.Bck, chunks *cmn.ChunksConf) {
	err := setBucketChunksAndWait(bp, bck, &cmn.ChunksConfToSet{
		ObjSizeLimit: apc.Ptr(chunks.ObjSizeLimit), ChunkSize: apc.Ptr(chunks.ChunkSize),
	})
	tassert.CheckError(t, err)
}

// validateSyncRemote performs provider-specific validation that SyncRemote worked.
//
// Validation strategies:
//   - remais: HEAD remote cluster directly, validate chunk count and max chunk size
//   - AWS/OCI: Check ETag format (multipart uploads have "-<partcount>" suffix)
//   - GCS/Azure: TODO - validation not yet implemented
func validateSyncRemote(t *testing.T, baseParams api.BaseParams, bck *meta.Bck, objName string, objSize, chunkSize int64) {
	provider := bck.Provider
	if bck.Backend() != nil {
		provider = bck.Backend().Provider
	}

	switch provider {
	case apc.AIS:
		// remais: HEAD the remote cluster directly to verify chunked status
		validateSyncRemoteAIS(t, bck, objName, objSize, chunkSize)

	case apc.AWS, apc.OCI:
		// AWS S3 and OCI (S3-compatible API) multipart ETags have format: "<md5>-<partcount>"
		validateSyncRemoteS3(t, baseParams, bck, objName)

	case apc.GCP, apc.Azure:
		// TODO: GCS and Azure multipart upload validation not yet implemented
		tlog.Logfln("Provider %q: SyncRemote completed (validation not yet implemented)", provider)

	default:
		tlog.Logfln("Provider %q: SyncRemote completed (no provider-specific validation)", provider)
	}
}

// validateSyncRemoteAIS validates SyncRemote by HEAD-ing the remote AIS cluster directly.
func validateSyncRemoteAIS(t *testing.T, bck *meta.Bck, objName string, objSize, chunkSize int64) {
	if tools.RemoteCluster.UUID == "" {
		tlog.Logln("remais: remote cluster not configured - skipping validation")
		return
	}

	// Create BaseParams for the remote cluster
	remoteBP := tools.BaseAPIParams(tools.RemoteCluster.URL)

	// The remote bucket is the same bucket but without the namespace (we're querying remote directly)
	remoteBck := cmn.Bck{Name: bck.Name, Provider: apc.AIS}

	// HEAD the object on the remote cluster with chunked props
	props := apc.JoinProps(apc.GetPropsChunked, apc.GetPropsSize)
	opV2, err := api.HeadObjectV2(remoteBP, remoteBck, objName, props, api.HeadArgs{})
	tassert.CheckFatal(t, err)

	// Validate size
	tassert.Fatalf(t, opV2.Size == objSize, "remote object size mismatch: expected %d, got %d", objSize, opV2.Size)

	// Validate chunk properties
	tassert.Fatalf(t, opV2.Chunks != nil, "remote object should have chunks metadata")

	expectedChunkCount := int((objSize + chunkSize - 1) / chunkSize) // ceiling division
	tassert.Fatalf(t, opV2.Chunks.ChunkCount == expectedChunkCount,
		"remote chunk count mismatch: expected %d, got %d", expectedChunkCount, opV2.Chunks.ChunkCount)
	tassert.Fatalf(t, opV2.Chunks.MaxChunkSize > 0 && opV2.Chunks.MaxChunkSize <= chunkSize,
		"remote max chunk size should be > 0 and <= %d, got %d", chunkSize, opV2.Chunks.MaxChunkSize)

	tlog.Logfln("remais: SyncRemote validated - remote has %d chunks, max size %s",
		opV2.Chunks.ChunkCount, cos.ToSizeIEC(opV2.Chunks.MaxChunkSize, 0))
}

// validateSyncRemoteS3 validates SyncRemote for S3-compatible backends (AWS, OCI).
// Multipart upload ETags have format: "<md5>-<partcount>" (e.g., "d41d8cd98f00b204e9800998ecf8427e-5")
func validateSyncRemoteS3(t *testing.T, baseParams api.BaseParams, bck *meta.Bck, objName string) {
	opV2, err := api.HeadObjectV2(baseParams, bck.Clone(), objName, "", api.HeadArgs{})
	tassert.CheckFatal(t, err)

	etag := opV2.ETag
	if etag == "" {
		tlog.Logln("Warning: No ETag returned - cannot validate multipart upload")
		return
	}

	tassert.Fatalf(t, cmn.IsS3MultipartEtag(etag),
		"ETag %q does not indicate multipart upload (expected format: <hash>-<partcount>)", etag)

	tlog.Logfln("S3/OCI: SyncRemote validated - ETag %q indicates multipart upload", etag)
}

func TestRechunkSkipBackend(t *testing.T) {
	runProviderTests(t, testRechunkSkipBackend)
}

// without SyncRemote, rechunk in either direction must not write to the remote backend
func testRechunkSkipBackend(t *testing.T, bck *meta.Bck) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Bck: bck.Clone(), RemoteBck: true})
	var (
		baseParams = tools.BaseAPIParams(tools.RandomProxyURL(t))
		objName    = "rechunk-skip-backend/" + trand.String(10)
		objSize    = int64(100 * cos.KiB)
		sizeLimit  = int64(50 * cos.KiB)
	)
	props, err := api.HeadBucket(baseParams, bck.Clone(), false)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { restoreRechunkChunks(t, baseParams, bck.Clone(), &props.Chunks) })

	// PUT monolithically, then chunk locally to avoid S3's minimum multipart part size.
	err = setRechunkPropsAndWait(baseParams, bck.Clone(), 0, cmn.ChunkSizeMin)
	tassert.CheckFatal(t, err)
	reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: objSize, CksumType: cos.ChecksumNone})
	tassert.CheckFatal(t, err)
	tools.PutObject(t, bck.Clone(), objName, reader, uint64(objSize))
	t.Cleanup(func() { tassert.CheckError(t, api.DeleteObject(baseParams, bck.Clone(), objName)) })

	// Identical-content uploads can leave remote attributes unchanged; count backend PUTs.
	smap := tools.GetClusterMap(t, baseParams.URL)
	smap.InitDigests()
	owner, err := smap.HrwObjName2T(bck, objName)
	tassert.CheckFatal(t, err)
	for _, tc := range []struct {
		name         string
		initialLimit int64
		limit        int64
	}{
		{name: "chunked_to_monolithic", initialLimit: sizeLimit},
		{name: "monolithic_to_chunked", limit: sizeLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := setRechunkPropsAndWait(baseParams, bck.Clone(), tc.initialLimit, cmn.ChunkSizeMin)
			tassert.CheckFatal(t, err)
			lsmsg := &apc.LsoMsg{Props: apc.GetPropsChunked, Prefix: objName, Flags: apc.LsCached}
			lst, err := api.ListObjects(baseParams, bck.Clone(), lsmsg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(lst.Entries) == 1, "expected 1 object, got %d", len(lst.Entries))
			tassert.Fatalf(t, (lst.Entries[0].Flags&apc.EntryIsChunked != 0) == (tc.initialLimit > 0),
				"expected starting chunked=%t", tc.initialLimit > 0)
			before, err := api.GetDaemonStats(baseParams, owner)
			tassert.CheckFatal(t, err)
			err = setRechunkPropsAndWait(baseParams, bck.Clone(), tc.limit, cmn.ChunkSizeMin)
			tassert.CheckFatal(t, err)
			if tc.limit == 0 {
				// raising the threshold does not start rechunk - restore monolithic explicitly
				xid, err := rechunkBucket(baseParams, bck.Clone(), &apc.RechunkMsg{Prefix: objName})
				tassert.CheckFatal(t, err)
				err = api.WaitForXaction(baseParams, &xact.ArgsMsg{ID: xid, Kind: apc.ActRechunk, Bck: bck.Clone(), Timeout: time.Minute})
				tassert.CheckFatal(t, err)
			}
			after, err := api.GetDaemonStats(baseParams, owner)
			tassert.CheckFatal(t, err)
			var initialPuts int64
			for metric, value := range before.Tracker {
				if !strings.HasSuffix(metric, "."+stats.PutCount) || stats.IsErrMetric(metric) {
					continue
				}
				initialPuts += value.Value
				puts := tools.GetNamedStatsVal(after, metric) - value.Value
				tassert.Errorf(t, puts == 0, "expected no backend PUTs, got %d (%s)", puts, metric)
			}
			tassert.Fatalf(t, initialPuts > 0, "initial backend PUT not recorded")

			lst, err = api.ListObjects(baseParams, bck.Clone(), lsmsg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(lst.Entries) == 1, "expected 1 object, got %d", len(lst.Entries))
			chunked := lst.Entries[0].Flags&apc.EntryIsChunked != 0
			tassert.Errorf(t, chunked == (tc.limit > 0), "limit %d: expected chunked=%t, got %t", tc.limit, tc.limit > 0, chunked)
		})
	}
}

func TestRechunkErrorCapture(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		objName    = "too-many-chunks"
		chunkSize  = int64(cmn.ChunkSizeMin)
		objSize    = (core.MaxChunkCount + 1) * int(chunkSize)
		normalSize = 2 * chunkSize
		wantErr    = fmt.Sprintf("chunk number (%d) exceeds the maximum allowed (%d)",
			core.MaxChunkCount+1, core.MaxChunkCount)
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	normalName := tools.GenerateObjectNameForTarget(objName, "normal-object", bck,
		tools.GetClusterMap(t, proxyURL), true /*same target*/)

	// Create object with checksum for later validation
	r, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: int64(objSize), CksumType: cos.ChecksumNone})
	_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: objName, Reader: r, Size: uint64(objSize)})
	tassert.CheckFatal(t, err)
	normal, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: normalSize, CksumType: cos.ChecksumNone})
	_, err = api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: normalName, Reader: normal, Size: uint64(normalSize)})
	tassert.CheckFatal(t, err)

	// Property-triggered rechunk continues after the oversized object fails.
	xid, err := setRechunkProps(baseParams, bck, 1, chunkSize)
	tassert.CheckFatal(t, err)
	aborted, errMsg, abortErr := tools.WaitForXactionErrors(t, baseParams,
		&xact.ArgsMsg{ID: xid, Kind: apc.ActRechunk, Bck: bck, Timeout: time.Minute})
	tassert.Fatalf(t, !aborted && abortErr == "" && strings.Contains(errMsg, wantErr),
		"expected property-triggered rechunk to continue with %q, got aborted=%t, err=%q, abort-err=%q",
		wantErr, aborted, errMsg, abortErr)
	op, err := api.HeadObjectV2(baseParams, bck, normalName, apc.GetPropsChunked, api.HeadArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, op.Chunks != nil, "expected %q to be chunked after continuing", normalName)

	tests := []struct {
		name            string
		continueOnError bool
		wantAborted     bool
	}{
		{name: "fail-fast", wantAborted: true},
		{name: "continue-on-error", continueOnError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			xid, err := rechunkBucket(baseParams, bck, &apc.RechunkMsg{ContinueOnError: tc.continueOnError})
			tassert.CheckFatal(t, err)
			aborted, errMsg, abortErr := tools.WaitForXactionErrors(t, baseParams,
				&xact.ArgsMsg{ID: xid, Kind: apc.ActRechunk, Bck: bck, Timeout: time.Minute})
			tassert.Fatalf(t, aborted == tc.wantAborted,
				"expected aborted=%t, got aborted=%t, err=%q, abort-err=%q",
				tc.wantAborted, aborted, errMsg, abortErr)
			if tc.wantAborted {
				tassert.Fatalf(t, strings.Contains(errMsg, wantErr) && strings.Contains(abortErr, wantErr),
					"expected Err and AbortErr %q, got err=%q, abort-err=%q", wantErr, errMsg, abortErr)
			} else {
				tassert.Fatalf(t, abortErr == "" && strings.Contains(errMsg, wantErr),
					"expected Err %q and no AbortErr, got err=%q, abort-err=%q", wantErr, errMsg, abortErr)
			}
		})
	}

	// Verify object is not corrupted: reset reader and compare with fetched object
	reader, err := r.Open()
	tassert.CheckFatal(t, err)
	defer reader.Close()
	getReader, size, err := api.GetObjectReader(baseParams, bck, objName, nil)
	tassert.CheckFatal(t, err)
	defer getReader.Close()
	tassert.Fatalf(t, size == int64(objSize), "expected size %d, got %d", objSize, size)
	tassert.Fatalf(t, tools.ReaderEqual(reader, getReader), "content mismatch")
}
