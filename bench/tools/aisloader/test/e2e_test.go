//go:build aisloader

// E2E tests for AISLoader.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package test_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

const (
	bucketEnv   = "BUCKET"
	durationEnv = "DURATION"
	e2eWorkers  = 8
)

type (
	opStats struct {
		Count  int64 `json:"count,string"`
		Bytes  int64 `json:"bytes,string"`
		Errors int64 `json:"errors"`
	}

	statsReport struct {
		Get      opStats `json:"get"`
		Put      opStats `json:"put"`
		PutMPU   opStats `json:"put_multipart"`
		GetBatch opStats `json:"get_batch"`
	}

	e2eRunner struct {
		binary     string
		proxyURL   string
		bck        cmn.Bck
		baseArgs   []string
		rootPrefix string // isolates this test's objects in a bucket
		created    bool   // bucket did not exist and the test created it
	}
)

func TestAISLoaderWorkloads(t *testing.T) {
	duration := configuredDuration(t)
	shorter := cos.ClampDuration(duration/2, 10*time.Second, time.Minute)

	runner := newE2ERunner(t, "workloads")
	regularPrefix := runner.rootPrefix + "/regular"
	multipartPrefix := runner.rootPrefix + "/multipart"

	if !t.Run("Populate Bucket", func(t *testing.T) {
		report := runner.run(t, "populate", duration, time.Minute, false,
			"-subdir="+regularPrefix,
			"-pctput=100",
			"-maxsize=10MiB",
			"-minsize=1MiB",
			"-totalputsize=256MiB",
		)
		assertOperation(t, "PUT", report.Put)
		runner.assertObjectsPresent(t, regularPrefix)
	}) {
		t.FailNow()
	}

	if !t.Run("Mixed PUT And Multipart Uploads", func(t *testing.T) {
		report := runner.run(t, "multipart", duration, time.Minute, false,
			"-subdir="+multipartPrefix,
			"-pctput=100",
			"-maxsize=24MiB",
			"-minsize=20MiB",
			"-totalputsize=128MiB",
			"-multipart-chunks=4",
			"-pctmultipart=30",
		)
		assertOperation(t, "regular PUT", report.Put)
		assertOperation(t, "multipart PUT", report.PutMPU)
		runner.assertChunkedObjectsPresent(t, multipartPrefix)
	}) {
		t.FailNow()
	}

	if !t.Run("Mixed PUT And GET", func(t *testing.T) {
		report := runner.run(t, "mixed", shorter, time.Minute, false,
			"-subdir="+runner.rootPrefix,
			"-pctput=10",
			"-maxsize=10MiB",
			"-minsize=1MiB",
			"-totalputsize=32MiB",
		)
		assertOperation(t, "mixed PUT", report.Put)
		assertOperation(t, "mixed GET", report.Get)
	}) {
		t.FailNow()
	}

	if !t.Run("Random Range GET", func(t *testing.T) {
		const readLen = 64 * cos.KiB
		report := runner.run(t, "random-range", shorter, time.Minute, false,
			"-subdir="+regularPrefix,
			"-readoff=random",
			"-readlen="+strconv.Itoa(readLen),
		)
		assertOperation(t, "random range GET", report.Get)
		// all objects are larger than readLen, so each range must fit entirely within its object
		tassert.Fatalf(t, report.Get.Bytes == report.Get.Count*readLen,
			"random range GET bytes = %d, expected %d (count %d * readlen %d)",
			report.Get.Bytes, report.Get.Count*readLen, report.Get.Count, readLen)
	}) {
		t.FailNow()
	}

	t.Run("GetBatch", func(t *testing.T) {
		report := runner.run(t, "get-batch", shorter, time.Minute, false,
			"-subdir="+runner.rootPrefix,
			"-pctput=0",
			"-get-batchsize=32",
		)
		assertOperation(t, "GetBatch", report.GetBatch)
	})
}

func TestAISLoaderCleanup(t *testing.T) {
	duration := configuredDuration(t)

	t.Run("New Bucket", func(t *testing.T) {
		runner := newE2ERunner(t, "cleanup-new")
		if !runner.created {
			t.Skip("requires a bucket that does not already exist")
		}

		report := runner.run(t, "cleanup-new", duration, time.Minute, true,
			"-subdir="+runner.rootPrefix,
			"-pctput=100",
			"-maxsize=1KiB",
			"-minsize=1KiB",
			"-maxputs=100",
		)
		assertOperation(t, "PUT", report.Put)
		runner.assertBucketDestroyed(t)
	})

	t.Run("Existing Bucket", func(t *testing.T) {
		runner := newE2ERunner(t, "cleanup-existing")
		if runner.created {
			tools.CreateBucket(t, runner.proxyURL, runner.bck, nil, false)
		}

		// pre-existing objects: cleanup must preserve them
		const seedCount = 100
		seeded := runner.rootPrefix + "/seeded"
		_, _, err := tools.PutRandObjs(tools.PutObjectsArgs{
			Context:   t.Context(),
			ProxyURL:  runner.proxyURL,
			Bck:       runner.bck,
			ObjPath:   seeded,
			ObjCnt:    seedCount,
			ObjSize:   cos.KiB,
			FixedSize: true,
		})
		tassert.CheckFatal(t, err)

		// regular and multipart PUTs next to them, with cleanup
		report := runner.run(t, "cleanup-existing", duration, time.Minute, true,
			"-subdir="+runner.rootPrefix,
			"-pctput=100",
			"-minsize=20MiB",
			"-maxsize=20MiB",
			"-maxputs=16",
			"-multipart-chunks=4",
			"-pctmultipart=50",
		)
		assertOperation(t, "PUT", report.Put)
		assertOperation(t, "multipart PUT", report.PutMPU)

		// only the seeded objects remain
		bp := tools.BaseAPIParams(runner.proxyURL)
		result, err := api.ListObjects(bp, runner.bck, &apc.LsoMsg{Prefix: runner.rootPrefix + "/"}, api.ListArgs{})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(result.Entries) == seedCount, "expected %d seeded objects, got %d", seedCount, len(result.Entries))
		for _, entry := range result.Entries {
			tassert.Fatalf(t, strings.HasPrefix(entry.Name, seeded+"/"), "run-created object survived cleanup: %s", entry.Name)
		}
	})

	t.Run("Repeatable Names", func(t *testing.T) {
		runner := newE2ERunner(t, "cleanup-repeatable")
		if runner.created {
			tools.CreateBucket(t, runner.proxyURL, runner.bck, nil, false)
		}

		const seedCount = 3
		seeded := runner.rootPrefix + "/seeded"
		_, _, err := tools.PutRandObjs(tools.PutObjectsArgs{
			Context:   t.Context(),
			ProxyURL:  runner.proxyURL,
			Bck:       runner.bck,
			ObjPath:   seeded,
			ObjCnt:    seedCount,
			ObjSize:   cos.KiB,
			FixedSize: true,
		})
		tassert.CheckFatal(t, err)

		args := append(slices.Clone(runner.baseArgs),
			"-subdir="+runner.rootPrefix,
			"-duration=10s",
			"-pctput=100",
			"-maxputs=100",
			"-minsize=1KiB",
			"-maxsize=1KiB",
			"-cleanup=true",
		)
		for _, flags := range [][]string{
			{"-seed=1"},
			{"-randomname=false"},
			{"-loadernum=2"},
			{"-loaderidhashlen=8"},
			{"-loadernum=2", "-seed=1"},
			{"-randomname=false", "-loaderidhashlen=8"},
		} {
			t.Run(strings.Join(flags, ","), func(t *testing.T) {
				cmdArgs := append(slices.Clone(args), flags...)
				output, err := runner.exec(t, "cleanup-repeatable-existing", time.Minute, cmdArgs...)
				tassert.Fatalf(t, err == nil, "aisloader failed: %v\n%s", err, output)

				const wantWarn = "Warning: PUT object names can repeat across runs"
				tassert.Fatalf(t, strings.Contains(string(output), wantWarn), "missing %q:\n%s", wantWarn, output)
				wantCleanupWarn := "Cleanup deletes any objects those PUTs overwrite in " + runner.bck.Cname("") + "."
				tassert.Fatalf(t, strings.Contains(string(output), wantCleanupWarn), "missing %q:\n%s", wantCleanupWarn, output)

				bp := tools.BaseAPIParams(runner.proxyURL)
				result, err := api.ListObjects(bp, runner.bck, &apc.LsoMsg{Prefix: runner.rootPrefix + "/"}, api.ListArgs{})
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, len(result.Entries) == seedCount, "expected %d seeded objects, got %d", seedCount, len(result.Entries))
				for _, entry := range result.Entries {
					tassert.Fatalf(t, strings.HasPrefix(entry.Name, seeded+"/"), "run-created object survived cleanup: %s", entry.Name)
				}
			})
		}

		t.Run("Overwrite With -randomname=false", func(t *testing.T) {
			const maxPuts = 10
			args := []string{
				"-subdir=" + runner.rootPrefix,
				"-randomname=false",
				"-pctput=100",
				"-maxputs=" + strconv.Itoa(maxPuts),
				"-minsize=1KiB",
				"-maxsize=1KiB",
			}

			report := runner.run(t, "populate-repeatable", time.Minute, time.Minute, false, args...)
			assertOperation(t, "PUT", report.Put)
			before, err := tools.ListObjectNames(runner.proxyURL, runner.bck, runner.rootPrefix+"/", 0, false)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(before) == seedCount+maxPuts, "expected %d objects before overwrite, got %d", seedCount+maxPuts, len(before))

			// overwrite previous run and verify cleanup
			report = runner.run(t, "overwrite-cleanup", time.Minute, time.Minute, true, args...)
			assertOperation(t, "overwrite PUT", report.Put)
			tassert.Fatalf(t, report.Put.Count == maxPuts, "expected %d overwrite PUTs, got %d", maxPuts, report.Put.Count)

			// only the seeded objects remain
			remaining, err := tools.ListObjectNames(runner.proxyURL, runner.bck, runner.rootPrefix+"/", 0, false)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(remaining) == seedCount, "expected %d seeded objects, got %d", seedCount, len(remaining))
			for _, name := range remaining {
				tassert.Fatalf(t, strings.HasPrefix(name, seeded+"/"), "overwritten object survived cleanup: %s", name)
			}
		})
	})
}

func TestAISLoaderEpochs(t *testing.T) {
	const (
		numObjs       = 3
		epochs        = 3
		batchSize     = 2
		objectSize    = 10 // bytes
		numReads      = epochs * numObjs
		wantReadBytes = int64(numReads * objectSize)
	)
	runner := newE2ERunner(t, "epochs")
	bp := tools.BaseAPIParams(runner.proxyURL)
	if runner.created {
		tools.CreateBucket(t, runner.proxyURL, runner.bck, nil, false)
	}
	for i := range numObjs {
		name := fmt.Sprintf("%s/data-%d", runner.rootPrefix, i)
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        runner.bck,
			ObjName:    name,
			Reader:     readers.NewBytes(cos.CryptoRandB(objectSize)),
		})
		tassert.CheckFatal(t, err)
	}

	for _, test := range []struct {
		name      string
		batchSize int
		workers   int
		wantCount int64
	}{
		{name: "GET", workers: 2, wantCount: numReads},
		{name: "GET excess workers", workers: numReads + 1, wantCount: numReads},
		{name: "GetBatch", batchSize: batchSize, workers: 2, wantCount: cos.DivCeil(numReads, batchSize)},
		{name: "GetBatch excess workers", batchSize: batchSize, workers: numReads + 1, wantCount: cos.DivCeil(numReads, batchSize)},
	} {
		t.Run(test.name, func(t *testing.T) {
			report := runner.run(t, "epochs", 0, time.Minute, false,
				"-subdir="+runner.rootPrefix+"/",
				"-pctput=0",
				"-epochs="+strconv.Itoa(epochs),
				"-get-batchsize="+strconv.Itoa(test.batchSize),
				"-numworkers="+strconv.Itoa(test.workers),
			)
			got := cos.Ternary(test.batchSize != 0, report.GetBatch, report.Get)
			assertOperation(t, test.name, got)
			tassert.Fatalf(t, got.Count == test.wantCount, "expected %d read operations, got %d", test.wantCount, got.Count)
			tassert.Fatalf(t, got.Bytes == wantReadBytes, "expected %d payload bytes, got %d", wantReadBytes, got.Bytes)
		})
	}
}

func TestAISLoaderFileListObj(t *testing.T) {
	runner := newE2ERunner(t, "file-list-obj")
	bp := tools.BaseAPIParams(runner.proxyURL)
	if runner.created {
		tools.CreateBucket(t, runner.proxyURL, runner.bck, nil, false)
	}

	const numObjs = 3
	objNames := make([]string, 0, numObjs)
	for i := range numObjs {
		name := fmt.Sprintf("%s/data-%d", runner.rootPrefix, i)
		objNames = append(objNames, name)
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        runner.bck,
			ObjName:    name,
			Reader:     readers.NewBytes([]byte(fmt.Sprintf("aisloader file list test %d", i))),
		})
		if err != nil {
			t.Fatalf("failed to put %s: %v", runner.bck.Cname(name), err)
		}
	}

	listBck := cmn.Bck{Name: "aisloader-list-" + strings.ToLower(trand.String(10)), Provider: apc.AIS}
	tools.CreateBucket(t, runner.proxyURL, listBck, nil, true)
	const listObjName = "names.txt"
	_, err := api.PutObject(&api.PutArgs{
		BaseParams: bp,
		Bck:        listBck,
		ObjName:    listObjName,
		Reader:     readers.NewBytes([]byte(strings.Join(objNames, "\n"))),
	})
	if err != nil {
		t.Fatalf("failed to put %s: %v", listBck.Cname(listObjName), err)
	}

	t.Run("Valid Object List", func(t *testing.T) {
		report := runner.run(t, "file-list-obj", 0, time.Minute, false,
			// use an unmatched subdir to ensure no objects are listed; successful GETs must use the filelist-obj
			"-subdir="+runner.rootPrefix+"/unmatched",
			"-pctput=0",
			"-epochs=1",
			"-filelist-obj="+listBck.Cname(listObjName),
		)
		assertOperation(t, "file list GET", report.Get)
		tassert.Fatalf(t, report.Get.Count == numObjs, "expected %d GETs to cover the manifest, got %d", numObjs, report.Get.Count)
	})

	t.Run("Missing Object List", func(t *testing.T) {
		uri := listBck.Cname("missing-names.txt")
		args := append(slices.Clone(runner.baseArgs),
			"-pctput=0",
			"-duration=1s",
			"-cleanup=false",
			"-filelist-obj="+uri,
		)
		output, err := runner.exec(t, "missing-file-list-obj", time.Minute, args...)
		var exitErr *exec.ExitError
		tassert.Fatalf(t, errors.As(err, &exitErr), "expected nonzero exit for missing manifest, got %v\n%s", err, output)
		tassert.Fatalf(t, strings.Contains(string(output), "failed to get '-filelist-obj="+uri+"'"), "expected manifest error with source URI\n%s", output)
	})
}

func TestAISLoaderListOut(t *testing.T) {
	t.Run("Missing List Bucket", func(t *testing.T) {
		runner := newE2ERunner(t, "missing-list-bucket")
		if !runner.created {
			t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
		}
		badBck := cmn.Bck{Name: "missing-list-bucket" + strings.ToLower(trand.String(10)), Provider: apc.AIS}
		uri := badBck.Cname("names.txt")
		args := append(slices.Clone(runner.baseArgs), "-list-out="+uri)
		output, err := runner.exec(t, "missing-list-bucket", time.Minute, args...)
		var exitErr *exec.ExitError
		tassert.Fatalf(t, errors.As(err, &exitErr), "expected failure: %v\n%s", err, output)
		wantErr := "failed to check '-list-out=" + uri + "' bucket"
		tassert.Fatalf(t, strings.Contains(string(output), wantErr), "missing %q:\n%s", wantErr, output)

		exists, _ := tools.BucketExists(t, runner.proxyURL, runner.bck)
		tassert.Fatalf(t, !exists, "expected benchmark bucket %s to be absent after the run", runner.bck.String())
	})

	t.Run("Overwrite List and Check", func(t *testing.T) {
		runner := newE2ERunner(t, "list-out")
		bp := tools.BaseAPIParams(runner.proxyURL)
		if runner.created {
			tools.CreateBucket(t, runner.proxyURL, runner.bck, nil, false)
		}

		subdir := runner.rootPrefix + "/in"
		putArgs := tools.PutObjectsArgs{
			Context:   t.Context(),
			ProxyURL:  runner.proxyURL,
			Bck:       runner.bck,
			ObjPath:   subdir,
			ObjCnt:    20,
			ObjSize:   cos.KiB,
			FixedSize: true,
		}
		want, _, err := tools.PutRandObjs(putArgs)
		tassert.CheckFatal(t, err)
		slices.Sort(want)
		putArgs.ObjPath, putArgs.ObjCnt = runner.rootPrefix+"/out", 1
		_, _, err = tools.PutRandObjs(putArgs)
		tassert.CheckFatal(t, err)

		// an existing list to be overwritten
		const listObjName = "run/names.txt"
		listBck := cmn.Bck{Name: "aisloader-list-" + strings.ToLower(trand.String(10)), Provider: apc.AIS}
		tools.CreateBucket(t, runner.proxyURL, listBck, nil, true)
		_, err = api.PutObject(&api.PutArgs{BaseParams: bp, Bck: listBck, ObjName: listObjName, Reader: readers.NewBytes([]byte("stale\n"))})
		tassert.CheckFatal(t, err)
		uri := listBck.Cname(listObjName)

		// overwrite and check for warning
		args := append(slices.Clone(runner.baseArgs), "-subdir="+subdir, "-list-out="+uri)
		output, err := runner.exec(t, "list-out", time.Minute, args...)
		tassert.Fatalf(t, err == nil, "aisloader list-out failed: %v\n%s", err, output)
		wantWarn := "will overwrite existing object: " + uri
		tassert.Fatalf(t, strings.Contains(string(output), wantWarn), "missing %q:\n%s", wantWarn, output)

		// check list obj has the correct names
		var buf bytes.Buffer
		_, err = api.GetObject(bp, listBck, listObjName, &api.GetArgs{Writer: &buf})
		tassert.CheckFatal(t, err)
		got := strings.Fields(buf.String())
		slices.Sort(got)
		tassert.Fatalf(t, slices.Equal(got, want), "expected the list to hold each of %q exactly once, got %q", want, got)
	})

	t.Run("Empty Listing", func(t *testing.T) {
		runner := newE2ERunner(t, "list-out-empty")
		if runner.created {
			tools.CreateBucket(t, runner.proxyURL, runner.bck, nil, false)
		}
		listBck := cmn.Bck{Name: "aisloader-list-" + strings.ToLower(trand.String(10)), Provider: apc.AIS}
		tools.CreateBucket(t, runner.proxyURL, listBck, nil, true)

		uri := listBck.Cname("names.txt")
		args := append(slices.Clone(runner.baseArgs), "-subdir="+runner.rootPrefix+"/empty", "-list-out="+uri)
		output, err := runner.exec(t, "list-out-empty", time.Minute, args...)
		tassert.Fatalf(t, err == nil, "aisloader list-out failed: %v\n%s", err, output)
		wantWarn := "no objects listed; writing an empty list to " + uri
		tassert.Fatalf(t, strings.Contains(string(output), wantWarn), "missing %q:\n%s", wantWarn, output)
		obj, err := api.GetObject(tools.BaseAPIParams(runner.proxyURL), listBck, "names.txt", &api.GetArgs{})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, obj.Size() == 0, "expected empty list, got %d bytes", obj.Size())
	})

	t.Run("List to Benchmark Bucket", func(t *testing.T) {
		runner := newE2ERunner(t, "list-out-same-bucket")
		if !runner.created {
			t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
		}
		tools.CreateBucket(t, runner.proxyURL, runner.bck, nil, false)

		subdir := runner.rootPrefix + "/in"
		_, _, err := tools.PutRandObjs(tools.PutObjectsArgs{
			Context:   t.Context(),
			ProxyURL:  runner.proxyURL,
			Bck:       runner.bck,
			ObjPath:   subdir,
			ObjCnt:    1,
			ObjSize:   cos.KiB,
			FixedSize: true,
		})
		tassert.CheckFatal(t, err)

		uri := runner.bck.Cname(runner.rootPrefix + "/names.txt")
		args := append(slices.Clone(runner.baseArgs), "-subdir="+subdir, "-list-out="+uri)
		output, err := runner.exec(t, "list-out-same-bucket", time.Minute, args...)
		tassert.Fatalf(t, err == nil, "aisloader list-out failed: %v\n%s", err, output)
		wantWarn := "may be included as a workload object in later runs: " + uri
		tassert.Fatalf(t, strings.Contains(string(output), wantWarn), "missing %q:\n%s", wantWarn, output)
	})
}

func TestAISLoaderStatsOutputObj(t *testing.T) {
	t.Run("Missing Stats Bucket", func(t *testing.T) {
		runner := newE2ERunner(t, "missing-stats-bucket")
		if !runner.created {
			t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
		}
		badBck := cmn.Bck{Name: "missing-stats-bucket" + strings.ToLower(trand.String(10)), Provider: apc.AIS}
		uri := badBck.Cname("stats.json")
		args := append(slices.Clone(runner.baseArgs),
			"-pctput=0",
			"-duration=1s",
			"-cleanup=false",
			"-stats-output-obj="+uri,
		)
		wantErr := "failed to check '-stats-output-obj=" + uri + "' bucket"
		for _, dryRun := range []string{"-dry-run=false", "-dry-run=true"} {
			output, err := runner.exec(t, "missing-stats-bucket", time.Minute, append(slices.Clone(args), dryRun)...)
			var exitErr *exec.ExitError
			tassert.Fatalf(t, errors.As(err, &exitErr), "%s: expected failure: %v\n%s", dryRun, err, output)
			tassert.Fatalf(t, strings.Contains(string(output), wantErr), "%s: missing %q:\n%s", dryRun, wantErr, output)
		}

		exists, _ := tools.BucketExists(t, runner.proxyURL, runner.bck)
		tassert.Fatalf(t, !exists, "expected benchmark bucket %s to be absent after the run", runner.bck.String())
	})

	for _, test := range []struct {
		name       string
		local      bool
		sameBucket bool
	}{
		{name: "separate bucket object only"},
		{name: "separate bucket local and object", local: true},
		{name: "new benchmark bucket object only", sameBucket: true},
		{name: "new benchmark bucket local and object", local: true, sameBucket: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			runner := newE2ERunner(t, "stats-output-obj")
			statsBck := runner.bck
			if test.sameBucket {
				if !runner.created {
					t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
				}
				exists, _ := tools.BucketExists(t, runner.proxyURL, statsBck)
				tassert.Fatalf(t, !exists, "expected benchmark bucket %s to be absent before the run", statsBck.String())
			} else {
				statsBck = cmn.Bck{Name: "aisloader-stats-" + strings.ToLower(trand.String(10)), Provider: apc.AIS}
				tools.CreateBucket(t, runner.proxyURL, statsBck, nil, true)
			}

			object := runner.rootPrefix + "/stats.json"
			args := append(slices.Clone(runner.baseArgs),
				"-subdir="+runner.rootPrefix+"/data",
				"-pctput=100", "-maxsize=64KiB",
				"-duration=3s", "-statsinterval=1", "-cleanup=false",
				"-stats-output-obj="+statsBck.Cname(object),
			)
			localPath := filepath.Join(t.TempDir(), "stats.json")
			if test.local {
				args = append(args, "-stats-output="+localPath)
			}
			output, err := runner.exec(t, "stats-output-obj", time.Minute, append(slices.Clone(args), "-dry-run")...)
			tassert.Fatalf(t, err == nil, "dry-run failed: %v\n%s", err, output)
			_, err = api.HeadObjectV2(tools.BaseAPIParams(runner.proxyURL), statsBck, object, apc.GetPropsName, api.HeadArgs{Silent: true})
			tassert.Fatalf(t, cmn.IsErrHTTPNotFound(err), "expected %s to remain absent, got %v", statsBck.Cname(object), err)

			output, err = runner.exec(t, "stats-output-obj", time.Minute, args...)
			tassert.Fatalf(t, err == nil, "aisloader failed: %v\n%s", err, output)

			var data bytes.Buffer
			_, err = api.GetObject(tools.BaseAPIParams(runner.proxyURL), statsBck, object, &api.GetArgs{Writer: &data})
			tassert.CheckFatal(t, err)
			if test.local {
				localData, err := os.ReadFile(localPath)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, bytes.Equal(localData, data.Bytes()), "local and object statistics differ")
			}

			var reports []statsReport
			tassert.CheckFatal(t, json.Unmarshal(data.Bytes(), &reports))
			tassert.Fatalf(t, len(reports) > 1, "expected interval and final statistics reports, got %d", len(reports))
			assertOperation(t, "PUT", reports[len(reports)-1].Put)
		})
	}

	for _, test := range []struct {
		name      string
		localFile bool
		object    bool
	}{
		{name: "cannot create local file", localFile: true},
		{name: "cannot create tmp directory", object: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			runner := newE2ERunner(t, "invalid-stats-path")
			if !runner.created {
				t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
			}
			exists, _ := tools.BucketExists(t, runner.proxyURL, runner.bck)
			tassert.Fatalf(t, !exists, "expected benchmark bucket %s to be absent before the run", runner.bck.String())

			badPath := filepath.Join(t.TempDir(), "not-a-directory")
			tassert.CheckFatal(t, os.WriteFile(badPath, nil, cos.PermRWR))
			args := append(slices.Clone(runner.baseArgs),
				"-pctput=100", "-duration=1s", "-cleanup=false",
			)
			if test.localFile {
				args = append(args, "-stats-output="+filepath.Join(badPath, "stats.json"))
			} else {
				args = append(args, "-tmpdir="+badPath)
			}
			if test.object {
				args = append(args, "-stats-output-obj="+runner.bck.Cname("stats.json"))
			}

			output, err := runner.exec(t, test.name, time.Minute, args...)

			var exitErr *exec.ExitError
			tassert.Fatalf(t, errors.As(err, &exitErr) && exitErr.ExitCode() == 1, "expected exit code 1 for invalid stats path: %v\n%s", err, output)
			exists, _ = tools.BucketExists(t, runner.proxyURL, runner.bck)
			tassert.Fatalf(t, !exists, "invalid stats path created benchmark bucket %s", runner.bck.String())
		})
	}

	t.Run("Write Failure is not Uploaded", func(t *testing.T) {
		const devFull = "/dev/full" // every write fails with ENOSPC
		if _, err := os.Stat(devFull); err != nil {
			t.Skipf("requires %s: %v", devFull, err)
		}
		runner := newE2ERunner(t, "stats-write-failure")
		statsBck := cmn.Bck{Name: "aisloader-stats-" + strings.ToLower(trand.String(10)), Provider: apc.AIS}
		tools.CreateBucket(t, runner.proxyURL, statsBck, nil, true)

		object := runner.rootPrefix + "/stats.json"
		args := append(slices.Clone(runner.baseArgs),
			"-subdir="+runner.rootPrefix+"/data",
			"-pctput=100", "-maxsize=64KiB", "-duration=3s", "-cleanup=false",
			"-stats-output="+devFull,
			"-stats-output-obj="+statsBck.Cname(object),
		)
		output, err := runner.exec(t, "stats-write-failure", time.Minute, args...)

		var exitErr *exec.ExitError
		tassert.Fatalf(t, errors.As(err, &exitErr) && exitErr.ExitCode() == 1, "expected exit code 1: %v\n%s", err, output)
		const wantErr = "exited with error: failed to write statistics output"
		tassert.Fatalf(t, strings.Contains(string(output), wantErr), "missing %q:\n%s", wantErr, output)
		const wantTotals = "Final statistics (failed to write statistics output)"
		tassert.Fatalf(t, strings.Contains(string(output), wantTotals), "missing %q:\n%s", wantTotals, output)
		tassert.Fatalf(t, !strings.Contains(string(output), "Stats written to"), "reported incomplete statistics as saved:\n%s", output)

		_, err = api.HeadObjectV2(tools.BaseAPIParams(runner.proxyURL), statsBck, object, apc.GetPropsName, api.HeadArgs{Silent: true})
		tassert.Fatalf(t, cmn.IsErrHTTPNotFound(err), "expected %s to be absent: %v", statsBck.Cname(object), err)
	})
}

func TestAISLoaderNewBucketRequires100PctPUT(t *testing.T) {
	runner := newE2ERunner(t, "new-bucket-pctput")
	if !runner.created {
		t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
	}
	args := append(slices.Clone(runner.baseArgs), "-pctput=50", "-duration=1s", "-cleanup=false")
	output, err := runner.exec(t, "new-bucket-pctput", time.Minute, args...)
	tassert.Fatalf(t, strings.Contains(string(output), "new bucket, expecting 100% PUT"),
		"expected 100%% PUT error, got err=%v\n%s", err, output)

	exists, _ := tools.BucketExists(t, runner.proxyURL, runner.bck)
	tassert.Fatalf(t, !exists, "rejected workload created bucket %s", runner.bck.String())
}

func TestAISLoaderDryRun(t *testing.T) {
	t.Run("Missing Bucket", func(t *testing.T) {
		runner := newE2ERunner(t, "dry-run-missing")
		if !runner.created {
			t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
		}
		args := append(slices.Clone(runner.baseArgs),
			"-dry-run",
			"-pctput=100",
			"-cleanup=true",
		)
		output, err := runner.exec(t, "dry-run-missing", time.Minute, args...)
		tassert.Fatalf(t, err == nil, "aisloader -dry-run failed: %v\n%s", err, output)
		exists, _ := tools.BucketExists(t, runner.proxyURL, runner.bck)
		tassert.Fatalf(t, !exists, "dry-run created bucket %s", runner.bck.String())
	})

	t.Run("Unchanged Existing Bucket", func(t *testing.T) {
		runner := newE2ERunner(t, "dry-run-existing")
		if !runner.created {
			t.Skip("requires a new local AIS benchmark bucket; unset BUCKET")
		}

		mirrorDisabled := false // baseline bucket
		tools.CreateBucket(t, runner.proxyURL, runner.bck, &cmn.BpropsToSet{
			Mirror: &cmn.MirrorConfToSet{Enabled: &mirrorDisabled},
		}, false)

		args := append(slices.Clone(runner.baseArgs),
			"-dry-run",
			"-pctput=0",
			"-cleanup=false",
			`-bprops={"mirror": {"enabled": true}}`,
		)
		output, err := runner.exec(t, "dry-run-existing", time.Minute, args...)
		tassert.Fatalf(t, err == nil, "aisloader -dry-run failed: %v\n%s", err, output)
		bp := tools.BaseAPIParams(runner.proxyURL)
		props, err := api.HeadBucket(bp, runner.bck, true /*dontAddRemote*/)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, !props.Mirror.Enabled, "dry-run applied '-bprops' to %s", runner.bck.String())

		snaps, err := api.QueryXactionSnaps(bp, &xact.ArgsMsg{Kind: apc.ActList, Bck: runner.bck})
		tassert.CheckFatal(t, err)
		ids := snaps.GetUUIDs()
		tassert.Fatalf(t, len(ids) == 0, "dry-run listed %s (xactions %v)", runner.bck.String(), ids)
	})
}

func configuredDuration(t *testing.T) time.Duration {
	t.Helper()
	value := cos.GetEnvOrDefault(durationEnv, "20s")
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		t.Fatalf("invalid %s=%q: %v", durationEnv, value, err)
	}
	return duration
}

func newE2ERunner(t *testing.T, name string) *e2eRunner {
	t.Helper()
	binary, err := exec.LookPath("aisloader")
	if err != nil {
		t.Fatalf("aisloader binary not found in PATH: %v", err)
	}

	proxyURL := tools.RandomProxyURL(t)
	rootPrefix := "aisloader-e2e-" + name + "-" + strings.ToLower(trand.String(8))
	bck, created := configuredBucket(t, proxyURL)
	// Tests that create the same explicitly named bucket must not overlap.
	if !created || os.Getenv(bucketEnv) == "" {
		t.Parallel()
	}

	r := &e2eRunner{
		binary:     binary,
		proxyURL:   proxyURL,
		bck:        bck,
		rootPrefix: rootPrefix,
		created:    created,
		baseArgs: []string{
			"-bucket=" + bck.String(),
			fmt.Sprintf("-numworkers=%d", e2eWorkers),
			"-statsinterval=0",
			"-json",
			"-quiet",
		},
	}
	if created {
		t.Cleanup(func() { tools.DestroyBucket(t, proxyURL, bck) })
	} else {
		t.Cleanup(func() { r.deleteObjects(t) })
	}
	return r
}

func configuredBucket(t *testing.T, proxyURL string) (cmn.Bck, bool) {
	t.Helper()
	uri := os.Getenv(bucketEnv)
	if uri == "" {
		return cmn.Bck{Name: "aisloader-" + strings.ToLower(trand.String(10)), Provider: apc.AIS}, true
	}
	bck, objName, err := cmn.ParseBckObjectURI(uri, cmn.ParseURIOpts{})
	if err != nil {
		t.Fatalf("invalid %s=%q: %v", bucketEnv, uri, err)
	}
	tassert.Fatalf(t, objName == "", "unexpected object name %q", objName)
	if err := bck.Validate(); err != nil {
		t.Fatalf("invalid %s=%q: %v", bucketEnv, uri, err)
	}
	exists, _ := tools.BucketExists(t, proxyURL, bck)
	return bck, bck.IsAIS() && !exists
}

func (r *e2eRunner) deleteObjects(t *testing.T) {
	t.Helper()
	prefix := r.rootPrefix + "/"
	bp := tools.BaseAPIParams(r.proxyURL)
	xid, err := api.DeleteMultiObj(bp, r.bck, &apc.EvdMsg{ListRange: apc.ListRange{Template: prefix}})
	if err != nil {
		t.Errorf("failed to delete objects under %s: %v", r.bck.Cname(prefix), err)
		return
	}
	args := xact.ArgsMsg{ID: xid, Kind: apc.ActDeleteObjects, Timeout: tools.BucketCleanupTimeout}
	if _, err := api.WaitForXactionIC(bp, &args); err != nil {
		t.Errorf("failed to delete objects under %s: %v", r.bck.Cname(prefix), err)
	}
}

func (r *e2eRunner) exec(t *testing.T, name string, timeout time.Duration, args ...string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()

	output, err := exec.CommandContext(ctx, r.binary, args...).CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("aisloader %s timed out: %v\n%s", name, ctx.Err(), output)
	}
	return output, err
}

//nolint:unparam // lint does not see invocation inside `e2e_etl_test.go` that uses a different ctxTimeout
func (r *e2eRunner) run(t *testing.T, name string, duration, ctxTimeout time.Duration, cleanup bool, args ...string) statsReport {
	t.Helper()
	statsPath := filepath.Join(t.TempDir(), name+".json")
	cmdArgs := append([]string{}, r.baseArgs...)
	cmdArgs = append(cmdArgs, "-stats-output="+statsPath, "-duration="+duration.String(), "-cleanup="+strconv.FormatBool(cleanup))
	cmdArgs = append(cmdArgs, args...)

	output, err := r.exec(t, name, duration+ctxTimeout, cmdArgs...)
	if err != nil {
		t.Fatalf("aisloader %s failed: %v\n%s", name, err, output)
	}

	data, err := os.ReadFile(statsPath)
	if err != nil {
		t.Fatalf("failed to read %s stats: %v\n%s", name, err, output)
	}
	var reports []statsReport
	if err := json.Unmarshal(data, &reports); err != nil {
		t.Fatalf("failed to parse %s stats %q: %v\n%s", name, data, err, output)
	}
	tassert.Fatalf(t, len(reports) == 1, "expected one final %s stats report, got %d: %s", name, len(reports), data)
	// aisloader can exit successfully even when individual operations fail.
	// Preserve its diagnostics before assertOperation reports the error count.
	if report := reports[0]; report.Get.Errors != 0 || report.Put.Errors != 0 || report.PutMPU.Errors != 0 || report.GetBatch.Errors != 0 {
		t.Logf("aisloader %s reported operation errors\n%s\n%s", name, data, output)
	}
	return reports[0]
}

func (r *e2eRunner) assertObjectsPresent(t *testing.T, prefix string) {
	t.Helper()
	result, err := api.ListObjects(tools.BaseAPIParams(r.proxyURL), r.bck, &apc.LsoMsg{Prefix: prefix}, api.ListArgs{})
	if err != nil {
		t.Fatalf("failed to list %s: %v", r.bck.Cname(prefix), err)
	}
	tassert.Fatalf(t, len(result.Entries) > 0, "expected objects under %s", r.bck.Cname(prefix))
}

func (r *e2eRunner) assertChunkedObjectsPresent(t *testing.T, prefix string) {
	t.Helper()
	msg := &apc.LsoMsg{Prefix: prefix, Props: apc.GetPropsChunked}
	// The chunked flag belongs to AIS's local metadata, not the cloud listing.
	if r.bck.IsRemote() {
		msg.SetFlag(apc.LsCached)
	}
	result, err := api.ListObjects(tools.BaseAPIParams(r.proxyURL), r.bck, msg, api.ListArgs{})
	if err != nil {
		t.Fatalf("failed to list %s: %v", r.bck.Cname(prefix), err)
	}
	for _, entry := range result.Entries {
		if entry.IsAnyFlagSet(apc.EntryIsChunked) {
			return
		}
	}
	t.Fatalf("expected at least one chunked object under %s", r.bck.Cname(prefix))
}

func (r *e2eRunner) assertBucketDestroyed(t *testing.T) {
	t.Helper()
	exists, _ := tools.BucketExists(t, r.proxyURL, r.bck) // handles errors internally
	tassert.Fatalf(t, !exists, "expected bucket %s to be destroyed", r.bck.String())
}

func assertOperation(t *testing.T, name string, stats opStats) {
	t.Helper()
	tassert.Fatalf(t, stats.Errors == 0, "%s reported %d errors", name, stats.Errors)
	tassert.Fatalf(t, stats.Count > 0, "%s count is zero", name)
	tassert.Fatalf(t, stats.Bytes > 0, "%s bytes = %d, expected a positive value", name, stats.Bytes)
}
