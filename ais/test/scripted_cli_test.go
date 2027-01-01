// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
)

func TestBucketSummaryPerTargetUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2})
	cmd := exec.Command("bash", "./scripts/bucket-summary-per-target.sh")
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.Fatalf(t, err == nil, "%v\n%s", err, out)
}

func TestPlacementWeightsUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 3, Long: true})
	smap := tools.GetClusterMap(t, proxyURL)
	if smap.IsWeighted() || smap.CountActiveTs() != smap.CountTargets() {
		t.Skipf("requires an unweighted cluster with all targets active: %s", smap)
	}
	enableRebalance(t, tools.BaseAPIParams(proxyURL))
	cmd := exec.Command("bash", "./scripts/placement-weights.sh")
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.Fatalf(t, err == nil, "%v\n%s", err, out)
}

func TestGetWarmValidateS3UsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{
		CloudBck: true,
		Bck:      cliBck,
	})
	// note additional limitation
	normp, _ := cmn.NormalizeProvider(cliBck.Provider)
	if normp != apc.AWS {
		t.Skipf("skipping %s - the test uses s3cmd (command line tool) and requires s3 bucket (see \"prerequisites\")", t.Name())
	}

	var (
		bucketName = cliBck.Cname("")
		cmd        = exec.Command("./scripts/s3-get-validate.sh", "--bucket", bucketName)
	)
	tlog.Logfln("Running '%s %s'", cmd.Path, strings.Join(cmd.Args, " "))
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

func TestGetWarmValidateRemaisUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})

	bck := cliBck
	if bck.IsRemoteAIS() {
		tlog.Logfln("using existing %s ...", bck.Cname(""))
	} else {
		bck = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
			Ns:       cmn.Ns{UUID: tools.RemoteCluster.Alias},
		}
		tlog.Logfln("using temp bucket %s ...", bck.Cname(""))
	}

	var (
		bucketName = bck.Cname("")
		cmd        = exec.Command("./scripts/remais-get-validate.sh", "--bucket", bucketName)
	)
	tlog.Logfln("Running '%s'", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

func TestPrefetchLatestS3UsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{
		CloudBck: true,
		Bck:      cliBck,
	})
	// note additional limitation
	normp, _ := cmn.NormalizeProvider(cliBck.Provider)
	if normp != apc.AWS {
		t.Skipf("skipping %s - the test uses s3cmd (command line tool) and requires s3 bucket (see \"prerequisites\")", t.Name())
	}

	var (
		bucketName = cliBck.Cname("")
		cmd        = exec.Command("./scripts/s3-prefetch-latest-prefix.sh", "--bucket", bucketName)
	)
	tlog.Logfln("Running '%s'", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

func TestPrefetchLatestRemaisUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})

	bck := cliBck
	if bck.IsRemoteAIS() {
		tlog.Logfln("using existing %s ...", bck.Cname(""))
	} else {
		bck = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
			Ns:       cmn.Ns{UUID: tools.RemoteCluster.Alias},
		}
		tlog.Logfln("using temp bucket %s ...", bck.Cname(""))
	}

	var (
		bucketName = bck.Cname("")
		cmd        = exec.Command("./scripts/remais-prefetch-latest.sh", "--bucket", bucketName)
	)
	tlog.Logfln("Running '%s'", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

func TestCopySyncRemaisUsingScript(t *testing.T) {
	bck := cliBck
	tools.CheckSkip(t, &tools.SkipTestArgs{
		Bck:                   bck,
		Long:                  true,
		RequiresRemoteCluster: true,
		CloudBck:              true,
	})

	var (
		bucketName = bck.Cname("")
		cmd        = exec.Command("./scripts/cp-sync-remais-out-of-band.sh", "--bucket", bucketName)
	)
	tlog.Logfln("Running '%s'", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// not running with an actual remote s3 bucket (could take hours)
// using aistore S3 (compatibility) API with a temp `ais://` bucket
// notice:
// 1. MD5 checksum
// 2. "apc.S3Scheme+apc.BckProviderSeparator+bck.Name"
func TestMPU_1_UsingScript(t *testing.T) {
	tempdir := t.TempDir()
	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}

	// Script handles bucket creation and MD5 checksum setup automatically
	args := []string{"./scripts/s3-mpt-large-files.sh", tempdir, bck.Cname(""),
		"1",    // number of iterations
		"true", // generate large files
		"1",    // number of large files
	}

	if testing.Short() {
		args = append(args, "--short")
	}

	cmd := exec.Command(args[0], args[1:]...)

	tlog.Logfln("Running '%s' (this may take a while...)", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

func TestMPU_2_UsingScript(t *testing.T) {
	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	cmd := exec.Command("./scripts/multipart-smoke.sh", "--bucket", bck.Cname(""))

	// check feat.S3ReverseProxy and maybe set feat.S3RedirectRebuild
	tools.PrepForS3RebuildClientOrSkip(t)

	tlog.Logfln("Running '%s'...)", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// remais-blob-download.sh
func TestRemaisBlobDownloadUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{
		RequiresRemoteCluster: true,
		Long:                  true,
	})
	bck := cmn.Bck{
		Name:     trand.String(10),
		Ns:       cmn.Ns{UUID: tools.RemoteCluster.Alias},
		Provider: apc.AIS,
	}
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	name := bck.Cname("")

	// use remais-blob-download.sh defaults for everything except bucket name (e.g.):
	// "--minsize", "1MB",
	// "--maxsize", "10MB",
	// "--totalsize", "100MB",
	// "--chunksize", "500K",
	// "--numworkers", "5"
	cmd := exec.Command("./scripts/remais-blob-download.sh", "--bucket", name)

	tlog.Logfln("Running '%s' (this may take a while...)", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// get-archregx-wdskey.sh
func TestGetArchregxWdskeyUsingScript(t *testing.T) {
	cmd := exec.Command("./scripts/get-archregx-wdskey.sh")

	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// runs 2 scripts to generate test subtree and then delete random bunch
// see related unit: fs/lpi_test
func TestRemaisDeleteUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{
		RequiresRemoteCluster: true,
	})

	const (
		verbose      = false // NOTE: enable to trace
		lpiGenScript = "./scripts/gen-nested-dirs.sh"
		lpiGenPrefix = "Total files created: "

		remaisScript = "./scripts/remais-del-list-deleted.sh"
	)
	// 1. create temp root
	root := t.TempDir()

	//
	// 2. script #1: generate
	//
	cmd := exec.Command(lpiGenScript, "--root_dir", root)
	out, err := cmd.CombinedOutput()
	tassert.CheckFatal(t, err)

	var (
		lines = strings.Split(string(out), "\n")
		num   int64
	)
	for _, ln := range lines {
		_, after, ok := strings.Cut(ln, lpiGenPrefix)
		if ok {
			s := after
			num, err = strconv.ParseInt(s, 10, 64)
			tassert.CheckFatal(t, err)
		}
	}
	tassert.Fatalf(t, num > 0, "failed to parse script output (num %d)", num)

	//
	// 3. script #2: put generated subtree => remais and perform random out-of-band delete
	//
	bck := cmn.Bck{
		Name:     trand.String(10),
		Ns:       cmn.Ns{UUID: tools.RemoteCluster.Alias},
		Provider: apc.AIS,
	}
	tools.CreateBucket(t, proxyURL, bck, nil, false /*cleanup*/)
	name := bck.Cname("")
	tlog.Logln("bucket " + name)

	defer func() {
		if !t.Failed() || !verbose {
			api.DestroyBucket(baseParams, bck)
		}
	}()

	cmd = exec.Command(remaisScript, "--root_dir", root, "--bucket", name)
	out, err = cmd.CombinedOutput()
	tassert.CheckFatal(t, err)

	lines = strings.Split(string(out), "\n")
	var (
		scnt   int
		sorted = make(sort.StringSlice, 0, 100)
		prefix = "deleted: " + apc.AIS + apc.BckProviderSeparator + bck.Name + "/" // TODO: nit
	)
	for _, ln := range lines {
		if strings.HasPrefix(ln, prefix) {
			scnt++
			sorted = append(sorted, ln[len(prefix):])
		}
	}
	tlog.Logfln("## objects deleted out-of-band:\t%d", scnt)

	defer func() {
		if t.Failed() && verbose {
			fmt.Println("\t ============")
			sort.Sort(sorted)
			for _, ln := range sorted {
				fmt.Println("\t", ln)
			}
			fmt.Println("\t ============")
		}
	}()

	// 4. ls --check-versions
	lsmsg := &apc.LsoMsg{}
	lsmsg.AddProps([]string{apc.GetPropsName, apc.GetPropsSize, apc.GetPropsVersion, apc.GetPropsCopies,
		apc.GetPropsLocation, apc.GetPropsCustom}...)
	lsmsg.SetFlag(apc.LsDiff)
	lst, err := api.ListObjects(baseParams, bck, lsmsg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	var lcnt int
	for _, en := range lst.Entries {
		if en.IsAnyFlagSet(apc.EntryVerRemoved) {
			// fmt.Println("\tdeleted:", en.Name)
			lcnt++
		}
	}
	if scnt != lcnt {
		err := fmt.Errorf("deleted out-of-band (%d) != (%d) list-objects version-removed", scnt, lcnt)
		tassert.CheckFatal(t, err)
	}
	tlog.Logfln("## list-objects version-removed:\t%d", lcnt)
}

// rate-limit-frontend-test.sh
func TestRateLimitFrontendUsingScript(t *testing.T) {
	cmd := exec.Command("./scripts/rate-limit-frontend-test.sh")

	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// rate-limit-backend-test.sh
func TestRateLimitBackendUsingScript(t *testing.T) {
	cmd := exec.Command("./scripts/rate-limit-backend-test.sh")

	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// as in: `ais ml lhotse-get-batch`
func TestLhotseManifestBatch(t *testing.T) {
	t.Cleanup(stopMossJobs) // in re: ErrLimitedCoexistence

	cmd := exec.Command("./scripts/lhotse_test_suite.sh")

	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// objnames with special symbols
func TestSpecialSymbols(t *testing.T) {
	cmd := exec.Command("./scripts/special-symbols.sh")

	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// list all names that start with a given prefix when the prefix is also a virtual directory
func TestListPrefixUsingScript(t *testing.T) {
	cmd := exec.Command("./scripts/ls-prefix.sh")

	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		t.Logf("%s", out)
	}
	tassert.CheckFatal(t, err)
}

// 'ais start rebalance --cleanup' against a cluster with rejoin-induced misplacements
func TestRebalanceCleanupUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 3, Long: true})
	cmd := exec.Command("./scripts/reb-cleanup-mode.sh")

	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}

// concurrent prefetch of overlapping object names, stressing the respective collision paths
// tip: use a cloud bucket, optionally with a prefix, with up to 10K small objects
func TestPrefetchCollisionsUsingScript(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{
		Long:     true, // ROUNDS x PAR concurrent prefetch jobs
		CloudBck: true,
		Bck:      cliBck,
	})
	var (
		bucketName = cliBck.Cname("")
		cmd        = exec.Command("./scripts/prefetch-collisions-stress.sh",
			"--bucket", bucketName, "--rounds", "5", "--par", "12", "--workers", "64")
	)
	tlog.Logfln("Running '%s'", cmd.String())
	out, err := cmd.CombinedOutput()
	if len(out) > 0 {
		tlog.Logln(string(out))
	}
	tassert.CheckFatal(t, err)
}
