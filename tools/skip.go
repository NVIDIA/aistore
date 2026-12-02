// Package tools provides common tools and utilities for all unit and integration tests
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package tools

import (
	"fmt"
	"os"
	"testing"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools/docker"
	"github.com/NVIDIA/aistore/tools/tassert"
)

type SkipTestArgs struct {
	Bck                   cmn.Bck
	RequiredDeployment    ClusterType
	RequiredCloudProvider string
	MinTargets            int
	MinProxies            int
	MinMountpaths         int
	MaxTargets            int
	RequiresRemoteCluster bool
	RequiresAuth          bool
	RequiresETL           bool
	RequiresTLS           bool
	NoNodeJoinSecret      bool
	NoProxyMediation      bool
	Long                  bool
	RemoteBck             bool
	CloudBck              bool
	NotCloudBck           bool
	K8s                   bool
	NonRoot               bool
}

const fmtSkippingShort = "skipping %s in short mode"

func ShortSkipf(tb testing.TB, a ...any) {
	var msg string
	if len(a) > 0 {
		msg = fmt.Sprint(a...) + ": "
	}
	msg += fmt.Sprintf(fmtSkippingShort, tb.Name())
	tb.Skip(msg)
}

func CheckSkip(tb testing.TB, args *SkipTestArgs) {
	var smap *meta.Smap
	if args.RequiresRemoteCluster && RemoteCluster.UUID == "" {
		tb.Skipf("%s requires remote cluster", tb.Name())
	}
	if args.RequiresAuth && LoggedUserToken == "" {
		tb.Skipf("%s requires authentication token", tb.Name())
	}
	if args.RequiresETL && !etlBuilt {
		tb.Skipf("%s requires an ETL-enabled build", tb.Name())
	}
	if args.RequiresTLS && !cos.IsHTTPS(proxyURLReadOnly) {
		tb.Skipf("%s requires TLS cluster deployment", tb.Name())
	}
	if args.NonRoot && os.Geteuid() == 0 {
		tb.Skipf("%s cannot run as root: root bypasses file permissions", tb.Name())
	}
	if args.NoNodeJoinSecret {
		config, err := getClusterConfig()
		tassert.CheckFatal(tb, err)
		if config.Auth.NodeJoinSecretPath() != "" {
			tb.Skipf("%s requires a cluster without node-join secret", tb.Name())
		}
	}
	if args.NoProxyMediation {
		config, err := getClusterConfig()
		tassert.CheckFatal(tb, err)
		if config.Auth.RequiresProxyMediation() {
			tb.Skipf("%s requires direct access to targets (no proxy mediation)", tb.Name())
		}
	}
	if args.Long && testing.Short() {
		tb.Skipf(fmtSkippingShort, tb.Name())
	}
	if args.RemoteBck {
		tassert.Fatalf(tb, !args.Bck.IsEmpty(), "bucket is missing in the args")
		proxyURL := GetPrimaryURL()
		if !isRemoteAndPresentBucket(tb, proxyURL, args.Bck) {
			tb.Skipf("%s requires a remote in-cluster bucket (have %s)", tb.Name(), args.Bck.String())
		}
	}
	if args.CloudBck || args.RequiredCloudProvider != "" {
		tassert.Fatalf(tb, !args.Bck.IsEmpty(), "bucket is missing in the args")
		tassert.Fatalf(tb, !args.NotCloudBck, "mutually exclusive requirements: cloud vs non-cloud")
		cname := args.Bck.Cname("")

		switch {
		case !args.Bck.IsCloud():
			tb.Skipf("%s requires cloud bucket (have %s)", tb.Name(), cname)
		case args.RequiredCloudProvider != "" && args.RequiredCloudProvider != args.Bck.Provider:
			tb.Skipf("%s requires cloud bucket with %s provider (have %s)", tb.Name(), args.RequiredCloudProvider, cname)
		default:
			proxyURL := GetPrimaryURL()
			exists, err := BucketExists(tb, proxyURL, args.Bck)
			tassert.CheckFatal(tb, err)
			if !exists {
				tb.Skipf("%s requires cloud bucket %s to be in-cluster", tb.Name(), cname)
			}
		}
	} else if args.NotCloudBck {
		tassert.Fatalf(tb, !args.Bck.IsEmpty(), "bucket is missing in the args")
		if args.Bck.IsCloud() {
			tb.Skipf("%s: skipping cloud bucket %s", tb.Name(), args.Bck.Cname(""))
		}
	}

	switch args.RequiredDeployment {
	case ClusterTypeK8s:
		// NOTE: The test suite doesn't have to be deployed on K8s, the cluster has to be.
		isK8s, err := isClusterK8s()
		if err != nil {
			tb.Fatalf("Unrecognized error upon checking K8s deployment; err: %v", err)
		}
		if !isK8s {
			tb.Skipf("%s requires Kubernetes", tb.Name())
		}
	case ClusterTypeLocal:
		isLocal, err := IsClusterLocal()
		tassert.CheckFatal(tb, err)
		if !isLocal {
			tb.Skipf("%s requires local deployment", tb.Name())
		}
	case ClusterTypeDocker:
		if !docker.IsRunning() {
			tb.Skipf("%s requires docker deployment", tb.Name())
		}
	}

	if args.MinTargets > 0 || args.MinMountpaths > 0 || args.MinProxies > 0 || args.MaxTargets > 0 {
		smap = GetClusterMap(tb, GetPrimaryURL())
	}

	if args.MinTargets > 0 {
		if n := smap.CountActiveTs(); n < args.MinTargets {
			tb.Skipf("%s requires at least %d active targets (have %d)",
				tb.Name(), args.MinTargets, n)
		}
	}

	if args.MinProxies > 0 {
		if smap.CountActivePs() < args.MinProxies {
			tb.Skipf("%s requires at least %d active proxies (have %d)",
				tb.Name(), args.MinProxies, smap.CountProxies())
		}
	}

	if args.MinMountpaths > 0 {
		targets := smap.Tmap.ActiveNodes()
		if len(targets) == 0 {
			tb.Skipf("%s requires at least %d mountpaths (have no active targets)", tb.Name(), args.MinMountpaths)
		}
		proxyURL := GetPrimaryURL()
		bp := BaseAPIParams(proxyURL)
		mpList, err := api.GetMountpaths(bp, targets[0])
		tassert.CheckFatal(tb, err)
		if l := len(mpList.Available); l < args.MinMountpaths {
			tb.Skipf("%s requires at least %d mountpaths (have %d)", tb.Name(), args.MinMountpaths, l)
		}
	}

	if args.MaxTargets > 0 {
		if smap.CountTargets() > args.MaxTargets {
			tb.Skipf("%s requires at most %d targets (have %d)",
				tb.Name(), args.MaxTargets, smap.CountTargets())
		}
	}
}
