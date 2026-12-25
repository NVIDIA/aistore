// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"
)

// health should respond with 200 even is node is unregistered
func unregisteredNodeHealth(t *testing.T, proxyURL string, si *meta.Snode) {
	err := api.Health(tools.BaseAPIParams(si.PubNet.URL))
	tassert.CheckError(t, err)

	smapOrig := tools.GetClusterMap(t, proxyURL)
	args := &apc.ActValRmNode{DaemonID: si.ID(), SkipRebalance: true}
	baseParams := tools.BaseAPIParams(proxyURL)
	_, err = tools.StartMaintenance(baseParams, args)
	tassert.CheckFatal(t, err)
	targetCount := smapOrig.CountActiveTs()
	proxyCount := smapOrig.CountActivePs()
	if si.IsProxy() {
		proxyCount--
	} else {
		targetCount--
	}
	_, err = tools.WaitForClusterState(proxyURL, "decommission node", smapOrig.Version, proxyCount, targetCount)
	tassert.CheckFatal(t, err)
	defer func() {
		val := &apc.ActValRmNode{DaemonID: si.ID()}
		rebID, err := tools.StopMaintenance(baseParams, val)
		tassert.CheckFatal(t, err)
		_, err = tools.WaitForClusterState(proxyURL, "join node", smapOrig.Version, smapOrig.CountActivePs(),
			smapOrig.CountActiveTs())
		tassert.CheckFatal(t, err)
		tools.WaitForRebalanceByID(t, baseParams, rebID)
	}()

	err = api.Health(tools.BaseAPIParams(si.PubNet.URL))
	tassert.CheckError(t, err)
}

func TestPrimaryProxyHealth(t *testing.T) {
	smap := tools.GetClusterMap(t, proxyURL)
	err := api.Health(tools.BaseAPIParams(smap.Primary.PubNet.URL))
	tassert.CheckError(t, err)
}

// two proxies claim primary, even at the same Smap version
func TestPrimaryConflict(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal, MinProxies: 2})

	smap := tools.GetClusterMap(t, tools.GetPrimaryURL())
	other, err := smap.GetRandProxy(true /*excludePrimary*/)
	tassert.CheckFatal(t, err)

	req := api.AllocRp()
	defer api.FreeRp(req)
	req.BaseParams = tools.BaseAPIParams(smap.Primary.ControlNet.URL)
	req.BaseParams.Method, req.Path = http.MethodGet, apc.URLPathHealth.S
	req.Header = http.Header{
		apc.HdrSenderIsPrimary: {"true"},
		apc.HdrSenderSmapVer:   {strconv.FormatInt(smap.Version, 10)},
	}
	for _, sid := range []string{other.ID(), "former"} {
		req.Header.Set(apc.HdrSenderID, sid)
		req.Header.Set(apc.HdrSenderName, meta.Pname(sid))
		err = req.DoRequest()
		expectStatus(t, err, http.StatusConflict)
		herr := cmn.AsErrHTTP(err)
		tassert.Fatalf(t, herr.TypeCode == "ErrPrimaryConflict", "unexpected tcode %q", herr.TypeCode)
	}

	// the same ping to a secondary is just a liveness probe
	req.BaseParams.URL = other.ControlNet.URL
	tassert.CheckFatal(t, req.DoRequest())
}

func TestUnregisteredProxyHealth(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal, MinProxies: 2})

	var (
		proxyURL = tools.GetPrimaryURL()
		smap     = tools.GetClusterMap(t, proxyURL)
	)

	proxyCnt := smap.CountActivePs()
	proxy, err := smap.GetRandProxy(true /*excludePrimary*/)
	tassert.CheckError(t, err)
	unregisteredNodeHealth(t, proxyURL, proxy)

	smap = tools.GetClusterMap(t, proxyURL)
	tassert.Fatalf(t, proxyCnt == smap.CountActivePs(), "expected number of proxies to be the same after the test")
}

func TestTargetHealth(t *testing.T) {
	var (
		proxyURL = tools.GetPrimaryURL()
		smap     = tools.GetClusterMap(t, proxyURL)
	)
	tsi, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)
	err = api.Health(tools.BaseAPIParams(tsi.PubNet.URL))
	tassert.CheckFatal(t, err)
}

func TestUnregisteredTargetHealth(t *testing.T) {
	var (
		proxyURL = tools.GetPrimaryURL()
		smap     = tools.GetClusterMap(t, proxyURL)
	)

	targetsCnt := smap.CountActiveTs()
	target, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)
	unregisteredNodeHealth(t, proxyURL, target)

	smap = tools.GetClusterMap(t, proxyURL)
	tassert.Fatalf(t, targetsCnt == smap.CountActiveTs(), "expected number of targets to be the same after the test")
}
