// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"

	jsoniter "github.com/json-iterator/go"
)

type forceJoinCluMeta struct {
	Smap   *meta.Smap         `json:"smap"`
	BMD    *meta.BMD          `json:"bmd"`
	RMD    *meta.RMD          `json:"rmd"`
	Config *cmn.ClusterConfig `json:"config"`
}

func TestForceJoinRequiresPrimary(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{
		RequiredDeployment: tools.ClusterTypeLocal,
		MinProxies:         2,
		MinTargets:         1,
	})

	smap := tools.GetClusterMap(t, tools.GetPrimaryURL())
	var secondary *meta.Snode
	for pid, psi := range smap.Pmap {
		if pid != smap.Primary.ID() {
			secondary = psi
			break
		}
	}
	tassert.Fatalf(t, secondary != nil, "failed to select a secondary proxy from %s", smap.StringEx())

	t.Run("proxy-without-identity", func(t *testing.T) {
		testForceJoinAttack(t, secondary, nil)
	})
	t.Run("target-as-cluster-member", func(t *testing.T) {
		tsi := smap.Tmap.ActiveNodes()[0]
		hdr := http.Header{
			apc.HdrSenderID:   []string{secondary.ID()},
			apc.HdrSenderName: []string{secondary.StringEx()},
		}
		testForceJoinAttack(t, tsi, hdr)
	})
}

func TestForceJoinNotReadyTcode(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2})

	bp := tools.BaseAPIParams(tools.GetPrimaryURL())
	config, err := api.GetClusterConfig(bp)
	tassert.CheckFatal(t, err)
	if !config.Rebalance.Enabled {
		tools.SetClusterConfig(t, cos.StrKVs{"rebalance.enabled": "true"})
		t.Cleanup(func() {
			tools.SetClusterConfig(t, cos.StrKVs{"rebalance.enabled": strconv.FormatBool(config.Rebalance.Enabled)})
		})
	}

	bp.Method = http.MethodGet
	req := api.AllocRp()
	req.BaseParams = bp
	req.Path = apc.URLPathDae.S
	req.Query = url.Values{apc.QparamWhat: []string{apc.WhatSmap}}
	req.Header = http.Header{apc.HdrReadyToJoinClu: []string{"true"}}
	_, err = req.DoReqAny(&meta.Smap{})
	api.FreeRp(req)

	expectStatus(t, err, http.StatusBadRequest)
	herr := cmn.AsErrHTTP(err)
	tassert.Fatalf(t, herr.TypeCode == "ErrNotReadyToJoin", "expected tcode %q, got %q", "ErrNotReadyToJoin", herr.TypeCode)
}

func testForceJoinAttack(t *testing.T, victim *meta.Snode, hdr http.Header) {
	var registrations atomic.Int32
	rogue := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		registrations.Add(1)
	}))
	defer rogue.Close()

	// build the fixture via public APIs (smapvote requires a node sender)
	smap := tools.GetClusterMap(t, tools.GetPrimaryURL())
	bp := tools.BaseAPIParams(smap.Primary.URL(cmn.NetPublic))
	original := getForceJoinCluMeta(t, bp, smap)
	attack := &forceJoinCluMeta{}
	err := jsoniter.Unmarshal(cos.MustMarshal(original), attack)
	tassert.CheckFatal(t, err)
	u, err := url.Parse(rogue.URL)
	tassert.CheckFatal(t, err)
	ni := meta.NetInfo{}
	ni.Init(u.Scheme, u.Hostname(), u.Port())
	pid := attack.Smap.Primary.ID()
	attackerPrimary := attack.Smap.Primary.Clone()
	attackerPrimary.PubNet, attackerPrimary.ControlNet, attackerPrimary.DataNet = ni, ni, ni
	attack.Smap.Primary = attackerPrimary
	attack.Smap.Pmap[pid] = attackerPrimary
	attack.Smap.Version += 100
	attack.Config.Auth.ClientAuthRequired = false

	// victim's Smap via primary (reverse): direct target access is denied with request (or client) auth
	t.Cleanup(func() {
		smap, err := api.GetNodeClusterMap(bp, victim.ID())
		tassert.CheckFatal(t, err)
		if smap.Primary.ControlNet.URL == rogue.URL {
			tassert.CheckError(t, forceJoin(victim.ControlNet.URL, original, hdr))
		}
	})

	err = forceJoin(victim.ControlNet.URL, attack, hdr)
	got, getErr := api.GetNodeClusterMap(bp, victim.ID())
	tassert.CheckFatal(t, getErr)
	if got.Primary.ControlNet.URL == rogue.URL || registrations.Load() != 0 {
		t.Fatalf("unauthenticated force-join took over %s: primary URL changed to %q, registrations=%d",
			victim.StringEx(), got.Primary.ControlNet.URL, registrations.Load())
	}
	tassert.Fatalf(t, err != nil, "expected unauthenticated force-join to be rejected by %s", victim.StringEx())
}

func getForceJoinCluMeta(t *testing.T, bp api.BaseParams, smap *meta.Smap) *forceJoinCluMeta {
	t.Helper()
	bmd, err := api.GetBMD(bp)
	tassert.CheckFatal(t, err)
	config, err := api.GetClusterConfig(bp)
	tassert.CheckFatal(t, err)
	if sig := config.Auth.Signature; sig != nil && !sig.IsRSA() {
		sig.Key = "" // censored by the API; in CI, nodes get the key from env.AisAuthSecretKey
	}
	status, err := api.GetStatsAndStatus(bp, smap.Primary)
	tassert.CheckFatal(t, err)
	rmd := &meta.RMD{CluID: smap.UUID, Version: status.Cluster.RMD.Version}
	return &forceJoinCluMeta{Smap: smap, BMD: bmd, RMD: rmd, Config: config}
}

func forceJoin(nodeURL string, cm *forceJoinCluMeta, hdr http.Header) error {
	bp := tools.BaseAPIParams(nodeURL)
	bp.Method = http.MethodPost
	bp.Token = ""
	req := api.AllocRp()
	req.BaseParams = bp
	req.Path = apc.URLPathDaeForceJoin.S
	req.Query = url.Values{apc.QparamPrepare: []string{"false"}}
	req.Header = hdr
	req.Body = cos.MustMarshal(&apc.ActMsg{Action: apc.ActPrimaryForce, Value: cm})
	err := req.DoRequest()
	api.FreeRp(req)
	return err
}
