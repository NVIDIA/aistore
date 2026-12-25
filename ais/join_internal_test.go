// Package ais: internal unit tests
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/tools/tassert"
)

//
// join and keepalive
//

func TestSelfJoinConfirmation(t *testing.T) {
	for _, test := range []struct {
		name         string
		probeStatus  int
		replyJoining bool
		wantErr      string
	}{
		{name: "old node responds", probeStatus: http.StatusOK, wantErr: "duplicate node ID"},
		{name: "probe rejected", probeStatus: http.StatusForbidden, wantErr: "failed to obtain node info"},
		{name: "joining node responds", probeStatus: http.StatusOK, replyJoining: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var (
				probes atomic.Int32
				reply  []byte
			)
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				probes.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != apc.URLPathDae.S || r.URL.Query().Get(apc.QparamWhat) != apc.WhatSnode {
					t.Errorf("unexpected node-info probe: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if test.probeStatus != http.StatusOK {
					http.Error(w, http.StatusText(test.probeStatus), test.probeStatus)
					return
				}
				w.Header().Set(cos.HdrContentType, cos.ContentJSON)
				_, _ = w.Write(reply)
			}))
			t.Cleanup(srv.Close)

			old := newSnode("target01", apc.Target)
			host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
			tassert.CheckFatal(t, err)
			old.ControlNet.Init("http", host, port)
			joining := old.Clone()
			joining.ControlNet.Init("http", host, "1")
			if test.replyJoining {
				reply = cos.MustMarshal(joining)
			} else {
				reply = cos.MustMarshal(old)
			}
			srv.Start()

			p := &proxy{}
			p.si = newSnode("primary", apc.Proxy)
			p.keepalive = &palive{p: p, keepalive: keepalive{hb: newHB(time.Second)}}
			p.svs.init()
			smap := newSmap()
			smap.Primary = p.si
			smap.addProxy(p.si)
			smap.addTarget(old)
			p.owner.smap = &smapOwner{}
			p.owner.smap.smap.Store(smap)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, apc.URLPathCluAutoReg.S, http.NoBody)
			c := &clupost{p: p, w: rec, r: req, nsi: joining, smap: smap, apiOp: apc.SelfJoin}
			stop := c.handshake()
			tassert.Errorf(t, probes.Load() == 1, "expected one node-info probe, got %d", probes.Load())
			if test.wantErr != "" {
				tassert.Errorf(t, stop && rec.Code == http.StatusBadRequest && strings.Contains(rec.Body.String(), test.wantErr),
					"expected join rejection %q, got stop=%t, status=%d, body=%q", test.wantErr, stop, rec.Code, rec.Body)
			} else {
				tassert.Errorf(t, !stop && rec.Body.Len() == 0, "expected join to proceed, got stop=%t, body=%q", stop, rec.Body)
			}
		})
	}
}

func TestHeartbeatInterval(t *testing.T) {
	hb := newHB(time.Hour)
	hb.HeardFrom("primary", mono.NanoTime()-int64(time.Minute))
	tassert.Fatalf(t, !hb.TimedOut("primary") && !hb.set(time.Hour), "unexpected initial timeout or change")

	// a vote can check the primary while keepalive refreshes its interval
	var wg sync.WaitGroup
	wg.Go(func() { hb.TimedOut("primary") })
	changed := hb.set(time.Second)
	wg.Wait()
	tassert.Fatalf(t, changed && hb.TimedOut("primary"), "expected the shorter timeout to take effect")
}

func TestKeepaliveConfirmationSnapshot(t *testing.T) {
	osi := &meta.Snode{}
	osi.Init("target", apc.Target, nil)
	osi.ControlNet.Init("http", "127.0.0.1", "9080")
	nsi := osi.Clone()
	nsi.ControlNet.Init("http", "127.0.0.1", "9081")
	p := &proxy{}
	p.si = &meta.Snode{}
	p.si.Init("primary", apc.Proxy, nil)
	restarted := osi.Clone()
	restarted.VerifyingKey = make([]byte, 32)
	changed := osi.Clone()
	changed.ControlNet.Init("http", "127.0.0.1", "9082")
	for _, test := range []struct {
		name    string
		current *meta.Snode
		sver    int64
		ok      bool
		err     error
		reject  bool
	}{
		{name: "confirmed", current: osi, sver: 5, ok: true},
		{name: "same version, replaced pointer", current: osi.Clone(), sver: 5, ok: true, reject: true},
		{name: "unrelated Smap update", current: osi.Clone(), sver: 6, ok: true},
		{name: "restarted at same endpoints", current: restarted, sver: 6, ok: true, reject: true},
		{name: "changed endpoints", current: changed, sver: 6, ok: true, reject: true},
		{name: "duplicate ID", current: osi, sver: 5, reject: true},
		{name: "failed probe", current: osi, sver: 5, err: errors.New("probe timed out"), reject: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			smap := newSmap()
			smap.Version = test.sver
			c := &clupost{p: p, nsi: nsi, smap: smap}
			c.confirm.osi, c.confirm.ok, c.confirm.err = osi, test.ok, test.err
			c.confirm.smapVer = 5
			update, err := c.kalive(test.current)
			if test.reject {
				tassert.Fatalf(t, !update && errors.Is(err, errKaliveRejected),
					"expected rejected keepalive, got update=%t, err=%v", update, err)
			} else {
				tassert.Fatalf(t, update && err == nil,
					"expected accepted keepalive, got update=%t, err=%v", update, err)
			}
		})
	}
}

// keepalive removal is by node ID: skip when the ID re-registered while the primary was retrying
func TestKeepaliveRemoveReplaced(t *testing.T) {
	restarted := func(si *meta.Snode) *meta.Snode {
		nsi := si.Clone()
		nsi.VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
		return nsi
	}
	moved := func(si *meta.Snode) *meta.Snode {
		nsi := si.Clone()
		nsi.ControlNet.Init("http", "10.233.64.17", "51081")
		return nsi
	}
	for _, test := range []struct {
		name    string
		current func(*meta.Snode) *meta.Snode // Smap entry by the time of removal
		removed bool
	}{
		{name: "unchanged", removed: true},
		{name: "restarted at same endpoints", current: restarted},
		{name: "re-registered at new endpoints", current: moved},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := plTestProxy()
			smap := placementTestSmap()
			probed := smap.Tmap[plT1]
			if test.current != nil {
				smap.Tmap[plT1] = test.current(probed)
			}
			p.owner.smap = &smapOwner{}
			p.owner.smap.smap.Store(smap)

			pkr := &palive{p: p}
			pkr.hb = newHB(time.Hour)
			pkr.retryStop = cos.NewStopCh()
			pkr.openCh(smap.Count())
			pkr.toRemoveCh <- probed

			var (
				ctx   = &smapModifier{smap: smap}
				clone = smap.clone()
				err   = pkr._pre(ctx, clone)
			)
			tassert.Fatalf(t, len(pkr.toRemoveCh) == 0, "expected removal queue drained")
			if test.removed {
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, clone.GetTarget(plT1) == nil, "expected %s removed", plT1)
				tassert.Fatalf(t, ctx.msg != nil, "expected metasync message")
			} else {
				tassert.Fatalf(t, err != nil && ctx.msg == nil, "expected nothing to do, got err=%v", err)
				tassert.Fatalf(t, clone.GetTarget(plT1) != nil, "expected %s kept", plT1)
			}
			tassert.Fatalf(t, clone.GetTarget(plT2) != nil, "expected %s kept", plT2)
		})
	}
}

// two proxies and three targets: three missing peers could tie, four could win - keep Smap either way
func TestKeepaliveCanRemove(t *testing.T) {
	p := newTestProxy(t, false)
	smap := p.owner.smap.get().clone()
	smap.UUID = cos.GenUUID()
	peer := newSnode("candidate", apc.Proxy)
	smap.addProxy(peer)
	for _, id := range []string{plT1, plT2, "third"} {
		smap.addTarget(newSnode(id, apc.Target))
	}

	// a still higher version naming us must not mask the competing primary
	var local cos.NodeStateInfo
	smap.fill(&local)
	other := local
	other.Smap.Primary.ID = peer.ID()
	other.Smap.Version++
	local.Smap.Version += 2
	voting := local
	voting.Flags = cos.VoteInProgress

	serve := func(reply *cos.NodeStateInfo, before func()) meta.NetInfo {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get(apc.QparamClusterInfo) != "true" {
				t.Errorf("expected cluster info, got %s", r.URL)
			}
			if before != nil {
				before()
			}
			_, _ = w.Write(cos.MustMarshal(reply))
		}))
		t.Cleanup(srv.Close)
		host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
		tassert.CheckFatal(t, err)
		var ni meta.NetInfo
		ni.Init("http", host, port)
		if reply == nil {
			srv.Close()
		}
		return ni
	}
	up, elected, votingPeer, down := serve(&local, nil), serve(&other, nil), serve(&voting, nil), serve(nil, nil)
	smap.GetTarget(plT2).ControlNet, smap.GetTarget("third").ControlNet = down, down
	pkr := &palive{p: p}
	pkr.keepalive.init(pkr, mock.NewStatsTracker(), nil, "palive", time.Hour)
	p.keepalive = pkr

	for _, test := range []struct {
		name          string
		proxy, target meta.NetInfo
		allow         bool
	}{
		{"isolated", down, down, false},
		{"tie", down, up, false},
		{"minority", up, up, true},
		{"newer primary", elected, up, false},
		{"voting", down, votingPeer, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			pkr.hb = newHB(time.Hour)
			m := smap.clone()
			m.GetProxy(peer.ID()).ControlNet = test.proxy
			m.GetTarget(plT1).ControlNet = test.target
			p.owner.smap.put(m)
			pkr.other.Store(nil)
			tassert.Fatalf(t, pkr.canRemove(m) == test.allow, "expected canRemove=%t", test.allow)
			psi := pkr.other.Load()
			tassert.Fatalf(t, (psi != nil) == (test.name == "newer primary"), "unexpected other primary %v", psi)
		})
	}

	t.Run("no candidate", func(t *testing.T) {
		m := smap.clone()
		m.GetProxy(peer.ID()).Flags = meta.SnodeNonElectable
		p.owner.smap.put(m)
		tassert.Fatalf(t, pkr.canRemove(m), "no other electable proxy")
	})
	t.Run("replied during discovery", func(t *testing.T) {
		m := smap.clone()
		m.GetProxy(peer.ID()).ControlNet = down
		m.GetTarget(plT1).ControlNet = up
		m.GetTarget("third").ControlNet = up
		p.owner.smap.put(m)
		pkr.hb = newHB(time.Hour)
		pkr.openCh(m.Count())
		pkr.toRemoveCh <- m.GetTarget(plT1)
		pkr.toRemoveCh <- m.GetTarget(plT2)
		tassert.Fatalf(t, pkr.canRemove(m), "expected removal allowed")
		clone := m.clone()
		tassert.CheckFatal(t, pkr._pre(&smapModifier{smap: m}, clone))
		tassert.Fatalf(t, clone.GetTarget(plT1) != nil && clone.GetTarget(plT2) == nil, "removed wrong target")
	})
	t.Run("handoff during discovery", func(t *testing.T) {
		m := smap.clone()
		m.GetProxy(peer.ID()).ControlNet = down
		m.GetTarget(plT1).ControlNet = serve(&local, func() {
			next := m.clone()
			next.Primary = next.GetProxy(peer.ID())
			p.owner.smap.smap.Store(next)
		})
		p.owner.smap.put(m)
		pkr.openCh(m.Count())
		pkr.toRemoveCh <- m.GetTarget(plT2)
		pkr.remove()
		current := p.owner.smap.get()
		tassert.Fatalf(t, current != m && current.GetTarget(plT2) != nil && len(pkr.toRemoveCh) == 0, "stale removal")
	})

	// exercise remove through Smap publication, including a concurrent change during discovery
	cfg := cmn.GCO.Clone()
	cfg.ConfigDir = t.TempDir()
	p.owner.smap = newSmapOwner(cfg, false)
	p.owner.bmd = newBMDOwnerPrx(cfg, &p.pagecache)
	p.owner.bmd.put(newBucketMD())
	for _, test := range []struct {
		name  string
		flags cos.BitFlags
	}{
		{"join during discovery", 0},
		{"maintenance during discovery", meta.SnodeMaint},
		{"decommission during discovery", meta.SnodeDecomm},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := smap.clone()
			m.GetProxy(peer.ID()).ControlNet = up
			m.GetTarget(plT1).ControlNet = serve(&local, func() {
				next := m.clone()
				if test.flags == 0 {
					next.addTarget(newSnode("joined", apc.Target))
				} else {
					next.setNodeFlags(plT2, test.flags)
				}
				p.owner.smap.put(next)
			})
			p.owner.smap.put(m)
			p.metasyncer = &metasyncer{p: p, workCh: make(chan revsReq, 1)}
			pkr.hb = newHB(time.Hour)
			pkr.openCh(m.Count())
			pkr.toRemoveCh <- m.GetTarget(plT2)
			pkr.toRemoveCh <- m.GetTarget("third")
			pkr.remove()

			current := p.owner.smap.get()
			tassert.Fatalf(t, current.GetTarget("third") == nil, "expected unreachable active target removed")
			if test.flags == 0 {
				tassert.Fatalf(t, current.GetTarget(plT2) == nil && current.GetTarget("joined") != nil, "join must not prevent removal")
			} else {
				si := current.GetTarget(plT2)
				tassert.Fatalf(t, si != nil && si.Flags.IsSet(test.flags), "expected inactive target kept")
			}
		})
	}
}

func TestKeepaliveRejectVersion(t *testing.T) {
	p := &proxy{}
	p.si = &meta.Snode{}
	p.si.Init("primary", apc.Proxy, nil)
	rejected := fmt.Errorf("%w: test", errKaliveRejected)
	for _, test := range []struct {
		ver    string
		reject bool
	}{
		{"5.1", false},
		{"5.2.rc1", true},
		{"5.2", true},
		{"6.0", true},
	} {
		c := &clupost{p: p, nversStr: test.ver}
		err := c.rejectKalive(rejected)
		if test.reject {
			tassert.Fatalf(t, errors.Is(err, errKaliveRejected),
				"version %q: expected errKaliveRejected, got %v", test.ver, err)
		} else {
			tassert.Fatalf(t, err == nil, "version %q: expected nil error, got %v", test.ver, err)
		}
	}
}

func TestCluPostVerify(t *testing.T) {
	var (
		secret = []byte(tstJoinSecret)
		body   = []byte(tstJoinBody)
		p      = &proxy{}
		smap   = newSmap()
		member = newSnode("member", apc.Proxy)
	)
	p.joinSecret = secret
	p.si = newSnode("primary", apc.Proxy)
	smap.Primary = p.si
	smap.addProxy(p.si)
	smap.addProxy(member)

	for _, test := range []struct {
		name          string
		apiOp         string
		flags         cos.NodeStateFlags
		signed        bool
		absent        bool
		verifiedEarly bool
		rejectAt      string
	}{
		{name: "unsigned self-join", apiOp: apc.SelfJoin, rejectAt: "verify"},
		{name: "signed self-join", apiOp: apc.SelfJoin, signed: true, verifiedEarly: true},
		{name: "ordinary member keepalive", apiOp: apc.Keepalive},
		{name: "restarted keepalive (markers cleared)", apiOp: apc.Keepalive, flags: cos.NodeRestarted | cos.RebalanceInterrupted},
		{name: "unsigned absent keepalive", apiOp: apc.Keepalive, absent: true, rejectAt: "admit"},
		{name: "signed absent keepalive", apiOp: apc.Keepalive, signed: true, absent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", http.NoBody)
			if test.signed {
				signNodeJoin(nodeJoinRequestHMACDomain, secret, body, req.Header)
			}
			nsi := member
			if test.absent {
				nsi = newSnode("absent", apc.Proxy)
			}
			config := &cmn.Config{}
			config.Rebalance = &cmn.RebalanceConf{}
			c := &clupost{
				p: p, w: httptest.NewRecorder(), r: req, config: config, apiOp: test.apiOp, body: body,
				smap: smap, bmd: newBucketMD(), nsi: nsi, nversStr: cmn.VersionAIStore,
				regReq: cluMeta{Flags: test.flags},
			}

			stage := "verify"
			err := c.verify()
			if test.apiOp == apc.Keepalive {
				tassert.Fatalf(t, !c.regReq.Flags.IsAnySet(rebMarkerFlags), "keepalive markers not cleared: %s", c.regReq.Flags)
			}
			if err == nil {
				c.resumeReb()
				if test.verifiedEarly {
					// admission must not repeat the early proof check
					req.Header.Del(apc.HdrJoinSig)
				}
				stage = "admit"
				err = c.admit(smap.GetNode(nsi.ID()))
			}
			if test.rejectAt == "" {
				tassert.CheckFatal(t, err)
				return
			}
			herr := cmn.AsErrHTTP(err)
			tassert.Fatalf(t, stage == test.rejectAt && herr != nil && herr.Status == http.StatusUnauthorized,
				"expected unauthorized at %s, got %v at %s", test.rejectAt, err, stage)
		})
	}
}

// primary => joining node: the self-join response carries a verifiable proof, including the
// empty-body no-op case; with no secret configured the response is written unsigned
func TestSelfJoinResponseSigning(t *testing.T) {
	var (
		secret  = []byte(tstJoinSecret)
		body    = []byte(tstJoinBody)
		maxSkew = 10 * time.Minute
	)
	p := &proxy{}
	p.joinSecret = secret

	// no-op self-join (msync == false): empty body, signed
	rec := httptest.NewRecorder()
	(&clupost{p: p, w: rec, apiOp: apc.SelfJoin}).dispatch(false)
	tassert.CheckFatal(t, verifyNodeJoin(nodeJoinResponseHMACDomain, secret, rec.Body.Bytes(), rec.Header(), maxSkew))

	// cluster-meta response
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	p.writeJoinJSON(rec, req, map[string]any{"config": map[string]string{"key": "value"}}, "test",
		nodeJoinResponseHMACDomain)
	tassert.CheckFatal(t, verifyNodeJoin(nodeJoinResponseHMACDomain, secret, rec.Body.Bytes(), rec.Header(), maxSkew))

	// not configured => unsigned, and still a well-formed response
	h := &htrun{}
	rec = httptest.NewRecorder()
	h.writeJoinJSON(rec, req, body, "test", nodeJoinResponseHMACDomain)
	tassert.Errorf(t, rec.Body.Len() > 0 && rec.Header().Get(apc.HdrJoinSig) == "", "unexpected unsigned response")
}

// send the map when an existing member cannot accept the new primary's metasync
func TestSelfJoinNeedsSmap(t *testing.T) {
	var (
		p    = plTestProxy()
		smap = placementTestSmap()
		oldp = newSnode("p-old", apc.Proxy)
	)
	p.si = smap.Primary
	key, _, err := cos.GenerateNodeKeyPair()
	tassert.CheckFatal(t, err)
	p.si.VerifyingKey = key

	known := smap.clone()
	known.addProxy(oldp)
	known.Primary = oldp
	unknown := known.clone()
	unknown.delProxy(p.SID())
	oldKey := known.clone()
	oldKey.GetProxy(p.SID()).VerifyingKey = nil
	other := unknown.clone()
	other.UUID = cos.GenUUID()
	// saved map names this primary (same ID) - restarted primary has a new key
	samePrimary := known.clone()
	samePrimary.Primary = samePrimary.GetProxy(p.SID())
	restarted := samePrimary.clone()
	restarted.GetProxy(p.SID()).VerifyingKey = nil

	psi := newSnode("p-member", apc.Proxy)
	smap.addProxy(psi)
	smap.Version = unknown.Version + 1
	sameVersion := unknown.clone()
	sameVersion.Version = smap.Version

	member, stranger := smap.Tmap[plT1], newSnode("t-stranger", apc.Target)
	for _, test := range []struct {
		name    string
		reqSmap *smapX
		nsi     *meta.Snode
		started bool
		auth    bool
		want    bool
	}{
		{name: "unknown primary", reqSmap: unknown, nsi: member, started: true, want: true},
		{name: "known primary", reqSmap: known, nsi: member, started: true, auth: true},
		{name: "same primary", reqSmap: samePrimary, nsi: member, started: true, auth: true},
		{name: "restarted primary, same ID", reqSmap: restarted, nsi: member, started: true, auth: true, want: true},
		{name: "restarted primary w/o request auth", reqSmap: restarted, nsi: member, started: true},
		{name: "stale key", reqSmap: oldKey, nsi: member, started: true, auth: true, want: true},
		{name: "stale key without request auth", reqSmap: oldKey, nsi: member, started: true},
		{name: "target w/o Smap", nsi: member, started: true},
		{name: "other cluster", reqSmap: other, nsi: member, started: true},
		{name: "same version", reqSmap: sameVersion, nsi: member, started: true},
		{name: "not a member", reqSmap: unknown, nsi: stranger, started: true},
		{name: "primary starting up", reqSmap: unknown, nsi: member},
		{name: "proxy w/o Smap", nsi: psi, started: true},
		{name: "proxy, unknown primary", reqSmap: unknown, nsi: psi, started: true, want: true},
		{name: "proxy, known primary", reqSmap: known, nsi: psi, started: true, auth: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			p.startup.cluster.Store(0)
			if test.started {
				p.startup.cluster.Store(mono.NanoTime())
			}
			c := &clupost{
				p: p, smap: smap, nsi: test.nsi, config: &cmn.Config{},
			}
			c.config.Auth.IntraCluster = &cmn.IntraClusterConf{RequestAuth: test.auth}
			c.regReq.Smap = test.reqSmap
			got := c.rejoinSmap()
			tassert.Errorf(t, (got != nil) == test.want, "rejoin Smap: expected map=%t, got %v", test.want, got)
		})
	}
}

//
// join retries
//

func TestRetryJoin(t *testing.T) {
	var (
		req  = httptest.NewRequest(http.MethodPost, "/", http.NoBody)
		errs = map[string]error{
			"unres": newErrJoinUnresolved(req, errors.New("unresolved")),
			"rej":   newErrJoinRejected(req, errors.New("rejected")),
			"fail":  errors.New("unreachable"),
		}
		unres = []string{"unres", "unres", "unres", "unres"} // joinRounds
	)
	// attempts are instant: only the cases with a non-zero age ever reach the timeout
	const tout = time.Second
	for _, tc := range []struct {
		name   string
		urls   []string
		script map[string][]string // per candidate; the last step repeats; "ok" succeeds
		age    time.Duration       // time already spent before the first attempt
		calls  int
		want   string // kind of the returned result; "" for none
	}{
		{"succeeds at once", []string{"a"}, map[string][]string{"a": {"ok"}}, 0, 1, "ok"},
		{"rejection stops at once", []string{"a"}, map[string][]string{"a": {"fail", "rej"}}, 0, 2, "rej"},
		{"other failures stop after fixed rounds", []string{"a"}, map[string][]string{"a": {"fail"}}, 0, joinRounds, "fail"},
		{"fixed rounds try every candidate", []string{"a", "b"}, map[string][]string{"a": {"fail"}, "b": {"fail"}}, 0, 2 * joinRounds, "fail"},
		{"no candidates", nil, nil, 0, 0, ""},
		{
			"unresolved retries until success", []string{"a"},
			map[string][]string{"a": append(slices.Clone(unres), "unres", "unres", "ok")}, 0, joinRounds + 3, "ok",
		},
		{"unresolved after timeout gets fixed rounds only", []string{"a"}, map[string][]string{"a": {"unres"}}, time.Hour, joinRounds, "unres"},
		{
			"retries stop once failures change", []string{"a"},
			map[string][]string{"a": append(slices.Clone(unres), "fail")}, 0, joinRounds + 1, "fail",
		},
		{
			"unresolved from any candidate extends the round", []string{"a", "b"},
			map[string][]string{"a": {"fail"}, "b": append(slices.Clone(unres), "ok")}, 0, 2 * (joinRounds + 1), "ok",
		},
	} {
		var (
			calls   = map[string]int{}
			total   int
			started = mono.NanoTime() - int64(tc.age)
		)
		try := func(url string) *callResult {
			steps := tc.script[url]
			kind := steps[min(calls[url], len(steps)-1)]
			calls[url]++
			total++
			res := allocCR()
			res.err = errs[kind] // nil for "ok"
			return res
		}
		res := retryJoin(tc.urls, started, tout, 0 /*sleep*/, try)

		got := ""
		if res != nil {
			got = "ok"
			for kind, err := range errs {
				if res.err == err {
					got = kind
				}
			}
			freeCR(res)
		}
		tassert.Errorf(t, got == tc.want, "%s: got result %q, expected %q", tc.name, got, tc.want)
		tassert.Errorf(t, total == tc.calls, "%s: got %d calls, expected %d", tc.name, total, tc.calls)
	}
}

//
// placement weights
//

const (
	plT1 = "t1234567"
	plT2 = "t7654321"
)

func placementTestSmap() *smapX {
	psi := &meta.Snode{}
	psi.Init("p1234567", apc.Proxy, nil)
	m := newSmap()
	m.Primary, m.UUID, m.Version = psi, cos.GenUUID(), 42
	m.Pmap[psi.ID()] = psi
	for _, id := range []string{plT1, plT2} {
		si := &meta.Snode{}
		si.Init(id, apc.Target, nil)
		m.Tmap[id] = si
	}
	return m
}

func plTestProxy() *proxy {
	p := &proxy{}
	p.iniPrimaryState()
	p.owner.config = &configOwner{}
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	p.owner.bmd.put(newBucketMD())
	p.si = &meta.Snode{}
	p.si.Init("p1234567", apc.Proxy, nil)
	return p
}

func plSetVersions(p *proxy, versions map[string]string) {
	p.iniPrimaryState()
	for sid, ver := range versions {
		p.prim.reg.softVers.Load().Store(sid, &nodeReport{ver: ver})
	}
}

// BMD with a single bucket; uniform: with placement override
func placementTestBMD(uniform bool) *bucketMD {
	bmd := newBucketMD()
	props := &cmn.Bprops{}
	if uniform {
		props.Placement = &cmn.PlacementConf{Weighting: cmn.WeightingUniform}
	}
	bmd.Add(meta.NewBck("bpl", apc.AIS, cmn.NsGlobal, props))
	return bmd
}

func TestPlacementWeightsPre(t *testing.T) {
	config := cmn.GCO.BeginUpdate()
	saved := config.Rebalance.Enabled
	cmn.GCO.CommitUpdate(config)
	t.Cleanup(func() {
		config := cmn.GCO.BeginUpdate()
		config.Rebalance.Enabled = saved
		cmn.GCO.CommitUpdate(config)
	})

	weighted := func(w1, w2 int64) func(*smapX, *apc.ActValPlacementWeights) {
		return func(m *smapX, _ *apc.ActValPlacementWeights) {
			m.Tmap[plT1].SetPlacementWeight(w1)
			m.Tmap[plT2].SetPlacementWeight(w2)
		}
	}
	for _, test := range []struct {
		name                                 string
		w1, w2                               int64
		prepare                              func(*smapX, *apc.ActValPlacementWeights)
		wantErr, noChange, skipReb, disabled bool
		override                             bool
		status                               int
	}{
		{name: "set", w1: 1, w2: 3},
		{name: "clear", prepare: weighted(1, 3)},
		{name: "clear-with-override", prepare: weighted(1, 3), override: true, wantErr: true, status: http.StatusConflict},
		{name: "set-with-override", w1: 1, w2: 3, override: true},
		{name: "same", w1: 1, w2: 3, prepare: weighted(1, 3), noChange: true},
		{name: "proportional", w1: 2, w2: 6, prepare: weighted(1, 3), skipReb: true},
		{name: "inactive", w1: 1, w2: 3, skipReb: true, prepare: func(m *smapX, _ *apc.ActValPlacementWeights) { m.Tmap[plT1].Flags = meta.SnodeMaint }},
		{name: "stale", w1: 1, w2: 3, wantErr: true, status: http.StatusConflict, prepare: func(_ *smapX, v *apc.ActValPlacementWeights) { v.Version-- }},
		{name: "missing-target", w1: 1, w2: 3, wantErr: true, status: http.StatusBadRequest, prepare: func(_ *smapX, v *apc.ActValPlacementWeights) { delete(v.Weights, plT2) }},
		{name: "rebalance-disabled", w1: 1, w2: 3, disabled: true, wantErr: true, status: http.StatusServiceUnavailable},
		{name: "single-target", w1: 1, wantErr: true, status: http.StatusBadRequest, prepare: func(m *smapX, v *apc.ActValPlacementWeights) {
			delete(m.Tmap, plT2)
			delete(v.Weights, plT2)
		}},
		{name: "single-target-clear", skipReb: true, prepare: func(m *smapX, v *apc.ActValPlacementWeights) {
			m.Tmap[plT1].SetPlacementWeight(5) // weighted cluster shrunk to one target
			delete(m.Tmap, plT2)
			delete(v.Weights, plT2)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := cmn.GCO.BeginUpdate()
			config.Rebalance.Enabled = !test.disabled
			cmn.GCO.CommitUpdate(config)
			m := placementTestSmap()
			value := &apc.ActValPlacementWeights{UUID: m.UUID, Version: m.Version,
				Weights: map[string]int64{plT1: test.w1, plT2: test.w2}}
			if test.prepare != nil {
				test.prepare(m, value)
			}
			original := m.Tmap[plT1].PlacementWeight()
			p := &proxy{prim: &primary{}}
			plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: cmn.VersionAIStore})
			p.si, p.owner.rmd = m.Primary, &rmdOwner{}
			p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
			p.owner.bmd.put(placementTestBMD(test.override))
			p.startup.cluster.Store(1)
			ctx := &smapModifier{pre: p._placementWeightsPre, smap: m,
				msg: &apc.ActMsg{Action: apc.ActSetPlacementWeights, Value: value}}
			clone := m.clone()
			err := ctx.pre(ctx, clone)
			switch {
			case test.noChange:
				if !errors.Is(err, errSmapNoChange) {
					t.Fatalf("expected no-op, got %v", err)
				}
			case (err != nil) != test.wantErr || (test.wantErr && ctx.status != test.status):
				t.Fatalf("error=%v status=%d", err, ctx.status)
			}
			if m.Version != 42 || m.Tmap[plT1].PlacementWeight() != original {
				t.Fatal("original Smap modified")
			}
			if err == nil {
				if clone.Version != 43 || ctx.skipReb != test.skipReb {
					t.Fatalf("version=%d skipReb=%t", clone.Version, ctx.skipReb)
				}
				if got := mustRebalance(ctx, clone); got == test.skipReb {
					t.Fatalf("mustRebalance=%t", got)
				}
			}
		})
	}
}

func TestPlacementWeightPutNode(t *testing.T) {
	const (
		t3     = "t1111111"
		w1, w2 = 100 << 30, 300 << 30
	)
	newTarget := func() *meta.Snode {
		si := &meta.Snode{}
		si.Init(t3, apc.Target, nil)
		si.SetPlacementWeight(12345) // stale
		return si
	}

	// not weighted: none
	m := placementTestSmap()
	clone := m.clone()
	clone.putNode(newTarget(), 0)
	if clone.IsWeighted() {
		t.Fatal(clone.StrPlacementWeights())
	}

	// weighted: putNode leaves a new target unweighted; the caller assigns the mean of active targets
	m.Tmap[plT1].SetPlacementWeight(w1)
	m.Tmap[plT2].SetPlacementWeight(w2)
	clone = m.clone()
	nsi := newTarget()
	w, err := (&clupost{p: plTestProxy(), nsi: nsi}).placementWeight(clone)
	if err != nil || w != (w1+w2)/2 {
		t.Fatalf("expected %d, got %d (%v)", (w1+w2)/2, w, err)
	}
	clone.putNode(nsi, 0)
	if clone.Tmap[t3].PlacementWeight() != 0 {
		t.Fatalf("stale weight retained: %d", clone.Tmap[t3].PlacementWeight())
	}
	nsi.SetPlacementWeight(w)

	// re-registration: retains
	nsi = clone.Tmap[t3].Clone()
	nsi.Placement, nsi.PubNet.Hostname = nil, "new-host"
	again := clone.clone()
	again.putNode(nsi, 0)
	if again.Tmap[t3].PlacementWeight() != (w1+w2)/2 || clone.Tmap[t3].PubNet.Hostname == "new-host" {
		t.Fatal("re-registration lost weight or modified the original")
	}

	// startup: restores
	boot := placementTestSmap()
	boot.UUID = m.UUID
	boot = boot.mergeNodeProps(m)
	if boot.Tmap[plT1].PlacementWeight() != w1 {
		t.Fatal("startup lost weight")
	}

	// maintenance: excluded from the mean
	m.Tmap[plT2].Flags = meta.SnodeMaint
	if w, err := (&clupost{p: plTestProxy(), nsi: newTarget()}).placementWeight(m.clone()); err != nil || w != w1 {
		t.Fatalf("expected %d, got %d (%v)", w1, w, err)
	}
}

func TestMustRebalanceJoin(t *testing.T) {
	const maint = meta.SnodeMaint
	for _, test := range []struct {
		name                string
		oldFlags, peerFlags cos.BitFlags
		flags               cos.BitFlags
		newID, restarted    bool
		interrupted         bool
		oldKey, key         byte // non-zero: verifying key (incarnation)
		oldWeight, weight   int64
		want                bool
	}{
		{name: "first active target", newID: true, oldFlags: maint, peerFlags: maint},
		{name: "new active target", newID: true, want: true},
		{name: "new inactive target", newID: true, flags: maint},
		{name: "reactivated", oldFlags: maint, want: true},
		{name: "deactivated", flags: maint, want: true},
		{name: "last active deactivated", flags: maint, peerFlags: maint, restarted: true},
		{name: "same active unweighted"},
		{name: "same active weighted", oldWeight: 3, weight: 3},
		{name: "only active restarted", peerFlags: maint, restarted: true, want: true},
		{name: "inactive interrupted with active peer", oldFlags: maint, flags: maint, interrupted: true, want: true},
		{name: "inactive interrupted without active peer", oldFlags: maint, flags: maint, peerFlags: maint, interrupted: true},
		{name: "assigned missing weight", weight: 1, want: true},
		{name: "assigned missing weight with no active peers", weight: 1, peerFlags: maint},
		{name: "restarted new incarnation", restarted: true, oldKey: 1, key: 2, want: true},
		{name: "restarted retried join", restarted: true, oldKey: 2, key: 2},
		{name: "interrupted retried join", interrupted: true, oldKey: 2, key: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			smap := placementTestSmap()
			old, peer := smap.GetTarget(plT1), smap.GetTarget(plT2)
			old.Flags, peer.Flags = test.oldFlags, test.peerFlags
			old.SetPlacementWeight(test.oldWeight)
			if test.weight > 0 {
				peer.SetPlacementWeight(1)
			}
			id := old.ID()
			if test.newID {
				id = "t1111111"
			}
			ctx := &smapModifier{
				nsi: newSnode(id, apc.Target), flags: test.flags,
				restarted: test.restarted, interrupted: test.interrupted,
			}
			if test.oldKey != 0 {
				old.VerifyingKey = bytes.Repeat([]byte{test.oldKey}, cos.NodeSigningPublicKeySize)
			}
			if test.key != 0 {
				ctx.nsi.VerifyingKey = bytes.Repeat([]byte{test.key}, cos.NodeSigningPublicKeySize)
			}
			if got := mustRebalanceJoin(ctx, smap, test.weight); got != test.want {
				t.Fatalf("mustRebalanceJoin = %t, want %t", got, test.want)
			}
		})
	}
}

func TestPlacementVersionCheck(t *testing.T) {
	m := placementTestSmap()
	p := plTestProxy()
	p.si = m.Primary

	if err := p.checkMembersVer(m, apc.ActSetPlacementWeights, "", meta.SnodeMaintDecomm); err == nil || !cmn.IsErrBusy(err) {
		t.Fatalf("expected busy (unknown versions), got %v", err)
	}
	plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: cmn.VersionAIStore, "t-gone": "5.0"})
	if err := p.checkMembersVer(m, apc.ActSetPlacementWeights, "", meta.SnodeMaintDecomm); err != nil {
		t.Fatal(err)
	}
	p.prim.reg.softVers.Load().Store(plT2, &nodeReport{ver: "5.0"})
	if err := p.checkMembersVer(m, apc.ActSetPlacementWeights, "", meta.SnodeMaintDecomm); err == nil || cmn.IsErrBusy(err) || !strings.Contains(err.Error(), plT2) {
		t.Fatalf("expected version mismatch for %s, got %v", plT2, err)
	}
	// maintenance: version-checked on rejoin
	maint := m.clone()
	maint.Tmap[plT2].Flags = meta.SnodeMaint
	p.prim.reg.softVers.Load().Delete(plT2)
	if err := p.checkMembersVer(maint, "all members", "", 0); !cmn.IsErrBusy(err) {
		t.Fatalf("expected unknown maintenance node, got %v", err)
	}
	if err := p.checkMembersVer(maint, apc.ActSetPlacementWeights, "", meta.SnodeMaintDecomm); err != nil {
		t.Fatalf("maintenance target must not block: %v", err)
	}

	weighted := m.clone()
	weighted.Tmap[plT1].SetPlacementWeight(1)
	weighted.Tmap[plT2].SetPlacementWeight(3)
	var (
		plain    = placementTestBMD(false)
		override = placementTestBMD(true)
		nsi      = &meta.Snode{}
	)
	nsi.Init("t-new", apc.Target, nil)
	newSmapOwner(cmn.GCO.Get(), false).put(weighted)
	newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache).put(override)
	for _, test := range []struct {
		smap *smapX
		bmd  *bucketMD
		ver  string
		ok   bool
	}{
		{m, plain, "5.1", true},
		{weighted, plain, "5.2", true},
		{weighted, plain, "6.0", true},
		{weighted, plain, "5.1", false},
		{weighted, plain, "", false},
		{m, override, "5.2.rc1", true},
		{m, override, "5.1", false},
		{m, plain, "4.9", false},
		{m, plain, "", false},
	} {
		c := &clupost{p: p, nsi: nsi, nversStr: test.ver}
		err := c.checkJoinVer(test.smap, test.bmd)
		if (err == nil) != test.ok {
			t.Fatalf("join %q (weighted=%t, bmd=%v): expected ok=%t, got %v",
				test.ver, test.smap.IsWeighted(), test.bmd, test.ok, err)
		}
	}
}

func TestSoftVersionFirstReport(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	si := m.Tmap[plT1]
	versions := p.prim.reg.softVers.Load()

	// a join wins between the miss and insertion
	p.noteNodeVersion(si, cmn.VersionAIStore, cos.Version{})
	for _, ver := range []string{"5.2", "invalid"} {
		if noteFirstKaliveVer(versions, si, ver) || p.prim.nodeVer(si) != cmn.VersionAIStore {
			t.Fatalf("late %q report replaced or deleted a newer observation", ver)
		}
	}

	// a delayed first report belongs to the previous term
	versions.Delete(si.ID())
	p.iniPrimaryState()
	p.noteNodeVersion(si, cmn.VersionAIStore, cos.Version{})
	noteFirstKaliveVer(versions, si, "5.2")
	if got := p.prim.nodeVer(si); got != cmn.VersionAIStore {
		t.Fatalf("previous term changed the current report to %q", got)
	}
}

func TestSoftVersionVote(t *testing.T) {
	m := placementTestSmap()
	next := newSnode("p9999999", apc.Proxy)
	m.addProxy(next)
	cfg := cmn.GCO.Clone()
	cfg.ConfigDir = t.TempDir()
	h := &htrun{}
	h.si = m.Tmap[plT1]
	h.owner.smap = newSmapOwner(cfg, false)
	h.keepalive = &talive{keepalive: keepalive{hb: newHB(time.Second)}}

	// either side may have missed publication, independently of the Smap revision
	for _, delta := range []int64{-1, 0, 1} {
		for _, localHigher := range []bool{true, false} {
			local, candidate := m.clone(), m.clone()
			candidate.Version += delta
			want := ""
			if localHigher {
				local.SoftVersion, want = cmn.Ver5_3, cmn.Ver5_3
			} else {
				candidate.SoftVersion = cmn.Ver5_3
			}
			h.owner.smap.put(local)
			msg := VoteMessage{Record: VoteRecord{Smap: candidate, Candidate: next.ID(), Primary: m.Primary.ID()}}
			r := httptest.NewRequest(http.MethodGet, apc.URLPathVoteProxy.S, bytes.NewReader(cos.MustMarshal(msg)))
			w := httptest.NewRecorder()
			h.httpgetvote(w, r, local)
			if w.Code != http.StatusOK || w.Body.String() != VoteYes || w.Header().Get(apc.HdrClusterSoftVersion) != want {
				t.Fatalf("delta %d, local higher %t: got %d %q %v", delta, localHigher, w.Code, w.Body.String(), w.Header())
			}
			got := h.owner.smap.get()
			if got.Version != max(local.Version, candidate.Version) || (localHigher && got.SoftVersion != cmn.Ver5_3) {
				t.Fatalf("lost membership or published level: %s", got.StringEx())
			}
		}
	}
	stale := m.clone()
	stale.GetProxy(next.ID()).ControlNet.Hostname = "changed"
	if err := h.syncVoteSmap(stale, next.ID()); err == nil {
		t.Fatal("accepted a different candidate at an older revision")
	}

	// a minority can report Smap.SoftVersion without overruling the majority
	p := plTestProxy()
	p.si = next
	votes := sliceResults{
		{si: m.Tmap[plT1], bytes: []byte(VoteYes)},
		{si: m.Tmap[plT2], bytes: []byte(VoteYes)},
		{si: newSnode("t9999999", apc.Target), bytes: []byte(VoteNo), header: make(http.Header)},
	}
	vr := &VoteRecord{Smap: m}
	for _, level := range []string{"bad", "999.0", cmn.Ver5_3} {
		votes[2].header.Set(apc.HdrClusterSoftVersion, level)
		if won, _ := vr.tallyVotes(votes); !won || (vr.Smap.SoftVersion != "") != (level == cmn.Ver5_3) {
			t.Fatalf("unexpected vote result for %q: %t, %q", level, won, vr.Smap.SoftVersion)
		}
	}
	winner := m.clone()
	ctx := &smapModifier{voteUUID: vr.Smap.UUID, voteVer: vr.Smap.SoftVersion}
	if err := p._becomePre(ctx, winner); err != nil || winner.SoftVersion != cmn.Ver5_3 || m.SoftVersion != "" {
		t.Fatalf("failed to recover the level on promotion: %v", err)
	}
}

func TestVoteResult(t *testing.T) {
	m := placementTestSmap()
	p := plTestProxy()
	p.si = newSnode("p9999999", apc.Proxy)
	m.addProxy(p.si)
	vr := &VoteRecord{Candidate: p.SID(), Primary: m.Primary.ID(), Smap: m.clone()}

	plain := p.voteResultReq(vr)
	if len(plain.Header) != 0 || bytes.Contains(plain.Body, []byte(`"smap"`)) {
		t.Fatalf("unexpected unpublished result: %s, %v", plain.Body, plain.Header)
	}
	vr.Smap.SoftVersion = cmn.Ver5_3
	req := p.voteResultReq(vr)
	if bytes.Contains(req.Body, []byte(`"smap"`)) || req.Header.Get(apc.HdrClusterUUID) != m.UUID ||
		req.Header.Get(apc.HdrClusterSoftVersion) != cmn.Ver5_3 {
		t.Fatalf("unexpected published result: %s, %v", req.Body, req.Header)
	}
	if !bytes.Contains(cos.MustMarshal(VoteMessage{Record: *vr}), []byte(`"smap"`)) {
		t.Fatal("phase 1 lost the Smap")
	}

	// old and new senders must both confirm the election, even without a usable version
	legacy := plain
	legacy.Body = cos.MustMarshal(VoteResultMessage{Result: VoteResult(*vr)})
	foreign, invalid := req, req
	foreign.Header, invalid.Header = req.Header.Clone(), req.Header.Clone()
	foreign.Header.Set(apc.HdrClusterUUID, cos.GenUUID())
	invalid.Header.Set(apc.HdrClusterSoftVersion, "invalid")
	for _, tc := range []struct {
		req  cmn.HreqArgs
		want string
	}{
		{plain, ""}, {req, cmn.Ver5_3}, {legacy, cmn.Ver5_3}, {foreign, ""}, {invalid, ""},
	} {
		cfg := cmn.GCO.Clone()
		cfg.ConfigDir = t.TempDir()
		h := &htrun{}
		h.si = m.Tmap[plT1]
		h.owner.smap = newSmapOwner(cfg, false)
		h.owner.smap.put(m.clone())
		r, err := tc.req.Req()
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		h.httpsetprimary(w, r)
		got := h.owner.smap.get()
		if w.Code != http.StatusOK || got.Primary.ID() != vr.Candidate || got.GetProxy(vr.Primary) != nil || got.SoftVersion != tc.want {
			t.Fatalf("result %s, %v: got %d, %s, version %q", tc.req.Body, tc.req.Header, w.Code, got, got.SoftVersion)
		}
	}
}

func TestSoftVersionVotePreference(t *testing.T) {
	m := placementTestSmap()
	a, b := newSnode("p1111111", apc.Proxy), newSnode("p2222222", apc.Proxy)
	a.IDDigest, b.IDDigest = 2, 1
	m.addProxy(a)
	m.addProxy(b)
	cfg := cmn.GCO.Clone()
	cfg.ConfigDir = t.TempDir()
	h := &htrun{}
	h.si = m.Tmap[plT1]
	h.owner.smap = newSmapOwner(cfg, false)
	h.owner.smap.put(m)
	hb := newHB(time.Minute)
	h.keepalive = &talive{keepalive: keepalive{hb: hb}}

	// same revision: local HRW selects a, the published versions prefer b
	peer := m.clone()
	peer.SoftVersion, peer.Primary.SoftVersion = cmn.Ver5_3, "5.4"
	peer.GetProxy(a.ID()).SoftVersion, peer.GetProxy(b.ID()).SoftVersion = "5.3", "5.4"
	pid := m.Primary.ID()
	if got, err := m.HrwProxy(pid); err != nil || got != a {
		t.Fatalf("expected %s, got %v, %v", a, got, err)
	}
	if err := h.syncVoteSmap(peer, b.ID()); err != nil {
		t.Fatal(err)
	}
	got := h.owner.smap.get()
	if got.Version != m.Version+1 || got.SoftVersion != cmn.Ver5_3 || m.SoftVersion != "" || b.SoftVersion != "" {
		t.Fatal("failed to recover the published versions on a new revision")
	}
	if yes, err := h.voteOnProxy(b.ID(), pid); err != nil || !yes {
		t.Fatalf("missed preferred proxy: %v", err)
	}
	if yes, err := h.voteOnProxy(a.ID(), pid); err != nil || yes {
		t.Fatalf("voted for both proxies: %v", err)
	}
	hb.HeardFrom(pid, 0)
	if yes, err := h.voteOnProxy(b.ID(), pid); err != nil || yes {
		t.Fatalf("voted despite a live primary: %v", err)
	}

	// the same ID and endpoints can belong to a restarted proxy
	restarted := m.clone()
	restarted.GetProxy(b.ID()).VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
	h.owner.smap.put(restarted)
	if err := h.syncVoteSmap(peer, b.ID()); err != nil || h.owner.smap.get().GetProxy(b.ID()).SoftVersion != "" {
		t.Fatalf("reused a previous incarnation's version: %v", err)
	}
}

func TestSoftVersionElectionRecovery(t *testing.T) {
	local := placementTestSmap()
	peer := local.clone()
	peer.SoftVersion = cmn.Ver5_3
	for _, delta := range []int64{-1, 0, 1} {
		peer.Version = local.Version + delta
		got := recoverVoteSmap(local, peer, local)
		if got.Version != local.Version+1 || got.SoftVersion != cmn.Ver5_3 || local.SoftVersion != "" || peer.Version != local.Version+delta {
			t.Fatalf("delta %d: %s", delta, got.StringEx())
		}
	}
	peer.UUID = cos.GenUUID()
	if recoverVoteSmap(local, peer, local) != local {
		t.Fatal("recovered another cluster's Smap")
	}
	peer.UUID = local.UUID
	local.delTarget(plT2)
	local.Version++
	got := recoverVoteSmap(local, nil, peer)
	if got.GetTarget(plT2) != nil || got.Version != local.Version+1 || got.SoftVersion != cmn.Ver5_3 {
		t.Fatal("lost local membership or the level learned from votes")
	}
}

func TestStartupCluUUID(t *testing.T) {
	p, m := plTestProxy(), newSmap()
	m.Primary = p.si
	m.addProxy(p.si)
	peer := newSnode("proxy02", apc.Proxy)
	m.addProxy(peer)
	p.prim.reg.pool = nodeRegPool{{SI: peer}}
	before := cluMeta{Smap: m}
	after := before
	if !p.regpoolSmap(&before, &after, false) || after.Smap == m || after.Smap.UUID != "" {
		t.Fatal("expected a private Smap awaiting cluster creation")
	}
	if err := after.Smap.initCluUUID(); err == nil || after.Smap.UUID != "" || after.Smap.CreationTime != "" {
		t.Fatalf("created a cluster with proxies only: %s", after.Smap.StringEx())
	}

	after.Smap.addTarget(newSnode("target01", apc.Target))
	tassert.CheckFatal(t, after.Smap.initCluUUID())
	if !cos.IsValidUUID(after.Smap.UUID) || after.Smap.CreationTime == "" {
		t.Fatalf("missing cluster identity: %s", after.Smap.StringEx())
	}

	// an existing cluster can restart before its targets return
	m.UUID, m.CreationTime = after.Smap.UUID, after.Smap.CreationTime
	after = before
	if p.regpoolSmap(&before, &after, false) || after.Smap.UUID != m.UUID {
		t.Fatal("expected to keep the existing cluster UUID")
	}
}

func TestSoftVersionStartupAdmission(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	cfg := cmn.GCO.Clone()
	cfg.ConfigDir = t.TempDir()
	p.owner.smap = newSmapOwner(cfg, false)
	p.owner.smap.put(m)
	p.owner.bmd = newBMDOwnerPrx(cfg, &p.pagecache)
	old := placementTestBMD(false)
	old.UUID, old.Version = m.UUID, 10
	p.owner.bmd.put(old)
	c := &clupost{p: p, nsi: m.Tmap[plT1], nversStr: "5.2"}
	if err := c.checkJoinVer(m, old); err != nil {
		t.Fatal(err)
	}
	plSetVersions(p, map[string]string{plT1: "5.2", plT2: cmn.VersionAIStore})

	// t2 supplies a newer BMD after t1 has joined
	bmd := newBucketMD()
	bmd.UUID, bmd.Version = m.UUID, old.Version+1
	props := &cmn.Bprops{}
	props.RateLimit.Backend.OnDemand = true
	bmd.Add(meta.NewBck("bpl", apc.AIS, cmn.NsGlobal, props))
	p.prim.reg.pool = nodeRegPool{{SI: c.nsi}, {SI: m.Tmap[plT2], BMD: bmd}}
	before, after := cluMeta{Smap: m, BMD: old}, cluMeta{}
	p.owner.smap.mu.Lock()
	defer p.owner.smap.mu.Unlock()
	got, newClu := p.regpoolMaxVer(&before, &after, m, false)
	if newClu || after.BMD != bmd || got.GetNode(plT1) != nil || got.GetNode(plT2) == nil || got.Version <= m.Version || m.GetNode(plT1) == nil {
		t.Fatal("first metasync must exclude the incompatible join without modifying the original Smap")
	}

	// discovery can also raise the requirement via cluster config
	p.owner.bmd.put(old)
	p.owner.config.diskRLOnDemand.Store(true)
	if got, _ := p.startupWeights(m); got.GetNode(plT1) != nil || got.GetNode(plT2) == nil {
		t.Fatal("missed recovered on-demand RL config before final metasync")
	}
}

func TestSoftVersionHousekeeping(t *testing.T) {
	const startup = time.Minute
	config := cmn.GCO.BeginUpdate()
	saved := config.Timeout.Startup
	config.Timeout.Startup = cos.Duration(startup)
	cmn.GCO.CommitUpdate(config)
	t.Cleanup(func() {
		config := cmn.GCO.BeginUpdate()
		config.Timeout.Startup = saved
		cmn.GCO.CommitUpdate(config)
	})

	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	p.owner.smap.put(m)
	p.owner.rmd = &rmdOwner{}
	now := mono.NanoTime()
	h := &softVersionHK{p: p, retry: startup}
	check := func(want time.Duration) {
		t.Helper()
		if got := h.housekeep(now); got != want {
			t.Fatalf("expected interval %v, got %v", want, got)
		}
	}

	check(startup) // cluster not started
	p.startup.cluster.Store(now)
	now += int64(startup / 2)
	check(startup / 2)
	now += int64(startup / 2)
	p.owner.rmd.starting.Store(true)
	check(startup)
	p.owner.rmd.starting.Store(false)
	check(2 * startup) // unknown versions
	p.owner.smap.mu.Lock()
	check(4 * startup) // busy: no growth
	p.owner.smap.mu.Unlock()
	plSetVersions(p, map[string]string{plT1: "5.3", plT2: "5.2"})
	for _, d := range []time.Duration{4 * startup, 8 * startup, 16 * startup, 32 * startup, time.Hour, time.Hour} {
		check(d) // mixed cluster
	}
	// previous incarnation's report: prune and recheck after the next keepalive, keep the backoff
	stale := m.Tmap[plT2].Clone()
	stale.VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
	p.noteNodeVersion(stale, cmn.VersionAIStore, cos.Version{})
	ka := cmn.GCO.Get().Keepalive
	check(cos.ClampDuration(2*max(ka.Proxy.Interval.D(), ka.Target.Interval.D()), softVerRetryMin, time.Hour))
	check(time.Hour) // unknown

	// a callback already in flight must stop on demotion
	p.si = newSnode("p8765432", apc.Proxy)
	p.prim = nil
	check(hk.UnregInterval)
	p.si = m.Primary
	next := m.clone()
	next.SoftVersion = cmn.Ver5_3
	next.Tmap[plT1].SoftVersion, next.Tmap[plT2].SoftVersion = cmn.VersionAIStore, cmn.VersionAIStore
	p.owner.smap.put(next)
	plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: "5.4"})
	check(time.Hour) // published but still mixed
	p.noteNodeVersion(next.Tmap[plT2], cmn.VersionAIStore, cos.Version{})
	check(hk.UnregInterval)
	if p.prim.reg.softVers.Load() != nil {
		t.Fatal("retained reports after convergence")
	}
}

func TestSoftVersionAdmin(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	m.Tmap[plT2].Flags = meta.SnodeMaint
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	p.owner.smap.put(m)
	plSetVersions(p, map[string]string{plT1: "5.3"})
	r := httptest.NewRequest(http.MethodPut, apc.URLPathClu.S, http.NoBody)
	for _, ver := range []string{"", "5.2"} {
		if ver != "" {
			p.prim.reg.softVers.Load().Store(plT2, &nodeReport{ver: ver})
		}
		got := p.softVersions(m)
		if got.Level != "" || len(got.Nodes) != m.Count() || got.Nodes[p.si.Name()] != cmn.VersionAIStore ||
			got.Nodes[meta.Tname(plT1)] != "5.3" || got.Nodes[meta.Tname(plT2)] != ver {
			t.Fatalf("unexpected observations: %+v", got)
		}
		w := httptest.NewRecorder()
		p.forceSoftVersion(w, r)
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), plT2) || p.owner.smap.get() != m {
			t.Fatalf("maintenance member %q: %d %s", ver, w.Code, w.Body)
		}
	}

	// failed publication prunes stale reports, even when the version did not change
	stale := m.Tmap[plT1].Clone()
	stale.VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
	p.noteNodeVersion(stale, cmn.VersionAIStore, cos.Version{})
	w := httptest.NewRecorder()
	p.forceSoftVersion(w, r)
	if w.Code != http.StatusConflict || p.prim.nodeVer(stale) != "" || p.prim.nodeVer(m.Tmap[plT2]) != "5.2" {
		t.Fatal("expected only the previous incarnation's report to be discarded")
	}

	// published: read the Smap, fall back to observations for unstamped entries
	cur := m.clone()
	cur.SoftVersion = cmn.Ver5_3
	cur.Primary.SoftVersion = cmn.VersionAIStore
	cur.Tmap[plT1].SoftVersion = "5.3.rc2"
	p.owner.smap.put(cur)
	p.metasyncer = &metasyncer{p: p, workCh: make(chan revsReq)}
	for _, failed := range []int32{1, -1, 0} {
		go func() {
			req := <-p.metasyncer.workCh
			if failed >= 0 { // -1: drained on demotion
				req.failedCnt.Store(failed)
			}
			req.wg.Done()
		}()
		w := httptest.NewRecorder()
		p.forceSoftVersion(w, r)
		if want := cos.Ternary(failed == 0, http.StatusOK, http.StatusServiceUnavailable); w.Code != want {
			t.Fatalf("failed %d: got %d, want %d", failed, w.Code, want)
		}
	}
	got := p.softVersions(cur)
	if p.owner.smap.get() != cur || got.Level != cmn.Ver5_3 ||
		got.Nodes[meta.Tname(plT1)] != "5.3.rc2" || got.Nodes[meta.Tname(plT2)] != "5.2" {
		t.Fatalf("published: %+v", got)
	}
}

func TestPublishSoftVersions(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	other := newSnode("p8765432", apc.Proxy)
	m.addProxy(other)
	m.Tmap[plT2].Flags = meta.SnodeMaint
	config := cmn.GCO.Clone()
	config.ConfigDir = t.TempDir()
	owner := newSmapOwner(config, false)
	owner.put(m)
	p.owner.smap = owner
	p.owner.bmd = newBMDOwnerPrx(config, &p.pagecache)
	p.owner.bmd.put(placementTestBMD(false))
	p.owner.rmd = &rmdOwner{}
	rmd := &rebMD{}
	rmd.doneSmapVer.Store(m.Version)
	p.owner.rmd.put(rmd)
	ctx := &smapModifier{pre: p._publishVersions}

	plSetVersions(p, map[string]string{plT1: "5.3", other.ID(): "5.3.rc2"})
	for _, ver := range []string{"", "5.2"} {
		if ver != "" {
			p.prim.reg.softVers.Load().Store(plT2, &nodeReport{ver: ver})
		}
		if err := owner.modify(ctx); err != errSmapNoChange || owner.get() != m {
			t.Fatalf("maintenance member %q: %v", ver, err)
		}
		if bytes.Contains(cos.MustMarshal(m), []byte("soft_version")) {
			t.Fatal("partial publication")
		}
	}

	// an older join admitted before publication must fail at commit
	c := &clupost{p: p, nsi: other, smap: m, nversStr: "5.2"}
	if err := c.checkJoinVer(m, p.owner.bmd.get()); err != nil {
		t.Fatal(err)
	}
	p.prim.reg.softVers.Load().Store(plT2, &nodeReport{ver: "5.3.rc1"})
	p.si = other
	if err := owner.modify(ctx); err != errSmapNoChange || owner.get() != m {
		t.Fatal("published after losing primary role")
	}
	p.si = m.Primary
	if err := owner.modify(ctx); err != nil {
		t.Fatal(err)
	}
	cur := owner.get()
	if cur.Version != m.Version+1 || cur.SoftVersion != cmn.Ver5_3 || cur.Primary.SoftVersion != cmn.VersionAIStore ||
		cur.GetProxy(other.ID()).SoftVersion != "5.3.rc2" || cur.GetTarget(plT1).SoftVersion != "5.3" ||
		cur.GetTarget(plT2).SoftVersion != "5.3.rc1" || m.Primary.SoftVersion != "" {
		t.Fatalf("unexpected Smap: %s", cos.MustMarshal(cur))
	}
	if p.prim.reg.softVers.Load() == nil {
		t.Fatal("cleaned up reports while builds still differ")
	}
	if rmd.doneSmapVer.Load() != cur.Version {
		t.Fatal("version publication invalidated fast rejoin")
	}
	if err := owner.modify(ctx); err != errSmapNoChange || owner.get() != cur {
		t.Fatal("published twice")
	}
	if err := c.recheckJoin(cur); err == nil {
		t.Fatal("stale admission accepted")
	}

	// restart, then elect the other proxy with no observations
	loaded, err := _loadSmap(owner.fpath)
	if err != nil || loaded.SoftVersion != cmn.Ver5_3 || p.startupSelf(loaded).SoftVersion != cmn.VersionAIStore {
		t.Fatalf("lost persisted Smap.SoftVersion: %v", err)
	}
	if loaded.Primary.SoftVersion != cmn.VersionAIStore || loaded.GetTarget(plT2).SoftVersion != "5.3.rc1" {
		t.Fatal("expected ordinary Smap serialization")
	}
	boot, reliable := p.loadSmap()
	if !reliable || boot.SoftVersion != loaded.SoftVersion || boot.Primary.SoftVersion != cmn.VersionAIStore ||
		boot.GetProxy(p.SID()).SoftVersion != cmn.VersionAIStore || boot.GetProxy(other.ID()).SoftVersion != "5.3.rc2" ||
		boot.GetTarget(plT2).SoftVersion != "5.3.rc1" {
		t.Fatal("lost published versions on restart")
	}
	payload := msPayload{revsSmapTag: cur.marshal()}
	wire, _, err := p.extractSmap(payload, "test", true)
	if err != nil || wire.SoftVersion != loaded.SoftVersion || wire.Primary.SoftVersion != cmn.VersionAIStore ||
		wire.GetProxy(other.ID()).SoftVersion != "5.3.rc2" || wire.GetTarget(plT2).SoftVersion != "5.3.rc1" {
		t.Fatalf("lost node versions in metasync: %v", err)
	}
	p.iniPrimaryState()
	recovered := m.clone()
	p.mergeSoftVersions(recovered, loaded)
	if recovered.SoftVersion != loaded.SoftVersion || recovered.Primary.SoftVersion == "" || recovered.GetTarget(plT2).SoftVersion != "" {
		t.Fatal("expected the persisted level but no target reports")
	}
	next := loaded.clone()
	p.si = next.GetProxy(other.ID())
	p.si.SoftVersion = "" // elected before reporting to the previous primary
	if err := p._becomePre(&smapModifier{smap: loaded}, next); err != nil {
		t.Fatal(err)
	}
	if next.SoftVersion != cmn.Ver5_3 || next.Primary.SoftVersion != cmn.VersionAIStore {
		t.Fatal("lost Smap.SoftVersion on election")
	}
	if err := c.checkJoinVer(next, p.owner.bmd.get()); err == nil {
		t.Fatal("new primary admitted 5.2 before first keepalive")
	}
	c.nsi = newSnode("t3333333", apc.Target)
	c.nsi.SoftVersion, c.nversStr = "6.0", "5.3.rc2"
	c.putNode(next)
	if next.GetTarget(c.nsi.ID()).SoftVersion != c.nversStr {
		t.Fatal("did not stamp the admitted version")
	}
	c.nsi = c.nsi.Clone()
	mixed := m.clone()
	c.putNode(mixed)
	if mixed.GetTarget(c.nsi.ID()).SoftVersion != "" {
		t.Fatal("forwarded a node-supplied version during upgrade")
	}
}

func TestSoftVersionCleanup(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	p.owner.rmd = &rmdOwner{}
	p.owner.rmd.put(&rebMD{})
	m.Tmap[plT2].Flags = meta.SnodeMaint
	plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: cmn.VersionAIStore})
	reports := p.prim.reg.softVers.Load()
	ctx := &smapModifier{smap: m}
	cur := m.clone()
	if err := p._publishVersions(ctx, cur); err != nil || p.prim.reg.softVers.Load() == nil {
		t.Fatalf("expected to track until commit: %v", err)
	}
	p.owner.smap.put(cur)
	ctx.post(ctx, cur)
	if p.prim.reg.softVers.Load() != nil {
		t.Fatal("retained reports after publication")
	}
	if _, ok := reports.Load(plT1); ok {
		t.Fatal("detached reports not cleared")
	}
	if err := p.checkMembersVer(cur, "exact", "", 0); err != nil {
		t.Fatal(err)
	}
	si := cur.Tmap[plT1]
	r := &http.Request{Header: http.Header{apc.HdrNodeVersion: []string{cmn.VersionAIStore}}}
	if !p.fastKaliveVer(r, si, cur) {
		t.Fatal("expected same-version fast keepalive")
	}
	r.Header.Set(apc.HdrNodeVersion, "5.4")
	if p.fastKaliveVer(r, si, cur) {
		t.Fatal("changed version bypassed admission")
	}
	c := &clupost{p: p, smap: cur, nsi: si, nversStr: "5.2"}
	c.noteRejectedVer()
	c.nversStr = cmn.VersionAIStore
	c.noteVersion()
	if p.prim.reg.softVers.Load() != nil {
		t.Fatal("restarted tracking without an admitted mixed join")
	}
	c.nversStr = "5.4"
	c.nversParsed, _ = cos.ParseVersion(c.nversStr)
	c.noteVersion()
	if p.prim.nodeVer(si) != "5.4" || p.checkMembersVer(cur, "exact", "", 0) == nil {
		t.Fatal("missed a later mixed join")
	}
	p.iniPrimaryState()
	p.noteNodeVersion(si, cmn.VersionAIStore, cos.Version{})
	if p.cleanupSoftVers(cur) {
		t.Fatal("trusted a previous term's maintenance report")
	}
	p.noteNodeVersion(cur.Tmap[plT2], cmn.VersionAIStore, cos.Version{})
	if !p.cleanupSoftVers(cur) {
		t.Fatal("expected cleanup after fresh reports")
	}
}

func TestSoftVersionStartupRecovery(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	p.owner.bmd.put(newBucketMD())
	older := m.clone()
	older.SoftVersion = cmn.Ver5_3
	m.Version++
	owner := newSmapOwner(cmn.GCO.Get(), false)
	owner.put(older)
	if err := owner.synchronize(p.si, m, nil, p.htrun.smapUpdatedCB); err == nil || owner.get() != older {
		t.Fatal("accepted a newer revision with a lower cluster level")
	}
	for _, level := range []string{"5.2", "999.0", "invalid"} {
		bad := m.clone()
		bad.SoftVersion = level
		if err := bad.validate(); err == nil {
			t.Fatalf("accepted unsupported level %q", level)
		}
	}
	// keep the higher Smap.SoftVersion when adopting another primary's Smap
	if adopted := keepSoftVersion(m, older); adopted.SoftVersion != older.SoftVersion || adopted.Version != m.Version ||
		m.SoftVersion != "" || keepSoftVersion(m, nil) != m {
		t.Fatal("adoption lost the known level or modified the original")
	}
	other := older.clone()
	other.UUID = cos.GenUUID()
	if keepSoftVersion(m, other) != m {
		t.Fatal("copied another cluster's level")
	}
	for _, winner := range []*smapX{maxStartupSmap(m, older), maxStartupSmap(older, m)} {
		if winner.SoftVersion != older.SoftVersion || winner.Version != m.Version || m.SoftVersion != "" {
			t.Fatal("lost earlier publication or modified the original")
		}
		plSetVersions(p, map[string]string{plT1: "5.2"})
		p.mergeSoftVersions(winner, m)
		if tsi := winner.GetTarget(plT1); tsi == nil || tsi.SoftVersion != "" {
			t.Fatal("must stamp compatible reports only (removal is recheckStartup's)")
		}
		// removal bumps the version (delTarget/delProxy): the result may follow an earlier startup metasync
		rechecked, _ := p.recheckStartup(winner)
		if rechecked.GetTarget(plT1) != nil || rechecked.GetTarget(plT2) == nil || rechecked.Version <= winner.Version {
			t.Fatal("must exclude only the known incompatible join, under a newer Smap version")
		}
	}
}

func TestSoftVersionStartupAdoption(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.svs.init()
	p.si.PubNet.Init("http", "127.0.0.1", "8080")
	p.si.ControlNet, p.si.DataNet = p.si.PubNet, p.si.PubNet
	p.keepalive = &palive{p: p, keepalive: keepalive{hb: newHB(time.Second)}}
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	p.owner.smap.put(m)
	p.owner.rmd = &rmdOwner{}
	p.owner.etl = &etlMDOwnerPrx{}
	p.prim.startingUp = true

	// change-of-mind #3: a registration arrives while confirming the other primary
	var (
		body []byte
		reg  cluMeta
	)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !p.owner.smap.mu.TryLock() {
			t.Error("Smap locked during confirmation")
			w.WriteHeader(http.StatusConflict)
			return
		}
		p.prim.reg.mpl.Lock()
		p.prim.reg.pool = append(p.prim.reg.pool, reg)
		p.prim.reg.mpl.Unlock()
		p.owner.smap.mu.Unlock()
		w.Header().Set(cos.HdrContentType, cos.ContentJSON)
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	tassert.CheckFatal(t, err)
	psi := newSnode("p2222222", apc.Proxy)
	psi.PubNet.Init("http", host, port)
	psi.ControlNet, psi.DataNet = psi.PubNet, psi.PubNet
	recovered := m.clone()
	recovered.Pmap[psi.ID()], recovered.Primary, recovered.Version = psi, psi, 100
	p.prim.reg.pool = nodeRegPool{{SI: m.Tmap[plT1], Smap: recovered}}
	late, reply := recovered.clone(), recovered.clone()
	late.Version, late.SoftVersion = 99, cmn.Ver5_3
	reply.Version = 101
	reg = cluMeta{SI: m.Tmap[plT2], Smap: late}
	body = cos.MustMarshal(&cluMeta{SI: psi, Smap: reply, Flags: cos.ClusterStarted})
	srv.Start()

	check := func(got *smapX) {
		t.Helper()
		if got.Version != reply.Version || got.Primary.ID() != psi.ID() || got.SoftVersion != cmn.Ver5_3 ||
			got.GetProxy(p.SID()).SoftVersion != cmn.VersionAIStore {
			t.Fatalf("lost the late level or changed leadership: %s", cos.MustMarshal(got))
		}
	}
	before, after := cluMeta{Smap: m, BMD: p.owner.bmd.get()}, cluMeta{}
	p.owner.smap.mu.Lock()
	got, newClu := p.regpoolMaxVer(&before, &after, m, false)
	p.owner.smap.mu.Unlock()
	if newClu {
		t.Fatal("expected to recover the existing cluster")
	}
	check(got)

	// change-of-mind #1 and #2: no final startupWeights pass
	p.prim.reg.pool = nodeRegPool{reg}
	check(p.adoptStartupSmap(reply))
	if p.prim.reg.pool != nil || reply.SoftVersion != "" {
		t.Fatal("retained registrations or modified the original Smap")
	}

	// takeover when join bumps push the working Smap past the recovered Smap
	prevCfg := cmn.GCO.Get()
	t.Cleanup(func() { cmn.GCO.Put(prevCfg) })
	var gcfg globalConfig
	tassert.CheckFatal(t, gcfg._loadPlain("../cmn/tests/configs/config.json"))
	cfg := cmn.GCO.Clone()
	cfg.ClusterConfig = gcfg.ClusterConfig
	cfg.SetRole(apc.Proxy)
	cfg.ConfigDir = t.TempDir()
	cfg.LogDir = cfg.ConfigDir
	cmn.GCO.Put(cfg)
	p.owner.config = newConfigOwner(cfg)
	tassert.CheckFatal(t, p.owner.config.persist(&gcfg, nil))

	working := m.clone()
	working.Version = 200
	p.owner.smap.put(working)
	p.prim.reg.pool = nodeRegPool{{SI: m.Tmap[plT1], Smap: recovered}, {SI: m.Tmap[plT2]}}
	before, after = cluMeta{Smap: working, BMD: p.owner.bmd.get()}, cluMeta{}
	p.owner.smap.mu.Lock()
	got, newClu = p.regpoolMaxVer(&before, &after, m, true)
	p.owner.smap.mu.Unlock()
	if newClu || got.Version != 250 || got.Primary.ID() != p.SID() ||
		got.GetNode(plT1) == nil || got.GetNode(plT2) == nil || got.GetProxy(psi.ID()) == nil {
		t.Fatalf("unexpected takeover Smap: %s", got.StringEx())
	}
}

func TestSoftVersionObservations(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	si := m.Tmap[plT1]
	si.SoftVersion = cmn.VersionAIStore
	plSetVersions(p, map[string]string{plT2: cmn.VersionAIStore})
	if err := p._publishVersions(&smapModifier{smap: m}, m.clone()); err != errSmapNoChange {
		t.Fatal("published based on a saved report")
	}
	m.SoftVersion = cmn.Ver5_3
	if err := p.checkMembersVer(m, "minimum", cmn.Ver5_3, 0); err != nil {
		t.Fatal(err)
	}
	if err := p.checkMembersVer(m, "exact", "", 0); !cmn.IsErrBusy(err) {
		t.Fatal("saved report satisfied an exact match")
	}
	si.SoftVersion = "5.1"
	clone := m.clone()
	p.mergeSoftVersions(clone, m)
	if checked, _ := p.recheckStartup(clone); checked.GetTarget(plT1) == nil {
		t.Fatal("removed a member based on its saved version")
	}
	p.noteNodeVersion(si, cmn.VersionAIStore, cos.Version{})
	if err := p.checkMembersVer(m, "exact", "", 0); err != nil {
		t.Fatal(err)
	}
	old := m.clone()
	si.VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
	si.SoftVersion = cmn.VersionAIStore
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	p.owner.smap.put(m)
	if err := p.checkMembersVer(m, "exact", "", 0); !cmn.IsErrBusy(err) {
		t.Fatal("used a previous incarnation's report")
	}
	// lookups through an older snapshot do not drop the report
	if _, ok := p.prim.reg.softVers.Load().Load(si.ID()); !ok {
		t.Fatal("nodeVer deleted a report")
	}
	r := &http.Request{Header: http.Header{apc.HdrNodeVersion: []string{cmn.VersionAIStore}}}
	if !p.fastKaliveVer(r, si, m) || p.prim.nodeVer(si) != "" {
		t.Fatal("unchanged fast keepalive refreshed a stale report")
	}
	p.owner.rmd = &rmdOwner{}
	p.startup.cluster.Store(mono.NanoTime())
	h := &softVersionHK{p: p, retry: time.Minute}
	h.housekeep(mono.NanoTime() + int64(cmn.GCO.Get().Timeout.Startup.D()))
	if !p.fastKaliveVer(r, si, m) || p.prim.nodeVer(si) != cmn.VersionAIStore {
		t.Fatal("did not replace the previous incarnation's report")
	}
	p.owner.smap.mu.Lock()
	p.cleanupSoftVers(old)
	p.owner.smap.mu.Unlock()
	if !cmn.IsErrBusy(p.checkMembersVer(old, "exact", "", 0)) {
		t.Fatal("used the current report for a previous incarnation")
	}
	if err := p.checkMembersVer(m, "exact", "", 0); err != nil {
		t.Fatal(err)
	}
}

func TestSoftVersionProxySelection(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	m.Primary.Flags = meta.SnodeIC
	add := func(id string, digest uint64) *meta.Snode {
		psi := newSnode(id, apc.Proxy)
		psi.IDDigest = digest
		m.addProxy(psi)
		return psi
	}
	a, b, c, d := add("p1111111", 4), add("p2222222", 3), add("p3333333", 2), add("p4444444", 1)
	a.Flags, b.Flags = meta.SnodeIC, meta.SnodeIC
	check := func(want *meta.Snode) {
		t.Helper()
		got, err := m.HrwProxy(m.Primary.ID())
		if err != nil || got != want {
			t.Fatalf("got %v, want %v, err %v", got, want, err)
		}
	}
	b.Flags = 0 // leave an IC vacancy during publication
	check(a)
	plSetVersions(p, map[string]string{
		a.ID(): cmn.VersionAIStore, b.ID(): cmn.VersionAIStore, c.ID(): cmn.VersionAIStore, d.ID(): cmn.VersionAIStore,
		plT1: cmn.VersionAIStore, plT2: cmn.VersionAIStore,
	})
	if err := p._publishVersions(&smapModifier{}, m); err != nil {
		t.Fatal(err)
	}
	if b.IsIC() || c.IsIC() || d.IsIC() {
		t.Fatal("version publication restaffed the IC")
	}
	b.Flags = meta.SnodeIC
	check(a)

	// rolling upgrade: prefer proxies at or above the primary's version (major.minor)
	m.Primary.SoftVersion, c.SoftVersion, d.SoftVersion = "5.4.rc2", "5.4.rc2", "5.4.rc1"
	check(c)
	if m.staffIC() || !a.IsIC() || !b.IsIC() {
		t.Fatal("existing IC members must stay")
	}

	// after restart, prefer the same candidate even though a and b have higher digests
	config := cmn.GCO.Clone()
	config.ConfigDir = t.TempDir()
	p.owner.smap = newSmapOwner(config, false)
	if err := p.owner.smap.persist(m); err != nil {
		t.Fatal(err)
	}
	p.iniPrimaryState()
	boot, reliable := p.loadSmap()
	if !reliable || boot.Version != m.Version {
		t.Fatal("failed to reload the same Smap")
	}
	if got, err := boot.HrwProxy(p.SID()); err != nil || got.ID() != c.ID() || boot.staffIC() {
		t.Fatalf("proxy selection changed after restart: %v, %v", got, err)
	}
	if p.cleanupSoftVers(boot) || !cmn.IsErrBusy(p.checkMembersVer(boot, "exact", "", 0)) {
		t.Fatal("saved versions counted as fresh reports")
	}

	// electability and maintenance take precedence over existing membership
	b.Flags |= meta.SnodeMaint
	a.Flags |= meta.SnodeNonElectable
	if !m.staffIC() || b.IsIC() || a.IsIC() || !c.IsIC() || !d.IsIC() {
		t.Fatal("electability and maintenance take precedence")
	}
	d.Flags |= meta.SnodeDecomm
	if !m.staffIC() || !a.IsIC() || d.IsIC() {
		t.Fatal("expected non-electable fallback")
	}

	// higher than the primary also qualifies; lower does not
	b.Flags = 0
	m.Primary.SoftVersion, b.SoftVersion, c.SoftVersion = cmn.VersionAIStore, cmn.VersionAIStore, "5.4"
	check(b)
	b.SoftVersion = "5.2"
	check(c)
	m.Primary.SoftVersion = ""
	check(b)
	m.Primary.SoftVersion = cmn.VersionAIStore
	m.SoftVersion = ""
	check(b)
}

func TestSoftVersionAfterFailover(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	config := cmn.GCO.Clone()
	config.ConfigDir = t.TempDir()
	p.owner.smap = newSmapOwner(config, false)
	p.owner.smap.put(m)
	p.owner.rmd = &rmdOwner{}
	p.startup.cluster.Store(1)
	p.startup.node.Store(1)
	saved := m.clone()
	saved.Version--
	saved.SoftVersion = cmn.Ver5_3
	saved.Tmap[plT2].SoftVersion = "5.3.rc2"
	if err := p.owner.smap.synchronize(p.si, saved, nil, nil); err == nil || isErrDowngrade(err) {
		t.Fatalf("acknowledged a level we cannot install: %v", err)
	}
	c := &clupost{p: p, config: config, apiOp: apc.SelfJoin, nsi: m.Tmap[plT1].Clone(),
		nversStr: cmn.VersionAIStore, regReq: cluMeta{Smap: saved},
		r: httptest.NewRequest(http.MethodPost, "/", http.NoBody), w: httptest.NewRecorder()}
	join := func() error {
		p.owner.smap.mu.Lock()
		defer p.owner.smap.mu.Unlock()
		_, _, err := c.joinKalive()
		return err
	}
	saved.UUID = cos.GenUUID()
	if err := join(); err == nil || p.owner.smap.get() != m {
		t.Fatal("accepted another cluster's level")
	}
	saved.UUID = m.UUID
	plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: "5.2"})
	c.nsi.VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
	if err := join(); err == nil || p.owner.smap.get() != m {
		t.Fatal("published to an incompatible member")
	}
	if p.prim.nodeVer(m.Tmap[plT1]) != cmn.VersionAIStore || p.prim.nodeVer(c.nsi) != "" {
		t.Fatal("rejected self-join displaced the current incarnation's report")
	}
	c.nsi.VerifyingKey = nil
	// a late registration during discovery must survive the startup recheck
	p.prim.reg.pool = nodeRegPool{{Smap: saved}}
	boot, _ := p.startupWeights(m)
	if boot.SoftVersion != cmn.Ver5_3 || boot.GetTarget(plT2) != nil || m.SoftVersion != "" {
		t.Fatal("lost the late level or retained a known old member")
	}
	p.prim.reg.pool = nil
	// the joiner's earlier report is superseded by the version it presents now
	plSetVersions(p, map[string]string{plT1: "5.2"})
	if err := join(); err != nil {
		t.Fatal(err)
	}
	cur := p.owner.smap.get()
	if cur.Tmap[plT1].SoftVersion != cmn.VersionAIStore || p.prim.nodeVer(cur.Tmap[plT1]) != cmn.VersionAIStore {
		t.Fatal("did not record the admitted version")
	}
	if c.restored != cur || cur.Version != m.Version+1 || cur.SoftVersion != cmn.Ver5_3 ||
		cur.GetTarget(plT2).SoftVersion != "" || m.SoftVersion != "" {
		t.Fatalf("unexpected recovery: %s", cos.MustMarshal(cur))
	}
	loaded, err := _loadSmap(p.owner.smap.fpath)
	if err != nil || loaded.SoftVersion != cmn.Ver5_3 {
		t.Fatalf("missing persisted level: %v", err)
	}
	c.nversStr = "5.2"
	if err := join(); err == nil {
		t.Fatal("accepted an old version after recovery")
	}
}

func TestSoftVersionLateJoin(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.startup.node.Store(1)
	p.prim.startingUp = true
	p.keepalive = &palive{p: p, keepalive: keepalive{hb: newHB(time.Second)}}
	config := cmn.GCO.Get()
	p.owner.rmd = &rmdOwner{}
	p.owner.smap = newSmapOwner(config, false)
	p.owner.bmd = newBMDOwnerPrx(config, &p.pagecache)
	p.owner.bmd.put(placementTestBMD(false))

	// the other Smap records the previous incarnation of t1
	si := m.Tmap[plT1]
	si.PubNet.Init("http", "127.0.0.1", "9080")
	si.ControlNet, si.DataNet = si.PubNet, si.PubNet
	other := m.clone()
	other.SoftVersion = cmn.Ver5_3
	other.Primary.SoftVersion = cmn.VersionAIStore
	other.Tmap[plT1].SoftVersion = "5.3.rc1"
	other.Tmap[plT2].SoftVersion = "5.3.rc2"
	si.VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
	p.mergeSoftVersions(m, other)
	if m.Primary.SoftVersion == "" || si.SoftVersion != "" || m.Tmap[plT2].SoftVersion != "" {
		t.Fatalf("unexpected versions after merge: %s", cos.MustMarshal(m))
	}
	c := &clupost{p: p, config: config, nsi: si.Clone(), nversStr: "5.2"}
	if err := c.checkJoinVer(m, p.owner.bmd.get()); err == nil {
		t.Fatal("admitted 5.2 after merge")
	}
	r := httptest.NewRequest(http.MethodPost, "/", http.NoBody)
	r.Header.Set(apc.HdrNodeVersion, cmn.VersionAIStore)
	if p.fastKaliveVer(r, si, m) {
		t.Fatal("missing version must force slow keepalive")
	}

	// same net-info and key, no restart flag
	for _, op := range []string{apc.SelfJoin, apc.Keepalive} {
		p.owner.smap.put(m)
		c := &clupost{p: p, config: config, apiOp: op, nsi: si.Clone(), nversStr: cmn.VersionAIStore,
			r: r, w: httptest.NewRecorder()}
		p.owner.smap.mu.Lock()
		_, added, err := c.joinKalive()
		p.owner.smap.mu.Unlock()
		cur := p.owner.smap.get()
		if err != nil || !added || cur.Tmap[plT1].SoftVersion != cmn.VersionAIStore || si.SoftVersion != "" {
			t.Fatalf("%s: expected late version update, got %s, err %v", op, cos.MustMarshal(cur), err)
		}
		if !p.fastKaliveVer(r, cur.Tmap[plT1], cur) {
			t.Fatal("expected fast keepalive after update")
		}
	}
}

func TestRecheckJoinBMD(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	bmd := placementTestBMD(false)
	p.owner.bmd.put(bmd)
	c := &clupost{p: p, smap: m, nsi: m.GetTarget(plT1), nversStr: "5.2"}
	for _, on := range []bool{false, true, false} {
		clone := bmd.clone()
		props := &cmn.Bprops{}
		props.RateLimit.Backend.OnDemand = on
		clone.add(meta.NewBck("rl", apc.AIS, cmn.NsGlobal), props)
		p.owner.bmd.put(clone)
		if err := c.recheckJoin(m); (err != nil) != on {
			t.Fatalf("on-demand RL=%t: %v", on, err)
		}
	}
}

func TestPublishedJoinReq(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	bo := newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	so := newSmapOwner(cmn.GCO.Get(), false)
	check := func(ver, what string) {
		t.Helper()
		got, why := p.joinReq(so.get(), bo.get())
		if got != ver || why != what {
			t.Fatalf("expected %s (%s), got %s (%s)", ver, what, got, why)
		}
	}

	m.Tmap[plT1].SetPlacementWeight(1)
	so.put(m)
	bmd := placementTestBMD(true)
	bck := meta.NewBck("rl", apc.AIS, cmn.NsGlobal)
	props := &cmn.Bprops{}
	props.RateLimit.Backend.OnDemand = true
	bmd.add(bck, props)
	bo.put(bmd)
	check(cmn.Ver5_3, "bucket ais://rl backend on-demand rate limiting")

	clone := bmd.clone()
	both := *props
	both.Placement = &cmn.PlacementConf{Weighting: cmn.WeightingUniform}
	clone.set(bck, &both)
	bo.put(clone)
	check(cmn.Ver5_3, "bucket ais://rl backend on-demand rate limiting")

	clone = clone.clone()
	clone.set(bck, &cmn.Bprops{})
	bo.put(clone)
	check(cmn.Ver5_2, "placement weights")
	plain := m.clone()
	plain.Tmap[plT1].Placement = nil
	plain.Version++
	so.put(plain)
	check(cmn.Ver5_2, "bucket ais://bpl placement override")

	clone = clone.clone()
	clone.del(meta.NewBck("bpl", apc.AIS, cmn.NsGlobal))
	bo.put(clone)
	check(cmn.MinVerNodeJoin, "")
	if bmd.minVer != cmn.Ver5_3 || !m.weighted {
		t.Fatal("published snapshot changed")
	}
}

func TestBpropsPlacementReset(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	m.Tmap[plT1].SetPlacementWeight(1)
	m.Tmap[plT2].SetPlacementWeight(3)
	p.owner.smap.put(m)
	bmd := placementTestBMD(true)
	bck := meta.NewBck("bpl", apc.AIS, cmn.NsGlobal)
	bck.Props, _ = bmd.Get(bck)
	plain := &cmn.Bprops{}
	if !lockSmapForBprops(bck.Props, plain) || lockSmapForBprops(plain, plain) {
		t.Fatal("expected the Smap lock only when removing the override")
	}

	// a 5.2 member can join a weighted cluster but cannot participate in the placement change
	plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: "5.2"})
	ctx := &bmdModifier{msg: &apc.ActMsg{Action: apc.ActResetBprops}, bcks: []*meta.Bck{bck}, setProps: plain}
	if err := p.bmodSetProps(ctx, bmd.clone()); err == nil || !strings.Contains(err.Error(), plT2) {
		t.Fatalf("expected version mismatch on reset, got %v", err)
	}
	// with equal weights, removing the override does not move objects
	equal := m.clone()
	equal.Tmap[plT2].SetPlacementWeight(1)
	if replace, err := p.checkBckPlacement(bck, plain, equal, apc.ActResetBprops); err != nil || replace {
		t.Fatalf("unexpected rebalance or version check: %t, %v", replace, err)
	}

	// a concurrent update introduced the override after preflight
	bck.Props = plain
	if err := p.bmodSetProps(ctx, bmd.clone()); err == nil || !strings.Contains(err.Error(), "placement changed") {
		t.Fatalf("expected a stale placement error, got %v", err)
	}
}

// verify the Smap is locked when the destination's BMD is persisted
type dstBMDOwner struct {
	bmdOwner
	p      *proxy
	locked bool
}

func (bo *dstBMDOwner) putPersist(bmd *bucketMD, payload msPayload) error {
	bo.locked = !bo.p.owner.smap.mu.TryLock()
	if !bo.locked {
		bo.p.owner.smap.mu.Unlock()
	}
	return bo.bmdOwner.putPersist(bmd, payload)
}

func TestCopyDstBpropsLock(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	cfg := cmn.GCO.Clone()
	cfg.ConfigDir = t.TempDir()
	p.owner.smap = newSmapOwner(cfg, false)
	p.owner.smap.put(m)
	bo := &dstBMDOwner{bmdOwner: newBMDOwnerPrx(cfg, &p.pagecache), p: p}
	p.owner.bmd = bo
	p.metasyncer = &metasyncer{p: p, workCh: make(chan revsReq, 1)}

	// the source acquired a backend since the caller initialized it
	src := meta.NewBck("src", apc.AIS, cmn.NsGlobal, &cmn.Bprops{})
	dst := meta.NewBck("dst", apc.AIS, cmn.NsGlobal)
	bmd := newBucketMD()
	props := &cmn.Bprops{BackendBck: cmn.Bck{Name: "backend", Provider: apc.AWS}}
	bmd.add(meta.NewBck("src", apc.AIS, cmn.NsGlobal), props)
	p.owner.bmd.put(bmd)
	msg := &apc.ActMsg{Action: apc.ActCopyBck}
	c := &txnCln{p: p}
	c.init(msg, src, "", false)
	exists, err := c.createDstBck(src, dst, msg, false)
	if err != nil || exists || src.IsAIS() || !dst.IsAIS() {
		t.Fatalf("expected a new destination with inherited defaults: %v, %v", exists, err)
	}
	if !bo.locked {
		t.Fatal("Smap unlocked while creating destination")
	}
}

// enabling backend on-demand rate limiting requires every member to support it
func TestRLBackendOnDemandVer(t *testing.T) {
	m := placementTestSmap()
	p := plTestProxy()
	p.si = m.Primary
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	p.owner.smap.smap.Store(m)

	var (
		off, on  = &cmn.Bprops{}, &cmn.Bprops{}
		toUpdate = &cmn.ConfigToSet{RateLimit: &cmn.RateLimitConfToSet{Backend: &cmn.AdaptiveToSet{OnDemand: apc.Ptr(true)}}}
		ctx      = &configModifier{toUpdate: toUpdate, msg: &apc.ActMsg{Action: apc.ActSetConfig}}
	)
	on.RateLimit.Backend.OnDemand = true
	if !lockSmapForBprops(nil, on) || !lockSmapForBprops(off, on) || lockSmapForBprops(on, off) {
		t.Fatal("unexpected Smap lock decision for on-demand RL")
	}

	plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: "5.2"})
	if _, err := p.checkBpropsVer(off, on, m, apc.ActSetBprops); err == nil {
		t.Fatal("expected pre-5.3 member to block bucket on-demand RL")
	}
	if _, err := p.checkBpropsVer(nil, on, m, apc.ActCreateBck); err == nil {
		t.Fatal("expected pre-5.3 member to block bucket creation with on-demand RL")
	}
	if _, err := p.checkBpropsVer(on, on, m, apc.ActSetBprops); err != nil {
		t.Fatalf("already enabled: %v", err)
	}
	if _, err := p._setConfPre(ctx, &globalConfig{}); err == nil {
		t.Fatal("expected pre-5.3 member to block cluster on-demand RL")
	}

	// the placement check alone skips this maintenance member
	m.Tmap[plT2].Flags = meta.SnodeMaint
	on.Placement = &cmn.PlacementConf{Weighting: cmn.WeightingUniform}
	if _, err := p.checkBpropsVer(nil, on, m, apc.ActCreateBck); err == nil {
		t.Fatal("maintenance member accepted with both placement and on-demand RL")
	}
	if _, err := p._setConfPre(ctx, &globalConfig{}); err == nil {
		t.Fatal("maintenance member accepted with on-demand RL config")
	}
	on.Placement = nil

	plSetVersions(p, map[string]string{plT1: "5.3", plT2: "5.3.rc2"})
	if _, err := p.checkBpropsVer(off, on, m, apc.ActSetBprops); err != nil {
		t.Fatal(err)
	}
	config := &globalConfig{}
	if _, err := p._setConfPre(ctx, config); err != nil {
		t.Fatal(err)
	}

	// repeating or disabling the setting requires no reports after reelection
	plSetVersions(p, nil)
	if _, err := p._setConfPre(ctx, config); err != nil {
		t.Fatalf("already enabled: %v", err)
	}
	toUpdate.RateLimit.Backend.OnDemand = apc.Ptr(false)
	if _, err := p._setConfPre(ctx, config); err != nil || config.RateLimit.Backend.OnDemand {
		t.Fatalf("failed to disable on-demand RL: %v", err)
	}
}

// a transient disable masks the persisted value exchanged at join and after promotion
func TestOnDemandPersistedJoin(t *testing.T) {
	m, bmd := placementTestSmap(), placementTestBMD(false)
	p := plTestProxy()
	p.si = m.Primary
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	p.owner.bmd.put(bmd)
	cfg := cmn.GCO.Clone()
	cfg.ConfigDir = t.TempDir()
	p.owner.config = newConfigOwner(cfg)
	c := clupost{p: p, smap: m, bmd: bmd, nsi: m.Tmap[plT2], nversStr: "5.2"}
	if err := c.checkJoinVer(m, bmd); err != nil {
		t.Fatal(err)
	}

	saved := &globalConfig{ClusterConfig: cfg.ClusterConfig}
	rl := *saved.RateLimit
	rl.Backend.OnDemand = true
	saved.RateLimit = &rl
	if err := p.owner.config.persist(saved, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.recheckJoin(m); err == nil {
		t.Fatal("cached admission survived config activation")
	}
	p.owner.config = newConfigOwner(cfg)
	if err := c.checkJoinVer(m, bmd); err == nil {
		t.Fatal("restarted proxy admitted a 5.2 peer to persisted on-demand RL config")
	}
	rl.Backend.OnDemand = false
	if err := p.owner.config.persist(saved, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.recheckJoin(m); err != nil {
		t.Fatal(err)
	}
}

func TestTransientOnDemand(t *testing.T) {
	backend := &cmn.AdaptiveToSet{NumRetries: apc.Ptr(3)}
	delta := &cmn.ConfigToSet{RateLimit: &cmn.RateLimitConfToSet{Backend: backend}}
	if err := _checkTransient(delta); err != nil {
		t.Fatal(err)
	}
	for _, on := range []bool{true, false} {
		backend.OnDemand = &on
		if err := _checkTransient(delta); !cmn.IsErrUnsupp(err) {
			t.Fatalf("on_demand=%t: expected unsupported, got %v", on, err)
		}
	}
}

func TestDiscoveredNodeVersion(t *testing.T) {
	p, m := plTestProxy(), placementTestSmap()
	p.si = m.Primary
	p.owner.smap = &smapOwner{}
	p.owner.smap.smap.Store(m)
	si := m.Tmap[plT1]
	res := &callResult{si: si, v: &cluMeta{SI: si}, header: make(http.Header)}
	results := sliceResults{res}
	p.noteDiscoveredVersions(m, results)
	if got := p.prim.nodeVer(si); got != "" {
		t.Fatal("missing header recorded as", got)
	}
	res.header.Set(apc.HdrNodeVersion, "5.3")
	p.noteDiscoveredVersions(m, results)
	res.header.Set(apc.HdrNodeVersion, "5.2")
	p.noteDiscoveredVersions(m, results)
	if got := p.prim.nodeVer(si); got != "5.3" {
		t.Fatal("expected first observation, got", got)
	}
	p.prim.reg.softVers.Load().Delete(si.ID())
	p.owner.smap.smap.Store(m.clone())
	p.noteDiscoveredVersions(m, results)
	if got := p.prim.nodeVer(si); got != "" {
		t.Fatal("recorded report from superseded Smap", got)
	}
}

func TestPlacementAdmissionWeight(t *testing.T) {
	m := placementTestSmap()
	m.Tmap[plT1].SetPlacementWeight(100)
	m.Tmap[plT2].SetPlacementWeight(300)
	nsi := &meta.Snode{}
	nsi.Init("t1111111", apc.Target, nil)
	c := &clupost{p: plTestProxy(), nsi: nsi}
	for _, test := range []struct {
		request, want int64
		bad           bool
	}{
		{0, 200, false},
		{500, 500, false},
		{10000, 0, true},
	} {
		c.regReq.JoinWeight = test.request
		w, err := c.placementWeight(m)
		if (err != nil) != test.bad || w != test.want {
			t.Fatalf("request %d: got %d, %v", test.request, w, err)
		}
		if m.GetTarget(nsi.ID()) != nil || nsi.PlacementWeight() != 0 {
			t.Fatal("admission validation mutated membership")
		}
	}
	c.nsi = m.Tmap[plT1].Clone()
	c.regReq.JoinWeight = 999999 // local preference cannot override a retained Smap assignment
	if w, err := c.placementWeight(m); err != nil || w != 100 {
		t.Fatalf("re-registration: %d, %v", w, err)
	}
	plain := placementTestSmap()
	if w, err := c.placementWeight(plain); err != nil || w != 0 {
		t.Fatalf("unweighted cluster: %d, %v", w, err)
	}
}

func TestPlacementStartupWeights(t *testing.T) {
	const t3, t4 = "t3333333", "t4444444"
	newSmap := func(weights ...int64) *smapX {
		m := placementTestSmap()
		for _, id := range []string{t3, t4} {
			si := &meta.Snode{}
			si.Init(id, apc.Target, nil)
			m.Tmap[id] = si
		}
		for i, tid := range []string{plT1, plT2, t3, t4} {
			m.Tmap[tid].SetPlacementWeight(weights[i])
		}
		return m
	}
	newProxy := func(m *smapX) *proxy {
		p := plTestProxy()
		p.si = m.Primary
		p.prim.startingUp = true
		return p
	}
	for _, test := range []struct {
		name     string
		weights  []int64
		want     []int64 // nil: unchanged
		weighted bool
	}{
		{"unweighted", []int64{0, 0, 0, 0}, nil, false},
		{"all weighted", []int64{100, 300, 200, 200}, nil, true},
		{"super-majority: assign mean", []int64{100, 300, 200, 0}, []int64{100, 300, 200, 200}, true},
		{"no super-majority: unweighted", []int64{100, 300, 0, 0}, []int64{0, 0, 0, 0}, false},
		{"invalid ratio: unweighted", []int64{1, 1000, 1, 1}, []int64{0, 0, 0, 0}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := newSmap(test.weights...)
			p := newProxy(m)
			out, _ := p.startupWeights(m)
			if p.prim.startingUp {
				t.Fatal("deferred weights not resolved")
			}
			if test.want == nil {
				if out != m {
					t.Fatalf("unexpected change: %s", out.StrPlacementWeights())
				}
				return
			}
			if out == m || out.Version != m.Version+1 || out.IsWeighted() != test.weighted {
				t.Fatalf("expected new weighted=%t version, got %s v%d", test.weighted, out.StrPlacementWeights(), out.Version)
			}
			for i, tid := range []string{plT1, plT2, t3, t4} {
				if w := out.Tmap[tid].PlacementWeight(); w != test.want[i] {
					t.Fatalf("%s: expected %d, got %d", tid, test.want[i], w)
				}
			}
			if m.Tmap[t4].PlacementWeight() != test.weights[3] {
				t.Fatal("modified the original")
			}
		})
	}

	// weighted: remove pre-5.2 members, keep unobserved ones
	m := newSmap(100, 100, 100, 100)
	p := newProxy(m)
	plSetVersions(p, map[string]string{plT1: cmn.VersionAIStore, plT2: "5.1"})
	if out, _ := p.startupWeights(m); out.GetTarget(plT2) != nil || out.GetTarget(plT1) == nil || out.GetTarget(t3) == nil {
		t.Fatalf("expected %s removed: %s", plT2, out.StringEx())
	}
	// remove pre-5.2 members even when reconciliation falls back to unweighted
	m = newSmap(100, 0, 0, 0)
	p = newProxy(m)
	plSetVersions(p, map[string]string{plT2: "5.1"})
	if out, _ := p.startupWeights(m); out.GetTarget(plT2) != nil || out.IsWeighted() || out.Version <= m.Version {
		t.Fatalf("expected %s removed and weights cleared (new version): %s", plT2, out.StringEx())
	}
	// removing the only weighted member leaves the Smap unweighted (new version)
	m = newSmap(100, 0, 0, 0)
	p = newProxy(m)
	plSetVersions(p, map[string]string{plT1: "5.1"})
	if out, msgs := p.startupWeights(m); out.GetTarget(plT1) != nil || out.IsWeighted() || out.Version <= m.Version || len(msgs) != 1 {
		t.Fatalf("expected %s removed (new version): %s, %v", plT1, out.StringEx(), msgs)
	}

	// deferred admission: Smap assignment, else requested weight; neither mean nor validation
	m = newSmap(100, 300, 0, 0)
	c := &clupost{p: newProxy(m), nsi: m.Tmap[plT1].Clone()}
	c.regReq.JoinWeight = 999999
	if w, err := c.placementWeight(m); err != nil || w != 100 {
		t.Fatalf("assigned: %d, %v", w, err)
	}
	c.nsi = m.Tmap[t3].Clone()
	if w, err := c.placementWeight(m); err != nil || w != 999999 {
		t.Fatalf("requested: %d, %v", w, err)
	}
	c.regReq.JoinWeight = 0
	if w, err := c.placementWeight(m); err != nil || w != 0 {
		t.Fatalf("none: %d, %v", w, err)
	}

	// startup merge: unweighted saved entry keeps the requested weight
	saved := placementTestSmap()
	boot := placementTestSmap()
	boot.Tmap[plT1].SetPlacementWeight(500)
	if out := boot.mergeNodeProps(saved); out.Tmap[plT1].PlacementWeight() != 500 {
		t.Fatalf("requested weight lost: %d", out.Tmap[plT1].PlacementWeight())
	}
}

func TestPlacementJoinRejected(t *testing.T) {
	if !isErrJoinRejected(newErrJoinRejected(nil, errors.New("invalid placement weight"))) {
		t.Fatal("expected join-rejected")
	}
	// any other 400 (e.g., not primary) remains retriable
	if isErrJoinRejected(cmn.NewErrHTTP(nil, errors.New("not primary"), http.StatusBadRequest)) {
		t.Fatal("unexpected join-rejected")
	}
}

func TestPlacementFastKaliveVer(t *testing.T) {
	m := placementTestSmap()
	p := plTestProxy()
	p.si = m.Primary
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	p.owner.bmd.put(placementTestBMD(false))
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false)
	p.owner.smap.smap.Store(m)
	si := m.Tmap[plT1]

	r := &http.Request{Header: http.Header{apc.HdrNodeVersion: []string{cmn.VersionAIStore}}}
	if !p.fastKaliveVer(r, si, m) || p.prim.nodeVer(si) != cmn.VersionAIStore {
		t.Fatal("expected recorded same-version")
	}
	if !p.fastKaliveVer(r, si, m) { // recorded: read-only path
		t.Fatal("expected same-version accepted")
	}

	r.Header.Del(apc.HdrNodeVersion)
	if p.fastKaliveVer(r, si, m) || p.prim.nodeVer(si) != "" {
		t.Fatal("expected slow keepalive to refresh the missing version")
	}

	// weighted: reject pre-5.2
	m.Tmap[plT1].SetPlacementWeight(1)
	m.Tmap[plT2].SetPlacementWeight(1)
	p.owner.smap.put(m)
	r.Header.Set(apc.HdrNodeVersion, "5.1")
	if p.fastKaliveVer(r, si, m) {
		t.Fatal("expected pre-5.2 rejected")
	}
	if got := p.prim.nodeVer(si); got != "5.1" {
		t.Fatalf("expected observed version 5.1, got %q", got)
	}
	c := clupost{p: p, smap: m, nsi: si}
	c.noteRejectedVer()
	if got := p.prim.nodeVer(si); got != "" {
		t.Fatalf("retained version %q after a rejected unversioned join", got)
	}
	// a rejected join of another incarnation must not replace the member's report
	p.noteNodeVersion(si, "5.1", cos.Version{})
	other := si.Clone()
	other.VerifyingKey = make([]byte, cos.NodeSigningPublicKeySize)
	c = clupost{p: p, smap: m, nsi: other, nversStr: "5.4"}
	c.noteRejectedVer()
	if got := p.prim.nodeVer(si); got != "5.1" {
		t.Fatalf("recorded another incarnation's version: %q", got)
	}
	r.Header.Set(apc.HdrNodeVersion, cmn.VersionAIStore)
	if !p.fastKaliveVer(r, si, m) {
		t.Fatal("expected current version accepted")
	}
	p.iniPrimaryState()
	if p.prim.nodeVer(si) != "" {
		t.Fatal("retained previous primary term's report")
	}

	// a matching fast keepalive after election is a fresh report (recorded without the Smap lock)
	m.SoftVersion = cmn.Ver5_3
	si.SoftVersion = cmn.VersionAIStore
	if p.prim.nodeVer(si) != "" {
		t.Fatal("retained a report across terms")
	}
	p.owner.smap.mu.Lock()
	done := make(chan bool, 1)
	go func() { done <- p.fastKaliveVer(r, si, m) }()
	select {
	case ok := <-done:
		p.owner.smap.mu.Unlock()
		if !ok || p.prim.nodeVer(si) != cmn.VersionAIStore {
			t.Fatal("expected the first fast keepalive to establish the version")
		}
	case <-time.After(5 * time.Second):
		p.owner.smap.mu.Unlock()
		t.Fatal("first report waited for the Smap lock")
	}
	r.Header.Set(apc.HdrNodeVersion, "5.2")
	si.SoftVersion = "5.2"
	if p.fastKaliveVer(r, si, m) {
		t.Fatal("matching a stale Snode bypassed the cluster level")
	}
}

// startup: a target admitted during startup survives adoption of a newer regpool Smap that omits it
func TestPlacementUpdSnodeAbsent(t *testing.T) {
	adopted := placementTestSmap()
	nsi := &meta.Snode{}
	nsi.Init("t3333333", apc.Target, nil)
	nsi.SetPlacementWeight(300)

	out, cloned := _updSnode(adopted, nsi, false, 0)
	if !cloned || out == adopted || adopted.GetTarget(nsi.ID()) != nil {
		t.Fatal("expected a clone; the adopted Smap must remain unchanged")
	}
	tsi := out.GetTarget(nsi.ID())
	if tsi == nil || tsi == nsi || tsi.PlacementWeight() != 300 {
		t.Fatalf("expected %s added (cloned) with its requested weight, got %v", nsi, tsi)
	}

	// already cloned: no second clone
	other := &meta.Snode{}
	other.Init("t4444444", apc.Target, nil)
	if again, c := _updSnode(out, other, true, 0); again != out || !c || again.GetTarget(other.ID()) == nil {
		t.Fatal("expected in-place add to the existing clone")
	}
}

// startup: Smap assignment wins; otherwise the requested weight
func TestPlacementUpdSnodeWeight(t *testing.T) {
	adopted := placementTestSmap()
	nsi := adopted.Tmap[plT1].Clone()

	// unweighted entry: apply the request
	out, cloned := _updSnode(adopted, nsi, false, 500)
	if !cloned || out == adopted || out.Tmap[plT1].PlacementWeight() != 500 || adopted.Tmap[plT1].PlacementWeight() != 0 {
		t.Fatalf("expected requested weight in a clone: %d", out.Tmap[plT1].PlacementWeight())
	}
	if out.Tmap[plT1] == nsi {
		t.Fatal("pool entry must not be shared with the Smap")
	}

	// assigned entry: keep the assignment
	adopted.Tmap[plT1].SetPlacementWeight(100)
	adopted.Tmap[plT2].SetPlacementWeight(100)
	out, cloned = _updSnode(adopted, nsi, false, 500)
	if cloned || out != adopted || out.Tmap[plT1].PlacementWeight() != 100 {
		t.Fatalf("expected assignment retained: %d", out.Tmap[plT1].PlacementWeight())
	}
}

// startup readiness: a no-op unless placement weights are involved
func TestPlacementWeightsReady(t *testing.T) {
	var (
		plain    = placementTestSmap()
		weighted = placementTestSmap()
	)
	weighted.Tmap[plT1].SetPlacementWeight(100)
	weighted.Tmap[plT2].SetPlacementWeight(100)

	p := plTestProxy()
	if !p.weightsReady(plain, "") {
		t.Fatal("unweighted startup must not wait")
	}
	// pending: weighted Smap (e.g., adopted or discovered) before reconciliation
	if p.weightsReady(weighted, "100") {
		t.Fatal("expected to wait for reconciliation (weighted Smap)")
	}
	// pending: weighted loaded Smap, unweighted working Smap
	p.prim.wver.Store(-1)
	if p.weightsReady(plain, "100") {
		t.Fatal("expected to wait for reconciliation (pending)")
	}
	// reconciled
	p.prim.wver.Store(50)
	for sver, want := range map[string]bool{"": false, "49": false, "50": true, "51": true} {
		if p.weightsReady(plain, sver) != want {
			t.Fatalf("Smap v%q: expected ready=%t", sver, want)
		}
	}
	// cluster started: reconciled by this primary - still requires the reconciled Smap
	p.startup.cluster.Store(1)
	if p.weightsReady(weighted, "49") || !p.weightsReady(weighted, "50") {
		t.Fatal("expected the reconciled-version check after cluster startup")
	}
	// cluster started: not reconciled by this primary (e.g., elected later) - no wait
	p = plTestProxy()
	p.startup.cluster.Store(1)
	if !p.weightsReady(weighted, "") {
		t.Fatal("expected no wait once the cluster has started")
	}
	p.prim.wver.Store(-1)
	if !p.weightsReady(plain, "") {
		t.Fatal("expected no wait once the cluster has started (pending)")
	}
}

// stop interrupts all retries and the runner
func TestStopDuringKeepaliveRetry(t *testing.T) {
	var (
		pkr  = &palive{}
		si   = newSnode("target", apc.Target)
		done = make(chan struct{})
	)
	pkr.keepalive.init(pkr, nil, nil, "palive", time.Hour)
	go func() {
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		for range 2 {
			if _, stopped := pkr.retry(si, ticker, time.Second, 1); !stopped {
				t.Error("retry ignored stop")
			}
		}
		pkr._run()
		close(done)
	}()
	pkr.Stop(nil)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("keepalive still running after stop")
	}
}

type retryNode struct {
	*talive
	pid string
}

func (*retryNode) cluUptime(int64) time.Duration { return 0 }

func (k *retryNode) sendKalive(smap *smapX, _ time.Duration, _ int64, _ bool) (string, int, error) {
	if smap == nil {
		time.Sleep(time.Second) // retry in flight (synctest clock)
	}
	return k.pid, 0, context.DeadlineExceeded
}

type recordingKeepaliver struct {
	keepaliver
	calls int
}

func (r *recordingKeepaliver) do(*cmn.Config) bool {
	r.calls++
	return false
}

func TestSuspendDuringKeepaliveRetry(t *testing.T) {
	smap := placementTestSmap()
	for _, name := range []string{"target", "last-retry"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := &retryNode{talive: &talive{}, pid: smap.Primary.ID()}
				rec := &recordingKeepaliver{keepaliver: k}
				k.keepalive.init(rec, mock.NewStatsTracker(), nil, "talive", time.Hour)
				config := cmn.GCO.Clone()
				config.Keepalive.NumRetries, config.Keepalive.RetryFactor = 1, 1
				config.Timeout.CplaneOperation = cos.Duration(time.Second)
				go func() {
					if k.keepalive.do(smap, smap.GetTarget(plT1), config) {
						t.Error("suspend would trigger an election")
					}
					k._run()
				}()
				if name == "last-retry" {
					time.Sleep(time.Second)
				}
				checkSuspendRetry(t, &k.keepalive, rec)
			})
		})
	}
	t.Run("primary", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pkr := &palive{}
			rec := &recordingKeepaliver{keepaliver: pkr}
			pkr.keepalive.init(rec, nil, nil, "palive", time.Hour)
			go func() {
				var wg sync.WaitGroup
				for _, si := range smap.Tmap {
					wg.Go(func() {
						ticker := time.NewTicker(time.Hour)
						defer ticker.Stop()
						if _, stopped := pkr.retry(si, ticker, time.Second, 1); !stopped {
							t.Error("retry ignored suspend")
						}
					})
				}
				wg.Wait()
				pkr._run()
			}()
			checkSuspendRetry(t, &pkr.keepalive, rec)
		})
	})
}

func checkSuspendRetry(t *testing.T, k *keepalive, rec *recordingKeepaliver) {
	t.Helper()
	synctest.Wait() // all retries blocked
	interval := k.interval
	checkCalls := func(want int) {
		t.Helper()
		time.Sleep(interval + time.Second)
		synctest.Wait()
		tassert.Errorf(t, rec.calls == want, "paused=%t: got %d keepalive calls, expected %d", k.paused(), rec.calls, want)
	}

	k.ctrl(kaSuspendMsg)
	tassert.Errorf(t, k.paused(), "lost suspend during retry")
	checkCalls(0)
	k.ctrl(kaResumeMsg)
	tassert.Errorf(t, !k.paused(), "did not resume")
	checkCalls(1)

	// stop while suspended: no way back
	k.ctrl(kaSuspendMsg)
	checkCalls(1)
	k.Stop(nil)
	k.ctrl(kaResumeMsg)
	tassert.Errorf(t, k.retryStop.Stopped() && !k.paused(), "resumed after stop")
}

// a primary conflict must survive the public fallback and count as a reply on the last retry;
// upon handing over the role, the next ping must not claim it
func TestPrimaryConflictRetry(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 && r.Header.Get(apc.HdrSenderIsPrimary) != "" {
			cmn.WriteErr(w, r, newErrPrimaryConflict(r, "p[elected]", "p[former]"), http.StatusConflict, Silent)
		} // public fallback would return 200
	}))
	t.Cleanup(srv.Close)
	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	tassert.CheckFatal(t, err)
	psi := newSnode("elected", apc.Proxy)
	psi.ControlNet.Init("http", host, port)
	psi.PubNet.Init("http", "localhost", port)

	p := newTestProxy(t, false)
	pkr := &palive{p: p}
	pkr.keepalive.init(pkr, mock.NewStatsTracker(), nil, "palive", time.Hour)
	p.keepalive = pkr
	_, status, err := p.reqHealth(psi, time.Second, nil, p.owner.smap.get(), true)
	tassert.Fatalf(t, status == http.StatusConflict && isErrPrimaryConflict(err) && calls.Load() == 1,
		"status=%d, err=%v, calls=%d", status, err, calls.Load())

	calls.Store(0)
	pkr.hb = newHB(time.Hour)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	ok, stopped := pkr.retry(psi, ticker, time.Second, 1)
	tassert.Fatalf(t, ok && !stopped && calls.Load() == 1, "ok=%t, stopped=%t, calls=%d", ok, stopped, calls.Load())
	tassert.Fatalf(t, pkr.other.Load() == psi, "expected to detect %s", psi)
	tassert.Fatalf(t, !isErrPrimaryConflict(&cmn.ErrHTTP{Status: http.StatusConflict, TypeCode: tcodeKaliveRejected}),
		"mistook keepalive rejection for a primary conflict")

	smap := p.owner.smap.get().clone()
	smap.addProxy(psi)
	smap.Primary = psi
	p.owner.smap.put(smap)
	calls.Store(0)
	status, err = pkr.ping(psi, time.Second, false)
	tassert.Fatalf(t, status == http.StatusOK && err == nil, "claimed primary after handoff: status=%d, err=%v", status, err)
}

// change-of-mind #4: running primary vs. the one elected while it was isolated
func TestDemotePrimary(t *testing.T) {
	const lead = 5 // local BMD and config versions are ahead (made while isolated)
	for _, test := range []struct {
		name  string
		other func(cm *cluMeta) // change reply
		yield bool
	}{
		{"elected", func(*cluMeta) {}, true},
		{"unreachable", nil, false},
		{"same version", func(cm *cluMeta) { cm.Smap.Version = 42 }, false},
		{"older", func(cm *cluMeta) { cm.Smap.Version = 41 }, false},
		{"voting", func(cm *cluMeta) { cm.Flags = cm.Flags.Set(cos.VoteInProgress) }, false},
		{"not started", func(cm *cluMeta) { cm.Flags = 0 }, false},
		{"another cluster", func(cm *cluMeta) { cm.Smap.UUID = cos.GenUUID() }, false},
		{"not a primary", func(cm *cluMeta) { cm.Smap.Primary = cm.Smap.GetProxy("third") }, false},
		{"incomplete", func(cm *cluMeta) { cm.BMD = nil }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := newTestProxy(t, false)
			var gcfg globalConfig
			tassert.CheckFatal(t, gcfg._loadPlain("../cmn/tests/configs/config.json"))
			cfg := cmn.GCO.Clone()
			cfg.ClusterConfig = gcfg.ClusterConfig
			cfg.SetRole(apc.Proxy)
			cfg.ConfigDir, cfg.UUID, cfg.Version = t.TempDir(), cos.GenUUID(), 2+lead
			cfg.LogDir = cfg.ConfigDir
			cmn.GCO.Put(cfg)
			p.owner.smap = newSmapOwner(cfg, false)
			p.owner.config = newConfigOwner(cfg)
			p.owner.rmd = newRMDOwner(cfg)
			etl := newEtlMDOwnerPrx(cfg)
			etl.put(newEtlMD())
			p.owner.etl = etl
			p.owner.bmd = newBMDOwnerPrx(cfg, &p.pagecache)
			bmd := newBucketMD()
			bmd.UUID, bmd.Version = cfg.UUID, 3+lead
			p.owner.bmd.put(bmd)
			p.metasyncer = &metasyncer{p: p, workCh: make(chan revsReq, 1)}
			p.keepalive = &palive{p: p, keepalive: keepalive{hb: newHB(time.Hour)}}
			p.startup.node.Store(1)
			p.startup.cluster.Store(1)

			var (
				body  []byte
				joins atomic.Int32
			)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(apc.HdrNodeVersion, cmn.VersionAIStore)
				if r.Method == http.MethodPost {
					joins.Add(1)
					return
				}
				w.Header().Set(cos.HdrContentType, cos.ContentJSON)
				_, _ = w.Write(body)
			}))
			defer srv.Close()
			host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
			tassert.CheckFatal(t, err)
			psi := newSnode("elected", apc.Proxy)
			psi.PubNet.Init("http", host, port)
			psi.ControlNet, psi.DataNet = psi.PubNet, psi.PubNet

			smap := newSmap()
			p.si.Flags = meta.SnodeIC
			smap.addProxy(p.si)
			smap.addProxy(psi)
			for i, si := range []*meta.Snode{newSnode("third", apc.Proxy), newSnode(plT1, apc.Target)} {
				si.PubNet.Init("http", fmt.Sprintf("10.0.0.%d", i+1), "51080")
				si.ControlNet, si.DataNet = si.PubNet, si.PubNet
				if si.IsProxy() {
					smap.addProxy(si)
				} else {
					smap.addTarget(si)
				}
			}
			smap.UUID, smap.Version, smap.Primary = cfg.UUID, 42, p.si
			p.owner.smap.put(smap)

			// the other primary has removed us
			next := smap.clone()
			next.delProxy(p.SID())
			next.Primary, next.Version = next.GetProxy(psi.ID()), 142
			nbmd := bmd.clone()
			nbmd.Version = 3
			ncfg := &globalConfig{ClusterConfig: cfg.ClusterConfig}
			ncfg.Version = 2
			cm := &cluMeta{SI: psi, Smap: next, BMD: nbmd, Config: ncfg, Flags: cos.ClusterStarted}
			if test.other == nil {
				srv.Close()
			} else {
				test.other(cm)
				body = cos.MustMarshal(cm)
			}

			p.demote(psi)

			var (
				got        = p.owner.smap.get()
				bver, cver = p.owner.bmd.get().version(), cmn.GCO.Get().Version
			)
			if test.yield {
				tassert.Fatalf(t, got.Primary.ID() == psi.ID() && got.Version == 142 && got.GetProxy(p.SID()) != nil, "got %s", got)
				tassert.Fatalf(t, !p.si.IsIC() && !got.IsIC(p.si), "expected to leave IC: %s", got.StringEx())
				tassert.Fatalf(t, bver == 3 && cver == 2, "expected local changes discarded: BMD v%d, config v%d", bver, cver)
				tassert.Fatalf(t, joins.Load() == 1, "expected to join once, got %d", joins.Load())
			} else {
				tassert.Fatalf(t, got == smap, "expected to remain primary, got %s", got)
				tassert.Fatalf(t, bver == 3+lead && cver == 2+lead, "changed metadata: BMD v%d, config v%d", bver, cver)
				tassert.Fatalf(t, joins.Load() == 0, "must not join")
			}
			tassert.Fatalf(t, !p.settingNewPrimary.Load(), "still in transition")
		})
	}
}
