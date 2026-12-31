// Package ais: internal unit tests
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/NVIDIA/aistore/ais/internal/mux"
	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/xact"

	jsoniter "github.com/json-iterator/go"
	"github.com/tinylib/msgp/msgp"
)

func newTestLsoEntries(n int) cmn.LsoEntries {
	entries := make(cmn.LsoEntries, 0, n)
	for i := range n {
		entries = append(entries, &cmn.LsoEnt{Name: fmt.Sprintf("obj-%05d", i)})
	}
	return entries
}

func newTestDupLsoEntries(n, ntargets int) (cmn.LsoEntries, cmn.LsoEntries) {
	entries := newTestLsoEntries(n)
	dup := make(cmn.LsoEntries, 0, n*ntargets)
	for _, en := range entries {
		for range ntargets {
			dup = append(dup, en)
		}
	}
	return entries, dup
}

// apc.LsNoRecursion: de-duplication must not decide truncation on its own.
func TestFinLsoADedup(t *testing.T) {
	const (
		maxSize  = 10
		ntargets = 3
	)

	tests := []struct {
		name      string
		numEnt    int
		hasMore   bool
		wantCnt   int
		wantToken bool
	}{
		{name: "dedup-over-page", numEnt: maxSize + 2, hasMore: false, wantCnt: maxSize, wantToken: true},
		{name: "dedup-exact-page-done", numEnt: maxSize, hasMore: false, wantCnt: maxSize, wantToken: false},
		{name: "dedup-exact-page-more", numEnt: maxSize, hasMore: true, wantCnt: maxSize, wantToken: true},
		{name: "dedup-short-page-done", numEnt: maxSize - 3, hasMore: false, wantCnt: maxSize - 3, wantToken: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lsmsg := &apc.LsoMsg{PageSize: maxSize, Flags: apc.LsNoRecursion}
			entries, dup := newTestDupLsoEntries(test.numEnt, ntargets)
			objs := &cmn.LsoRes{Entries: dup}

			finLsoA(objs, lsmsg, test.hasMore)

			tassert.Fatalf(t, len(objs.Entries) == test.wantCnt,
				"expected %d entries, got %d", test.wantCnt, len(objs.Entries))
			for i, en := range objs.Entries {
				tassert.Fatalf(t, en.Name == entries[i].Name,
					"entry %d: expected %q, got %q", i, entries[i].Name, en.Name)
			}
			if !test.wantToken {
				tassert.Fatalf(t, objs.ContinuationToken == "",
					"expected no continuation token, got %q", objs.ContinuationToken)
				return
			}
			want := entries[test.wantCnt-1].Name
			tassert.Fatalf(t, objs.ContinuationToken == want,
				"expected continuation token %q, got %q", want, objs.ContinuationToken)
		})
	}
}

func TestFinLsoA(t *testing.T) {
	const maxSize = 10

	tests := []struct {
		name      string
		numEnt    int
		hasMore   bool
		wantCnt   int
		wantToken bool
	}{
		{name: "over-page", numEnt: maxSize + 1, hasMore: true, wantCnt: maxSize, wantToken: true},
		{name: "exact-page-done", numEnt: maxSize, hasMore: false, wantCnt: maxSize, wantToken: false},
		{name: "exact-page-more", numEnt: maxSize, hasMore: true, wantCnt: maxSize, wantToken: true},
		{name: "short-page-done", numEnt: maxSize - 1, hasMore: false, wantCnt: maxSize - 1, wantToken: false},
		{name: "short-page-more", numEnt: maxSize - 1, hasMore: true, wantCnt: maxSize - 1, wantToken: true},
		{name: "empty-page", numEnt: 0, hasMore: false, wantCnt: 0, wantToken: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lsmsg := &apc.LsoMsg{PageSize: maxSize}
			objs := &cmn.LsoRes{Entries: newTestLsoEntries(test.numEnt)}

			finLsoA(objs, lsmsg, test.hasMore)

			tassert.Fatalf(t, len(objs.Entries) == test.wantCnt,
				"expected %d entries, got %d", test.wantCnt, len(objs.Entries))
			if !test.wantToken {
				tassert.Fatalf(t, objs.ContinuationToken == "",
					"expected no continuation token, got %q", objs.ContinuationToken)
				return
			}
			want := objs.Entries[test.wantCnt-1].Name
			tassert.Fatalf(t, objs.ContinuationToken == want,
				"expected continuation token %q, got %q", want, objs.ContinuationToken)
		})
	}
}

func lsoTestSigner(t *testing.T, p *proxy) {
	t.Helper()
	pub, priv, err := cos.GenerateNodeKeyPair()
	tassert.CheckFatal(t, err)
	p.si.VerifyingKey = pub
	p.nodeKeyPair = cos.NewNodeKeyPair(priv, pub)
	// A fresh grace window signs with either configured policy.
	p.svs.cur.Store(&_sv{on: true, last: mono.NanoTime()})
}

type lsoRoundTrip func(*http.Request) (*http.Response, error)

func (f lsoRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func lsoTestNodes() (*proxy, *meta.Snode, *smapX) {
	p := &proxy{}
	p.si = &meta.Snode{}
	p.si.Init("ingress", apc.Proxy, nil)
	peer := &meta.Snode{}
	peer.Init("owner", apc.Proxy, nil)
	peer.ControlNet.Init("http", "127.0.0.1", "9081")
	smap := newSmap()
	smap.Version, smap.vstr = 1, "1"
	smap.Primary = p.si
	smap.Pmap[p.SID()], smap.Pmap[peer.ID()] = p.si, peer
	smap.InitDigests()
	return p, peer, smap
}

func TestLsoMappedOwner(t *testing.T) {
	cos.InitShortID(0)
	p, peer, smap := lsoTestNodes()
	bck := meta.NewBck("bucket", apc.AWS, cmn.NsGlobal, &cmn.Bprops{BID: 1})
	msg := &apc.LsoMsg{}
	c := &lsoCtx{p: p, bck: bck, lsmsg: msg, smap: smap}
	owner, err := c.owner()
	tassert.Fatalf(t, err == nil && c.newls && cos.IsValidUUID(msg.UUID), "first request: owner=%v, new=%t, uuid=%q, err=%v", owner, c.newls, msg.UUID, err)
	uuid := msg.UUID
	next, err := c.owner()
	tassert.Fatalf(t, err == nil && !c.newls && next == owner && msg.UUID == uuid, "next page changed ownership or identity: owner=%v, new=%t, err=%v", next, c.newls, err)
	selected, err := smap.HrwProxyTask(uuid)
	tassert.CheckFatal(t, err)
	local := &proxy{}
	local.si = selected
	c.p = local
	dst, err := c.owner()
	tassert.Fatalf(t, err == nil && dst == nil, "owner must execute locally: dst=%v, err=%v", dst, err)

	// with no BMD entry, both the first page and continuations stay on primary
	bck.Props.BID = 0
	msg = &apc.LsoMsg{Flags: apc.LsDontAddRemote}
	c.p, c.lsmsg = p, msg
	for _, wantNew := range []bool{true, false} {
		dst, err = c.owner()
		tassert.Fatalf(t, err == nil && dst == nil && c.newls == wantNew,
			"unregistered remote: dst=%v, new=%t, err=%v", dst, c.newls, err)
	}

	// when bucket is present in BMD we always map lsmsg.UUID => proxy-owner (even with LsDontAddRemote)
	bck.Props.BID = 1
	p.si.Flags |= meta.SnodeMaint
	dst, err = c.owner()
	tassert.Fatalf(t, err == nil && dst == peer, "inactive ingress must route to the sole active peer: dst=%v, err=%v", dst, err)
	peer.Flags |= meta.SnodeMaint
	_, err = c.owner()
	tassert.Fatal(t, err != nil, "expected no active proxies error")
}

// Native and unregistered-remote requests preserve the prepared message.
// Signed S3 forwarding is exercised end-to-end below.
func TestLsoMappedForward(t *testing.T) {
	for _, unregistered := range []bool{false, true} {
		p, peer, smap := lsoTestNodes()
		lsoTestSigner(t, p)
		bck := meta.NewBck("bucket", apc.AWS, cmn.NsGlobal, &cmn.Bprops{BID: 1})
		msg := &apc.LsoMsg{UUID: "Xk3nZq4i1", Prefix: "foo*", PageSize: 2}
		wantBck := *bck
		want := lsoReq{Bck: &wantBck, LsoMsg: msg, New: true}
		want.Bck.Props = nil
		if unregistered {
			bck.Props.BID = 0
			msg.SetFlag(apc.LsDontAddRemote)
		}
		u, err := url.Parse(peer.ControlNet.URL)
		tassert.CheckFatal(t, err)
		rp := httputil.NewSingleHostReverseProxy(u)
		rp.Transport = lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
			var got lsoReq
			tassert.CheckFatal(t, jsoniter.NewDecoder(r.Body).Decode(&got))
			tassert.Fatalf(t, reflect.DeepEqual(got, want), "request changed: got %+v, want %+v", got, want)
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("page"))}, nil
		})
		p.rproxy.nodes.Store(peer.ID(), &singleRProxy{rp: rp, u: u.String()})
		r := httptest.NewRequest(http.MethodGet, "/v1/buckets/bucket", http.NoBody)
		w := httptest.NewRecorder()
		c := &lsoCtx{w: w, r: r, p: p, bck: bck, lsmsg: msg, smap: smap, newls: true}
		c.forwardLSO(peer)
		tassert.Fatalf(t, w.Code == http.StatusOK && w.Body.String() == "page", "relay: %d %q", w.Code, w.Body.String())
	}
}

func TestLsoMappedRegistration(t *testing.T) {
	config := cmn.GCO.BeginUpdate()
	useCtrl := config.HostNet.UseIntraControl
	config.HostNet.UseIntraControl = true
	cmn.GCO.CommitUpdate(config)
	t.Cleanup(func() {
		config := cmn.GCO.BeginUpdate()
		config.HostNet.UseIntraControl = useCtrl
		cmn.GCO.CommitUpdate(config)
	})
	prev := g.netServ
	t.Cleanup(func() { g.netServ = prev })
	g.netServ.pub = &netServer{mux: mux.New(nil)}
	g.netServ.control = &netServer{mux: mux.New(nil)}
	g.netServ.data = &netServer{mux: mux.New(nil)}
	p := &proxy{}
	p.statsT = mock.NewStatsTracker()
	p.initRecvHandlers() // must not register the public bucket route twice
	for _, srv := range []*netServer{g.netServ.pub, g.netServ.control} {
		r := httptest.NewRequest(http.MethodGet, "/v1/buckets/bucket", http.NoBody)
		_, pattern := srv.mux.Match(r.URL.Path)
		tassert.Fatalf(t, pattern == "/v1/buckets/", "bucket handler missing: pattern=%q", pattern)
	}
}

// Exercise signed forwarding, R-flow startup, and S3 pagination end-to-end,
// using in-memory transports for both the owner and the targets.
func TestLsoMappedS3Receiver(t *testing.T) {
	config := cmn.GCO.BeginUpdate()
	prevAuth := config.Auth.IntraCluster
	config.Auth.IntraCluster = &cmn.IntraClusterConf{RequestAuth: true}
	cmn.GCO.CommitUpdate(config)
	cmn.Rom.Set(&config.ClusterConfig)
	t.Cleanup(func() {
		config := cmn.GCO.BeginUpdate()
		config.Auth.IntraCluster = prevAuth
		cmn.GCO.CommitUpdate(config)
		cmn.Rom.Set(&config.ClusterConfig)
	})
	sender, peer, smap := lsoTestNodes()
	owner := &proxy{}
	owner.si = peer
	owner.statsT = mock.NewStatsTracker()
	owner.gmm = memsys.PageMM()
	for _, p := range []*proxy{sender, owner} {
		lsoTestSigner(t, p)
	}
	owner.startup.cluster.Store(mono.NanoTime())
	owner.owner.smap = &smapOwner{}
	owner.owner.smap.smap.Store(smap)
	for _, id := range []string{"target-a", "target-b"} {
		si := &meta.Snode{}
		si.Init(id, apc.Target, nil)
		si.ControlNet.Init("http", id, "9080")
		smap.Tmap[id] = si
	}
	smap.InitDigests()
	bck := meta.NewBck("bucket", apc.AWS, cmn.NsGlobal)
	bmd := newBucketMD()
	bmd.add(bck, &cmn.Bprops{})
	bo := newBMDOwnerPrx(cmn.GCO.Get(), &owner.pagecache)
	bo.put(bmd)
	owner.owner.bmd = bo

	var begins, commits, pages atomic.Int32
	tr := lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		var amsg struct {
			Value apc.LsoMsg `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&amsg); err != nil {
			return nil, err
		}
		tassert.Errorf(t, amsg.Value.UUID == "Xk3nZq4i1" && amsg.Value.Prefix == "foo*", "receiver changed prepared UUID/prefix: %+v", amsg.Value)
		resp := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}
		if strings.HasSuffix(r.URL.Path, "/"+apc.Begin2PC) {
			begins.Add(1)
			return resp, nil
		}
		if strings.HasSuffix(r.URL.Path, "/"+apc.Commit2PC) {
			commits.Add(1)
			tassert.Error(t, begins.Load() == 2, "commit before all target receive paths were initialized")
		}
		pages.Add(1)
		lst := &cmn.LsoRes{UUID: amsg.Value.UUID, ContinuationToken: "opaque\x00next", Entries: cmn.LsoEntries{
			&cmn.LsoEnt{Name: "foo*/" + r.URL.Hostname()},
		}}
		var body bytes.Buffer
		w := msgp.NewWriter(&body)
		if err := lst.EncodeMsg(w); err != nil {
			return nil, err
		}
		err := w.Flush()
		resp.Body = io.NopCloser(&body)
		return resp, err
	})
	prev := g.client
	t.Cleanup(func() { g.client = prev })
	client := &http.Client{Transport: tr, Timeout: time.Minute}
	g.client.control, g.client.controlLong, g.client.cplane, g.client.maxkalive, g.client.data = client, client, client, client, client

	u, err := url.Parse(peer.ControlNet.URL)
	tassert.CheckFatal(t, err)
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.Transport = lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		tassert.Fatalf(t, r.URL.Path == "/v1/buckets/bucket" && r.URL.RawQuery == "" && r.URL.Host == u.Host, "internal URL: %s", r.URL)
		r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetCtrl))
		if pages.Load() == 0 {
			bad := r.Clone(r.Context())
			bad.Body = http.NoBody // signature rejection must precede body decoding
			bad.Header.Set(apc.HdrSenderSig, strings.Repeat("A", sigLen()))
			w := httptest.NewRecorder()
			owner.bckCtrlHandler(w, bad)
			tassert.Fatalf(t, w.Code == http.StatusUnauthorized && begins.Load() == 0 && pages.Load() == 0, "bad signature: %d", w.Code)
		}
		w := httptest.NewRecorder()
		owner.bckCtrlHandler(w, r)
		return w.Result(), nil
	})
	sender.rproxy.nodes.Store(peer.ID(), &singleRProxy{rp: rp, u: u.String()})
	token := ""
	for page, size := range []int64{2, 2, 0} {
		msg := &apc.LsoMsg{UUID: "Xk3nZq4i1", Prefix: "foo*", PageSize: size, Flags: apc.LsIsS3}
		msg.AddProps(apc.GetPropsSize, apc.GetPropsChecksum, apc.GetPropsAtime, apc.GetPropsCustom)
		_, msg.ContinuationToken = s3.DecodeToken(token)
		r := httptest.NewRequest(http.MethodGet, "http://public/s3/bucket?prefix=foo*", http.NoBody)
		w := httptest.NewRecorder()
		before := pages.Load()
		c := &lsoCtx{
			w: w, r: r, p: sender, bck: bck, lsmsg: msg,
			smap: smap, s3tok: &token, newls: page == 0,
		}
		c.forwardLSO(peer)
		tassert.Fatalf(t, w.Code == http.StatusOK && w.Header().Get(cos.HdrContentType) == cos.ContentXML, "S3 relay: %d %s", w.Code, w.Body.String())
		var out s3.ListObjectResult
		tassert.CheckFatal(t, xml.Unmarshal(w.Body.Bytes(), &out))
		tassert.Fatalf(t, out.ContinuationToken == token && int64(out.MaxKeys) == size, "S3 response lost original token/page size: %+v", out)
		if size == 0 {
			tassert.Fatal(t, pages.Load() == before && !out.IsTruncated && out.NextContinuationToken == "", "zero-size request must not fetch another page")
		} else {
			uuid, next := s3.DecodeToken(out.NextContinuationToken)
			tassert.Fatalf(t, uuid == msg.UUID && next == "opaque\x00next" && pages.Load()-before == 2, "incorrect next page: uuid=%q next=%q pages=%d", uuid, next, pages.Load()-before)
		}
		token = out.NextContinuationToken
	}
	tassert.Fatalf(t, begins.Load() == 2 && commits.Load() == 2 && pages.Load() == 4, "phased startup must run only on the first page: begin=%d commit=%d pages=%d", begins.Load(), commits.Load(), pages.Load())
}

// R-flow abort coverage
func TestLsoRflowAbort(t *testing.T) {
	newOwner := func(t *testing.T, smap *smapX, bck *meta.Bck) *proxy {
		t.Helper()
		p := &proxy{}
		p.si = &meta.Snode{}
		p.si.Init("owner", apc.Proxy, nil)
		p.statsT = mock.NewStatsTracker()
		p.gmm = memsys.PageMM()
		p.startup.cluster.Store(mono.NanoTime())
		p.svs.init() // signing disabled; grace already expired
		p.owner.smap = &smapOwner{}
		p.owner.smap.smap.Store(smap)
		bmd := newBucketMD()
		bmd.add(bck, bck.Props)
		bo := newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
		bo.put(bmd)
		p.owner.bmd = bo
		return p
	}
	newSmapTs := func(nts int) (*smapX, *meta.Bck) {
		smap := newSmap()
		smap.Version, smap.vstr = 1, "1"
		// keep the owner distinct from primary: this flow must not require primary
		pi := &meta.Snode{}
		pi.Init("primary", apc.Proxy, nil)
		smap.Primary, smap.Pmap[pi.ID()] = pi, pi
		oi := &meta.Snode{}
		oi.Init("owner", apc.Proxy, nil)
		smap.Pmap[oi.ID()] = oi
		for i := range nts {
			si := &meta.Snode{}
			id := fmt.Sprintf("target-%d", i)
			si.Init(id, apc.Target, nil)
			si.ControlNet.Init("http", id, "9080")
			smap.Tmap[id] = si
		}
		smap.InitDigests()
		return smap, meta.NewBck("bucket", apc.AWS, cmn.NsGlobal, &cmn.Bprops{BID: 0xa5})
	}
	newLsmsg := func() *apc.LsoMsg {
		lsmsg := &apc.LsoMsg{UUID: "Xk3nZq4i1", PageSize: 2}
		lsmsg.AddProps(apc.GetPropsSize, apc.GetPropsChecksum, apc.GetPropsAtime, apc.GetPropsCustom)
		return lsmsg
	}
	// count 2PC phases; `failBegin` fails Begin2PC on exactly one target
	install := func(t *testing.T, failBegin bool, onBegin func(int32), begins, aborts, commits, pages *atomic.Int32) {
		t.Helper()
		var failed atomic.Bool
		tr := lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
			resp := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}
			switch {
			case strings.HasSuffix(r.URL.Path, "/"+apc.Begin2PC):
				n := begins.Add(1)
				if onBegin != nil {
					onBegin(n)
				}
				if failBegin && failed.CAS(false, true) {
					resp.StatusCode = http.StatusInternalServerError
					resp.Body = io.NopCloser(strings.NewReader("begin refused"))
				}
				return resp, nil
			case strings.HasSuffix(r.URL.Path, "/"+apc.Abort2PC):
				aborts.Add(1)
				return resp, nil
			case strings.HasSuffix(r.URL.Path, "/"+apc.Commit2PC):
				commits.Add(1)
			}
			pages.Add(1)
			lst := &cmn.LsoRes{UUID: "Xk3nZq4i1"}
			var body bytes.Buffer
			w := msgp.NewWriter(&body)
			if err := lst.EncodeMsg(w); err != nil {
				return nil, err
			}
			err := w.Flush()
			resp.Body = io.NopCloser(&body)
			return resp, err
		})
		prev := g.client
		t.Cleanup(func() { g.client = prev })
		client := &http.Client{Transport: tr, Timeout: time.Minute}
		g.client.control, g.client.controlLong, g.client.cplane, g.client.maxkalive, g.client.data = client, client, client, client, client
	}

	t.Run("single-target-no-2pc", func(t *testing.T) {
		var begins, aborts, commits, pages atomic.Int32
		install(t, false, nil, &begins, &aborts, &commits, &pages)
		smap, bck := newSmapTs(1)
		p := newOwner(t, smap, bck)
		c := &lsoCtx{p: p, r: &http.Request{Header: http.Header{}}, bck: bck, lsmsg: newLsmsg(), smap: smap, newls: true}
		_, err := c.lsPage()
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, begins.Load() == 0 && aborts.Load() == 0 && commits.Load() == 0 && pages.Load() == 1,
			"CountActiveTs()==1 must skip phased startup: begins=%d aborts=%d commits=%d pages=%d",
			begins.Load(), aborts.Load(), commits.Load(), pages.Load())
	})

	// Only-remote properties use one designated target and require no phased startup,
	// even for a remote bucket with multiple targets.
	t.Run("want-only-remote-no-2pc", func(t *testing.T) {
		var begins, aborts, commits, pages atomic.Int32
		install(t, false, nil, &begins, &aborts, &commits, &pages)
		smap, bck := newSmapTs(3)
		p := newOwner(t, smap, bck)
		lsmsg := &apc.LsoMsg{UUID: "Xk3nZq4i1", PageSize: 2}
		lsmsg.SetFlag(apc.LsNameOnly)
		c := &lsoCtx{p: p, r: &http.Request{Header: http.Header{}}, bck: bck, lsmsg: lsmsg, smap: smap, newls: true}
		_, err := c.lsPage()
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, begins.Load() == 0 && aborts.Load() == 0 && commits.Load() == 0 && pages.Load() == 1,
			"wantOnlyRemote must skip phased startup: begins=%d aborts=%d commits=%d pages=%d",
			begins.Load(), aborts.Load(), commits.Load(), pages.Load())
	})

	t.Run("begin-fails", func(t *testing.T) {
		var begins, aborts, commits, pages atomic.Int32
		install(t, true /*failBegin*/, nil, &begins, &aborts, &commits, &pages)
		smap, bck := newSmapTs(3)
		p := newOwner(t, smap, bck)
		c := &lsoCtx{p: p, r: &http.Request{Header: http.Header{}}, bck: bck, lsmsg: newLsmsg(), smap: smap, newls: true}
		_, err := c.lsPage()
		tassert.Fatalf(t, err != nil, "expecting Begin2PC failure to propagate")
		tassert.Errorf(t, begins.Load() == 3 && aborts.Load() == 3 && commits.Load() == 0 && pages.Load() == 0,
			"begins=%d aborts=%d commits=%d pages=%d", begins.Load(), aborts.Load(), commits.Load(), pages.Load())
	})

	t.Run("membership-change", func(t *testing.T) {
		var begins, aborts, commits, pages atomic.Int32
		smap, bck := newSmapTs(3)
		p := newOwner(t, smap, bck)

		curr := smap.clone()
		curr.Version++
		si := &meta.Snode{}
		si.Init("target-joined", apc.Target, nil)
		si.ControlNet.Init("http", "target-joined", "9080")
		curr.Tmap[si.ID()] = si
		curr.InitDigests()

		// Once all Begin2PC requests have reached the transport, advance the
		// owner's current Smap before the CheckSameTargets barrier.
		install(t, false, func(n int32) {
			if n == int32(smap.CountActiveTs()) {
				p.owner.smap.smap.Store(curr)
			}
		}, &begins, &aborts, &commits, &pages)

		c := &lsoCtx{p: p, r: &http.Request{Header: http.Header{}}, bck: bck, lsmsg: newLsmsg(), smap: smap, newls: true}
		_, err := c.lsPage()
		tassert.Fatalf(t, err != nil, "expecting membership change to propagate")
		tassert.Errorf(t, begins.Load() == 3 && aborts.Load() == 3 && commits.Load() == 0 && pages.Load() == 0,
			"begins=%d aborts=%d commits=%d pages=%d", begins.Load(), aborts.Load(), commits.Load(), pages.Load())
	})
}

// target calls and calls with a page byte limit
type nbiCalls struct {
	atomic.Int32
	limited atomic.Int32
}

// target replies use an in-memory transport; no running cluster
func newTestNbiContext(t *testing.T) (*lsoCtx, *nbiCalls) {
	t.Helper()
	p, _, smap := lsoTestNodes()
	lsoTestSigner(t, p)
	p.keepalive = &palive{p: p, keepalive: keepalive{hb: newHB(time.Second)}}
	for _, id := range []string{"target-a", "target-b"} {
		si := &meta.Snode{}
		si.Init(id, apc.Target, nil)
		si.ControlNet.Init("http", id, "9080")
		smap.Tmap[id] = si
	}
	smap.InitDigests()
	p.owner.smap = &smapOwner{}
	p.owner.smap.smap.Store(smap)
	bck := meta.NewBck("bucket", apc.AWS, cmn.NsGlobal, &cmn.Bprops{BID: 1})
	bmd := newBucketMD()
	bmd.add(bck, bck.Props)
	bo := newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	bo.put(bmd)
	p.owner.bmd = bo
	fixture := newTestPageCache()
	p.pagecache.m, p.pagecache.tunables = fixture.m, fixture.tunables
	p.pagecache.headroom, p.pagecache.grade, p.pagecache.nextCheck = fixture.headroom, fixture.grade, fixture.nextCheck
	c := &lsoCtx{
		p: p, smap: smap,
		r:     httptest.NewRequest(http.MethodGet, "/v1/buckets/bucket", http.NoBody),
		bck:   bck,
		lsmsg: &apc.LsoMsg{UUID: "Xk3nZq4i1", Flags: apc.LsNBI, Props: "name", PageSize: 2},
	}
	c.r.Header.Set(apc.HdrInvName, "inventory-one")
	calls := &nbiCalls{}
	owned := map[string][]string{"target-a": {"a", "c", "e"}, "target-b": {"b", "d", "f"}}
	client := &http.Client{Timeout: time.Minute, Transport: lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls.Inc()
		if r.URL.Query().Get(apc.QparamPageBytes) != "" {
			calls.limited.Inc()
		}
		var amsg struct {
			Value apc.LsoMsg `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&amsg); err != nil {
			return nil, err
		}
		lst := &cmn.LsoRes{UUID: amsg.Value.UUID, Flags: 1}
		for _, name := range owned[r.URL.Hostname()] {
			if name > max(amsg.Value.ContinuationToken, amsg.Value.StartAfter) {
				lst.Entries = append(lst.Entries, &cmn.LsoEnt{Name: name})
			}
		}
		var body bytes.Buffer
		w := msgp.NewWriter(&body)
		if err := lst.EncodeMsg(w); err != nil {
			return nil, err
		}
		err := w.Flush()
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(&body)}, err
	})}
	prev := g.client
	t.Cleanup(func() { g.client = prev })
	g.client.control, g.client.controlLong, g.client.cplane, g.client.maxkalive, g.client.data = client, client, client, client, client
	return c, calls
}

func TestNbiRetryPageSize(t *testing.T) {
	for _, token := range []string{"", "b", "d"} {
		for _, size := range []int64{1, 4} {
			t.Run(fmt.Sprintf("after-%s/size-%d", token, size), func(t *testing.T) {
				c, calls := newTestNbiContext(t)
				c.lsmsg.ContinuationToken = token
				first, err := c.lsNBI()
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, len(first.Entries) == 2, "unexpected first page")
				n := calls.Load()
				// unchanged size replays without a target call, even after caller cleanup
				clear(first.Entries)
				replay, err := c.lsNBI()
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, calls.Load() == n && len(replay.Entries) == 2, "identical retry did not replay")
				c.lsmsg.PageSize = size
				var got []string
				for {
					page, err := c.lsNBI()
					tassert.CheckFatal(t, err)
					tassert.Fatalf(t, len(page.Entries) <= int(size) && page.Flags == 1, "resized page exceeds limit or lost flags")
					for _, en := range page.Entries {
						got = append(got, en.Name)
					}
					c.lsmsg.ContinuationToken = page.ContinuationToken
					if page.ContinuationToken == "" {
						break
					}
				}
				want := "abcdef"
				switch token {
				case "b":
					want = "cdef"
				case "d":
					want = "ef"
				}
				tassert.Fatalf(t, strings.Join(got, "") == want && calls.Load() > n, "resized retry skipped or duplicated names: %v", got)
				checkPageCacheAccounting(t, &c.p.pagecache)
			})
		}
	}
}

func TestNbiEOFReplay(t *testing.T) {
	for _, token := range []string{"", "z"} {
		t.Run("after-"+token, func(t *testing.T) {
			c, calls := newTestNbiContext(t)
			c.lsmsg.ContinuationToken, c.lsmsg.PageSize = token, 0
			first, err := c.lsPage()
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, first.ContinuationToken == "" && first.Flags == 1, "expected EOF")
			cached := c.p.pagecache.m[c.lsmsg.UUID]
			tassert.Fatalf(t, cached != nil && cached.prev.valid, "EOF reply was not retained")
			n := calls.Load()
			// an equal effective size must replay before membership checks
			c.lsmsg.PageSize = apc.MaxPageSizeAIS + 1
			next := newSmap()
			next.Version, next.Primary = c.smap.Version+1, c.smap.Primary
			c.p.owner.smap.smap.Store(next)
			c.smap = next
			replay, err := c.lsPage()
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, calls.Load() == n && reflect.DeepEqual(first, replay), "EOF retry changed the retained reply")
		})
	}
}

func TestNbiInventoryImmutable(t *testing.T) {
	c, calls := newTestNbiContext(t)
	first, err := c.lsNBI()
	tassert.CheckFatal(t, err)
	n := calls.Load()
	for _, name := range []string{"inventory-two", ""} {
		c.r.Header.Set(apc.HdrInvName, name)
		_, err := c.lsNBI()
		tassert.Fatalf(t, err != nil && calls.Load() == n, "inventory selection change was accepted")
	}
	c.r.Header.Set(apc.HdrInvName, "inventory-one")
	replay, err := c.lsNBI()
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, calls.Load() == n && reflect.DeepEqual(first, replay), "rejected request damaged replay state")
}

func TestNbiSnapshotStorage(t *testing.T) {
	c, _ := newTestNbiContext(t)
	c.lsmsg.Header = http.Header{"Unused": []string{"drop"}}
	c.lsmsg.TimeFormat, c.lsmsg.StartAfter, c.lsmsg.ContinuationToken = "unused", "0", "0"
	_, err := c.lsNBI()
	tassert.CheckFatal(t, err)
	cached := c.p.pagecache.m[c.lsmsg.UUID]
	tassert.Fatalf(t, cached.orig.Header == nil && cached.orig.TimeFormat == "" && cached.orig.StartAfter == "" &&
		cached.orig.ContinuationToken == "" && cached.orig.PageSize == 0 && cached.bck.Props == nil, "retained unused first-page values")
	before := cached.memSize()
	cached.orig.Prefix = strings.Repeat("p", 1024)
	tassert.Fatalf(t, cached.memSize()-before == 1024, "immutable string storage is not charged")
	cached.reset(c.smap, "b")
	tassert.Fatalf(t, !cached.prev.valid && len(cached.prev.entries) == 0 && cached.prev.bytes == 0, "reset retained replay state")
}

func TestNbiRefillErrors(t *testing.T) {
	c, _ := newTestNbiContext(t)
	client := &http.Client{Timeout: time.Minute, Transport: lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader("failed: " + r.URL.Hostname()))}, nil
	})}
	g.client.control, g.client.controlLong, g.client.cplane, g.client.maxkalive, g.client.data = client, client, client, client, client
	_, err := c.lsNBI()
	errs, ok := err.(*cos.Errs)
	tassert.Fatalf(t, ok && errs.Cnt() == 2, "expected both target errors, got %v", err)
	tassert.Fatalf(t, c.p.pagecache.reserved == 0, "failed refill retained reservations")
	// listing stays (reset, idle) - for the client to retry
	cached := c.p.pagecache.m[c.lsmsg.UUID]
	tassert.Fatalf(t, cached != nil && cached.lsoReqs == 0 && pgcEmpty(cached), "failed refill: expected reset idle listing")
	checkPageCacheAccounting(t, &c.p.pagecache)
}

func TestNbiRefillPartialPage(t *testing.T) {
	c, _ := newTestNbiContext(t)
	first, err := c.lsNBI()
	tassert.CheckFatal(t, err)
	cached := c.p.pagecache.m[c.lsmsg.UUID]
	cached.mu.Lock()
	pending := cached.pending()
	for _, target := range cached.tgts {
		target.done = false
		target.tok = target.last()
	}
	cached.mu.Unlock()

	client := &http.Client{Timeout: time.Minute, Transport: lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader("failed: " + r.URL.Hostname()))}, nil
	})}
	g.client.control, g.client.controlLong, g.client.cplane, g.client.maxkalive, g.client.data = client, client, client, client, client
	c.lsmsg.ContinuationToken, c.lsmsg.PageSize = first.ContinuationToken, pending
	page, err := c.lsNBI()
	tassert.Fatalf(t, err != nil && page == nil, "expected refill failure without a client page")
	tassert.Fatalf(t, c.p.pagecache.cnt.discarded.Load() == pending,
		"discarded=%d, expected %d including partial output", c.p.pagecache.cnt.discarded.Load(), pending)
	tassert.Fatalf(t, c.p.pagecache.cnt.pages.Load() == 1, "failed page counted as served")
	tassert.Fatalf(t, c.p.pagecache.reserved == 0 && pgcEmpty(cached), "failed refill retained state")
	checkPageCacheAccounting(t, &c.p.pagecache)
}

// a request that waited on the listing's lock must not reset it to an older Smap
func TestNbiStaleSmap(t *testing.T) {
	c, _ := newTestNbiContext(t)
	first, err := c.lsNBI()
	tassert.CheckFatal(t, err)

	stale := c.smap
	curr := stale.clone()
	curr.delTarget("target-b")
	curr.InitDigests()
	c.p.owner.smap.smap.Store(curr)

	// newer request: membership change => reset
	c.lsmsg.ContinuationToken, c.smap = first.ContinuationToken, curr
	_, err = c.lsNBI()
	tassert.CheckFatal(t, err)
	cached := c.p.pagecache.m[c.lsmsg.UUID]
	tassert.Fatalf(t, cached.smap == curr && len(cached.tgts) == 1, "expected reset to the current Smap")

	// older request (same token, different page size): reset, but not to the stale Smap
	c.smap = stale
	c.lsmsg.PageSize++
	_, err = c.lsNBI()
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, cached.smap == curr && len(cached.tgts) == 1, "listing reset to an older Smap v%d", cached.smap.Version)
}

func TestNbiNoActiveTargets(t *testing.T) {
	c, calls := newTestNbiContext(t)
	smap := c.smap.clone()
	for _, tsi := range smap.Tmap {
		tsi.Flags = meta.SnodeMaint
	}
	smap.Version++
	smap.InitDigests()
	c.p.owner.smap.smap.Store(smap)
	c.smap = smap

	_, err := c.lsNBI()
	var errNoNodes *cmn.ErrNoNodes
	tassert.Fatalf(t, errors.As(err, &errNoNodes), "expected no-nodes error, got %v", err)
	tassert.Fatalf(t, calls.Load() == 0, "unexpected target calls: %d", calls.Load())
}

// served pages, cache hits, target calls, and entries fetched but never returned
func TestNbiCounters(t *testing.T) {
	c, calls := newTestNbiContext(t)
	cnt := &c.p.pagecache.cnt
	first, err := c.lsNBI()
	tassert.CheckFatal(t, err)
	tcalls := cnt.tcalls.Load()
	tassert.Fatalf(t, cnt.pages.Load() == 1 && cnt.hits.Load() == 0, "pages=%d hits=%d", cnt.pages.Load(), cnt.hits.Load())
	tassert.Fatalf(t, tcalls > 0 && tcalls == int64(calls.Load()), "tcalls=%d calls=%d", tcalls, calls.Load())

	// replay: served, no target calls
	_, err = c.lsNBI()
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, cnt.pages.Load() == 2 && cnt.hits.Load() == 1 && cnt.tcalls.Load() == tcalls, "replay miscounted")

	// next page: merged from cached pages without any target calls
	c.lsmsg.ContinuationToken = first.ContinuationToken
	_, err = c.lsNBI()
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, cnt.tcalls.Load() == tcalls, "next page called targets: tcalls=%d", cnt.tcalls.Load())
	tassert.Fatalf(t, cnt.pages.Load() == 3 && cnt.hits.Load() == 2, "pages=%d hits=%d", cnt.pages.Load(), cnt.hits.Load())

	// unexpected token: reset discards whatever remains cached
	cached := c.p.pagecache.m[c.lsmsg.UUID]
	pending := cached.pending()
	tassert.Fatalf(t, pending > 0, "expected cached entries beyond the first page (%v)", first.Entries)
	c.lsmsg.ContinuationToken = "a"
	_, err = c.lsNBI()
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, cnt.discarded.Load() == pending, "discarded=%d, expected %d", cnt.discarded.Load(), pending)
}

// one round per target with a byte limit until the entry size is known then without
func TestNbiPageBytes(t *testing.T) {
	c, calls := newTestNbiContext(t)
	c.r.URL.RawQuery = apc.QparamPageBytes + "=1"
	check := func(tag string, n, limited int32) {
		t.Helper()
		tassert.Fatalf(t, calls.Load() == n && calls.limited.Load() == limited, "%s: calls=%d limited=%d", tag, calls.Load(), calls.limited.Load())
	}
	first, err := c.lsNBI()
	tassert.CheckFatal(t, err)
	check("first page", 2, 2)

	cached := c.p.pagecache.m[c.lsmsg.UUID]
	cached.mu.Lock()
	for _, target := range cached.tgts {
		tassert.Fatalf(t, target.esize > 0, "%s: no entry size after the first refill", target.si.ID())
		target.done, target.tok = false, target.last()
	}
	cached.mu.Unlock()
	c.lsmsg.ContinuationToken, c.lsmsg.PageSize = first.ContinuationToken, 10
	_, err = c.lsNBI()
	tassert.CheckFatal(t, err)
	check("measured refill", 4, 2)

	c.lsmsg.ContinuationToken = "a"
	_, err = c.lsNBI()
	tassert.CheckFatal(t, err)
	check("after reset", 6, 4)
	checkPageCacheAccounting(t, &c.p.pagecache)
}

// x-list stop fails the in-flight and queued requests and discards late target replies
func TestNbiAbort(t *testing.T) {
	c, calls := newTestNbiContext(t)
	var (
		fixture = g.client.control.Transport
		arrived = make(chan struct{}, 8)
		resume  = make(chan struct{})
	)
	client := &http.Client{Timeout: time.Minute, Transport: lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		arrived <- struct{}{}
		<-resume
		return fixture.RoundTrip(r)
	})}
	g.client.control, g.client.controlLong, g.client.cplane, g.client.maxkalive, g.client.data = client, client, client, client, client

	var (
		pgc  = &c.p.pagecache
		uuid = c.lsmsg.UUID
		errs = make(chan error, 2)
	)
	go nbiRequest(c, errs)
	<-arrived
	go nbiRequest(c, errs)
	deadline := time.Now().Add(10 * time.Second)
	for {
		pgc.mu.Lock()
		reqs := pgc.m[uuid].lsoReqs
		pgc.mu.Unlock()
		if reqs == 2 {
			break
		}
		tassert.Fatalf(t, time.Now().Before(deadline), "second request did not queue")
		time.Sleep(time.Millisecond)
	}

	n := pgc.abort(&xact.ArgsMsg{ID: uuid, Kind: apc.ActList})
	tassert.Fatalf(t, n == 1, "terminated %d listings", n)
	close(resume)

	for range 2 {
		err := <-errs
		tassert.Fatalf(t, cmn.IsErrAborted(err), "expected abort, got %v", err)
	}
	inflight := int32(len(c.smap.Tmap))
	tassert.Fatalf(t, calls.Load() == inflight, "target calls: %d, expected %d", calls.Load(), inflight)
	tassert.Fatalf(t, pgc.reserved == 0, "terminated refill retained reservations")
	tassert.Fatalf(t, pgc.m[uuid] == nil && pgc.bytes == 0, "last request did not remove the terminated listing")
	checkPageCacheAccounting(t, pgc)
}

func nbiRequest(c *lsoCtx, errs chan<- error) {
	ctx, msg := *c, *c.lsmsg
	ctx.lsmsg = &msg
	_, err := ctx.lsNBI()
	errs <- err
}

// stop by UUID, by kind, and by kind & bucket
func TestPageCacheAbortScope(t *testing.T) {
	var (
		pgc  = newTestPageCache()
		bckA = cmn.Bck{Name: "a", Provider: apc.AWS}
		bckB = cmn.Bck{Name: "b", Provider: apc.AWS}
	)
	for _, id := range []string{"a1", "a2", "b1"} {
		bck := &bckA
		if id[0] == 'b' {
			bck = &bckB
		}
		cached := pgc.get(id, bck)
		cached.mu.Lock()
		cached.tgts = []*pgcT{{pages: []*cmn.LsoRes{{Entries: cmn.LsoEntries{{Name: "x"}}}}}}
		pgc.put(cached, cached.memSize())
		cached.mu.Unlock()
	}
	for _, tc := range []struct {
		xargs xact.ArgsMsg
		n     int
	}{
		{xact.ArgsMsg{Kind: apc.ActPrefetchObjects}, 0},
		{xact.ArgsMsg{ID: "a1", Kind: apc.ActPrefetchObjects}, 0},
		{xact.ArgsMsg{ID: "a1"}, 1},
		{xact.ArgsMsg{ID: "a1", Kind: apc.ActList}, 0},
		{xact.ArgsMsg{Kind: apc.ActList, Bck: bckB}, 1},
		{xact.ArgsMsg{Kind: apc.ActList}, 1},
	} {
		n := pgc.abort(&tc.xargs)
		tassert.Fatalf(t, n == tc.n, "%s: terminated %d, expected %d", tc.xargs.String(), n, tc.n)
	}
	tassert.Fatalf(t, len(pgc.m) == 0 && pgc.idle.Len() == 0, "idle terminated listings were not removed")
	tassert.Fatalf(t, pgc.cnt.discarded.Load() == 3, "discarded=%d", pgc.cnt.discarded.Load())
	tassert.Fatalf(t, pgc.cnt.evicted.Load() == 0 && pgc.cnt.expired.Load() == 0, "terminated listings counted as evicted or expired")

	cached := pgc.get("a3", &bckA)
	cached.mu.Lock()
	cached.tgts = []*pgcT{{esize: 1024}}
	n := pgc.abort(&xact.ArgsMsg{Kind: apc.ActList, Bck: bckA})
	count, _, _, reserved, err := pgc.reserve(cached, cached.tgts)
	tassert.Fatalf(t, n == 1 && cmn.IsErrAborted(err) && count == 0 && reserved == 0 && pgc.reserved == 0,
		"refill admitted after the stop: n=%d count=%d reserved=%d err=%v", n, count, reserved, err)
	pgc.put(cached, cached.memSize())
	cached.mu.Unlock()
	tassert.Fatalf(t, len(pgc.m) == 0 && pgc.bytes == 0, "pinned listing was not removed by its last request")

	early := cos.GenUUID()
	for _, xargs := range []xact.ArgsMsg{{ID: early}, {ID: early, Kind: apc.ActList}} {
		n := pgc.abort(&xargs)
		tassert.Fatalf(t, n == 0 && pgc.m[xargs.ID] == nil, "%s: added a terminated listing", xargs.String())
	}
	checkPageCacheAccounting(t, pgc)
}

//
// page cache ---------------------------------------------------------------------------------------
//

func TestPageCacheMerge(t *testing.T) {
	const (
		ntgts  = 7
		nnames = 5000
		chunk  = 137 // per-target page (see nbiCtx.pageSize)
	)
	var (
		all   = make([]string, 0, nnames+ntgts)
		owned = make([][]string, ntgts)
	)
	for i := range nnames {
		name := fmt.Sprintf("obj-%06d", i)
		all = append(all, name)
		k := (i * 7919) % ntgts
		owned[k] = append(owned[k], name)
		if i == nnames/2 {
			// non-recursive: same virtual dir from all targets
			dir := name + "/"
			all = append(all, dir)
			for j := range owned {
				owned[j] = append(owned[j], dir)
			}
		}
	}

	for _, want := range []int{1, 10, 999, apc.MaxPageSizeAIS} {
		var (
			cached = &pgcXact{}
			calls  = make([]int, ntgts)
			got    = make([]string, 0, len(all))
		)
		for i := range ntgts {
			cached.tgts = append(cached.tgts, &pgcT{si: &meta.Snode{DaeID: strconv.Itoa(i)}})
		}
		fill := func(exhausted []*pgcT) {
			for _, tgt := range exhausted {
				k := mustAtoi(t, tgt.si.DaeID)
				calls[k]++
				names := owned[k]
				i := 0
				for i < len(names) && tgt.tok != "" && names[i] <= tgt.tok {
					i++
				}
				lst := &cmn.LsoRes{}
				for ; i < len(names) && len(lst.Entries) < chunk; i++ {
					lst.Entries = append(lst.Entries, &cmn.LsoEnt{Name: names[i]})
				}
				if i < len(names) {
					lst.ContinuationToken = names[i-1]
				}
				tgt.add(lst)
			}
		}
		page := func() (out cmn.LsoEntries) { // (compare w/ lsoCtx.nbiPage)
			for {
				if exhausted := cached.exhausted(); len(exhausted) > 0 {
					fill(exhausted)
					continue
				}
				cut, all := cached.cut()
				if out = cached.merge(out, want, cut, all); len(out) >= want || all {
					return out
				}
			}
		}
		for {
			out := page()
			tassert.Fatalf(t, len(out) <= want, "page size %d > %d", len(out), want)
			for _, en := range out {
				got = append(got, en.Name)
			}
			if cached.eof() {
				break
			}
			tassert.Fatalf(t, len(out) == want, "short page %d (want %d) before eof", len(out), want)
		}
		tassert.Fatalf(t, len(got) == len(all), "want=%d: listed %d, expected %d", want, len(got), len(all))
		for i := range all {
			tassert.Fatalf(t, got[i] == all[i], "want=%d: [%d] %q vs %q", want, i, got[i], all[i])
		}
		// each target is called once per its own page (no refetch, no discard)
		for k := range ntgts {
			npages := (len(owned[k]) + chunk - 1) / chunk
			tassert.Fatalf(t, calls[k] == npages, "want=%d: target %d called %d times, expected %d",
				want, k, calls[k], npages)
		}
	}
}

func mustAtoi(t *testing.T, s string) int {
	n, err := strconv.Atoi(s)
	tassert.CheckFatal(t, err)
	return n
}

func newTestPageCache() *pgc {
	return &pgc{
		m:        make(map[string]*pgcXact),
		tunables: pgcTunables{limit: cos.MiB, idle: time.Minute, check: time.Second, evict: pgcEvictPass},
		headroom: cos.MiB, grade: load.Low,
		nextCheck: int64(^uint64(0) >> 1), // deterministic load policy in these tests
	}
}

func putTestPageCache(pgc *pgc, cached *pgcXact) {
	cached.mu.Lock()
	pgc.put(cached, cached.memSize())
	cached.mu.Unlock()
}

func checkPageCacheAccounting(t *testing.T, pgc *pgc) {
	t.Helper()
	pgc.mu.Lock()
	defer pgc.mu.Unlock()
	var total, reserved int64
	var idle int
	for _, cached := range pgc.m {
		total += cached.charged
		reserved += cached.reserved
		switch {
		case cached.lsoReqs > 0:
			tassert.Fatalf(t, cached.idle == nil, "active listing entered eviction queue")
		case cached.cause != nil:
			tassert.Fatalf(t, false, "terminated listing outlived its last request")
		default:
			idle++
			tassert.Fatalf(t, cached.idle != nil, "idle listing missing from eviction queue")
		}
	}
	tassert.Fatalf(t, total == pgc.bytes && pgc.bytes >= 0, "accounted %d bytes, expected %d", pgc.bytes, total)
	tassert.Fatalf(t, reserved == pgc.reserved && reserved >= 0, "accounted %d reservation bytes, expected %d", pgc.reserved, reserved)
	tassert.Fatalf(t, idle == pgc.idle.Len(), "idle queue has %d entries, expected %d", pgc.idle.Len(), idle)
}

func TestPageCacheLifetime(t *testing.T) {
	pgc := newTestPageCache()
	active := pgc.get("active", &cmn.Bck{})
	queued := pgc.get("active", &cmn.Bck{})
	tassert.Fatalf(t, active == queued && active.lsoReqs == 2, "queued request must pin the same listing")
	active.mu.Lock()
	pgc.housekeep(mono.NanoTime() + int64(2*pgc.tunables.idle)) // must not wait on active.mu
	tassert.Fatalf(t, pgc.m["active"] == active, "HK evicted an active listing")
	active.evict = true
	pgc.put(active, active.memSize())
	active.mu.Unlock()
	tassert.Fatalf(t, pgc.m["active"] == queued && queued.lsoReqs == 1, "evicted listing lost its queued request")
	next := pgc.get("active", &cmn.Bck{})
	tassert.Fatalf(t, next == queued, "created a second mutable listing for the same UUID")
	putTestPageCache(pgc, next)
	putTestPageCache(pgc, queued)
	tassert.Fatalf(t, len(pgc.m) == 0 && pgc.bytes == 0, "evicted listing was retained")
	tassert.Fatalf(t, pgc.cnt.evicted.Load() == 1, "evicted=%d", pgc.cnt.evicted.Load())
	replacement := pgc.get("active", &cmn.Bck{})
	tassert.Fatalf(t, replacement != active, "evicted listing was reused")
	putTestPageCache(pgc, replacement)
	checkPageCacheAccounting(t, pgc)
	pgc.housekeep(mono.NanoTime())
	tassert.Fatalf(t, pgc.m["active"] == replacement, "freshly released listing expired")
	pgc.housekeep(mono.NanoTime() + int64(2*pgc.tunables.idle))
	tassert.Fatalf(t, len(pgc.m) == 0 && pgc.bytes == 0, "idle listing did not expire")
	tassert.Fatalf(t, pgc.cnt.expired.Load() == 1 && pgc.cnt.evicted.Load() == 1,
		"expired=%d evicted=%d", pgc.cnt.expired.Load(), pgc.cnt.evicted.Load())

	pgc.tunables.evict = 1
	for _, uuid := range []string{"old1", "old2"} {
		old := pgc.get(uuid, &cmn.Bck{})
		old.tgts = []*pgcT{{bytes: 4 * cos.KiB}}
		putTestPageCache(pgc, old)
	}
	released := pgc.get("released", &cmn.Bck{})
	pgc.tunables.limit = 2 * released.memSize()
	putTestPageCache(pgc, released)
	tassert.Fatalf(t, pgc.m["old1"] == nil && pgc.m["old2"] != nil && pgc.m["released"] == nil,
		"expected old1 trimmed and released refused")
	tassert.Fatalf(t, pgc.cnt.evicted.Load() == 3, "evicted=%d", pgc.cnt.evicted.Load())
}

// caller holds cached.mu; use deterministic memory samples for admission tests
func reserveTestPageCache(pgc *pgc, cached *pgcXact, tgts []*pgcT) (int, int64, int64, int64) {
	pgc.mu.Lock()
	defer pgc.mu.Unlock()
	pgc.account(cached, cached.memSize())
	return pgc.plan(cached, tgts, mono.NanoTime())
}

// full page size with or without a measured entry size, byte limit without pointers
func TestPageCachePageBytes(t *testing.T) {
	pgc := newTestPageCache()
	cached := pgc.get("page-bytes", &cmn.Bck{})
	cached.mu.Lock()
	dflt := int64(unsafe.Sizeof(cmn.LsoEnt{})) + pgcPtrSize
	for _, esize := range []int64{0, 4 * dflt} {
		cached.tgts = []*pgcT{{esize: esize}, {}}
		count, pageSize, pageBytes, reserved := reserveTestPageCache(pgc, cached, cached.tgts)
		tassert.Fatalf(t, count == 2 && pageSize > apc.MinNBIPageSize && pageBytes > 0 &&
			pageBytes+pageSize*pgcPtrSize <= reserved/int64(count),
			"esize=%d: count=%d pageSize=%d pageBytes=%d reserved=%d", esize, count, pageSize, pageBytes, reserved)
		pgc.release(cached, reserved)
	}
	pgc.put(cached, cached.memSize())
	cached.mu.Unlock()
	checkPageCacheAccounting(t, pgc)
}

func TestPageCacheReservationsConcurrent(t *testing.T) {
	pgc := newTestPageCache()
	var wg sync.WaitGroup
	for _, id := range []string{"one", "two"} {
		wg.Go(func() {
			for range 100 {
				cached := pgc.get(id, &cmn.Bck{})
				cached.mu.Lock()
				if len(cached.tgts) == 0 {
					cached.tgts = []*pgcT{{esize: 1024}}
				}
				_, _, _, reserved := reserveTestPageCache(pgc, cached, cached.tgts)
				pgc.release(cached, reserved)
				pgc.put(cached, cached.memSize())
				cached.mu.Unlock()
			}
		})
	}
	wg.Wait()
	tassert.Fatalf(t, pgc.reserved == 0, "concurrent refill leaked reservations")
	checkPageCacheAccounting(t, pgc)
}

func pgcEmpty(cached *pgcXact) bool {
	for _, t := range cached.tgts {
		if len(t.pages) > 0 || t.done {
			return false
		}
	}
	return true
}

// integrate retained bytes over time, including an older (HK) timestamp
func TestPageCacheIntegrate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bytes int64
		times []time.Duration
		want  int64
	}{
		{"uneven-steps", 3 * cos.KiB, []time.Duration{1, time.Second / 3, time.Second, 2 * time.Second}, 6},
		{"sub-kib", cos.KiB / 2, []time.Duration{time.Second, 2 * time.Second}, 1},
		{"long-interval", 64 * cos.TiB, []time.Duration{time.Hour}, 64 * cos.GiB * 3600},
		{"older-timestamp", cos.KiB, []time.Duration{2 * time.Second, time.Second, 3 * time.Second}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pgc := newTestPageCache()
			pgc.bytes = tc.bytes
			pgc.integrate(1)
			for _, elapsed := range tc.times {
				pgc.integrate(1 + int64(elapsed))
			}
			tassert.Fatalf(t, int64(pgc.cost.kibs) == tc.want, "kibs=%v, expected %d", pgc.cost.kibs, tc.want)
		})
	}
}

// log only changed values, at most once per interval
func TestPageCacheLogDue(t *testing.T) {
	var (
		cnt   pgcCounters
		stats pgcStats
		now   = int64(time.Hour)
		ival  = time.Minute
	)
	logDue := func(now int64) bool {
		_, ok := cnt.logged.Due(now, ival, false, func() pgcStats { return stats })
		return ok
	}
	tassert.Fatalf(t, !logDue(now), "empty stats logged")
	stats.pages = 1
	tassert.Fatalf(t, logDue(now), "first change not logged")
	stats.pages = 2
	tassert.Fatalf(t, !logDue(now+int64(ival)-1), "logged before interval elapsed")
	tassert.Fatalf(t, logDue(now+int64(ival)), "change not logged after interval")
	tassert.Fatalf(t, !logDue(now+int64(time.Hour)), "unchanged stats logged")

	pgc := newTestPageCache()
	pgc.cnt.pages.Store(2)
	pgc.cnt.hits.Store(1)
	pgc.cnt.tcalls.Store(3)
	pgc.cnt.discarded.Store(4)
	pgc.cnt.evicted.Store(5)
	pgc.cnt.expired.Store(6)
	pgc.bytes, pgc.cost.peak, pgc.cost.kibs = 8, 9, 10
	pgc.mu.Lock()
	stats = pgc.snapshot()
	pgc.mu.Unlock()
	const line = "page-cache[pages=2 hits=1 tcalls=3 discarded=4 evicted=5 expired=6 listings=0 bytes=8 peak=9 kib-sec=10]"
	tassert.Fatalf(t, stats.String() == line, "unexpected %s", stats.String())
}
