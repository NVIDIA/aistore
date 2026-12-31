// Package ais: internal unit tests
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/NVIDIA/aistore/ais/internal/mux"
	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmd/authn/tok"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/tools/tassert"

	"github.com/golang-jwt/jwt/v5"
	jsoniter "github.com/json-iterator/go"
)

//
// redirect signing
//

const (
	testProxyID = "p1"
	testDstID   = "t1"
)

func newTestProxy(t *testing.T, requestAuthConfigured bool) *proxy {
	t.Helper()

	old := cmn.GCO.Get()
	t.Cleanup(func() {
		cmn.GCO.Put(old)
		cmn.Rom.Set(&old.ClusterConfig)
	})

	cos.InitShortID(0)

	config := cmn.GCO.BeginUpdate()
	config.Auth.IntraCluster = new(cmn.IntraClusterConf)
	config.Auth.IntraCluster.RequestAuth = requestAuthConfigured
	cmn.GCO.CommitUpdate(config)
	cmn.Rom.Set(&config.ClusterConfig)

	p := &proxy{}

	pub, priv, err := cos.GenerateNodeKeyPair()
	if err != nil {
		t.Fatalf("failed to generate keys: %v", err)
	}
	p.htrun.nodeKeyPair = cos.NewNodeKeyPair(priv, pub)

	p.si = &meta.Snode{}
	p.si.Init(testProxyID, apc.Proxy, pub)
	p.si.PubNet.URL = "http://proxy:8080"
	p.si.ControlNet.URL = "http://proxy:8080"

	smap := newSmap()
	smap.Pmap = meta.NodeMap{p.si.ID(): p.si}
	smap.Primary = p.si
	smap.Version = 1

	p.owner.smap = newSmapOwner(config, false /*isTarget*/)
	p.owner.smap.put(smap) // populate the atomic.Pointer so get() works

	// mirror node startup order: svs.init -> keypair -> config-driven toggle
	p.htrun.svs.init()

	p.htrun.toggleSignVerify(cmn.Rom.SignVerifyEnabled())

	return p
}

func newTestSnode(t *testing.T) *meta.Snode {
	t.Helper()

	pub, _, err := cos.GenerateNodeKeyPair()
	if err != nil {
		t.Fatalf("failed to generate dst keys: %v", err)
	}

	si := &meta.Snode{}
	si.Init(testDstID, apc.Target, pub)

	si.PubNet.URL = "http://dst:8080"
	si.ControlNet.URL = "http://dst:8080"

	return si
}

func newReq(method, path, rawQuery string) *http.Request {
	u := &url.URL{
		Scheme:   "http",
		Host:     "proxy:8080",
		Path:     path,
		RawQuery: rawQuery,
	}
	return &http.Request{
		Method:        method,
		URL:           u,
		Host:          u.Host,
		ContentLength: -1,
	}
}

func parseRedirect(t *testing.T, s string) *url.URL {
	t.Helper()

	u, err := url.Parse(s)
	if err != nil {
		t.Fatalf("failed to parse redirect %q: %v", s, err)
	}
	return u
}

func makeRedirect(t *testing.T, requestAuthConfigured bool, method, path, rawQuery string, smapVer int64) (*proxy, *http.Request, *url.URL) {
	t.Helper()

	p := newTestProxy(t, requestAuthConfigured)
	dst := newTestSnode(t)
	req := newReq(method, path, rawQuery)

	out := p.redurl(req, dst, smapVer, cmn.NetIntraControl, "")
	return p, req, parseRedirect(t, out)
}

func requireDstURL(t *testing.T, u *url.URL, wantPath string) {
	t.Helper()

	if u.Host != "dst:8080" {
		t.Fatalf("expected host dst:8080, got %q", u.Host)
	}
	if u.Path != wantPath {
		t.Fatalf("expected path %q, got %q", wantPath, u.Path)
	}
}

func requireRedirectParams(t *testing.T, q url.Values) {
	t.Helper()

	if q.Get(apc.QparamPID) == "" {
		t.Fatalf("missing %s: %v", apc.QparamPID, q)
	}
	if q.Get(apc.QparamUnixTime) == "" {
		t.Fatalf("missing %s: %v", apc.QparamUnixTime, q)
	}
}

func requireNoSignVerifyParams(t *testing.T, q url.Values) {
	t.Helper()

	if q.Get(apc.QparamSmapVer) != "" || q.Get(apc.QparamNonce) != "" || q.Get(apc.QparamSig) != "" {
		t.Fatalf("plain redirect must not contain sign/verify params, got %v", q)
	}
}

func requireSignVerifyParams(t *testing.T, q url.Values) {
	t.Helper()

	smapVer := q.Get(apc.QparamSmapVer)
	nonce := q.Get(apc.QparamNonce)
	sig := q.Get(apc.QparamSig)
	if smapVer == "" || nonce == "" || sig == "" {
		t.Fatalf("missing sign/verify params: %v", q)
	}
	if len(sig) != sigLen() {
		t.Fatalf("expected signature len %d, got %d", sigLen(), len(sig))
	}
	if _, err := strconv.ParseInt(smapVer, svNumBase, 64); err != nil {
		t.Fatalf("%s=%q not valid base%d: %v", apc.QparamSmapVer, smapVer, svNumBase, err)
	}
	if _, err := strconv.ParseUint(nonce, svNumBase, 64); err != nil {
		t.Fatalf("%s=%q not valid base%d: %v", apc.QparamNonce, nonce, svNumBase, err)
	}
}

func requireQueryValue(t *testing.T, q url.Values, key, want string) {
	t.Helper()

	if got := q.Get(key); got != want {
		t.Fatalf("expected %s=%q, got %q; query=%v", key, want, got, q)
	}
}

func TestRedurlPlain(t *testing.T) {
	tests := []struct {
		name    string
		method  string
		path    string
		query   string
		wantKey string
		wantVal string
		smapVer int64
	}{
		{
			name:    "fast path",
			method:  http.MethodGet,
			path:    "/v1/buckets",
			query:   "a=1&b=2",
			wantKey: "a",
			wantVal: "1",
			smapVer: 123,
		},
		{
			name:    "slow path with special path",
			method:  http.MethodPut,
			path:    "/v1/obj with space",
			query:   "orig=1",
			wantKey: "orig",
			wantVal: "1",
			smapVer: 10,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, req, u := makeRedirect(t, false /*signVerifyEnabled*/, tc.method, tc.path, tc.query, tc.smapVer)
			requireDstURL(t, u, req.URL.Path)

			q := u.Query()
			requireQueryValue(t, q, tc.wantKey, tc.wantVal)
			requireRedirectParams(t, q)
			requireNoSignVerifyParams(t, q)
		})
	}
}

func TestRedurlSigned(t *testing.T) {
	tests := []struct {
		name    string
		method  string
		path    string
		query   string
		wantKey string
		wantVal string
		smapVer int64
	}{
		{
			name:    "fast path",
			method:  http.MethodPatch,
			path:    "/v1/signed",
			query:   "q=ok",
			wantKey: "q",
			wantVal: "ok",
			smapVer: 777,
		},
		{
			name:    "slow path with special path",
			method:  http.MethodGet,
			path:    "/v1/signed slow/файл",
			query:   "a=1",
			wantKey: "a",
			wantVal: "1",
			smapVer: 5,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, req, u := makeRedirect(t, true /*signVerifyEnabled*/, tc.method, tc.path, tc.query, tc.smapVer)
			requireDstURL(t, u, req.URL.Path)

			q := u.Query()
			requireQueryValue(t, q, tc.wantKey, tc.wantVal)
			requireRedirectParams(t, q)
			requireSignVerifyParams(t, q)
		})
	}
}

func TestSignerVerifyRoundTrip(t *testing.T) {
	p, orig, u := makeRedirect(t, true /*signVerifyEnabled*/, http.MethodGet, "/v1/signed-verify", "q=ok", 888)

	if !cmn.Rom.SignVerifyEnabled() {
		t.Fatal("sign/verify must be enabled for verify test")
	}

	// 1. valid signed URL verifies
	if status, err := p.verify(u, orig); err != nil || status != 0 {
		t.Fatalf("verify failed for valid signed URL: status=%d, err=%v, url=%q", status, err, u.String())
	}

	// 2. tampered path => 401, and *only* because of the path: smap-ver and nonce
	// are seeded from the same (path-tampered) query, so r.URL.Path is the sole
	// differing input into svPayload
	uBad := *u
	uBad.Path = u.Path + "-tampered"
	if status, err := p.verify(&uBad, orig); err == nil || status != http.StatusUnauthorized {
		t.Fatalf("expected 401 for tampered path, got status=%d, err=%v", status, err)
	}
}

// time-based signing nonce: kind and age arithmetic (incl. 60-bit wrap)
func TestSignNonce(t *testing.T) {
	// kind and time
	n := newNonce()
	tassert.Fatalf(t, n>>nonceKindShift == nonceKindTime, "expected nonce kind %d, got %d", nonceKindTime, n>>nonceKindShift)
	age := nonceAge(uint64(time.Now().UnixNano()), n)
	tassert.Fatalf(t, age >= 0 && age < time.Second, "unexpected nonce age %v", age)

	// age across the 60-bit wrap
	const wrap = uint64(1) << nonceKindShift
	tassert.Fatalf(t, nonceAge(wrap+5, wrap-5) == 10, "wrap: expected age 10ns, got %v", nonceAge(wrap+5, wrap-5))
	tassert.Fatalf(t, nonceAge(wrap-5, wrap+5) == -10, "wrap: expected age -10ns, got %v", nonceAge(wrap-5, wrap+5))

	// check: legacy, unsupported kind, outside window (both directions)
	var (
		w   = cmn.SignNonceWindow(cmn.GCO.Get())
		now = uint64(time.Now().UnixNano())
	)
	tassert.CheckFatal(t, checkNonce(12345))
	tassert.Fatalf(t, checkNonce(2<<nonceKindShift|now&nonceTimeMask) != nil, "expected error for unsupported nonce kind")
	tassert.CheckFatal(t, checkNonce(nonceKindTime<<nonceKindShift|now&nonceTimeMask))
	stale := now - uint64(2*w)
	tassert.Fatalf(t, checkNonce(nonceKindTime<<nonceKindShift|stale&nonceTimeMask) != nil, "expected error for stale nonce")
	future := now + uint64(2*w)
	tassert.Fatalf(t, checkNonce(nonceKindTime<<nonceKindShift|future&nonceTimeMask) != nil, "expected error for future nonce")
}

// signed redirect: rejected when its nonce is outside the window; legacy nonce accepted
func TestSignerVerifyNonceWindow(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			p, req, u := makeRedirect(t, true /*signVerifyEnabled*/, method, "/v1/objects/bck/obj", "", 999)
			dst := newTestSnode(t)

			status, err := p.verify(u, req)
			tassert.Fatalf(t, err == nil && status == 0, "fresh: status=%d, err=%v", status, err)

			// editing the timestamp or downgrading its kind must fail signature verification
			nonce, err := strconv.ParseUint(u.Query().Get(apc.QparamNonce), svNumBase, 64)
			tassert.CheckFatal(t, err)
			for _, edited := range []uint64{nonce + 1, nonce & nonceTimeMask} {
				uBad := *u
				q := uBad.Query()
				q.Set(apc.QparamNonce, strconv.FormatUint(edited, svNumBase))
				uBad.RawQuery = q.Encode()
				status, err = p.verify(&uBad, req)
				tassert.Fatalf(t, err != nil && status == http.StatusUnauthorized, "edited nonce: status=%d, err=%v", status, err)
			}

			var (
				w   = cmn.SignNonceWindow(cmn.GCO.Get())
				now = uint64(time.Now().UnixNano())
			)
			for _, tc := range []struct {
				name  string
				nonce uint64
				ok    bool
			}{
				{"fresh", newNonce(), true},
				{"stale", nonceKindTime<<nonceKindShift | (now-uint64(2*w))&nonceTimeMask, false},
				{"future", nonceKindTime<<nonceKindShift | (now+uint64(2*w))&nonceTimeMask, false},
				{"legacy", 12345, true},
				{"unknown-kind", 2<<nonceKindShift | now&nonceTimeMask, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					// utm is current even for the stale nonce; refreshing it cannot extend validity
					u := signedRedirectNonce(t, p, dst, req, 999, tc.nonce)
					r := req.Clone(context.WithValue(t.Context(), keyReqNet, reqNetPub))
					r.URL = u
					dpq := dpqAlloc()
					defer dpqFree(dpq)
					tassert.CheckFatal(t, dpq.parse(u.RawQuery))

					// exercise the target's redirect admission path, beyond the raw verifier
					tgt := &target{}
					tgt.owner.smap = p.owner.smap
					status, err := tgt.checkObjVerb(r, dpq)
					if tc.ok {
						tassert.Fatalf(t, err == nil && status == 0, "status=%d, err=%v", status, err)
					} else {
						tassert.Fatalf(t, err != nil && status == http.StatusUnauthorized, "status=%d, err=%v", status, err)
					}
				})
			}
		})
	}
}

// control requests and stream handshakes enforce the same freshness and legacy rules
func TestSignedIntraNonceWindow(t *testing.T) {
	tgt := newTestTarget(t, &cmn.AuthConf{IntraCluster: &cmn.IntraClusterConf{RequestAuth: true}})
	smap := tgt.owner.smap.get()
	var (
		w   = cmn.SignNonceWindow(cmn.GCO.Get())
		now = uint64(time.Now().UnixNano())
	)
	for _, tc := range []struct {
		name  string
		nonce uint64
		ok    bool
	}{
		{"fresh", newNonce(), true},
		{"stale", nonceKindTime<<nonceKindShift | (now-uint64(2*w))&nonceTimeMask, false},
		{"future", nonceKindTime<<nonceKindShift | (now+uint64(2*w))&nonceTimeMask, false},
		{"legacy", 12345, true},
		{"unknown-kind", 2<<nonceKindShift | now&nonceTimeMask, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReq(http.MethodPost, "/v1/daemon", "")
			r.Header = make(http.Header)
			r.Header.Set(apc.HdrSenderSmapVer, smap.vstr)
			r.Header.Set(apc.HdrSenderNonce, strconv.FormatUint(tc.nonce, 10))

			sb := sbAlloc()
			defer sbFree(sb)
			sv := newSigner(r, &tgt.htrun, sb, smap.version())
			sv.nonce = tc.nonce
			sv.sign(tgt.SID())
			r.Header.Set(apc.HdrSenderSig, string(sv.sig))
			status, err := tgt.verifyIntra(r, tgt.si, tgt.SID(), tgt.si.Name(), smap)
			tassert.Fatalf(t, (err == nil) == tc.ok, "control: status=%d, err=%v", status, err)
			if !tc.ok {
				tassert.Fatalf(t, status == http.StatusUnauthorized, "control: expected 401, got %d", status)
			}

			const (
				trname = "nonce-window"
				sessID = int64(42)
			)
			sb.Reset(_streamPayloadSize(trname, tgt.SID()), false)
			msg := _streamPayload(sb, trname, tgt.SID(), sessID, smap.version(), tc.nonce)
			raw, err := cos.SignNodeMessage(tgt.nodeKeyPair.SigningKey, msg)
			tassert.CheckFatal(t, err)
			r.Header.Set(apc.HdrSenderSig, base64.RawURLEncoding.EncodeToString(raw))
			r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetData))
			err = tgt.streamVerify(trname, sessID, tgt.SID(), r)
			tassert.Fatalf(t, (err == nil) == tc.ok, "stream: %v", err)
		})
	}
}

// sign a redirect with a given nonce (compare w/ redurl)
func signedRedirectNonce(t *testing.T, p *proxy, dst *meta.Snode, req *http.Request, smapVer int64, nonce uint64) *url.URL {
	t.Helper()
	nodeURL := dst.URL(cmn.NetIntraControl)
	sb := sbAlloc()
	defer sbFree(sb)
	sb.Reset(len(nodeURL)+len(req.URL.Path)+len(req.URL.RawQuery)+svOverheadURL, true)
	sv := newSigner(req, &p.htrun, sb, smapVer)
	sv.nonce = nonce
	sv.sign(p.SID())
	return parseRedirect(t, sv.buildURL(nodeURL, time.Now().UnixNano()))
}

// S3 copy: the signed redirect binds the copy-source bucket (not the object name)
func TestSignerVerifyCopySrc(t *testing.T) {
	const (
		path    = "/s3/dst/obj"
		srcA    = "/A/own-object"
		smapVer = 999
	)
	sign := func(t *testing.T, copySrc string) (*proxy, *http.Request, *url.URL) {
		t.Helper()
		p := newTestProxy(t, true /*requestAuthConfigured*/)
		req := newReq(http.MethodPut, path, "")
		req.Header = http.Header{}
		var srcBck string
		if copySrc != "" {
			req.Header.Set(cos.S3HdrObjSrc, copySrc)
			srcBck, _, _, _ = s3.ParseCopyObjSrc(copySrc) // as in copyObjS3
		}
		out := p.redurl(req, newTestSnode(t), smapVer, cmn.NetIntraControl, "", srcBck)
		return p, req, parseRedirect(t, out)
	}
	// redirected request: same method and length, client-controlled copy source
	redirected := func(orig *http.Request, copySrc string) *http.Request {
		r := &http.Request{Method: orig.Method, ContentLength: orig.ContentLength, Header: http.Header{}}
		if copySrc != "" {
			r.Header.Set(cos.S3HdrObjSrc, copySrc)
		}
		return r
	}

	tests := []struct {
		name     string
		signed   string // copy source at the proxy
		verified string // copy source at the target
		ok       bool
	}{
		{"same copy source", srcA, srcA, true},
		{"other object, same bucket", srcA, "/A/other-object", true},
		{"escaped object, same bucket", srcA, "A/own%2Dobject", true},
		{"escaped bucket", srcA, "/%41/own-object", true},
		{"other bucket", srcA, "/SECRET/victim", false},
		{"copy source removed", srcA, "", false},
		{"plain PUT", "", "", true},
		{"copy source added", "", "/SECRET/victim", false},
		{"invalid copy source added", "", "SECRET//victim", true}, // not bound; the target rejects the copy (400)
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, orig, u := sign(t, tc.signed)
			status, err := p.verify(u, redirected(orig, tc.verified))
			switch {
			case tc.ok && (err != nil || status != 0):
				t.Fatalf("expected verified, got status=%d, err=%v", status, err)
			case !tc.ok && (err == nil || status != http.StatusUnauthorized):
				t.Fatalf("expected 401, got status=%d, err=%v", status, err)
			}
		})
	}
}

// native single-object copy: the signed redirect binds the destination (apc.QparamObjTo)
func TestSignerVerifyObjto(t *testing.T) {
	const (
		path    = "/v1/objects/src/obj"
		dstA    = "ais/@#/dst/obj"
		smapVer = 999
	)
	sign := func(t *testing.T, objto string) (*proxy, *http.Request, *url.URL) {
		t.Helper()
		p := newTestProxy(t, true /*requestAuthConfigured*/)
		var rawQuery string
		if objto != "" {
			rawQuery = url.Values{apc.QparamObjTo: []string{objto}}.Encode()
		}
		req := newReq(http.MethodPut, path, rawQuery)
		out := p.redurl(req, newTestSnode(t), smapVer, cmn.NetIntraData, "", objto)
		return p, req, parseRedirect(t, out)
	}
	// redirected request: client-controlled destination
	redirected := func(u *url.URL, objto string) *url.URL {
		v := *u
		q := v.Query()
		if objto == "" {
			q.Del(apc.QparamObjTo)
		} else {
			q.Set(apc.QparamObjTo, objto)
		}
		v.RawQuery = q.Encode()
		return &v
	}

	tests := []struct {
		name     string
		signed   string // destination at the proxy
		verified string // destination at the target
		ok       bool
	}{
		{"same destination", dstA, dstA, true},
		{"other destination", dstA, "ais/@#/SECRET/victim", false},
		{"destination removed", dstA, "", false},
		{"plain PUT", "", "", true},
		{"destination added", "", "ais/@#/SECRET/victim", false},
		{"destination appended (repeated qparam)", dstA, "+ais/@#/SECRET/victim", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, orig, u := sign(t, tc.signed)
			var v *url.URL
			if dup, ok := strings.CutPrefix(tc.verified, "+"); ok {
				// keep the signed value; the target acts on the last one (dpq)
				w := *u
				w.RawQuery += "&" + url.Values{apc.QparamObjTo: []string{dup}}.Encode()
				v = &w
			} else {
				v = redirected(u, tc.verified)
			}
			status, err := p.verify(v, orig)
			switch {
			case tc.ok && (err != nil || status != 0):
				t.Fatalf("expected verified, got status=%d, err=%v", status, err)
			case !tc.ok && (err == nil || status != http.StatusUnauthorized):
				t.Fatalf("expected 401, got status=%d, err=%v", status, err)
			}
		})
	}
}

// reconstruct the verifier from the request's own signed query params
// (pid, smap-ver, nonce, sig) -
// so the only variable across cases is the URL itself
func (p *proxy) verify(u *url.URL, orig *http.Request) (int, error) {
	r := &http.Request{
		Method:        orig.Method,
		URL:           u,
		Host:          u.Host,
		ContentLength: orig.ContentLength,
		Header:        orig.Header,
	}
	q := r.URL.Query()
	svgrp, err := svgrpFromQ(q)
	if err != nil {
		return 0, fmt.Errorf("parse sign/verify params: %w", err)
	}
	smap := p.owner.smap.get()
	pid := q.Get(apc.QparamPID)
	psi := smap.GetNode(pid)

	// copy binding: same as target._verifySigned
	dpq := dpqAlloc()
	defer dpqFree(dpq)
	if err := dpq.parse(r.URL.RawQuery); err != nil {
		return 0, err
	}
	dpq.isS3 = strings.HasPrefix(r.URL.Path, apc.URLPathS3.S+"/")
	var sv *svReq
	if xval := svBindCopy(r, dpq); xval != "" {
		sv = newVerifierExt(r, &p.htrun, svgrp, xval)
	} else {
		sv = newVerifier(r, &p.htrun, svgrp)
	}
	return sv.verify(pid, psi, smap)
}

//
// proxy authentication
//

type mockTokenParser struct {
	validateMap map[string]error
	claimsMap   map[string]*tok.AISClaims
}

var (
	validClaim   = &tok.AISClaims{RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(1 * time.Hour))}}
	expiredClaim = &tok.AISClaims{RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(-1 * time.Second))}}
)

// Validate tokens in the validateMap, return claims from claimsMap, otherwise fail
func (m *mockTokenParser) ValidateToken(_ context.Context, token string) (*tok.AISClaims, error) {
	if err, ok := m.validateMap[token]; ok {
		return nil, err
	}
	if claims, ok := m.claimsMap[token]; ok {
		return claims, nil
	}
	return nil, errors.New("invalid token")
}

func (*mockTokenParser) IsSecretCksumValid(_ string) bool {
	return true
}

func (*mockTokenParser) IsPublicKeyValid(_ string) (bool, error) {
	return true, nil
}

func newMockTokenParser() *mockTokenParser {
	return &mockTokenParser{
		validateMap: make(map[string]error),
		claimsMap:   make(map[string]*tok.AISClaims),
	}
}

func TestAuth_AccessRequiresToken(t *testing.T) {
	old := cmn.GCO.Get()
	t.Cleanup(func() {
		cmn.GCO.Put(old)
		cmn.Rom.Set(&old.ClusterConfig)
	})

	config := cmn.GCO.BeginUpdate()
	config.Auth.ClientAuthRequired = true
	cmn.GCO.CommitUpdate(config)
	cmn.Rom.Set(&config.ClusterConfig)

	p := &proxy{htrun: htrun{statsT: mock.NewStatsTracker()}}
	bck := meta.NewBck("bucket", apc.AWS, cmn.NsGlobal)
	req := &http.Request{Header: make(http.Header)}

	err := p.access(req, bck, apc.AceGET)
	tassert.Errorf(t, errors.Is(err, tok.ErrNoToken), "expected ErrNoToken, got %v", err)
	tassert.Errorf(t, aceErrToCode(err) == http.StatusUnauthorized, "expected HTTP 401, got %d", aceErrToCode(err))
}

func TestAuth_Manager_UpdateRevokedList_AddsRevokedTokens(t *testing.T) {
	mockParser := newMockTokenParser()
	// Token claims must be non-expired to be added to revoked list
	tokens := []string{"tok1", "tok2"}
	// Tell the mock parser to consider these tokens valid
	for _, token := range tokens {
		mockParser.claimsMap[token] = validClaim
	}
	am := &authManager{
		tokenMap:      newShardedTokenMap(2),
		revokedTokens: newRevokedTokensMap(),
		tokenParser:   mockParser,
	}
	revoked := &tokenList{Tokens: tokens, Version: 2}

	res := am.updateRevokedList(t.Context(), revoked)

	tassert.Fatal(t, res != nil, "Expect a non-nil result from revocation call")
	tassert.Error(t, len(res.Tokens) == 2, "Expected only 2 entries")
	tassert.Error(t, res.Version == revoked.Version, "Expected version to match")
	tassert.Error(t, slices.Contains(res.Tokens, "tok1"), "Expected to contain 'tok1'")
	tassert.Error(t, slices.Contains(res.Tokens, "tok2"), "Expected to contain 'tok2'")
}

func TestAuth_Manager_UpdateRevokedList_CleansExpiredTokens(t *testing.T) {
	am := &authManager{
		tokenMap:      newShardedTokenMap(2),
		revokedTokens: newRevokedTokensMap(),
		tokenParser: &mockTokenParser{
			validateMap: map[string]error{"expiredToken": tok.ErrTokenExpired},
		},
	}
	revoked := &tokenList{Tokens: []string{"expiredToken"}, Version: 1}
	allRevoked := am.updateRevokedList(t.Context(), revoked)
	tassert.Error(t, allRevoked == nil, "Expected allRevoked to be nil after cleanup of expired tokens")
}

// A list that is not newer leaves both the revoked list and the token cache untouched
func TestAuth_Manager_UpdateRevokedList_StaleVersion(t *testing.T) {
	mockParser := newMockTokenParser()
	mockParser.claimsMap["tok1"] = validClaim
	tkMap := newShardedTokenMap(2)
	tkMap.set("tok1", validClaim)
	am := &authManager{
		tokenMap:      tkMap,
		revokedTokens: newRevokedTokensMap(),
		tokenParser:   mockParser,
	}
	am.revokedTokens.version = 5

	res := am.updateRevokedList(t.Context(), &tokenList{Tokens: []string{"tok1"}, Version: 3})

	tassert.Error(t, res == nil, "expected a nil result for a stale list")
	tassert.Error(t, !am.revokedTokens.contains("tok1"), "expected nothing to be revoked")
	_, ok := am.tokenMap.getClaims("tok1")
	tassert.Error(t, ok, "expected the token cache to be left alone")
}

// A caller cannot choose the revoked-list version, which would let it reject later updates
func TestAuth_Manager_UpdateRevokedList_AssignsVersion(t *testing.T) {
	am := &authManager{
		tokenMap:      newShardedTokenMap(2),
		revokedTokens: newRevokedTokensMap(),
		tokenParser:   newMockTokenParser(),
	}
	version := am.revokedTokens.version

	res := am.updateRevokedList(t.Context(), &tokenList{Tokens: []string{"tok1"}})

	tassert.Fatal(t, res != nil, "Expect a non-nil result from revocation call")
	tassert.Errorf(t, res.Version == version+1, "expected version %d, got %d", version+1, res.Version)
	tassert.Error(t, am.revokedTokens.contains("tok1"), "expected 'tok1' to be revoked")
}

func TestAuth_Manager_RevokedTokenList(t *testing.T) {
	am := &authManager{
		tokenMap:      newShardedTokenMap(2),
		revokedTokens: newRevokedTokensMap(),
		tokenParser:   newMockTokenParser(),
	}
	am.revokedTokens.update(&tokenList{Tokens: []string{"tok1"}})
	list := am.revokedTokenList()
	tassert.Error(t, len(list.Tokens) == 1, "Expected only 1 entry after update")
	tassert.Error(t, list.Tokens[0] == "tok1", "Expected 'tok1' to be revoked after update")
}

func TestAuth_Manager_ValidateToken_Revoked(t *testing.T) {
	// Set up a token with valid claims but revoke it, should still fail
	token := "revoked-jwt"
	tkMap := newShardedTokenMap(2)
	tkMap.set(token, validClaim)
	am := &authManager{
		tokenMap:      tkMap,
		revokedTokens: newRevokedTokensMap(),
		tokenParser:   &mockTokenParser{},
	}
	am.updateRevokedList(t.Context(), &tokenList{Tokens: []string{token}})
	_, err := am.validateToken(t.Context(), token)
	tassert.Fatalf(t, errors.Is(err, tok.ErrTokenRevoked), "expected ErrTokenRevoked, got %v", err)
	tassert.Errorf(t, !strings.Contains(err.Error(), token), "token in error: %v", err)
}

func TestAuth_Manager_ValidateToken_CachedValid(t *testing.T) {
	token := "goodtoken"
	tkMap := newShardedTokenMap(2)
	tkMap.set(token, validClaim)
	am := &authManager{
		tokenMap:      tkMap,
		revokedTokens: newRevokedTokensMap(),
		tokenParser:   &mockTokenParser{},
	}
	_, err := am.validateToken(t.Context(), token)
	tassert.Errorf(t, err == nil, "Expected token to be valid, but got: %v", err)
}

func TestAuth_Manager_ValidateToken_CachedExpired(t *testing.T) {
	token := "expiredtoken"
	tkMap := newShardedTokenMap(2)
	tkMap.set(token, expiredClaim)
	am := &authManager{
		tokenMap:      tkMap,
		revokedTokens: newRevokedTokensMap(),
		tokenParser:   &mockTokenParser{},
	}
	_, err := am.validateToken(t.Context(), token)
	tassert.Fatal(t, err != nil, "Expected error when token is expired")
	tassert.Errorf(t, !strings.Contains(err.Error(), token), "token in error: %v", err)
}

func TestAuth_RevokedTokensMap_CheckVersion(t *testing.T) {
	r := newRevokedTokensMap()
	r.version = 5
	r.update(&tokenList{Version: 6})
	tassert.Errorf(t, r.version == 6, "expected version updated to 6, got %d", r.version)

	r.version = 10
	r.update(&tokenList{Version: 8})
	tassert.Errorf(t, r.version == 10, "version should remain 10, received %d", r.version)
}

func TestAuth_RevokedTokensMap_Cleanup(t *testing.T) {
	// Currently only removing revoked tokens that have expired
	r := newRevokedTokensMap()
	r.update(&tokenList{Tokens: []string{"good", "expired", "bad"}})
	tassert.Fatalf(t, len(r.revokedTokens) == 3, "expected only the 3 new entries in the revoked list")
	parser := &mockTokenParser{
		validateMap: map[string]error{
			"expired": tok.ErrTokenExpired,
			"bad":     errors.New("parse error"),
			"good":    nil,
		},
	}
	result := r.cleanup(t.Context(), parser)
	tassert.Error(t, len(result.Tokens) == 2, "expected both valid and invalid tokens after cleanup")
	tassert.Error(t, !r.contains("expired"), "expired token should have been removed")
}

//
// node join secrets
//

const (
	tstJoinSecret = "0123456789abcdef0123456789abcdef"
	tstJoinBody   = `{"node":"t1"}`
	tstJoinTime   = "1755561600"
)

func TestLoadNodeJoinSecret(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secret")
	tassert.CheckFatal(t, os.WriteFile(path, []byte(" secret\n"), 0o400))
	secret, err := loadNodeJoinSecret(path)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(secret) == " secret", "unexpected secret %q", secret)
	for _, mode := range []os.FileMode{0o440, 0o404, 0o622} {
		tassert.CheckFatal(t, os.Chmod(path, mode))
		_, err = loadNodeJoinSecret(path)
		tassert.Errorf(t, err != nil, "expected permissions %04o to fail", mode)
	}

	empty := filepath.Join(dir, "empty")
	tassert.CheckFatal(t, os.WriteFile(empty, nil, 0o400))
	_, err = loadNodeJoinSecret(empty)
	tassert.Errorf(t, err != nil, "expected empty secret to fail")
	_, err = loadNodeJoinSecret(filepath.Join(dir, "missing"))
	tassert.Errorf(t, err != nil, "expected missing secret to fail")
}

func TestNodeJoinSignatureKAT(t *testing.T) {
	var (
		secret = []byte(tstJoinSecret)
		body   = []byte(tstJoinBody)
	)
	for _, test := range []struct{ domain, want string }{
		{nodeJoinRequestHMACDomain, "a9NK5Ua2ZMix-krdfAcVdQDbBAafDfJP2BZ3C4kCN40"},
		{nodeJoinResponseHMACDomain, "kEBxqfZvidUz3s_VieJ3KaFmA19dl0ZKwrZQu36lhNQ"},
	} {
		t.Run(test.domain, func(t *testing.T) {
			got := nodeJoinSignature(test.domain, secret, body, tstJoinTime)
			tassert.Errorf(t, got == test.want, "wire format changed: expected %q, got %q", test.want, got)
		})
	}
}

// every field must be bound: flipping any one of them must change the proof
func TestNodeJoinSignatureBinding(t *testing.T) {
	var (
		secret = []byte(tstJoinSecret)
		body   = []byte(tstJoinBody)
		base   = nodeJoinSignature(nodeJoinRequestHMACDomain, secret, body, tstJoinTime)
	)
	for _, test := range []struct {
		name string
		sig  string
	}{
		{"domain", nodeJoinSignature(nodeJoinResponseHMACDomain, secret, body, tstJoinTime)},
		{"secret", nodeJoinSignature(nodeJoinRequestHMACDomain, []byte("other"), body, tstJoinTime)},
		{"body", nodeJoinSignature(nodeJoinRequestHMACDomain, secret, []byte(`{"node":"t2"}`), tstJoinTime)},
		{"timestamp", nodeJoinSignature(nodeJoinRequestHMACDomain, secret, body, "1755561601")},
	} {
		t.Run(test.name, func(t *testing.T) {
			tassert.Errorf(t, test.sig != base, "%s is not bound into the proof", test.name)
		})
	}

	// without separators, both tuples would produce the same "abcd" input
	a := nodeJoinSignature("a", secret, []byte("d"), "bc")
	b := nodeJoinSignature("ab", secret, []byte("d"), "c")
	tassert.Errorf(t, a != b, "field boundaries are ambiguous")
}

func TestVerifyNodeJoin(t *testing.T) {
	var (
		secret  = []byte(tstJoinSecret)
		body    = []byte(tstJoinBody)
		hdr     = make(http.Header, 2)
		maxSkew = 10 * time.Minute
	)
	signNodeJoin(nodeJoinRequestHMACDomain, secret, body, hdr)
	tassert.CheckFatal(t, verifyNodeJoin(nodeJoinRequestHMACDomain, secret, body, hdr, maxSkew))

	for _, test := range []struct {
		name   string
		secret []byte
		body   []byte
		hdr    http.Header
		want   error
	}{
		{name: "unsigned", secret: secret, body: body, hdr: http.Header{}, want: errJoinTimestamp},
		{name: "wrong secret", secret: []byte("wrong"), body: body, hdr: hdr, want: errJoinSignature},
		{name: "tampered body", secret: secret, body: []byte("other"), hdr: hdr, want: errJoinSignature},
		{name: "invalid timestamp", secret: secret, body: body, hdr: http.Header{
			apc.HdrJoinTime: []string{"invalid"}, apc.HdrJoinSig: hdr.Values(apc.HdrJoinSig),
		}, want: errJoinTimestamp},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := verifyNodeJoin(nodeJoinRequestHMACDomain, test.secret, test.body, test.hdr, maxSkew)
			tassert.Errorf(t, errors.Is(err, test.want), "expected %v, got %v", test.want, err)
		})
	}

	// a request proof must not verify as a response proof, and vice versa
	err := verifyNodeJoin(nodeJoinResponseHMACDomain, secret, body, hdr, maxSkew)
	tassert.Errorf(t, errors.Is(err, errJoinSignature), "expected reflected signature to fail, got %v", err)
	signNodeJoin(nodeJoinResponseHMACDomain, secret, body, hdr)
	tassert.CheckFatal(t, verifyNodeJoin(nodeJoinResponseHMACDomain, secret, body, hdr, maxSkew))

	// within the skew window, then outside it
	timestamp := strconv.FormatInt(time.Now().Add(-2*time.Minute).Unix(), 10)
	hdr.Set(apc.HdrJoinTime, timestamp)
	hdr.Set(apc.HdrJoinSig, nodeJoinSignature(nodeJoinRequestHMACDomain, secret, body, timestamp))
	tassert.CheckFatal(t, verifyNodeJoin(nodeJoinRequestHMACDomain, secret, body, hdr, maxSkew))

	timestamp = strconv.FormatInt(time.Now().Add(-2*maxSkew).Unix(), 10)
	hdr.Set(apc.HdrJoinTime, timestamp)
	hdr.Set(apc.HdrJoinSig, nodeJoinSignature(nodeJoinRequestHMACDomain, secret, body, timestamp))
	err = verifyNodeJoin(nodeJoinRequestHMACDomain, secret, body, hdr, maxSkew)
	tassert.Errorf(t, errors.Is(err, errJoinExpired), "expected expired timestamp, got %v", err)

	// a future timestamp within the window is accepted (clock skew cuts both ways)
	timestamp = strconv.FormatInt(time.Now().Add(2*time.Minute).Unix(), 10)
	hdr.Set(apc.HdrJoinTime, timestamp)
	hdr.Set(apc.HdrJoinSig, nodeJoinSignature(nodeJoinRequestHMACDomain, secret, body, timestamp))
	tassert.CheckFatal(t, verifyNodeJoin(nodeJoinRequestHMACDomain, secret, body, hdr, maxSkew))
}

//
// target access
//

// pub-net /v1/daemon: read-only and only when direct target access is permitted
func TestDaePubReadOnly(t *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodPost, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			w := _daePub(method, "")
			tassert.Fatalf(t, w.Code == http.StatusForbidden, "expected %s to be rejected, got status %d", method, w.Code)
		})
	}
}

func TestDaePubProxyMediation(t *testing.T) {
	tests := []struct {
		name               string
		clientAuthRequired bool
		intraRequestAuth   bool
		expectedCode       int
	}{
		{"no-auth", false, false, http.StatusOK},
		{"client-auth-required", true, false, http.StatusForbidden},
		{"intra-request-auth", false, true, http.StatusForbidden},
		{"both", true, true, http.StatusForbidden},
	}
	orig := cmn.GCO.Get().Auth
	t.Cleanup(func() { _setAuth(&orig) })

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_setAuth(&cmn.AuthConf{
				ClientAuthRequired: test.clientAuthRequired,
				IntraCluster:       &cmn.IntraClusterConf{RequestAuth: test.intraRequestAuth},
			})

			w := _daePub(http.MethodGet, apc.WhatSnode)
			tassert.Fatalf(t, w.Code == test.expectedCode,
				"(client_auth_required=%t, intra_cluster.request_auth=%t): expected status %d, got %d",
				test.clientAuthRequired, test.intraRequestAuth, test.expectedCode, w.Code)

			if test.expectedCode != http.StatusForbidden {
				return
			}
			herr := &cmn.ErrHTTP{}
			tassert.CheckFatal(t, jsoniter.Unmarshal(w.Body.Bytes(), herr))
			tassert.Fatalf(t, herr.Message == errDirectTargetAccess.Error(),
				"expected %q, got %q", errDirectTargetAccess, herr.Message)
		})
	}
}

func _setAuth(auth *cmn.AuthConf) {
	config := cmn.GCO.BeginUpdate()
	config.Auth = *auth
	cmn.GCO.CommitUpdate(config)
	cmn.Rom.Set(&config.ClusterConfig)
}

func TestSmapVoteSecret(t *testing.T) {
	const secret = "smapvote-test-secret"

	co := mockTarget.owner.config
	t.Cleanup(func() { mockTarget.owner.config = co })
	tco := &configOwner{globalFpath: filepath.Join(t.TempDir(), "config")}
	mockTarget.owner.config = tco

	get := func(net reqNet) *cluMeta {
		t.Helper()
		q := url.Values{apc.QparamWhat: []string{apc.WhatSmapVote}}
		req := httptest.NewRequest(http.MethodGet, apc.URLPathDae.S+"?"+q.Encode(), http.NoBody)
		w := httptest.NewRecorder()
		mockTarget.htrun.httpdaeget(w, withReqNet(req, net), q, mockTarget)
		tassert.Fatalf(t, !strings.Contains(w.Body.String(), secret), "secret in %s response", reqNetName(net))
		if net != reqNetCtrl {
			tassert.Fatalf(t, w.Code == http.StatusForbidden, "expected status 403, got %d", w.Code)
			return nil
		}
		tassert.Fatalf(t, w.Code == http.StatusOK, "expected status 200, got %d", w.Code)
		cm := &cluMeta{}
		tassert.CheckFatal(t, jsoniter.Unmarshal(w.Body.Bytes(), cm))
		return cm
	}
	tassert.Fatalf(t, get(reqNetCtrl).Config == nil, "unexpected config before initialization")

	clone := &globalConfig{ClusterConfig: cmn.GCO.Get().ClusterConfig}
	clone.UUID, clone.Version = cos.GenUUID(), 2
	clone.Auth.Signature = &cmn.AuthSignatureConf{Method: "HS256", Key: secret}
	tassert.CheckFatal(t, tco.persist(clone, nil))
	get(reqNetPub)
	get(reqNetData)
	cfg := get(reqNetCtrl).Config
	tassert.Fatalf(t, cfg != nil && cfg.Auth.Signature != nil, "missing auth signature")
	sig := cfg.Auth.Signature
	tassert.Fatalf(t, sig.Method == "HS256" && sig.Key == "", "expected HMAC method without key")

	// primary startup and same-cluster force-join
	local, err := tco.get()
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, local.Auth.Signature.Key == secret, "persisted key changed")
	prev := &cmn.Config{ClusterConfig: local.ClusterConfig}
	prev.Version--
	next := cfg.smapVoteConfig(prev)
	tassert.Fatalf(t, next.Version == cfg.Version && next.Auth.Signature.Key == secret, "lost version or local key")
	tassert.Fatalf(t, cfg.Auth.Signature.Key == "", "force-join would forward the local key")

	// force-join to a different cluster with an independently provisioned key
	const dstKey = "destination-test-key"
	t.Setenv(env.AisAuthPublicKey, "")
	t.Setenv(env.AisAuthSecretKey, dstKey)
	prev.UUID = cos.GenUUID()
	next = cfg.smapVoteConfig(prev)
	tassert.Fatalf(t, next.Auth.Signature.Key == "", "unexpected key in destination config")
	provider, err := tok.NewStaticKeyProvider(&next.Auth)
	tassert.CheckFatal(t, err)
	key, err := provider.ResolveKey(t.Context(), jwt.New(jwt.SigningMethodHS256))
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, bytes.Equal(key.([]byte), []byte(dstKey)), "expected destination key from environment")

	clone.Auth.Signature = &cmn.AuthSignatureConf{Method: "RS256", Key: "test-public-key"}
	tassert.CheckFatal(t, tco.persist(clone, nil))
	cfg = get(reqNetCtrl).Config
	tassert.Fatalf(t, cfg != nil && cfg.Auth.Signature != nil && *cfg.Auth.Signature == *clone.Auth.Signature,
		"RSA public key changed")
}

// what=bmd&renamedlb=<bucket>: intra-control only, from a target, to the primary
func TestRenamedLBIntraTarget(t *testing.T) {
	p := newTestProxy(t, false /*requestAuthConfigured*/)
	tsi := newTestSnode(t)
	psi := newSnode("p2", apc.Proxy)

	smap := p.owner.smap.get().clone()
	smap.Tmap = meta.NodeMap{tsi.ID(): tsi}
	smap.Pmap[psi.ID()] = psi
	p.owner.smap.put(smap)

	get := func(net reqNet, sender *meta.Snode) int {
		q := url.Values{apc.QparamWhat: []string{apc.WhatBMD}, whatRenamedLB: []string{"renamed"}}
		req := httptest.NewRequest(http.MethodGet, apc.URLPathDae.S+"?"+q.Encode(), http.NoBody)
		if sender != nil {
			req.Header.Set(apc.HdrSenderID, sender.ID())
			req.Header.Set(apc.HdrSenderName, sender.Name())
		}
		req = req.WithContext(context.WithValue(req.Context(), keyReqNet, net))
		w := httptest.NewRecorder()
		p.httpdaeget(w, req, q)
		return w.Code
	}

	for _, test := range []struct {
		name   string
		net    reqNet
		sender *meta.Snode
		status int
	}{
		{"public", reqNetPub, tsi, http.StatusForbidden},
		{"intra-data", reqNetData, tsi, http.StatusForbidden},
		{"proxy-sender", reqNetCtrl, psi, http.StatusForbidden}, // incl. public request via /v1/reverse
		{"no-sender", reqNetCtrl, nil, http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			code := get(test.net, test.sender)
			tassert.Fatalf(t, code == test.status, "expected status %d, got %d", test.status, code)
		})
	}

	// renamed bucket: uname (see cmn.Bck.MakeUname) or name only (older targets)
	t.Run("uname", func(t *testing.T) {
		for _, b := range []cmn.Bck{
			{Name: "renamed", Provider: apc.AIS},
			{Name: "renamed", Provider: apc.AIS, Ns: cmn.Ns{Name: "ns"}},
		} {
			bck, err := renamedLB(string(b.MakeUname("")))
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, bck.Bucket().Equal(&b), "expected %s, got %s", b.Cname(""), bck.Cname(""))
		}
		bck, err := renamedLB("renamed")
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, bck.Bucket().Equal(&cmn.Bck{Name: "renamed", Provider: apc.AIS}), "legacy name-only: got %s", bck.Cname(""))

		remais := cmn.Bck{Name: "renamed", Provider: apc.AIS, Ns: cmn.Ns{UUID: "uuid", Name: "ns"}}
		_, err = renamedLB(string(remais.MakeUname("")))
		tassert.Fatalf(t, err != nil, "expected error for %s", remais.Cname(""))
	})

	// target sender, non-primary: target retries (with updated Smap)
	t.Run("non-primary", func(t *testing.T) {
		smap := p.owner.smap.get().clone()
		smap.Primary = psi
		p.owner.smap.put(smap)
		code := get(reqNetCtrl, tsi)
		tassert.Fatalf(t, code == http.StatusServiceUnavailable, "expected status %d, got %d", http.StatusServiceUnavailable, code)
	})
}

// public /v1/reverse/daemon: relay supported node-level requests and nothing else
func TestReversePubAllowed(t *testing.T) {
	p := newTestProxy(t, false /*requestAuthConfigured*/)
	tsi := newTestSnode(t)
	smap := p.owner.smap.get().clone()
	smap.Tmap = meta.NodeMap{tsi.ID(): tsi}
	p.owner.smap.put(smap)

	rt := &revRecorder{}
	rawURL := tsi.URL(cmn.NetIntraControl)
	u, err := url.Parse(rawURL)
	tassert.CheckFatal(t, err)
	rproxy := httputil.NewSingleHostReverseProxy(u)
	rproxy.Transport = rt
	p.rproxy.nodes.Store(tsi.ID(), &singleRProxy{rp: rproxy, u: rawURL})

	type revReq struct {
		method, item, what string
		msg                *apc.ActMsg
		body               string
		status             int
	}
	var (
		// expected public API, independent of revPub* allowlists
		expectedWhat = [...]string{
			apc.WhatNodeConfig, apc.WhatSmap, apc.WhatBMD, apc.WhatSnode, apc.WhatLog,
			apc.WhatNodeStats, apc.WhatNodeStatsAndStatus, apc.WhatMetricNames, apc.WhatSysInfo,
			apc.WhatMountpaths, apc.WhatDiskRWUtilCap, apc.WhatRemoteAIS,
			apc.WhatSoftwareVersion, apc.WhatCertificate,
		}
		expectedActions = [...]string{apc.ActResetConfig, apc.ActRotateLogs, apc.ActResetStats}
		allowed         = []revReq{
			{method: http.MethodPut, body: ` {"action":"shutdown","action":"reset-stats","value":false} `},
			{method: http.MethodPut, body: `{"action":"shutdown","ACTION":"reset-stats","value":false}`},
			{method: http.MethodPut, body: `{"act\u0069on":"reset-stats","value":false}`},
			{method: http.MethodPut, body: `{"action":"reset-stats","value":{"action":"shutdown","nested":[1,{"x":true}]}}`},
			{method: http.MethodPut, item: apc.ActSetConfig},
			{method: http.MethodPut, item: apc.Mountpaths, msg: &apc.ActMsg{Action: apc.ActMountpathEnable, Value: "/tmp/mp"}},
			{method: http.MethodPost, item: apc.Mountpaths, msg: &apc.ActMsg{Action: apc.ActMountpathRescan, Value: "/tmp/mp"}},
			{method: http.MethodDelete, item: apc.Mountpaths, msg: &apc.ActMsg{Action: apc.ActMountpathDetach, Value: "/tmp/mp"}},
		}
		denied = []revReq{
			{method: http.MethodPut, body: `{"action":"reset-stats","action":null,"value":false}`},
			{method: http.MethodPut, body: `{"action":"reset-stats","action":"shutdown"}`},
			{method: http.MethodPut, body: `{"action":"reset-stats","ACTION":"shutdown"}`},
			{method: http.MethodPut, body: `{"value":{"action":"reset-stats"}}`},
			{method: http.MethodPut, body: `{"action":123}`, status: http.StatusBadRequest},
			{method: http.MethodPut, body: `{"action":123,"action":"reset-stats"}`, status: http.StatusBadRequest},
			{method: http.MethodPut, body: `{"action":"reset-stats","value":[}`, status: http.StatusBadRequest},
			{method: http.MethodPut, body: `{"action":"reset-stats"} {}`, status: http.StatusBadRequest},
			// intra-cluster `what`s
			{method: http.MethodGet, what: apc.WhatSmapVote},
			{method: http.MethodGet, what: apc.WhatXactStats},
			{method: http.MethodGet, what: apc.WhatICBundle},
			{method: http.MethodGet},
			{method: http.MethodGet, item: "any", what: apc.WhatSmapVote},
			{method: http.MethodGet, item: apc.Mountpaths, what: apc.WhatSmap},
			// intra-cluster action messages
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActStartMaintenance}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActShutdownNode}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActShutdownCluster}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActDecommissionNode}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActDecommissionCluster}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActRmNodeUnsafe}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActReloadBackendCreds}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActClearLcache}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActXactStop}},
			{method: http.MethodPut, msg: &apc.ActMsg{Action: apc.ActSetConfig}},
			{method: http.MethodPut, msg: &apc.ActMsg{}},
			// intra-cluster URL path items
			{method: http.MethodPut, item: apc.Proxy + "/" + testProxyID},
			{method: http.MethodPut, item: apc.ActEnableBackend + "/" + apc.AWS + "/" + apc.Begin2PC},
			{method: http.MethodPut, item: apc.ActDisableBackend + "/" + apc.AWS + "/" + apc.Commit2PC},
			{method: http.MethodPut, item: apc.LoadX509},
			{method: http.MethodPost, item: apc.AdminJoin},
			{method: http.MethodPost, item: apc.ActPrimaryForce},
			{method: http.MethodPost},
			{method: http.MethodDelete},
		}
	)
	for _, what := range expectedWhat {
		allowed = append(allowed, revReq{method: http.MethodGet, what: what})
	}
	for _, action := range expectedActions {
		allowed = append(allowed, revReq{method: http.MethodPut, msg: &apc.ActMsg{Action: action, Value: false}})
	}

	do := func(rr *revReq) (*httptest.ResponseRecorder, []byte) {
		path := apc.URLPathReverseDae.S
		if rr.item != "" {
			path += "/" + rr.item
		}
		if rr.what != "" {
			path += "?" + url.Values{apc.QparamWhat: []string{rr.what}}.Encode()
		}
		body := []byte(rr.body)
		if rr.msg != nil {
			body = cos.MustMarshal(rr.msg)
		}
		req := httptest.NewRequest(rr.method, path, bytes.NewReader(body))
		req.Header.Set(apc.HdrNodeID, tsi.ID())
		req = req.WithContext(context.WithValue(req.Context(), keyReqNet, reqNetPub))
		w := httptest.NewRecorder()
		rt.reset()
		p.revPubHandler(w, req)
		return w, body
	}

	for i := range allowed {
		rr := &allowed[i]
		w, body := do(rr)
		tassert.Fatalf(t, w.Code == http.StatusOK, "%+v: expected status 200, got %d: %s", rr, w.Code, w.Body.String())
		reached, rbody := rt.get()
		tassert.Fatalf(t, reached, "%+v: not relayed", rr)
		tassert.Fatalf(t, bytes.Equal(rbody, body), "%+v: relayed body %q, expected %q", rr, rbody, body)
	}
	for i := range denied {
		rr := &denied[i]
		w, _ := do(rr)
		status := rr.status
		if status == 0 {
			status = http.StatusForbidden
		}
		tassert.Fatalf(t, w.Code == status, "%+v: expected status %d, got %d: %s", rr, status, w.Code, w.Body.String())
		reached, _ := rt.get()
		tassert.Fatalf(t, !reached, "%+v: relayed", rr)
	}
}

// records the relayed request (body included) and responds 200
type revRecorder struct {
	body    []byte
	mu      sync.Mutex
	reached bool
}

func (rt *revRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		req.Body.Close()
		body = b
	}
	rt.mu.Lock()
	rt.reached, rt.body = true, body
	rt.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

func (rt *revRecorder) reset() {
	rt.mu.Lock()
	rt.reached, rt.body = false, nil
	rt.mu.Unlock()
}

func (rt *revRecorder) get() (bool, []byte) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.reached, rt.body
}

func _daePub(method, what string) *httptest.ResponseRecorder {
	u := apc.URLPathDae.S
	if what != "" {
		u += "?" + url.Values{apc.QparamWhat: []string{what}}.Encode()
	}
	req := httptest.NewRequest(method, u, http.NoBody)
	req = req.WithContext(context.WithValue(req.Context(), keyReqNet, reqNetPub))

	w := httptest.NewRecorder()
	mockTarget.daePubHandler(w, req)
	return w
}

const (
	testTargetID  = "t1-verify"
	testPrimaryID = "p1-verify"
)

func newTestTarget(t *testing.T, auth *cmn.AuthConf) *target {
	t.Helper()

	orig := cmn.GCO.Get()
	t.Cleanup(func() {
		cmn.GCO.Put(orig)
		cmn.Rom.Set(&orig.ClusterConfig)
	})

	cos.InitShortID(0)

	config := cmn.GCO.BeginUpdate()
	config.Auth = *auth
	cmn.GCO.CommitUpdate(config)
	cmn.Rom.Set(&config.ClusterConfig)

	pub, priv, err := cos.GenerateNodeKeyPair()
	tassert.CheckFatal(t, err)

	tgt := newTarget(newConfigOwner(config))
	tgt.htrun.nodeKeyPair = cos.NewNodeKeyPair(priv, pub)
	tgt.si = &meta.Snode{}
	tgt.si.Init(testTargetID, apc.Target, pub)
	tgt.si.PubNet.URL = "http://target:8081"
	tgt.si.ControlNet.URL = "http://target:9081"

	ppub, _, err := cos.GenerateNodeKeyPair()
	tassert.CheckFatal(t, err)
	psi := &meta.Snode{}
	psi.Init(testPrimaryID, apc.Proxy, ppub)
	psi.PubNet.URL = "http://proxy:8080"
	psi.ControlNet.URL = "http://proxy:9080"

	smap := newSmap()
	smap.Tmap = meta.NodeMap{tgt.si.ID(): tgt.si}
	smap.Pmap = meta.NodeMap{psi.ID(): psi}
	smap.Primary = psi
	smap.Version = 1
	tgt.owner.smap = newSmapOwner(config, true /*isTarget*/)
	tgt.owner.smap.put(smap)

	tgt.htrun.svs.init()
	tgt.htrun.toggleSignVerify(cmn.Rom.SignVerifyEnabled())

	return tgt
}

// past the post-toggle grace window
func expireSignVerifyGrace(h *htrun) {
	cur := h.svs.cur.Load()
	h.svs.cur.Store(&_sv{on: cur.on, last: cur.last - int64(time.Hour)})
}

func forgedRedirect(method string) (*http.Request, *dpq) {
	u := &url.URL{Path: "/v1/objects/bck/obj", RawQuery: "pid=attacker&utm=1"}
	r := &http.Request{Method: method, URL: u, Header: http.Header{}}
	r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetPub))

	dpq := &dpq{}
	dpq.sys.pid = "attacker"
	dpq.sys.ptime = "1"
	return r, dpq
}

func TestObjVerbForgedRedirect(t *testing.T) {
	tests := []struct {
		name               string
		clientAuthRequired bool
		intraRequestAuth   bool
		expectedCode       int
	}{
		{"no-auth", false, false, 0},
		{"client-auth-required", true, false, 0},
		{"intra-request-auth", false, true, http.StatusUnauthorized},
		{"both", true, true, http.StatusUnauthorized},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tgt := newTestTarget(t, &cmn.AuthConf{
				ClientAuthRequired: test.clientAuthRequired,
				IntraCluster:       &cmn.IntraClusterConf{RequestAuth: test.intraRequestAuth},
			})
			expireSignVerifyGrace(&tgt.htrun)

			for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
				r, dpq := forgedRedirect(method)
				ecode, err := tgt.checkObjVerb(r, dpq)
				if test.expectedCode == 0 {
					tassert.Fatalf(t, err == nil, "%s: expected accept, got ecode=%d err=%v", method, ecode, err)
					continue
				}
				tassert.Fatalf(t, err != nil && ecode == test.expectedCode,
					"%s: expected ecode=%d, got ecode=%d err=%v", method, test.expectedCode, ecode, err)
			}
		})
	}
}

//
// intra-cluster sender headers
//

// newHTRunWithSmap creates a minimal htrun with a valid smap containing one proxy node.
func newHTRunWithSmap() *htrun {
	h := &htrun{}
	primaryID := "p-primary"
	h.si = newSnode(primaryID, apc.Proxy)

	config := cmn.GCO.BeginUpdate()
	cmn.GCO.CommitUpdate(config)

	h.owner.smap = newSmapOwner(config, false /*isTarget*/)
	smap := newSmap()
	smap.addProxy(h.si)
	smap.Primary = h.si
	h.owner.smap.put(smap)
	h.svs.init()
	return h
}

func TestSetIntraHdrs_ClearsRelayedSenderHdrs(t *testing.T) {
	spoofed := func() http.Header {
		hdr := http.Header{}
		hdr.Set(apc.HdrSenderID, "p-spoofed")
		hdr.Set(apc.HdrSenderName, "p[spoofed]")
		hdr.Set(apc.HdrSenderIsPrimary, "true")
		hdr.Set(apc.HdrSenderSmapVer, "99999")
		hdr.Set(apc.HdrSenderNonce, "42")
		hdr.Set(apc.HdrSenderSig, "not-a-signature")
		return hdr
	}

	// self is NOT primary; signing disabled and grace expired (svState.init),
	// so signIntra is skipped - exactly the window where a relayed signature would survive
	h := newHTRunWithSmap()
	tassert.Fatalf(t, !h.svs.sign(), "expecting sign() == false")

	smap := h.owner.smap.get().clone()
	other := newSnode("p-other", apc.Proxy)
	smap.addProxy(other)
	smap.Primary = other
	smap.Version++
	h.owner.smap.put(smap)
	smap = h.owner.smap.get()

	req := &http.Request{Header: spoofed()}
	h.setIntraHdrs(req, smap, true /*peer present*/)

	for _, tc := range []struct{ hdr, expected string }{
		{apc.HdrSenderID, h.SID()},
		{apc.HdrSenderName, h.si.Name()},
		{apc.HdrSenderIsPrimary, ""},
		{apc.HdrSenderSmapVer, smap.vstr},
		{apc.HdrSenderNonce, ""},
		{apc.HdrSenderSig, ""},
	} {
		got := req.Header.Get(tc.hdr)
		tassert.Errorf(t, got == tc.expected, "%s: got %q, expected %q", tc.hdr, got, tc.expected)
	}

	// and the legitimate primary case is not broken by the above
	hp := newHTRunWithSmap()
	reqp := &http.Request{Header: spoofed()}
	hp.setIntraHdrs(reqp, hp.owner.smap.get(), true /*peer present*/)
	got := reqp.Header.Get(apc.HdrSenderIsPrimary)
	tassert.Errorf(t, got == "true", "%s: got %q, expected %q", apc.HdrSenderIsPrimary, got, "true")
}

func TestProxyCtrlBodyLimit(t *testing.T) {
	p := &proxy{}
	for _, test := range []struct {
		name        string
		size, limit int
		status      int
	}{
		{"default-exact", cmn.MaxCtrlBodySize, cmn.MaxCtrlBodySize, http.StatusOK},
		{"default-over", cmn.MaxCtrlBodySize + 1, cmn.MaxCtrlBodySize, http.StatusRequestEntityTooLarge},
		{"large-allowed", 2 * cos.MiB, cmn.MaxLargeCtrlBodySize, http.StatusOK},
	} {
		for _, chunked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/chunked=%t", test.name, chunked), func(t *testing.T) {
				const envelope = `{"action":""}`
				body := `{"action":"` + strings.Repeat("x", test.size-len(envelope)) + `"}`
				r := httptest.NewRequest(http.MethodPost, apc.URLPathClu.S, strings.NewReader(body))
				if chunked {
					r.ContentLength = -1
				}
				r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetPub))
				w := httptest.NewRecorder()
				msg, err := p.readCtrlMsg(w, r, int64(test.limit))
				tassert.Fatalf(t, w.Code == test.status, "expected %d, got %d: %v", test.status, w.Code, err)
				if test.status == http.StatusOK {
					tassert.CheckFatal(t, err)
					tassert.Fatalf(t, len(msg.Action) == test.size-len(envelope), "truncated action")
				} else {
					tassert.Fatalf(t, cmn.IsErrReqBodyTooLarge(err), "lost body limit error: %v", err)
				}
			})
		}
	}
	t.Run("known-large-over", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, apc.URLPathClu.S, http.NoBody)
		r.ContentLength = cmn.MaxLargeCtrlBodySize + 1
		r.Body = io.NopCloser(iotest.ErrReader(errors.New("must not read")))
		r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetPub))
		w := httptest.NewRecorder()
		_, err := p.readCtrlMsg(w, r, cmn.MaxLargeCtrlBodySize)
		tassert.Fatalf(t, w.Code == http.StatusRequestEntityTooLarge && cmn.IsErrReqBodyTooLarge(err), "expected early rejection: %d, %v", w.Code, err)
	})
	t.Run("intra-unlimited", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, apc.URLPathClu.S, strings.NewReader(`{"action":"trusted"}`))
		r.ContentLength = -1
		r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetCtrl))
		msg, err := p.readCtrlMsg(httptest.NewRecorder(), r, 1)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, msg.Action == "trusted", "unexpected intra-cluster request")
	})
}

func TestProxyLimitRelayBody(t *testing.T) {
	p := &proxy{}
	t.Run("known-no-read", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPatch, "/v1/objects/bck/obj", http.NoBody)
		r.ContentLength = 10
		r.Body = io.NopCloser(iotest.ErrReader(errors.New("must not read")))
		tassert.CheckFatal(t, p.limitRelayBody(httptest.NewRecorder(), r))
	})
	t.Run("chunked-replay", func(t *testing.T) {
		const body = `{"action":"set-custom","value":{"key":"value"}}`
		r := httptest.NewRequest(http.MethodPatch, "/v1/objects/bck/obj", strings.NewReader(body))
		r.ContentLength = -1
		r.TransferEncoding = []string{"chunked"}
		r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetPub))
		tassert.CheckFatal(t, p.limitRelayBody(httptest.NewRecorder(), r))
		tassert.Fatalf(t, r.ContentLength == int64(len(body)) && len(r.TransferEncoding) == 0, "incorrect relay framing")
		got, err := io.ReadAll(r.Body)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, string(got) == body, "relay changed the control body")
	})
}

func TestReversePubBodyLimit(t *testing.T) {
	p := newTestProxy(t, false /*requestAuthConfigured*/)
	tsi := newTestSnode(t)
	smap := p.owner.smap.get().clone()
	smap.Tmap = meta.NodeMap{tsi.ID(): tsi}
	p.owner.smap.put(smap)
	rt := &revRecorder{}
	u, err := url.Parse(tsi.URL(cmn.NetIntraControl))
	tassert.CheckFatal(t, err)
	rproxy := httputil.NewSingleHostReverseProxy(u)
	rproxy.Transport = rt
	p.rproxy.nodes.Store(tsi.ID(), &singleRProxy{rp: rproxy, u: u.String()})

	for _, chunked := range []bool{false, true} {
		for _, large := range []bool{false, true} {
			t.Run(fmt.Sprintf("chunked=%t/large=%t", chunked, large), func(t *testing.T) {
				body := `{"key":"value"}`
				if large {
					body = strings.Repeat("x", cmn.MaxCtrlBodySize+1)
				}
				r := httptest.NewRequest(http.MethodPut, apc.URLPathReverseDae.Join(apc.ActSetConfig), strings.NewReader(body))
				if chunked {
					r.ContentLength = -1
					r.TransferEncoding = []string{"chunked"}
				}
				r.Header.Set(apc.HdrNodeID, tsi.ID())
				r = r.WithContext(context.WithValue(r.Context(), keyReqNet, reqNetPub))
				w := httptest.NewRecorder()
				rt.reset()
				p.revPubHandler(w, r)
				reached, got := rt.get()
				if large {
					tassert.Fatalf(t, w.Code == http.StatusRequestEntityTooLarge && !reached, "oversized request relayed: status=%d", w.Code)
				} else {
					tassert.Fatalf(t, w.Code == http.StatusOK && reached && string(got) == body, "control body not relayed intact: status=%d", w.Code)
				}
			})
		}
	}
}

func TestPrimaryConflictPing(t *testing.T) {
	p := newTestProxy(t, true)
	smap := p.owner.smap.get().clone()
	smap.addProxy(newSnode("member", apc.Proxy))
	smap.UUID, smap.Version = cos.GenUUID(), 42
	p.owner.smap.put(smap)
	p.startup.node.Store(1)
	p.startup.cluster.Store(1)
	for _, test := range []struct {
		net              reqNet
		id, primary, ver string
		status           int
	}{
		{reqNetCtrl, "former", "true", "41", http.StatusConflict},
		{reqNetCtrl, "former", "true", "42", http.StatusConflict},
		{reqNetCtrl, "former", "true", "43", http.StatusConflict},
		{reqNetCtrl, "former", "true", "bad", http.StatusConflict},
		{reqNetCtrl, "member", "true", "41", http.StatusConflict},
		{reqNetCtrl, "member", "true", "42", http.StatusConflict},
		{reqNetCtrl, "member", "true", "43", http.StatusConflict},
		{reqNetCtrl, "member", "true", "", http.StatusConflict},
		{reqNetCtrl, p.SID(), "true", "41", http.StatusOK},
		{reqNetCtrl, "former", "", "41", http.StatusOK},
		{reqNetCtrl, "member", "", "41", http.StatusOK},
		{reqNetCtrl, "member", "false", "41", http.StatusOK},
		{reqNetPub, "former", "true", "41", http.StatusOK},
	} {
		p.keepalive = &palive{keepalive: keepalive{hb: newHB(time.Hour)}}
		r := healthReq(test.net, "", test.id, smap.version())
		r.Header.Set(apc.HdrSenderIsPrimary, test.primary)
		if test.ver == "" {
			r.Header.Del(apc.HdrSenderSmapVer)
		} else {
			r.Header.Set(apc.HdrSenderSmapVer, test.ver)
		}
		w := httptest.NewRecorder()
		p.healthHandler(w, r)
		tassert.Fatalf(t, w.Code == test.status, "%+v: got %d %q", test, w.Code, w.Body.String())
		if w.Code == http.StatusConflict {
			tassert.Fatalf(t, isErrPrimaryConflict(cmn.Str2HTTPErr(w.Body.String())), "%+v: %s", test, w.Body)
			tassert.Fatalf(t, p.keepalive.timeToPing(test.id), "counted conflict from %s as a keepalive", test.id)
		}
	}

	// exclude startup probes, targets, and malformed identities
	for _, test := range []struct{ query, name string }{
		{apc.QparamAskPrimary + "=true", meta.Pname("member")},
		{"", meta.Tname("member")},
		{"", meta.Pname("mismatch")},
	} {
		r := healthReq(reqNetCtrl, test.query, "member", smap.version())
		r.Header.Set(apc.HdrSenderIsPrimary, "true")
		r.Header.Set(apc.HdrSenderName, test.name)
		w := httptest.NewRecorder()
		p.healthHandler(w, r)
		tassert.Fatalf(t, w.Code == http.StatusOK, "%+v: got %d", test, w.Code)
	}
}

//
// forwarding to the primary
//

func withReqNet(r *http.Request, net reqNet) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), keyReqNet, net))
}

func newForwardTest(t *testing.T) (*proxy, *meta.Snode, *smapX) {
	t.Helper()
	p, primary, smap := lsoTestNodes()
	lsoTestSigner(t, p)
	primary.PubNet.Init("http", "127.0.0.1", "8081")
	primary.SoftVersion = cmn.Ver5_3
	smap.Primary = primary
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false /*isTarget*/)
	p.owner.smap.put(smap)
	return p, primary, smap
}

// client request => non-primary => primary: same request, handled as public
func TestForwardToPrimary(t *testing.T) {
	const token = "Bearer client-token"
	p, primary, smap := newForwardTest(t)
	dst := &proxy{}
	dst.si, dst.owner.smap = primary, p.owner.smap

	// primary's public handlers
	var got *http.Request
	var gotBody []byte
	prev := g.netServ.pub
	t.Cleanup(func() { g.netServ.pub = prev })
	g.netServ.pub = &netServer{mux: mux.New(nil), reqNet: reqNetPub}
	g.netServ.pub.mux.HandleFunc("/", func(_ http.ResponseWriter, r *http.Request) {
		got = r
		gotBody, _ = io.ReadAll(r.Body)
	})

	u, err := url.Parse(primary.ControlNet.URL)
	tassert.CheckFatal(t, err)
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.Transport = lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Body == nil {
			r.Body = http.NoBody // as http.Server would
		}
		w := httptest.NewRecorder()
		dst.forwardHandler(w, withReqNet(r, reqNetCtrl))
		return w.Result(), nil
	})
	p.rproxy.nodes.Store(primary.ID(), &singleRProxy{rp: rp, u: u.String()})

	// pub-net: self-join and pre-5.3 primary
	var viaPub int
	p.rproxy.primary.url = primary.PubNet.URL
	p.rproxy.primary.rp = &httputil.ReverseProxy{
		Director: func(*http.Request) {},
		Transport: lsoRoundTrip(func(*http.Request) (*http.Response, error) {
			viaPub++
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}, nil
		}),
	}

	for _, tc := range []struct{ method, uri, body string }{
		{http.MethodPatch, "/v1/buckets/abc?provider=ais&namespace=%23ns", `{"action":"set-bprops"}`},
		{http.MethodPut, "/s3/abc?versioning", "<xml/>"},
		{http.MethodGet, "/v1/etl/a%2Fb/logs", ""},
		{http.MethodDelete, "/v1/tokens", `{"tokens":["x"]}`},
	} {
		for _, chunked := range []bool{false, true} {
			got = nil
			r := withReqNet(httptest.NewRequest(tc.method, tc.uri, strings.NewReader(tc.body)), reqNetPub)
			r.Header.Set(apc.HdrAuthorization, token)
			if chunked {
				r.ContentLength = -1
			}
			w := httptest.NewRecorder()
			tassert.Fatal(t, p.forwardCP(w, r, nil, ""), "expected forwarded")
			tassert.Fatalf(t, w.Code == http.StatusOK && got != nil, "%s %s: %d %s", tc.method, tc.uri, w.Code, w.Body)
			tassert.Errorf(t, got.Method == tc.method && got.URL.RequestURI() == tc.uri && string(gotBody) == tc.body,
				"request changed: %s %s %q, want %+v", got.Method, got.URL.RequestURI(), gotBody, tc)
			tassert.Errorf(t, reqIsPub(got) && got.Header.Get(apc.HdrAuthorization) == token, "%s: must be public, with client's token", tc.uri)
			tassert.Errorf(t, got.Header.Get(apc.HdrSenderID) == "" && got.Header.Get(apc.HdrSenderSig) == "", "%s: sender headers", tc.uri)
		}
	}

	// missing bucket: forward the original download body after decoding it
	t.Run("download", func(t *testing.T) {
		const body = `{"type":"single", "bucket":{"name":"new-bucket","provider":"ais"}, "link":"https://example.com/obj"}`
		p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
		p.owner.bmd.put(newBucketMD())
		got = nil
		r := withReqNet(httptest.NewRequest(http.MethodPost, apc.URLPathDownload.S, strings.NewReader(body)), reqNetPub)
		r.ContentLength, r.TransferEncoding = -1, []string{"chunked"}
		w := httptest.NewRecorder()
		p.httpdlpost(w, r)
		tassert.Fatalf(t, got != nil && string(gotBody) == body, "download: %d %s, forwarded %q", w.Code, w.Body, gotBody)
		tassert.Errorf(t, got.ContentLength == int64(len(body)) && len(got.TransferEncoding) == 0,
			"content length %d, transfer encoding %v", got.ContentLength, got.TransferEncoding)
	})

	t.Run("remote-destination", func(t *testing.T) {
		const uri = "/v1/buckets/src?provider=ais"
		bmd := newBucketMD()
		bmd.add(meta.NewBck("src", apc.AIS, cmn.NsGlobal), &cmn.Bprops{Access: apc.AccessAll})
		p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
		p.owner.bmd.put(bmd)
		p.remais.RemAisVec = meta.RemAisVec{Ver: 1, A: []*meta.RemAis{{Alias: "remais", UUID: "remote"}}}
		for _, tc := range []struct {
			method, action string
			handler        http.HandlerFunc
		}{
			{http.MethodPost, apc.ActCopyObjects, p.httpbckpost},
			{http.MethodPut, apc.ActArchive, p.httpbckput},
		} {
			value := `"tobck":{"name":"dst","provider":"ais","namespace":{"uuid":"remais"}},"objnames":["obj"]`
			if tc.action == apc.ActArchive {
				value += `,"archname":"dst.tar"`
			}
			body := `{"action":"` + tc.action + `","value":{` + value + `}}`
			got = nil
			r := withReqNet(httptest.NewRequest(tc.method, uri, strings.NewReader(body)), reqNetPub)
			r.ContentLength, r.TransferEncoding = -1, []string{"chunked"}
			w := httptest.NewRecorder()
			tc.handler(w, r)
			tassert.Fatalf(t, got != nil && len(gotBody) > 0, "%s: %d %s, forwarded %q", tc.action, w.Code, w.Body, gotBody)
			tassert.Errorf(t, got.URL.RequestURI() == uri, "%s: source changed to %s", tc.action, got.URL)
			var want, msg apc.ActMsg
			tassert.CheckFatal(t, jsoniter.Unmarshal([]byte(body), &want))
			tassert.CheckFatal(t, jsoniter.Unmarshal(gotBody, &msg))
			tassert.Errorf(t, reflect.DeepEqual(msg, want), "unexpected action: %s", gotBody)
			tassert.Errorf(t, got.ContentLength == int64(len(gotBody)) && len(got.TransferEncoding) == 0,
				"content length %d, transfer encoding %v", got.ContentLength, got.TransferEncoding)
		}
	})

	// chunked action message: decoded and re-sent with its exact (signed) length
	r := withReqNet(httptest.NewRequest(http.MethodPut, apc.URLPathClu.S, http.NoBody), reqNetPub)
	r.ContentLength, r.TransferEncoding = -1, []string{"chunked"}
	msg := &apc.ActMsg{Action: apc.ActRotateLogs}
	p.forwardCP(httptest.NewRecorder(), r, msg, "")
	tassert.Errorf(t, got.ContentLength == int64(len(cos.MustMarshal(msg))) && len(got.TransferEncoding) == 0,
		"content length %d, transfer encoding %v", got.ContentLength, got.TransferEncoding)
	tassert.Errorf(t, viaPub == 0, "%d requests via pub-net", viaPub)

	// ingress forwards to the old primary during handover
	t.Run("primary-change", func(t *testing.T) {
		t.Cleanup(func() { dst.owner.smap, viaPub = p.owner.smap, 0 })
		forward := func() int {
			got = nil
			w := httptest.NewRecorder()
			r := withReqNet(httptest.NewRequest(http.MethodGet, apc.URLPathClu.S, http.NoBody), reqNetPub)
			p.forwardCP(w, r, nil, "")
			return w.Code
		}
		tassert.Fatal(t, forward() == http.StatusOK && got != nil, "expected public dispatch")

		next := smap.clone()
		next.Primary = newSnode("next", apc.Proxy)
		next.Primary.SoftVersion = "5.2" // even the pub-net fallback must not relay
		next.Primary.PubNet.Init("http", "127.0.0.1", "8082")
		next.addProxy(next.Primary)
		dst.owner.smap = newSmapOwner(cmn.GCO.Get(), false /*isTarget*/)
		dst.owner.smap.put(next)
		dst.rproxy.primary.url = next.Primary.PubNet.URL
		dst.rproxy.primary.rp = p.rproxy.primary.rp

		// demoted after accepting the request, before forwardCP
		w := httptest.NewRecorder()
		dst.forwardCP(w, got, nil, "")
		tassert.Errorf(t, w.Code == http.StatusServiceUnavailable && viaPub == 0, "after dispatch: %d, relayed %d", w.Code, viaPub)

		// already demoted when the next request arrives
		code := forward()
		tassert.Errorf(t, code == http.StatusServiceUnavailable && got == nil, "before dispatch: %d", code)
	})

	// node-originated: never forwarded, except self-join
	got = nil
	w := httptest.NewRecorder()
	p.forwardCP(w, withReqNet(httptest.NewRequest(http.MethodDelete, apc.URLPathCluDaemon.Join("t1"), http.NoBody), reqNetCtrl), nil, "")
	tassert.Errorf(t, w.Code == http.StatusServiceUnavailable && got == nil && viaPub == 0, "self-remove: %d", w.Code)
	p.forwardCP(httptest.NewRecorder(), withReqNet(httptest.NewRequest(http.MethodPost, apc.URLPathCluAutoReg.S, http.NoBody), reqNetCtrl), nil, "")
	tassert.Errorf(t, viaPub == 1 && got == nil, "self-join: expected pub-net")

	primary.SoftVersion = "5.2"
	p.forwardCP(httptest.NewRecorder(), withReqNet(httptest.NewRequest(http.MethodGet, "/v1/etl", http.NoBody), reqNetPub), nil, "")
	tassert.Errorf(t, viaPub == 2 && got == nil, "pre-5.3 primary: expected pub-net")

	// not forwarded by a proxy
	tsi := newSnode("t-sender", apc.Target)
	smap.Tmap[tsi.ID()] = tsi
	unknown := newSnode("p-unknown", apc.Proxy)
	r = withReqNet(httptest.NewRequest(http.MethodPut, apc.URLPathForward.S+"/v1/cluster", http.NoBody), reqNetCtrl)
	r.Header.Set(apc.HdrSenderID, unknown.ID())
	w = httptest.NewRecorder()
	dst.forwardHandler(w, r)
	tassert.Errorf(t, w.Code == http.StatusServiceUnavailable && got == nil, "primary is starting up: %d", w.Code)

	dst.startup.cluster.Store(mono.NanoTime())
	for _, si := range []*meta.Snode{nil, tsi, primary, unknown} {
		r := withReqNet(httptest.NewRequest(http.MethodPut, apc.URLPathForward.S+"/v1/cluster", http.NoBody), reqNetCtrl)
		if si != nil {
			r.Header.Set(apc.HdrSenderID, si.ID())
			r.Header.Set(apc.HdrSenderName, si.Name())
		}
		w := httptest.NewRecorder()
		dst.forwardHandler(w, r)
		tassert.Errorf(t, w.Code >= http.StatusBadRequest && got == nil, "sender %v: %d", si, w.Code)
	}
}

func TestSetConfigDecodeError(t *testing.T) {
	p := newTestProxy(t, false)
	p.owner.rmd = newRMDOwner(cmn.GCO.Get())
	p.startup.cluster.Store(mono.NanoTime())

	for _, tc := range []struct{ body, want string }{
		{`{"action":"set-config","value":{"auth":{"signature":{"key":"test-secret"`, "invalid cluster action JSON"},
		{`{"action":"set-config","value":{"auth":{"signature":{"key":["test-secret"]}}}}`, "invalid set-config value"},
	} {
		for _, net := range []reqNet{reqNetPub, reqNetCtrl} {
			r := httptest.NewRequest(http.MethodPut, apc.URLPathClu.S, strings.NewReader(tc.body))
			w := httptest.NewRecorder()
			p.cluputMsg(w, withReqNet(r, net))
			tassert.Errorf(t, w.Code == http.StatusBadRequest && strings.Contains(w.Body.String(), tc.want),
				"%s: expected %q, status %d", reqNetName(net), tc.want, w.Code)
			tassert.Errorf(t, !strings.Contains(w.Body.String(), "test-secret"), "config value in error response")
		}
	}
}

func TestProxyCtrlRequiresSender(t *testing.T) {
	h := newHTRunWithSmap()
	p := &proxy{}
	p.si, p.owner.smap = h.si, h.owner.smap
	for _, tc := range []struct {
		handler      http.HandlerFunc
		method, path string
	}{
		{p.cluCtrlHandler, http.MethodGet, apc.URLPathClu.S},
		{p.cluCtrlHandler, http.MethodPut, apc.URLPathClu.S},
		{p.cluCtrlHandler, http.MethodDelete, apc.URLPathCluDaemon.Join("t1")},
		{p.daeCtrlHandler, http.MethodPut, apc.URLPathDae.S},
		{p.daeCtrlHandler, http.MethodPost, apc.URLPathDaeAdminJoin.S},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{"action":"rotate-logs"}`))
		r = withReqNet(r, reqNetCtrl)
		w := httptest.NewRecorder()
		tc.handler(w, r)
		tassert.Errorf(t, w.Code == http.StatusBadRequest && strings.Contains(w.Body.String(), errNotIntraControl.Error()),
			"%s %s: %d %s", tc.method, tc.path, w.Code, w.Body)
	}
}

func TestProxyDaeCtrlGet(t *testing.T) {
	p := newTestProxy(t, true /*requestAuthConfigured*/)
	p.owner.config = &configOwner{globalFpath: filepath.Join(t.TempDir(), "config")}
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	p.owner.etl = newEtlMDOwnerPrx(cmn.GCO.Get())
	p.owner.rmd = newRMDOwner(cmn.GCO.Get())
	p.startup.cluster.Store(mono.NanoTime())
	peer := newSnode("p2", apc.Proxy)
	smap := p.owner.smap.get().clone()
	smap.UUID = cos.GenUUID()
	smap.Pmap[peer.ID()] = peer
	p.owner.smap.put(smap)

	get := func(what, ready string, sender *meta.Snode) *httptest.ResponseRecorder {
		q := url.Values{apc.QparamWhat: []string{what}}
		r := httptest.NewRequest(http.MethodGet, apc.URLPathDae.S+"?"+q.Encode(), http.NoBody)
		if ready != "" {
			r.Header.Set(apc.HdrReadyToJoinClu, ready)
		}
		if sender != nil {
			r.Header.Set(apc.HdrSenderID, sender.ID())
			r.Header.Set(apc.HdrSenderName, sender.Name())
		}
		w := httptest.NewRecorder()
		p.daeCtrlHandler(w, withReqNet(r, reqNetCtrl))
		return w
	}
	for _, what := range append(revPubWhat[:], apc.WhatSmapVote, "", "unknown") {
		w := get(what, "", nil)
		tassert.Errorf(t, w.Code == http.StatusBadRequest && strings.Contains(w.Body.String(), errNotIntraControl.Error()),
			"what=%q: %d %s", what, w.Code, w.Body)
	}

	// only the initial force-join readiness check has no sender
	w := get(apc.WhatSmap, "true", nil)
	tassert.Errorf(t, w.Code == http.StatusOK, "ready: %d %s", w.Code, w.Body)
	w = get(apc.WhatSmap, "false", nil)
	tassert.Errorf(t, w.Code == http.StatusBadRequest, "not ready: %d", w.Code)
	w = get(apc.WhatSmap, "", peer)
	tassert.Errorf(t, w.Code == http.StatusOK, "peer: %d %s", w.Code, w.Body)

	// proxies may be joining, or restarted and not signing yet
	expireSignVerifyGrace(&p.htrun)
	p.startup.cluster.Store(1)
	joining := newSnode("p3", apc.Proxy)
	target := newSnode("t1", apc.Target)
	for _, what := range []string{apc.WhatSnode, apc.WhatSmapVote} {
		w = get(what, "true", nil)
		tassert.Errorf(t, w.Code == http.StatusBadRequest, "what=%q: %d", what, w.Code)
		w = get(what, "", target)
		tassert.Errorf(t, w.Code == http.StatusBadRequest, "what=%q: %d", what, w.Code)
		for _, sender := range []*meta.Snode{peer, joining} {
			w = get(what, "", sender)
			tassert.Errorf(t, w.Code == http.StatusOK && w.Body.Len() > 0, "%s: what=%q: %d %s", sender, what, w.Code, w.Body)
		}
	}
	// all other queries: known senders are subject to the usual signature checks
	w = get(apc.WhatBMD, "", peer)
	tassert.Errorf(t, w.Code == http.StatusUnauthorized, "unsigned peer: %d", w.Code)
}

// first touch of a bucket named only in the batch body, before the primary supports intra-control forwarding
func TestForwardGetBatch(t *testing.T) {
	const body = `{"in":[{"objname":"obj","bucket":"new-bucket","provider":"aws"}]}`
	p, primary, _ := newForwardTest(t)
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	p.owner.bmd.put(newBucketMD())
	var got []byte
	p.rproxy.primary.url = primary.PubNet.URL
	p.rproxy.primary.rp = &httputil.ReverseProxy{
		Director: func(*http.Request) {},
		Transport: lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
			var err error
			got, err = io.ReadAll(r.Body)
			tassert.CheckFatal(t, err)
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}, nil
		}),
	}
	for _, ver := range []string{"", "5.2"} {
		primary.SoftVersion = ver
		for _, chunked := range []bool{false, true} {
			got = nil
			r := withReqNet(httptest.NewRequest(http.MethodGet, "/v1/ml/moss", strings.NewReader(body)), reqNetPub)
			if chunked {
				r.ContentLength, r.TransferEncoding = -1, []string{"chunked"}
			}
			w := httptest.NewRecorder()
			p.httpmlget(w, r)
			tassert.Errorf(t, w.Code == http.StatusOK && string(got) == body,
				"primary %q, chunked %t: %d %s, forwarded %q", ver, chunked, w.Code, w.Body, got)
		}
	}
}

// the primary already added the bucket; ingress is one BMD revision behind
func TestForwardObjFirstTouch(t *testing.T) {
	const token = "Bearer client-token"
	p, primary, _ := newForwardTest(t)
	p.keepalive = &palive{p: p, keepalive: keepalive{hb: newHB(time.Second)}}
	p.owner.bmd = newBMDOwnerPrx(cmn.GCO.Get(), &p.pagecache)
	p.owner.bmd.put(newBucketMD())

	dst := plTestProxy()
	dst.si, dst.owner.smap = primary, p.owner.smap
	bmd := newBucketMD()
	bmd.add(meta.NewBck("bucket", apc.AWS, cmn.NsGlobal), &cmn.Bprops{Access: apc.AcePUT})
	dst.owner.bmd.put(bmd)

	config, prevConfig := cmn.GCO.Clone(), cmn.GCO.Get()
	config.Timeout.MaxKeepalive = 0 // do not wait
	cmn.Rom.Set(&config.ClusterConfig)
	t.Cleanup(func() { cmn.Rom.Set(&prevConfig.ClusterConfig) })

	var calls int
	prev := g.client
	t.Cleanup(func() { g.client = prev })
	tr := lsoRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		tassert.Fatalf(t, r.Method == http.MethodPost && r.URL.Path == apc.URLPathForward.S, "unexpected %s %s", r.Method, r.URL)
		tassert.Fatal(t, r.Header.Get(apc.HdrAuthorization) == token, "missing client token")
		w := httptest.NewRecorder()
		dst.forwardHandler(w, withReqNet(r, reqNetCtrl))
		if calls == 3 {
			config.Timeout.MaxKeepalive = cos.Duration(10 * time.Second)
			cmn.Rom.Set(&config.ClusterConfig)
			time.AfterFunc(cos.PollSleepShort, func() { p.owner.bmd.put(bmd) }) // metasync in progress
		}
		return w.Result(), nil
	})
	client := &http.Client{Transport: tr, Timeout: time.Minute}
	g.client.control, g.client.cplane, g.client.maxkalive, g.client.data = client, client, client, client

	for _, tc := range []struct {
		perms apc.AccessAttrs
		code  int
	}{
		{apc.AceAPPEND, http.StatusForbidden},
		{apc.AcePUT, http.StatusServiceUnavailable}, // no local BMD update
		{apc.AcePUT, http.StatusOK},
		{apc.AcePUT, http.StatusOK}, // warm
	} {
		body := strings.NewReader("object payload")
		path := apc.URLPathObjects.Join("bucket", "object")
		r := httptest.NewRequest(http.MethodPut, path, body)
		r = withReqNet(r, reqNetPub)
		r.Header.Set(apc.HdrAuthorization, token)
		w := httptest.NewRecorder()
		args := bctx{p: p, w: w, r: r, bck: meta.NewBck("bucket", apc.AWS, cmn.NsGlobal), perms: tc.perms}
		bck, err := args.initAndTry()
		tassert.Fatalf(t, w.Code == tc.code && (err == nil) == (tc.code == http.StatusOK), "got %d (%v), expected %d", w.Code, err, tc.code)
		if err == nil {
			tassert.Fatal(t, bck.Props != nil && w.Body.Len() == 0, "expected local continuation")
		}
		tassert.Fatal(t, int64(body.Len()) == body.Size() && r.URL.Path == path, "object request changed")
	}
	tassert.Fatalf(t, calls == 3, "expected three forwarded initAndTry calls, got %d", calls)
}
