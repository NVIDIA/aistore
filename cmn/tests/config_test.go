// Package test provides tests for common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package tests_test

import (
	"crypto/tls"
	"net/url"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/tools/tassert"

	jsoniter "github.com/json-iterator/go"
)

var (
	validIssUrls   = []string{"https://localhost:8080"}
	invalidIssUrls = []string{"invalid-scheme"}
)

func TestMergeBackendOnDemand(t *testing.T) {
	prev := &cmn.AdaptiveToSet{RateLimitBaseToSet: cmn.RateLimitBaseToSet{MaxTokens: apc.Ptr(20)}, OnDemand: apc.Ptr(true)}
	override := &cmn.ConfigToSet{RateLimit: &cmn.RateLimitConfToSet{Backend: prev}}
	update := &cmn.AdaptiveToSet{RateLimitBaseToSet: cmn.RateLimitBaseToSet{Enabled: apc.Ptr(true)}, OnDemand: apc.Ptr(false)}
	override.Merge(&cmn.ConfigToSet{RateLimit: &cmn.RateLimitConfToSet{Backend: update}})
	if *prev.OnDemand || !*prev.Enabled || *prev.MaxTokens != 20 {
		t.Fatalf("merged override: %s", cos.MustMarshal(override))
	}
}

func TestRateLimitBackendModes(t *testing.T) {
	for _, tc := range []struct {
		enabled, onDemand, invalid bool
	}{
		{},
		{enabled: true},
		{onDemand: true},
		{enabled: true, onDemand: true, invalid: true},
	} {
		var c cmn.RateLimitConf
		c.Backend.Enabled, c.Backend.OnDemand = tc.enabled, tc.onDemand
		err := c.Validate()
		tassert.Fatalf(t, (err != nil) == tc.invalid, "enabled=%t on_demand=%t: %v", tc.enabled, tc.onDemand, err)
	}
}

func TestAdaptiveOnDemandJSON(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		want    bool
		invalid bool
	}{
		{name: "old-metadata-defaults-to-false", payload: `{}`},
		{name: "explicit-false", payload: `{"on_demand":false}`},
		{name: "explicit-true", payload: `{"on_demand":true}`, want: true},
		{name: "reject-string", payload: `{"on_demand":"true"}`, invalid: true},
		{name: "reject-number", payload: `{"on_demand":1}`, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var current cmn.Adaptive
			err := cos.JSON.Unmarshal([]byte(tc.payload), &current)
			if tc.invalid {
				tassert.Fatalf(t, err != nil, "accepted invalid boolean: %s", tc.payload)
				return
			}
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, current.OnDemand == tc.want, "unexpected on_demand: %+v", current)
			var previous struct {
				cmn.RateLimitBase
				NumRetries int `json:"num_retries"`
			}
			err = cos.JSON.Unmarshal(cos.MustMarshal(current), &previous)
			tassert.Fatalf(t, (err != nil) == tc.want, "old decoder compatibility mismatch: %v", err)
			var update cmn.AdaptiveToSet
			tassert.CheckFatal(t, cos.JSON.Unmarshal([]byte(tc.payload), &update))
			if tc.payload == `{}` {
				tassert.Fatalf(t, update.OnDemand == nil, "omitted update must preserve the current value")
			} else {
				tassert.Fatalf(t, update.OnDemand != nil && *update.OnDemand == tc.want, "explicit update lost its value")
			}
		})
	}
}

func TestConfigTestEnv(t *testing.T) {
	oldConfig := cmn.GCO.Get()
	defer func() {
		cmn.GCO.BeginUpdate()
		cmn.GCO.CommitUpdate(oldConfig)
	}()

	confPath := filepath.Join(thisFileDir(t), "configs", "config.json")
	localConfPath := filepath.Join(thisFileDir(t), "configs", "confignet.json")
	newConfig := cmn.Config{}
	err := cmn.LoadConfig(confPath, localConfPath, apc.Proxy, &newConfig)
	tassert.CheckFatal(t, err)
}

func TestBackendConfValidateProviders(t *testing.T) {
	t.Run("legacy ht ignored", func(t *testing.T) {
		conf := cmn.BackendConf{
			Conf: map[string]any{
				"ht":    map[string]any{},
				apc.AWS: map[string]any{},
			},
			Providers: map[string]cmn.Ns{"ht": cmn.NsGlobal},
		}
		if err := conf.Validate(); err != nil {
			t.Fatal(err)
		}
		if _, ok := conf.Conf["ht"]; ok {
			t.Error("legacy ht configuration was not removed")
		}
		if _, ok := conf.Providers["ht"]; ok {
			t.Error("legacy ht provider was registered")
		}
		if ns, ok := conf.Providers[apc.AWS]; !ok || ns != cmn.NsGlobal {
			t.Errorf("AWS provider not preserved: %+v", conf.Providers)
		}
	})

	t.Run("unknown rejected", func(t *testing.T) {
		conf := cmn.BackendConf{Conf: map[string]any{"unknown": map[string]any{}}}
		if err := conf.Validate(); err == nil || !strings.Contains(err.Error(), "unknown backend provider") {
			t.Fatalf("expected unknown-provider error, got %v", err)
		}
	})
}

func TestConfigFSPaths(t *testing.T) {
	var (
		oldConfig     = cmn.GCO.Get()
		confPath      = filepath.Join(thisFileDir(t), "configs", "config.json")
		localConfPath = filepath.Join(thisFileDir(t), "configs", "configmpaths.json")
	)
	defer func() {
		cmn.GCO.BeginUpdate()
		cmn.GCO.CommitUpdate(oldConfig)
	}()

	var localConf cmn.LocalConfig
	_, err := jsp.LoadMeta(localConfPath, &localConf)
	tassert.CheckFatal(t, err)
	newConfig := cmn.Config{}
	err = cmn.LoadConfig(confPath, localConfPath, apc.Target, &newConfig)
	tassert.CheckFatal(t, err)

	mpaths := localConf.FSP.Paths
	tassert.Fatalf(t, len(newConfig.FSP.Paths) == len(mpaths), "mountpath count %v != %v", len(newConfig.FSP.Paths), len(mpaths))
	for p := range mpaths {
		tassert.Fatalf(t, newConfig.FSP.Paths.Contains(p), "%q not in config FSP", p)
	}
}

func thisFileDir(t *testing.T) string {
	_, filename, _, ok := runtime.Caller(1)
	tassert.Fatalf(t, ok, "Taking path of a file failed")
	return filepath.Dir(filename)
}

func TestChunksConfValidate(t *testing.T) {
	tests := []struct {
		name           string
		in             cmn.ChunksConf
		wantErr        bool
		wantChunkSize  cos.SizeIEC
		wantMaxMono    cos.SizeIEC
		wantCheckpoint int
	}{
		{
			// the prod-cluster panic scenario: legacy seed file or untouched bucket
			// where AutoEnabled is off and ChunkSize was never set. The validator
			// must normalize ChunkSize to ChunkSizeDflt so the > MaxMonolithicSize
			// safety branch in putObject() can never see a zero.
			name:          "auto-disabled, zero chunk_size backfilled",
			in:            cmn.ChunksConf{ObjSizeLimit: 0, ChunkSize: 0, MaxMonolithicSize: 0},
			wantChunkSize: cmn.ChunkSizeDflt,
			wantMaxMono:   cmn.MaxMonolithicSize,
		},
		{
			name:          "auto-enabled, zero chunk_size backfilled",
			in:            cmn.ChunksConf{ObjSizeLimit: 64 * cos.MiB, ChunkSize: 0, MaxMonolithicSize: 0},
			wantChunkSize: cmn.ChunkSizeDflt,
			wantMaxMono:   cmn.MaxMonolithicSize,
		},
		{
			name:          "auto-disabled, explicit chunk_size preserved",
			in:            cmn.ChunksConf{ObjSizeLimit: 0, ChunkSize: 2 * cos.GiB, MaxMonolithicSize: 0},
			wantChunkSize: 2 * cos.GiB,
			wantMaxMono:   cmn.MaxMonolithicSize,
		},
		{
			// range check must apply even when auto-chunking is disabled
			name:    "auto-disabled, chunk_size below min rejected",
			in:      cmn.ChunksConf{ObjSizeLimit: 0, ChunkSize: cmn.ChunkSizeMin / 2, MaxMonolithicSize: 0},
			wantErr: true,
		},
		{
			name:    "auto-disabled, chunk_size above max rejected",
			in:      cmn.ChunksConf{ObjSizeLimit: 0, ChunkSize: cmn.ChunkSizeMax + 1, MaxMonolithicSize: 0},
			wantErr: true,
		},
		{
			name:    "auto-enabled, chunk_size above max rejected",
			in:      cmn.ChunksConf{ObjSizeLimit: 64 * cos.MiB, ChunkSize: cmn.ChunkSizeMax + 1, MaxMonolithicSize: 0},
			wantErr: true,
		},
		{
			// MPU checkpoints regardless of auto-chunking; values stored while unvalidated get clamped
			name:           "auto-disabled, checkpoint_every above max clamped",
			in:             cmn.ChunksConf{ObjSizeLimit: 0, CheckpointEvery: 65536},
			wantChunkSize:  cmn.ChunkSizeDflt,
			wantMaxMono:    cmn.MaxMonolithicSize,
			wantCheckpoint: 1024,
		},
		{
			name:          "auto-disabled, negative checkpoint_every clamped",
			in:            cmn.ChunksConf{ObjSizeLimit: 0, CheckpointEvery: -1},
			wantChunkSize: cmn.ChunkSizeDflt,
			wantMaxMono:   cmn.MaxMonolithicSize,
		},
		{
			name:           "auto-disabled, checkpoint_every in range preserved",
			in:             cmn.ChunksConf{ObjSizeLimit: 0, CheckpointEvery: 1024},
			wantChunkSize:  cmn.ChunkSizeDflt,
			wantMaxMono:    cmn.MaxMonolithicSize,
			wantCheckpoint: 1024,
		},
		{
			name:    "auto-enabled, checkpoint_every above max rejected",
			in:      cmn.ChunksConf{ObjSizeLimit: 64 * cos.MiB, CheckpointEvery: 65536},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.in
			err := c.Validate()
			if tt.wantErr {
				tassert.Fatalf(t, err != nil, "expected error, got nil; result=%+v", c)
				return
			}
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, c.ChunkSize == tt.wantChunkSize,
				"chunk_size: want %d, got %d", tt.wantChunkSize, c.ChunkSize)
			tassert.Fatalf(t, c.MaxMonolithicSize == tt.wantMaxMono,
				"max_monolithic_size: want %d, got %d", tt.wantMaxMono, c.MaxMonolithicSize)
			tassert.Fatalf(t, c.CheckpointEvery == tt.wantCheckpoint,
				"checkpoint_every: want %d, got %d", tt.wantCheckpoint, c.CheckpointEvery)
		})
	}
}

func TestChunksConfColdReaders(t *testing.T) {
	for _, tc := range []struct {
		in, want int
		fail     bool
	}{
		{in: 0, want: cmn.ColdReadersDflt}, // default, not normalized
		{in: 1, want: 1},                   // no parallel range reads
		{in: 8, want: 8},
		{in: cmn.ColdReadersMax, want: cmn.ColdReadersMax},
		{in: -1, fail: true},
		{in: cmn.ColdReadersMax + 1, fail: true},
	} {
		// validated regardless of auto-chunking
		for _, osl := range []cos.SizeIEC{0, 64 * cos.MiB} {
			c := cmn.ChunksConf{ObjSizeLimit: osl, ColdReaders: tc.in}
			err := c.Validate()
			if tc.fail {
				tassert.Fatalf(t, err != nil, "cold_readers=%d (objsize_limit=%d): expected error", tc.in, osl)
				continue
			}
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, c.ColdReaders == tc.in, "cold_readers=%d: changed to %d", tc.in, c.ColdReaders)
			tassert.Fatalf(t, c.NumColdReaders() == tc.want, "cold_readers=%d: want %d readers, got %d", tc.in, tc.want, c.NumColdReaders())
		}
	}
}

func TestChunksConfChunkSizeFor(t *testing.T) {
	const (
		chunkSize = 32 * cos.KiB
		softLimit = 64 * cos.MiB
		hardLimit = cos.GiB
	)
	tests := []struct {
		name string
		conf cmn.ChunksConf
		size int64
		want int64
	}{
		{name: "unknown size", conf: cmn.ChunksConf{ObjSizeLimit: softLimit, ChunkSize: chunkSize, MaxMonolithicSize: hardLimit}, size: -1},
		{name: "at hard limit", conf: cmn.ChunksConf{ChunkSize: chunkSize, MaxMonolithicSize: hardLimit}, size: hardLimit},
		{name: "above hard limit", conf: cmn.ChunksConf{ChunkSize: chunkSize, MaxMonolithicSize: hardLimit}, size: hardLimit + 1, want: chunkSize},
		{name: "below soft limit", conf: cmn.ChunksConf{ObjSizeLimit: softLimit, ChunkSize: chunkSize, MaxMonolithicSize: hardLimit}, size: softLimit - 1},
		{name: "at soft limit", conf: cmn.ChunksConf{ObjSizeLimit: softLimit, ChunkSize: chunkSize, MaxMonolithicSize: hardLimit}, size: softLimit, want: chunkSize},
	}
	for _, test := range tests {
		got := test.conf.ChunkSizeFor(test.size)
		tassert.Fatalf(t, got == test.want, "%s: expected %d, got %d", test.name, test.want, got)
	}
}

func TestValidateMpath(t *testing.T) {
	mpaths := []string{
		"tmp", // not absolute path
		"/",   // root
	}
	for _, mpath := range mpaths {
		_, err := cmn.ValidateMpath(mpath)
		if err == nil {
			t.Errorf("validation of invalid mountpath: %q succeeded", mpath)
		}
	}
}

func TestAuthConfValidateFailure(t *testing.T) {
	tests := []struct {
		auth cmn.AuthConf
		desc string
	}{
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: nil, OIDC: nil}, desc: "no provided validation config"},
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: &cmn.AuthSignatureConf{Key: "key"}, OIDC: nil}, desc: "missing method"},
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: &cmn.AuthSignatureConf{Key: "key", Method: "wrong"}, OIDC: nil}, desc: "invalid method"},
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: &cmn.AuthSignatureConf{Key: "key", Method: "HS256"}, OIDC: &cmn.OIDCConf{AllowedIssuers: validIssUrls}}, desc: "both configs set"},
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: nil, OIDC: &cmn.OIDCConf{AllowedIssuers: invalidIssUrls}}, desc: "invalid allowed issuer"},
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: nil, OIDC: &cmn.OIDCConf{AllowedIssuers: []string{}}}, desc: "missing allowed issuers"},
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: nil, OIDC: &cmn.OIDCConf{AllowedIssuers: validIssUrls, JWKSCacheConf: &cmn.JWKSCacheConf{MinBackgroundRefresh: cos.Duration(time.Second)}}}, desc: "min_refresh_interval too small"},
		{auth: cmn.AuthConf{ClientAuthRequired: true, Signature: nil, OIDC: &cmn.OIDCConf{AllowedIssuers: validIssUrls, JWKSCacheConf: &cmn.JWKSCacheConf{MinRotationRefresh: cos.Duration(500 * time.Millisecond)}}}, desc: "min_rotation_refresh too small"},
	}
	for _, tt := range tests {
		if err := tt.auth.Validate(); err == nil {
			t.Errorf("AuthConf.Validate() should have errored [%s] for %#v", tt.desc, tt.auth)
		}
	}
}

func TestAuthConfValidateSuccess(t *testing.T) {
	const joinSecretPath = "/var/run/secrets/ais/node-join"

	tests := []struct {
		auth cmn.AuthConf
		desc string
	}{
		{
			auth: cmn.AuthConf{
				ClientAuthRequired: true,
				Signature:          &cmn.AuthSignatureConf{Key: "key", Method: "HS256"},
			},
			desc: "valid signature",
		},
		{
			auth: cmn.AuthConf{
				ClientAuthRequired: true,
				OIDC:               &cmn.OIDCConf{AllowedIssuers: validIssUrls},
			},
			desc: "valid OIDC",
		},
		{
			auth: cmn.AuthConf{
				ClientAuthRequired: true,
				OIDC: &cmn.OIDCConf{
					AllowedIssuers: validIssUrls,
					JWKSCacheConf: &cmn.JWKSCacheConf{
						MinBackgroundRefresh: cos.Duration(10 * time.Minute),
					},
				},
			},
			desc: "valid OIDC with custom background refresh",
		},
		{
			auth: cmn.AuthConf{
				ClientAuthRequired: true,
				OIDC: &cmn.OIDCConf{
					AllowedIssuers: validIssUrls,
					JWKSCacheConf: &cmn.JWKSCacheConf{
						MinRotationRefresh: cos.Duration(5 * time.Second),
					},
				},
			},
			desc: "valid OIDC with custom rotation refresh",
		},
		{
			auth: cmn.AuthConf{},
			desc: "not required",
		},
		{
			auth: cmn.AuthConf{
				IntraCluster: &cmn.IntraClusterConf{
					NodeJoinSecretPath: joinSecretPath,
				},
			},
			desc: "node-join secret path configured",
		},
	}

	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			if err := tt.auth.Validate(); err != nil {
				t.Errorf("AuthConf.Validate() for %#v raised unexpected error: %v", tt.auth, err)
			}
		})
	}

	intra := &cmn.IntraClusterConf{NodeJoinSecretPath: joinSecretPath}
	tassert.CheckFatal(t, (&cmn.AuthConf{IntraCluster: intra}).Validate())
	tassert.Fatalf(t, intra.NonceWindow.D() == time.Minute, "unexpected node-join nonce window %v", intra.NonceWindow)
	intra.NonceWindow = cos.Duration(11 * time.Minute)
	tassert.Errorf(t, (&cmn.AuthConf{IntraCluster: intra}).Validate() != nil, "expected invalid node-join nonce window")
}

func TestAuthConfFieldRename(t *testing.T) {
	var auth cmn.AuthConf
	err := jsoniter.Unmarshal([]byte(`{"enabled":true,"cluster_key":{"enabled":true}}`), &auth)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, auth.ClientAuthRequired && auth.IntraCluster.RequestAuth, "failed to decode legacy auth config: %+v", auth)
	b, err := jsoniter.Marshal(auth)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, !strings.Contains(string(b), `"enabled"`), "marshaled legacy auth field: %s", b)
	var reloaded cmn.AuthConf
	tassert.CheckFatal(t, jsoniter.Unmarshal(b, &reloaded))
	tassert.Fatalf(t, reloaded.ClientAuthRequired && reloaded.IntraCluster.RequestAuth,
		"failed legacy config round trip: %+v", reloaded)

	var intra cmn.AuthConf
	err = jsoniter.Unmarshal([]byte(`{"intra_cluster":{"enabled":true}}`), &intra)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, intra.IntraCluster.RequestAuth, "failed to decode legacy intra-cluster config: %+v", intra)

	err = jsoniter.Unmarshal([]byte(`{"enabled":true,"client_auth_required":false,"intra_cluster":{"enabled":true,"request_auth":false,"node_join_secret_path":"/etc/ais/join-secret"}}`), &auth)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, !auth.ClientAuthRequired && !auth.IntraCluster.RequestAuth && auth.IntraCluster.NodeJoinSecretPath == "/etc/ais/join-secret",
		"explicit auth fields must take precedence: %+v", auth)

	var update cmn.ConfigToSet
	err = update.FillFromKVS([]string{"auth.client_auth_required=true", "auth.intra_cluster.request_auth=true", "auth.intra_cluster.node_join_secret_path=/etc/ais/join-secret"})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, *update.Auth.ClientAuthRequired && *update.Auth.IntraCluster.RequestAuth && *update.Auth.IntraCluster.NodeJoinSecretPath == "/etc/ais/join-secret",
		"failed to parse renamed auth fields: %+v", update.Auth)
	// [backward compatibility] pre-5.0 dotted names, key-value flavor
	legacy := cmn.ConfigToSet{}
	err = legacy.FillFromKVS([]string{
		"auth.enabled=false", "auth.cluster_key.enabled=true", "auth.cluster_key.nonce_window=2m",
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, legacy.Auth.ClientAuthRequired != nil && !*legacy.Auth.ClientAuthRequired,
		"legacy auth.enabled must map to client_auth_required: %+v", legacy.Auth)
	tassert.Fatalf(t, legacy.Auth.IntraCluster.RequestAuth != nil && *legacy.Auth.IntraCluster.RequestAuth,
		"legacy auth.cluster_key.enabled must map to request_auth: %+v", legacy.Auth.IntraCluster)
	tassert.Fatalf(t, legacy.Auth.IntraCluster.NonceWindow.D() == 2*time.Minute,
		"legacy auth.cluster_key.nonce_window must map through: %+v", legacy.Auth.IntraCluster)

	// ditto, query flavor (api.SetClusterConfig; e.g. a v4.x CLI)
	legacyQ := cmn.ConfigToSet{}
	err = legacyQ.FillFromQuery(url.Values{
		"auth.cluster_key.enabled":      []string{"true"},
		"auth.cluster_key.nonce_window": []string{"2m"},
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, *legacyQ.Auth.IntraCluster.RequestAuth && legacyQ.Auth.IntraCluster.NonceWindow.D() == 2*time.Minute,
		"query flavor must resolve legacy names: %+v", legacyQ.Auth.IntraCluster)

	// (unlike the JSON flavor, where IntraClusterConf.UnmarshalJSON does accept it)
	err = (&cmn.ConfigToSet{}).FillFromKVS([]string{"auth.intra_cluster.enabled=true"})
	tassert.Fatalf(t, err != nil, "the never-released intra_cluster.enabled must not be aliased")

	auth = cmn.AuthConf{}
	err = jsoniter.Unmarshal([]byte(`{"intra_cluster":{"self_join_auth":true,"node_join_secret_path":"/etc/ais/join-secret"}}`), &auth)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, auth.NodeJoinSecretPath() == "/etc/ais/join-secret",
		"the never-released self_join_auth must be ignored, not aliased: %+v", auth.IntraCluster)
}

func TestAuthSignatureConf_ValidMethods(t *testing.T) {
	conf := cmn.AuthSignatureConf{}
	got := conf.ValidMethods()
	wantAll := []string{"HMAC", "HS256", "HS384", "HS512", "RSA", "RS256", "RS384", "RS512"}
	for _, m := range wantAll {
		tassert.Errorf(t, strings.Contains(got, m), "ValidMethods missing %s", m)
	}
}

func TestAuthSignatureConf_IsHMAC(t *testing.T) {
	tests := []struct {
		method string
		want   bool
	}{
		{"HMAC", true},
		{"HS256", true},
		{"HS384", true},
		{"hs512", true},
		{"RSA", false},
		{"foobar", false},
	}
	for _, tt := range tests {
		conf := cmn.AuthSignatureConf{Method: tt.method}
		tassert.Errorf(t, conf.IsHMAC() == tt.want, "IsHMAC(%q) = %v, want %v", tt.method, conf.IsRSA(), tt.want)
	}
}

func TestAuthSignatureConf_IsRSA(t *testing.T) {
	tests := []struct {
		method string
		want   bool
	}{
		{"RSA", true},
		{"RS256", true},
		{"RS384", true},
		{"rs512", true},
		{"HMAC", false},
		{"foobar", false},
	}
	for _, tt := range tests {
		conf := cmn.AuthSignatureConf{Method: tt.method}
		tassert.Errorf(t, conf.IsRSA() == tt.want, "IsRSA(%q) = %v, want %v", tt.method, conf.IsRSA(), tt.want)
	}
}

func TestHTTPConfValidateTLS(t *testing.T) {
	const (
		crt = "crt.pem"
		key = "key.pem"
	)

	tests := []struct {
		name    string
		http    cmn.HTTPConf
		wantErr bool
	}{
		{name: "HTTPS without certs", http: cmn.HTTPConf{UseHTTPS: true}, wantErr: true},
		{name: "HTTPS with certs", http: cmn.HTTPConf{UseHTTPS: true, TLSConf: cmn.TLSConf{Certificate: crt, CertKey: key}}},
		{name: "HTTPS with crt only", http: cmn.HTTPConf{UseHTTPS: true, TLSConf: cmn.TLSConf{Certificate: crt}}, wantErr: true},
		{name: "HTTPS with key only", http: cmn.HTTPConf{UseHTTPS: true, TLSConf: cmn.TLSConf{CertKey: key}}, wantErr: true},
		{name: "not HTTPS (yet) with certs", http: cmn.HTTPConf{TLSConf: cmn.TLSConf{Certificate: crt, CertKey: key}}},
		{name: "pub fully unset", http: cmn.HTTPConf{}},
		{name: "pub auth knobs without certs", http: cmn.HTTPConf{Pub: &cmn.TLSConf{ClientAuthTLS: int(tls.RequireAndVerifyClientCert)}}, wantErr: true},
		{name: "pub CA without certs", http: cmn.HTTPConf{Pub: &cmn.TLSConf{ClientCA: "ca.pem"}}, wantErr: true},
		{name: "pub cert without key", http: cmn.HTTPConf{Pub: &cmn.TLSConf{Certificate: crt}}, wantErr: true},
		{name: "alt_tls_dns_name", http: cmn.HTTPConf{AltDNSName: "ais.example.com"}},
		{name: "alt_tls_dns_name with port", http: cmn.HTTPConf{AltDNSName: "ais.example.com:51080"}, wantErr: true},
		{name: "alt_tls_dns_name with newline", http: cmn.HTTPConf{AltDNSName: "ais.example.com\n"}, wantErr: true},
		{name: "alt_tls_dns_name with empty label", http: cmn.HTTPConf{AltDNSName: "ais..example.com"}, wantErr: true},
		{name: "alt_tls_dns_name uppercase", http: cmn.HTTPConf{AltDNSName: "AIS.example.com"}, wantErr: true},
		{name: "alt_tls_dns_name wildcard", http: cmn.HTTPConf{AltDNSName: "*.example.com"}, wantErr: true},
		{name: "alt_tls_dns_name leading hyphen", http: cmn.HTTPConf{AltDNSName: "-ais.example.com"}, wantErr: true},
		{name: "alt_tls_dns_name label too long", http: cmn.HTTPConf{AltDNSName: strings.Repeat("a", 64) + ".example.com"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.http.Validate()
			if tt.wantErr {
				tassert.Fatalf(t, err != nil, "expected error, got nil; http=%+v", tt.http)
				return
			}
			tassert.CheckFatal(t, err)
		})
	}
}

func TestL4ConfBufSize(t *testing.T) {
	tests := []struct {
		name    string
		size    int
		want    int
		wantErr bool
	}{
		{name: "OS autotuning", size: cmn.SndRcvBufAuto},
		{name: "AIS default", want: cmn.DefaultSndRcvBufferSize},
		{name: "explicit", size: 64 * cos.MiB, want: 64 * cos.MiB},
		{name: "invalid negative", size: -2, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := cmn.NetConf{L4: cmn.L4Conf{Proto: "tcp", SndRcvBufSize: tt.size}}
			err := conf.Validate()
			if tt.wantErr {
				tassert.Fatalf(t, err != nil, "expected error, got nil; size=%d", tt.size)
				return
			}
			tassert.CheckFatal(t, err)
			got := conf.L4.BufSize()
			tassert.Errorf(t, got == tt.want, "BufSize: got %d, expected %d", got, tt.want)
		})
	}
}

func TestTLSConfValidate(t *testing.T) {
	const (
		crt = "crt.pem"
		key = "key.pem"
		ca  = "ca.pem"
	)
	tests := []struct {
		name    string
		tls     cmn.TLSConf
		tag     string
		wantErr bool
	}{
		{name: "empty", tag: "net.http"},
		{name: "cert without key", tag: "net.http", tls: cmn.TLSConf{Certificate: crt}, wantErr: true},
		{name: "key without cert", tag: "net.http", tls: cmn.TLSConf{CertKey: key}, wantErr: true},

		// client_auth_tls <= RequireAnyClientCert(2): no verification, CA not required
		// (existing client_auth_tls=2 deployments with empty client_ca_tls must survive upgrade)
		{name: "request cert without CA", tag: "net.http", tls: cmn.TLSConf{Certificate: crt, CertKey: key, ClientAuthTLS: int(tls.RequestClientCert)}},
		{name: "require-any without CA", tag: "net.http.pub", tls: cmn.TLSConf{Certificate: crt, CertKey: key, ClientAuthTLS: int(tls.RequireAnyClientCert)}},

		// client_auth_tls >= VerifyClientCertIfGiven(3): verification, CA required
		{name: "verify-if-given without CA", tag: "net.http", tls: cmn.TLSConf{Certificate: crt, CertKey: key, ClientAuthTLS: int(tls.VerifyClientCertIfGiven)}, wantErr: true},
		{name: "require-and-verify without CA", tag: "net.http.pub", tls: cmn.TLSConf{Certificate: crt, CertKey: key, ClientAuthTLS: int(tls.RequireAndVerifyClientCert)}, wantErr: true},
		{name: "require-and-verify with CA", tag: "net.http.pub", tls: cmn.TLSConf{Certificate: crt, CertKey: key, ClientCA: ca, ClientAuthTLS: int(tls.RequireAndVerifyClientCert)}},

		{name: "client_auth_tls out of range (negative)", tag: "net.http", tls: cmn.TLSConf{Certificate: crt, CertKey: key, ClientAuthTLS: -1}, wantErr: true},
		{name: "client_auth_tls out of range (high)", tag: "net.http", tls: cmn.TLSConf{Certificate: crt, CertKey: key, ClientAuthTLS: int(tls.RequireAndVerifyClientCert) + 1}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.tls.Validate(tt.tag)
			if tt.wantErr {
				tassert.Fatalf(t, err != nil, "expected error, got nil; tls=%+v", tt.tls)
				return
			}
			tassert.CheckFatal(t, err)
		})
	}
}

func TestHTTPConfIterFieldsPubTLSPaths(t *testing.T) {
	http := cmn.HTTPConf{
		TLSConf: cmn.TLSConf{Certificate: "main.crt", CertKey: "main.key"},
		Pub:     &cmn.TLSConf{Certificate: "pub.crt", CertKey: "pub.key"},
	}
	want := map[string]any{
		"server_crt":     "main.crt",
		"server_key":     "main.key",
		"pub.server_crt": "pub.crt",
		"pub.server_key": "pub.key",
	}

	got := make(map[string]any)
	err := cmn.IterFields(http, func(tag string, field cmn.IterField) (error, bool) {
		got[tag] = field.Value()
		return nil, false
	})
	tassert.CheckFatal(t, err)
	for tag, wantVal := range want {
		tassert.Errorf(t, got[tag] == wantVal, "%s = %v, want %v", tag, got[tag], wantVal)
	}
}

func TestHTTPConfCopyPropsPubTLS(t *testing.T) {
	mainCrt, mainKey := "main.crt", "main.key"
	pubCrt, pubKey := "pub.crt", "pub.key"

	src := cmn.HTTPConfToSet{
		TLSConfToSet: &cmn.TLSConfToSet{
			Certificate: &mainCrt,
			CertKey:     &mainKey,
		},
		Pub: &cmn.TLSConfToSet{
			Certificate: &pubCrt,
			CertKey:     &pubKey,
		},
	}
	tests := []struct {
		name string
		pub  *cmn.TLSConf
	}{
		{name: "create pub"},
		{
			name: "update pub",
			pub:  &cmn.TLSConf{Certificate: "old-pub.crt", CertKey: "old-pub.key"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dst := cmn.HTTPConf{
				TLSConf: cmn.TLSConf{
					Certificate: "old.crt",
					CertKey:     "old.key",
				},
				Pub: tt.pub,
			}

			tassert.CheckFatal(t, cmn.CopyProps(src, &dst, apc.Cluster))
			tassert.Errorf(t, dst.Certificate == mainCrt, "main cert = %q, want %q", dst.Certificate, mainCrt)
			tassert.Errorf(t, dst.CertKey == mainKey, "main key = %q, want %q", dst.CertKey, mainKey)

			tassert.Fatalf(t, dst.Pub != nil, "expected pub TLS config to be allocated")
			tassert.Errorf(t, dst.Pub.Certificate == pubCrt, "pub cert = %q, want %q", dst.Pub.Certificate, pubCrt)
			tassert.Errorf(t, dst.Pub.CertKey == pubKey, "pub key = %q, want %q", dst.Pub.CertKey, pubKey)
		})
	}
}

func TestTLSConfEnabled(t *testing.T) {
	tests := []struct {
		name string
		tls  *cmn.TLSConf
		want bool
	}{
		{name: "empty", tls: &cmn.TLSConf{}, want: false},
		{name: "cert only", tls: &cmn.TLSConf{Certificate: "crt.pem"}, want: false},
		{name: "key only", tls: &cmn.TLSConf{CertKey: "key.pem"}, want: false},
		{name: "cert and key", tls: &cmn.TLSConf{Certificate: "crt.pem", CertKey: "key.pem"}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tassert.Errorf(t, tt.tls.Enabled() == tt.want, "Enabled() = %v, want %v", tt.tls.Enabled(), tt.want)
		})
	}
}

// TestLocalNetConfigValidate_NoOverlap verifies that different hostnames pass validation
func TestLocalNetConfigValidate_NoOverlap(t *testing.T) {
	tests := []struct {
		name                 string
		hostname             string
		hostnameIntraControl string
		hostnameIntraData    string
	}{
		{
			name:                 "IP addresses",
			hostname:             "192.0.2.1",
			hostnameIntraControl: "198.51.100.1",
			hostnameIntraData:    "203.0.113.1",
		},
		{
			name:                 "podDNS format",
			hostname:             "target-0-hostname.example.com",
			hostnameIntraControl: "target-0.target-svc.ns1.svc.cluster.local",
			hostnameIntraData:    "target-0.target-svc.ns1.svc.cluster.local",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contextConfig := &cmn.Config{}
			localNet := cmn.LocalNetConfig{
				Hostname:             tt.hostname,
				HostnameIntraControl: tt.hostnameIntraControl,
				HostnameIntraData:    tt.hostnameIntraData,
				Port:                 8080,
				PortIntraControl:     9080,
				PortIntraData:        10080,
			}
			err := localNet.Validate(contextConfig)
			tassert.CheckFatal(t, err)
		})
	}
}

// TestLocalNetConfigValidate_OverlappingHostDifferentPort verifies that same hostname
// with different ports produces a warning but no error (for hostNetwork deployments)
func TestLocalNetConfigValidate_OverlappingHostDifferentPort(t *testing.T) {
	tests := []struct {
		name     string
		hostname string // Used for all three: public, control, and data
	}{
		{
			name:     "IP address",
			hostname: "192.0.2.1",
		},
		{
			name:     "podDNS format (hostNetwork scenario)",
			hostname: "target-0.target-svc.ns.svc.cluster.local",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contextConfig := &cmn.Config{}
			localNet := cmn.LocalNetConfig{
				Hostname:             tt.hostname,
				HostnameIntraControl: tt.hostname, // Same as public
				HostnameIntraData:    tt.hostname, // Same as public
				Port:                 8080,
				PortIntraControl:     9080,  // Different port
				PortIntraData:        10080, // Different port
			}
			err := localNet.Validate(contextConfig)
			// Should NOT return an error - just warns
			tassert.CheckFatal(t, err)
		})
	}
}

// TestLocalNetConfigValidate_OverlappingHostAndPort verifies that same hostname
// AND same port produces an error
func TestLocalNetConfigValidate_OverlappingHostAndPort(t *testing.T) {
	tests := []struct {
		name     string
		hostname string
	}{
		{
			name:     "IP address",
			hostname: "192.0.2.1",
		},
		{
			name:     "podDNS format",
			hostname: "target-0.target-svc.ns.svc.cluster.local",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contextConfig := &cmn.Config{}
			localNet := cmn.LocalNetConfig{
				Hostname:             tt.hostname,
				HostnameIntraControl: tt.hostname,    // Same as public
				HostnameIntraData:    "198.51.100.1", // Different
				Port:                 8080,
				PortIntraControl:     8080, // Same port - should error!
				PortIntraData:        10080,
			}
			err := localNet.Validate(contextConfig)
			tassert.Fatalf(t, err != nil, "expected error when hostname and port overlap, got nil")
		})
	}
}

// TestLocalNetConfigValidate_OverlappingDataHostAndPort verifies that same hostname
// AND same port for data network produces an error
func TestLocalNetConfigValidate_OverlappingDataHostAndPort(t *testing.T) {
	tests := []struct {
		name     string
		hostname string
	}{
		{
			name:     "IP address",
			hostname: "192.0.2.1",
		},
		{
			name:     "podDNS format",
			hostname: "target-0.target-svc.ns.svc.cluster.local",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contextConfig := &cmn.Config{}
			localNet := cmn.LocalNetConfig{
				Hostname:             tt.hostname,
				HostnameIntraControl: "198.51.100.1",
				HostnameIntraData:    tt.hostname, // Same as public
				Port:                 8080,
				PortIntraControl:     9080,
				PortIntraData:        8080, // Same port - should error!
			}
			err := localNet.Validate(contextConfig)
			tassert.Fatalf(t, err != nil, "expected error when data hostname and port overlap, got nil")
		})
	}
}

// expecting TLSConf inline
func TestHTTPConfJSONFlat(t *testing.T) {
	legacy := []byte(`{"server_crt":"c.pem","server_key":"k.pem","client_ca_tls":"ca.pem","client_auth_tls":4,"use_https":true}`)
	var c cmn.HTTPConf
	tassert.CheckFatal(t, jsoniter.Unmarshal(legacy, &c))
	tassert.Fatalf(t, c.Certificate == "c.pem" && c.CertKey == "k.pem" && c.ClientCA == "ca.pem" && c.ClientAuthTLS == 4 && c.UseHTTPS,
		"promotion broken: %+v", c)
	b, _ := jsoniter.Marshal(c)
	tassert.Fatalf(t, !strings.Contains(string(b), `"tls"`), "unexpected nesting: %s", b)
}

func TestCksumConfValidateDefaults(t *testing.T) {
	var cluster cmn.CksumConf
	tassert.CheckFatal(t, cluster.Validate())
	tassert.Fatalf(t, cluster.Type == cos.ChecksumCesXxh,
		"cluster checksum type: got %q, expected %q",
		cluster.Type, cos.ChecksumCesXxh)

	var props cmn.CksumConf
	tassert.Fatalf(t, props.ValidateAsProps() != nil,
		"empty bucket-level checksum type must remain invalid")
}

func TestWritePolicyConfValidateDefaults(t *testing.T) {
	var c cmn.WritePolicyConf
	tassert.CheckFatal(t, c.Validate())

	tassert.Fatalf(t, c.Data == apc.WriteImmediate,
		"write_policy.data: got %q, expected %q", c.Data, apc.WriteImmediate)
	tassert.Fatalf(t, c.MD == apc.WriteImmediate,
		"write_policy.md: got %q, expected %q", c.MD, apc.WriteImmediate)
}

func TestUpdateClusterConfigSparseOverride(t *testing.T) {
	oldConfig := cmn.GCO.Get()
	defer func() {
		cmn.GCO.BeginUpdate()
		cmn.GCO.CommitUpdate(oldConfig)
	}()

	confPath := filepath.Join(thisFileDir(t), "configs", "config.json")
	localConfPath := filepath.Join(thisFileDir(t), "configs", "confignet.json")

	var config cmn.Config
	err := cmn.LoadConfig(confPath, localConfPath, apc.Proxy, &config)
	tassert.CheckFatal(t, err)

	// Simulate a freshly decoded sparse cluster config.
	config.Disk = nil

	toUpdate := &cmn.ConfigToSet{
		Disk: &cmn.DiskConfToSet{
			DiskUtilHighWM: apc.Ptr[int64](85),
		},
	}
	err = config.UpdateClusterConfig(
		toUpdate,
		apc.Daemon,
		cmn.CopyPropsOpts{IgnoreScope: true},
	)
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t, config.Disk != nil, "disk section remains nil")
	tassert.Fatalf(t, config.Disk.DiskUtilLowWM == 20,
		"disk low watermark: got %d, expected 20", config.Disk.DiskUtilLowWM)
	tassert.Fatalf(t, config.Disk.DiskUtilHighWM == 85,
		"disk high watermark: got %d, expected 85", config.Disk.DiskUtilHighWM)
	tassert.Fatalf(t, config.Disk.DiskUtilMaxWM == 95,
		"disk max watermark: got %d, expected 95", config.Disk.DiskUtilMaxWM)
}

func TestAuthNonceWindow(t *testing.T) {
	var auth cmn.AuthConf
	tassert.Fatalf(t, auth.NonceWindow() == time.Minute, "unexpected default %v", auth.NonceWindow())

	auth.IntraCluster = &cmn.IntraClusterConf{}
	tassert.Fatalf(t, auth.NonceWindow() == time.Minute, "unexpected zero-value default %v", auth.NonceWindow())

	auth.IntraCluster.NonceWindow = cos.Duration(2 * time.Minute)
	tassert.Fatalf(t, auth.NonceWindow() == 2*time.Minute, "unexpected configured value %v", auth.NonceWindow())
}

// request freshness has a timeout floor; node-join retains the configured window
func TestSignNonceWindow(t *testing.T) {
	for _, tc := range []struct {
		name   string
		intra  *cmn.IntraClusterConf
		cplane time.Duration
		want   time.Duration
	}{
		{"nil", nil, 2 * time.Second, time.Minute},
		{"unset", &cmn.IntraClusterConf{RequestAuth: true}, 2 * time.Second, time.Minute},
		{"configured", &cmn.IntraClusterConf{NonceWindow: cos.Duration(2 * time.Minute)}, 2 * time.Second, 2 * time.Minute},
		{"minimum", &cmn.IntraClusterConf{NonceWindow: cos.Duration(time.Millisecond)}, 100 * time.Millisecond, time.Second},
		{"cplane-floor", &cmn.IntraClusterConf{NonceWindow: cos.Duration(time.Second)}, 8 * time.Second, 4 * time.Second},
		{"default-floor", &cmn.IntraClusterConf{}, 4 * time.Minute, 2 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &cmn.Config{}
			c.Auth.IntraCluster = tc.intra
			c.Timeout.CplaneOperation = cos.Duration(tc.cplane)
			joinWindow := c.Auth.NonceWindow()
			tassert.Fatalf(t, cmn.SignNonceWindow(c) == tc.want, "expected %v, got %v", tc.want, cmn.SignNonceWindow(c))
			tassert.Fatalf(t, c.Auth.NonceWindow() == joinWindow, "request floor changed the node-join window")
		})
	}
}

func TestJoinTimeout(t *testing.T) {
	tconf := cmn.TimeoutConf{Startup: cos.Duration(time.Minute)}
	tassert.Fatalf(t, tconf.JoinTimeout() == 2*time.Minute, "unexpected zero-value default %v", tconf.JoinTimeout())

	tconf.JoinAtStartup = cos.Duration(5 * time.Minute)
	tassert.Fatalf(t, tconf.JoinTimeout() == 5*time.Minute, "unexpected configured value %v", tconf.JoinTimeout())
}

func TestChunksNeedsRechunk(t *testing.T) {
	chunks := func(objSizeLimit, maxMonolithic, chunkSize int64) cmn.ChunksConf {
		return cmn.ChunksConf{
			ObjSizeLimit:      cos.SizeIEC(objSizeLimit),
			MaxMonolithicSize: cos.SizeIEC(maxMonolithic),
			ChunkSize:         cos.SizeIEC(chunkSize),
		}
	}
	tests := []struct {
		name       string
		prev, next cmn.ChunksConf
		want       bool
		equal      bool
		raised     bool // chunking threshold raised (aborts running rechunk)
	}{
		{"no change", chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), false, true, false},
		{"lower max-monolithic w/ objsize-limit", chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), chunks(256*cos.MiB, 512*cos.GiB, 64*cos.MiB), false, true, false},
		{"lower max-monolithic w/o objsize-limit", chunks(0, cos.TiB, 64*cos.MiB), chunks(0, 512*cos.GiB, 64*cos.MiB), true, false, false},
		{"raise max-monolithic", chunks(0, 512*cos.GiB, 64*cos.MiB), chunks(0, cos.TiB, 64*cos.MiB), false, false, true},
		{"enable auto-chunking", chunks(0, cos.TiB, 64*cos.MiB), chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), true, false, false},
		{"enable auto-chunking at same boundary", chunks(0, cos.GiB, 64*cos.MiB), chunks(cos.GiB+1, cos.TiB, 64*cos.MiB), false, true, false},
		{"lower objsize-limit", chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), chunks(128*cos.MiB, cos.TiB, 64*cos.MiB), true, false, false},
		{"raise objsize-limit", chunks(128*cos.MiB, cos.TiB, 64*cos.MiB), chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), false, false, true},
		{"disable auto-chunking", chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), chunks(0, cos.TiB, 64*cos.MiB), false, false, true},
		{"change chunk size", chunks(256*cos.MiB, cos.TiB, 64*cos.MiB), chunks(256*cos.MiB, cos.TiB, 128*cos.MiB), false, false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.next.NeedsRechunk(&tc.prev)
			tassert.Fatalf(t, got == tc.want, "expected %t, got %t (prev %+v, next %+v)", tc.want, got, tc.prev, tc.next)
			tassert.Fatalf(t, tc.next.EqualLayout(&tc.prev) == tc.equal, "expected equal layout: %t (prev %+v, next %+v)", tc.equal, tc.prev, tc.next)
			raised := tc.next.ChunkedFrom() > tc.prev.ChunkedFrom()
			tassert.Fatalf(t, raised == tc.raised, "expected threshold raised: %t (prev %+v, next %+v)", tc.raised, tc.prev, tc.next)
		})
	}
}
