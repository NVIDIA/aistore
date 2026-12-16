// Package main contains the independent authentication server for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmd/authn/config"
	authnkvdb "github.com/NVIDIA/aistore/cmd/authn/kvdb"
	"github.com/NVIDIA/aistore/cmd/authn/signing"
	"github.com/NVIDIA/aistore/cmd/authn/tok"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/cmn/kvdb"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/tools/tassert"

	"github.com/golang-jwt/jwt/v5"
)

//
// hserv --------------------------------------------------------------------
//

func newTestHserv(t *testing.T) (*hserv, string) {
	t.Helper()
	const adminPass = "admin-pass-for-test"
	t.Setenv(env.AisAuthAdminPassword, adminPass)

	conf := &authn.Config{
		Server: authn.ServerConf{
			Secret: "test-secret-key",
			Expire: cos.Duration(time.Hour),
		},
	}
	mgr := newMgrWithConf(t, conf)
	srv := newServer(mgr)
	srv.registerHandlers()

	loginMsg := &authn.LoginMsg{}
	token, _, err := mgr.issueToken(adminUserID, adminPass, loginMsg)
	tassert.CheckFatal(t, err)
	return srv, token
}

func TestHttpSrvDelete(t *testing.T) {
	srv, adminToken := newTestHserv(t)

	const (
		cluID    = "test-cluster-id"
		cluAlias = "test-cluster"
	)

	// Seed a cluster into the DB so we can delete it.
	clu := authn.CluACL{
		ID:    cluID,
		Alias: cluAlias,
		URLs:  []string{"http://localhost:8080"},
	}
	if _, err := srv.mgr.db.Set(clustersCollection, clu.ID, clu); err != nil {
		t.Fatal(err)
	}

	t.Run("no auth token", func(t *testing.T) {
		path := apc.URLPathClusters.Join(cluID)
		req := httptest.NewRequest(http.MethodDelete, path, http.NoBody)
		w := httptest.NewRecorder()
		srv.clusterHandler(w, req)
		tassert.Errorf(t, w.Code == http.StatusUnauthorized,
			"expected %d, got %d", http.StatusUnauthorized, w.Code)
	})

	t.Run("no cluster ID", func(t *testing.T) {
		path := apc.URLPathClusters.S
		req := httptest.NewRequest(http.MethodDelete, path, http.NoBody)
		req.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+adminToken)
		w := httptest.NewRecorder()
		srv.clusterHandler(w, req)
		tassert.Errorf(t, w.Code == http.StatusBadRequest,
			"expected %d, got %d", http.StatusBadRequest, w.Code)
	})

	t.Run("nonexistent cluster", func(t *testing.T) {
		path := apc.URLPathClusters.Join("no-such-cluster")
		req := httptest.NewRequest(http.MethodDelete, path, http.NoBody)
		req.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+adminToken)
		w := httptest.NewRecorder()
		srv.clusterHandler(w, req)
		tassert.Errorf(t, w.Code == http.StatusNotFound,
			"expected %d, got %d", http.StatusNotFound, w.Code)
	})

	t.Run("successful delete", func(t *testing.T) {
		path := apc.URLPathClusters.Join(cluID)
		req := httptest.NewRequest(http.MethodDelete, path, http.NoBody)
		req.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+adminToken)
		w := httptest.NewRecorder()
		srv.clusterHandler(w, req)
		tassert.Errorf(t, w.Code == http.StatusOK,
			"expected %d, got %d: %s", http.StatusOK, w.Code, w.Body.String())

		// Verify the cluster is actually gone.
		_, code, err := srv.mgr.getCluster(cluID)
		tassert.Errorf(t, err != nil, "cluster should not exist after delete")
		tassert.Errorf(t, code == http.StatusNotFound,
			"expected %d, got %d", http.StatusNotFound, code)
	})

	t.Run("delete already-deleted cluster", func(t *testing.T) {
		path := apc.URLPathClusters.Join(cluID)
		req := httptest.NewRequest(http.MethodDelete, path, http.NoBody)
		req.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+adminToken)
		w := httptest.NewRecorder()
		srv.clusterHandler(w, req)
		tassert.Errorf(t, w.Code == http.StatusNotFound,
			"expected %d, got %d", http.StatusNotFound, w.Code)
	})
}

func TestAuthErrOmitsToken(t *testing.T) {
	srv, _ := newTestHserv(t)

	const token = "not-a-valid-jwt"
	req := httptest.NewRequest(http.MethodGet, apc.URLPathUsers.S, http.NoBody)
	req.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+token)
	w := httptest.NewRecorder()
	srv.userHandler(w, req)
	tassert.Errorf(t, w.Code == http.StatusUnauthorized, "expected %d, got %d", http.StatusUnauthorized, w.Code)
	tassert.Errorf(t, !strings.Contains(w.Body.String(), token), "token in error: %s", w.Body.String())
}

func TestHttpRoleGetSkipsNilACLs(t *testing.T) {
	srv, adminToken := newTestHserv(t)

	const (
		roleName = "nil-acl-role"
		cluID    = "nil-acl-cluster"
		cluAlias = "nil-acl-alias"
	)
	if _, err := srv.mgr.db.Set(clustersCollection, cluID, &authn.CluACL{ID: cluID, Alias: cluAlias}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.mgr.db.Set(rolesCollection, roleName, &authn.Role{
		Name:        roleName,
		ClusterACLs: []*authn.CluACL{nil, {ID: cluID, Access: apc.AccessRO}},
	}); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, apc.URLPathRoles.Join(roleName), http.NoBody)
	req.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+adminToken)
	w := httptest.NewRecorder()
	srv.roleHandler(w, req)
	tassert.Errorf(t, w.Code == http.StatusOK, "expected %d, got %d: %s", http.StatusOK, w.Code, w.Body.String())
}

//
// mgr ----------------------------------------------------------------------
//

func newMgrWithConf(t *testing.T, conf *authn.Config) *mgr {
	conf.Init()
	confPath := filepath.Join(t.TempDir(), "authn.json")
	err := jsp.SaveMeta(confPath, conf, nil)
	tassert.CheckFatal(t, err)

	cm := config.NewConfManager()
	cm.Init(confPath)

	signer := signing.NewHMACSigner(cm.GetSecret())
	driver := mock.NewDBDriver()

	testMgr, _, err := newMgr(cm, signer, driver)
	tassert.CheckFatal(t, err)
	return testMgr
}

func TestManagerTLSVerification(t *testing.T) {
	tests := []struct {
		name, authn, generic string
		expected             bool
	}{
		{name: "default"},
		{name: "authn", authn: "true", expected: true},
		{name: "generic-ignored", generic: "true"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(env.AisAuthAdminPassword, "adminpass")
			t.Setenv(env.AisAuthSkipVerifyCrt, tc.authn)
			t.Setenv(env.AisSkipVerifyCrt, tc.generic)
			m := newMgrWithConf(t, &authn.Config{})
			transport := m.clientTLS.Transport.(*http.Transport)
			tassert.Errorf(t, transport.TLSClientConfig.InsecureSkipVerify == tc.expected,
				"expected skip-verify %t", tc.expected)
		})
	}
}

func validateCommonClaims(t *testing.T, claims *tok.AISClaims, sub, iss string, start time.Time) {
	actualSub, err := claims.GetSubject()
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, sub == actualSub, "Expected subject %q, got %q", sub, actualSub)
	actualIss, err := claims.GetIssuer()
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, iss == actualIss, "Expected issuer %q, got %q", iss, actualIss)
	actualIAT, err := claims.GetIssuedAt()
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, actualIAT != nil && !actualIAT.Before(start), "IssuedAt should be set and >= test start")
	exp, err := claims.GetExpirationTime()
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, exp != nil, "Expected ExpiresAt to be set")
	tassert.Errorf(t, exp.After(actualIAT.Time), "ExpiresAt %v should be after IssuedAt %v", exp.UTC(), actualIAT.UTC())
}

// When HMAC secret is provided through config, updating secret should take effect for signing and validation
func TestHMACSecretUpdate(t *testing.T) {
	const (
		initialSecret = "initial-test-secret"
		updatedSecret = "updated-test-secret"
		adminPass     = "test-pass"
	)

	t.Setenv(env.AisAuthAdminPassword, adminPass)
	t.Setenv(env.AisAuthSecretKey, "")
	conf := &authn.Config{
		Server: authn.ServerConf{
			Secret: initialSecret,
			Expire: cos.Duration(time.Hour),
		},
	}

	testMgr := newMgrWithConf(t, conf)

	// Issue a token with the initial secret and validate it
	loginMsg := &authn.LoginMsg{}
	token1, _, err := testMgr.issueToken(adminUserID, adminPass, loginMsg)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, token1 != "", "expected non-empty token")
	_, err = testMgr.validateToken(t.Context(), token1)
	tassert.CheckFatal(t, err)

	// Update the HMAC secret via updateConf
	newSecret := updatedSecret
	err = testMgr.updateConf(&authn.ConfigToUpdate{
		Server: &authn.ServerConfToSet{Secret: &newSecret},
	})
	tassert.CheckFatal(t, err)

	// Old token signed with the initial secret must fail validation
	_, err = testMgr.validateToken(t.Context(), token1)
	tassert.Errorf(t, err != nil, "old token should fail validation after secret update")

	// New token signed with the updated secret must validate
	token2, _, err := testMgr.issueToken(adminUserID, adminPass, loginMsg)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, token2 != "", "expected non-empty token after secret update")
	_, err = testMgr.validateToken(t.Context(), token2)
	tassert.CheckFatal(t, err)
}

// A revoked token must fail request authorization while remaining
// signature-valid for the revoked-list bookkeeping
func TestTokenRevocation(t *testing.T) {
	const adminPass = "test-pass"

	t.Setenv(env.AisAuthAdminPassword, adminPass)
	conf := &authn.Config{
		Server: authn.ServerConf{
			Secret: "test-secret",
			Expire: cos.Duration(time.Hour),
		},
	}
	testMgr := newMgrWithConf(t, conf)

	token, _, err := testMgr.issueToken(adminUserID, adminPass, &authn.LoginMsg{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, token != "", "expected non-empty token")

	// Token must validate before revocation
	_, err = testMgr.validateToken(t.Context(), token)
	tassert.CheckFatal(t, err)

	_, err = testMgr.revokeToken(token)
	tassert.CheckFatal(t, err)

	// Revoked token must no longer authorize requests
	_, err = testMgr.validateToken(t.Context(), token)
	tassert.Fatalf(t, errors.Is(err, tok.ErrTokenRevoked), "expected revoked-token error, got %v", err)

	// Its signature must remain valid, so the revoked-list cleanup keeps it
	_, err = testMgr.validateTokenSignature(t.Context(), token)
	tassert.CheckFatal(t, err)
	revoked, _, err := testMgr.generateRevokedTokenList(t.Context())
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(revoked) == 1 && revoked[0] == token,
		"expected the revoked token to stay on the revoked list, got %v", revoked)
}

// An altered spelling of a revoked token must stay rejected. Setting the
// signature's unused padding bits keeps the signature bytes (so the token still
// authenticates) but changes the token string, which evades the exact-match
// revoked list. Strict Base64 decoding is what rejects the altered token.
func TestTokenRevocationPadBits(t *testing.T) {
	const adminPass = "test-pass"

	t.Setenv(env.AisAuthAdminPassword, adminPass)
	conf := &authn.Config{
		Server: authn.ServerConf{
			Secret: "test-secret",
			Expire: cos.Duration(time.Hour),
		},
	}
	testMgr := newMgrWithConf(t, conf)

	token, _, err := testMgr.issueToken(adminUserID, adminPass, &authn.LoginMsg{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, token != "", "expected non-empty token")

	_, err = testMgr.revokeToken(token)
	tassert.CheckFatal(t, err)

	altered := alterSignaturePadBits(t, token)
	tassert.Fatalf(t, altered != token, "expected an altered token string")

	// The exact-match revoked list does not catch the altered spelling.
	revoked, err := testMgr.isTokenRevoked(altered)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, !revoked, "altered token unexpectedly matched the revoked list")

	// Strict Base64 decoding rejects it.
	_, err = testMgr.validateToken(t.Context(), altered)
	tassert.Fatalf(t, errors.Is(err, tok.ErrInvalidToken), "expected altered token to be rejected, got %v", err)
}

// Set an unused Base64URL padding bit in the signature's final character to get a
// different token string that decodes to identical signature bytes. HS256's
// 32-byte signature encodes to a final character with 2 unused (zero) padding
// bits, so incrementing that character sets a padding bit without altering the
// signature.
func alterSignaturePadBits(t *testing.T, token string) string {
	t.Helper()
	parts := strings.Split(token, ".")
	tassert.Fatalf(t, len(parts) == 3 && parts[2] != "", "expected a JWT with a signature")
	sig := parts[2]

	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	idx := strings.IndexByte(alphabet, sig[len(sig)-1])
	tassert.Fatalf(t, idx >= 0 && idx&0b11 == 0, "expected zeroed Base64URL signature padding bits")

	parts[2] = sig[:len(sig)-1] + string(alphabet[idx+1])
	return strings.Join(parts, ".")
}

func TestBuildClaims(t *testing.T) {
	const (
		adminPass   = "admin-pass"
		externalURL = "https://auth.example.com"
		testUser    = "test-user"
	)
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	conf := &authn.Config{
		Server: authn.ServerConf{
			Secret: "test-secret",
			Expire: cos.Duration(time.Hour),
		},
		Net: authn.NetConf{
			ExternalURL: externalURL,
		},
	}
	testMgr := newMgrWithConf(t, conf)
	cluster := "clu1"
	cluACLs := []*authn.CluACL{{ID: cluster, Access: apc.ClusterAccessRO}}
	bckACLs := []*authn.BckACL{{
		Bck:    cmn.Bck{Name: "bkt1", Provider: apc.AIS, Ns: cmn.Ns{UUID: cluster}},
		Access: apc.AccessRO,
	}}
	before := time.Now().UTC().Truncate(time.Second)
	t.Run("Admin", func(t *testing.T) {
		adminUser := &authn.User{ID: adminUserID, Roles: []*authn.Role{{Name: authn.AdminRole, IsAdmin: true}}}
		claims, err := testMgr.buildClaims(&authn.LoginMsg{}, adminUser, nil, nil)
		tassert.CheckFatal(t, err)
		tassert.Error(t, claims.IsAdmin, "Expected admin claims")
		validateCommonClaims(t, claims, adminUserID, externalURL, before)
		tassert.Errorf(t, len(claims.ClusterACLs) == 0, "Admin claims should have no cluster ACLs")
		tassert.Errorf(t, len(claims.BucketACLs) == 0, "Admin claims should have no bucket ACLs")
		tassert.Error(t, len(claims.Audience) == 0, "Expected audience to be empty when no clusters registered in DB")
	})
	t.Run("Standard", func(t *testing.T) {
		user := &authn.User{ID: testUser}
		claims, err := testMgr.buildClaims(&authn.LoginMsg{}, user, cluACLs, bckACLs)
		tassert.CheckFatal(t, err)
		tassert.Error(t, !claims.IsAdmin, "Expected non-admin claims")
		validateCommonClaims(t, claims, testUser, externalURL, before)
		tassert.Errorf(t, len(claims.ClusterACLs) == 1, "Expected 1 cluster ACL, got %d", len(claims.ClusterACLs))
		tassert.Errorf(t, len(claims.BucketACLs) == 1, "Expected 1 bucket ACL, got %d", len(claims.BucketACLs))
		tassert.Errorf(t, len(claims.Audience) == 1, "Expected a single audience to be set, got %d", len(claims.Audience))
		tassert.Errorf(t, claims.Audience[0] == cluster, "Expected audience to match cluster ACL, got %s", claims.Audience[0])
	})
}

func TestGetExp(t *testing.T) {
	const (
		adminPass  = "admin-pass"
		defaultExp = time.Hour
		maxAge     = 24 * time.Hour
	)
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	conf := &authn.Config{
		Server: authn.ServerConf{
			Secret:      "test-secret",
			Expire:      cos.Duration(defaultExp),
			MaxTokenAge: cos.Duration(maxAge),
		},
	}
	testMgr := newMgrWithConf(t, conf)
	now := time.Unix(1710000000, 0).UTC()

	tests := []struct {
		name      string
		expiresIn *time.Duration
		expected  time.Time
		wantErr   bool
	}{
		{name: "Default", expected: now.Add(defaultExp)},
		{name: "MaxAge", expiresIn: apc.Ptr(0 * time.Second), expected: now.Add(maxAge)},
		{name: "Requested", expiresIn: apc.Ptr(2 * time.Hour), expected: now.Add(2 * time.Hour)},
		{name: "TooShort", expiresIn: apc.Ptr(time.Second), wantErr: true},
		{name: "TooLong", expiresIn: apc.Ptr(48 * time.Hour), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exp, err := testMgr.getExp(now, &authn.LoginMsg{ExpiresIn: tt.expiresIn})
			if tt.wantErr {
				tassert.Errorf(t, errors.Is(err, errInvalidRequestedExp), "expected invalid expiration error, got %v", err)
				tassert.Errorf(t, exp == nil, "expected nil expiration on error, got %v", exp)
				return
			}
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, exp != nil, "expected expiration to be set")
			tassert.Errorf(t, exp.Time.Equal(tt.expected), "expected expiration %v, got %v", tt.expected, exp.Time)
		})
	}
}

func TestSelfToken(t *testing.T) {
	const (
		adminPass   = "admin-pass"
		externalURL = "https://auth.example.com"
		target      = "clu-target"
		registered  = "clu-registered"
	)
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	conf := &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
		Net:    authn.NetConf{ExternalURL: externalURL},
	}
	testMgr := newMgrWithConf(t, conf)

	// a cluster already in the DB must not widen the audience
	_, err := testMgr.db.Set(clustersCollection, registered, &authn.CluACL{ID: registered})
	tassert.CheckFatal(t, err)

	before := time.Now().UTC().Truncate(time.Second)
	token, err := testMgr.selfToken(target)
	tassert.CheckFatal(t, err)

	claims, err := testMgr.validateTokenSignature(t.Context(), token)
	tassert.CheckFatal(t, err)
	tassert.Error(t, claims.IsAdmin, "Expected admin claims")
	validateCommonClaims(t, claims, config.ServiceName, externalURL, before)
	tassert.Errorf(t, len(claims.Audience) == 1 && claims.Audience[0] == target,
		"Expected audience [%s], got %v", target, claims.Audience)
}

// Stands in for a cluster's /v1/tokens endpoint, recording the tokens AuthN presents
type mockCluster struct {
	*httptest.Server
	tokens []string
	status int
	mu     sync.Mutex
}

func newMockCluster(t *testing.T, status int) *mockCluster {
	mc := &mockCluster{status: status}
	mc.Server = httptest.NewServer(http.HandlerFunc(mc.handle))
	t.Cleanup(mc.Close)
	return mc
}

func (mc *mockCluster) handle(w http.ResponseWriter, r *http.Request) {
	token, ok := strings.CutPrefix(r.Header.Get(apc.HdrAuthorization), apc.AuthenticationTypeBearer+" ")
	if !ok || token == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	mc.mu.Lock()
	mc.tokens = append(mc.tokens, token)
	mc.mu.Unlock()
	w.WriteHeader(mc.status)
}

// Tokens presented so far, in request order
func (mc *mockCluster) presented() []string {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	return slices.Clone(mc.tokens)
}

func validateHandshakeClaims(t *testing.T, m *mgr, token, cluID string) {
	claims, err := m.validateTokenSignature(t.Context(), token)
	tassert.CheckFatal(t, err)
	tassert.Error(t, claims.IsAdmin, "Expected admin claims")
	tassert.Errorf(t, len(claims.Audience) == 1 && claims.Audience[0] == cluID,
		"Expected audience [%s], got %v", cluID, claims.Audience)
}

func newHandshakeMgr(t *testing.T) *mgr {
	t.Setenv(env.AisAuthAdminPassword, "admin-pass")
	return newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
		Net:    authn.NetConf{ExternalURL: "https://auth.example.com"},
	})
}

// Registering a cluster must present an admin token that cluster can verify
func TestRegisterClusterHandshake(t *testing.T) {
	const (
		newID   = "clu-new"
		otherID = "clu-other"
	)
	newACL := func(mc *mockCluster) *authn.CluACL {
		return &authn.CluACL{ID: newID, Alias: "newclu", URLs: []string{mc.URL}}
	}

	// Audience is the cluster being registered, which is not yet in the DB
	t.Run("FirstCluster", func(t *testing.T) {
		testMgr, mc := newHandshakeMgr(t), newMockCluster(t, http.StatusOK)

		_, err := testMgr.registerCluster(t.Context(), newACL(mc))
		tassert.CheckFatal(t, err)

		presented := mc.presented()
		tassert.Fatalf(t, len(presented) == 1, "Expected a single request, got %d", len(presented))
		validateHandshakeClaims(t, testMgr, presented[0], newID)
		_, _, err = testMgr.getCluster(newID)
		tassert.CheckFatal(t, err)
	})

	// An already-registered cluster must not widen the audience
	t.Run("ExistingClusters", func(t *testing.T) {
		testMgr, mc := newHandshakeMgr(t), newMockCluster(t, http.StatusOK)
		_, err := testMgr.db.Set(clustersCollection, otherID, &authn.CluACL{ID: otherID})
		tassert.CheckFatal(t, err)

		_, err = testMgr.registerCluster(t.Context(), newACL(mc))
		tassert.CheckFatal(t, err)

		presented := mc.presented()
		tassert.Fatalf(t, len(presented) == 1, "Expected a single request, got %d", len(presented))
		validateHandshakeClaims(t, testMgr, presented[0], newID)
	})

	// A rejected handshake must leave no half-registered cluster behind
	t.Run("Rejected", func(t *testing.T) {
		testMgr, mc := newHandshakeMgr(t), newMockCluster(t, http.StatusUnauthorized)

		_, err := testMgr.registerCluster(t.Context(), newACL(mc))
		tassert.Fatal(t, err != nil, "Expected registration to fail")

		_, _, err = testMgr.getCluster(newID)
		tassert.Error(t, err != nil, "Expected no cluster to be stored")
	})

	// Updating a cluster re-runs the same handshake
	t.Run("Update", func(t *testing.T) {
		testMgr, mc := newHandshakeMgr(t), newMockCluster(t, http.StatusOK)
		_, err := testMgr.registerCluster(t.Context(), newACL(mc))
		tassert.CheckFatal(t, err)

		_, err = testMgr.updateCluster(t.Context(), newID, &authn.CluACL{ID: newID, Alias: "renamed"})
		tassert.CheckFatal(t, err)

		presented := mc.presented()
		tassert.Fatalf(t, len(presented) == 2, "Expected register and update requests, got %d", len(presented))
		validateHandshakeClaims(t, testMgr, presented[1], newID)
	})
}

func TestGetAud(t *testing.T) {
	clu := func(id string) *authn.CluACL {
		return &authn.CluACL{ID: id, Access: apc.ClusterAccessRO}
	}
	bck := func(uuid string) *authn.BckACL {
		return &authn.BckACL{Bck: cmn.Bck{Name: "b", Provider: apc.AIS, Ns: cmn.Ns{UUID: uuid}}, Access: apc.AccessRO}
	}

	tests := []struct {
		name    string
		bckACLs []*authn.BckACL
		cluACLs []*authn.CluACL
		expect  map[string]struct{}
	}{
		// No ACLs, so no Aud
		{name: "Empty", expect: map[string]struct{}{}},
		// Aud produced from cluster ACLs
		{name: "CluOnly", cluACLs: []*authn.CluACL{clu("c1"), clu("c2")},
			expect: map[string]struct{}{"c1": {}, "c2": {}}},
		// Aud produced from bucket ACLs
		{name: "BckOnly", bckACLs: []*authn.BckACL{bck("c3"), bck("c4")},
			expect: map[string]struct{}{"c3": {}, "c4": {}}},
		// Combined ACLs across both cluster and bucket should not have duplicates
		{name: "Dedup", cluACLs: []*authn.CluACL{clu("c1")}, bckACLs: []*authn.BckACL{bck("c1")},
			expect: map[string]struct{}{"c1": {}}},
		// ACLs with missing IDs don't get Aud entries
		{name: "SkipEmpty", cluACLs: []*authn.CluACL{clu(""), clu("c1")}, bckACLs: []*authn.BckACL{bck("")},
			expect: map[string]struct{}{"c1": {}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aud := getAud(tt.bckACLs, tt.cluACLs)
			tassert.Errorf(t, len(aud) == len(tt.expect), "Expected %d aud entries, got %d", len(tt.expect), len(aud))
			for _, id := range aud {
				_, ok := tt.expect[id]
				tassert.Errorf(t, ok, "Unexpected aud entry %q", id)
			}
		})
	}
}

//
// roleidx ------------------------------------------------------------------
//

var (
	errTestDBGetFailure = errors.New("test db get failure")
	errTestDBSetFailure = errors.New("test db set failure")
)

type failGetCollectionDB struct {
	kvdb.Driver
	collection string
}

func (db *failGetCollectionDB) Get(collection, key string, object any) (int, error) {
	if collection == db.collection {
		return http.StatusInternalServerError, errTestDBGetFailure
	}
	return db.Driver.Get(collection, key, object)
}

type failSetKeyDB struct {
	kvdb.Driver
	collection string
	key        string
}

func (db *failSetKeyDB) Set(collection, key string, object any) (int, error) {
	if collection == db.collection && key == db.key {
		return http.StatusInternalServerError, errTestDBSetFailure
	}
	return db.Driver.Set(collection, key, object)
}

type slowGetCollectionDB struct {
	kvdb.Driver
	collection string
	delay      time.Duration
}

func (db *slowGetCollectionDB) Get(collection, key string, object any) (int, error) {
	code, err := db.Driver.Get(collection, key, object)
	if collection == db.collection {
		time.Sleep(db.delay)
	}
	return code, err
}

func TestRoleNames(t *testing.T) {
	tests := []struct {
		name  string
		roles []*authn.Role
		want  []string
	}{
		{
			name: "SkipNilAndEmpty",
			roles: []*authn.Role{
				nil,
				{Name: ""},
				{Name: "role-a"},
				{Name: "role-b"},
			},
			want: []string{"role-a", "role-b"},
		},
		{name: "Empty", roles: nil, want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := roleNames(tt.roles)
			tassert.Errorf(t, slices.Equal(got, tt.want), "roleNames() = %v, want %v", got, tt.want)
		})
	}
}

func TestCloneRole(t *testing.T) {
	role := &authn.Role{
		Name:        "clone-me",
		Description: "desc",
		ClusterACLs: []*authn.CluACL{{ID: "clu1", Access: apc.AccessRO}},
		BucketACLs:  []*authn.BckACL{{Access: apc.AccessRW}},
	}
	cloned := cloneRole(role)
	tassert.Errorf(t, cloned != role, "clone should be a distinct object")
	tassert.Errorf(t, cloned.Name == role.Name, "name mismatch")
	tassert.Errorf(t, cloned.ClusterACLs[0] != role.ClusterACLs[0], "cluster ACL should be deep-copied")

	cloned.ClusterACLs[0].Access = apc.AccessAll
	tassert.Errorf(t, role.ClusterACLs[0].Access == apc.AccessRO, "mutating clone should not affect source")
}

func TestFetchUserRoles(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	existing := &authn.Role{
		Name:        "existing-role",
		Description: "from collection",
		ClusterACLs: []*authn.CluACL{{ID: "clu1", Access: apc.AccessRW}},
	}
	if _, err := testMgr.addRole(existing); err != nil {
		t.Fatal(err)
	}

	missing := &authn.Role{
		Name:        "missing-role",
		Description: "not in collection",
		ClusterACLs: []*authn.CluACL{{ID: "clu2", Access: apc.AccessRO}},
	}

	resolved, code, err := testMgr.fetchUserRoles([]*authn.Role{
		{Name: existing.Name, Description: "stale"},
		missing,
	})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, code == 200, "expected status 200, got %d", code)
	tassert.Errorf(t, len(resolved) == 1, "expected 1 resolved role, got %d", len(resolved))

	tassert.Errorf(t, resolved[0].Name == existing.Name,
		"expected role %q, got %q", existing.Name, resolved[0].Name)
	tassert.Errorf(t, resolved[0].Description == existing.Description,
		"expected description %q from collection, got %q", existing.Description, resolved[0].Description)
	tassert.Errorf(t, resolved[0].ClusterACLs[0].Access == apc.AccessRW,
		"expected ACLs from collection, got %s", resolved[0].ClusterACLs[0].Access)
}

func TestRoleUsersIndexCRUD(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "indexed-role"
		userA    = "user-a"
		userB    = "user-b"
	)
	if err := testMgr.addUserToRoleIndex(roleName, userA); err != nil {
		t.Fatal(err)
	}
	if err := testMgr.addUserToRoleIndex(roleName, userB); err != nil {
		t.Fatal(err)
	}
	if err := testMgr.addUserToRoleIndex(roleName, userA); err != nil {
		t.Fatal(err)
	}

	users, err := testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Equal(users, []string{userA, userB}),
		"expected sorted deduplicated users, got %v", users)

	if err := testMgr.removeUserFromRoleIndex(roleName, userA); err != nil {
		t.Fatal(err)
	}
	users, err = testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Equal(users, []string{userB}), "expected [%s], got %v", userB, users)

	if err := testMgr.removeUserFromRoleIndex(roleName, userB); err != nil {
		t.Fatal(err)
	}
	users, err = testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, users == nil, "expected index entry to be removed, got %v", users)
}

func TestConcurrentAddUsersPreservesRoleIndex(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "concurrent-role"
		userCnt  = 16
	)
	if _, err := testMgr.addRole(&authn.Role{Name: roleName}); err != nil {
		t.Fatal(err)
	}
	origDB := testMgr.db
	testMgr.db = &slowGetCollectionDB{Driver: origDB, collection: roleUsersCollection, delay: time.Millisecond}

	var wg sync.WaitGroup
	errCh := make(chan error, userCnt)
	for i := range userCnt {
		userID := fmt.Sprintf("concurrent-user-%02d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := testMgr.addUser(&authn.User{
				ID:       userID,
				Password: "pass",
				Roles:    []*authn.Role{{Name: roleName}},
			})
			if err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	testMgr.db = origDB

	for err := range errCh {
		t.Fatal(err)
	}
	users, err := testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(users) == userCnt, "expected %d indexed users, got %d: %v", userCnt, len(users), users)
	for i := range userCnt {
		userID := fmt.Sprintf("concurrent-user-%02d", i)
		tassert.Errorf(t, slices.Contains(users, userID), "expected indexed users to contain %q: %v", userID, users)
	}
}

func TestAddUserFailsWithoutPersistOnRoleIndexSyncFailure(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "persist-role"
		userID   = "persist-user"
	)
	if _, err := testMgr.addRole(&authn.Role{Name: roleName}); err != nil {
		t.Fatal(err)
	}

	origDB := testMgr.db
	testMgr.db = &failGetCollectionDB{Driver: origDB, collection: roleUsersCollection}
	_, err := testMgr.addUser(&authn.User{
		ID:       userID,
		Password: "pass",
		Roles:    []*authn.Role{{Name: roleName}},
	})
	testMgr.db = origDB

	tassert.Errorf(t, err != nil, "expected addUser to fail")
	_, _, err = testMgr.lookupUser(userID)
	tassert.Errorf(t, err != nil, "expected user %q not to be created", userID)
	users, err := testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, !slices.Contains(users, userID), "expected %q absent from %q index, got %v", userID, roleName, users)
}

func TestAddUserRetryAfterUserSetFailure(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "retry-role"
		userID   = "retry-user"
	)
	if _, err := testMgr.addRole(&authn.Role{Name: roleName}); err != nil {
		t.Fatal(err)
	}

	origDB := testMgr.db
	testMgr.db = &failSetKeyDB{Driver: origDB, collection: usersCollection, key: userID}
	_, err := testMgr.addUser(&authn.User{
		ID:       userID,
		Password: "pass",
		Roles:    []*authn.Role{{Name: roleName}},
	})
	testMgr.db = origDB

	tassert.Errorf(t, err != nil, "expected addUser to fail on user persist")
	_, _, err = testMgr.lookupUser(userID)
	tassert.Errorf(t, err != nil, "expected user %q not to be created", userID)
	users, err := testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(users, userID), "expected orphan %q in %q index after failed persist, got %v", userID, roleName, users)

	if _, err := testMgr.addUser(&authn.User{
		ID:       userID,
		Password: "pass",
		Roles:    []*authn.Role{{Name: roleName}},
	}); err != nil {
		t.Fatal(err)
	}
	uInfo, _, err := testMgr.lookupUser(userID)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, uInfo.Roles[0].Name == roleName, "expected role %q on retry, got %q", roleName, uInfo.Roles[0].Name)
	users, err = testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(users, userID), "expected %q indexed for %q after retry, got %v", userID, roleName, users)
}

func TestUpdateUserRoleIndex(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleA  = "role-a"
		roleB  = "role-b"
		userID = "swap-user"
	)
	for _, role := range []string{roleA, roleB} {
		if err := testMgr.addUserToRoleIndex(role, userID); err != nil {
			t.Fatal(err)
		}
	}

	oldRoles := []*authn.Role{{Name: roleA}}
	newRoles := []*authn.Role{{Name: roleB}}
	if err := testMgr.updateUserRoleIndex(userID, oldRoles, newRoles); err != nil {
		t.Fatal(err)
	}

	usersA, err := testMgr.loadRoleUsers(roleA)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(usersA) == 0, "expected %q to be empty after swap, got %v", roleA, usersA)

	usersB, err := testMgr.loadRoleUsers(roleB)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Equal(usersB, []string{userID}), "expected [%s] in %q, got %v", userID, roleB, usersB)
}

func TestUpdateUserPersistsOnRoleIndexFailure(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleA   = "persist-user-a"
		roleB   = "persist-user-b"
		userID  = "persist-update-user"
		oldPass = "old-pass"
		newPass = "new-pass"
	)
	for _, roleName := range []string{roleA, roleB} {
		if _, err := testMgr.addRole(&authn.Role{Name: roleName}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := testMgr.addUser(&authn.User{
		ID:       userID,
		Password: oldPass,
		Roles:    []*authn.Role{{Name: roleA}},
	}); err != nil {
		t.Fatal(err)
	}

	origDB := testMgr.db
	testMgr.db = &failGetCollectionDB{Driver: origDB, collection: roleUsersCollection}
	code, err := testMgr.updateUser(userID, &authn.User{Password: newPass, Roles: []*authn.Role{{Name: roleB}}})
	testMgr.db = origDB

	tassert.Errorf(t, err != nil, "expected updateUser to fail")
	tassert.Errorf(t, code == http.StatusInternalServerError, "expected status %d, got %d", http.StatusInternalServerError, code)
	uInfo, _, err := testMgr.lookupUser(userID)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(uInfo.Roles) == 1, "expected user to keep one role, got %d", len(uInfo.Roles))
	tassert.Errorf(t, uInfo.Roles[0].Name == roleB, "expected user role %q, got %q", roleB, uInfo.Roles[0].Name)
	_, _, err = testMgr.issueToken(userID, oldPass, &authn.LoginMsg{})
	tassert.Errorf(t, err != nil, "expected persisted password update to reject old password")
	_, _, err = testMgr.issueToken(userID, newPass, &authn.LoginMsg{})
	tassert.CheckFatal(t, err)

	usersA, err := testMgr.loadRoleUsers(roleA)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(usersA, userID), "expected %q to remain indexed for %q, got %v", userID, roleA, usersA)
	usersB, err := testMgr.loadRoleUsers(roleB)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, !slices.Contains(usersB, userID), "expected %q not indexed for %q, got %v", userID, roleB, usersB)
}

func TestRebuildAndEnsureRoleUsersIndex(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	// newMgr already built the index for the seeded admin user.
	adminUsers, err := testMgr.loadRoleUsers(authn.AdminRole)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(adminUsers, adminUserID),
		"expected admin user in %q index, got %v", authn.AdminRole, adminUsers)

	legacyUser := &authn.User{
		ID:    "legacy-user",
		Roles: []*authn.Role{{Name: "legacy-role", ClusterACLs: []*authn.CluACL{{ID: "clu", Access: apc.AccessRO}}}},
	}
	if _, err := testMgr.db.Set(usersCollection, legacyUser.ID, legacyUser); err != nil {
		t.Fatal(err)
	}
	if _, err := testMgr.db.DeleteCollection(roleUsersCollection); err != nil {
		t.Fatal(err)
	}
	// Simulate a legacy/incomplete build by clearing the version marker so the
	// rebuild is forced even though some index state may linger.
	if _, err := testMgr.db.Delete(metaCollection, roleUsersIndexMetaKey); err != nil {
		t.Fatal(err)
	}

	if err := testMgr.ensureRoleUsersIndex(); err != nil {
		t.Fatal(err)
	}

	for _, roleName := range []string{authn.AdminRole, "legacy-role"} {
		users, err := testMgr.loadRoleUsers(roleName)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, len(users) > 0, "expected non-empty index for %q after rebuild", roleName)
	}
	legacyUsers, err := testMgr.loadRoleUsers("legacy-role")
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(legacyUsers, legacyUser.ID),
		"expected legacy user in rebuilt index, got %v", legacyUsers)

	// ensureRoleUsersIndex is a no-op when the index already exists.
	if err := testMgr.ensureRoleUsersIndex(); err != nil {
		t.Fatal(err)
	}
	usersAfter, err := testMgr.loadRoleUsers("legacy-role")
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Equal(usersAfter, legacyUsers), "index should remain unchanged on second ensure")
}

func TestEnsureRoleUsersIndexRebuildsPartial(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	realUser := &authn.User{
		ID:    "real-user",
		Roles: []*authn.Role{{Name: "real-role", ClusterACLs: []*authn.CluACL{{ID: "clu", Access: apc.AccessRO}}}},
	}
	if _, err := testMgr.db.Set(usersCollection, realUser.ID, realUser); err != nil {
		t.Fatal(err)
	}

	// Simulate a crashed rebuild: a stale index entry referencing a user that no
	// longer exists, and a missing version marker.
	if _, err := testMgr.saveRoleUsers("ghost-role", []string{"ghost-user"}); err != nil {
		t.Fatal(err)
	}
	if _, err := testMgr.db.Delete(metaCollection, roleUsersIndexMetaKey); err != nil {
		t.Fatal(err)
	}

	if err := testMgr.ensureRoleUsersIndex(); err != nil {
		t.Fatal(err)
	}

	// Stale entry from the partial build must be gone.
	ghost, err := testMgr.loadRoleUsers("ghost-role")
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(ghost) == 0, "expected stale ghost-role entry to be discarded, got %v", ghost)

	// The real user must be indexed and the marker restored.
	realUsers, err := testMgr.loadRoleUsers("real-role")
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(realUsers, realUser.ID),
		"expected real user in rebuilt index, got %v", realUsers)

	meta := &roleUsersIndexMeta{}
	code, err := testMgr.db.Get(metaCollection, roleUsersIndexMetaKey, meta)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, code == http.StatusOK && meta.Version == roleUsersIndexVersion,
		"expected version marker %d to be set, got %d (code %d)", roleUsersIndexVersion, meta.Version, code)
}

func TestPropagateRoleToUsers(t *testing.T) {
	const (
		adminPass = "admin-pass"
		roleName  = "test-role"
		userName  = "role-user"
		userPass  = "role-pass"
		clusterID = "clu-propagation"
	)
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	role := &authn.Role{
		Name:        roleName,
		Description: "initial",
		ClusterACLs: []*authn.CluACL{{ID: clusterID, Access: apc.AccessRO}},
	}
	if _, err := testMgr.addRole(role); err != nil {
		t.Fatal(err)
	}
	if _, err := testMgr.addUser(&authn.User{
		ID:       userName,
		Password: userPass,
		Roles:    []*authn.Role{{Name: roleName}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := testMgr.db.Set(clustersCollection, clusterID, &authn.CluACL{ID: clusterID}); err != nil {
		t.Fatal(err)
	}

	t.Run("GetFailure", func(t *testing.T) {
		origDB := testMgr.db
		testMgr.db = &failGetCollectionDB{Driver: origDB, collection: usersCollection}
		_, err := testMgr.updateRole(roleName, &authn.Role{
			ClusterACLs: []*authn.CluACL{{ID: clusterID, Access: apc.AccessRW}},
		})
		testMgr.db = origDB

		tassert.Errorf(t, err != nil, "expected updateRole to fail")
		roleUsers, err := testMgr.loadRoleUsers(roleName)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, slices.Contains(roleUsers, userName), "expected %q in role index for %q", userName, roleName)

		uInfo, _, err := testMgr.lookupUser(userName)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, len(uInfo.Roles) == 1, "expected one role on user, got %d", len(uInfo.Roles))
		tassert.Errorf(t, uInfo.Roles[0].Name == roleName, "expected user role %q, got %q", roleName, uInfo.Roles[0].Name)
		tassert.Errorf(t, uInfo.Roles[0].ClusterACLs[0].Access == apc.AccessRO,
			"expected original RO access, got %s", uInfo.Roles[0].ClusterACLs[0].Access)
		rInfo, _, err := testMgr.lookupRole(roleName)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, rInfo.ClusterACLs[0].Access == apc.AccessRW,
			"expected canonical role to keep updated RW access after failed propagation, got %s", rInfo.ClusterACLs[0].Access)
	})

	update := &authn.Role{
		ClusterACLs: []*authn.CluACL{{ID: clusterID, Access: apc.AccessRW}},
	}
	if _, err := testMgr.updateRole(roleName, update); err != nil {
		t.Fatal(err)
	}

	uInfo, _, err := testMgr.lookupUser(userName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(uInfo.Roles) == 1, "expected one role on user, got %d", len(uInfo.Roles))
	tassert.Errorf(t, uInfo.Roles[0].ClusterACLs[0].Access == apc.AccessRW,
		"expected propagated RW access, got %s", uInfo.Roles[0].ClusterACLs[0].Access)

	token, _, err := testMgr.issueToken(userName, userPass, &authn.LoginMsg{})
	tassert.CheckFatal(t, err)
	claims, err := testMgr.validateToken(t.Context(), token)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(claims.ClusterACLs) == 1, "expected one cluster ACL in token, got %d", len(claims.ClusterACLs))
	tassert.Errorf(t, claims.ClusterACLs[0].Access == apc.AccessRW,
		"expected RW access in token, got %s", claims.ClusterACLs[0].Access)

	roleUsers, err := testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(roleUsers, userName), "expected %q in role index for %q", userName, roleName)
}

func TestRoleACLsDropNilEntries(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		createRole = "nil-acl-create-role"
		updateRole = "nil-acl-update-role"
		clusterID  = "nil-acl-cluster"
	)
	bck := cmn.Bck{Name: "bck", Provider: apc.AIS, Ns: cmn.Ns{UUID: clusterID}}

	if _, err := testMgr.addRole(&authn.Role{
		Name:        createRole,
		ClusterACLs: []*authn.CluACL{nil, {ID: clusterID, Access: apc.AccessRO}},
		BucketACLs:  []*authn.BckACL{nil, {Bck: bck, Access: apc.AccessRO}},
	}); err != nil {
		t.Fatal(err)
	}
	rInfo, _, err := testMgr.lookupRole(createRole)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(rInfo.ClusterACLs) == 1 && rInfo.ClusterACLs[0] != nil,
		"expected addRole to drop nil cluster ACLs, got %v", rInfo.ClusterACLs)
	tassert.Errorf(t, len(rInfo.BucketACLs) == 1 && rInfo.BucketACLs[0] != nil,
		"expected addRole to drop nil bucket ACLs, got %v", rInfo.BucketACLs)

	if _, err := testMgr.db.Set(rolesCollection, updateRole, &authn.Role{
		Name:        updateRole,
		ClusterACLs: []*authn.CluACL{nil, {ID: clusterID, Access: apc.AccessRO}},
		BucketACLs:  []*authn.BckACL{nil, {Bck: bck, Access: apc.AccessRO}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := testMgr.updateRole(updateRole, &authn.Role{
		ClusterACLs: []*authn.CluACL{nil, {ID: clusterID, Access: apc.AccessRW}},
		BucketACLs:  []*authn.BckACL{nil, {Bck: bck, Access: apc.AccessRW}},
	}); err != nil {
		t.Fatal(err)
	}
	rInfo, _, err = testMgr.lookupRole(updateRole)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(rInfo.ClusterACLs) == 1 && rInfo.ClusterACLs[0] != nil,
		"expected updateRole to drop nil cluster ACLs, got %v", rInfo.ClusterACLs)
	tassert.Fatalf(t, len(rInfo.BucketACLs) == 1 && rInfo.BucketACLs[0] != nil,
		"expected updateRole to drop nil bucket ACLs, got %v", rInfo.BucketACLs)
	tassert.Errorf(t, rInfo.ClusterACLs[0].Access == apc.AccessRW,
		"expected cluster ACL access update, got %s", rInfo.ClusterACLs[0].Access)
	tassert.Errorf(t, rInfo.BucketACLs[0].Access == apc.AccessRW,
		"expected bucket ACL access update, got %s", rInfo.BucketACLs[0].Access)
}

func TestUpdateRoleBestEffortPartialPropagationFailure(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "partial-propagation-role"
		userOne  = "partial-user-one"
		userTwo  = "partial-user-two"
		cluster  = "partial-clu"
	)
	if _, err := testMgr.addRole(&authn.Role{
		Name:        roleName,
		ClusterACLs: []*authn.CluACL{{ID: cluster, Access: apc.AccessRO}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, uid := range []string{userOne, userTwo} {
		if _, err := testMgr.addUser(&authn.User{
			ID:       uid,
			Password: "pass",
			Roles:    []*authn.Role{{Name: roleName}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	origDB := testMgr.db
	testMgr.db = &failSetKeyDB{Driver: origDB, collection: usersCollection, key: userTwo}
	_, err := testMgr.updateRole(roleName, &authn.Role{
		ClusterACLs: []*authn.CluACL{{ID: cluster, Access: apc.AccessRW}},
	})
	testMgr.db = origDB

	tassert.Errorf(t, err != nil, "expected updateRole to fail")
	rInfo, _, err := testMgr.lookupRole(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, rInfo.ClusterACLs[0].Access == apc.AccessRW,
		"expected canonical role to keep updated RW access, got %s", rInfo.ClusterACLs[0].Access)
	uInfo, _, err := testMgr.lookupUser(userOne)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, uInfo.Roles[0].ClusterACLs[0].Access == apc.AccessRW,
		"expected %q role update to succeed best-effort, got %s", userOne, uInfo.Roles[0].ClusterACLs[0].Access)
	uInfo, _, err = testMgr.lookupUser(userTwo)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, uInfo.Roles[0].ClusterACLs[0].Access == apc.AccessRO,
		"expected %q failed write to keep old RO access, got %s", userTwo, uInfo.Roles[0].ClusterACLs[0].Access)
}

func TestRemoveRoleFromAllUsers(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "doomed-role"
		userOne  = "user-one"
		userTwo  = "user-two"
	)
	role := &authn.Role{Name: roleName, ClusterACLs: []*authn.CluACL{{ID: "clu", Access: apc.AccessRO}}}
	if _, err := testMgr.addRole(role); err != nil {
		t.Fatal(err)
	}
	for _, uid := range []string{userOne, userTwo} {
		if _, err := testMgr.addUser(&authn.User{
			ID:       uid,
			Password: "pass",
			Roles:    []*authn.Role{{Name: roleName}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("GetFailure", func(t *testing.T) {
		origDB := testMgr.db
		testMgr.db = &failGetCollectionDB{Driver: origDB, collection: usersCollection}
		_, err := testMgr.removeRoleFromAllUsers(roleName)
		testMgr.db = origDB

		tassert.Errorf(t, err != nil, "expected removeRoleFromAllUsers to fail")
		users, err := testMgr.loadRoleUsers(roleName)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, slices.Contains(users, userOne), "expected %q in role index for %q", userOne, roleName)
		tassert.Errorf(t, slices.Contains(users, userTwo), "expected %q in role index for %q", userTwo, roleName)
		for _, uid := range []string{userOne, userTwo} {
			uInfo, _, err := testMgr.lookupUser(uid)
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, len(uInfo.Roles) == 1, "expected %q to keep one role, got %d", uid, len(uInfo.Roles))
			tassert.Errorf(t, uInfo.Roles[0].Name == roleName, "expected %q to keep role %q, got %q",
				uid, roleName, uInfo.Roles[0].Name)
		}
	})

	if _, err := testMgr.removeRoleFromAllUsers(roleName); err != nil {
		t.Fatal(err)
	}
	for _, uid := range []string{userOne, userTwo} {
		uInfo, _, err := testMgr.lookupUser(uid)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, len(uInfo.Roles) == 0, "expected %q to have no roles, got %d", uid, len(uInfo.Roles))
	}
	users, err := testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, users == nil, "expected index entry removed, got %v", users)
}

func TestRoleIndexUserLifecycle(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleA    = "lifecycle-a"
		roleB    = "lifecycle-b"
		userID   = "lifecycle-user"
		userPass = "lifecycle-pass"
	)
	for _, spec := range []*authn.Role{
		{Name: roleA, ClusterACLs: []*authn.CluACL{{ID: "clu-a", Access: apc.AccessRO}}},
		{Name: roleB, ClusterACLs: []*authn.CluACL{{ID: "clu-b", Access: apc.AccessRW}}},
	} {
		if _, err := testMgr.addRole(spec); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := testMgr.addUser(&authn.User{
		ID:       userID,
		Password: userPass,
		Roles:    []*authn.Role{{Name: roleA}},
	}); err != nil {
		t.Fatal(err)
	}
	usersA, err := testMgr.loadRoleUsers(roleA)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(usersA, userID), "expected user in %q index after add", roleA)

	if _, err := testMgr.updateUser(userID, &authn.User{Roles: []*authn.Role{{Name: roleB}}}); err != nil {
		t.Fatal(err)
	}
	usersA, err = testMgr.loadRoleUsers(roleA)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, !slices.Contains(usersA, userID), "expected user removed from %q index after update", roleA)
	usersB, err := testMgr.loadRoleUsers(roleB)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, slices.Contains(usersB, userID), "expected user in %q index after update", roleB)

	if _, err := testMgr.delUser(userID); err != nil {
		t.Fatal(err)
	}
	usersB, err = testMgr.loadRoleUsers(roleB)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, !slices.Contains(usersB, userID), "expected user removed from %q index after delete", roleB)
}

func TestDelRoleRemovesFromUsers(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "delete-me"
		userID   = "role-holder"
	)
	if _, err := testMgr.addRole(&authn.Role{
		Name:        roleName,
		ClusterACLs: []*authn.CluACL{{ID: "clu", Access: apc.AccessRO}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := testMgr.addUser(&authn.User{
		ID:       userID,
		Password: "pass",
		Roles:    []*authn.Role{{Name: roleName}},
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := testMgr.delRole(roleName); err != nil {
		t.Fatal(err)
	}
	if _, _, err := testMgr.lookupRole(roleName); err == nil {
		t.Fatal("expected role to be deleted")
	}
	uInfo, _, err := testMgr.lookupUser(userID)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(uInfo.Roles) == 0, "expected role stripped from user, got %v", uInfo.Roles)
}

func TestAddUserDropsMissingRoles(t *testing.T) {
	const adminPass = "admin-pass"
	t.Setenv(env.AisAuthAdminPassword, adminPass)
	testMgr := newMgrWithConf(t, &authn.Config{
		Server: authn.ServerConf{Secret: "test-secret", Expire: cos.Duration(time.Hour)},
	})

	const (
		roleName = "missing-role"
		userID   = "missing-role-holder"
	)
	if _, err := testMgr.addUser(&authn.User{
		ID:       userID,
		Password: "pass",
		Roles:    []*authn.Role{{Name: roleName, ClusterACLs: []*authn.CluACL{{ID: "clu", Access: apc.AccessRO}}}},
	}); err != nil {
		t.Fatal(err)
	}

	uInfo, _, err := testMgr.lookupUser(userID)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(uInfo.Roles) == 0, "expected role missing from collection to be dropped, got %v", uInfo.Roles)
	users, err := testMgr.loadRoleUsers(roleName)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, !slices.Contains(users, userID), "expected %q not indexed for missing role %q, got %v", userID, roleName, users)
}

//
// shared fixtures ----------------------------------------------------------
//

var (
	users     = []string{"user1", "user2", "user3"}
	passs     = []string{"pass2", "pass1", "passs"}
	guestRole = &authn.Role{
		Name:        GuestRole,
		Description: "Read-only access to buckets",
		ClusterACLs: []*authn.CluACL{
			{ID: "test-clu-id", Access: apc.AccessRO},
		},
	}
)

func createUsers(mgr *mgr, t *testing.T) {
	for idx := range users {
		user := &authn.User{ID: users[idx], Password: passs[idx], Roles: []*authn.Role{guestRole}}
		_, err := mgr.addUser(user)
		if err != nil {
			t.Errorf("Failed to create user %s: %v", users[idx], err)
		}
	}

	srvUsers, _, err := mgr.userList()
	tassert.CheckFatal(t, err)
	expectedUsersCount := len(users) + 1 // including the admin user
	if len(srvUsers) != expectedUsersCount {
		t.Errorf("User count mismatch. Found %d users instead of %d", len(srvUsers), expectedUsersCount)
	}
	for _, username := range users {
		if _, ok := srvUsers[username]; !ok {
			t.Errorf("User %q not found", username)
		}
	}
}

func deleteUsers(mgr *mgr, skipNotExist bool, t *testing.T) {
	for _, username := range users {
		_, err := mgr.delUser(username)
		if err != nil && (!cos.IsNotExist(err) || !skipNotExist) {
			t.Errorf("Failed to delete user %s: %v", username, err)
		}
	}
}

func testInvalidUser(mgr *mgr, t *testing.T) {
	user := &authn.User{ID: users[0], Password: passs[1], Roles: []*authn.Role{guestRole}}
	_, err := mgr.addUser(user)
	if err == nil {
		t.Errorf("User with the existing name %s was created", users[0])
	}

	nonexisting := "someuser"
	_, err = mgr.delUser(nonexisting)
	if err == nil {
		t.Errorf("Non-existing user %s was deleted", nonexisting)
	}
}

func testUserDelete(mgr *mgr, t *testing.T) {
	const (
		username = "newuser"
		userpass = "newpass"
	)
	user := &authn.User{ID: username, Password: userpass, Roles: []*authn.Role{guestRole}}
	_, err := mgr.addUser(user)
	if err != nil {
		t.Errorf("Failed to create user %s: %v", username, err)
	}
	srvUsers, _, err := mgr.userList()
	tassert.CheckFatal(t, err)
	expectedUsersCount := len(users) + 2 // including the admin user and the new user
	if len(srvUsers) != expectedUsersCount {
		t.Errorf("Expected %d users but found %d", expectedUsersCount, len(srvUsers))
	}

	clu := authn.CluACL{
		ID:    "ABCD",
		Alias: "cluster-test",
		URLs:  []string{"http://localhost:8080"},
	}
	if _, err := mgr.db.Set(clustersCollection, clu.ID, clu); err != nil {
		t.Error(err)
	}
	defer mgr.delCluster(clu.ID)

	loginMsg := &authn.LoginMsg{}
	token, _, err := mgr.issueToken(username, userpass, loginMsg)
	if err != nil || token == "" {
		t.Errorf("Failed to generate token for %s: %v", username, err)
	}

	_, err = mgr.delUser(username)
	if err != nil {
		t.Errorf("Failed to delete user %s: %v", username, err)
	}
	srvUsers, _, err = mgr.userList()
	tassert.CheckFatal(t, err)
	expectedUsersCount = len(users) + 1 // including the admin user
	if len(srvUsers) != expectedUsersCount {
		t.Errorf("Expected %d users but found %d", expectedUsersCount, len(srvUsers))
	}
	token, _, err = mgr.issueToken(username, userpass, loginMsg)
	if err == nil {
		t.Errorf("Token issued for deleted user %s: %v", username, token)
	} else if err != errInvalidCredentials {
		t.Errorf("Invalid error: %v", err)
	}
}

func createCM(t *testing.T, conf *authn.Config) *config.ConfManager {
	tmp := t.TempDir()
	path := filepath.Join(tmp, fname.AuthNConfig)
	err := jsp.SaveMeta(path, conf, nil)
	tassert.Fatalf(t, err == nil, "failed to write config: %v", err)
	cm := config.NewConfManager()
	cm.Init(path)
	return cm
}

// Create a CM with a pre-configured config struct
func createEmptyCM(t *testing.T) *config.ConfManager {
	conf := &authn.Config{Server: authn.ServerConf{Secret: "mytestsecret"}}
	return createCM(t, conf)
}

func createRSAManager(t *testing.T, jwksStore authnkvdb.AuthStorageDriver) *signing.RSAKeyManager {
	tmp := t.TempDir()
	conf := &config.RSAKeyConfig{
		Size:     2048,
		Filepath: filepath.Join(tmp, fname.AuthNRSAKey),
	}
	rm := signing.NewRSAKeyManager(conf, "valid-length-passphrase", jwksStore)
	err := rm.Init()
	tassert.CheckFatal(t, err)
	return rm
}

func createManagerWithAdmin(t *testing.T, cm *config.ConfManager, rm *signing.RSAKeyManager, driver kvdb.Driver) (*mgr, error) {
	t.Setenv(env.AisAuthAdminPassword, "admin-pass-for-test")
	m, _, err := newMgr(cm, rm, driver)
	return m, err
}

func TestManager(t *testing.T) {
	driver := &authnkvdb.Driver{Driver: mock.NewDBDriver()}
	cm := createEmptyCM(t)
	rm := createRSAManager(t, driver)
	// NOTE: new manager initializes users DB and adds a default user as a Guest
	mgr, err := createManagerWithAdmin(t, cm, rm, driver)
	tassert.CheckError(t, err)
	createUsers(mgr, t)
	testInvalidUser(mgr, t)
	testUserDelete(mgr, t)
	deleteUsers(mgr, false, t)
}

func TestManagerNoAdminPass(t *testing.T) {
	driver := &authnkvdb.Driver{Driver: mock.NewDBDriver()}
	cm := createEmptyCM(t)
	rm := createRSAManager(t, driver)
	// If no admin password exists in env, initializing manager must fail
	_, _, err := newMgr(cm, rm, driver)
	if err == nil {
		t.Fatal("expected error initializing manager without admin password Env, got nil")
	}
}

func TestToken(t *testing.T) {
	var (
		err   error
		token string
	)
	driver := &authnkvdb.Driver{Driver: mock.NewDBDriver()}
	cm := createEmptyCM(t)
	rm := createRSAManager(t, driver)
	mgr, err := createManagerWithAdmin(t, cm, rm, driver)
	tassert.CheckFatal(t, err)
	createUsers(mgr, t)
	defer deleteUsers(mgr, false, t)

	clu := authn.CluACL{
		ID:    "ABCD",
		Alias: "cluster-test",
		URLs:  []string{"http://localhost:8080"},
	}
	if _, err := mgr.db.Set(clustersCollection, clu.ID, clu); err != nil {
		t.Error(err)
	}
	defer mgr.delCluster(clu.ID)

	// correct user creds
	shortExpiration := 2 * time.Minute
	loginMsg := &authn.LoginMsg{ExpiresIn: &shortExpiration}
	token, _, err = mgr.issueToken(users[1], passs[1], loginMsg)
	if err != nil || token == "" {
		t.Errorf("Failed to generate token for %s: %v", users[1], err)
	}
	info, err := mgr.validateToken(t.Context(), token)
	if err != nil {
		t.Fatalf("Failed to decrypt token %v: %v", token, err)
	}
	sub, err := info.GetSubject()
	tassert.CheckFatal(t, err)
	if sub != users[1] {
		t.Errorf("Invalid subject %s returned for token of %s", sub, users[1])
	}

	// incorrect user creds
	loginMsg = &authn.LoginMsg{}
	tokenInval, _, err := mgr.issueToken(users[1], passs[0], loginMsg)
	if tokenInval != "" || err == nil {
		t.Errorf("Some token generated for incorrect user creds: %v", tokenInval)
	}

	// expired token test
	expiredClaims := tok.StandardClaims(
		&jwt.RegisteredClaims{
			Subject:   users[1],
			ExpiresAt: jwt.NewNumericDate(time.Now().UTC().Add(-time.Minute)),
			IssuedAt:  jwt.NewNumericDate(time.Now().UTC().Add(-2 * time.Minute)),
		},
		nil,
		nil,
	)
	expiredToken, err := mgr.getSigner().SignToken(expiredClaims)
	tassert.CheckFatal(t, err)
	_, err = mgr.validateToken(t.Context(), expiredToken)
	tassert.Fatalf(t, errors.Is(err, tok.ErrTokenExpired), "Token must be expired: %s", expiredToken)
}

func TestMergeCluACLS(t *testing.T) {
	tests := []struct {
		title    string
		cluFlt   string
		toACLs   []*authn.CluACL
		fromACLs []*authn.CluACL
		resACLs  []*authn.CluACL
		union    bool
	}{
		{
			title: "The same lists",
			toACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
			},
			fromACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
			},
			resACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
			},
		},
		{
			title: "Update permissions only",
			toACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
			},
			fromACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 40,
				},
			},
			resACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 40,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
			},
		},
		{
			title: "Append new cluster",
			toACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
			},
			fromACLs: []*authn.CluACL{
				{
					ID:     "abcde",
					Alias:  "third",
					Access: 40,
				},
				{
					ID:     "hijk",
					Alias:  "fourth",
					Access: 40,
				},
			},
			resACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
				{
					ID:     "abcde",
					Alias:  "third",
					Access: 40,
				},
				{
					ID:     "hijk",
					Alias:  "fourth",
					Access: 40,
				},
			},
		},
		{
			title: "Update permissions for existing cluster and append new ones",
			toACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
			},
			fromACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 40,
				},
				{
					ID:     "abcde",
					Alias:  "third",
					Access: 60,
				},
			},
			resACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 40,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
				{
					ID:     "abcde",
					Alias:  "third",
					Access: 60,
				},
			},
		},
		{
			title:  "Append only 'abcde' cluster",
			cluFlt: "abcde",
			toACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
			},
			fromACLs: []*authn.CluACL{
				{
					ID:     "abcde",
					Alias:  "third",
					Access: 40,
				},
				{
					ID:     "hijk",
					Alias:  "fourth",
					Access: 40,
				},
			},
			resACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 20,
				},
				{
					ID:     "5678",
					Alias:  "second",
					Access: 20,
				},
				{
					ID:     "abcde",
					Alias:  "third",
					Access: 40,
				},
			},
		},
		{
			title: "Union permissions for the same cluster",
			union: true,
			toACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 0b0100,
				},
			},
			fromACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 0b0010,
				},
			},
			resACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 0b0110,
				},
			},
		},
		{
			title: "Drop nil entries",
			union: true,
			toACLs: []*authn.CluACL{
				nil,
				{
					ID:     "1234",
					Alias:  "one",
					Access: 0b0100,
				},
			},
			fromACLs: []*authn.CluACL{
				nil,
				{
					ID:     "1234",
					Alias:  "one",
					Access: 0b0010,
				},
			},
			resACLs: []*authn.CluACL{
				{
					ID:     "1234",
					Alias:  "one",
					Access: 0b0110,
				},
			},
		},
	}
	for _, test := range tests {
		res := authn.MergeClusterACLs(test.toACLs, test.fromACLs, test.cluFlt, test.union)
		if len(res) != len(test.resACLs) {
			t.Errorf("%s[filter: %s]: length %d != %d", test.title, test.cluFlt, len(res), len(test.resACLs))
			continue
		}
		for i, r := range res {
			if r.String() != test.resACLs[i].String() || r.Access != test.resACLs[i].Access {
				t.Errorf("%s[filter: %s]: %v[%v] != %v[%v]", test.title, test.cluFlt, r, r.Access, test.resACLs[i], test.resACLs[i].Access)
			}
		}
	}
}

func newBck(name, provider, uuid string) cmn.Bck {
	return cmn.Bck{
		Name:     name,
		Provider: provider,
		Ns:       cmn.Ns{UUID: uuid},
	}
}

func TestMergeBckACLS(t *testing.T) {
	tests := []struct {
		title    string
		cluFlt   string
		toACLs   []*authn.BckACL
		fromACLs []*authn.BckACL
		resACLs  []*authn.BckACL
		union    bool
	}{
		{
			title: "Nothing to update",
			toACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 20,
				},
			},
			fromACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
			},
			resACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 20,
				},
			},
		},
		{
			title: "Update permissions only",
			toACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 20,
				},
			},
			fromACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 40,
				},
			},
			resACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 40,
				},
			},
		},
		{
			title: "Append new buckets",
			toACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 20,
				},
			},
			fromACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 30,
				},
				{
					Bck:    newBck("bck", "aws", "5678"),
					Access: 40,
				},
				{
					Bck:    newBck("bck1", "ais", "1234"),
					Access: 50,
				},
			},
			resACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 30,
				},
				{
					Bck:    newBck("bck", "aws", "5678"),
					Access: 40,
				},
				{
					Bck:    newBck("bck1", "ais", "1234"),
					Access: 50,
				},
			},
		},
		{
			title: "Update permissions for existing buckets and append new ones",
			toACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 20,
				},
			},
			fromACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck2", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 70,
				},
			},
			resACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 70,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 20,
				},
				{
					Bck:    newBck("bck2", "ais", "1234"),
					Access: 20,
				},
			},
		},
		{
			title:  "Append and update buckets of '5678' cluster only",
			cluFlt: "5678",
			toACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 20,
				},
			},
			fromACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck2", "ais", "5678"),
					Access: 60,
				},
				{
					Bck:    newBck("bck2", "ais", "1234"),
					Access: 70,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 90,
				},
			},
			resACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 20,
				},
				{
					Bck:    newBck("bck", "ais", "5678"),
					Access: 90,
				},
				{
					Bck:    newBck("bck2", "ais", "5678"),
					Access: 60,
				},
			},
		},
		{
			title: "Union permissions for the same bucket",
			union: true,
			toACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 0b0100,
				},
			},
			fromACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 0b0010,
				},
			},
			resACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 0b0110,
				},
			},
		},
		{
			title: "Drop nil entries",
			union: true,
			toACLs: []*authn.BckACL{
				nil,
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 0b0100,
				},
			},
			fromACLs: []*authn.BckACL{
				nil,
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 0b0010,
				},
			},
			resACLs: []*authn.BckACL{
				{
					Bck:    newBck("bck", "ais", "1234"),
					Access: 0b0110,
				},
			},
		},
	}
	for _, test := range tests {
		res := authn.MergeBckACLs(test.toACLs, test.fromACLs, test.cluFlt, test.union)
		if len(res) != len(test.resACLs) {
			t.Errorf("%s[filter: %s]: length %d != %d", test.title, test.cluFlt, len(res), len(test.resACLs))
			continue
		}
		for i, r := range res {
			if !r.Bck.Equal(&test.resACLs[i].Bck) || r.Access != test.resACLs[i].Access {
				t.Errorf("%s[filter: %s]: %v[%v] != %v[%v]", test.title, test.cluFlt, r.Bck, r.Access, test.resACLs[i], test.resACLs[i].Access)
			}
		}
	}
}

func TestMgrRotateKeyHMAC(t *testing.T) {
	t.Setenv(env.AisAuthAdminPassword, "admin-pass-for-test")
	conf := &authn.Config{
		Server: authn.ServerConf{
			Secret: "test-secret-for-hmac",
			Expire: cos.Duration(time.Hour),
		},
	}
	testMgr := newMgrWithConf(t, conf)
	err := testMgr.rotateKey()
	tassert.Fatalf(t, errors.Is(err, errInvalidRotation), "expected errInvalidRotation for HMAC signer, got %v", err)
}

func TestMgrRotateKeyRSA(t *testing.T) {
	driver := &authnkvdb.Driver{Driver: mock.NewDBDriver()}
	cm := createEmptyCM(t)
	rm := createRSAManager(t, driver)
	testMgr, err := createManagerWithAdmin(t, cm, rm, driver)
	tassert.CheckFatal(t, err)

	loginMsg := &authn.LoginMsg{}
	token, _, err := testMgr.issueToken(adminUserID, "admin-pass-for-test", loginMsg)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, token != "", "expected non-empty token")
	_, err = testMgr.validateToken(t.Context(), token)
	tassert.CheckFatal(t, err)

	err = testMgr.rotateKey()
	tassert.CheckFatal(t, err)

	// Pre-rotation token must still validate
	_, err = testMgr.validateToken(t.Context(), token)
	tassert.CheckFatal(t, err)

	// Post-rotation token must validate
	token2, _, err := testMgr.issueToken(adminUserID, "admin-pass-for-test", loginMsg)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, token2 != "", "expected non-empty token after rotation")
	_, err = testMgr.validateToken(t.Context(), token2)
	tassert.CheckFatal(t, err)
}

func TestValidatePassphrase(t *testing.T) {
	tests := []struct {
		name      string
		envValue  string
		envSet    bool
		wantPass  string
		wantError bool
	}{
		{
			name:      "env not set",
			envSet:    false,
			wantPass:  "",
			wantError: false,
		},
		{
			name:      "env set empty",
			envSet:    true,
			wantPass:  "",
			wantError: true,
		},
		{
			name:      "minimum length",
			envValue:  "word123!",
			envSet:    true,
			wantError: false,
		},
		{
			name:      "low entropy",
			envValue:  "aaa bbb ccc",
			envSet:    true,
			wantError: true,
		},
		{
			name:      "with space",
			envValue:  "my pass phrase",
			envSet:    true,
			wantError: false,
		},
		{
			name:      "with tab",
			envValue:  "valid\tpass",
			envSet:    true,
			wantError: true,
		},
		{
			name:      "with newline",
			envValue:  "valid\npass",
			envSet:    true,
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.envSet {
				t.Setenv("AIS_AUTHN_PRIVATE_KEY_PASS", tt.envValue)
			}

			gotPass, err := validatePassphrase()

			if tt.wantError {
				tassert.Errorf(t, err != nil, "expected error for passphrase %q", tt.envValue)
			} else {
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, string(gotPass) == tt.envValue, "got passphrase %q, expected %q", gotPass, tt.envValue)
			}
		})
	}
}

func TestRequestBodyLimit(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		for _, large := range []bool{false, true} {
			t.Run(fmt.Sprintf("chunked=%t/large=%t", chunked, large), func(t *testing.T) {
				h := &hserv{mux: http.NewServeMux()}
				called := false
				h.registerHandler("/test", func(w http.ResponseWriter, r *http.Request) {
					called = true
					var msg apc.ActMsg
					if err := cmn.ReadJSON(w, r, &msg); err != nil {
						return
					}
					w.WriteHeader(http.StatusNoContent)
				})
				size := cmn.MaxCtrlBodySize
				if large {
					size++
				}
				const envelope = `{"action":""}`
				body := `{"action":"` + strings.Repeat("x", size-len(envelope)) + `"}`
				r := httptest.NewRequest(http.MethodPost, "/test/", strings.NewReader(body))
				if chunked {
					r.ContentLength = -1
				}
				w := httptest.NewRecorder()
				h.mux.ServeHTTP(w, r)
				if large {
					// known size: rejected before the handler; chunked: the handler's (limited) read fails
					tassert.Fatalf(t, w.Code == http.StatusRequestEntityTooLarge && (chunked || !called),
						"oversized request: status %d, reached handler: %t", w.Code, called)
				} else {
					tassert.Fatalf(t, called && w.Code == http.StatusNoContent, "valid request rejected: %d", w.Code)
				}
			})
		}
	}
}
