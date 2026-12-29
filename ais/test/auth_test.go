// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

func authNBP() api.BaseParams {
	bp := tools.BaseAPIParams()
	bp.URL = os.Getenv(env.AisAuthURL)
	return bp
}

func registerCluster(t *testing.T, bp api.BaseParams, clu authn.CluACL) {
	err := authn.RegisterCluster(bp, clu)
	if err == nil {
		t.Cleanup(func() { authn.UnregisterCluster(bp, clu) })
		return
	}
	var herr *cmn.ErrHTTP
	if errors.As(err, &herr) && herr.Status == http.StatusConflict {
		return
	}
	tassert.CheckFatal(t, err)
}

func expectStatus(t *testing.T, err error, status int) {
	t.Helper()
	tassert.Fatalf(t, err != nil, "expected status %d", status)
	var herr *cmn.ErrHTTP
	tassert.Fatalf(t, errors.As(err, &herr), "expected ErrHTTP, got %v", err)
	tassert.Fatalf(t, herr.Status == status, "expected %d, got %d", status, herr.Status)
}

func expectNoTokenTcode(t *testing.T, err error) {
	t.Helper()
	expectStatus(t, err, http.StatusUnauthorized)
	herr := cmn.AsErrHTTP(err)
	tassert.Fatalf(t, herr.TypeCode == authn.TcodeNoToken, "expected tcode %q, got %q", authn.TcodeNoToken, herr.TypeCode)
}

// promoteTestDir returns a writable directory under the hard-coded promote root.
func promoteTestDir(t *testing.T) string {
	t.Helper()
	if err := os.MkdirAll(apc.PromoteRoot, 0o755); err != nil {
		t.Skipf("cannot create %s: %v", apc.PromoteRoot, err)
	}
	dir, err := os.MkdirTemp(apc.PromoteRoot, "prm-") //nolint:usetesting // t.TempDir is rooted at $TMPDIR; promote requires apc.PromoteRoot
	if err != nil {
		t.Skipf("cannot create under %s: %v", apc.PromoteRoot, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func expectETLAccessDenied(t *testing.T, bp api.BaseParams, status int) {
	t.Helper()
	tests := []struct {
		name string
		run  func() error
	}{
		{"delete", func() error { return api.ETLDelete(bp, "missing-etl") }},
		{"get", func() error { _, err := api.ETLList(bp); return err }},
		{"post-start", func() error { return api.ETLStart(bp, "missing-etl") }},
		{"post-stop", func() error { return api.ETLStop(bp, "missing-etl") }},
		{"put", func() error { _, err := api.ETLInit(bp, nil); return err }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { expectStatus(t, test.run(), status) })
	}
}

func TestAuthRemoteBucketFirstTouchAccess(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true, RequiresRemoteCluster: true})

	bp := tools.BaseAPIParams()
	remoteBP := tools.BaseAPIParams(tools.RemoteCluster.URL)
	smap, err := api.GetClusterMap(bp)
	tassert.CheckFatal(t, err)
	authBP := authNBP()
	registerCluster(t, authBP, authn.CluACL{ID: smap.UUID, URLs: []string{bp.URL}})

	for _, test := range []struct {
		name        string
		token       string
		exists      bool
		backend     bool
		blob        bool
		createBck   bool
		setBackend  bool
		updateProps bool
		prefetch    bool
		shardIndex  bool
		createNBI   bool
		move        bool
		cluAccess   apc.AccessAttrs
		op          func(bp api.BaseParams, bck cmn.Bck) error
		wantStatus  int
		wantPresent bool
	}{
		{name: "unauthenticated", exists: true, wantStatus: http.StatusUnauthorized},
		{name: "unauthenticated-missing", wantStatus: http.StatusUnauthorized},
		{name: "authenticated", token: bp.Token, exists: true, wantStatus: http.StatusOK, wantPresent: true},
		{name: "non-admin-blob-download", exists: true, blob: true, wantStatus: http.StatusNotFound, wantPresent: true},
		{name: "non-admin-create-with-backend", exists: true, createBck: true, wantStatus: http.StatusForbidden},
		{name: "non-admin-set-unregistered-backend", exists: true, setBackend: true, wantStatus: http.StatusForbidden},
		{name: "non-admin-update-linked-bucket", exists: true, backend: true, updateProps: true, wantStatus: http.StatusOK, wantPresent: true},
		{name: "authenticated-linked-backend", exists: true, backend: true, wantStatus: http.StatusOK, wantPresent: true},
		{name: "read-only-prefetch", exists: true, prefetch: true, wantStatus: http.StatusForbidden},
		{name: "unauthenticated-shard-index", exists: true, shardIndex: true, wantStatus: http.StatusUnauthorized},
		{name: "unauthenticated-create-inventory", exists: true, createNBI: true, wantStatus: http.StatusUnauthorized},
		{name: "unauthenticated-move", exists: true, move: true, wantStatus: http.StatusMethodNotAllowed},
		{name: "unauthenticated-unknown-bck-post", exists: true, op: bckAct(http.MethodPost, "bogus"), wantStatus: http.StatusBadRequest},
		{name: "unauthenticated-unknown-bck-post-missing", op: bckAct(http.MethodPost, "bogus"), wantStatus: http.StatusBadRequest},
		{name: "unauthenticated-rebalance-bck-post", exists: true, op: bckAct(http.MethodPost, apc.ActRebalance), wantStatus: http.StatusBadRequest},
		{name: "unauthenticated-unknown-bck-put", exists: true, op: bckAct(http.MethodPut, "bogus"), wantStatus: http.StatusBadRequest},
		{name: "list-perm-unsupported-bck-post", exists: true, cluAccess: apc.AceObjLIST, op: bckAct(http.MethodPost, apc.ActList), wantStatus: http.StatusBadRequest},
		{name: "list-perm-unsupported-bck-put", exists: true, cluAccess: apc.AceObjLIST, op: bckAct(http.MethodPut, apc.ActList), wantStatus: http.StatusBadRequest},
		{name: "unauthenticated-mpt-upload", exists: true, op: objPostAct(apc.ActMptUpload), wantStatus: http.StatusUnauthorized},
		{name: "unauthenticated-mpt-upload-missing", op: objPostAct(apc.ActMptUpload), wantStatus: http.StatusUnauthorized},
		{name: "unauthenticated-mpt-complete", exists: true, op: objPostAct(apc.ActMptComplete), wantStatus: http.StatusUnauthorized},
		{name: "unauthenticated-mpt-complete-missing", op: objPostAct(apc.ActMptComplete), wantStatus: http.StatusUnauthorized},
		{name: "read-only-mpt-upload", exists: true, cluAccess: apc.AccessRO, op: objPostAct(apc.ActMptUpload), wantStatus: http.StatusForbidden},
		{name: "read-only-mpt-complete", exists: true, cluAccess: apc.AccessRO, op: objPostAct(apc.ActMptComplete), wantStatus: http.StatusForbidden},
		{name: "unauthenticated-mpt-abort-post", exists: true, op: objPostAct(apc.ActMptAbort), wantStatus: http.StatusBadRequest},
		{name: "unauthenticated-mpt-abort-post-missing", op: objPostAct(apc.ActMptAbort), wantStatus: http.StatusBadRequest},
		{name: "non-admin-mpt-upload", exists: true, cluAccess: apc.AccessRW, op: mptUpload, wantStatus: http.StatusOK, wantPresent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			remoteBck := cmn.Bck{Name: "remote-" + trand.String(10), Provider: apc.AIS}
			linkedBck := cmn.Bck{
				Name: remoteBck.Name, Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID},
			}
			if test.exists {
				tools.CreateBucket(t, remoteBP.URL, remoteBck, nil, true /*cleanup*/)
			}
			t.Cleanup(func() { _ = api.EvictRemoteBucket(bp, linkedBck, false /*keepMD*/) })

			testBP := bp
			testBP.Token = test.token
			requestBck := linkedBck
			backendProps := &cmn.BpropsToSet{BackendBck: &cmn.BackendBckToSet{
				Name: apc.Ptr(linkedBck.Name), Provider: apc.Ptr(linkedBck.Provider), Ns: &linkedBck.Ns,
			}}
			if test.blob {
				testBP = loginWithACLs(t, authBP, bp, smap.UUID, nil, apc.AccessRW)
			}
			if test.cluAccess != 0 {
				testBP = loginWithACLs(t, authBP, bp, smap.UUID, nil, test.cluAccess)
			}
			if test.prefetch {
				testBP = loginWithACLs(t, authBP, bp, smap.UUID, nil, apc.AccessRO)
			}
			if test.createBck {
				requestBck = cmn.Bck{Name: "local-" + trand.String(10), Provider: apc.AIS}
				testBP = loginWithACLs(t, authBP, bp, smap.UUID, nil, apc.AceCreateBucket)
				t.Cleanup(func() { _ = api.DestroyBucket(bp, requestBck) })
			}
			if test.backend {
				_, err := api.ListObjects(bp, linkedBck, nil, api.ListArgs{})
				tassert.CheckFatal(t, err)
				localBck := cmn.Bck{Name: "local-" + trand.String(10), Provider: apc.AIS}
				tools.CreateBucket(t, bp.URL, localBck, backendProps, true /*cleanup*/)
				tassert.CheckFatal(t, api.EvictRemoteBucket(bp, linkedBck, false /*keepMD*/))

				aclBck := cmn.Bck{Name: localBck.Name, Provider: localBck.Provider, Ns: cmn.Ns{UUID: smap.UUID}}
				access := apc.AceBckHEAD
				if test.updateProps {
					access = apc.AcePATCH
				}
				testBP = loginWithACLs(t, authBP, bp, smap.UUID,
					[]*authn.BckACL{{Bck: aclBck, Access: access}}, 0)
				requestBck = localBck
			}
			if test.setBackend {
				localBck := cmn.Bck{Name: "local-" + trand.String(10), Provider: apc.AIS}
				tools.CreateBucket(t, bp.URL, localBck, nil, true /*cleanup*/)
				aclBck := cmn.Bck{Name: localBck.Name, Provider: localBck.Provider, Ns: cmn.Ns{UUID: smap.UUID}}
				testBP = loginWithACLs(t, authBP, bp, smap.UUID,
					[]*authn.BckACL{{Bck: aclBck, Access: apc.AcePATCH}}, 0)
				requestBck = localBck
			}
			var err error
			switch {
			case test.op != nil:
				err = test.op(testBP, requestBck)
			case test.blob:
				_, err = api.BlobDownload(testBP, requestBck, "missing", &apc.BlobMsg{})
			case test.createBck:
				err = api.CreateBucket(testBP, requestBck, backendProps)
			case test.updateProps:
				_, err = api.SetBucketProps(testBP, requestBck,
					&cmn.BpropsToSet{LRU: &cmn.LRUConfToSet{Enabled: apc.Ptr(true)}})
			case test.backend:
				_, err = api.HeadBucket(testBP, requestBck, false /*dontAddRemote*/)
			case test.setBackend:
				_, err = api.SetBucketProps(testBP, requestBck, backendProps)
			case test.prefetch:
				_, err = api.Prefetch(testBP, requestBck, &apc.PrefetchMsg{})
			case test.shardIndex:
				_, err = api.IndexBucketShards(testBP, requestBck, &apc.IndexShardMsg{})
			case test.createNBI:
				_, err = api.CreateNBI(testBP, requestBck, &apc.CreateNBIMsg{})
			case test.move:
				_, err = api.RenameBucket(testBP, requestBck, cmn.Bck{Name: "dst-" + trand.String(10), Provider: apc.AIS})
			default:
				_, err = api.ListObjects(testBP, requestBck, nil, api.ListArgs{})
			}
			if test.wantStatus == http.StatusOK {
				tassert.CheckFatal(t, err)
			} else {
				expectStatus(t, err, test.wantStatus)
			}
			present, err := api.QueryBuckets(bp, cmn.QueryBcks(linkedBck), apc.FltPresent)
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, present == test.wantPresent, "%s presence: expected %t, got %t",
				linkedBck.String(), test.wantPresent, present)
		})
	}
}

func bckAct(method, action string) func(api.BaseParams, cmn.Bck) error {
	return func(bp api.BaseParams, bck cmn.Bck) error {
		return actReq(bp, method, apc.URLPathBuckets.Join(bck.Name), bck, action)
	}
}

func objPostAct(action string) func(api.BaseParams, cmn.Bck) error {
	return func(bp api.BaseParams, bck cmn.Bck) error {
		return actReq(bp, http.MethodPost, apc.URLPathObjects.Join(bck.Name, "obj-"+trand.String(8)), bck, action)
	}
}

func actReq(bp api.BaseParams, method, path string, bck cmn.Bck, action string) error {
	bp.Method = method
	reqParams := api.AllocRp()
	defer api.FreeRp(reqParams)
	{
		reqParams.BaseParams = bp
		reqParams.Path = path
		reqParams.Body = cos.MustMarshal(apc.ActMsg{Action: action})
		reqParams.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
		reqParams.Query = bck.AddToQuery(nil)
	}
	return reqParams.DoRequest()
}

func mptUpload(bp api.BaseParams, bck cmn.Bck) error {
	args := &api.MptArgs{BaseParams: bp, Bck: bck, ObjName: "mpt-" + trand.String(8)}
	uploadID, err := api.CreateMultipartUpload(args)
	if err != nil {
		return err
	}
	return api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: *args, UploadID: uploadID})
}

func TestAuth(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	var (
		aisBP  = tools.BaseAPIParams()
		authBP = authNBP()
		bck    = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		uid    = "user-" + trand.String(6)
		pass   = trand.String(12)
		role   = "role-" + trand.String(6)
	)

	smap, err := api.GetClusterMap(aisBP)
	tassert.CheckFatal(t, err)
	registerCluster(t, authBP, authn.CluACL{ID: smap.UUID, URLs: []string{aisBP.URL}})

	tassert.CheckFatal(t, api.CreateBucket(aisBP, bck, nil))
	t.Cleanup(func() { api.DestroyBucket(aisBP, bck) })

	tassert.CheckFatal(t, authn.AddRole(authBP, &authn.Role{
		Name:        role,
		BucketACLs:  []*authn.BckACL{{Bck: cmn.Bck{Name: bck.Name, Provider: bck.Provider, Ns: cmn.Ns{UUID: smap.UUID}}, Access: apc.AceBckHEAD}},
		ClusterACLs: []*authn.CluACL{{ID: smap.UUID, Access: apc.AceShowCluster}},
	}))
	t.Cleanup(func() { authn.DeleteRole(authBP, role) })

	r, err := authn.GetRole(authBP, role)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, authn.AddUser(authBP, &authn.User{ID: uid, Password: pass, Roles: []*authn.Role{r}}))
	t.Cleanup(func() { authn.DeleteUser(authBP, uid) })

	tok, err := authn.LoginUser(authBP, uid, pass, nil)
	tassert.CheckFatal(t, err)
	userBP := aisBP
	userBP.Token = tok.Token

	for _, test := range []struct {
		name, token string
		bck         cmn.Bck
		status      int
		wantDelta   int64
	}{
		{"rename-no-token", "", bck, http.StatusUnauthorized, 1},
		{"rename-forbidden", userBP.Token, bck, http.StatusForbidden, 1},
		{"rename-missing-bucket", aisBP.Token, cmn.Bck{Name: trand.String(10), Provider: apc.AIS}, http.StatusNotFound, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			bp := tools.BaseAPIParams(smap.Primary.URL(cmn.NetPublic))
			bp.Token = test.token
			before, err := api.GetDaemonStats(aisBP, smap.Primary)
			tassert.CheckFatal(t, err)
			expectStatus(t, api.RenameObject(bp, test.bck, "src", "dst"), test.status)
			after, err := api.GetDaemonStats(aisBP, smap.Primary)
			tassert.CheckFatal(t, err)
			delta := tools.GetNamedStatsVal(after, stats.ErrRenameCount) - tools.GetNamedStatsVal(before, stats.ErrRenameCount)
			tassert.Errorf(t, delta == test.wantDelta, "rename errors increased by %d, expected %d", delta, test.wantDelta)
		})
	}

	t.Run("success", func(t *testing.T) {
		t.Run("bucket", func(t *testing.T) {
			_, err := api.HeadBucket(userBP, bck, true)
			tassert.CheckFatal(t, err)
		})
		t.Run("cluster", func(t *testing.T) {
			_, err := api.GetClusterMap(userBP)
			tassert.CheckFatal(t, err)
		})
		t.Run("etl-admin", func(t *testing.T) {
			tools.CheckSkip(t, &tools.SkipTestArgs{RequiresETL: true})
			err := api.ETLStart(aisBP, "missing-etl")
			expectStatus(t, err, http.StatusNotFound)
		})
	})

	t.Run("forbidden", func(t *testing.T) {
		t.Run("bucket", func(t *testing.T) {
			_, err := api.ListObjects(userBP, bck, nil, api.ListArgs{})
			expectStatus(t, err, http.StatusForbidden)
		})
		t.Run("cluster", func(t *testing.T) {
			err := api.DestroyBucket(userBP, bck)
			expectStatus(t, err, http.StatusForbidden)
		})
		t.Run("etl", func(t *testing.T) {
			tools.CheckSkip(t, &tools.SkipTestArgs{RequiresETL: true})
			expectETLAccessDenied(t, userBP, http.StatusForbidden)
		})
	})

	t.Run("unauthorized", func(t *testing.T) {
		t.Run("empty", func(t *testing.T) {
			bp := aisBP
			bp.Token = ""
			_, err := api.HeadBucket(bp, bck, true)
			expectStatus(t, err, http.StatusUnauthorized)
		})
		t.Run("invalid", func(t *testing.T) {
			bp := aisBP
			bp.Token = "invalid"
			_, err := api.HeadBucket(bp, bck, true)
			expectStatus(t, err, http.StatusUnauthorized)
		})
		t.Run("etl", func(t *testing.T) {
			tools.CheckSkip(t, &tools.SkipTestArgs{RequiresETL: true})
			bp := aisBP
			bp.Token = ""
			expectETLAccessDenied(t, bp, http.StatusUnauthorized)
		})
		t.Run("authn-non-admin", func(t *testing.T) {
			userAuthBP := authBP
			userAuthBP.Token = tok.Token
			_, err := authn.GetRegisteredClusters(userAuthBP, authn.CluACL{ID: smap.UUID})
			expectStatus(t, err, http.StatusUnauthorized)
			_, err = authn.GetRole(userAuthBP, role)
			expectStatus(t, err, http.StatusUnauthorized)
		})
		t.Run("revoked", func(t *testing.T) {
			tok, err := authn.LoginUser(authBP, uid, pass, nil)
			tassert.CheckFatal(t, err)
			tassert.CheckFatal(t, authn.RevokeToken(authBP, tok.Token))
			time.Sleep(time.Second)
			bp := aisBP
			bp.Token = tok.Token
			_, err = api.HeadBucket(bp, bck, true)
			expectStatus(t, err, http.StatusUnauthorized)

			revokedBP := authBP
			revokedBP.Token = tok.Token
			_, err = authn.GetUser(revokedBP, uid)
			expectStatus(t, err, http.StatusUnauthorized)
		})
	})
}

// a bucket ACL applies only to the bucket in its namespace
func TestAuthNamespacedBucketACL(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	var (
		aisBP  = tools.BaseAPIParams()
		authBP = authNBP()
		name   = "auth-ns-" + trand.String(10)
		nsBck  = cmn.Bck{Name: name, Provider: apc.AIS, Ns: cmn.Ns{Name: "ns-" + trand.String(6)}}
		gBck   = cmn.Bck{Name: name, Provider: apc.AIS}
	)
	smap, err := api.GetClusterMap(aisBP)
	tassert.CheckFatal(t, err)
	registerCluster(t, authBP, authn.CluACL{ID: smap.UUID, URLs: []string{aisBP.URL}})

	tools.CreateBucket(t, aisBP.URL, nsBck, nil, true /*cleanup*/)
	tools.CreateBucket(t, aisBP.URL, gBck, nil, true /*cleanup*/)

	aclBck := nsBck
	aclBck.Ns.UUID = smap.UUID
	userBP := loginWithACLs(t, authBP, aisBP, smap.UUID, []*authn.BckACL{{Bck: aclBck, Access: apc.AccessRW}}, 0)

	_, err = api.ListObjects(userBP, nsBck, nil, api.ListArgs{})
	tassert.CheckFatal(t, err)
	_, err = api.ListObjects(userBP, gBck, nil, api.ListArgs{})
	expectStatus(t, err, http.StatusForbidden)
}

// loginWithACLs creates a role/user with the given ACLs and returns AIS BaseParams for that user.
func loginWithACLs(t *testing.T, authBP, aisBP api.BaseParams, cluID string, bckACLs []*authn.BckACL, cluAccess apc.AccessAttrs) api.BaseParams {
	t.Helper()
	var (
		uid  = "user-" + trand.String(6)
		pass = trand.String(12)
		role = "role-" + trand.String(6)
	)
	tassert.CheckFatal(t, authn.AddRole(authBP, &authn.Role{
		Name:        role,
		BucketACLs:  bckACLs,
		ClusterACLs: []*authn.CluACL{{ID: cluID, Access: cluAccess}},
	}))
	t.Cleanup(func() { authn.DeleteRole(authBP, role) })

	r, err := authn.GetRole(authBP, role)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, authn.AddUser(authBP, &authn.User{ID: uid, Password: pass, Roles: []*authn.Role{r}}))
	t.Cleanup(func() { authn.DeleteUser(authBP, uid) })

	tok, err := authn.LoginUser(authBP, uid, pass, nil)
	tassert.CheckFatal(t, err)
	bp := aisBP
	bp.Token = tok.Token
	return bp
}

func TestAuthOCIRegion(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})
	bp := tools.BaseAPIParams(tools.GetPrimaryURL())
	config, err := api.GetClusterConfig(bp)
	tassert.CheckFatal(t, err)
	if config.Backend.Get(apc.OCI) == nil {
		t.Skip("requires OCI backend")
	}
	smap, err := api.GetClusterMap(bp)
	tassert.CheckFatal(t, err)
	authBP := authNBP()
	registerCluster(t, authBP, authn.CluACL{ID: smap.UUID, URLs: []string{bp.URL}})

	bck := cmn.Bck{Name: "oci-" + trand.String(10), Provider: apc.OCI}
	tassert.CheckFatal(t, api.CreateBucket(bp, bck, nil, true /*dontHeadRemote*/))
	t.Cleanup(func() { tools.EvictRemoteBucket(t, bp.URL, bck, false /*keepMD*/) })
	aclBck := bck
	aclBck.Ns.UUID = smap.UUID
	patchBP := loginWithACLs(t, authBP, bp, smap.UUID, []*authn.BckACL{{Bck: aclBck, Access: apc.AcePATCH}}, 0)

	for _, test := range []struct{ name, region string }{
		{"dotted", "attacker.test"},
		{"unknown", "us-unknown-1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			props := &cmn.BpropsToSet{Extra: &cmn.ExtraToSet{OCI: &cmn.ExtraPropsOCIToSet{Region: &test.region}}}
			_, err := api.SetBucketProps(patchBP, bck, props)
			tassert.CheckFatal(t, err)

			_, err = api.GetObject(bp, bck, "probe", nil)
			tassert.Errorf(t, err != nil && strings.Contains(err.Error(), "invalid OCI region") && strings.Contains(err.Error(), test.region),
				"expected GET to reject region %q, got %v", test.region, err)

			_, err = api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: "probe", Reader: cos.NewByteReader([]byte("probe"))})
			expectStatus(t, err, http.StatusInternalServerError)
		})
	}
}

func TestAuthRechunk(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	var (
		aisBP  = tools.BaseAPIParams()
		authBP = authNBP()
	)
	smap, err := api.GetClusterMap(aisBP)
	tassert.CheckFatal(t, err)
	registerCluster(t, authBP, authn.CluACL{ID: smap.UUID, URLs: []string{aisBP.URL}})

	for _, test := range []struct {
		name          string
		authenticated bool
		access        apc.AccessAttrs
		wantStatus    int
	}{
		{name: "unauthenticated", wantStatus: http.StatusUnauthorized},
		{name: "no-permissions", authenticated: true, wantStatus: http.StatusForbidden},
		{name: "read-only", authenticated: true, access: apc.AccessRO, wantStatus: http.StatusForbidden},
		{name: "read-write", authenticated: true, access: apc.AccessRW},
	} {
		t.Run(test.name, func(t *testing.T) {
			bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
			tassert.CheckFatal(t, api.CreateBucket(aisBP, bck, nil))
			t.Cleanup(func() { api.DestroyBucket(aisBP, bck) })

			bp := aisBP
			if test.authenticated {
				var bckACLs []*authn.BckACL
				if test.access != apc.AccessNone {
					aclBck := cmn.Bck{Name: bck.Name, Provider: bck.Provider, Ns: cmn.Ns{UUID: smap.UUID}}
					bckACLs = []*authn.BckACL{{Bck: aclBck, Access: test.access}}
				}
				bp = loginWithACLs(t, authBP, aisBP, smap.UUID, bckACLs, apc.AccessNone)
			} else {
				bp.Token = ""
			}

			xid, err := rechunkBucket(bp, bck, &apc.RechunkMsg{})
			if err == nil && xid != "" {
				_, err = api.WaitForXactionIC(aisBP, &xact.ArgsMsg{
					ID: xid, Kind: apc.ActRechunk, Bck: bck, Timeout: time.Minute,
				})
				tassert.CheckFatal(t, err)
			}
			if test.wantStatus != 0 {
				expectStatus(t, err, test.wantStatus)
				return
			}
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, xid != "", "expected rechunk xaction ID")
		})
	}
}

// promote requires only AcePromote and a source under the hard-coded promote root
func TestAuthPromoteRequiresPromotePerm(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	var (
		aisBP  = tools.BaseAPIParams()
		authBP = authNBP()
		bck    = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		srcDir = promoteTestDir(t)
		srcFQN = filepath.Join(srcDir, trand.String(12))
	)
	tassert.CheckFatal(t, os.WriteFile(srcFQN, []byte("promote"), 0o600))

	smap, err := api.GetClusterMap(aisBP)
	tassert.CheckFatal(t, err)
	registerCluster(t, authBP, authn.CluACL{ID: smap.UUID, URLs: []string{aisBP.URL}})

	tassert.CheckFatal(t, api.CreateBucket(aisBP, bck, nil))
	t.Cleanup(func() { api.DestroyBucket(aisBP, bck) })

	bckACL := cmn.Bck{Name: bck.Name, Provider: bck.Provider, Ns: cmn.Ns{UUID: smap.UUID}}

	// AcePromote on the bucket grants promote
	t.Run("promote-perm", func(t *testing.T) {
		bp := loginWithACLs(t, authBP, aisBP, smap.UUID,
			[]*authn.BckACL{{Bck: bckACL, Access: apc.AccessRW | apc.AcePromote}},
			apc.ClusterAccessRW)
		_, err := api.Promote(bp, bck, &apc.PromoteArgs{SrcFQN: srcFQN, ObjName: "promoted-with-perm"})
		tassert.CheckFatal(t, err)
	})

	// no bucket ACL: AcePromote falls through to cluster AccessAll
	t.Run("fall-through", func(t *testing.T) {
		bp := loginWithACLs(t, authBP, aisBP, smap.UUID, nil, apc.AccessAll)
		_, err := api.Promote(bp, bck, &apc.PromoteArgs{SrcFQN: srcFQN, ObjName: "promoted-fall-through"})
		tassert.CheckFatal(t, err)
	})

	// cluster AcePromote, but a bucket ACL without AcePromote blocks fall-through
	t.Run("restricted-bucket", func(t *testing.T) {
		bp := loginWithACLs(t, authBP, aisBP, smap.UUID,
			[]*authn.BckACL{{Bck: bckACL, Access: apc.AccessRW}},
			apc.AcePromote)
		_, err := api.Promote(bp, bck, &apc.PromoteArgs{SrcFQN: srcFQN, ObjName: "promoted-restricted"})
		expectStatus(t, err, http.StatusForbidden)
	})

	t.Run("outside-root", func(t *testing.T) {
		outside := filepath.Join(t.TempDir(), "outside")
		tassert.CheckFatal(t, os.WriteFile(outside, []byte("x"), 0o600))
		_, err := api.Promote(aisBP, bck, &apc.PromoteArgs{SrcFQN: outside, ObjName: "promoted-outside"})
		expectStatus(t, err, http.StatusBadRequest)
	})

	t.Run("superuser", func(t *testing.T) {
		_, err := api.Promote(aisBP, bck, &apc.PromoteArgs{SrcFQN: srcFQN, ObjName: "promoted-superuser"})
		tassert.CheckFatal(t, err)
	})
}

// targets don't validate client tokens: when AuthN is on, the node-control API
// must not be readable on a target's public listener
func TestAuthDirectTargetDaemon(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	smap, err := api.GetClusterMap(tools.BaseAPIParams())
	tassert.CheckFatal(t, err)
	tsi, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)

	bp := tools.BaseAPIParams(tsi.URL(cmn.NetPublic))
	bp.Token = ""

	for _, what := range []string{apc.WhatSmap, apc.WhatBMD, apc.WhatNodeConfig, apc.WhatSnode, apc.WhatLog} {
		t.Run(what, func(t *testing.T) {
			expectStatus(t, daeGetWhat(bp, what), http.StatusForbidden)
		})
	}
}

func daeGetWhat(bp api.BaseParams, what string) error {
	bp.Method = http.MethodGet
	reqParams := api.AllocRp()
	defer api.FreeRp(reqParams)
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathDae.S
		reqParams.Query = url.Values{apc.QparamWhat: []string{what}}
	}
	return reqParams.DoRequest()
}

// smapvote is intra-control only (carries the full cluster config, including auth.signature.key)
func TestAuthSmapVoteSecret(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	var (
		aisBP  = tools.BaseAPIParams()
		authBP = authNBP()
	)
	smap, err := api.GetClusterMap(aisBP)
	tassert.CheckFatal(t, err)
	registerCluster(t, authBP, authn.CluACL{ID: smap.UUID, URLs: []string{aisBP.URL}})
	bp := loginWithACLs(t, authBP, aisBP, smap.UUID, nil, apc.AceShowCluster)

	tsi, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)
	for _, test := range []struct {
		name, path string
		hdr        http.Header
	}{
		{"daemon", apc.URLPathDae.S, nil},
		{"cluster", apc.URLPathClu.S, nil},
		{"reverse", apc.URLPathReverseDae.S, http.Header{apc.HdrNodeID: []string{tsi.ID()}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			expectStatus(t, smapVoteGet(bp, test.path, test.hdr, &struct{}{}), http.StatusForbidden)
		})
	}
}

func smapVoteGet(bp api.BaseParams, path string, hdr http.Header, out any) error {
	bp.Method = http.MethodGet
	reqParams := api.AllocRp()
	defer api.FreeRp(reqParams)
	{
		reqParams.BaseParams = bp
		reqParams.Path = path
		reqParams.Query = url.Values{apc.QparamWhat: []string{apc.WhatSmapVote}}
		reqParams.Header = hdr
	}
	_, err := reqParams.DoReqAny(out)
	return err
}

func TestAuthNoTokenTcode(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	var (
		bp      = tools.BaseAPIParams()
		noToken = tools.BaseAPIParams()
		bck     = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	)
	noToken.Token = ""
	noTokenAuthN := authNBP()
	noTokenAuthN.Token = ""

	tassert.CheckFatal(t, api.CreateBucket(bp, bck, nil))
	t.Cleanup(func() { api.DestroyBucket(bp, bck) })

	tests := []struct {
		name string
		run  func() error
	}{
		{"create-bucket", func() error { return createBckNoToken(t, bp, noToken) }},
		{"get-object", func() error { _, err := api.GetObject(noToken, bck, trand.String(8), nil); return err }},
		{"download-new-bucket", func() error { return downloadNoToken(t, bp, noToken) }},
		{"evict-bucket", func() error { return api.EvictRemoteBucket(noToken, bck, false) }},
		{"authn-list-users", func() error { _, err := authn.GetAllUsers(noTokenAuthN); return err }},
		{"authn-list-clusters", func() error { _, err := authn.GetRegisteredClusters(noTokenAuthN, authn.CluACL{}); return err }},
		{"authn-list-roles", func() error { _, err := authn.GetAllRoles(noTokenAuthN); return err }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { expectNoTokenTcode(t, test.run()) })
	}
}

// targets reject direct (not proxy-mediated) access before reading the request body
func TestAuthTargetVerifyBeforeBody(t *testing.T) {
	if config := tools.GetClusterConfig(t); !config.Auth.RequiresProxyMediation() {
		t.Skip("requires proxy mediation")
	}

	var (
		bp    = tools.BaseAPIParams()
		bck   = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		large = int64(cmn.MaxCtrlBodySize + 1)
	)
	smap, err := api.GetClusterMap(bp)
	tassert.CheckFatal(t, err)
	tsi, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)

	var (
		bckPath = apc.URLPathBuckets.Join(bck.Name)
		objPath = apc.URLPathObjects.Join(bck.Name, "obj")
		tgtURL  = tsi.URL(cmn.NetPublic)
	)
	for _, test := range []struct {
		name, method, path string
		size               int64
	}{
		{"bucket-delete", http.MethodDelete, bckPath, large},
		{"bucket-delete-chunked", http.MethodDelete, bckPath, -1},
		{"bucket-post", http.MethodPost, bckPath, large},
		{"bucket-post-chunked", http.MethodPost, bckPath, -1},
		{"object-delete", http.MethodDelete, objPath, large},
		{"object-delete-chunked", http.MethodDelete, objPath, -1},
		{"object-post", http.MethodPost, objPath, large},
		{"object-post-chunked", http.MethodPost, objPath, -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			body := &stallBody{head: []byte(`{"action":"` + trand.String(100)), done: ctx.Done()}

			req, err := http.NewRequestWithContext(ctx, test.method, tgtURL+test.path, body)
			tassert.CheckFatal(t, err)
			req.ContentLength = test.size
			// avoid net/http draining the stalled body before replying
			req.Close = true
			req.Header.Set(cos.HdrContentType, cos.ContentJSON)
			resp, err := bp.Client.Do(req)
			tassert.CheckFatal(t, err)
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			tassert.Fatalf(t, resp.StatusCode == http.StatusForbidden,
				"expected status %d, got %d: %s", http.StatusForbidden, resp.StatusCode, cos.BHead(b))
		})
	}
}

// send a short prefix, then stall until done
type stallBody struct {
	head []byte
	done <-chan struct{}
}

func (s *stallBody) Read(p []byte) (int, error) {
	if len(s.head) > 0 {
		n := copy(p, s.head)
		s.head = s.head[n:]
		return n, nil
	}
	<-s.done
	return 0, io.ErrUnexpectedEOF
}

func TestAuthRequireNoTokenTcode(t *testing.T) {
	noToken := tools.BaseAPIParams(tools.GetPrimaryURL())
	noToken.Token = ""

	err := api.SetClusterConfig(noToken, cos.StrKVs{"auth.client_auth_required": "true"}, false /*transient*/)
	if err == nil {
		tools.SetClusterConfig(t, cos.StrKVs{"auth.client_auth_required": "false"})
	}
	expectNoTokenTcode(t, err)
}

// create a bucket with no token (cleanup if it succeeds)
func createBckNoToken(t *testing.T, bp, noToken api.BaseParams) error {
	nbck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	err := api.CreateBucket(noToken, nbck, nil)
	if err == nil {
		t.Cleanup(func() { api.DestroyBucket(bp, nbck) })
	}
	return err
}

// download into a new bucket with no token (cleanup if it starts)
func downloadNoToken(t *testing.T, bp, noToken api.BaseParams) error {
	nbck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	_, err := api.DownloadSingle(noToken, "", nbck, trand.String(8), "http://localhost:1/obj")
	if err == nil {
		t.Cleanup(func() { api.DestroyBucket(bp, nbck) })
	}
	return err
}
