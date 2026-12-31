// Package ais: internal unit tests
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/ais/internal/mux"
	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/certloader"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/cmn/k8s"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/ext/dload"
	"github.com/NVIDIA/aistore/ext/etl"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/volume"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"

	jsoniter "github.com/json-iterator/go"
)

//
// test setup
//

var mockTarget *target

func init() {
	xreg.Init()
	hk.Init(false)
}

func TestMain(m *testing.M) {
	flag.Parse()

	// file system
	// (idempotent: a previously panicking run may have skipped the cleanup below)
	os.RemoveAll(testMountpath)
	cos.CreateDir(testMountpath)
	defer os.RemoveAll(testMountpath)
	fs.NewTestMFS(nil)

	// config
	config := cmn.GCO.BeginUpdate()
	config.HostNet.Hostname = "localhost"
	config.HostNet.Port = 8080
	config.HostNet.HostnameIntraControl = "localhost"
	config.HostNet.PortIntraControl = 9080
	config.Timeout.CplaneOperation = cos.Duration(2 * time.Second)
	config.Timeout.MaxKeepalive = cos.Duration(4 * time.Second)
	config.Log.Level = "3"
	debug.AssertNoErr(config.HostNet.Validate(config))
	cmn.GCO.CommitUpdate(config)
	cmn.Rom.Set(&config.ClusterConfig)

	co := newConfigOwner(config)

	// target
	t := newTarget(co)
	t.initPhase1(config)
	tid := initTID(config)
	t.si.Init(tid, apc.Target, nil /*verifying key*/)

	// NOTE: without this mountpath nothing downstream works - BMD cannot be
	// persisted, and every fs-dependent test then fails far away from the cause
	if _, err := fs.AddTestMpath(testMountpath, t.SID()); err != nil {
		cos.ExitLog("failed to add test mountpath", testMountpath, err)
	}

	t.htrun.initPhase2(config)
	t.ups.t = t

	t.statsT = mock.NewStatsTracker()
	core.Tinit(t, config, false)

	bck := meta.NewBck(testBucket, apc.AIS, cmn.NsGlobal)
	bmd := newBucketMD()
	bmd.add(bck, &cmn.Bprops{
		Cksum: cmn.CksumConf{
			Type: cos.ChecksumNone,
		},
	})
	t.owner.bmd.putPersist(bmd, nil)
	fs.CreateBucket(bck.Bucket(), false /*nilbmd*/)

	t.owner.smap.put(newSmap()) // required by the transaction timeout test

	mockTarget = t
	m.Run()
}

//
// shared node helper
//

func newSnode(id, daeType string) (snode *meta.Snode) {
	snode = &meta.Snode{}
	snode.Init(id, daeType, nil /*verifying key*/)
	return
}

//
// node ID
//

func TestPodIDSource(t *testing.T) {
	for _, test := range []struct {
		source, scope string
		ok            bool
	}{
		{source: "k8s-pod", ok: true},
		{source: "k8s-pod:6f1c2b7e-3d4a-4c5b-9e8f-0a1b2c3d4e5f", scope: "6f1c2b7e-3d4a-4c5b-9e8f-0a1b2c3d4e5f", ok: true},
		{source: "k8s-pod:a:b", scope: "a:b", ok: true},
		{source: "k8s-pod:"},
		{source: "k8s-node"},
		{source: "k8s-pod-v2"},
		{source: ":scope"},
	} {
		scope, ok := parsePodIDSource(test.source)
		tassert.Errorf(t, ok == test.ok, "%q: expected ok=%t, got %t", test.source, test.ok, ok)
		tassert.Errorf(t, !ok || scope == test.scope, "%q: expected scope %q, got %q", test.source, test.scope, scope)
	}

	// startup validation, whether or not derivation is needed; command line takes precedence
	initDaemonIDTest(t)
	tassert.CheckFatal(t, validatePodIDSource())
	t.Setenv(daemonIDSourceEnv, "k8s-pod:")
	tassert.Fatalf(t, validatePodIDSource() != nil, "accepted invalid source")
	daemon.cli.daemonIDSource = "k8s-pod:scope"
	tassert.CheckFatal(t, validatePodIDSource())
	t.Setenv(daemonIDSourceEnv, "k8s-pod")
	daemon.cli.daemonIDSource = "k8s-node"
	tassert.Fatalf(t, validatePodIDSource() != nil, "accepted invalid command-line source")
}

// ID source: environment, command line (takes precedence), and none
func TestPodDaemonID(t *testing.T) {
	const (
		ns    = "ais"
		pod   = "ais-target-1"
		scope = "6f1c2b7e-3d4a-4c5b-9e8f-0a1b2c3d4e5f"
	)
	saved := daemon.cli.daemonIDSource
	t.Cleanup(func() { daemon.cli.daemonIDSource = saved })
	daemon.cli.daemonIDSource = ""
	t.Setenv(daemonIDEnv, "")
	t.Setenv(env.AisK8sPod, pod)
	t.Setenv(env.AisK8sNamespace, ns)

	t.Setenv(daemonIDSourceEnv, "")
	id := podDaemonID(apc.Target)
	tassert.Fatalf(t, id == "", "expected no pod-derived ID, got %q", id)

	t.Setenv(daemonIDSourceEnv, "k8s-pod:"+scope)
	id = podDaemonID(apc.Target)
	tassert.Fatalf(t, id == derivePodID(apc.Target, ns, pod, scope), "unexpected ID %q", id)

	pid := podDaemonID(apc.Proxy)
	tassert.Fatalf(t, pid == derivePodID(apc.Proxy, ns, pod, scope) && pid != id, "unexpected proxy ID %q", pid)

	daemon.cli.daemonIDSource = "k8s-pod"
	id = podDaemonID(apc.Target)
	tassert.Fatalf(t, id == derivePodID(apc.Target, ns, pod, ""), "command line must take precedence, got %q", id)
}

// isolate startup options and K8s detection
func initDaemonIDTest(t *testing.T) {
	t.Helper()
	id, source, node := daemon.cli.daemonID, daemon.cli.daemonIDSource, k8s.NodeName
	t.Cleanup(func() { daemon.cli.daemonID, daemon.cli.daemonIDSource, k8s.NodeName = id, source, node })
	daemon.cli.daemonID, daemon.cli.daemonIDSource, k8s.NodeName = "", "", ""
	t.Setenv(daemonIDEnv, "")
	t.Setenv(daemonIDSourceEnv, "")
	t.Setenv(env.AisK8sPod, "")
	t.Setenv(env.AisK8sNamespace, "")
}

func TestProxyIDPersist(t *testing.T) {
	initDaemonIDTest(t)
	config := &cmn.Config{}
	config.ConfigDir = t.TempDir()
	stored := func() string {
		t.Helper()
		id, err := readProxyID(config)
		tassert.CheckFatal(t, err)
		return id
	}

	// generated, then loaded
	pid, err := initPID(config)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, stored() == pid, "generated %q not persisted", pid)
	again, err := initPID(config)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, again == pid, "expected persisted %q, got %q", pid, again)

	// unused derivation is not evaluated, even with changed scope and missing pod metadata
	t.Setenv(daemonIDSourceEnv, "k8s-pod:changed")
	again, err = initPID(config)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, again == pid, "changed scope replaced persisted ID")
	t.Setenv(daemonIDSourceEnv, "")

	// -daemon_id/AIS_DAEMON_ID must match persisted ID
	t.Setenv(daemonIDEnv, pid)
	again, err = initPID(config)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, again == pid, "expected persisted %q, got %q", pid, again)
	t.Setenv(daemonIDEnv, cos.GenDaemonID())
	_, err = initPID(config)
	tassert.Fatalf(t, err != nil, "accepted AIS_DAEMON_ID that differs from persisted %q", pid)
	t.Setenv(daemonIDEnv, "")
	daemon.cli.daemonID = cos.GenDaemonID()
	_, err = initPID(config)
	tassert.Fatalf(t, err != nil, "accepted -daemon_id that differs from persisted %q", pid)
	daemon.cli.daemonID = ""
	tassert.Fatalf(t, stored() == pid, "persisted %q changed to %q", pid, stored())

	// nothing persisted: -daemon_id/AIS_DAEMON_ID gets persisted; command line wins over env
	config.ConfigDir = t.TempDir()
	t.Setenv(daemonIDEnv, cos.GenDaemonID())
	daemon.cli.daemonID = cos.GenDaemonID()
	again, err = initPID(config)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, again == daemon.cli.daemonID && stored() == again, "command-line ID not selected and persisted")
	daemon.cli.daemonID = ""
	t.Setenv(daemonIDEnv, "bad id")
	_, err = initPID(config)
	tassert.Fatalf(t, err != nil, "accepted invalid AIS_DAEMON_ID")
	t.Setenv(daemonIDEnv, "")

	// K8s: pod-derived ID is recomputed and not persisted; stale ID file is ignored
	config.ConfigDir = t.TempDir()
	tassert.CheckFatal(t, os.WriteFile(filepath.Join(config.ConfigDir, fname.ProxyID), []byte(pid), cos.PermRWR))
	t.Setenv(daemonIDSourceEnv, "k8s-pod:scope-1")
	t.Setenv(env.AisK8sPod, "ais-proxy-0")
	t.Setenv(env.AisK8sNamespace, "ais")
	derived := derivePodID(apc.Proxy, "ais", "ais-proxy-0", "scope-1")
	for _, node := range []string{"node-a", "node-b"} {
		k8s.NodeName = node
		again, err = initPID(config)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, again == derived && stored() == pid, "node %s: expected derived %q (not persisted), got %q", node, derived, again)
	}

	// K8s: MY_NODE-derived ID is recomputed and not persisted
	config.ConfigDir = t.TempDir()
	t.Setenv(daemonIDSourceEnv, "")
	again, err = initPID(config)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, again == cos.HashK8sProxyID(k8s.NodeName) && stored() == "", "unexpected K8s node-name ID %q", again)

	// K8s, legacy: local Smap records MY_NODE-derived ID; derivation is not evaluated (missing pod metadata)
	legacy := cos.HashK8sProxyID(k8s.NodeName)
	psi := &meta.Snode{}
	psi.Init(legacy, apc.Proxy, nil)
	psi.PubNet.Init("http", "127.0.0.1", "8080")
	psi.ControlNet.Init("http", "127.0.0.1", "9080")
	psi.DataNet = psi.ControlNet
	smap := newSmap()
	smap.Version, smap.UUID, smap.Primary = 1, cos.GenUUID(), psi
	smap.Pmap[legacy] = psi
	tassert.CheckFatal(t, jsp.SaveMeta(filepath.Join(config.ConfigDir, fname.Smap), smap, nil))
	t.Setenv(daemonIDSourceEnv, "k8s-pod:scope-1")
	t.Setenv(env.AisK8sPod, "")
	again, err = initPID(config)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, again == legacy && stored() == "", "legacy ID not preserved (or persisted)")
	k8s.NodeName = ""
	t.Setenv(daemonIDSourceEnv, "")

	// invalid or unreadable persistence must not create a new identity
	config.ConfigDir = t.TempDir()
	fpath := filepath.Join(config.ConfigDir, fname.ProxyID)
	for _, contents := range []string{"", "bad id"} {
		tassert.CheckFatal(t, os.WriteFile(fpath, []byte(contents), cos.PermRWR))
		_, err = initPID(config)
		tassert.Fatalf(t, err != nil, "accepted corrupt proxy ID %q", contents)
	}
	tassert.CheckFatal(t, os.Remove(fpath))
	tassert.CheckFatal(t, os.Mkdir(fpath, 0o755))
	_, err = initPID(config)
	tassert.Fatalf(t, err != nil, "ignored failure to read proxy ID")
}

// K8s upgrade: local Smap decides between legacy MY_NODE-derived and pod-derived IDs
// - endpoints don't matter (e.g., new pod IP after upgrade)
func TestProxyIDLegacySmap(t *testing.T) {
	initDaemonIDTest(t)
	t.Setenv(daemonIDSourceEnv, "k8s-pod:scope")
	t.Setenv(env.AisK8sPod, "ais-proxy-0")
	t.Setenv(env.AisK8sNamespace, "ais")
	k8s.NodeName = "node-b"
	derived := derivePodID(apc.Proxy, "ais", "ais-proxy-0", "scope")
	legacy := cos.HashK8sProxyID(k8s.NodeName)
	for _, tc := range []struct {
		name             string
		legacy, recorded bool
		want             string
	}{
		{"legacy", true, false, legacy},
		{"legacy-and-pod", true, true, derived},
		{"pod", false, true, derived},
		{"neither", false, false, derived},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &cmn.Config{}
			config.ConfigDir = t.TempDir()
			smap := newSmap()
			smap.Version, smap.UUID = 1, cos.GenUUID()
			for i, id := range []string{legacy, derived} {
				if (i == 0 && !tc.legacy) || (i == 1 && !tc.recorded) {
					continue
				}
				psi := &meta.Snode{}
				psi.Init(id, apc.Proxy, nil)
				psi.PubNet.Init("http", fmt.Sprintf("10.0.0.%d", i+1), "51080")
				psi.ControlNet.Init("http", fmt.Sprintf("ais-proxy-%d.ais-proxy.ais.svc.cluster.local", i), "51082")
				psi.DataNet = psi.ControlNet
				smap.Pmap[id] = psi
				smap.Primary = psi
			}
			tassert.CheckFatal(t, jsp.SaveMeta(filepath.Join(config.ConfigDir, fname.Smap), smap, nil))
			pid, err := initPID(config)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, pid == tc.want, "expected %q, got %q", tc.want, pid)
		})
	}
}

func TestTargetIDPrecedence(t *testing.T) {
	initDaemonIDTest(t)
	const stored = "target01"
	for _, source := range []string{"xattr", "vmd"} {
		t.Run(source, func(t *testing.T) {
			path := t.TempDir()
			config := &cmn.Config{}
			config.FSP.Paths = cos.StrKVs{path: ""}
			if source == "xattr" {
				mi, err := fs.NewMountpath(path, "")
				tassert.CheckFatal(t, err)
				tassert.CheckFatal(t, mi.SetDaemonIDXattr(stored))
			} else {
				tassert.CheckFatal(t, volume.SaveVMDTest(path, stored, 1, path))
			}
			t.Setenv(daemonIDSourceEnv, "k8s-pod:changed")
			id := initTID(config)
			tassert.Fatalf(t, id == stored, "lost persisted ID: %q", id)
			t.Setenv(daemonIDEnv, "fromenv01")
			id = initTID(config)
			tassert.Fatalf(t, id == "fromenv01", "AIS_DAEMON_ID did not win: %q", id)
			daemon.cli.daemonID = "fromcli01"
			id = initTID(config)
			tassert.Fatalf(t, id == "fromcli01", "-daemon_id did not win: %q", id)
			daemon.cli.daemonID = ""
		})
	}
	t.Setenv(daemonIDEnv, "")
	t.Setenv(daemonIDSourceEnv, "k8s-pod:scope")
	t.Setenv(env.AisK8sPod, "ais-target-0")
	t.Setenv(env.AisK8sNamespace, "ais")
	config := &cmn.Config{}
	derived := derivePodID(apc.Target, "ais", "ais-target-0", "scope")
	id := initTID(config)
	tassert.Fatalf(t, id == derived, "unexpected derived ID %q", id)
	t.Setenv(daemonIDSourceEnv, "")
	id = initTID(config)
	tassert.Fatalf(t, cos.ValidateDaemonID(id) == nil && id != derived, "unexpected generated ID %q", id)
}

func TestTargetIDMissingMountpaths(t *testing.T) {
	initDaemonIDTest(t)
	prev := daemon.cli.target.startWithLostMountpath
	t.Cleanup(func() { daemon.cli.target.startWithLostMountpath = prev })
	daemon.cli.target.startWithLostMountpath = true
	t.Setenv(daemonIDSourceEnv, "k8s-pod:scope")
	t.Setenv(env.AisK8sPod, "ais-target-0")
	t.Setenv(env.AisK8sNamespace, "ais")
	for _, source := range []string{"xattr", "vmd", "pod"} {
		t.Run(source, func(t *testing.T) {
			path := t.TempDir()
			config := &cmn.Config{}
			config.FSP.Paths = cos.StrKVs{path: "", filepath.Join(t.TempDir(), "missing"): ""}
			want := "target01"
			switch source {
			case "xattr":
				mi, err := fs.NewMountpath(path, "")
				tassert.CheckFatal(t, err)
				tassert.CheckFatal(t, mi.SetDaemonIDXattr(want))
			case "vmd":
				tassert.CheckFatal(t, volume.SaveVMDTest(path, want, 1, path))
			default:
				want = derivePodID(apc.Target, "ais", "ais-target-0", "scope")
			}
			_, err := fs.LoadNodeID(config.FSP.Paths, false)
			tassert.Fatalf(t, cos.IsNotExist(err), "expected missing-path error, got %v", err)
			id := initTID(config)
			tassert.Fatalf(t, id == want, "unexpected identity: %q (expected %q)", id, want)
		})
	}

	paths := cos.StrKVs{filepath.Join(t.TempDir(), "missing"): ""}
	for _, id := range []string{"target01", "target02"} {
		path := t.TempDir()
		mi, err := fs.NewMountpath(path, "")
		tassert.CheckFatal(t, err)
		tassert.CheckFatal(t, mi.SetDaemonIDXattr(id))
		paths[path] = ""
	}
	_, err := fs.LoadNodeID(paths, true)
	_, ok := errors.AsType[*fs.ErrStorageIntegrity](err)
	tassert.Fatalf(t, ok, "expected conflicting target IDs, got %v", err)

	path := filepath.Join(t.TempDir(), "file")
	tassert.CheckFatal(t, os.WriteFile(path, nil, cos.PermRWR))
	_, err = fs.LoadNodeID(cos.StrKVs{filepath.Join(path, "child"): ""}, true)
	tassert.Fatalf(t, err != nil && !cos.IsNotExist(err), "ignored a non-directory error: %v", err)
}

func TestPodDerivedID(t *testing.T) {
	const (
		ns    = "ais"
		pod   = "ais-target-1"
		scope = "6f1c2b7e-3d4a-4c5b-9e8f-0a1b2c3d4e5f"
	)
	// persisted on mountpaths and in cluster maps: the encoding must not change
	for _, test := range []struct {
		daeType, pod, scope, id string
	}{
		{apc.Target, pod, scope, "GBLgBUup"},
		{apc.Proxy, "ais-proxy-0", scope, "FfIXNSzh"},
		{apc.Target, pod, "", "xTKdSUkl"},
	} {
		id := derivePodID(test.daeType, ns, test.pod, test.scope)
		tassert.Errorf(t, id == test.id, "%s %s/%s (scope %q): expected %q, got %q",
			test.daeType, ns, test.pod, test.scope, test.id, id)
	}

	tid := derivePodID(apc.Target, ns, pod, scope)
	// same length and alphabet as a random node ID
	tassert.CheckFatal(t, cos.ValidateDaemonID(tid))
	tassert.Errorf(t, len(tid) == len(cos.GenDaemonID()), "%q: unexpected length", tid)
	tassert.Errorf(t, strings.Trim(tid, cos.LetterRunes) == "", "%q: unexpected alphabet", tid)

	// every input changes the result
	for _, other := range []string{
		derivePodID(apc.Proxy, ns, pod, scope),
		derivePodID(apc.Target, "ais2", pod, scope),
		derivePodID(apc.Target, ns, "ais-target-2", scope),
		derivePodID(apc.Target, ns, pod, "0a1b2c3d-4e5f-4c5b-9e8f-6f1c2b7e3d4a"),
		derivePodID(apc.Target, ns, pod, ""),
		// same concatenation, different fields
		derivePodID(apc.Target, "ais-ais", "target-1", scope),
		derivePodID(apc.Target, ns, pod+scope, ""),
	} {
		tassert.Errorf(t, other != tid, "unexpected collision with %q", tid)
		tassert.CheckError(t, cos.ValidateDaemonID(other))
	}
}

//
// query parsing -----------------------------------------------------------------------
//

func TestS3BucketWriteQuery(t *testing.T) {
	check := func(method, raw string, want bool) {
		t.Helper()
		q, err := url.ParseQuery(raw)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, _validWriteQ(method, q) == want, "%s %q: expected valid=%t", method, raw, want)
	}
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		check(method, "", true)
		check(method, "AWSAccessKeyId=id&Expires=1&Signature=sig", true)
		check(method, "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=sig", true)
		check(method, "tagging", false)
		check(method, "X-Amz-Signature=sig&%63ors", false)
	}
	check(http.MethodDelete, "x-id=DeleteBucket", true)
	check(http.MethodDelete, "delete", true)
	check(http.MethodDelete, "delete=&x-id=DeleteObjects", true)
	check(http.MethodDelete, "x-id=DeleteBucketTagging", false)
	check(http.MethodDelete, "x-id=DeleteBucket&x-id=DeleteObjects", false)
	check(http.MethodDelete, "delete&policy", false)
	check(http.MethodDelete, "delete&x-id=DeleteBucket", false)
	check(http.MethodDelete, "versioning", false)
	check(http.MethodPut, "x-id=CreateBucket", true)
	check(http.MethodPut, "versioning&x-id=PutBucketVersioning", true)
	check(http.MethodPut, "versioning&policy", false)
	check(http.MethodPut, "x-id=PutBucketPolicy", false)
	check(http.MethodPut, "delete", false)
}

func TestDpqETLTransformArgs(t *testing.T) {
	for _, args := range []string{
		`{"value":"a+b%20&c"}`,
		`hello world`,
		`a/b?c=d&e=f`,
	} {
		q := url.Values{}
		q.Set(apc.QparamETLTransformArgs, args)

		dpq := dpqAlloc()
		err := dpq.parse(q.Encode())
		tassert.CheckFatal(t, err)

		actual := dpq.get(apc.QparamETLTransformArgs)
		tassert.Errorf(t, actual == args, "expected %q, got %q", args, actual)
		dpqFree(dpq)
	}
}

func TestDpqVersionUploadID(t *testing.T) {
	for _, key := range []string{apc.QparamVersionID, apc.QparamMptUploadID} {
		for _, tc := range []struct {
			raw, val string
			ok       bool
		}{
			{raw: key + "=abc.d%2Fe", val: "abc.d/e", ok: true},
			{raw: key + "=a+b", val: "a b", ok: true},
			{raw: key + "=" + strings.Repeat("%2F", cos.KiB), val: strings.Repeat("/", cos.KiB), ok: true},
			{raw: key + "=" + strings.Repeat("%2F", cos.KiB+1), ok: false},
			{raw: key + "=", ok: false},
			{raw: key, ok: false},
			{raw: key + "=a&" + key + "=a", ok: false},
			{raw: key + "=%zz", ok: false},
		} {
			dpq := dpqAlloc()
			err := dpq.parse(tc.raw)
			if tc.ok {
				tassert.CheckFatal(t, err)
				actual := dpq.get(key)
				tassert.Errorf(t, actual == tc.val, "%q: expected %q, got %q", tc.raw, tc.val, actual)
			} else {
				tassert.Errorf(t, err != nil, "%q: expected error", tc.raw)
			}
			dpqFree(dpq)
		}
	}
}

//
// metasync -----------------------------------------------------------------------
//

func TestMetasyncReelection(t *testing.T) {
	bo := &bmdOwnerPrx{fpath: filepath.Join(t.TempDir(), "bmd"), pgc: &pgc{}}
	bmd := newBucketMD()
	bmd.UUID, bmd.Version = cos.GenUUID(), 1
	tassert.CheckFatal(t, bo.putPersist(bmd, nil))
	disk, err := os.ReadFile(bo.fpath)
	tassert.CheckFatal(t, err)

	y := newMetasyncer(nil)
	first := y.encode(revsBMDTag, bmd)
	tassert.Fatalf(t, bytes.Equal(first, disk), "persisted and sent BMD differ")

	// same BMD survives demotion and re-election, with Smap sent first
	clear(y.lastSynced)
	m := newSmap()
	m.UUID, m.Version = bmd.UUID, 101
	y.encode(revsSmapTag, m)
	next := y.encode(revsBMDTag, bmd)
	tassert.Fatalf(t, bytes.Equal(next, disk) && &next[0] == &first[0], "lost cached BMD")

	// cloning must drop the encoding even before the version changes
	clone := bmd.clone()
	clone.UUID = cos.GenUUID()
	var wg sync.WaitGroup
	wg.Go(func() { _ = clone.clone() })
	body := y.encode(revsBMDTag, clone)
	wg.Wait()
	tassert.Fatalf(t, !bytes.Equal(body, disk) && clone.encoded == nil, "stale or mutated clone")
	tassert.Fatalf(t, &y.encode(revsBMDTag, clone)[0] == &body[0], "re-encoded unchanged BMD")
}

func TestMetasyncProxyRejectsMissingIntraHeaders(t *testing.T) {
	p := &proxy{}
	p.si = newSnode("p1", apc.Proxy)
	p.owner.smap = newSmapOwner(cmn.GCO.Get(), false /*isTarget*/)
	p.owner.smap.put(newSmap())

	payload := make(msPayload).marshal(memsys.PageMM())
	defer payload.Free()
	req := httptest.NewRequest(http.MethodPut, apc.URLPathMetasync.S, bytes.NewReader(payload.Bytes()))
	req = req.WithContext(context.WithValue(req.Context(), keyReqNet, reqNetCtrl))
	w := httptest.NewRecorder()
	p.metasyncHandler(w, req)

	herr := &cmn.ErrHTTP{}
	tassert.CheckFatal(t, jsoniter.Unmarshal(w.Body.Bytes(), herr))
	tassert.Fatalf(t, w.Code == http.StatusBadRequest && herr.Message == errNotIntraControl.Error(),
		"expected missing intra-control headers to fail with %q, got status %d and %q",
		errNotIntraControl, w.Code, herr.Message)
}

func TestExtractConfigHydratesSparse(t *testing.T) {
	current := cmn.GCO.Get()

	src := &globalConfig{}
	src.Version = current.Version + 1
	src.UUID = current.UUID
	tassert.CheckFatal(t, src.ClusterConfig.HydrateOmittables())

	b := src.marshal()

	// Verify that _encode actually produced the representation that caused the
	// regression: default-omittable sections are absent on the wire.
	var sparse globalConfig
	_, err := jsp.Decode(bytes.NewReader(b), &sparse, sparse.JspOpts(), "sparse config test")
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t,
		sparse.Log == nil &&
			sparse.Client == nil &&
			sparse.Space == nil &&
			sparse.Transport == nil &&
			sparse.GetBatch == nil &&
			sparse.LRU == nil &&
			sparse.FSHC == nil &&
			sparse.Keepalive == nil &&
			sparse.Rebalance == nil,
		"expected sparse config, got log=%v client=%v space=%v transport=%v get-batch=%v lru=%v fshc=%v keepalive=%v rebalance=%v",
		sparse.Log, sparse.Client, sparse.Space, sparse.Transport, sparse.GetBatch,
		sparse.LRU, sparse.FSHC, sparse.Keepalive, sparse.Rebalance)

	// Exercise the real metasync receive boundary, not HydrateOmittables directly.
	payload := msPayload{revsConfTag: b}
	got, _, err := (&htrun{}).extractConfig(payload, "test")
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, got != nil, "extractConfig returned nil config")

	tassert.Fatalf(t,
		got.Log != nil &&
			got.Client != nil &&
			got.Space != nil &&
			got.Transport != nil &&
			got.GetBatch != nil &&
			got.LRU != nil &&
			got.FSHC != nil &&
			got.Keepalive != nil &&
			got.Rebalance != nil,
		"decoded config not hydrated: log=%v client=%v space=%v transport=%v get-batch=%v lru=%v fshc=%v keepalive=%v rebalance=%v",
		got.Log, got.Client, got.Space, got.Transport, got.GetBatch,
		got.LRU, got.FSHC, got.Keepalive, got.Rebalance)

	tassert.Fatalf(t, reflect.DeepEqual(got.Log, src.Log),
		"log mismatch: got %+v, expected %+v", got.Log, src.Log)
	tassert.Fatalf(t, reflect.DeepEqual(got.Client, src.Client),
		"client mismatch: got %+v, expected %+v", got.Client, src.Client)
	tassert.Fatalf(t, reflect.DeepEqual(got.Space, src.Space),
		"space mismatch: got %+v, expected %+v", got.Space, src.Space)
	tassert.Fatalf(t, reflect.DeepEqual(got.Transport, src.Transport),
		"transport mismatch: got %+v, expected %+v", got.Transport, src.Transport)
	tassert.Fatalf(t, reflect.DeepEqual(got.GetBatch, src.GetBatch),
		"get-batch mismatch: got %+v, expected %+v", got.GetBatch, src.GetBatch)
	tassert.Fatalf(t, reflect.DeepEqual(got.LRU, src.LRU),
		"lru mismatch: got %+v, expected %+v", got.LRU, src.LRU)
	tassert.Fatalf(t, reflect.DeepEqual(got.FSHC, src.FSHC),
		"fshc mismatch: got %+v, expected %+v", got.FSHC, src.FSHC)
	tassert.Fatalf(t, reflect.DeepEqual(got.Keepalive, src.Keepalive),
		"keepalive mismatch: got %+v, expected %+v", got.Keepalive, src.Keepalive)
	tassert.Fatalf(t, reflect.DeepEqual(got.Rebalance, src.Rebalance),
		"rebalance mismatch: got %+v, expected %+v", got.Rebalance, src.Rebalance)
}

//
// moss (get-batch) scans -----------------------------------------------------------------
//

func newTestSmapForMossScan(nodeCount int) *smapX {
	smap := newSmap()
	for i := range nodeCount {
		id := fmt.Sprintf("t%d", i)
		si := newSnode(id, apc.Target)
		smap.Tmap[id] = si
	}
	return smap
}

// the proxy must authorize the same bucket the target will read; both sides resolve
// each entry through apc.MossIn, so a case-insensitive JSON key (e.g. "Bucket") maps identically
func TestMossScan_DecodeMatchesTarget(t *testing.T) {
	body := []byte(`{"in":[{"objname":"secret","Bucket":"private"}]}`)
	dflt := &meta.Bck{Name: "public", Provider: apc.AIS}

	// proxy side
	iter := jsoniter.ConfigFastest.BorrowIterator(body)
	bcks, _, err := mossScan(iter, dflt, newTestSmapForMossScan(1), 1, apc.ColocNone)
	jsoniter.ConfigFastest.ReturnIterator(iter)
	tassert.CheckFatal(t, err)

	// target side: how the target actually decodes the same body
	var req apc.MossReq
	tassert.CheckFatal(t, jsoniter.Unmarshal(body, &req))
	tgt, err := meta.BckFromUBP(req.In[0].Uname, req.In[0].Bucket, req.In[0].Provider)
	tassert.CheckFatal(t, err)

	// proxy must authorize the SAME bucket the target will read
	tassert.Fatalf(t, len(bcks) == 1 && bcks[0].Name == tgt.Name,
		"proxy authorized %q but target reads %q", bcks[0].Name, tgt.Name)
}

func TestMossScan_DecodeMatchesTargetTopLevelIn(t *testing.T) {
	body := []byte(`{"In":[{"objname":"secret","bucket":"private"}]}`)
	dflt := &meta.Bck{Name: "public", Provider: apc.AIS}

	iter := jsoniter.ConfigFastest.BorrowIterator(body)
	bcks, _, err := mossScan(iter, dflt, newTestSmapForMossScan(1), 1, apc.ColocNone)
	jsoniter.ConfigFastest.ReturnIterator(iter)
	tassert.CheckFatal(t, err)

	var req apc.MossReq
	tassert.CheckFatal(t, jsoniter.Unmarshal(body, &req))
	tgt, err := meta.BckFromUBP(req.In[0].Uname, req.In[0].Bucket, req.In[0].Provider)
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t, len(bcks) == 1 && bcks[0].Name == tgt.Name,
		"proxy authorized %q but target reads %q", bcks[0].Name, tgt.Name)
}

//
// reverse proxy -------------------------------------------------------------------------------
//

type rpMetadataTransport struct{}

func (rpMetadataTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header: http.Header{
			"X-Amz-Meta-Owner": {"TeamA"},
			"X-Amz-Meta-Suite": {"META-02"},
			"Content-Type":     {"text/plain"},
		},
		Body: http.NoBody,
	}, nil
}

func TestS3ReverseProxyMetadataHeaderCasing(t *testing.T) {
	u, err := url.Parse("http://unused")
	if err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{http.MethodHead, http.MethodGet} {
		t.Run(method, func(t *testing.T) {
			rproxy := httputil.NewSingleHostReverseProxy(u)
			rproxy.Transport = rpMetadataTransport{}
			w := httptest.NewRecorder()
			writer := s3ResponseWriter{w}
			rproxy.ServeHTTP(writer, httptest.NewRequest(method, "/s3/bucket/object", http.NoBody))
			for key, value := range map[string]string{"owner": "TeamA", "suite": "META-02"} {
				values := w.Header()["x-amz-meta-"+key]
				if len(values) != 1 || values[0] != value {
					t.Errorf("lowercase metadata header %q: got %v, want %q", key, values, value)
				}
			}
			for key := range w.Header() {
				if strings.HasPrefix(strings.ToLower(key), "x-amz-meta-") && key != strings.ToLower(key) {
					t.Errorf("reverse proxy returned canonicalized metadata header %q", key)
				}
			}
			if w.Header().Get("Content-Type") != "text/plain" {
				t.Fatal("reverse proxy changed Content-Type")
			}
			if err := http.NewResponseController(writer).Flush(); err != nil {
				t.Fatal("wrapped response writer does not support flushing:", err)
			}
		})
	}
}

type rpErrTransport struct {
	err error
}

func (t rpErrTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, t.err }

func TestReverseProxyErrorHandlers(t *testing.T) {
	p := newTestProxy(t, false /*requestAuthConfigured*/)
	si := newTestSnode(t)
	si.DataNet.Init("http", "dst", "9081")

	rawURL := si.URL(cmn.NetIntraData)
	u, err := url.Parse(rawURL)
	tassert.CheckFatal(t, err)

	relayErr := errors.New("test reverse-proxy failure")
	rproxy := httputil.NewSingleHostReverseProxy(u)
	rproxy.Transport = rpErrTransport{relayErr}
	rproxy.ErrorHandler = p.rpErrHandler
	p.rproxy.nodes.Store(si.ID(), &singleRProxy{rp: rproxy, u: rawURL})

	// The S3 override returns XML without changing the cached native handler.
	r := httptest.NewRequest(http.MethodGet, "/s3/bucket/object", http.NoBody)
	w := httptest.NewRecorder()
	p.s3ReverseRequest(w, r, si, p.owner.smap.get())

	tassert.Fatalf(t, w.Code == http.StatusBadGateway, "S3 relay: expected status %d, got %d", http.StatusBadGateway, w.Code)
	ctype := w.Header().Get(cos.HdrContentType)
	tassert.Fatalf(t, ctype == cos.ContentXML, "S3 relay: expected content type %q, got %q", cos.ContentXML, ctype)
	var serr s3.Error
	err = xml.Unmarshal(w.Body.Bytes(), &serr)
	tassert.Fatalf(t, err == nil, "S3 relay: invalid XML error %q: %v", w.Body.String(), err)
	tassert.Fatalf(t, serr.Message == relayErr.Error(), "S3 relay: expected message %q, got %q", relayErr, serr.Message)

	// Reuse the same cached reverse proxy without the per-request override.
	// Its original handler must still return the native bare status.
	r = httptest.NewRequest(http.MethodGet, "/v1/health", http.NoBody)
	w = httptest.NewRecorder()
	p.reverseRequest(w, r, si.ID(), rawURL)

	tassert.Fatalf(t, w.Code == http.StatusBadGateway, "native relay: expected status %d, got %d", http.StatusBadGateway, w.Code)
	tassert.Fatalf(t, w.Body.Len() == 0, "native relay: expected empty body, got %q", w.Body.String())
	ctype = w.Header().Get(cos.HdrContentType)
	tassert.Fatalf(t, ctype == "", "native relay: expected no content type, got %q", ctype)
}

func initTestX509(t *testing.T) {
	t.Helper()
	cert := testktlsCert(t)
	dir := t.TempDir()
	crtFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	der, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	tassert.CheckFatal(t, err)
	key := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	crt := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	tassert.CheckFatal(t, os.WriteFile(crtFile, crt, 0o600))
	tassert.CheckFatal(t, os.WriteFile(keyFile, key, 0o600))

	oldDefault, oldPub, oldMgr := certloader.Default, certloader.Pub, certloader.Mgr
	t.Cleanup(func() {
		hk.Unreg(certloader.DfltCL)
		certloader.Default, certloader.Pub, certloader.Mgr = oldDefault, oldPub, oldMgr
	})
	tassert.CheckFatal(t, certloader.Init(mock.NewStatsTracker(), crtFile, keyFile))
}

func TestReloadX509PeerError(t *testing.T) {
	t.Run("first peer", func(t *testing.T) { checkX509PeerError(t, 1, 1, false) })
	t.Run("middle peers", func(t *testing.T) { checkX509PeerError(t, 2, 4, false) })
	t.Run("transport", func(t *testing.T) { checkX509PeerError(t, 4, 4, true) })
	t.Run("mixed", func(t *testing.T) { checkX509PeerError(t, 3, 4, true) })
}

func checkX509PeerError(t *testing.T, failAt, wantCalls int32, drop bool) {
	p := newTestProxy(t, false)
	initTestX509(t)
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeX509PeerResponse(w, r, calls.Add(1)-failAt, drop)
	}))
	t.Cleanup(srv.Close)
	old := g.client.control
	g.client.control = srv.Client()
	t.Cleanup(func() { g.client.control = old })
	smap := p.owner.smap.get()
	peer := newSnode("proxy-1", apc.Proxy)
	peer.ControlNet.URL = srv.URL
	smap.addProxy(peer)
	for i := range 3 {
		si := newSnode(fmt.Sprintf("target-%d", i), apc.Target)
		si.ControlNet.URL = srv.URL
		smap.addTarget(si)
	}
	w := httptest.NewRecorder()
	p.cluLoadX509(w, httptest.NewRequest(http.MethodPut, apc.URLPathCluX509.S, http.NoBody))
	tassert.Fatalf(t, calls.Load() == wantCalls, "expected %d peer calls, got %d", wantCalls, calls.Load())
	var herr cmn.ErrHTTP
	tassert.CheckFatal(t, json.Unmarshal(w.Body.Bytes(), &herr))
	if drop && failAt == wantCalls {
		tassert.Fatalf(t, w.Code == http.StatusBadRequest && herr.Status == w.Code, "unexpected response: %s", w.Body.String())
		tassert.Errorf(t, strings.Contains(herr.Message, "target-") && strings.Contains(herr.Message, "EOF"), "lost transport error: %q", herr.Message)
		return
	}
	tassert.Fatalf(t, w.Code == http.StatusServiceUnavailable, "got status %d, body %s", w.Code, w.Body.String())
	tassert.Errorf(t, strings.Contains(herr.Message, "missing certificate"), "lost certificate error: %q", herr.Message)
	if failAt == 1 {
		tassert.Errorf(t, strings.Contains(herr.Message, "proxy-1"), "missing proxy: %q", herr.Message)
	} else {
		want := "key mismatch"
		if drop {
			want = "EOF"
		}
		tassert.Errorf(t, strings.Contains(herr.Message, want) && strings.Count(herr.Message, "target-") == 2, "lost peer errors: %q", herr.Message)
	}
}

// fail by call order regardless of map iteration order
func writeX509PeerResponse(w http.ResponseWriter, r *http.Request, offset int32, drop bool) {
	if drop {
		if offset == 0 {
			panic(http.ErrAbortHandler)
		}
		offset--
	}
	switch offset {
	case 0:
		cmn.WriteErrMsg(w, r, "missing certificate", http.StatusServiceUnavailable)
	case 1:
		cmn.WriteErrMsg(w, r, "key mismatch", http.StatusBadRequest)
	}
}

func TestAltDNSNameTransports(t *testing.T) {
	prevServ, prevClient := g.netServ.control, g.client
	t.Cleanup(func() { g.netServ.control, g.client = prevServ, prevClient })
	g.netServ.control = &netServer{}

	config := &cmn.Config{}
	config.Client = &cmn.ClientConf{}
	config.Net.HTTP.UseHTTPS = true
	config.Net.HTTP.AltDNSName = "ais.example.com"

	tassert.Fatal(t, rpTransportIntra(config).DialTLSContext != nil, "cluster node relay: expected alt name verifier")
	tassert.Fatal(t, rpTransportExt(config).DialTLSContext == nil, "remote AIS and cloud relay: unexpected alt name verifier")

	data := cmn.NewIntraClientTLS(cmn.TransportArgs{}, config).Transport.(*http.Transport)
	tassert.Fatal(t, data.DialTLSContext == nil, "intra-data client: unexpected alt name verifier")

	g.client.control = &http.Client{Transport: rpTransportIntra(config)}
	tr := _x509Client().Transport.(*http.Transport)
	tassert.Fatal(t, tr.TLSClientConfig.InsecureSkipVerify && tr.DialTLSContext == nil, "x509 client: expected verification to be skipped")
}

//
// remote AIS
//

func TestRemaisRefreshPending(t *testing.T) {
	for _, blocked := range []int32{1, remaisRetries} {
		name := "in-flight"
		if blocked == remaisRetries {
			name = "last-attempt"
		}
		t.Run(name, func(t *testing.T) {
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n < blocked {
					http.Error(w, "retry", http.StatusServiceUnavailable)
					return
				}
				version, remoteURL := int64(2), "http://original"
				if n == blocked {
					close(entered)
					select {
					case <-resume:
					case <-r.Context().Done():
						return
					}
					version, remoteURL = 1, "http://bridge"
				}
				w.Header().Set(cos.HdrContentType, cos.ContentJSON)
				_ = json.NewEncoder(w).Encode(&meta.RemAisVec{
					Ver: version, A: []*meta.RemAis{{UUID: "remote", Alias: "remais", URL: remoteURL}},
				})
			}))
			t.Cleanup(srv.Close)
			t.Cleanup(release)

			p, config := newRemaisProxy(t, srv)
			first := make(chan struct{})
			go func() {
				p.remaisRefresh(&config)
				close(first)
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				release()
				<-first
				t.Fatal("refresh did not reach the target")
			}

			restored := config
			restored.Version = 2
			p.remaisRefresh(&restored)
			release()
			<-first

			waitRemais(t, p, 2, "http://original")
			tassert.Fatalf(t, calls.Load() > blocked, "expected another fetch after the obsolete reply")
		})
	}
}

// the target is yet to apply the requested version: adopt what it has, catch up in the background
func TestRemaisRefreshOnce(t *testing.T) {
	var (
		calls   atomic.Int32
		applied = make(chan struct{})
		release = sync.OnceFunc(func() { close(applied) })
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		version, remoteURL := int64(1), "http://bridge"
		if calls.Add(1) > 1 {
			select {
			case <-applied:
			case <-r.Context().Done():
				return
			}
			version, remoteURL = 2, "http://original"
		}
		w.Header().Set(cos.HdrContentType, cos.ContentJSON)
		_ = json.NewEncoder(w).Encode(&meta.RemAisVec{
			Ver: version, A: []*meta.RemAis{{UUID: "remote", Alias: "remais", URL: remoteURL}},
		})
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	p, config := newRemaisProxy(t, srv)
	p.remais.want = 2
	p.remaisRefreshOnce(&config)

	p.remais.mu.RLock()
	version, num := p.remais.Ver, len(p.remais.A)
	p.remais.mu.RUnlock()
	tassert.Fatalf(t, version == 1 && num == 1, "expected to adopt v1, have v%d (%d)", version, num)

	release()
	waitRemais(t, p, 2, "http://original")
}

// restarted proxy: the first target to respond has no remote clusters - keep querying
func TestRemaisFixupNextTarget(t *testing.T) {
	var (
		mu    sync.Mutex
		paths []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		first := len(paths) == 1
		mu.Unlock()
		writeRemais(w, !first)
	}))
	t.Cleanup(srv.Close)

	p := newRestartedRemaisProxy(t, srv, time.Second, "remais")
	uuid := resolveRemais(p)
	tassert.Fatalf(t, uuid == "remote", "expected alias to resolve, have %q", uuid)
	tassert.Fatalf(t, len(paths) == 2 && paths[0] != paths[1], "expected two different targets, have %v", paths)
}

// all targets are missing the remote cluster: retry, but not upon every request
func TestRemaisFixupPartial(t *testing.T) {
	var (
		calls   atomic.Int32
		present atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writeRemais(w, present.Load())
	}))
	t.Cleanup(srv.Close)

	p := newRestartedRemaisProxy(t, srv, time.Hour, "remais")
	uuid := resolveRemais(p)
	tassert.Fatalf(t, uuid == "remais", "unexpected UUID %q", uuid)

	num := calls.Load()
	for range 10 {
		resolveRemais(p)
	}
	tassert.Fatalf(t, calls.Load() == num, "expected no calls, have %d", calls.Load()-num)

	present.Store(true)
	setMaxKeepalive(100 * time.Millisecond)
	waitResolveRemais(t, p, "remais", "remote")
}

// each target is missing a different remote cluster: resolve all
func TestRemaisFixupMerge(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first int32 // number of replies that contain the first remote cluster
	}{
		{"same-query", 1},
		{"next-query", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				a := &meta.RemAis{UUID: "remote", Alias: "remais", URL: "http://original"}
				if calls.Add(1) > tc.first {
					a = &meta.RemAis{UUID: "remote2", Alias: "remais2", URL: "http://original2"}
				}
				w.Header().Set(cos.HdrContentType, cos.ContentJSON)
				_ = json.NewEncoder(w).Encode(&meta.RemAisVec{Ver: 2, A: []*meta.RemAis{a}})
			}))
			t.Cleanup(srv.Close)

			p := newRestartedRemaisProxy(t, srv, time.Hour, "remais", "remais2")
			resolveRemais(p)
			if calls.Load() == tc.first {
				setMaxKeepalive(100 * time.Millisecond)
			}
			waitResolveRemais(t, p, "remais2", "remote2")
			uuid := p.a2u("remais")
			tassert.Errorf(t, uuid == "remote", "expected alias to resolve, have %q", uuid)
		})
	}
}

// an older complete reply must not hide a missing entry at the cached version
func TestRemaisFixupMixedVersions(t *testing.T) {
	for _, stale := range []int32{1, 2} {
		t.Run(fmt.Sprintf("stale-%d", stale), func(t *testing.T) {
			var (
				calls atomic.Int32
				a     = &meta.RemAis{Alias: "a", UUID: "remote-a"}
				b     = &meta.RemAis{Alias: "b", UUID: "remote-b"}
			)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				all := meta.RemAisVec{Ver: 2, A: []*meta.RemAis{b}}
				if calls.Add(1) == stale {
					all = meta.RemAisVec{Ver: 1, A: []*meta.RemAis{a, b}}
				}
				w.Header().Set(cos.HdrContentType, cos.ContentJSON)
				_ = json.NewEncoder(w).Encode(all)
			}))
			t.Cleanup(srv.Close)

			p := newRestartedRemaisProxy(t, srv, time.Second, "a", "b")
			p.remais.RemAisVec = meta.RemAisVec{Ver: 2, A: []*meta.RemAis{a}}
			p.remais.partial.Store(true)
			p.remaisRefreshOnce(&cmn.GCO.Get().ClusterConfig)
			tassert.Fatalf(t, p.remais.Ver == 2 && !p.remais.partial.Load() && p.a2u("b") == b.UUID,
				"expected complete v2, got %+v", p.remais.RemAisVec)
		})
	}
}

// a restarted target may have applied v8 without reaching the remote still known at v7
func TestRemaisFixupOlderComplete(t *testing.T) {
	for _, tc := range []struct {
		name string
		full int32 // first complete reply
	}{
		{"complete-first", 1},
		{"empty-first", 2},
		{"next-query", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				all := meta.RemAisVec{Ver: 8}
				if calls.Add(1) == tc.full {
					all.Ver = 7
					all.A = []*meta.RemAis{{Alias: "remais", UUID: "remote"}}
				}
				w.Header().Set(cos.HdrContentType, cos.ContentJSON)
				_ = json.NewEncoder(w).Encode(all)
			}))
			t.Cleanup(srv.Close)

			p := newRestartedRemaisProxy(t, srv, time.Second, "remais")
			if tc.full > 2 {
				resolveRemais(p)
				p.remais.at.Store(0) // allow the next attempt
			}
			uuid := resolveRemais(p)
			tassert.Fatalf(t, uuid == "remote" && p.remais.Ver == 7 && !p.remais.partial.Load(),
				"expected complete v7, got %q at v%d", uuid, p.remais.Ver)
		})
	}
}

// restarted proxy: concurrent first requests must all resolve
func TestRemaisFixupConcurrent(t *testing.T) {
	var (
		entered, resume = make(chan struct{}), make(chan struct{})
		once            sync.Once
		release         = sync.OnceFunc(func() { close(resume) })
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(entered) })
		select {
		case <-resume:
		case <-r.Context().Done():
			return
		}
		writeRemais(w, true)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	p := newRestartedRemaisProxy(t, srv, 5*time.Second, "remais")
	first, second := make(chan string, 1), make(chan string, 1)
	go func() { first <- resolveRemais(p) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no request to the target")
	}
	go func() { second <- resolveRemais(p) }()
	select {
	case uuid := <-second:
		t.Fatalf("expected to wait for the refresh in flight, have %q", uuid)
	case <-time.After(50 * time.Millisecond):
	}
	release()
	for _, ch := range []chan string{first, second} {
		uuid := <-ch
		tassert.Errorf(t, uuid == "remote", "expected alias to resolve, have %q", uuid)
	}
}

func resolveRemais(p *proxy) string {
	p.remaisVersionFixup()
	return p.a2u("remais")
}

// retry until max-keepalive elapses since the previous attempt
func waitResolveRemais(t *testing.T, p *proxy, alias, uuid string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		p.remaisVersionFixup()
		have := p.a2u(alias)
		if have == uuid {
			return
		}
		tassert.Fatalf(t, time.Now().Before(deadline), "%s: expected %q, have %q", alias, uuid, have)
	}
}

func setMaxKeepalive(maxkalive time.Duration) {
	config := cmn.GCO.BeginUpdate()
	config.Timeout.MaxKeepalive = cos.Duration(maxkalive)
	cmn.GCO.CommitUpdate(config)
	cmn.Rom.Set(&config.ClusterConfig)
}

func writeRemais(w http.ResponseWriter, present bool) {
	all := &meta.RemAisVec{Ver: 2, A: []*meta.RemAis{}}
	if present {
		all.A = append(all.A, &meta.RemAis{UUID: "remote", Alias: "remais", URL: "http://original"})
	}
	w.Header().Set(cos.HdrContentType, cos.ContentJSON)
	_ = json.NewEncoder(w).Encode(all)
}

// just restarted, with two targets and configured remote cluster(s)
func newRestartedRemaisProxy(t *testing.T, srv *httptest.Server, maxkalive time.Duration, aliases ...string) *proxy {
	t.Helper()
	p, _ := newRemaisProxy(t, srv)
	p.startup.cluster.Store(mono.NanoTime())

	smap := p.owner.smap.get()
	peer := newSnode("t-remais-test2", apc.Target)
	smap.addTarget(peer)
	for id, tsi := range smap.Tmap {
		tsi.ControlNet.URL = srv.URL + "/" + id
	}

	aisConf := make(cmn.BackendConfAIS, len(aliases))
	for _, alias := range aliases {
		aisConf[alias] = []string{"http://" + alias}
	}
	config := cmn.GCO.BeginUpdate()
	prevBackend, prevTimeout := config.Backend, config.Timeout
	config.Backend = cmn.BackendConf{Conf: map[string]any{apc.AIS: aisConf}}
	cmn.GCO.CommitUpdate(config)
	setMaxKeepalive(maxkalive)
	t.Cleanup(func() {
		config := cmn.GCO.BeginUpdate()
		config.Backend, config.Timeout = prevBackend, prevTimeout
		cmn.GCO.CommitUpdate(config)
		cmn.Rom.Set(&config.ClusterConfig)
	})
	return p
}

func newRemaisProxy(t *testing.T, srv *httptest.Server) (*proxy, cmn.ClusterConfig) {
	t.Helper()
	p := &proxy{}
	p.si = newSnode("p-remais-test", apc.Proxy)
	p.keepalive = &palive{p: p, keepalive: keepalive{hb: newHB(time.Second)}}
	p.startup.cluster.Store(1)
	p.svs.init()
	peer := newSnode("t-remais-test", apc.Target)
	peer.ControlNet.URL = srv.URL
	smap := newSmap()
	smap.addProxy(p.si)
	smap.addTarget(peer)
	smap.Primary = p.si
	p.owner.smap = &smapOwner{}
	p.owner.smap.smap.Store(smap)

	oldClient := g.client
	t.Cleanup(func() { g.client = oldClient })
	g.client.cplane, g.client.maxkalive = srv.Client(), srv.Client()
	g.client.control, g.client.data = srv.Client(), srv.Client()

	config := cmn.GCO.Get().ClusterConfig
	timeouts := config.Timeout
	timeouts.CplaneOperation = cos.Duration(time.Millisecond)
	timeouts.MaxKeepalive = cos.Duration(time.Millisecond)
	config.Timeout, config.Version = timeouts, 1
	return p, config
}

func waitRemais(t *testing.T, p *proxy, ver int64, remoteURL string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		p.remais.mu.RLock()
		version := p.remais.Ver
		correct := version == ver && len(p.remais.A) == 1 && p.remais.A[0].URL == remoteURL
		p.remais.mu.RUnlock()
		if correct && !p.remais.in.Load() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected remais v%d (%s), have v%d", ver, remoteURL, version)
		}
		time.Sleep(time.Millisecond)
	}
}

//
// backend rate limiting --------------------------------------------------------------------
//

const retryPutBody = "retry body"

type throttleBackend struct {
	core.Backend
	calls int
}

type throttleReaderBackend struct {
	core.Backend
	err   error
	calls int
}

func (bp *throttleBackend) errOnce() error {
	bp.calls++
	if bp.calls == 1 {
		return cmn.NewErrTooManyRequests(errors.New("throttled"), http.StatusTooManyRequests)
	}
	return nil
}

func (bp *throttleBackend) HeadObj(context.Context, *core.LOM, *http.Request) (*cmn.ObjAttrs, int, error) {
	err := bp.errOnce()
	if err != nil {
		return nil, http.StatusTooManyRequests, err
	}
	return &cmn.ObjAttrs{Size: 1}, 0, nil
}

func (bp *throttleBackend) GetObj(context.Context, *core.LOM, cmn.OWT, *http.Request) (int, error) {
	err := bp.errOnce()
	if err != nil {
		return http.StatusTooManyRequests, err
	}
	return 0, nil
}

func (bp *throttleBackend) PutObj(ctx context.Context, r io.ReadCloser, _ *core.LOM, _ *http.Request) (int, error) {
	body, err := io.ReadAll(r)
	cos.Close(r)
	if err != nil {
		return 0, err
	}
	if string(body) != retryPutBody || cmn.IsNoRetry(ctx) != (bp.calls != 0) {
		return 0, errors.New("unexpected PUT body or retry context")
	}
	if err := bp.errOnce(); err != nil {
		return http.StatusTooManyRequests, err
	}
	return 0, nil
}

func (bp *throttleReaderBackend) GetObjReader(context.Context, *core.LOM, int64, int64, ...*core.ObjPin) core.GetReaderResult {
	bp.calls++
	return core.GetReaderResult{Err: bp.err, ErrCode: http.StatusTooManyRequests}
}

func TestRLBackendObjectOps(t *testing.T) {
	tests := []struct {
		name string
		verb string
		do   func(*testing.T, *rlbackend, *core.LOM) error
	}{
		{
			name: http.MethodGet,
			verb: http.MethodGet,
			do: func(_ *testing.T, bp *rlbackend, lom *core.LOM) error {
				_, err := bp.GetObj(context.Background(), lom, cmn.OwtGet, nil)
				return err
			},
		},
		{
			name: http.MethodHead,
			verb: http.MethodHead,
			do: func(_ *testing.T, bp *rlbackend, lom *core.LOM) error {
				oa, _, err := bp.HeadObj(context.Background(), lom, nil)
				if err == nil && (oa == nil || oa.Size != 1) {
					return errors.New("invalid object attributes")
				}
				return err
			},
		},
		{
			name: http.MethodPut,
			verb: http.MethodPut,
			do: func(t *testing.T, bp *rlbackend, lom *core.LOM) error {
				path := filepath.Join(t.TempDir(), "workfile")
				tassert.CheckFatal(t, os.WriteFile(path, []byte(retryPutBody), 0o600))
				r, err := cos.NewFileHandle(path)
				tassert.CheckFatal(t, err)
				_, err = bp.PutObj(t.Context(), r, lom, nil)
				return err
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lom := core.AllocLOM("rate-limit-" + test.name)
			defer core.FreeLOM(lom)
			err := lom.InitBck(meta.NewBck(testBucket, apc.AIS, cmn.NsGlobal))
			tassert.CheckFatal(t, err)

			conf := &lom.Bck().Props.RateLimit.Backend
			oldEnabled := conf.Enabled
			conf.Enabled = true
			defer func() { conf.Enabled = oldEnabled }()

			arl, err := cos.NewAdaptRateLim(100, 1, time.Second)
			tassert.CheckFatal(t, err)
			key := rateKey(lom.Bck(), test.verb)
			mockTarget.ratelim.Store(key, arl)
			defer mockTarget.ratelim.Delete(key)

			backend := &throttleBackend{}
			bp := &rlbackend{Backend: backend, t: mockTarget}
			err = test.do(t, bp, lom)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, backend.calls == 2, "expected one retry, got %d calls", backend.calls)
		})
	}
}

func TestRLBackendOnDemand(t *testing.T) {
	lom := core.AllocLOM("rate-limit-on-demand")
	defer core.FreeLOM(lom)
	err := lom.InitBck(meta.NewBck(testBucket, apc.AIS, cmn.NsGlobal))
	tassert.CheckFatal(t, err)

	conf := &lom.Bck().Props.RateLimit.Backend
	oldEnabled, oldOnDemand := conf.Enabled, conf.OnDemand
	conf.Enabled, conf.OnDemand = false, true
	defer func() { conf.Enabled, conf.OnDemand = oldEnabled, oldOnDemand }()

	arl, err := cos.NewAdaptRateLim(100, 1, time.Second)
	tassert.CheckFatal(t, err)
	key := rateKey(lom.Bck(), http.MethodGet)
	mockTarget.ratelim.Store(key, arl)
	defer mockTarget.ratelim.Delete(key)

	backend := &throttleBackend{}
	bp := &rlbackend{Backend: backend, t: mockTarget}

	acquire := func(verb string) *cos.AdaptRateLim {
		arl, err := bp.acquire(t.Context(), lom.Bck(), verb)
		tassert.CheckFatal(t, err)
		return arl
	}

	// one-token limiters (minBtwn = 1s): TryAcquire succeeds iff acquire did not take the token
	oneToken := func(verb string) *cos.AdaptRateLim {
		arl, err := cos.NewAdaptRateLim(1, 1, time.Second)
		tassert.CheckFatal(t, err)
		key := rateKey(lom.Bck(), verb)
		mockTarget.ratelim.Store(key, arl)
		t.Cleanup(func() { mockTarget.ratelim.Delete(key) })
		return arl
	}

	// not pacing until the first 429/503
	unpaced := oneToken(http.MethodHead)
	for range 3 {
		tassert.Fatalf(t, acquire(http.MethodHead) == unpaced, "expected the shared (bucket, verb) limiter")
	}
	tassert.Fatalf(t, !unpaced.IsActive() && unpaced.TryAcquire(), "paced before the first 429")

	// pacing once active
	paced := oneToken(http.MethodPut)
	paced.Activate()
	tassert.Fatalf(t, acquire(http.MethodPut) == paced, "expected the shared (bucket, verb) limiter")
	tassert.Fatalf(t, !paced.TryAcquire(), "not pacing after activation")

	// the first 429 activates the limiter and gets retried
	tassert.Fatalf(t, acquire(http.MethodGet) == arl && !arl.IsActive(), "expected inactive (bucket, verb) limiter")
	_, err = bp.GetObj(t.Context(), lom, cmn.OwtGet, nil)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, arl.IsActive(), "429 did not activate the limiter")
	tassert.Fatalf(t, backend.calls == 2, "expected one retry, got %d calls", backend.calls)

	// switching on-demand off and back on retains the activated limiter
	conf.OnDemand = false
	tassert.Fatalf(t, acquire(http.MethodGet) == nil, "expected no limiter when not configured")
	conf.OnDemand = true
	tassert.Fatalf(t, acquire(http.MethodGet) == arl && arl.IsActive(), "expected the same activated limiter")
}

func TestRLBackendHeadReturnsRetryError(t *testing.T) {
	lom := core.AllocLOM("rate-limit-head-retry-error")
	defer core.FreeLOM(lom)
	err := lom.InitBck(meta.NewBck(testBucket, apc.AIS, cmn.NsGlobal))
	tassert.CheckFatal(t, err)

	conf := &lom.Bck().Props.RateLimit.Backend
	oldEnabled := conf.Enabled
	conf.Enabled = true
	defer func() { conf.Enabled = oldEnabled }()

	arl, err := cos.NewAdaptRateLim(100, 1, time.Second)
	tassert.CheckFatal(t, err)
	key := rateKey(lom.Bck(), http.MethodHead)
	mockTarget.ratelim.Store(key, arl)
	defer mockTarget.ratelim.Delete(key)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	backend := &throttleBackend{}
	bp := &rlbackend{Backend: backend, t: mockTarget}
	oa, ecode, err := bp.HeadObj(ctx, lom, nil)
	tassert.Fatalf(t, errors.Is(err, context.Canceled), "expected retry error %v, got %v", context.Canceled, err)
	tassert.Fatalf(t, ecode == 0, "expected retry code 0, got %d", ecode)
	tassert.Fatalf(t, oa == nil, "expected no object attributes, got %v", oa)
	tassert.Fatalf(t, backend.calls == 1, "expected no retry call, got %d calls", backend.calls)
}

func TestRLBackendGetObjReaderReturnsRetryError(t *testing.T) {
	lom := core.AllocLOM("rate-limit-reader-retry-error")
	defer core.FreeLOM(lom)
	err := lom.InitBck(meta.NewBck(testBucket, apc.AIS, cmn.NsGlobal))
	tassert.CheckFatal(t, err)

	conf := &lom.Bck().Props.RateLimit.Backend
	oldEnabled := conf.Enabled
	conf.Enabled = true
	defer func() { conf.Enabled = oldEnabled }()

	arl, err := cos.NewAdaptRateLim(100, 1, time.Second)
	tassert.CheckFatal(t, err)
	key := rateKey(lom.Bck(), http.MethodGet)
	mockTarget.ratelim.Store(key, arl)
	defer mockTarget.ratelim.Delete(key)

	err429 := cmn.NewErrTooManyRequests(errors.New("throttled"), http.StatusTooManyRequests)
	backend := &throttleReaderBackend{err: err429}
	bp := &rlbackend{Backend: backend, t: mockTarget}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res := bp.GetObjReader(ctx, lom, 0, 0)
	tassert.Fatalf(t, errors.Is(res.Err, context.Canceled), "expected retry error %v, got %v", context.Canceled, res.Err)
	tassert.Fatalf(t, res.ErrCode == 0, "expected retry code 0, got %d", res.ErrCode)
	tassert.Fatalf(t, backend.calls == 1, "expected no retry call, got %d calls", backend.calls)
}

//
// rate limiting list-objects --------
//

type (
	listResult struct {
		err   error
		ecode int
	}
	listBackend struct {
		core.Backend
		results []listResult
		bcks    []*meta.Bck
		ctxs    []context.Context
		msgs    []*apc.LsoMsg
		lists   []*cmn.LsoRes
		tokens  []string
		calls   int
	}
)

func (bp *listBackend) ListObjects(ctx context.Context, bck *meta.Bck, msg *apc.LsoMsg, lst *cmn.LsoRes) (int, error) {
	bp.bcks = append(bp.bcks, bck)
	bp.ctxs = append(bp.ctxs, ctx)
	bp.msgs = append(bp.msgs, msg)
	bp.lists = append(bp.lists, lst)
	bp.tokens = append(bp.tokens, msg.ContinuationToken)
	result := bp.results[bp.calls]
	bp.calls++
	if result.err == nil {
		msg.PageSize = 17
		lst.Entries = append(lst.Entries[:0], &cmn.LsoEnt{Name: "listed-object"})
		lst.ContinuationToken = "next-page"
	}
	return result.ecode, result.err
}

func TestRLBackendListObjects(t *testing.T) {
	var (
		errThrottle = errors.New("throttled")
		err429      = cmn.NewErrTooManyRequests(errThrottle, http.StatusTooManyRequests)
		err503      = cmn.NewErrTooManyRequests(errThrottle, http.StatusServiceUnavailable)
		errFinal    = errors.New("retry failed")
		tests       = []struct {
			name      string
			results   []listResult
			enabled   bool
			wantCode  int
			wantErr   error
			wantCalls int
		}{
			{
				name:      "success",
				results:   []listResult{{}},
				enabled:   true,
				wantCalls: 1,
			},
			{
				name:      "status 429",
				results:   []listResult{{ecode: http.StatusTooManyRequests, err: err429}, {}},
				enabled:   true,
				wantCalls: 2,
			},
			{
				name:      "status 503",
				results:   []listResult{{ecode: http.StatusServiceUnavailable, err: err503}, {}},
				enabled:   true,
				wantCalls: 2,
			},
			{
				name: "final retry error",
				results: []listResult{
					{ecode: http.StatusTooManyRequests, err: err429},
					{ecode: http.StatusBadGateway, err: errFinal},
				},
				enabled:   true,
				wantCode:  http.StatusBadGateway,
				wantErr:   errFinal,
				wantCalls: 2,
			},
			{
				name:      "non-throttle error",
				results:   []listResult{{ecode: http.StatusBadRequest, err: errFinal}},
				enabled:   true,
				wantCode:  http.StatusBadRequest,
				wantErr:   errFinal,
				wantCalls: 1,
			},
			{
				name:      "disabled",
				results:   []listResult{{ecode: http.StatusTooManyRequests, err: err429}},
				wantCode:  http.StatusTooManyRequests,
				wantErr:   err429,
				wantCalls: 1,
			},
		}
	)

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bck := meta.NewBck("rate-limit-list", apc.AIS, cmn.NsGlobal)
			bck.Props = &cmn.Bprops{}
			bck.Props.RateLimit.Backend.Enabled = test.enabled
			if test.enabled {
				arl, err := cos.NewAdaptRateLim(100, 1, time.Second)
				tassert.CheckFatal(t, err)
				key := rateKey(bck, apc.ActList)
				mockTarget.ratelim.Store(key, arl)
				t.Cleanup(func() { mockTarget.ratelim.Delete(key) })
			}

			backend := &listBackend{results: test.results}
			bp := &rlbackend{Backend: backend, t: mockTarget}
			lst := &cmn.LsoRes{}
			msg := &apc.LsoMsg{ContinuationToken: "current-page"}
			ctx := context.Background()
			ecode, err := bp.ListObjects(ctx, bck, msg, lst)
			tassert.Fatalf(t, ecode == test.wantCode, "expected code %d, got %d", test.wantCode, ecode)
			tassert.Fatalf(t, errors.Is(err, test.wantErr), "expected error %v, got %v", test.wantErr, err)
			tassert.Fatalf(t, backend.calls == test.wantCalls, "expected %d calls, got %d", test.wantCalls, backend.calls)
			for i := range backend.calls {
				if i == 0 {
					tassert.Fatalf(t, backend.ctxs[i] == ctx, "call %d: backend received a different context", i+1)
				} else {
					// retry: single attempt (see cmn.WithNoRetry)
					tassert.Fatalf(t, cmn.IsNoRetry(backend.ctxs[i]), "call %d: expected no-retry context", i+1)
				}
				tassert.Fatalf(t, backend.bcks[i] == bck, "call %d: backend received a different bucket", i+1)
				tassert.Fatalf(t, backend.msgs[i] == msg, "call %d: backend received a different list message", i+1)
				tassert.Fatalf(t, backend.lists[i] == lst, "call %d: backend received a different list result", i+1)
				tassert.Fatalf(t, backend.tokens[i] == "current-page", "call %d: continuation token changed to %q",
					i+1, backend.tokens[i])
			}
			if test.wantErr == nil {
				tassert.Fatalf(t, msg.PageSize == 17, "expected backend message update, got page size %d", msg.PageSize)
				tassert.Fatalf(t, len(lst.Entries) == 1 && lst.Entries[0].Name == "listed-object",
					"unexpected entries: %v", lst.Entries)
				tassert.Fatalf(t, lst.ContinuationToken == "next-page", "unexpected continuation token %q", lst.ContinuationToken)
			}
		})
	}
}

func TestRLBackendListObjectsCanceled(t *testing.T) {
	bck := meta.NewBck("rate-limit-list-canceled", apc.AIS, cmn.NsGlobal)
	bck.Props = &cmn.Bprops{}
	bck.Props.RateLimit.Backend.Enabled = true
	arl, err := cos.NewAdaptRateLim(100, 1, time.Second)
	tassert.CheckFatal(t, err)
	key := rateKey(bck, apc.ActList)
	mockTarget.ratelim.Store(key, arl)
	defer mockTarget.ratelim.Delete(key)

	err429 := cmn.NewErrTooManyRequests(errors.New("throttled"), http.StatusTooManyRequests)
	backend := &listBackend{results: []listResult{{ecode: http.StatusTooManyRequests, err: err429}}}
	bp := &rlbackend{Backend: backend, t: mockTarget}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ecode, err := bp.ListObjects(ctx, bck, &apc.LsoMsg{}, &cmn.LsoRes{})
	tassert.Fatalf(t, errors.Is(err, context.Canceled), "expected %v, got %v", context.Canceled, err)
	tassert.Fatalf(t, ecode == 0, "expected code 0, got %d", ecode)
	tassert.Fatalf(t, backend.calls == 1, "expected no retry call, got %d calls", backend.calls)
}

func TestRLBackendAcquireCanceled(t *testing.T) {
	bck := meta.NewBck("rate-limit-acquire-canceled", apc.AIS, cmn.NsGlobal)
	bck.Props = &cmn.Bprops{}
	bck.Props.RateLimit.Backend.Enabled = true
	// one token per hour, already taken
	arl, err := cos.NewAdaptRateLim(1, 1, time.Hour)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, arl.TryAcquire(), "expected the only token")
	key := rateKey(bck, apc.ActList)
	mockTarget.ratelim.Store(key, arl)
	defer mockTarget.ratelim.Delete(key)

	backend := &listBackend{results: []listResult{{}}}
	bp := &rlbackend{Backend: backend, t: mockTarget}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() {
		_, err := bp.ListObjects(ctx, bck, &apc.LsoMsg{}, &cmn.LsoRes{})
		done <- err
	}()
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("token wait ignored the canceled context")
	}
	tassert.Fatalf(t, errors.Is(err, context.Canceled), "expected %v, got %v", context.Canceled, err)
	tassert.Fatalf(t, backend.calls == 0, "expected no backend call, got %d calls", backend.calls)
}

type conditionalWriteBackend struct {
	core.Backend
	enabled bool
}

func (bp *conditionalWriteBackend) CondWrite(*meta.Bck) bool { return bp.enabled }

func TestRLBackendCondWrite(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		wrapped := &conditionalWriteBackend{enabled: enabled}
		bp := &rlbackend{Backend: wrapped}
		tassert.Fatalf(t, bp.CondWrite(nil) == enabled, "lost backend conditional-write capability")
	}
}

//
// transaction timeouts --------------------------------------------------------------
//

const testMaxHostBusy = 20 * time.Second

func testTxnConfig() *cmn.Config {
	config := &cmn.Config{}
	config.Timeout.MaxHostBusy = cos.Duration(testMaxHostBusy)
	return config
}

// returns the txn interface (not the concrete type) so callers exercise it exactly
// as production does - notably started(), which is interface-dispatched everywhere.
func newETLInitTxn(initTimeout time.Duration) txn {
	msg := &etl.ETLSpecMsg{InitMsgBase: etl.InitMsgBase{InitTimeout: cos.Duration(initTimeout)}}
	c := &txnSrv{t: mockTarget, uuid: "test-etl-init", msg: &actMsgExt{ActMsg: apc.ActMsg{Action: apc.ActETLInline}}}
	return newTxnETLInit(c, msg)
}

// checkTimeout (begin phase): the actual GC decision. This is the regression guard:
// pre-fix, the deadline was a flat 2*max_host_busy (40s) for ALL txns, so a slow ETL
// init was reaped mid-bootstrap. Post-fix, ETL init survives until init_timeout+slack.
func TestCheckTimeoutBeginPhaseETL(t *testing.T) {
	config := testTxnConfig()
	begin := time.Now()
	slack := txnTimeoutMult * testMaxHostBusy

	tests := []struct {
		name        string
		initTimeout time.Duration
		elapsed     time.Duration
		wantReaped  bool
	}{
		// 5m init_timeout, still booting at 2m. Old code reaped at 40s.
		{"etl-5m-at-2m-survives", 5 * time.Minute, 2 * time.Minute, false},
		// boundary: just inside vs just past init_timeout+slack.
		{"etl-5m-just-inside", 5 * time.Minute, 5*time.Minute + slack - time.Second, false},
		{"etl-5m-just-past", 5 * time.Minute, 5*time.Minute + slack + time.Second, true},
		// even a default (45s) ETL init must outlive the old 40s flat deadline.
		{"etl-default-at-41s-survives", etl.DefaultInitTimeout, 41 * time.Second, false},
		{"etl-default-past-deadline", etl.DefaultInitTimeout, etl.DefaultInitTimeout + slack + time.Second, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			txn := newETLInitTxn(tc.initTimeout)
			txn.started(apc.Begin2PC, begin)
			err, _ := checkTimeout(txn, begin.Add(tc.elapsed), config)
			if tc.wantReaped {
				if err == nil {
					t.Fatalf("expected GC reap at elapsed=%v (init_timeout=%v), got nil", tc.elapsed, tc.initTimeout)
				}
				if !strings.Contains(err.Error(), "[begin - start-commit] timeout") {
					t.Fatalf("unexpected reap error: %v", err)
				}
			} else if err != nil {
				t.Fatalf("ETL init must NOT be reaped at elapsed=%v (init_timeout=%v): %v", tc.elapsed, tc.initTimeout, err)
			}
		})
	}
}

//
// HeadBatch ------------------------------------------------------------
//

func hdbTestReq(n int) *cmn.HdbReq {
	req := &cmn.HdbReq{}
	bck := cmn.Bck{Name: "hdb", Provider: apc.AIS, Ns: cmn.NsGlobal}
	for i := range n {
		in := cmn.HdbIn{Name: fmt.Sprintf("%064d", i), Bidx: req.AddBck(&bck)}
		in.Size = int64(i)
		in.Cksum = cos.NewCksum(cos.ChecksumOneXxh, "0123456789abcdef")
		in.SetCustomKey(cmn.ETag, "etag-0123456789abcdef")
		in.SetCustomKey(cmn.MD5ObjMD, "md5-0123456789abcdef")
		req.In = append(req.In, in)
	}
	return req
}

// the body comes from the slab (small request) or the heap (large request)
func TestHdbPack(t *testing.T) {
	for _, test := range []struct {
		n    int
		slab bool
	}{
		{apc.HdbSizeDflt, true},
		{apc.HdbSizeMax, false},
	} {
		req := hdbTestReq(test.n)
		body, bodyR := hdbPack(memsys.PageMM(), req)
		tassert.Errorf(t, (bodyR != nil) == test.slab, "%d items: slab %v, expected %v", test.n, bodyR != nil, test.slab)
		tassert.Errorf(t, len(body) == req.PackedSize(), "%d items: body size %d, expected %d", test.n, len(body), req.PackedSize())
		var got cmn.HdbReq
		tassert.CheckFatal(t, got.Unpack(body))
		tassert.Fatalf(t, len(got.In) == test.n, "%d items: unpacked %d", test.n, len(got.In))
		for i := range got.In {
			a, b := &got.In[i], &req.In[i]
			tassert.Errorf(t, a.Name == b.Name && a.Bidx == b.Bidx && a.Size == b.Size &&
				a.Cksum.Equal(b.Cksum) && maps.Equal(a.CustomMD, b.CustomMD), "item %d: %v, expected %v", i, &a.ObjAttrs, &b.ObjAttrs)
		}
		if bodyR != nil {
			tassert.CheckFatal(t, bodyR.Close())
		}
	}
}

func TestHdbBody(t *testing.T) {
	body, bodyR := hdbPack(memsys.PageMM(), hdbTestReq(apc.HdbSizeDflt))
	want := bytes.Clone(body)
	got, err := io.ReadAll(bodyR)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, bytes.Equal(got, want), "body differs from the packed request")

	tassert.CheckFatal(t, bodyR.Close())
	tassert.CheckFatal(t, bodyR.Close()) // must not free the buffer again
	_, err = bodyR.Read(make([]byte, 1))
	tassert.Fatalf(t, err == io.ErrClosedPipe, "read after close: %v", err)
}

// a body that waits for the test before it reads and tells when net/http closes it
type hdbSpyBody struct {
	io.ReadCloser
	readCh chan struct{}
	closed chan struct{}
	once   sync.Once
}

func (s *hdbSpyBody) Read(p []byte) (int, error) {
	<-s.readCh
	return s.ReadCloser.Read(p)
}

func (s *hdbSpyBody) Close() error {
	s.once.Do(func() { close(s.closed) })
	return s.ReadCloser.Close()
}

// the peer replies before it reads the body
func TestHdbBodyEarlyReply(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		rc.EnableFullDuplex() // reply without a read of the body
		w.WriteHeader(http.StatusBadRequest)
		rc.Flush()
	}))
	defer srv.Close()

	body, bodyR := hdbPack(memsys.PageMM(), hdbTestReq(apc.HdbSizeDflt))
	spy := &hdbSpyBody{ReadCloser: bodyR, readCh: make(chan struct{}), closed: make(chan struct{})}
	release := sync.OnceFunc(func() { close(spy.readCh) })
	defer release()
	args := cmn.HreqArgs{Method: http.MethodPost, Base: srv.URL, Path: apc.URLPathObjects.S, Body: body, BodyR: spy}
	req, err := args.Req()
	tassert.CheckFatal(t, err)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	tassert.CheckFatal(t, err)
	resp.Body.Close()

	select {
	case <-spy.closed:
		t.Fatal("net/http closed the body, so the buffer is free, before it read the body")
	default:
	}
	release()
	select {
	case <-spy.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("net/http did not close the request body")
	}
}

// at critical load the receiver rejects the request with 429 before it reads the body
func TestHdbReceiverBusy(t *testing.T) {
	tgt := &target{}
	tgt.hdb.crit.Store(true)
	tgt.hdb.next.Store(mono.NanoTime() + int64(time.Hour))

	packed := hdbTestReq(apc.HdbSizeDflt).NewPack()
	body := bytes.NewReader(packed)
	ecode, err := tgt.objHeadBatch(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", body))
	tassert.Fatalf(t, err != nil && ecode == http.StatusTooManyRequests, "expecting 429, got %d (%v)", ecode, err)
	tassert.Errorf(t, body.Len() == len(packed), "the body is read: %d of %d bytes left", body.Len(), len(packed))
}

// the sender reads 400 as unsupported (per-object HEADs) and 429 as peer-busy (no fallback)
func TestHdbErr(t *testing.T) {
	tsi := &meta.Snode{DaeID: "t1"}
	for _, test := range []struct {
		status          int
		unsupp, tooMany bool
	}{
		{http.StatusBadRequest, true, false},
		{http.StatusTooManyRequests, false, true},
		{http.StatusServiceUnavailable, false, false},
	} {
		err := _hdbErr(errors.New("cause"), test.status, tsi)
		unsupp, tooMany := cmn.IsErrHdbUnsupported(err), cmn.IsErrTooManyRequests(err)
		tassert.Errorf(t, unsupp == test.unsupp && tooMany == test.tooMany,
			"status %d: unsupported %t, too many requests %t, expected (%t, %t)", test.status, unsupp, tooMany, test.unsupp, test.tooMany)
	}
}

//
// alternate TLS DNS name ------------------------------------------
//

type altCallTest struct {
	name, base string
	timeout    time.Duration
	known, ok  bool // known: destination node passed in callArgs.si; ok: expect success
}

// - test server certificate covers ais.example.com and loopback IPs, none of the *.internal names
// - every connection goes to the test server regardless of the dialed name
func TestCallAltDNSName(t *testing.T) {
	const (
		altName       = "ais.example.com"
		clientTimeout = 3 * time.Second
		explicitShort = 2500 * time.Millisecond // < client timeout => control client
		explicitLong  = 6 * time.Second         // > client timeout => data client
	)
	p := newTestProxy(t, false /*requestAuthConfigured*/)
	prev := g.client
	t.Cleanup(func() { g.client = prev })

	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	ca := filepath.Join(t.TempDir(), "server.pem")
	b := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	tassert.CheckFatal(t, os.WriteFile(ca, b, 0o600))

	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	tassert.CheckFatal(t, err)
	si := newTestSnode(t)
	si.PubNet.Init("https", "public.internal", port)
	si.ControlNet.Init("https", "control.internal", port)
	si.DataNet.Init("https", "data.internal", port)
	smap := newSmap()

	newConfig := func(alt string) *cmn.Config {
		config := &cmn.Config{}
		config.ClusterConfig.Client = &cmn.ClientConf{
			Timeout:     cos.Duration(clientTimeout),
			TimeoutLong: cos.Duration(30 * time.Second),
		}
		config.Timeout.CplaneOperation = cos.Duration(2 * time.Second)
		config.Timeout.MaxKeepalive = cos.Duration(5 * time.Second)
		config.Net.HTTP.UseHTTPS = true
		config.Net.HTTP.ClientCA = ca
		config.Net.HTTP.AltDNSName = alt
		return config
	}
	run := func(t *testing.T, tests []altCallTest) {
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				args := allocCargs()
				defer freeCargs(args)
				args.req = cmn.HreqArgs{Method: http.MethodGet, Base: test.base, Path: apc.URLPathHealth.S}
				args.timeout = test.timeout
				if test.known {
					args.si = si
				}
				res := p.call(args, smap)
				defer freeCR(res)
				if test.ok {
					tassert.CheckFatal(t, res.err)
					return
				}
				checkHostnameErr(t, res.err)
			})
		}
	}

	t.Run("with alt name", func(t *testing.T) {
		config := newConfig(altName)
		initAltTestClients(t, config, srv)
		tassert.Fatal(t, g.client.controlLong != nil, "controlLong: expected with alt_tls_dns_name")
		tassert.Fatal(t, g.client.controlLong.Timeout == g.client.data.Timeout, "controlLong: expected long timeout")

		run(t, []altCallTest{
			{name: "public cplane timeout", base: si.PubNet.URL, timeout: 0, known: true, ok: true},
			{name: "public default timeout", base: si.PubNet.URL, timeout: apc.DefaultTimeout, known: true, ok: true},
			{name: "public explicit short timeout", base: si.PubNet.URL, timeout: explicitShort, known: true, ok: true},
			{name: "public long timeout", base: si.PubNet.URL, timeout: apc.LongTimeout, known: true, ok: true},
			{name: "public explicit long timeout", base: si.PubNet.URL, timeout: explicitLong, known: true, ok: true},
			{name: "public retry timeout", base: si.PubNet.URL, timeout: config.Timeout.MaxKeepalive.D() + time.Second, known: true, ok: true},
			{name: "intra-control default timeout", base: si.ControlNet.URL, timeout: apc.DefaultTimeout, known: true, ok: true},
			{name: "intra-data long timeout", base: si.DataNet.URL, timeout: apc.LongTimeout, known: true},
			{name: "intra-data explicit long timeout", base: si.DataNet.URL, timeout: explicitLong, known: true},
			{name: "external long timeout", base: si.PubNet.URL, timeout: apc.LongTimeout},
			{name: "external explicit long timeout", base: si.PubNet.URL, timeout: explicitLong},
			{name: "external matching certificate", base: srv.URL, timeout: apc.LongTimeout, ok: true},
		})

		// external consumers use the data client directly (presigned S3 requests) or clone it (ETL);
		// neither may inherit the alt name
		for _, client := range []*http.Client{g.client.data, cmn.CloneClient(g.client.data, time.Second)} {
			resp, err := client.Get(si.PubNet.URL)
			if resp != nil {
				resp.Body.Close()
			}
			client.CloseIdleConnections()
			checkHostnameErr(t, err)
		}
	})

	t.Run("without alt name", func(t *testing.T) {
		initAltTestClients(t, newConfig(""), srv)
		tassert.Fatal(t, g.client.controlLong == nil, "controlLong: unexpected without alt_tls_dns_name")

		run(t, []altCallTest{
			{name: "public default timeout", base: si.PubNet.URL, timeout: apc.DefaultTimeout, known: true},
			{name: "public long timeout", base: si.PubNet.URL, timeout: apc.LongTimeout, known: true},
			{name: "external matching certificate", base: srv.URL, timeout: apc.LongTimeout, ok: true},
		})
	})
}

// build control and data clients as at startup, then redirect their dials to srv
func initAltTestClients(t *testing.T, config *cmn.Config, srv *httptest.Server) {
	initCtrlClient(config, false /*preferIPv6*/)
	g.client.data = cmn.NewIntraClientTLS(cmn.TransportArgs{ClientTimeout: config.Client.TimeoutLong.D()}, config)
	t.Cleanup(g.client.control.CloseIdleConnections)
	t.Cleanup(g.client.data.CloseIdleConnections)

	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	}
	ctr := g.client.control.Transport.(*http.Transport)
	ctr.DialContext = dial
	// re-apply TLS: the alt name dialer holds the original DialContext
	tassert.CheckFatal(t, cmn.SetTLS(ctr, config.Net.HTTP.ToTLSAlt(), true /*intra*/))
	g.client.data.Transport.(*http.Transport).DialContext = dial
}

// trusted certificate in all cases: the only acceptable failure is a name mismatch
func checkHostnameErr(t *testing.T, err error) {
	t.Helper()
	var herr x509.HostnameError
	tassert.Fatalf(t, errors.As(err, &herr), "expected hostname error, got %v", err)
}

func TestNotifListenMsgErrors(t *testing.T) {
	for _, kind := range []string{apc.ActPrefetchObjects, string(dload.TypeSingle)} {
		t.Run(kind, func(t *testing.T) {
			smap := &meta.Smap{}
			var listener nl.Listener
			if dload.IsType(kind) {
				listener = dload.NewDownloadNL(cos.GenUUID(), kind, smap, 0)
			} else {
				listener = xact.NewXactNL(cos.GenUUID(), kind, smap, nil)
			}
			data, err := jsoniter.Marshal(newNLMsg(listener))
			tassert.CheckFatal(t, err)
			var decoded notifListenMsg
			tassert.CheckFatal(t, jsoniter.Unmarshal(data, &decoded))
			tassert.Fatalf(t, decoded.nl.UUID() == listener.UUID() && decoded.nl.Kind() == kind, "listener changed during transfer")
			cause := errors.New("injected LIST error")
			decoded.nl.AddErr(cause)
			got := decoded.nl.Err()
			tassert.Fatalf(t, decoded.nl.ErrCnt() == 1 && got != nil && strings.Contains(got.Error(), cause.Error()),
				"transferred listener dropped error: count=%d, err=%v", decoded.nl.ErrCnt(), got)
		})
	}
}

//
// proxy health handler --------------------------------------------------------------
//

func healthReq(net reqNet, query, sid string, version int64) *http.Request {
	r := httptest.NewRequest(http.MethodGet, apc.URLPathHealth.S, http.NoBody)
	r.URL.RawQuery = query
	if sid != "" {
		r.Header.Set(apc.HdrSenderID, sid)
		r.Header.Set(apc.HdrSenderName, meta.Pname(sid))
		r.Header.Set(apc.HdrSenderSmapVer, strconv.FormatInt(version, 10))
	}
	return r.WithContext(context.WithValue(r.Context(), keyReqNet, net))
}

func TestProxyHealth(t *testing.T) {
	const (
		peer       = "p2"
		other      = "p3"
		apr        = apc.QparamAskPrimary + "=true"
		cii        = apc.QparamClusterInfo + "=true"
		primaryCii = apc.QparamPrimaryCii + "=true"
		prr        = apc.QparamPrimaryReadyReb + "=true"
	)
	p := newTestProxy(t, false)
	p.iniPrimaryState()
	p.notifs.nls = newListeners()
	config := cmn.GCO.Get()
	p.owner.config = newConfigOwner(config)
	p.owner.rmd = newRMDOwner(config)
	bo := newBMDOwnerPrx(config, &p.pagecache)
	bo.put(newBucketMD())
	p.owner.bmd = bo
	eo := newEtlMDOwnerPrx(config)
	eo.put(newEtlMD())
	p.owner.etl = eo

	const (
		noContact = iota
		contact
		nodeState
	)
	check := func(net reqNet, query, sid string, status, want int) {
		t.Helper()
		smap := p.owner.smap.get()
		p.keepalive = &palive{keepalive: keepalive{hb: newHB(time.Hour)}}
		w := httptest.NewRecorder()
		p.healthHandler(w, healthReq(net, query, sid, smap.version()))
		heard := !p.keepalive.timeToPing(sid)
		if w.Code != status || heard != (want == contact) {
			t.Fatalf("%s %q from %q: got %d, heard %t (want %d, %t): %s",
				reqNetName(net), query, sid, w.Code, heard, status, want == contact, w.Body)
		}
		if want == nodeState {
			var nsti cos.NodeStateInfo
			if err := cos.JSON.Unmarshal(w.Body.Bytes(), &nsti); err != nil || nsti.Smap.Version != smap.version() {
				t.Fatalf("%q: invalid node state: %s (%v)", query, w.Body, err)
			}
		} else if status == http.StatusOK && w.Body.Len() != 0 {
			t.Fatalf("%q: unexpected body: %s", query, w.Body)
		}
	}

	// discovery is available before the Smap validates
	check(reqNetPub, "", "", http.StatusServiceUnavailable, noContact)
	p.startup.node.Store(1)
	check(reqNetCtrl, cii, "", http.StatusOK, nodeState)
	check(reqNetCtrl, primaryCii, "", http.StatusServiceUnavailable, noContact)

	smap := p.owner.smap.get().clone()
	smap.addProxy(newSnode(peer, apc.Proxy))
	smap.addProxy(newSnode(other, apc.Proxy))
	p.owner.smap.put(smap)
	check(reqNetCtrl, "", peer, http.StatusServiceUnavailable, contact) // no UUID yet

	smap = smap.clone()
	smap.UUID = cos.GenUUID()
	p.owner.smap.put(smap)
	check(reqNetCtrl, apr, peer, http.StatusOK, contact)
	check(reqNetPub, prr, "", http.StatusServiceUnavailable, noContact)
	p.primary().wver.Store(smap.version() + 1)
	check(reqNetCtrl, apr+"&"+apc.QparamHealthReady, peer, http.StatusServiceUnavailable, contact)
	p.primary().wver.Store(smap.version())
	check(reqNetCtrl, apr+"&"+apc.QparamHealthReady, peer, http.StatusOK, contact)

	p.startup.cluster.Store(1)
	p.owner.rmd.starting.Store(true)
	check(reqNetPub, prr, "", http.StatusServiceUnavailable, noContact)
	p.owner.rmd.starting.Store(false)
	check(reqNetPub, prr, "", http.StatusOK, noContact)
	check(reqNetCtrl, "", "", http.StatusOK, noContact)
	check(reqNetCtrl, "", peer, http.StatusOK, contact)
	check(reqNetCtrl, "", "unknown", http.StatusOK, noContact)
	check(reqNetCtrl, apr, "", http.StatusBadRequest, noContact)
	check(reqNetCtrl, prr, "", http.StatusBadRequest, noContact)
	check(reqNetCtrl, prr, peer, http.StatusOK, contact)
	check(reqNetCtrl, primaryCii, peer, http.StatusOK, nodeState)
	check(reqNetCtrl, cii+"&"+apr, peer, http.StatusOK, nodeState)
	for _, q := range []string{primaryCii + "&" + cii, primaryCii + "&" + apr, prr + "&" + cii, prr + "&" + primaryCii} {
		check(reqNetCtrl, q, peer, http.StatusBadRequest, noContact)
	}

	smap = smap.clone()
	smap.Primary = smap.GetProxy(peer)
	p.owner.smap.put(smap)
	p.startup.cluster.Store(0)
	check(reqNetPub, "", "", http.StatusOK, noContact)
	check(reqNetPub, apc.QparamHealthReady, "", http.StatusServiceUnavailable, noContact)
	check(reqNetCtrl, "", peer, http.StatusServiceUnavailable, contact)
	p.startup.cluster.Store(1)
	check(reqNetPub, apr, "", http.StatusOK, noContact)
	check(reqNetCtrl, "", peer, http.StatusOK, contact)
	check(reqNetCtrl, "", other, http.StatusOK, noContact) // non-primary to non-primary
	check(reqNetCtrl, apr, peer, http.StatusBadRequest, contact)
	check(reqNetCtrl, prr+"&"+apr, peer, http.StatusBadRequest, contact)
	check(reqNetCtrl, primaryCii, peer, http.StatusBadRequest, noContact)
}

func TestTargetHealthPrimaryOnly(t *testing.T) {
	tgt := newTestTarget(t, &cmn.AuthConf{})
	tgt.startup.node.Store(1)
	tgt.keepalive = &talive{keepalive: keepalive{hb: newHB(time.Hour)}}
	smap := tgt.owner.smap.get().clone()
	smap.addProxy(newSnode("peer", apc.Proxy))
	tgt.owner.smap.put(smap)

	for sid := range smap.Pmap {
		w := httptest.NewRecorder()
		tgt.healthCtrlHandler(w, healthReq(reqNetCtrl, "", sid, smap.version()))
		heard := !tgt.keepalive.timeToPing(sid)
		if w.Code != http.StatusOK || heard != (sid == testPrimaryID) {
			t.Errorf("ping from %s: status %d, heard %t", sid, w.Code, heard)
		}
	}
}

//
// http mux --------------------------------------------------------
//

func TestHTTPMuxStreams(t *testing.T) {
	prev := g.netServ
	useData := cmn.GCO.Get().HostNet.UseIntraData
	t.Cleanup(func() {
		g.netServ = prev
		config := cmn.GCO.BeginUpdate()
		config.HostNet.UseIntraData = useData
		cmn.GCO.CommitUpdate(config)
	})

	for _, separate := range []bool{false, true} {
		config := cmn.GCO.BeginUpdate()
		config.HostNet.UseIntraData = separate
		cmn.GCO.CommitUpdate(config)
		g.netServ.pub = &netServer{mux: mux.New(nil)}
		g.netServ.control = &netServer{mux: mux.New(nil)}
		g.netServ.data = g.netServ.control
		if separate {
			g.netServ.data = &netServer{mux: mux.New(nil)}
		}
		mockTarget.initRecvHandlers()

		// data-only route nested under a control route
		const obj = "/v1/etl/_object/b/o"
		_, ctrl := g.netServ.control.mux.Match(obj)
		_, data := g.netServ.data.mux.Match(obj)
		tassert.Fatalf(t, data == "/v1/etl/_object/", "data route: %q", data)
		if separate {
			tassert.Fatalf(t, ctrl == "/v1/etl/", "control route: %q", ctrl)
		} else {
			tassert.Fatalf(t, ctrl == data, "collapsed route: %q", ctrl)
		}

		for _, name := range []string{"", "rebalance", "ack-123"} {
			p := transport.ObjURLPath(name)
			_, pattern := g.netServ.pub.mux.Match(p)
			tassert.Fatalf(t, pattern == "/", "public stream route: %q", pattern)
			want := transport.ObjURLPath("")
			if name != "" {
				want += "/"
			}
			for _, srv := range []*netServer{g.netServ.control, g.netServ.data} {
				_, pattern = srv.mux.Match(p)
				tassert.Fatalf(t, pattern == want, "%s: got %q, want %q", p, pattern, want)
			}
		}
	}
}

// go test ./ais -run '^$' -bench '^BenchmarkHTTPMux$' -benchmem -count=5
func BenchmarkHTTPMux(b *testing.B) {
	prev := g.netServ
	b.Cleanup(func() { g.netServ = prev })
	h := &htrun{statsT: mock.NewStatsTracker()}
	h.initPhase1(cmn.GCO.Get())

	// proxy public and target control routes, with no-op handlers
	var routes []networkHandler
	add := func(net netAccess, paths ...string) {
		for _, path := range paths {
			fn := func(w http.ResponseWriter, _ *http.Request) {
				if w != nil {
					w.Header().Set("Route", path)
				}
			}
			routes = append(routes, networkHandler{r: path, net: net, h: fn})
		}
	}
	add(accessNetPublic, apc.Reverse, apc.Cluster, apc.Daemon, apc.Buckets, apc.Objects,
		apc.Download, apc.ETL, apc.Tokens, apc.Health, apc.ML, "/s3", "/gs", "/az", "/ais", "/", apc.Sort, "/metrics")
	add(accessNetIntraControl, apc.Buckets, apc.Objects, apc.Daemon, apc.Metasync, apc.Health,
		apc.Xactions, apc.EC, apc.Vote, apc.Txn, apc.ObjStream, apc.Download, apc.ETL, apc.ML, "/")
	h.regNetHandlers(routes)

	pub, ctrl := g.netServ.pub, g.netServ.control
	for _, tc := range []struct {
		srv                      *netServer
		name, method, path, want string
	}{
		{pub, "health", http.MethodGet, "/v1/health", apc.Health},
		{pub, "object", http.MethodGet, "/v1/objects/train/images/shard-00000042.tar", apc.Objects},
		{pub, "long", http.MethodGet, "/v1/objects/train/" + strings.Repeat("x", 256), apc.Objects},
		{pub, "s3", http.MethodPut, "/s3/train/images/shard-00000042.tar", "/s3"},
		{ctrl, "stream", http.MethodPut, "/v1/objstream/rebalance", apc.ObjStream},
	} {
		b.Run(tc.name, func(b *testing.B) {
			r := httptest.NewRequest(tc.method, tc.path, http.NoBody)
			w := httptest.NewRecorder()
			tc.srv.ServeHTTP(w, r)
			if got := w.Header().Get("Route"); got != tc.want {
				b.Fatalf("%s: got %q, want %q", tc.path, got, tc.want)
			}
			b.ReportAllocs()
			for b.Loop() {
				tc.srv.ServeHTTP(nil, r)
			}
		})
	}
}
