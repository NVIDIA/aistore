// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"archive/tar"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmd/cli/config"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools/tassert"

	urfave "github.com/urfave/cli"
)

//
// auth hdlr ----------------------------------------------------------------
//

func testJWT(payload string) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	body := base64.RawURLEncoding.EncodeToString([]byte(payload))
	return hdr + "." + body + ".sig"
}

func setupWhoamiOutput(t *testing.T, w *bytes.Buffer) {
	t.Helper()
	prevCyan, prevGreen, prevWriter := fcyan, fgreen, teb.Writer
	fcyan, fgreen, teb.Writer = fmt.Sprint, fmt.Sprint, w
	t.Cleanup(func() {
		fcyan, fgreen, teb.Writer = prevCyan, prevGreen, prevWriter
	})
}

func TestParseWhoamiClaims(t *testing.T) {
	t.Parallel()

	exp := time.Now().Add(time.Hour).Unix()
	token := testJWT(fmt.Sprintf(
		`{"sub":"alice","iss":"http://authn","admin":false,"exp":%d,"clusters":[{"id":"clu1","alias":"test","perm":"%d"}]}`,
		exp, apc.ClusterAccessRO,
	))

	claims, err := parseWhoamiClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	tassert.Fatal(t, claims.Subject == "alice", "subject")
	tassert.Fatal(t, claims.Issuer == "http://authn", "issuer")
	tassert.Fatal(t, !claims.Admin, "admin")
	tassert.Fatal(t, len(claims.ClusterACLs) == 1, "cluster ACLs")
	tassert.Fatal(t, claims.ClusterACLs[0].Alias == "test", "cluster alias")
}

func TestParseWhoamiClaimsAdmin(t *testing.T) {
	t.Parallel()

	exp := time.Now().Add(time.Hour).Unix()
	token := testJWT(fmt.Sprintf(`{"sub":"admin","admin":true,"iss":"http://authn","exp":%d}`, exp))
	claims, err := parseWhoamiClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	tassert.Fatal(t, claims.Admin, "expected admin claim")
}

func TestParseWhoamiClaimsEmpty(t *testing.T) {
	t.Parallel()

	if _, err := parseWhoamiClaims(""); err != authn.ErrNoToken {
		t.Fatalf("expected ErrNoToken, got %v", err)
	}
}

func TestParseWhoamiClaimsBucket(t *testing.T) {
	t.Parallel()

	exp := time.Now().Add(time.Hour).Unix()
	token := testJWT(fmt.Sprintf(
		`{"sub":"ubck","iss":"http://authn","admin":false,"exp":%d,"buckets":[{"bck":{"name":"project-1","provider":"ais","namespace":{"uuid":"cid1"}},"perm":"%d"}]}`,
		exp, apc.AccessRO,
	))

	claims, err := parseWhoamiClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	tassert.Fatal(t, len(claims.BucketACLs) == 1, "bucket ACLs")
	tassert.Fatal(t, claims.BucketACLs[0].Access == apc.AccessRO, "bucket access")
	tassert.Fatal(t, claims.BucketACLs[0].Bck.Name == "project-1", "bucket name")
}

func TestWhoamiBckName(t *testing.T) {
	t.Parallel()

	bck := cmn.Bck{Name: "project-1", Provider: apc.AIS, Ns: cmn.Ns{UUID: "TQtCnRSOE"}}
	tassert.Fatal(t, whoamiBckName(bck) == "ais://project-1", "whoami bucket name")
	bck.Ns.Name = "tenant-a"
	tassert.Fatal(t, whoamiBckName(bck) == "ais://#tenant-a/project-1", "whoami namespaced bucket name")
}

func TestWhoamiAccessStale(t *testing.T) {
	bck := cmn.Bck{Name: "b1", Provider: apc.AIS, Ns: cmn.Ns{UUID: "cid1"}}
	claims := &whoamiClaims{
		ClusterACLs: []*authn.CluACL{{ID: "cid1", Alias: "test", Access: apc.AccessRO}},
		BucketACLs:  []*authn.BckACL{{Bck: bck, Access: apc.AccessRW}},
	}
	user := &authn.User{Roles: []*authn.Role{
		{ClusterACLs: []*authn.CluACL{{ID: "test", Access: apc.AccessRO}}},
		{BucketACLs: []*authn.BckACL{{Bck: bck, Access: apc.AccessRW}}},
	}}
	tassert.Fatal(t, !whoamiAccessStale(claims, user), "matching effective access must be current")

	user.Roles[0].ClusterACLs[0].Access = apc.AccessRW
	tassert.Fatal(t, whoamiAccessStale(claims, user), "changed permission must be stale")

	// AuthN unions permissions across roles for the same cluster (union=true in authn.MergeClusterACLs).
	user.Roles[0].ClusterACLs[0].Access = apc.AccessRO
	tassert.Fatal(t, !whoamiAccessStale(claims, user), "union of matching permissions must be current")

	user.Roles = append(user.Roles, &authn.Role{ClusterACLs: []*authn.CluACL{{ID: "cid2", Access: apc.AccessRO}}})
	tassert.Fatal(t, whoamiAccessStale(claims, user), "new resource grant must be stale")

	adminClaims := &whoamiClaims{Admin: true}
	admin := &authn.User{Roles: []*authn.Role{{Name: authn.AdminRole}}}
	tassert.Fatal(t, !whoamiAccessStale(adminClaims, admin), "matching admin access must be current")
	tassert.Fatal(t, whoamiAccessStale(adminClaims, &authn.User{}), "removed admin access must be stale")
}

// whoamiAccessStale delegates aggregation to authn.MergeClusterACLs/MergeBckACLs.
func TestWhoamiAccessStaleNilACLs(t *testing.T) {
	bck := cmn.Bck{Name: "b1", Provider: apc.AIS, Ns: cmn.Ns{UUID: "cid1"}}
	claims := &whoamiClaims{
		ClusterACLs: []*authn.CluACL{{ID: "cid1", Alias: "test", Access: apc.AccessRO}},
		BucketACLs:  []*authn.BckACL{{Bck: bck, Access: apc.AccessRW}},
	}
	// Interleave nil roles and nil cluster/bucket ACL entries with the real grants.
	user := &authn.User{Roles: []*authn.Role{
		nil,
		{ClusterACLs: []*authn.CluACL{nil, {ID: "test", Access: apc.AccessRO}, nil}},
		nil,
		{BucketACLs: []*authn.BckACL{nil, {Bck: bck, Access: apc.AccessRW}}},
	}}
	tassert.Fatal(t, !whoamiAccessStale(claims, user),
		"nil roles and nil ACL entries must be ignored, leaving a matching token current")

	// A user whose grants are entirely nil is equivalent to no server-side access at all.
	empty := &authn.User{Roles: []*authn.Role{nil, {ClusterACLs: []*authn.CluACL{nil}, BucketACLs: []*authn.BckACL{nil}}}}
	tassert.Fatal(t, whoamiAccessStale(claims, empty), "token grants absent from server roles must be stale")
	tassert.Fatal(t, !whoamiAccessStale(&whoamiClaims{}, empty), "no token access vs all-nil roles must be current")
}

func TestPrintWhoamiUsesTokenAccessAndWarnsWhenStale(t *testing.T) {
	var stdout, stderr bytes.Buffer
	setupWhoamiOutput(t, &stdout)
	app := urfave.NewApp()
	app.Writer = &stdout
	app.ErrWriter = &stderr
	c := urfave.NewContext(app, nil, nil)

	claims := &whoamiClaims{
		Subject:     "alice",
		ClusterACLs: []*authn.CluACL{{ID: "cid1", Alias: "test", Access: apc.AceGET}},
	}
	user := &authn.User{ID: "alice", Roles: []*authn.Role{{
		Name:        "writers",
		ClusterACLs: []*authn.CluACL{{ID: "cid1", Alias: "test", Access: apc.AcePUT}},
	}}}

	if err := printWhoami(c, claims, user); err != nil {
		t.Fatal(err)
	}
	out := stdout.String()
	tassert.Fatal(t, strings.Contains(out, "Roles\n"), "roles heading")
	tassert.Fatal(t, strings.Contains(out, "Access\n"), "access heading")
	tassert.Fatal(t, !strings.Contains(out, "(server)"), "roles source label must be hidden")
	tassert.Fatal(t, !strings.Contains(out, "(token)"), "access source label must be hidden")
	tassert.Fatal(t, strings.Contains(out, "GET"), "token permission must be printed")
	tassert.Fatal(t, !strings.Contains(out, "PUT"), "server permission must not replace token permission")
	warning := stderr.String()
	tassert.Fatal(t, strings.Contains(warning,
		"your roles have been updated and are not reflected in your token's access list shown above."),
		"stale access warning")
	tassert.Fatal(t, strings.Contains(warning, "Log in again to refresh your token."), "token refresh instruction")
}

func TestPrintWhoamiAdminAccess(t *testing.T) {
	var stdout bytes.Buffer
	setupWhoamiOutput(t, &stdout)
	app := urfave.NewApp()
	app.Writer = &stdout
	c := urfave.NewContext(app, nil, nil)

	claims := &whoamiClaims{Subject: "admin", Admin: true}
	user := &authn.User{ID: "admin", Roles: []*authn.Role{{Name: authn.AdminRole}}}
	if err := printWhoami(c, claims, user); err != nil {
		t.Fatal(err)
	}
	tassert.Fatal(t, strings.Contains(stdout.String(), "Access\nFull admin access"), "full admin access")
}

func TestPrintWhoamiDefaultAndNoAccess(t *testing.T) {
	var stdout bytes.Buffer
	setupWhoamiOutput(t, &stdout)

	if err := printWhoamiAccess(&stdout, []*authn.CluACL{{Access: apc.AccessNone}}, nil); err != nil {
		t.Fatal(err)
	}
	tassert.Fatal(t, strings.Contains(stdout.String(), "all clusters"), "default-cluster ACL label")
	tassert.Fatal(t, strings.Contains(stdout.String(), "none"), "explicit no-access permission")
}

func TestWhoamiHandlerExpiredToken(t *testing.T) {
	prev := loggedUserToken
	defer func() { loggedUserToken = prev }()

	exp := time.Now().Add(-time.Hour).Unix()
	loggedUserToken = testJWT(fmt.Sprintf(`{"sub":"admin","admin":true,"iss":"http://authn","exp":%d}`, exp))

	app := urfave.NewApp()
	c := urfave.NewContext(app, nil, nil)

	err := whoamiHandler(c)
	if err == nil {
		t.Fatal("expected error for expired token")
	}
	tassert.Fatal(t, strings.Contains(err.Error(), "token expired at"), "expired-token error")
}

func TestTokenExpiredBoundary(t *testing.T) {
	expires := time.Unix(1000, 0)
	tests := []struct {
		name    string
		now     time.Time
		expires time.Time
		expired bool
	}{
		{name: "before", now: expires.Add(-time.Nanosecond), expires: expires},
		{name: "equal", now: expires, expires: expires, expired: true},
		{name: "after", now: expires.Add(time.Nanosecond), expires: expires, expired: true},
		{name: "missing expiration", now: expires, expires: time.Time{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if actual := tokenExpired(test.now, test.expires); actual != test.expired {
				t.Fatalf("expected expired=%t, got %t", test.expired, actual)
			}
		})
	}
}

func TestPrintWhoamiNoStaleWarningWhenFresh(t *testing.T) {
	var stdout, stderr bytes.Buffer
	setupWhoamiOutput(t, &stdout)
	app := urfave.NewApp()
	app.Writer = &stdout
	app.ErrWriter = &stderr
	c := urfave.NewContext(app, nil, nil)

	// Token and server side carry the same effective access (alias "prod" resolves to "cid1").
	claims := &whoamiClaims{
		Subject:     "alice",
		ClusterACLs: []*authn.CluACL{{ID: "cid1", Alias: "prod", Access: apc.AceGET}},
	}
	user := &authn.User{ID: "alice", Roles: []*authn.Role{{
		Name:        "readers",
		ClusterACLs: []*authn.CluACL{{ID: "prod", Access: apc.AceGET}},
	}}}

	if err := printWhoami(c, claims, user); err != nil {
		t.Fatal(err)
	}
	tassert.Fatal(t, stderr.String() == "", "no stale warning expected for a current token")
}

func TestWrapWhoamiNotLoggedInBeforeAuthConfig(t *testing.T) {
	prev := loggedUserToken
	defer func() { loggedUserToken = prev }()
	loggedUserToken = ""

	app := urfave.NewApp()
	c := urfave.NewContext(app, nil, nil)
	err := wrapWhoami(whoamiHandler)(c)
	if err != errWhoamiNotLoggedIn {
		t.Fatalf("expected not-logged-in error, got %v", err)
	}
}

//
// config hdlr --------------------------------------------------------------
//

func TestCfgToSet(t *testing.T) {
	// name is a path; values sharing a section merge
	toUpdate, err := cfgToSet(cos.StrKVs{
		"checksum": `{"type":"md5","validate_warm_get":true}`,
		"net.http": `{"idle_conns":64}`,
		"net.l4":   `{"sndrcv_buf_size":131072}`,
		"space":    `{"highwm":91}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if toUpdate.Cksum == nil || toUpdate.Cksum.Type == nil || *toUpdate.Cksum.Type != "md5" ||
		toUpdate.Cksum.ValidateWarmGet == nil || !*toUpdate.Cksum.ValidateWarmGet {
		t.Fatalf("checksum: %+v", toUpdate.Cksum)
	}
	if toUpdate.Net == nil || toUpdate.Net.HTTP == nil || toUpdate.Net.HTTP.MaxIdleConns == nil ||
		*toUpdate.Net.HTTP.MaxIdleConns != 64 || toUpdate.Net.L4 == nil || toUpdate.Net.L4.SndRcvBufSize == nil {
		t.Fatalf("net: %+v", toUpdate.Net)
	}
	if toUpdate.Space == nil || toUpdate.Space.HighWM == nil || *toUpdate.Space.HighWM != 91 {
		t.Fatalf("space: %+v", toUpdate.Space)
	}
	if toUpdate.Mirror != nil || toUpdate.EC != nil {
		t.Fatalf("unexpected sections: %+v", toUpdate)
	}

	for _, nvs := range []cos.StrKVs{
		{"checksum.type": `{"type":"md5"}`}, // leaf name with a section value
		{"space": `{"highwm":"high"}`},      // type mismatch
		{"space": `{"highwn":91}`},          // unknown field
		{"net.http": `{"idle_conn":64}`},    // unknown nested field
		{"log": `{"modules":"ec"}`},         // CLI pseudo-property is not a JSON field
	} {
		if _, err := cfgToSet(nvs); err == nil {
			t.Fatalf("%v: expected error", nvs)
		}
	}
	if _, err := cfgToSet(cos.StrKVs{"bogus": `{"a":1}`}); err == nil || !strings.Contains(err.Error(), NIY) {
		t.Fatalf("unknown section: err=%v", err)
	}
}

func TestIsCfgSection(t *testing.T) {
	propList := []string{"checksum.type", "net.http.idle_conns", "features"}
	for name, want := range map[string]bool{
		"checksum": true, "net": true, "net.http": true,
		"checksum.type": false, "features": false, "check": false, "net.ht": false,
	} {
		if got := isCfgSection(propList, name); got != want {
			t.Fatalf("%q: got %v, want %v", name, got, want)
		}
	}
}

func TestIsFmtJSON(t *testing.T) {
	for _, test := range []struct {
		nvs        cos.StrKVs
		ans, isErr bool
	}{
		{cos.StrKVs{"log.level": "4"}, false, false},
		{cos.StrKVs{"checksum": `{"type":"md5"}`}, true, false},
		{cos.StrKVs{"checksum": `{"type":"md5"}`, "log.level": "4"}, true, true},
		{cos.StrKVs{"checksum.type": `{"type":`}, false, false}, // not JSON: a plain value
	} {
		_, ans, err := isFmtJSON(test.nvs)
		if ans != test.ans || (err != nil) != test.isErr {
			t.Fatalf("%v: ans=%v err=%v", test.nvs, ans, err)
		}
	}
}

func TestParseJobFilter(t *testing.T) {
	col, regex, err := parseJobFilter(` state = Run=ning\d `)
	if err != nil || col != jobColState || regex.String() != `Run=ning\d` {
		t.Fatalf("col=%q regex=%v err=%v", col, regex, err)
	}
	for _, s := range []string{"STATE", "COLOR=red", "STATE=", "STATE=(", "=x"} {
		if _, _, err := parseJobFilter(s); err == nil {
			t.Fatalf("%q: expected error", s)
		}
	}
}

func TestSetLogModules(t *testing.T) {
	// log.level on the same command line: no API call
	for _, test := range []struct {
		modules, want string
	}{
		{"ec,xs", "4 (modules: ec,xs)"},
		{" ec , xs ", "4 (modules: ec,xs)"},
		{"ec xs", "4 (modules: ec,xs)"},
		{"none", "4"},
		{"", "4"},
	} {
		nvs := cos.StrKVs{confLogModules: test.modules, confLogLevel: "4"}
		if err := setLogModules(nvs, nil); err != nil {
			t.Fatalf("%q: %v", test.modules, err)
		}
		if _, ok := nvs[confLogModules]; ok {
			t.Fatalf("%q: %s not removed", test.modules, confLogModules)
		}
		if got := cos.LogLevel(nvs[confLogLevel]).String(); got != test.want {
			t.Fatalf("%q: got %q, want %q", test.modules, got, test.want)
		}
	}
	for _, nvs := range []cos.StrKVs{
		{confLogModules: "ec,bogus", confLogLevel: "4"},
		{confLogModules: "ec", confLogLevel: "four"},
		{confLogModules: "ec", confLogLevel: "0"},
	} {
		if err := setLogModules(nvs, nil); err == nil {
			t.Fatalf("%v: expected error", nvs)
		}
	}
	// no log.modules: no-op
	nvs := cos.StrKVs{confLogLevel: "3"}
	if err := setLogModules(nvs, nil); err != nil || nvs[confLogLevel] != "3" {
		t.Fatalf("nvs=%v err=%v", nvs, err)
	}
}

//
// get ----------------------------------------------------------------------
//

func TestExtractRejectsUnsafePaths(t *testing.T) {
	for _, tc := range []struct {
		name, entry string
	}{
		{"parent", "../outside"},
		{"embedded parent", "dir/../outside"},
		{"absolute", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			archive := filepath.Join(dir, "archive.tar")
			entry := tc.entry
			if entry == "" {
				entry = filepath.Join(dir, "outside")
			}
			size := writeTestTar(t, archive, entry, "attack")
			_, err := doExtract("archive.tar", archive, size)
			tassert.Fatalf(t, err != nil, "expected extraction of %q to fail", entry)
			tassert.Fatalf(t, !fileExists(filepath.Join(dir, "outside")), "entry escaped destination")
		})
	}
}

func TestExtractRejectsSymlinkEscape(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "archive.tar")
	dstDir, outside := filepath.Join(dir, "archive"), filepath.Join(dir, "outside")
	tassert.CheckFatal(t, os.MkdirAll(dstDir, 0o750))
	tassert.CheckFatal(t, os.MkdirAll(outside, 0o750))
	if err := os.Symlink(outside, filepath.Join(dstDir, "link")); err != nil {
		t.Skipf("cannot create symlink: %v", err)
	}

	size := writeTestTar(t, archive, "link/escaped", "attack")
	_, err := doExtract("archive.tar", archive, size)
	tassert.Fatalf(t, err != nil, "expected symlink escape to fail")
	tassert.Fatalf(t, !fileExists(filepath.Join(outside, "escaped")), "entry escaped through symlink")
}

func TestExtractDoesNotClobber(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "archive.tar")
	existing := filepath.Join(dir, "archive", "existing")
	tassert.CheckFatal(t, os.MkdirAll(filepath.Dir(existing), 0o750))
	tassert.CheckFatal(t, os.WriteFile(existing, []byte("original"), 0o600))

	size := writeTestTar(t, archive, "existing", "replacement")
	_, err := doExtract("archive.tar", archive, size)
	tassert.Fatalf(t, errors.Is(err, os.ErrExist), "expected existing-file error, got %v", err)
	data, err := os.ReadFile(existing)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "original", "existing file was overwritten")
}

func TestExtractNestedFile(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "archive.tar")
	size := writeTestTar(t, archive, "nested/file", "content")
	_, err := doExtract("archive.tar", archive, size)
	tassert.CheckFatal(t, err)
	data, err := os.ReadFile(filepath.Join(dir, "archive", "nested", "file"))
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "content", "unexpected extracted content %q", data)
}

func writeTestTar(t *testing.T, fqn, name, content string) int64 {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	tassert.CheckFatal(t, tw.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: int64(len(content))}))
	_, err := tw.Write([]byte(content))
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, tw.Close())
	tassert.CheckFatal(t, os.WriteFile(fqn, buf.Bytes(), 0o600))
	return int64(buf.Len())
}

func fileExists(fqn string) bool {
	_, err := os.Stat(fqn)
	return err == nil
}

//
// nvpairs ------------------------------------------------------------------
//

func TestParseNVPairs(t *testing.T) {
	for _, args := range [][]string{
		{"key=value"}, {"key", "value"}, {"key=", "value"},
		{"key", "=value"}, {"key", "=", "value"}, {" key = value "},
		{"\u2003key\t=\tvalue\u2003"},
	} {
		pairs, err := parseNVPairs(args, nil)
		want := nvpairList{{Name: "key", Value: "value"}}
		if err != nil || !reflect.DeepEqual(pairs, want) {
			t.Fatalf("%q: pairs=%v err=%v, want %v", args, pairs, err, want)
		}
	}
	for _, test := range []struct {
		args []string
		want nvpairList
	}{
		{[]string{"key="}, nvpairList{{Name: "key"}}},
		{[]string{"key", ""}, nvpairList{{Name: "key"}}},
		{[]string{"key", "="}, nvpairList{{Name: "key"}}},
		{[]string{"key=", "other=value"}, nvpairList{{Name: "key"}, {Name: "other", Value: "value"}}},
		{[]string{"key", "=", "other=value"}, nvpairList{{Name: "key", Value: "other=value"}}},
		{[]string{"key=a=b,c=d"}, nvpairList{{Name: "key", Value: "a=b,c=d"}}},
		{[]string{"key", "a=b,c=d"}, nvpairList{{Name: "key", Value: "a=b,c=d"}}},
		{[]string{"name with spaces", "value with spaces"}, nvpairList{{Name: "name with spaces", Value: "value with spaces"}}},
		{[]string{`name\=with\ spaces=value\=with\ spaces`}, nvpairList{{Name: "name=with spaces", Value: "value=with spaces"}}},
		{[]string{`key=\ value\ `}, nvpairList{{Name: "key", Value: " value "}}},
		{[]string{`key=C:\\path\file`}, nvpairList{{Name: "key", Value: `C:\path\file`}}},
		{[]string{`key=literal\n`}, nvpairList{{Name: "key", Value: `literal\n`}}},
		{[]string{`key=trailing\`}, nvpairList{{Name: "key", Value: `trailing\`}}},
		{[]string{`json={"text":"a=b, c","path":"a\\b","newline":"a\nb"}`},
			nvpairList{{Name: "json", Value: `{"text":"a=b, c","path":"a\\b","newline":"a\nb"}`}}},
		{[]string{"json=", `{"text":"a=b, c","path":"a\\b"}`},
			nvpairList{{Name: "json", Value: `{"text":"a=b, c","path":"a\\b"}`}}},
		{[]string{"key=first", "key=second"}, nvpairList{{Name: "key", Value: "first"}, {Name: "key", Value: "second"}}},
	} {
		pairs, err := parseNVPairs(test.args, nil)
		if err != nil || !reflect.DeepEqual(pairs, test.want) {
			t.Fatalf("%q: pairs=%v err=%v, want %v", test.args, pairs, err, test.want)
		}
	}
}

func TestParseNVPairsErrors(t *testing.T) {
	for _, args := range [][]string{{"key"}, {"=value"}, {"", "value"}, {"key=value", "dangling"}} {
		if _, err := parseNVPairs(args, nil); err == nil {
			t.Fatalf("%q: expected an invalid-pair error", args)
		}
	}
}

func TestSplitNVArgs(t *testing.T) {
	args := splitNVArgs(` checksum.type = md5   extra.custom=two\ words `)
	nvs, err := makeBckPropPairs(args)
	want := cos.StrKVs{"checksum.type": "md5", "extra.custom": "two words"}
	if err != nil || !reflect.DeepEqual(nvs, want) {
		t.Fatalf("pairs=%v err=%v, want %v", nvs, err, want)
	}
}

func TestSplitNVArgsJSON(t *testing.T) {
	for _, value := range []string{
		`{"text":"a b", "nested":[1, {"key":"x=y, } ["}]}`,
		`["a b", {"path":"a\\b", "quote":"\" }"}]`,
	} {
		for _, input := range []string{
			"meta=" + value, "meta " + value, "meta= " + value,
			"meta =" + value, "meta = " + value,
		} {
			pairs, err := parseNVPairs(splitNVArgs(input+" checksum.type=md5"), nil)
			want := nvpairList{{Name: "meta", Value: value}, {Name: "checksum.type", Value: "md5"}}
			if err != nil || !reflect.DeepEqual(pairs, want) {
				t.Fatalf("%q: pairs=%v err=%v, want %v", input, pairs, err, want)
			}
		}
	}
	// brackets in ordinary names and values do not protect whitespace
	input := `t[abc]=3 extra.custom=prefix{ suffix`
	want := []string{"t[abc]=3", "extra.custom=prefix{", "suffix"}
	if args := splitNVArgs(input); !reflect.DeepEqual(args, want) {
		t.Fatalf("%q: args=%v, want %v", input, args, want)
	}
}

func TestBckPropPairsCase(t *testing.T) {
	for _, args := range [][]string{
		{"Access=GET,PUT", "Features=S3-Use-Path-Style", "Backend_Bck=none"},
		{"ACCESS", "GET", "PUT", "FEATURES", "S3-Use-Path-Style", "BACKEND_BCK", "none"},
	} {
		nvs, err := makeBckPropPairs(args)
		want := cos.StrKVs{"access": (apc.AceGET | apc.AcePUT).String(), "features": feat.S3UsePathStyle.String(), "backend_bck": "none"}
		if err != nil || !reflect.DeepEqual(nvs, want) {
			t.Fatalf("%q: pairs=%v err=%v, want %v", args, nvs, err, want)
		}
	}
	for _, args := range [][]string{{"Mirror.Enabled"}, {"Mirror.Enabled", "Mirror.Copies", "2"}} {
		_, err := makeBckPropPairs(args)
		if err == nil || err.Error() != `missing property "mirror.enabled" value` {
			t.Fatalf("%q: err=%v", args, err)
		}
	}
}

func TestNVPairsLists(t *testing.T) {
	for _, args := range [][]string{
		{"log.modules", "ec", "xs", "log.level", "4"},
		{"log.modules=ec", "xs", "log.level=4"},
		{"log.modules=", "ec", "xs", "log.level", "=4"},
		{"log.modules", "=", "ec", "xs", "log.level", "=", "4"},
	} {
		nvs, err := makePairs(args, nil)
		want := cos.StrKVs{"log.modules": "ec,xs", "log.level": "4"}
		if err != nil || !reflect.DeepEqual(nvs, want) {
			t.Fatalf("%q: pairs=%v err=%v, want %v", args, nvs, err, want)
		}
	}
	for _, args := range [][]string{
		{"access", "GET", "PUT", "features", "S3-Use-Path-Style", "checksum.type", "md5"},
		{"access=GET,PUT", "features=S3-Use-Path-Style", "checksum.type=md5"},
		{"access", "=", "GET", "PUT", "features", "=S3-Use-Path-Style", "checksum.type=", "md5"},
		{"access=GET PUT", "features=S3-Use-Path-Style", "checksum.type=md5"}, // members within one argument
	} {
		nvs, err := makeBckPropPairs(args)
		want := cos.StrKVs{"access": (apc.AceGET | apc.AcePUT).String(), "features": feat.S3UsePathStyle.String(), "checksum.type": "md5"}
		if err != nil || !reflect.DeepEqual(nvs, want) {
			t.Fatalf("%q: pairs=%v err=%v, want %v", args, nvs, err, want)
		}
	}
}

// known names prevent misaligned pairs: missing values and invalid list members fail at the offending token
func TestNVPairsKnownNames(t *testing.T) {
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"mirror.enabled", "mirror.copies", "2"}, `missing property "mirror.enabled" value`},
		{[]string{"checksum.type", "mirror.enabled", "true"}, `missing property "checksum.type" value`},
		{[]string{"checksum.type", "mirror.enabled=true"}, `missing property "checksum.type" value`},
		{[]string{"access", "GET", "HEAD", "mirror.copies", "3"}, `invalid access value "HEAD"`},
		{[]string{"features", "S3-Use-Path-Style", "bogus", "checksum.type", "md5"}, `invalid features value "bogus"`},
		{[]string{"=true"}, `missing property name in "=true"`},
		{[]string{"mirror.copies"}, `missing property "mirror.copies" value`},
		{[]string{"unknown.field"}, `invalid property "unknown.field"`},
		{[]string{"unknown.field", "mirror.copies", "2"}, `invalid property "unknown.field"`},
		{[]string{"unknown.field", "blah", "access", "GET", "HEAD"}, `unknown property "unknown.field"`},
		{[]string{"unknown.field=blah", "features", "S3-Use-Path-Style", "bogus"}, `unknown property "unknown.field"`},
		{[]string{"provider=ais", "access", "GET", "HEAD"}, `property "provider" is readonly`},
		{[]string{"provider", "ais", "access", "GET", "HEAD"}, `property "provider" is readonly`},
	} {
		_, err := makeBckPropPairs(test.args)
		if err == nil || err.Error() != test.want {
			t.Fatalf("%q: err=%v, want %q", test.args, err, test.want)
		}
	}

	// pseudo-property and case-insensitive names (see reformatBackendProps, cmn.NewBpropsToSet)
	for _, args := range [][]string{{"backend_bck=s3://abc"}, {"backend_bck", "none"}, {"Mirror.Enabled=true"}} {
		if _, err := makeBckPropPairs(args); err != nil {
			t.Fatalf("%q: %v", args, err)
		}
	}
	if _, err := makeBckPropPairs([]string{"Provider=ais"}); err == nil || err.Error() != `property "provider" is readonly` {
		t.Fatalf("err=%v", err)
	}

	// "name=" does not consume a following known name
	nvs, err := makeBckPropPairs([]string{"extra.aws.endpoint=", "checksum.type", "md5"})
	want := cos.StrKVs{"extra.aws.endpoint": "", "checksum.type": "md5"}
	if err != nil || !reflect.DeepEqual(nvs, want) {
		t.Fatalf("pairs=%v err=%v, want %v", nvs, err, want)
	}
	// valid lists still end at the next known name
	nvs, err = makeBckPropPairs([]string{"access", "GET", "HEAD-OBJECT", "mirror.copies", "3"})
	want = cos.StrKVs{"access": (apc.AceGET | apc.AceObjHEAD).String(), "mirror.copies": "3"}
	if err != nil || !reflect.DeepEqual(nvs, want) {
		t.Fatalf("pairs=%v err=%v, want %v", nvs, err, want)
	}

	// config: same diagnostics given known names; none without
	names := []string{"log.level", "log.modules", "space.highwm"}
	if _, err := makePairs([]string{"log.level", "space.highwm", "98"}, names); err == nil {
		t.Fatal("expected missing-value error")
	}
	if _, err := makePairs([]string{"log.modules", "ec", "bogus", "log.level", "4"}, names); err == nil ||
		err.Error() != `invalid log.modules value "bogus"` {
		t.Fatalf("err=%v", err)
	}
	if nvs, err := makePairs([]string{"log.level", "space.highwm"}, nil); err != nil || nvs["log.level"] != "space.highwm" {
		t.Fatalf("no names: pairs=%v err=%v", nvs, err)
	}
}

//
// show hdlr ----------------------------------------------------------------
//

func TestCreateRemoteBaseParamsTLSVerification(t *testing.T) {
	for _, name := range []string{env.AisClientCert, env.AisClientCertKey, env.AisClientCA, env.AisSkipVerifyCrt} {
		t.Setenv(name, "")
	}

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token := r.Header.Get(apc.HdrAuthorization); token != "" {
			http.Error(w, "health request included authorization", http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	prev := gcfg
	prevToken := loggedUserToken
	t.Cleanup(func() {
		gcfg = prev
		loggedUserToken = prevToken
	})
	gcfg = &config.Config{Timeout: config.TimeoutConfig{HTTPTimeout: time.Second}}
	loggedUserToken = "secret-token"

	bp := createRemoteBaseParams(&meta.RemAis{URL: server.URL})
	if _, _, err := remoteHealthUptime(bp); err == nil {
		t.Fatal("expected the untrusted server certificate to be rejected")
	}

	caPath := filepath.Join(t.TempDir(), "ca.pem")
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(caPath, cert, 0o600); err != nil {
		t.Fatal(err)
	}
	gcfg.Cluster.ClientCA = caPath
	bp = createRemoteBaseParams(&meta.RemAis{URL: server.URL})
	if _, _, err := remoteHealthUptime(bp); err != nil {
		t.Fatal(err)
	}

	gcfg.Cluster.ClientCA = ""
	gcfg.Cluster.SkipVerifyCrt = true
	bp = createRemoteBaseParams(&meta.RemAis{URL: server.URL})
	if _, _, err := remoteHealthUptime(bp); err != nil {
		t.Fatal(err)
	}
}

func TestCreateRemoteBaseParamsMTLS(t *testing.T) {
	for _, name := range []string{env.AisClientCert, env.AisClientCertKey, env.AisClientCA, env.AisSkipVerifyCrt} {
		t.Setenv(name, "")
	}

	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test client CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "test client"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTmpl, caCert, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	clientKeyDER, err := x509.MarshalECPrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	clientCertPath := filepath.Join(dir, "client.pem")
	clientKeyPath := filepath.Join(dir, "client-key.pem")
	if err := os.WriteFile(clientCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clientKeyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: clientKeyDER}), 0o600); err != nil {
		t.Fatal(err)
	}

	clientCAs := x509.NewCertPool()
	clientCAs.AddCert(caCert)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientCAs}
	server.StartTLS()
	defer server.Close()

	serverCAPath := filepath.Join(dir, "server-ca.pem")
	serverCert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(serverCAPath, serverCert, 0o600); err != nil {
		t.Fatal(err)
	}

	prev := gcfg
	t.Cleanup(func() { gcfg = prev })
	gcfg = &config.Config{
		Timeout: config.TimeoutConfig{HTTPTimeout: time.Second},
		Cluster: config.ClusterConfig{ClientCA: serverCAPath},
	}
	bp := createRemoteBaseParams(&meta.RemAis{URL: server.URL})
	if _, _, err := remoteHealthUptime(bp); err == nil {
		t.Fatal("expected mTLS request without a client certificate to fail")
	}

	gcfg.Cluster.Certificate = clientCertPath
	gcfg.Cluster.CertKey = clientKeyPath
	bp = createRemoteBaseParams(&meta.RemAis{URL: server.URL})
	if _, _, err := remoteHealthUptime(bp); err != nil {
		t.Fatal(err)
	}
}

//
// temp ---------------------------------------------------------------------
//

func TestTemporaryOutputsIgnorePredictableSymlinks(t *testing.T) {
	t.Run("upload failures", func(t *testing.T) {
		tmpDir := t.TempDir()
		t.Setenv("TMPDIR", tmpDir)
		oldPath := filepath.Join(tmpDir, fmt.Sprintf(".ais-put-failures.%d.log", os.Getpid()))
		victim := preseedFileSymlink(t, tmpDir, oldPath)

		params := &uparams{
			wop:        &putargs{},
			fobjs:      []fobj{{path: filepath.Join(tmpDir, "missing")}},
			numWorkers: 1,
		}
		if err := params.do(newTempTestContext()); err == nil {
			t.Fatal("expected upload failure")
		}

		assertFileUnchanged(t, victim)
		matches, err := filepath.Glob(filepath.Join(tmpDir, ".ais-put-failures.*.log"))
		if err != nil {
			t.Fatal(err)
		}
		assertSecureTempFile(t, matches, oldPath)
	})

	t.Run("scrub", func(t *testing.T) {
		tmpDir := t.TempDir()
		t.Setenv("TMPDIR", tmpDir)
		const tag = "missing"
		oldPath := filepath.Join(tmpDir, fmt.Sprintf(".ais-scrub-%s.%x.log", tag, os.Getpid()))
		victim := preseedFileSymlink(t, tmpDir, oldPath)

		log := &_log{tag: tag}
		(&scrBp{})._create(log)
		t.Cleanup(func() { log.fh.Close() })

		assertFileUnchanged(t, victim)
		assertSecureTempFile(t, []string{oldPath, log.fn}, oldPath)
	})

	t.Run("archived logs", func(t *testing.T) {
		tmpDir, outside := t.TempDir(), t.TempDir()
		t.Setenv("TMPDIR", tmpDir)
		if err := os.Symlink(outside, filepath.Join(tmpDir, "aislogs")); err != nil {
			t.Skipf("cannot create symlink: %v", err)
		}

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("archive"))
		}))
		defer server.Close()
		prevBP := apiBP
		apiBP.URL, apiBP.Client, apiBP.Token = server.URL, server.Client(), ""
		t.Cleanup(func() { apiBP = prevBP })

		node := &meta.Snode{}
		node.Init("test-target", apc.Target, nil)
		if err := _getAllNodeLogs(newTempTestContext(), node, "", "", node.StringEx()); err != nil {
			t.Fatal(err)
		}

		entries, err := os.ReadDir(outside)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("predictable symlink target contains %d file(s)", len(entries))
		}
		matches, err := filepath.Glob(filepath.Join(tmpDir, "aislogs-*"))
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) != 1 {
			t.Fatalf("expected one private log directory, got %v", matches)
		}
		info, err := os.Lstat(matches[0])
		if err != nil {
			t.Fatal(err)
		}
		if !info.IsDir() || info.Mode().Perm() != 0o700 {
			t.Fatalf("expected private log directory, got mode %v", info.Mode())
		}
		content, err := os.ReadFile(filepath.Join(matches[0], apc.Target+"-"+node.ID()+".tar.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if string(content) != "archive" {
			t.Fatalf("unexpected archived log content %q", content)
		}
	})
}

func TestWriteFailureLogErrors(t *testing.T) {
	for _, paths := range [][]string{{"failed"}, nil} {
		fh, err := os.CreateTemp(t.TempDir(), "failure-log.*")
		if err != nil {
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		failedPaths := make(chan string, len(paths))
		for _, path := range paths {
			failedPaths <- path
		}
		close(failedPaths)
		if err := writeFailureLog(fh, failedPaths); err == nil {
			t.Fatal("expected closed failure log to return an error")
		}
	}
}

func newTempTestContext() *urfave.Context {
	app := urfave.NewApp()
	app.Writer, app.ErrWriter = io.Discard, io.Discard
	return urfave.NewContext(app, flag.NewFlagSet("test", flag.ContinueOnError), nil)
}

func preseedFileSymlink(t *testing.T, dir, link string) string {
	t.Helper()
	victim := filepath.Join(dir, "victim")
	if err := os.WriteFile(victim, []byte("unchanged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(victim, link); err != nil {
		t.Skipf("cannot create symlink: %v", err)
	}
	return victim
}

func assertFileUnchanged(t *testing.T, path string) {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "unchanged" {
		t.Fatalf("predictable symlink overwrote %q", path)
	}
}

func assertSecureTempFile(t *testing.T, paths []string, predictable string) {
	t.Helper()
	for _, path := range paths {
		if path == predictable {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			t.Fatalf("expected private regular file, got %q mode %v", path, info.Mode())
		}
		return
	}
	t.Fatal("secure temporary file was not created")
}

//
// utils --------------------------------------------------------------------
//

func TestParseSourceValidURIs(t *testing.T) {
	parseSourceTests := []struct {
		input    string
		expected dlSource
	}{
		{
			input:    "http://www.googleapis.com/storage/v1/b/bucket?query=key#key",
			expected: dlSource{link: "http://www.googleapis.com/storage/v1/b/bucket?query=key#key"},
		},
		{
			input:    "http://www.googleapis.com/storage/v1/b/bucket?query=key",
			expected: dlSource{link: "http://www.googleapis.com/storage/v1/b/bucket?query=key"},
		},
		{
			input:    "http://www.googleapis.com/storage/v1/b/bucket",
			expected: dlSource{link: "http://www.googleapis.com/storage/v1/b/bucket"},
		},

		{
			input: "gs://bucket/very/long/prefix-",
			expected: dlSource{
				link: "https://storage.googleapis.com/bucket/very/long/prefix-",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.GCP},
					prefix: "very/long/prefix-",
				},
			},
		},
		{
			input: "gcp://bucket",
			expected: dlSource{
				link: "https://storage.googleapis.com/bucket",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.GCP},
					prefix: "",
				},
			},
		},
		{
			input: "gs://bucket/objname.tar",
			expected: dlSource{
				link: "https://storage.googleapis.com/bucket/objname.tar",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.GCP},
					prefix: "objname.tar",
				},
			},
		},
		{
			input: "gs://bucket/subfolder/objname.tar",
			expected: dlSource{
				link: "https://storage.googleapis.com/bucket/subfolder/objname.tar",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.GCP},
					prefix: "subfolder/objname.tar",
				},
			},
		},

		{
			input:    "https://s3.amazonaws.com/bucket",
			expected: dlSource{link: "https://s3.amazonaws.com/bucket"},
		},
		{
			input:    "http://s3.amazonaws.com/bucket/objname.tar",
			expected: dlSource{link: "http://s3.amazonaws.com/bucket/objname.tar"},
		},
		{
			input:    "http://s3.amazonaws.com/bucket/subfolder/objname.tar",
			expected: dlSource{link: "http://s3.amazonaws.com/bucket/subfolder/objname.tar"},
		},

		{
			input:    "s3.amazonaws.com/bucket",
			expected: dlSource{link: "https://s3.amazonaws.com/bucket"},
		},
		{
			input: "s3://bucket/very/long/prefix-",
			expected: dlSource{
				link: "http://s3.amazonaws.com/bucket/very/long/prefix-",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.AWS},
					prefix: "very/long/prefix-",
				},
			},
		},
		{
			input: "aws://bucket",
			expected: dlSource{
				link: "http://s3.amazonaws.com/bucket",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.AWS},
					prefix: "",
				},
			},
		},
		{
			input: "s3://bucket/objname.tar",
			expected: dlSource{
				link: "http://s3.amazonaws.com/bucket/objname.tar",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.AWS},
					prefix: "objname.tar",
				},
			},
		},
		{
			input: "s3://bucket/subfolder/objname.tar",
			expected: dlSource{
				link: "http://s3.amazonaws.com/bucket/subfolder/objname.tar",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.AWS},
					prefix: "subfolder/objname.tar",
				},
			},
		},

		{
			input: "az://bucket",
			expected: dlSource{
				link: "",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.Azure},
					prefix: "",
				},
			},
		},
		{
			input: "azure://bucket/subfolder/objname.tar",
			expected: dlSource{
				link: "",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.Azure},
					prefix: "subfolder/objname.tar",
				},
			},
		},

		{
			input:    "src.com/image001.tar.gz",
			expected: dlSource{link: "https://src.com/image001.tar.gz"},
		},

		{
			input:    "https://www.googleapis.com/storage/v1/b/nvdata-openimages/o/imagenet%2Fimagenet_train-{000000..000002}.tgz?alt=media",
			expected: dlSource{link: "https://www.googleapis.com/storage/v1/b/nvdata-openimages/o/imagenet/imagenet_train-{000000..000002}.tgz?alt=media"},
		},
		{
			input: "gs://bucket/obj{00..10}.tgz",
			expected: dlSource{
				link: "https://storage.googleapis.com/bucket/obj{00..10}.tgz",
				backend: dlSourceBackend{
					bck:    cmn.Bck{Name: "bucket", Provider: apc.GCP},
					prefix: "obj{00..10}.tgz",
				},
			},
		},
		{
			input:    "ais://172.10.10.10/bucket",
			expected: dlSource{link: "http://172.10.10.10:8080/v1/objects/bucket"},
		},
		{
			input:    "ais://172.10.10.10:4444/bucket",
			expected: dlSource{link: "http://172.10.10.10:4444/v1/objects/bucket"},
		},
	}

	for _, test := range parseSourceTests {
		source, err := parseDlSource(nil, test.input)
		if err != nil {
			t.Errorf("unexpected error while parsing source URI %s: %v", test.input, err)
		}

		if !reflect.DeepEqual(source, test.expected) {
			t.Errorf("parseSource(%s) expected: %v, got: %v", test.input, test.expected, source)
		}
	}
}

func TestParseDestValidURIs(t *testing.T) {
	parseDestTests := []struct {
		url     string
		bucket  cmn.Bck
		objName string
	}{
		{"ais://bucket/objname", cmn.Bck{Provider: apc.AIS, Name: "bucket"}, "objname"},
		{"ais://bucket//subfolder/objname.tar", cmn.Bck{Provider: apc.AIS, Name: "bucket"}, "subfolder/objname.tar"},
		{"ais://bucket/subfolder/objname.tar", cmn.Bck{Provider: apc.AIS, Name: "bucket"}, "subfolder/objname.tar"},
		{"ais://bucket", cmn.Bck{Provider: apc.AIS, Name: "bucket"}, ""},
		{"aws://bucket/something/", cmn.Bck{Provider: apc.AWS, Name: "bucket"}, "something"},
		{"az://bucket/something//", cmn.Bck{Provider: apc.Azure, Name: "bucket"}, "something"},
		{"gcp://bucket/one/two/", cmn.Bck{Provider: apc.GCP, Name: "bucket"}, "one/two"},
	}

	for _, test := range parseDestTests {
		bucket, pathSuffix, err := parseBckObjAux(&urfave.Context{}, test.url)
		if err != nil {
			t.Errorf("unexpected error while parsing dest URI %s: %v", test.url, err)
		}

		if bucket != test.bucket {
			t.Errorf("parseSource(%s) expected bucket: %s, got: %s", test.url, test.bucket.String(), bucket.String())
		}
		if pathSuffix != test.objName {
			t.Errorf("parseSource(%s) expected bucket: %s, got: %s", test.url, test.objName, pathSuffix)
		}
	}
}

func TestParseDestInvalidURIs(t *testing.T) {
	parseDestTests := []string{
		"ais://",
		"ais:///",
		"http://",
		"http://bucket",
		"http://bucket/something",
	}

	for _, test := range parseDestTests {
		_, _, err := parseBckObjAux(&urfave.Context{}, test)
		if err == nil {
			t.Errorf("expected error while parsing dest URI %s", test)
		}
	}
}

func TestMakePairs(t *testing.T) {
	makePairsTest := []struct {
		input []string
		nvs   cos.StrKVs
	}{
		{
			[]string{"key1=value1", "key2=value2", "key3=value3"},
			map[string]string{"key1": "value1", "key2": "value2", "key3": "value3"},
		},
		{
			[]string{"key1", "value1", "key2", "value2", "key3", "value3"},
			map[string]string{"key1": "value1", "key2": "value2", "key3": "value3"},
		},
		{
			[]string{"key1=value1", "key2", "value2", "key3=value3"},
			map[string]string{"key1": "value1", "key2": "value2", "key3": "value3"},
		},
		{
			[]string{"key1=value11=value12", "key2", "value21=value22", "key3=value31=value32,value33=value34"},
			map[string]string{"key1": "value11=value12", "key2": "value21=value22", "key3": "value31=value32,value33=value34"},
		},
	}

	for _, test := range makePairsTest {
		nvs, err := makePairs(test.input, nil)
		if err != nil {
			t.Fatalf("unexpected error of make pairs for input %#v: %v", test.input, err)
		}

		if !reflect.DeepEqual(nvs, test.nvs) {
			t.Errorf("makePairs expected output: %#v, got: %#v", test.nvs, nvs)
		}
	}
}

func TestMakePairsErrors(t *testing.T) {
	makePairsTest := []struct {
		input []string
	}{
		{[]string{"key1", "value1", "key2=value2", "key3"}},
	}

	for _, test := range makePairsTest {
		_, err := makePairs(test.input, nil)

		if err == nil {
			t.Fatalf("expected error of make pairs for input %#v, but got none", test.input)
		}
	}
}

func TestParseQueryBckURI(t *testing.T) {
	positiveTests := []struct {
		uri  string
		bck  cmn.QueryBcks
		pref string
	}{
		{uri: "", bck: cmn.QueryBcks{}, pref: ""},
		{uri: "ais://", bck: cmn.QueryBcks{Provider: apc.AIS}, pref: ""},
		{uri: "ais://#ns", bck: cmn.QueryBcks{Provider: apc.AIS, Ns: cmn.Ns{Name: "ns"}}, pref: ""},
		{uri: "ais://@uuid", bck: cmn.QueryBcks{Provider: apc.AIS, Ns: cmn.Ns{UUID: "uuid"}}, pref: ""},
		{uri: "ais://@uuid#ns", bck: cmn.QueryBcks{Provider: apc.AIS, Ns: cmn.Ns{Name: "ns", UUID: "uuid"}}, pref: ""},
		{uri: "ais://bucket", bck: cmn.QueryBcks{Provider: apc.AIS, Name: "bucket"}, pref: ""},
		{uri: "ais://#ns/bucket", bck: cmn.QueryBcks{Provider: apc.AIS, Name: "bucket", Ns: cmn.Ns{Name: "ns"}}, pref: ""},
		{uri: "ais://@uuid#ns/bucket", bck: cmn.QueryBcks{Provider: apc.AIS, Name: "bucket", Ns: cmn.Ns{Name: "ns", UUID: "uuid"}}, pref: ""},
		{uri: "ais://bucket/objname", bck: cmn.QueryBcks{Provider: apc.AIS, Name: "bucket"}, pref: "objname"},
		{uri: "ais://bucket/aaa/bbb/objname", bck: cmn.QueryBcks{Provider: apc.AIS, Name: "bucket"}, pref: "aaa/bbb/objname"},
	}
	for _, test := range positiveTests {
		bck, pref, err := parseQueryBckURI(test.uri)
		tassert.Errorf(t, err == nil, "failed on %s with err: %v", test.uri, err)
		b := cmn.Bck(bck)
		tassert.Errorf(t, test.bck.Equal(&b), "failed on %s buckets are not equal (expected: %q, got: %q)", test.uri, test.bck, bck)
		tassert.Errorf(t, test.pref == pref, "parsed %s to invalid embedded prefix %q (expected %q)", test.uri, pref, test.pref)
	}

	negativeTests := []struct {
		uri string
	}{
		{uri: "bucket"},
		{uri: ":/"},
		{uri: "://"},
		{uri: "aiss://"},
		{uri: "aiss://bucket"},
		{uri: "ais:///objectname"},
		{uri: "ais:///aaa/bbb/objectname"},
		{uri: "http://web.url/dataset"},
		{uri: "https://web.url/dataset"},
		{uri: "ftp://unsupported"},
	}
	for _, test := range negativeTests {
		bck, pref, err := parseQueryBckURI(test.uri)
		tassert.Errorf(t, err != nil, "expected error parsing %q, got: (bck %q, pref %q)", test.uri, bck, pref)
	}
}

func TestParseBckURI(t *testing.T) {
	positiveTests := []struct {
		uri string
		bck cmn.Bck
	}{
		{uri: "ais://bucket", bck: cmn.Bck{Provider: apc.AIS, Name: "bucket"}},
		{uri: "ais://#ns/bucket", bck: cmn.Bck{Provider: apc.AIS, Name: "bucket", Ns: cmn.Ns{Name: "ns"}}},
		{uri: "ais://@uuid#ns/bucket", bck: cmn.Bck{Provider: apc.AIS, Name: "bucket", Ns: cmn.Ns{Name: "ns", UUID: "uuid"}}},
	}
	for _, test := range positiveTests {
		bck, err := parseBckURI(&urfave.Context{}, test.uri, true /*require provider*/)
		tassert.Errorf(t, err == nil, "failed on %s with err: %v", test.uri, err)
		tassert.Errorf(t, test.bck.Equal(&bck), "failed on %s buckets are not equal (expected: %q, got: %q)",
			test.uri, test.bck.String(), bck.String())
	}

	negativeTests := []struct {
		uri string
	}{
		{uri: "bucket"},
		{uri: ""},
		{uri: "://"},
		{uri: "://bucket"},
		{uri: "ais://"},
		{uri: "ais:///"},
		{uri: "aiss://bucket"},
		{uri: "ais://bucket/objname"},
		{uri: "ais://#ns"},
		{uri: "ais://@uuid#ns"},
		{uri: "ais://@uuid"},
		{uri: "ais:///objectname"},
		{uri: "http://web.url/dataset"},
		{uri: "https://web.url/dataset"},
		{uri: "ftp://unsupported"},
	}
	for _, test := range negativeTests {
		bck, err := parseBckURI(&urfave.Context{}, test.uri, true /*require provider*/)
		tassert.Errorf(t, err != nil, "expected error on %s (bck: %q)", test.uri, bck.String())
	}
}

func TestParseBckObjectURI(t *testing.T) {
	positiveTests := []struct {
		uri        string
		optObjName bool

		bck     cmn.Bck
		objName string
	}{
		{
			uri: "ais://bucket", optObjName: true,
			bck: cmn.Bck{Provider: apc.AIS, Name: "bucket"},
		},
		{
			uri: "ais://bucket/object_name", optObjName: true,
			bck:     cmn.Bck{Provider: apc.AIS, Name: "bucket"},
			objName: "object_name",
		},
		{
			uri:     "ais://bucket/object_name",
			bck:     cmn.Bck{Provider: apc.AIS, Name: "bucket"},
			objName: "object_name",
		},
		{
			uri:     "ais://#ns/bucket/a/b/c",
			bck:     cmn.Bck{Provider: apc.AIS, Name: "bucket", Ns: cmn.Ns{Name: "ns"}},
			objName: "a/b/c",
		},
		{
			uri: "ais://#ns/bucket", optObjName: true,
			bck: cmn.Bck{Provider: apc.AIS, Name: "bucket", Ns: cmn.Ns{Name: "ns"}},
		},
		{
			uri:     "ais://@uuid#ns/bucket/object",
			bck:     cmn.Bck{Provider: apc.AIS, Name: "bucket", Ns: cmn.Ns{Name: "ns", UUID: "uuid"}},
			objName: "object",
		},
	}
	for _, test := range positiveTests {
		bck, objName, err := parseBckObjURI(&urfave.Context{}, test.uri, test.optObjName)
		tassert.Errorf(t, err == nil, "failed on %s with err: %v", test.uri, err)
		tassert.Errorf(t, test.bck.Equal(&bck), "failed on %s buckets are not equal (expected: %q, got: %q)",
			test.uri, test.bck.String(), bck.String())
		tassert.Errorf(t, test.objName == objName, "failed on %s object names are not equal (expected: %q, got: %q)", test.uri, test.objName, objName)
	}

	negativeTests := []struct {
		uri        string
		optObjName bool
	}{
		{uri: ""},
		{uri: "bucket"},
		{uri: "bucket", optObjName: true},
		{uri: ":/"},
		{uri: "://"},
		{uri: "://", optObjName: true},
		{uri: "://bucket"},
		{uri: "://bucket", optObjName: true},
		{uri: "ais://"},
		{uri: "ais:///"},
		{uri: "aiss://bucket"},
		{uri: "ais://bucket"},
		{uri: "ais:///objectname"},
		{uri: "ais:///objectname", optObjName: true},
		{uri: "ais://#ns"},
		{uri: "ais://#ns/bucket"},
		{uri: "ais://@uuid"},
		{uri: "ais://@uuid#ns"},
		{uri: "ais://@uuid#ns/bucket"},
		{uri: "http://web.url/dataset/object_name"},
		{uri: "https://web.url/dataset/object_name"},
		{uri: "ftp://unsupported"},
	}
	for _, test := range negativeTests {
		bck, objName, err := parseBckObjURI(&urfave.Context{}, test.uri, test.optObjName)
		tassert.Errorf(t, err != nil, "expected error on %s (bck: %q, obj_name: %q)", test.uri, bck.String(), objName)
	}
}

func TestFlattenJSONNoStructEntries(t *testing.T) {
	// Test ensures struct containers don't show up in config display

	type LogConf struct {
		Level   int    `json:"level"`
		MaxSize string `json:"max_size"`
	}

	type TestConfig struct {
		Log LogConf `json:"log"`
	}

	config := TestConfig{
		Log: LogConf{Level: 5, MaxSize: "4MiB"},
	}

	// Test ais config cluster log.level 5
	result := flattenJSON(config, "log")

	resultMap := make(map[string]string)
	for _, nv := range result {
		resultMap[nv.Name] = nv.Value
	}

	// Should contain leaf fields
	tassert.Fatalf(t, resultMap["log.level"] == "5", "Expected log.level=5, got %q", resultMap["log.level"])
	tassert.Fatalf(t, resultMap["log.max_size"] == "4MiB", "Expected log.max_size=4MiB, got %q", resultMap["log.max_size"])

	// Should NOT contain the struct entry
	if structValue, found := resultMap["log"]; found {
		t.Errorf("REGRESSION: Found unwanted struct entry 'log' with value: %q", structValue)
	}

	// Should have exactly 2 entries
	if len(resultMap) != 2 {
		t.Errorf("Expected exactly 2 entries, got %d: %v", len(resultMap), resultMap)
	}
}

func TestFlattenJSONSectionFiltering(t *testing.T) {
	// Test that section filtering works correctly

	type TestConfig struct {
		Log struct {
			Level int `json:"level"`
		} `json:"log"`
		Mirror struct {
			Enabled bool `json:"enabled"`
		} `json:"mirror"`
	}

	config := TestConfig{}
	config.Log.Level = 3
	config.Mirror.Enabled = true

	// Test log section only
	logResult := flattenJSON(config, "log")
	logMap := make(map[string]string)
	for _, nv := range logResult {
		logMap[nv.Name] = nv.Value
	}

	// Should only have log fields
	tassert.Fatalf(t, logMap["log.level"] == "3", "Expected log.level=3, got %q", logMap["log.level"])
	if _, found := logMap["mirror.enabled"]; found {
		t.Errorf("Found mirror field in log section: %v", logMap)
	}

	// Test entire config
	allResult := flattenJSON(config, "")
	allMap := make(map[string]string)
	for _, nv := range allResult {
		allMap[nv.Name] = nv.Value
	}

	// Should have both sections
	tassert.Fatalf(t, allMap["log.level"] == "3", "Expected log.level=3 in full config")
	tassert.Fatalf(t, allMap["mirror.enabled"] == "true", "Expected mirror.enabled=true in full config")
}

func TestCheckCertExpiration(t *testing.T) {
	fcyan = fmt.Sprint

	node := &meta.Snode{}
	node.Init("test-node", "target", nil)

	app := urfave.NewApp()
	app.ErrWriter = io.Discard
	c := urfave.NewContext(app, nil, nil)

	info := cos.StrKVs{"error": "tls-cert-expired"}
	result := checkCertExpiration(c, info, node)
	tassert.Errorf(t, result == 1, "expected 1 for error case, got %d", result)

	info = cos.StrKVs{"warning": "tls-cert-will-soon-expire"}
	result = checkCertExpiration(c, info, node)
	tassert.Errorf(t, result == 0, "expected 0 for warning case, got %d", result)

	info = cos.StrKVs{}
	result = checkCertExpiration(c, info, node)
	tassert.Errorf(t, result == 0, "expected 0 for no issues case, got %d", result)
}

func TestBpropsFilterExtraOCI(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	tassert.CheckFatal(t, fs.Parse([]string{apc.OCIScheme}))

	app := urfave.NewApp()
	app.ErrWriter = io.Discard
	c := urfave.NewContext(app, fs, nil)

	tassert.Fatalf(t, bpropsFilterExtra(c, "extra.oci.region"), "expected OCI extra props to be included")
	tassert.Fatalf(t, !bpropsFilterExtra(c, "extra.aws.profile"), "expected non-OCI extra props to be excluded")
}

// redirect and retry both reopen the original reader: must not report the same bytes twice
func TestProgressReopen(t *testing.T) {
	const size = 64 * cos.KiB
	path := filepath.Join(t.TempDir(), "src")
	if err := os.WriteFile(path, make([]byte, size), cos.PermRWR); err != nil {
		t.Fatal(err)
	}
	fh, err := cos.NewFileHandle(path)
	if err != nil {
		t.Fatal(err)
	}
	var (
		reported int64
		orig     = newRocCb(fh, func(n int, _ error) { reported += int64(n) })
	)
	defer orig.Close()
	for _, n := range []int64{size / 2, size} { // interrupted, retried
		r, err := orig.Open()
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.CopyN(io.Discard, r, n)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if reported != n {
			t.Fatalf("reported %d, expected %d", reported, n)
		}
	}
}

func TestMaybeEncoded(t *testing.T) {
	tests := []struct {
		name    string
		decoded string
		ok      bool
	}{
		{"a%2Fb", "a/b", true},
		{"a%2fb+c", "a/b+c", true},
		{"p%252Fq", "p%2Fq", true},
		{"hi%5ahs", "hiZhs", true},
		// must be raw
		{"plain/name", "", false},
		{"a+b", "", false},
		{"a b", "", false},
		{"hi#5ahs", "", false},
		{"x?y", "", false},
		{"100%", "", false},
		{"100%zz", "", false},
		{"100%zz%20", "", false},
		{"a%2Fb#c", "", false},
		{"a%2Fb c", "", false},
	}
	for _, test := range tests {
		decoded, ok := maybeEncoded(test.name)
		if decoded != test.decoded || ok != test.ok {
			t.Errorf("%q: expected (%q, %t), got (%q, %t)", test.name, test.decoded, test.ok, decoded, ok)
		}
	}
}

func TestRemovedFlag(t *testing.T) {
	for _, test := range []struct {
		args string
		fail bool
	}{
		{"get ais://b/o --encode-objname", true},
		{"get --encode-objname ais://b/o", true},
		{"put f ais://b/o --encode-objname=true -y", true},
		{"get ais://b/o --literal-objname", false},
		{"get ais://b/encode-objname /tmp/encode-objname", false},
		{"rmo -- --encode-objname", false},
	} {
		err := errRemovedFlag(strings.Fields(test.args))
		if (err != nil) != test.fail {
			t.Errorf("%q: expected failure=%t, got %v", test.args, test.fail, err)
		}
	}
}
