// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"bytes"
	"fmt"
	iofs "io/fs"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/xact"
)

// TODO: stress notFshare

const subdir = "subdir" // to promote recursively

type prmTests struct {
	num          int
	singleTarget bool
	recurs       bool
	deleteSrc    bool
	overwriteDst bool
	notFshare    bool
}

// flow: TestPromote (tests) => runProvider x (provider tests) => test.do(bck)
func TestPromote(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 1})

	const many = 1000
	tests := []prmTests{
		// short and long
		{num: many, singleTarget: false, recurs: false, deleteSrc: false, overwriteDst: false, notFshare: false},
		{num: many, singleTarget: false, recurs: true, deleteSrc: true, overwriteDst: false, notFshare: false},
		{num: 10, singleTarget: false, recurs: false, deleteSrc: true, overwriteDst: true, notFshare: false},
		// long
		{num: many, singleTarget: true, recurs: false, deleteSrc: false, overwriteDst: false, notFshare: false},
		{num: many, singleTarget: true, recurs: true, deleteSrc: false, overwriteDst: true, notFshare: false},
		{num: 10, singleTarget: true, recurs: false, deleteSrc: false, overwriteDst: false, notFshare: false},
		{num: 10, singleTarget: false, recurs: true, deleteSrc: false, overwriteDst: false, notFshare: false},
		{num: many, singleTarget: false, recurs: true, deleteSrc: true, overwriteDst: false, notFshare: true},
		{num: many, singleTarget: true, recurs: true, deleteSrc: false, overwriteDst: true, notFshare: true},
		{num: 10, singleTarget: false, recurs: true, deleteSrc: false, overwriteDst: false, notFshare: true},
	}
	// see also "filtering" below
	if testing.Short() {
		tests = tests[0:3]
	}
	for _, test := range tests {
		var name string
		if test.num < 32 {
			name += "/few-files"
		}
		if test.singleTarget {
			name += "/single-target"
		}
		if test.recurs {
			name += "/recurs"
		} else {
			name += "/non-recurs"
		}
		if test.deleteSrc {
			name += "/delete-src"
		} else {
			name += "/keep-src"
		}
		if test.overwriteDst {
			name += "/overwrite-dst"
		} else {
			name += "/skip-existing-dst"
		}
		if test.notFshare {
			name += "/execute-autonomously"
		} else {
			name += "/collaborate-on-fshare"
		}
		name = name[1:]
		t.Run(name, func(t *testing.T) { runProviderTests(t, test.do) })
	}
}

func TestPromoteObjectChunks(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2, RequiredDeployment: tools.ClusterTypeLocal})
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	smap := tools.GetClusterMap(t, proxyURL)
	smap.InitDigests()
	for _, test := range []struct {
		name    string
		size    int
		limit   cos.SizeIEC
		chunked bool
	}{
		{name: "disabled", size: chunkPolicyLimit + 1},
		{name: "below-limit", size: chunkPolicyLimit - 1, limit: chunkPolicyLimit},
		{name: "at-limit", size: chunkPolicyLimit, limit: chunkPolicyLimit, chunked: true},
		{name: "above-limit", size: chunkPolicyLimit + 1, limit: chunkPolicyLimit, chunked: true},
	} {
		for _, local := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/local=%t", test.name, local), func(t *testing.T) {
				bck := cmn.Bck{Name: "promote-chunks-" + cos.GenUUID(), Provider: apc.AIS}
				tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
					Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh)},
					Chunks: &cmn.ChunksConfToSet{
						ObjSizeLimit: apc.Ptr(test.limit), ChunkSize: apc.Ptr(cos.SizeIEC(chunkPolicySize)),
					},
				}, true /*cleanup*/)
				const objName = "promoted"
				target, err := smap.HrwObjName2T(meta.CloneBck(&bck), objName)
				tassert.CheckFatal(t, err)
				if !local {
					for _, tsi := range smap.Tmap {
						if tsi.ID() != target.ID() && !tsi.InMaintOrDecomm() {
							target = tsi
							break
						}
					}
				}
				data := bytes.Repeat([]byte("promoted"), test.size/8+1)[:test.size]
				src := filepath.Join(promoteTestDir(t), objName)
				tassert.CheckFatal(t, os.WriteFile(src, data, cos.PermRWR))
				_, err = api.Promote(bp, bck, &apc.PromoteArgs{
					DaemonID: target.ID(), SrcFQN: src, ObjName: objName, DeleteSrc: true,
				})
				tassert.CheckFatal(t, err)
				var actual bytes.Buffer
				_, err = api.GetObject(bp, bck, objName, &api.GetArgs{Writer: &actual})
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, bytes.Equal(data, actual.Bytes()), "promoted content differs: got %d bytes, expected %d", actual.Len(), len(data))
				op, err := api.HeadObjectV2(bp, bck, objName, apc.GetPropsChecksum, api.HeadArgs{})
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, op.Cksum.Equal(cos.NewCksum(cos.ChecksumOneXxh, cos.ChecksumB2S(data, cos.ChecksumOneXxh))),
					"promoted object checksum differs: %v", op.Cksum)
				if test.chunked {
					checkObjectChunked(t, bp, bck, objName, chunkPolicySize)
				} else {
					checkObjectMonolithic(t, bp, bck, objName)
				}
			})
		}
	}
}

func TestPromoteRejectsConflictingSource(t *testing.T) {
	var (
		proxyURL = tools.RandomProxyURL(t)
		bp       = tools.BaseAPIParams(proxyURL)
		bck      = cmn.Bck{Name: "promote-conflict-" + cos.GenUUID(), Provider: apc.AIS}
		inside   = filepath.Join(apc.PromoteRoot, "inside")
		outside  = filepath.Join(t.TempDir(), "outside")
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	tests := []struct {
		name string
		src  string
	}{
		{name: inside, src: outside},
		{name: outside, src: inside},
	}
	for _, test := range tests {
		msg := &apc.ActMsg{
			Action: apc.ActPromote,
			Name:   test.name,
			Value:  &apc.PromoteArgs{SrcFQN: test.src},
		}
		err := rawPromote(bp, bck, msg)
		expectStatus(t, err, http.StatusBadRequest)
	}
}

func rawPromote(bp api.BaseParams, bck cmn.Bck, msg *apc.ActMsg) error {
	q := url.Values{}
	bck.SetQuery(q)
	bp.Method = http.MethodPost
	req := api.AllocRp()
	req.BaseParams = bp
	req.Path = apc.URLPathObjects.Join(bck.Name)
	req.Query = q
	req.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
	req.Body = cos.MustMarshal(msg)
	err := req.DoRequest()
	api.FreeRp(req)
	return err
}

// generate ngen files in tempdir and tempdir/subdir, respectively
var genfiles = `for f in {%d..%d}; do b=$RANDOM;
for i in {1..3}; do echo $b; done > %s/$f.test;
for i in {1..5}; do echo $b --- $b; done > %s/%s/$f.test.test;
done`

func (test *prmTests) generate(t *testing.T, from, to int, tempdir, subdir string) {
	tlog.Logfln("Generating %d (%d + %d) files...", test.num*2, test.num, test.num)
	cmd := fmt.Sprintf(genfiles, from, to, tempdir, tempdir, subdir)
	_, err := exec.Command("bash", "-c", cmd).CombinedOutput()
	tassert.CheckFatal(t, err)
}

func (test *prmTests) do(t *testing.T, bck *meta.Bck) {
	if bck.IsCloud() {
		// NOTE: filtering out some test permutations to save time
		if testing.Short() {
			fmt := "%s is cloud bucket"
			tools.ShortSkipf(t, fmt, bck)
		}
		if strings.Contains(t.Name(), "few-files") ||
			strings.Contains(t.Name(), "single-target") ||
			strings.Contains(t.Name(), "recurs") {
			t.Skipf("skipping %s for Cloud bucket", t.Name())
		}

		// also, reducing the number of files to promote
		test.num = min(test.num, 50)
	}

	var (
		m          = ioContext{t: t, bck: bck.Clone()}
		from       = 10000
		to         = from + test.num - 1
		baseParams = tools.BaseAPIParams()
	)
	m.saveCluState(m.proxyURL)

	tempdir := promoteTestDir(t)
	subdirFQN := filepath.Join(tempdir, subdir)
	err := cos.CreateDir(subdirFQN)
	tassert.CheckFatal(t, err)

	if m.bck.IsRemote() {
		m.del()
	}
	t.Cleanup(func() {
		if m.bck.IsRemote() {
			m.del()
		}
	})
	test.generate(t, from, to, tempdir, subdir)

	// prepare request
	args := apc.PromoteArgs{
		SrcFQN:         tempdir,
		Recursive:      test.recurs,
		OverwriteDst:   test.overwriteDst,
		DeleteSrc:      test.deleteSrc,
		SrcIsNotFshare: test.notFshare,
	}
	var target *meta.Snode
	if test.singleTarget {
		target, _ = m.smap.GetRandTarget()
		tlog.Logfln("Promoting via %s", target.StringEx())
		args.DaemonID = target.ID()
	}

	// (I) do
	xid, err := api.Promote(baseParams, m.bck, &args)
	tassert.CheckFatal(t, err)

	// wait for the operation to finish and collect stats
	locObjs, outObjs, inObjs := test.wait(t, xid, tempdir, target, &m)

	// list
	tlog.Logln("Listing and counting...")
	list, err := api.ListObjects(baseParams, m.bck, nil, api.ListArgs{})
	tassert.CheckFatal(t, err)

	//
	// run checks
	//
	cnt, cntsub := countFiles(t, tempdir)
	if !test.deleteSrc {
		tassert.Errorf(t, cnt == test.num && cntsub == test.num,
			"delete-src == false: expected cnt (%d) == cntsub (%d) == num (%d) generated",
			cnt, cntsub, test.num)
	}

	// num promoted
	expNum, s := test.num, ""
	if test.recurs {
		expNum = test.num * 2
		s = " recursively"
	}
	tassert.Fatalf(t, len(list.Entries) == expNum, "expected to%s promote %d files, got %d", s, expNum, len(list.Entries))

	// delete source
	if test.deleteSrc {
		if test.recurs {
			tassert.Errorf(t, cnt == 0 && cntsub == 0,
				"delete-src == true, recursive: expected cnt (%d) == cntsub (%d) == 0",
				cnt, cntsub)
		} else {
			tassert.Errorf(t, cnt == 0 && cntsub == test.num,
				"delete-src == true, non-recursive: expected cnt (%d) == 0 and cntsub (%d) == (%d)",
				cnt, cntsub, test.num)
		}
	}
	// vs xaction stats
	if xid != "" {
		if test.singleTarget {
			tassert.Errorf(t, locObjs == int64(expNum),
				"single-target promote: expected promoted-objs-num==%d, got %d", expNum, locObjs)
		} else if !test.notFshare {
			tassert.Errorf(t, int(locObjs) == expNum && int(inObjs) == 0 && int(outObjs) == 0,
				"file share: expected each target to handle the entire content locally, got (loc, out, in) = (%d, %d, %d)",
				locObjs, outObjs, inObjs)
		}
	}

	// (II) do more when _not_ overwriting destination, namely:
	// delete a few promoted objects, and then immediately
	// promote them again from the original (non-deleted) source
	if test.overwriteDst || test.deleteSrc {
		return
	}
	tlog.Logln("Running test case _not_ to overwrite destination...")
	l := len(list.Entries)
	numDel := max(l/100, 2)
	idx := rand.IntN(l)
	if idx+numDel >= l {
		if numDel >= l {
			idx, numDel = 0, l
		} else {
			idx = l - numDel
		}
	}
	tlog.Logfln("Deleting %d random objects", numDel)
	for i := range numDel {
		name := list.Entries[idx+i].Name
		err := api.DeleteObject(baseParams, m.bck, name)
		tassert.CheckFatal(t, err)
	}

	// do
	xid, err = api.Promote(baseParams, m.bck, &args)
	tassert.CheckFatal(t, err)

	locObjs, outObjs, inObjs = test.wait(t, xid, tempdir, target, &m)

	// list
	tlog.Logln("Listing and counting the 2nd time...")
	list, err = api.ListObjects(baseParams, m.bck, nil, api.ListArgs{})
	tassert.CheckFatal(t, err)

	// num promoted
	tassert.Errorf(t, len(list.Entries) == expNum, "expected to%s promote %d, got %d", s, test.num*2, len(list.Entries))

	// xaction stats versus `numDel` - but note:
	// other than the selected few objects that were deleted prior to promoting the 2nd time
	// all the rest already exist and are not expected to "show up" in the stats
	if xid != "" {
		if test.singleTarget {
			tassert.Errorf(t, locObjs == int64(numDel),
				"single-target promote: expected to \"undelete\" %d objects, got %d", expNum, locObjs)
		} else if !test.notFshare {
			tassert.Errorf(t, int(locObjs) == numDel && int(inObjs) == 0 && int(outObjs) == 0,
				"file share: expected each target to handle the entire content locally, got numDel = %d, (loc, out, in) = (%d, %d, %d)",
				numDel, locObjs, outObjs, inObjs)
		}
		//  (loc, out, in) = (10000, 0, 0)
	}
}

// wait for an xaction (if there's one) and then query all targets for stats
func (test *prmTests) wait(t *testing.T, xid, tempdir string, target *meta.Snode, m *ioContext) (locObjs, outObjs, inObjs int64) {
	time.Sleep(4 * time.Second)
	xargs := xact.ArgsMsg{Kind: apc.ActPromote, Timeout: tools.RebalanceTimeout}
	xname := fmt.Sprintf("%q", apc.ActPromote)
	if xid != "" {
		xargs.ID = xid
		xname = fmt.Sprintf("x-%s[%s]", apc.ActPromote, xid)
		tassert.Errorf(t, cos.IsValidUUID(xid), "expecting valid x-UUID %q", xid)
	}

	// wait "cases" 1. through 3.
	switch {
	case xid != "" && !test.singleTarget: // 1. cluster-wide xaction
		tlog.Logfln("Waiting for global %s(%s=>%s)", xname, tempdir, m.bck.String())
		notifStatus, err := api.WaitForXactionIC(baseParams, &xargs)
		tassert.CheckFatal(t, err)
		if notifStatus != nil && (notifStatus.AbortedX || notifStatus.ErrMsg != "") {
			tlog.Logfln("Warning: notif-status: %+v", notifStatus)
		}
	case xid != "" && test.singleTarget: // 2. single-target xaction
		xargs.DaemonID = target.ID()
		tlog.Logfln("Waiting for %s(%s=>%s) at %s", xname, tempdir, m.bck.String(), target.StringEx())
		_, err := api.WaitForSnaps(baseParams, &xargs, xargs.NotRunning())
		tassert.CheckFatal(t, err)
	default: // 3. synchronous execution
		tlog.Logfln("Promoting without xaction (%s=>%s)", tempdir, m.bck.String())
	}

	// collect stats
	xs, err := api.QueryXactionSnaps(baseParams, &xargs)
	tassert.CheckFatal(t, err)
	if xid != "" {
		locObjs, outObjs, inObjs = xs.ObjCounts(xid)
		tlog.Logfln("%s[%s]: (loc, out, in) = (%d, %d, %d)", xname, xid, locObjs, outObjs, inObjs)
		return
	}
	uuids := xs.GetUUIDs()
	for _, xid := range uuids {
		locObjs, outObjs, inObjs = xs.ObjCounts(xid)
		tlog.Logfln("%s[%s]: (loc, out, in) = (%d, %d, %d)", xname, xid, locObjs, outObjs, inObjs)
	}
	return 0, 0, 0
}

func countFiles(t *testing.T, dir string) (n, nsubdir int) {
	f := func(path string, de iofs.DirEntry, err error) error {
		if err == nil && de.Type().IsRegular() {
			if filepath.Dir(path) == dir {
				n++
			} else {
				nsubdir++
			}
		}
		return nil
	}
	err := filepath.WalkDir(dir, f)
	tassert.CheckFatal(t, err)
	return
}

func TestPromoteSymlinkEscape(t *testing.T) {
	dir, outside := promoteTestDir(t), t.TempDir()
	canary := filepath.Join(outside, "canary")
	data := []byte("outside promote root")
	tassert.CheckFatal(t, os.WriteFile(canary, data, cos.PermRWR))
	tassert.CheckFatal(t, os.WriteFile(filepath.Join(dir, "file"), []byte("staged data"), cos.PermRWR))
	tassert.CheckFatal(t, os.Symlink("file", filepath.Join(dir, "inside-link")))
	tassert.CheckFatal(t, os.Symlink(outside, filepath.Join(dir, "escape")))
	tassert.CheckFatal(t, os.Symlink(canary, filepath.Join(dir, "escape-file")))
	rel, err := filepath.Rel(dir, outside)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, os.Symlink(rel, filepath.Join(dir, "relative-escape")))
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	bck := cmn.Bck{Name: "promote-escape-" + cos.GenUUID(), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	for _, src := range []string{"escape/canary", "escape-file", "relative-escape/canary", "escape", "inside-link"} {
		for _, deleteSrc := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/delete=%t", src, deleteSrc), func(t *testing.T) {
				_, err := api.Promote(bp, bck, &apc.PromoteArgs{
					SrcFQN: filepath.Join(dir, src), ObjName: "stolen", Recursive: true, DeleteSrc: deleteSrc,
				})
				expectStatus(t, err, http.StatusBadRequest)
				got, err := os.ReadFile(canary)
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, bytes.Equal(got, data), "outside source changed: %q", got)
			})
		}
	}
	list, err := api.ListObjects(bp, bck, nil, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(list.Entries) == 0, "created %d objects from escaping sources", len(list.Entries))
}
