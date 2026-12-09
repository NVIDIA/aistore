// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	aiss3 "github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/xact"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

//
// create inventory
//

const nbiCreateTimeout = 30 * time.Second

func TestNbiRequestedProps(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
	var (
		bp = tools.BaseAPIParams()
		m  = ioContext{
			t: t, num: 40, fileSize: 128,
			bck: cmn.Bck{Name: "nbi-props-" + cos.GenTie(), Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID}},
		}
		allProps = apc.JoinProps(apc.GetPropsAll...)
		invName  = "props-" + cos.GenTie()
		args     = api.ListArgs{Header: http.Header{apc.HdrInvName: []string{invName}}}
	)
	tools.CreateBucket(t, bp.URL, m.bck, nil, true /*cleanup*/)
	m.init(true /*cleanup*/)
	m.puts()
	xid, err := api.CreateNBI(bp, m.bck, &apc.CreateNBIMsg{
		Name: invName, NamesPerChunk: 3, LsoMsg: apc.LsoMsg{Props: allProps},
	})
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { tassert.CheckError(t, api.DestroyNBI(bp, m.bck, invName)) })
	tassert.CheckFatal(t, api.WaitForXaction(bp, &xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}))
	full, err := api.ListObjects(bp, m.bck, &apc.LsoMsg{Props: allProps, Flags: apc.LsNBI}, args)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(full.Entries) == m.num, "expected %d entries, got %d", m.num, len(full.Entries))
	for _, en := range full.Entries {
		tassert.Fatalf(t, en.IsPresent(), "expected inventory to record %q as present", en.Name)
		tassert.Fatalf(t, en.Size != 0 && en.Atime != "" && en.Location != "" && en.Copies != 0 && en.Checksum != "",
			"inventory must contain properties to exercise filtering: %+v", en)
	}

	for _, tc := range []struct {
		name, props string
		pageSize    int64
	}{
		{name: "default", pageSize: 7},
		{name: "name", props: apc.GetPropsName, pageSize: 7},
		{name: "name-size", props: apc.GetPropsNameSize, pageSize: 7},
		{name: "atime-location", props: apc.JoinProps(apc.GetPropsAtime, apc.GetPropsLocation), pageSize: 7},
		{name: "checksum-version-copies-custom", props: apc.JoinProps(apc.GetPropsChecksum, apc.GetPropsVersion, apc.GetPropsCopies, apc.GetPropsCustom), pageSize: 7},
		{name: "all-after-subsets", props: allProps, pageSize: 7},
		{name: "automatic-name-size", props: apc.GetPropsNameSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := &apc.LsoMsg{Props: tc.props, PageSize: tc.pageSize, Flags: apc.LsNBI}
			want := msg.Clone()
			want.NormalizeNameSizeDflt()
			seen := 0
			for {
				request := msg.Clone()
				page, err := api.ListObjectsPage(bp, m.bck, msg, args)
				tassert.CheckFatal(t, err)
				request.UUID = page.UUID
				replay, err := api.ListObjectsPage(bp, m.bck, request, args)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, len(replay.Entries) == len(page.Entries) && replay.ContinuationToken == page.ContinuationToken, "replay differs")
				for i, en := range page.Entries {
					tassert.Fatalf(t, seen < len(full.Entries), "unexpected extra entry %q", en.Name)
					ref := full.Entries[seen]
					tassert.Errorf(t, en.Name == ref.Name && en.Flags == ref.Flags, "name or flags changed: %+v vs %+v", en, ref)
					tassert.Errorf(t, *replay.Entries[i] == *en, "replayed entry differs: %+v vs %+v", replay.Entries[i], en)
					for _, field := range []struct {
						prop                string
						got, recorded, zero any
					}{
						{apc.GetPropsSize, en.Size, ref.Size, int64(0)},
						{apc.GetPropsChecksum, en.Checksum, ref.Checksum, ""},
						{apc.GetPropsAtime, en.Atime, ref.Atime, ""},
						{apc.GetPropsVersion, en.Version, ref.Version, ""},
						{apc.GetPropsLocation, en.Location, ref.Location, ""},
						{apc.GetPropsCustom, en.Custom, ref.Custom, ""},
						{apc.GetPropsCopies, en.Copies, ref.Copies, int16(0)},
					} {
						expected := field.zero
						if want.WantProp(field.prop) {
							expected = field.recorded
						}
						tassert.Errorf(t, field.got == expected, "%s: %s: got %v, expected %v", en.Name, field.prop, field.got, expected)
					}
					seen++
				}
				if page.ContinuationToken == "" {
					break
				}
			}
			tassert.Errorf(t, seen == m.num, "expected %d entries, got %d", m.num, seen)
		})
	}
}

func TestCreateNbiSimple(t *testing.T) {
	var (
		m = &ioContext{
			t:      t,
			num:    20, // given PageSize (below)
			bck:    cliBck,
			prefix: t.Name(),
		}
		bp = tools.BaseAPIParams()
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck})

	_nbiIniCln(t, m.bck)
	m.init(true /*cleanup*/)
	m.remotePuts(true /*evict*/)

	msg := &apc.CreateNBIMsg{
		LsoMsg: apc.LsoMsg{
			Prefix:   m.prefix,
			Props:    apc.GetPropsName,
			PageSize: 3, // forces multiple pages
		},
	}

	xid, err := api.CreateNBI(bp, m.bck, msg)
	tassert.CheckFatal(t, err)
	tlog.Logfln("%s[%s] started", apc.ActCreateNBI, xid)

	args := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
	err = api.WaitForXaction(bp, &args)
	tassert.CheckFatal(t, err)

	// A snapshot listing cannot also request a live cache view.
	lsmsg := &apc.LsoMsg{Prefix: m.prefix, Flags: apc.LsCached | apc.LsNBI}
	_, err = api.ListObjectsPage(bp, m.bck, lsmsg, api.ListArgs{})
	herr := cmn.AsErrHTTP(err)
	tassert.Fatalf(t, herr != nil && herr.Status == http.StatusBadRequest,
		"LsCached with LsNBI must be rejected, got: %v", err)

	t.Run("rm-missing", func(t *testing.T) {
		invName := "inv-missing-" + cos.GenTie()
		err := api.DestroyNBI(bp, m.bck, invName)
		tassert.Fatalf(t, cmn.IsStatusNotFound(err), "rm of missing inventory %q: expecting 'not found', got: %v", invName, err)
	})

	t.Run("rm-partial", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal, MinTargets: 2})
		var (
			r       = &_nbiReplace{m: m, bp: bp}
			invName = "inv-partial-" + cos.GenTie()
			sysBck  = meta.SysBckNBI().Bucket()
			objName = r.sysObjName(t, invName)
		)
		r.create(t, invName)
		smap := tools.GetClusterMap(t, bp.URL)
		for _, tsi := range smap.Tmap {
			if smap.InMaintOrDecomm(tsi.ID()) {
				continue
			}
			tassert.CheckFatal(t, os.Remove(fntlTargetFQN(t, bp, tsi, *sysBck, objName)))
			break
		}
		tassert.CheckFatal(t, api.DestroyNBI(bp, m.bck, invName))
		err := api.DestroyNBI(bp, m.bck, invName)
		tassert.Fatalf(t, cmn.IsStatusNotFound(err), "second rm of inventory %q: expecting 'not found', got: %v", invName, err)
	})
}

func TestCreateNbiAbort(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal, MinTargets: 2})
	var (
		bp     = tools.BaseAPIParams()
		nat    = tools.GetClusterMap(t, tools.GetPrimaryURL()).CountActiveTs()
		remote = attachLsoCtxRemote(t, bp, nat)
	)

	t.Run("inflight", func(t *testing.T) {
		b := remote.addBck(t, bp, "block-nbi", lsoCtxBlock)
		xid, err := api.CreateNBI(bp, b.bck, &apc.CreateNBIMsg{})
		tassert.CheckFatal(t, err)
		waitLsoCtxCount(t, &b.calls, nat)
		tassert.CheckFatal(t, api.AbortXaction(bp, &xact.ArgsMsg{ID: xid}))
		assertLsoCtxStable(t, &b.calls, nat, 200*time.Millisecond)
		waitLsoCtxCount(t, &b.canceled, nat)
		waitLsoCtxAborted(t, bp, xid, apc.ActCreateNBI, nat)
	})

	t.Run("rm-inflight", func(t *testing.T) {
		b := remote.addBck(t, bp, "block-rm", lsoCtxBlock)
		invName := "inv-busy-" + cos.GenTie()
		xid, err := api.CreateNBI(bp, b.bck, &apc.CreateNBIMsg{Name: invName})
		tassert.CheckFatal(t, err)
		waitLsoCtxCount(t, &b.calls, nat)

		herr := cmn.AsErrHTTP(api.DestroyNBI(bp, b.bck, invName))
		tassert.Fatalf(t, herr != nil && herr.Status == http.StatusConflict,
			"rm of inventory %q while creating it: expecting 409, got: %v", invName, herr)

		tassert.CheckFatal(t, api.AbortXaction(bp, &xact.ArgsMsg{ID: xid}))
		waitLsoCtxAborted(t, bp, xid, apc.ActCreateNBI, nat)
		if err := api.DestroyNBI(bp, b.bck, invName); !cmn.IsStatusNotFound(err) {
			tassert.CheckFatal(t, err)
		}
	})

	t.Run("cleanup", func(t *testing.T) {
		numAborts := 5
		if !testing.Short() {
			numAborts = 50
		}
		initMountpaths(t, tools.GetPrimaryURL())
		b := remote.addBck(t, bp, "endless", lsoCtxEndless)
		for i := range numAborts {
			xid, err := api.CreateNBI(bp, b.bck, &apc.CreateNBIMsg{
				LsoMsg:        apc.LsoMsg{PageSize: 512},
				NamesPerChunk: 1024,
			})
			tassert.CheckFatal(t, err)

			err = tools.WaitForCondition(func() bool { return len(nbiFiles(t, b.bck, fs.ChunkCT)) > 0 },
				tools.WaitRetryOpts{MaxRetries: 200, Interval: 50 * time.Millisecond})
			tassert.Fatalf(t, err == nil, "%s[%s]: no chunks after 10s: %v", apc.ActCreateNBI, xid, err)

			time.Sleep(time.Duration(rand.IntN(300)) * time.Millisecond)
			tassert.CheckFatal(t, api.AbortXaction(bp, &xact.ArgsMsg{ID: xid}))
			waitLsoCtxAborted(t, bp, xid, apc.ActCreateNBI, nat)

			if files := nbiFiles(t, b.bck, fs.ObjCT, fs.ChunkCT, fs.ChunkMetaCT, fs.WorkCT); len(files) > 0 {
				tassert.Fatalf(t, false, "abort %d of %d (%s[%s]): %d leftover file(s), e.g. %s",
					i+1, numAborts, apc.ActCreateNBI, xid, len(files), files[0])
			}
			infos, err := api.GetNBI(bp, b.bck, "")
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(infos) == 0, "abort %d of %d (%s[%s]): aborted job left inventory %s",
				i+1, numAborts, apc.ActCreateNBI, xid, cos.MustMarshal(infos))
		}
	})
}

// inventory files of the requested types on registered mountpaths
func nbiFiles(t *testing.T, bck cmn.Bck, cts ...string) (files []string) {
	t.Helper()
	err := fs.WalkBck(&fs.WalkBckOpts{
		WalkOpts: fs.WalkOpts{
			Bck:    *meta.SysBckNBI().Bucket(),
			Prefix: string(bck.MakeUname("")),
			CTs:    cts,
			Callback: func(fqn string, _ fs.DirEntry) error {
				files = append(files, fqn)
				return nil
			},
			Sorted: true,
		},
	})
	tassert.CheckFatal(t, err)
	return files
}

//
// create and list inventory
//

func TestLsoNbi(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	type test struct {
		name          string
		num           int
		pageSize      int64 // CreateNBIMsg.PageSize (inventory creation)
		namesPerChunk int64
		listPageSize  int64  // LsoMsg.PageSize (listing)
		props         string // used for both create and list
		invName       string
		smallBucket   bool
	}
	allProps := apc.JoinProps(apc.GetPropsAll...)
	tests := []test{
		// A x B: vary chunk granularity vs list page size
		{
			name: "small-chunks-pages-empty-name", num: 30,
			pageSize: 3, namesPerChunk: 6, listPageSize: 4,
			props: apc.GetPropsName, invName: "",
		},
		{
			name: "small-chunks-small-pages", num: 30,
			pageSize: 3, namesPerChunk: 6, listPageSize: 4,
			props: apc.GetPropsName, invName: "inv-sc-sp-" + cos.GenTie(),
		},
		{
			name: "small-chunks-small-pages-small-bucket-empty-invName", num: 3,
			pageSize: 3, namesPerChunk: 6, listPageSize: 4,
			props:       apc.GetPropsName,
			smallBucket: true,
		},
		{
			name: "small-chunks-large-pages", num: 30,
			pageSize: 3, namesPerChunk: 6, listPageSize: 50,
			props: apc.GetPropsName, invName: "inv-sc-lp-" + cos.GenTie(),
		},
		{
			name: "large-chunks-small-pages", num: 40,
			pageSize: 5, namesPerChunk: 50, listPageSize: 3,
			props: apc.GetPropsName, invName: "inv-lc-sp-" + cos.GenTie(),
		},
		{
			name: "one-chunk-multi-pages", num: 20,
			pageSize: 4, namesPerChunk: 40, listPageSize: 7,
			props: apc.GetPropsName, invName: "inv-1c-mp-" + cos.GenTie(),
		},
		// B: NamesPerChunk (small, forces many chunks)
		{
			name: "names-per-chunk", num: 25,
			pageSize: 10, namesPerChunk: 8, listPageSize: 5,
			props: apc.GetPropsName, invName: "inv-maxent-" + cos.GenTie(),
		},
		// C: props coverage
		{
			name: "props-name-size", num: 15,
			pageSize: 5, namesPerChunk: 15, listPageSize: 6,
			props: apc.GetPropsNameSize, invName: "inv-ns-" + cos.GenTie(),
		},
		{
			name: "props-all", num: 15,
			pageSize: 5, namesPerChunk: 15, listPageSize: 6,
			props: allProps, invName: "inv-all-" + cos.GenTie(),
		},
	}

	_nbiIniCln(t, cliBck)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if cliBck.IsRemoteAIS() && !tc.smallBucket {
				a := max(rand.IntN(100), 10)
				tc.num *= a
				tc.pageSize *= int64(a)
				tc.namesPerChunk *= int64(a)
				tc.listPageSize *= int64(a)
			}
			var (
				m = &ioContext{
					t:      t,
					num:    tc.num,
					bck:    cliBck,
					prefix: "subdir-" + cos.GenTie() + "/",
				}
				bp = tools.BaseAPIParams()
			)
			m.init(true /*cleanup*/)
			m.remotePuts(false /*evict*/)
			m.evictWithWait()

			// 1. create inventory
			createMsg := &apc.CreateNBIMsg{
				Name: tc.invName,
				LsoMsg: apc.LsoMsg{
					Prefix:   m.prefix,
					Props:    tc.props,
					PageSize: tc.pageSize,
				},
				NamesPerChunk: tc.namesPerChunk,
			}

			xid, err := api.CreateNBI(bp, m.bck, createMsg)
			tassert.CheckFatal(t, err)
			tlog.Logfln("%s[%s] started (%s: num=%d invPage=%d npc=%d listPage=%d props=%q)",
				apc.ActCreateNBI, xid, tc.name, tc.num, tc.pageSize,
				tc.namesPerChunk, tc.listPageSize, tc.props)

			wargs := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
			err = api.WaitForXaction(bp, &wargs)
			tassert.CheckFatal(t, err)

			// 2. list inventory (paginated)
			var (
				allEntries []*cmn.LsoEnt
				numPages   int
				args       api.ListArgs
				lsmsg      = &apc.LsoMsg{
					Prefix:   m.prefix,
					Props:    tc.props,
					PageSize: tc.listPageSize,
					Flags:    apc.LsNBI,
				}
			)
			if createMsg.Name != "" {
				args.Header = http.Header{apc.HdrInvName: []string{createMsg.Name}}
			}
			for {
				uuid, token := lsmsg.UUID, lsmsg.ContinuationToken
				lst, err := api.ListObjectsPage(bp, m.bck, lsmsg, args)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, uuid == "" || lst.UUID == uuid,
					"listing UUID changed: %q => %q", uuid, lst.UUID)
				tassert.Fatalf(t, len(lst.Entries) > 0 || lst.ContinuationToken == "",
					"empty page with continuation token %q", lst.ContinuationToken)
				numPages++
				allEntries = append(allEntries, lst.Entries...)
				if lst.ContinuationToken == "" {
					break
				}
				// NBI page size is best-effort; require forward progress instead.
				tassert.Fatalf(t, lst.ContinuationToken > token,
					"continuation token did not advance: %q => %q", token, lst.ContinuationToken)
			}
			// 3. validate entry count
			tassert.Fatalf(t, len(allEntries) == tc.num,
				"expected %d entries, got %d", tc.num, len(allEntries))

			// 4. validate sorted order and no duplicates
			for i := 1; i < len(allEntries); i++ {
				prev, curr := allEntries[i-1].Name, allEntries[i].Name
				tassert.Fatalf(t, prev < curr, "entries not sorted or duplicate at [%d]: %q >= %q", i, prev, curr)
			}

			// 5. validate names match what was PUT
			listedNames := make(cos.StrSet, len(allEntries))
			for _, e := range allEntries {
				listedNames.Set(e.Name)
			}
			for _, name := range m.objNames {
				tassert.Fatalf(t, listedNames.Contains(name),
					"PUT'd object %q not found in inventory listing", name)
			}

			// 6. validate props
			if tc.props != apc.GetPropsName {
				for _, e := range allEntries {
					tassert.Fatalf(t, e.Size > 0,
						"expected non-zero size for %q", e.Name)
				}
			}
			tlog.Logfln("listed %d entries in %d page(s) - OK", len(allEntries), numPages)
		})
	}
}

// prefix filtering over NBI
func TestLsoNbiPrefix(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	var (
		parent = "pfx-" + cos.GenTie() + "/"
		m1     = &ioContext{
			t:      t,
			num:    20,
			bck:    cliBck,
			prefix: parent + "aaa/",
		}
		m2 = &ioContext{
			t:      t,
			num:    15,
			bck:    cliBck,
			prefix: parent + "bbb/",
		}
		bp = tools.BaseAPIParams()
	)
	if cliBck.IsRemoteAIS() {
		a := max(rand.IntN(100), 10)
		m1.num *= a
		m2.num *= a
	}

	m1.init(true /*cleanup*/)
	m1.puts()
	m2.puts()
	_nbiIniCln(t, cliBck)

	// create inventory covering both sub-prefixes
	createMsg := &apc.CreateNBIMsg{
		Name: "inv-prefix-" + cos.GenTie(),
		LsoMsg: apc.LsoMsg{
			Prefix:   parent,
			Props:    apc.GetPropsName,
			PageSize: max(int64(m1.num/10), 4),
		},
		NamesPerChunk: int64(max(rand.IntN(40)+4, 4)),
	}

	xid, err := api.CreateNBI(bp, m1.bck, createMsg)
	tassert.CheckFatal(t, err)
	wargs := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
	err = api.WaitForXaction(bp, &wargs)
	tassert.CheckFatal(t, err)

	// list with each sub-prefix
	for _, tc := range []struct {
		prefix string
		num    int
		names  []string
	}{
		{m1.prefix, m1.num, m1.objNames},
		{m2.prefix, m2.num, m2.objNames},
	} {
		var (
			allEntries []*cmn.LsoEnt
			numPages   int
			args       api.ListArgs
			lsmsg      = &apc.LsoMsg{
				Prefix:   tc.prefix,
				Props:    apc.GetPropsName,
				PageSize: max(int64(m1.num/10), 4),
				Flags:    apc.LsNBI,
			}
		)
		if createMsg.Name != "" {
			args.Header = http.Header{apc.HdrInvName: []string{createMsg.Name}}
		}
		for {
			uuid, token := lsmsg.UUID, lsmsg.ContinuationToken
			lst, err := api.ListObjectsPage(bp, m1.bck, lsmsg, args)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, uuid == "" || lst.UUID == uuid,
				"listing UUID changed: %q => %q (prefix %q)", uuid, lst.UUID, tc.prefix)
			tassert.Fatalf(t, len(lst.Entries) > 0 || lst.ContinuationToken == "",
				"empty page with continuation token %q (prefix %q)", lst.ContinuationToken, tc.prefix)
			numPages++
			allEntries = append(allEntries, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			tassert.Fatalf(t, lst.ContinuationToken > token,
				"continuation token did not advance: %q => %q (prefix %q)", token, lst.ContinuationToken, tc.prefix)
		}
		tassert.Fatalf(t, len(allEntries) == tc.num,
			"prefix %q: expected %d, got %d", tc.prefix, tc.num, len(allEntries))
		for _, e := range allEntries {
			tassert.Fatalf(t, strings.HasPrefix(e.Name, tc.prefix),
				"entry %q doesn't match prefix %q", e.Name, tc.prefix)
		}
		tlog.Logfln("prefix %q: listed %d out of %d in %d page(s) - OK",
			tc.prefix, len(allEntries), m1.num+m2.num, numPages)
	}
}

// _nbiPrefixPermScenario is one NBI create + list permutation for TestLsoNbiPrefixPermute.
type _nbiPrefixPermScenario struct {
	name          string
	pageSize      int64 // CreateNBIMsg.PageSize
	namesPerChunk int64
	listPageSize  int64 // listing PageSize (best-effort for NBI)
	invName       string
}

func _runNBIPrefixPermCase(t *testing.T, bck cmn.Bck, bp api.BaseParams, parent string, ma, mm, mz *ioContext, tc _nbiPrefixPermScenario) {
	t.Helper()

	createMsg := &apc.CreateNBIMsg{
		Name: tc.invName,
		LsoMsg: apc.LsoMsg{
			Prefix:   parent,
			Props:    apc.GetPropsName,
			PageSize: tc.pageSize,
		},
		NamesPerChunk: tc.namesPerChunk,
		Force:         true,
	}
	if createMsg.Name != "" {
		// Avoid reusing an inventory still read-locked by an earlier test run.
		createMsg.Name += "-" + cos.GenTie()
	}

	started := time.Now()
	xid, err := api.CreateNBI(bp, bck, createMsg)
	tassert.CheckFatal(t, err)
	tlog.Logfln("%s[%s] started (%s: objects=%d invPage=%d npc=%d listPage=%d inventory=%q)",
		apc.ActCreateNBI, xid, tc.name, ma.num+mm.num+mz.num, tc.pageSize, tc.namesPerChunk, tc.listPageSize, createMsg.Name)

	// Tiny backend pages require dozens of serial LIST calls per target.
	wargs := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: 3 * time.Minute}
	err = api.WaitForXaction(bp, &wargs)
	tassert.CheckFatal(t, err)
	tlog.Logfln("%s[%s] creation completed in %v", apc.ActCreateNBI, xid, time.Since(started))

	var args api.ListArgs
	if createMsg.Name != "" {
		args.Header = http.Header{apc.HdrInvName: []string{createMsg.Name}}
	}

	listNBI := func(prefix string) (entries []*cmn.LsoEnt) {
		var (
			seenTok = make(cos.StrSet, 16)
			lsmsg   = &apc.LsoMsg{
				Prefix:   prefix,
				Props:    apc.GetPropsName,
				PageSize: tc.listPageSize,
				Flags:    apc.LsNBI,
			}
		)
		for {
			uuid, token := lsmsg.UUID, lsmsg.ContinuationToken
			lst, err := api.ListObjectsPage(bp, bck, lsmsg, args)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, uuid == "" || lst.UUID == uuid,
				"listing UUID changed: %q => %q (prefix %q)", uuid, lst.UUID, prefix)

			tassert.Fatalf(t, len(lst.Entries) > 0 || lst.ContinuationToken == "",
				"empty page with continuation token %q for prefix %q", lst.ContinuationToken, prefix)

			entries = append(entries, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			tassert.Fatalf(t, !seenTok.Contains(lst.ContinuationToken),
				"repeated continuation token %q", lst.ContinuationToken)
			seenTok.Set(lst.ContinuationToken)
			tassert.Fatalf(t, lst.ContinuationToken > token,
				"continuation token did not advance: %q => %q (prefix %q)", token, lst.ContinuationToken, prefix)
		}

		for i := range entries {
			tassert.Fatalf(t, strings.HasPrefix(entries[i].Name, prefix),
				"entry %q doesn't match prefix %q", entries[i].Name, prefix)
			if i > 0 {
				prev, curr := entries[i-1].Name, entries[i].Name
				tassert.Fatalf(t, prev < curr,
					"entries not sorted/unique at [%d]: %q >= %q", i, prev, curr)
			}
		}
		return entries
	}

	missingFromEntries := func(expected []string, got []*cmn.LsoEnt) []string {
		gotSet := make(cos.StrSet, len(got))
		for _, e := range got {
			gotSet.Set(e.Name)
		}
		missed := make([]string, 0, 4)
		for _, name := range expected {
			if _, ok := gotSet[name]; !ok {
				missed = append(missed, name)
			}
		}
		return missed
	}

	gotM := listNBI(mm.prefix)
	missed := missingFromEntries(mm.objNames, gotM)
	tassert.Fatalf(t, len(missed) == 0,
		"missing %v for prefix %q - %d out of %d expected",
		missed, mm.prefix, len(missed), len(mm.objNames))
	tassert.Fatalf(t, len(gotM) == mm.num,
		"prefix %q: expected %d, got %d", mm.prefix, mm.num, len(gotM))

	gotParent := listNBI(parent)
	expTotal := ma.num + mm.num + mz.num

	expSet := make(cos.StrSet, expTotal)
	expSet.Add(ma.objNames...)
	expSet.Add(mm.objNames...)
	expSet.Add(mz.objNames...)
	tassert.Fatal(t, len(expSet) == expTotal, "Expected total objects to equal expected")

	gotParentSet := make(cos.StrSet, len(gotParent))
	for _, en := range gotParent {
		gotParentSet.Set(en.Name)
	}
	missed = missed[:0]
	for name := range expSet {
		if _, ok := gotParentSet[name]; !ok {
			missed = append(missed, name)
		}
	}
	tassert.Fatalf(t, len(missed) == 0,
		"missing %v for parent prefix %q - %d out of %d expected",
		missed, parent, len(missed), expTotal)
	tassert.Fatalf(t, len(gotParent) == expTotal,
		"parent prefix %q: expected %d, got %d", parent, expTotal, len(gotParent))

	missing := parent + "zzzz/"
	gotMissing := listNBI(missing)
	tassert.Fatalf(t, len(gotMissing) == 0,
		"prefix %q: expected 0, got %d", missing, len(gotMissing))
}

func TestLsoNbiPrefixPermute(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	// One shared object tree for all scenarios:
	// Scenarios only differ in CreateNBIMsg + list paging params.
	const numA, numM, numZ = 70, 80, 80
	const listSmall = int64(16)

	scenarios := []_nbiPrefixPermScenario{
		{
			name:     "small-chunks-small-pages",
			pageSize: 3, namesPerChunk: 6, listPageSize: 4,
			invName: "inv-sc-sp",
		},
		{
			name:     "small-chunks-pages-empty-invName",
			pageSize: 3, namesPerChunk: 6, listPageSize: 4,
		},
		{
			name:     "small-chunks-large-pages",
			pageSize: 3, namesPerChunk: 6, listPageSize: 1000,
			invName: "inv-sc-lp",
		},
		{
			name:     "large-chunks-small-pages",
			pageSize: 6, namesPerChunk: 60, listPageSize: listSmall,
			invName: "inv-lc-sp",
		},
		{
			name:     "names-per-chunk",
			pageSize: 10, namesPerChunk: 8, listPageSize: 5,
			invName: "inv-maxent",
		},
		{
			name:     "zero-page-size",
			pageSize: 3, namesPerChunk: 6, listPageSize: 0,
			invName: "inv-zero-ps",
		},
		{
			name:     "tiny-pages-large-chunks",
			pageSize: 5, namesPerChunk: 100, listPageSize: listSmall,
			invName: "inv-tiny-ps",
		},
		{
			name:     "many-chunks-tiny-pages",
			pageSize: 5, namesPerChunk: 10, listPageSize: listSmall,
		},
	}

	bck := cliBck
	_nbiIniCln(t, bck)

	var (
		parent = "p-" + cos.GenTie() + "/"
		bp     = tools.BaseAPIParams()
	)

	m0 := &ioContext{t: t, bck: bck, prefix: parent}
	m0.init(true /*cleanup*/)

	ma := &ioContext{t: t, bck: bck, prefix: parent + "a/", fileSize: 128, fixedSize: true}
	mm := &ioContext{t: t, bck: bck, prefix: parent + "m/", fileSize: 128, fixedSize: true}
	mz := &ioContext{t: t, bck: bck, prefix: parent + "z/", fileSize: 128, fixedSize: true}

	ma.num, mm.num, mz.num = numA, numM, numZ

	ma.puts()
	mm.puts()
	mz.puts()

	for i := range scenarios {
		scenario := scenarios[i]
		t.Run(scenario.name, func(t *testing.T) {
			_runNBIPrefixPermCase(t, bck, bp, parent, ma, mm, mz, scenario)
		})
	}
}

//
// non-recursive listing over NBI
//

func TestLsoNbiNoRecursion(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	var (
		bck    = cliBck
		bp     = tools.BaseAPIParams()
		parent = "nrtest-" + cos.GenTie() + "/"
	)

	_nbiIniCln(t, bck)

	// Hierarchical object layout:
	//   parent/file-a.txt
	//   parent/file-b.txt
	//   parent/sub1/obj1 .. obj3
	//   parent/sub1/deep/obj4
	//   parent/sub2/obj5, obj6
	//   parent/sub3/obj7
	objNames := []string{
		parent + "file-a.txt",
		parent + "file-b.txt",
		parent + "sub1/obj1",
		parent + "sub1/obj2",
		parent + "sub1/obj3",
		parent + "sub1/deep/obj4",
		parent + "sub2/obj5",
		parent + "sub2/obj6",
		parent + "sub3/obj7",
	}

	for _, name := range objNames {
		r, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 128, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        bck,
			ObjName:    name,
			Reader:     r,
		})
		tassert.CheckFatal(t, err)
	}
	t.Cleanup(func() {
		for _, name := range objNames {
			api.DeleteObject(bp, bck, name)
		}
	})

	invName := "inv-nr-" + cos.GenTie()
	createMsg := &apc.CreateNBIMsg{
		Name: invName,
		LsoMsg: apc.LsoMsg{
			Prefix:   parent,
			Props:    apc.GetPropsName,
			PageSize: 3,
		},
		NamesPerChunk: 4,
		Force:         true,
	}

	smap, err := api.GetClusterMap(bp)
	tassert.CheckFatal(t, err)
	tlog.Logfln("NBI: bucket=%s inventory=%q prefix=%q smap=%s names=%q",
		bck.Cname(""), invName, parent, smap.StringEx(), objNames)

	xid, err := api.CreateNBI(bp, bck, createMsg)
	tassert.CheckFatal(t, err)
	tlog.Logfln("%s[%s] started (9 objects, hierarchical)", apc.ActCreateNBI, xid)

	wargs := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		live, err := api.ListObjects(bp, bck, &apc.LsoMsg{
			Prefix: parent, Props: apc.GetPropsName, Flags: apc.LsNameOnly | apc.LsNoDirs,
		}, api.ListArgs{})
		if err != nil {
			tlog.Logfln("NBI failure: live listing: %v", err)
		} else {
			tlog.Logfln("NBI failure: live names=%q", _lsoNames(live.Entries))
		}
		snaps, err := api.QueryXactionSnaps(bp, &wargs)
		tlog.Logfln("NBI failure: creation snapshots=%s err=%v", cos.MustMarshal(snaps), err)
		current, err := api.GetClusterMap(bp)
		if err != nil {
			tlog.Logfln("NBI failure: current Smap: %v", err)
		} else {
			tlog.Logfln("NBI failure: before=%s after=%s", smap.StringEx(), current.StringEx())
		}
	})
	err = api.WaitForXaction(bp, &wargs)
	tassert.CheckFatal(t, err)

	// Check the barrier without another wait: catch an aborted IC status or a target
	// still running when WaitForXaction returns, rather than masking it with retries.
	snaps, err := api.QueryXactionSnaps(bp, &wargs)
	tassert.CheckFatal(t, err)
	for tid, si := range smap.Tmap {
		if si.InMaintOrDecomm() {
			continue
		}
		found := false
		for _, snap := range snaps[tid] {
			if snap.ID != xid {
				continue
			}
			found = true
			tlog.Logfln("NBI creation: target=%s objects=%d start=%s end=%s aborted=%t err=%q abort-err=%q",
				tid, snap.Stats.Objs, snap.StartTime, snap.EndTime, snap.IsAborted(), snap.Err, snap.AbortErr)
			tassert.Errorf(t, snap.IsFinished() && !snap.IsAborted() && snap.Err == "",
				"NBI creation not successful after wait: target=%s snap=%s", tid, cos.MustMarshal(snap))
		}
		tassert.Errorf(t, found, "NBI creation snapshot missing after wait: target=%s xid=%s", tid, xid)
	}
	status, err := api.GetOneXactionStatus(bp, &wargs)
	tassert.CheckFatal(t, err)
	tlog.Logfln("NBI creation status after wait: %s", cos.MustMarshal(status))
	tassert.Errorf(t, status.IsFinished() && !status.IsAborted() && status.ErrMsg == "",
		"NBI creation did not complete successfully: %s", cos.MustMarshal(status))
	infos, err := api.GetNBI(bp, bck, invName)
	tassert.CheckFatal(t, err)
	tlog.Logfln("NBI metadata after wait: %s", cos.MustMarshal(infos))
	tassert.Errorf(t, len(infos) == 1, "expected one inventory, got %s", cos.MustMarshal(infos))
	for _, info := range infos {
		tassert.Errorf(t, info.Ntotal == int64(len(objNames)),
			"inventory recorded %d names, expected %d: %s", info.Ntotal, len(objNames), cos.MustMarshal(info))
	}

	largs := api.ListArgs{
		Header: http.Header{apc.HdrInvName: []string{invName}},
	}

	listNBI := func(t *testing.T, prefix string, flags uint64, pageSize int64) []*cmn.LsoEnt {
		t.Helper()
		var (
			allEntries []*cmn.LsoEnt
			seenTok    = make(cos.StrSet, 16)
			lsmsg      = &apc.LsoMsg{Prefix: prefix, Props: apc.GetPropsName, PageSize: pageSize, Flags: flags}
		)
		for pageNum := 1; ; pageNum++ {
			uuid, token := lsmsg.UUID, lsmsg.ContinuationToken
			lst, err := api.ListObjectsPage(bp, bck, lsmsg, largs)
			tassert.CheckFatal(t, err)
			tlog.Logfln("%s: prefix=%q flags=%#x page-size=%d page=%d uuid=%s token=%q => %q names=%q",
				t.Name(), prefix, flags, pageSize, pageNum, lst.UUID, token, lst.ContinuationToken, _lsoNames(lst.Entries))
			tassert.Fatalf(t, uuid == "" || lst.UUID == uuid, "listing UUID changed: %q => %q", uuid, lst.UUID)

			tassert.Fatalf(t, len(lst.Entries) > 0 || lst.ContinuationToken == "",
				"empty page with non-empty token %q (prefix %q)", lst.ContinuationToken, prefix)

			allEntries = append(allEntries, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			tassert.Fatalf(t, !seenTok.Contains(lst.ContinuationToken),
				"repeated continuation token %q", lst.ContinuationToken)
			tassert.Fatalf(t, lst.ContinuationToken > token,
				"continuation token did not advance: %q => %q", token, lst.ContinuationToken)
			seenTok.Set(lst.ContinuationToken)
		}

		for i := 1; i < len(allEntries); i++ {
			tassert.Fatalf(t, allEntries[i-1].Name < allEntries[i].Name,
				"entries not sorted at [%d]: %q >= %q", i, allEntries[i-1].Name, allEntries[i].Name)
		}
		return allEntries
	}

	// 1. non-recursive at root prefix
	t.Run("root-nr", func(t *testing.T) {
		entries := listNBI(t, parent, apc.LsNBI|apc.LsNoRecursion, 2)

		exp := []string{
			parent + "file-a.txt",
			parent + "file-b.txt",
			parent + "sub1/",
			parent + "sub2/",
			parent + "sub3/",
		}
		tassert.Fatalf(t, len(entries) == len(exp),
			"expected %d names %q, got %d %q", len(exp), exp, len(entries), _lsoNames(entries))

		for i, e := range entries {
			tassert.Fatalf(t, e.Name == exp[i],
				"[%d] expected %q, got %q", i, exp[i], e.Name)
		}

		for _, e := range entries {
			isDir := strings.HasSuffix(e.Name, "/")
			hasFlag := e.Flags&apc.EntryIsDir != 0
			tassert.Fatalf(t, isDir == hasFlag,
				"%q: trailing-slash=%v, EntryIsDir=%v", e.Name, isDir, hasFlag)
		}
		tlog.Logfln("root-nr: %d entries OK", len(entries))
	})

	// 2. non-recursive at sub-prefix (one level deeper)
	t.Run("sub1-nr", func(t *testing.T) {
		entries := listNBI(t, parent+"sub1/", apc.LsNBI|apc.LsNoRecursion, 2)

		exp := []string{
			parent + "sub1/deep/",
			parent + "sub1/obj1",
			parent + "sub1/obj2",
			parent + "sub1/obj3",
		}
		tassert.Fatalf(t, len(entries) == len(exp),
			"expected %d names %q, got %d %q", len(exp), exp, len(entries), _lsoNames(entries))
		for i, e := range entries {
			tassert.Fatalf(t, e.Name == exp[i],
				"[%d] expected %q, got %q", i, exp[i], e.Name)
		}

		tassert.Fatalf(t, entries[0].Flags&apc.EntryIsDir != 0,
			"%q: expected EntryIsDir", entries[0].Name)

		tlog.Logfln("sub1-nr: %d entries OK", len(entries))
	})

	// 3. non-recursive at leaf prefix (no subdirectories at this level)
	t.Run("leaf-nr", func(t *testing.T) {
		entries := listNBI(t, parent+"sub1/deep/", apc.LsNBI|apc.LsNoRecursion, 10)

		tassert.Fatalf(t, len(entries) == 1,
			"expected 1, got %d: %q", len(entries), _lsoNames(entries))
		tassert.Fatalf(t, entries[0].Name == parent+"sub1/deep/obj4",
			"expected %q, got %q", parent+"sub1/deep/obj4", entries[0].Name)
		tassert.Fatalf(t, entries[0].Flags&apc.EntryIsDir == 0,
			"%q: expected file, not dir", entries[0].Name)

		tlog.Logfln("leaf-nr: OK")
	})

	// 4. regular NBI (no --nr) still returns all flat objects
	t.Run("flat-nbi", func(t *testing.T) {
		entries := listNBI(t, parent, apc.LsNBI, 4)

		tassert.Fatalf(t, len(entries) == len(objNames),
			"expected %d names %q, got %d %q", len(objNames), objNames, len(entries), _lsoNames(entries))

		nameSet := make(cos.StrSet, len(entries))
		for _, e := range entries {
			nameSet.Set(e.Name)
		}
		for _, name := range objNames {
			tassert.Fatalf(t, nameSet.Contains(name),
				"PUT'd object %q missing from inventory", name)
		}
		tlog.Logfln("flat-nbi: %d entries OK", len(entries))
	})

	// 5. sweep requested page sizes (the per-target minimum of 10 lets this fixture
	// fit in one response; small requested sizes do not force pagination).
	t.Run("page-sweep", func(t *testing.T) {
		for _, ps := range []int64{1, 2, 3, 5, 10, 0} {
			entries := listNBI(t, parent, apc.LsNBI|apc.LsNoRecursion, ps)

			tassert.Fatalf(t, len(entries) == 5,
				"pageSize=%d: expected 5, got %d: %q", ps, len(entries), _lsoNames(entries))
		}
		tlog.Logfln("page-sweep: all page sizes OK")
	})

	// 6. non-recursive with prefix that has only dirs (no files at this level)
	t.Run("dirs-only-nr", func(t *testing.T) {
		entries := listNBI(t, parent+"sub2/", apc.LsNBI|apc.LsNoRecursion, 10)

		tassert.Fatalf(t, len(entries) == 2,
			"expected 2, got %d: %q", len(entries), _lsoNames(entries))
		tassert.Fatalf(t, entries[0].Name == parent+"sub2/obj5", "got %q", entries[0].Name)
		tassert.Fatalf(t, entries[1].Name == parent+"sub2/obj6", "got %q", entries[1].Name)

		for _, e := range entries {
			tassert.Fatalf(t, e.Flags&apc.EntryIsDir == 0,
				"%q: unexpected dir flag", e.Name)
		}
		tlog.Logfln("dirs-only-nr: OK")
	})
}

// Cross-validates NR listing against flat listing at multiple prefix levels
// with page-size sweep, using an object layout that covers edge cases:
//   - adjacent names (aaa-readme vs aaa/)
//   - deep nesting (bbb/deep/x/y/, zzz/a/b/c/)
//   - single-object and many-object directories
//   - root files interleaved with directories
//   - dir-only prefix levels (no files)
//   - file-only prefix levels (no dirs)
//   - non-existent prefix
func TestLsoNbiNoRecursionPagination(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	var (
		bck    = cliBck
		bp     = tools.BaseAPIParams()
		parent = "nrpag-" + cos.GenTie() + "/"
	)

	_nbiIniCln(t, bck)

	var objNames []string
	add := func(pattern string, n int) {
		for i := range n {
			objNames = append(objNames, fmt.Sprintf(pattern, parent, i))
		}
	}
	// 31 objects total
	objNames = append(objNames, parent+"aaa-readme")     // adjacent to aaa/
	add("%saaa/%02d", 10)                                // 10 under aaa/
	add("%sbbb/%02d", 5)                                 // 5 direct under bbb/
	add("%sbbb/deep/x/y/%02d", 3)                        // 3 deeply nested under bbb/
	objNames = append(objNames, parent+"ccc/only")       // single-object dir
	add("%sroot-%02d", 10)                               // 10 root files
	objNames = append(objNames, parent+"zzz/a/b/c/deep") // deeply nested → zzz/

	t.Cleanup(func() {
		for _, name := range objNames {
			api.DeleteObject(bp, bck, name)
		}
	})

	for _, name := range objNames {
		r, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 128, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        bck,
			ObjName:    name,
			Reader:     r,
		})
		tassert.CheckFatal(t, err)
	}
	err := tools.WaitForCondition(func() bool {
		lst, err := api.ListObjects(bp, bck, &apc.LsoMsg{Prefix: parent, Props: apc.GetPropsName}, api.ListArgs{})
		return err == nil && len(lst.Entries) == len(objNames)
	}, tools.DefaultWaitRetry)
	tassert.CheckFatal(t, err)

	invName := "inv-nrpag-" + cos.GenTie()
	createMsg := &apc.CreateNBIMsg{
		Name: invName,
		LsoMsg: apc.LsoMsg{
			Prefix:   parent,
			Props:    apc.GetPropsName,
			PageSize: 5,
		},
		NamesPerChunk: 3, // very small chunks → many chunks per target
		Force:         true,
	}

	xid, err := api.CreateNBI(bp, bck, createMsg)
	tassert.CheckFatal(t, err)
	tlog.Logfln("%s[%s] started (31 objects, edge-case layout)", apc.ActCreateNBI, xid)

	wargs := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
	err = api.WaitForXaction(bp, &wargs)
	tassert.CheckFatal(t, err)

	largs := api.ListArgs{
		Header: http.Header{apc.HdrInvName: []string{invName}},
	}

	listNBI := func(t *testing.T, prefix string, flags uint64, pageSize int64) []*cmn.LsoEnt {
		t.Helper()
		var (
			all     []*cmn.LsoEnt
			seenTok = make(cos.StrSet, 16)
			lsmsg   = &apc.LsoMsg{
				Prefix:   prefix,
				Props:    apc.GetPropsName,
				PageSize: pageSize,
				Flags:    flags,
			}
		)
		for {
			uuid, token := lsmsg.UUID, lsmsg.ContinuationToken
			lst, err := api.ListObjectsPage(bp, bck, lsmsg, largs)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, uuid == "" || lst.UUID == uuid,
				"listing UUID changed: %q => %q (prefix %q ps %d)", uuid, lst.UUID, prefix, pageSize)
			tassert.Fatalf(t, len(lst.Entries) > 0 || lst.ContinuationToken == "",
				"empty page with token %q (prefix %q ps %d)", lst.ContinuationToken, prefix, pageSize)
			all = append(all, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			tassert.Fatalf(t, !seenTok.Contains(lst.ContinuationToken),
				"repeated token %q (prefix %q ps %d)", lst.ContinuationToken, prefix, pageSize)
			seenTok.Set(lst.ContinuationToken)
			tassert.Fatalf(t, lst.ContinuationToken > token,
				"continuation token did not advance: %q => %q (prefix %q ps %d)",
				token, lst.ContinuationToken, prefix, pageSize)
		}
		for i := 1; i < len(all); i++ {
			tassert.Fatalf(t, all[i-1].Name < all[i].Name,
				"not sorted at [%d]: %q >= %q (prefix %q ps %d)",
				i, all[i-1].Name, all[i].Name, prefix, pageSize)
		}
		return all
	}

	// ground truth: flat NBI listing
	flat := listNBI(t, parent, apc.LsNBI, 0)
	tassert.Fatalf(t, len(flat) == len(objNames),
		"flat: expected %d, got %d", len(objNames), len(flat))

	flatNames := make([]string, len(flat))
	for i, e := range flat {
		flatNames[i] = e.Name
	}

	// cross-validate at various prefix levels with page-size sweep
	prefixes := []struct {
		tag    string
		prefix string
	}{
		{"root", parent},                       // 10 files + 3 dirs = 13
		{"aaa", parent + "aaa/"},               // 10 files, 0 dirs
		{"bbb", parent + "bbb/"},               // 5 files + 1 dir = 6
		{"bbb-deep", parent + "bbb/deep/"},     // 0 files + 1 dir = 1
		{"bbb-leaf", parent + "bbb/deep/x/y/"}, // 3 files, 0 dirs (leaf)
		{"ccc", parent + "ccc/"},               // 1 file, 0 dirs
		{"zzz", parent + "zzz/"},               // 0 files + 1 dir = 1
		{"zzz-deep", parent + "zzz/a/b/c/"},    // 1 file, 0 dirs (leaf)
		{"miss", parent + "nonexistent/"},      // 0 entries
	}

	pageSizes := []int64{1, 2, 3, 5, 10, 0}

	for _, pc := range prefixes {
		t.Run(pc.tag, func(t *testing.T) {
			exp := _expectedNR(flatNames, pc.prefix)

			for _, ps := range pageSizes {
				got := listNBI(t, pc.prefix, apc.LsNBI|apc.LsNoRecursion, ps)

				tassert.Fatalf(t, len(got) == len(exp),
					"prefix=%q ps=%d: expected %d, got %d\n  exp: %v\n  got: %v",
					pc.prefix, ps, len(exp), len(got),
					exp, _lsoNames(got))

				for i, e := range got {
					tassert.Fatalf(t, e.Name == exp[i],
						"prefix=%q ps=%d [%d]: expected %q, got %q",
						pc.prefix, ps, i, exp[i], e.Name)

					// dir entries must have EntryIsDir; files must not
					isDir := strings.HasSuffix(e.Name, "/")
					hasFlag := e.Flags&apc.EntryIsDir != 0
					tassert.Fatalf(t, isDir == hasFlag,
						"prefix=%q ps=%d %q: trail-slash=%v flag=%v",
						pc.prefix, ps, e.Name, isDir, hasFlag)
				}
			}

			tlog.Logfln("%s: %d entries, %d page-sizes OK", pc.tag, len(exp), len(pageSizes))
		})
	}
}

func TestLsoNbiStartAfter(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	var (
		bck    = cliBck
		bp     = tools.BaseAPIParams()
		parent = "nbisa-" + cos.GenTie() + "/"
	)

	_nbiIniCln(t, bck)

	var objNames []string
	for _, dir := range []string{"", "aaa/", "bbb/", "ccc/"} {
		for i := range 8 {
			objNames = append(objNames, fmt.Sprintf("%s%sobj-%02d", parent, dir, i))
		}
	}
	t.Cleanup(func() {
		for _, name := range objNames {
			api.DeleteObject(bp, bck, name)
		}
	})
	for _, name := range objNames {
		r, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 128, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: bp,
			Bck:        bck,
			ObjName:    name,
			Reader:     r,
		})
		tassert.CheckFatal(t, err)
	}
	err := tools.WaitForCondition(func() bool {
		lst, err := api.ListObjects(bp, bck, &apc.LsoMsg{Prefix: parent, Props: apc.GetPropsName}, api.ListArgs{})
		return err == nil && len(lst.Entries) == len(objNames)
	}, tools.DefaultWaitRetry)
	tassert.CheckFatal(t, err)

	invName := "inv-sa-" + cos.GenTie()
	createMsg := &apc.CreateNBIMsg{
		Name: invName,
		LsoMsg: apc.LsoMsg{
			Prefix:   parent,
			Props:    apc.GetPropsName,
			PageSize: 5,
		},
		NamesPerChunk: 3, // start-after must seek across chunks
		Force:         true,
	}
	xid, err := api.CreateNBI(bp, bck, createMsg)
	tassert.CheckFatal(t, err)
	wargs := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
	err = api.WaitForXaction(bp, &wargs)
	tassert.CheckFatal(t, err)

	largs := api.ListArgs{Header: http.Header{apc.HdrInvName: []string{invName}}}

	// S3 ListObjectsV2 of the same inventory
	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(tools.GetPrimaryURL() + "/s3")
	s3Client := s3.NewFromConfig(cfg, s3.WithAPIOptions(smithyhttp.AddHeaderValue(apc.HdrInvName, invName)))

	flat := _lsoNbiAll(t, bp, bck, largs, &apc.LsoMsg{Prefix: parent, Props: apc.GetPropsName, Flags: apc.LsNBI})
	tassert.Fatalf(t, len(flat) == len(objNames), "flat: expected %d, got %d", len(objNames), len(flat))

	var (
		mid  = flat[len(flat)/2]
		last = flat[len(flat)-1]
	)
	tests := []struct {
		tag    string
		prefix string
		after  string
		flags  uint64
	}{
		{"before-first", parent, parent, 0},
		{"first", parent, flat[0], 0},
		{"middle", parent, mid, 0},
		{"between", parent, mid + "-", 0},
		{"last", parent, last, 0},
		{"past-last", parent, parent + "zzz", 0},
		{"below-prefix", parent + "bbb/", parent + "aaa/obj-05", 0},
		{"in-prefix", parent + "bbb/", parent + "bbb/obj-02", 0},
		{"above-prefix", parent + "bbb/", parent + "ccc/obj-00", 0},
		{"nr-in-dir", parent, parent + "bbb/obj-00", apc.LsNoRecursion},
		{"nr-before-dir", parent, parent + "aaa", apc.LsNoRecursion},
	}
	for _, tc := range tests {
		t.Run(tc.tag, func(t *testing.T) {
			var base, exp []string
			if tc.flags&apc.LsNoRecursion != 0 {
				base = _expectedNR(flat, tc.prefix)
			} else {
				for _, name := range flat {
					if strings.HasPrefix(name, tc.prefix) {
						base = append(base, name)
					}
				}
			}
			for _, name := range base {
				if name > tc.after {
					exp = append(exp, name)
				}
			}
			for _, ps := range []int64{1, 3, 0} {
				lsmsg := &apc.LsoMsg{
					Prefix:     tc.prefix,
					Props:      apc.GetPropsName,
					PageSize:   ps,
					StartAfter: tc.after,
					Flags:      apc.LsNBI | tc.flags,
				}
				_checkNames(t, exp, _lsoNbiAll(t, bp, bck, largs, lsmsg), tc.after, fmt.Sprintf("ps=%d", ps))
			}
			nr := tc.flags&apc.LsNoRecursion != 0
			for _, maxKeys := range []int32{3, 0} {
				got := _lsoNbiS3All(t, s3Client, bck, tc.prefix, tc.after, nr, maxKeys)
				_checkNames(t, exp, got, tc.after, fmt.Sprintf("s3 max-keys=%d", maxKeys))
			}
			tlog.Logfln("%s: start-after %q, %d entries OK", tc.tag, tc.after, len(exp))
		})
	}
}

//
// local helpers
//

// _expectedNR computes the expected non-recursive listing from a sorted flat name list.
// Since flatNames is sorted and directory entries replace a contiguous run of children,
// the output is also sorted — no separate sort step needed.
func _expectedNR(flatNames []string, prefix string) []string {
	seen := make(cos.StrSet, 8)
	var result []string
	for _, name := range flatNames {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		rel := strings.TrimPrefix(name, prefix)
		if idx := strings.IndexByte(rel, '/'); idx >= 0 {
			dirName := prefix + rel[:idx+1]
			if !seen.Contains(dirName) {
				seen.Set(dirName)
				result = append(result, dirName)
			}
		} else {
			result = append(result, name)
		}
	}
	sort.Strings(result) // defensive; should already be sorted
	return result
}

func _lsoNbiAll(t *testing.T, bp api.BaseParams, bck cmn.Bck, largs api.ListArgs, lsmsg *apc.LsoMsg) []string {
	t.Helper()
	var names []string
	for {
		uuid, token := lsmsg.UUID, lsmsg.ContinuationToken
		lst, err := api.ListObjectsPage(bp, bck, lsmsg, largs)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, uuid == "" || lst.UUID == uuid, "listing UUID changed: %q => %q", uuid, lst.UUID)
		tassert.Fatalf(t, len(lst.Entries) > 0 || lst.ContinuationToken == "",
			"empty page with token %q", lst.ContinuationToken)
		names = append(names, _lsoNames(lst.Entries)...)
		if lst.ContinuationToken == "" {
			break
		}
		tassert.Fatalf(t, lst.ContinuationToken > token,
			"continuation token did not advance: %q => %q", token, lst.ContinuationToken)
	}
	for i := 1; i < len(names); i++ {
		tassert.Fatalf(t, names[i-1] < names[i], "not sorted at [%d]: %q >= %q", i, names[i-1], names[i])
	}
	return names
}

// list all pages via S3 ListObjectsV2 and return the names and common prefixes
func _lsoNbiS3All(t *testing.T, s3Client *s3.Client, bck cmn.Bck, prefix, after string, nr bool, maxKeys int32) []string {
	t.Helper()
	var (
		names                     []string
		uuid, orig, lastK, lastCP string
		token                     *string
	)
	for {
		in := &s3.ListObjectsV2Input{
			Bucket:            aws.String(bck.Name),
			Prefix:            aws.String(prefix),
			StartAfter:        aws.String(after),
			ContinuationToken: token,
		}
		if maxKeys > 0 {
			in.MaxKeys = aws.Int32(maxKeys)
		}
		if nr {
			in.Delimiter = aws.String("/")
		}
		out, err := s3Client.ListObjectsV2(t.Context(), in)
		tassert.CheckFatal(t, err)
		if maxKeys > 0 {
			n := len(out.Contents) + len(out.CommonPrefixes)
			tassert.Fatalf(t, n <= int(maxKeys), "page has %d entries, max-keys %d", n, maxKeys)
		}
		// each list must be ascending across all pages
		for _, o := range out.Contents {
			key := aws.ToString(o.Key)
			tassert.Fatalf(t, key > lastK, "contents not ascending: %q after %q", key, lastK)
			// inventory w/out atime: expecting inventory creation time
			tassert.Fatalf(t, o.LastModified != nil && !o.LastModified.IsZero(), "%q: missing LastModified", key)
			names, lastK = append(names, key), key
		}
		for _, cp := range out.CommonPrefixes {
			pfx := aws.ToString(cp.Prefix)
			tassert.Fatalf(t, pfx > lastCP, "common prefixes not ascending: %q after %q", pfx, lastCP)
			names, lastCP = append(names, pfx), pfx
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		nextUUID, nextOrig := aiss3.DecodeToken(aws.ToString(out.NextContinuationToken))
		tassert.Fatalf(t, uuid == "" || nextUUID == uuid, "listing UUID changed: %q => %q", uuid, nextUUID)
		tassert.Fatalf(t, nextOrig > orig, "continuation token did not advance: %q => %q", orig, nextOrig)
		uuid, orig, token = nextUUID, nextOrig, out.NextContinuationToken
	}
	// merge the two lists
	sort.Strings(names)
	for i := 1; i < len(names); i++ {
		tassert.Fatalf(t, names[i-1] < names[i], "duplicate at [%d]: %q", i, names[i])
	}
	return names
}

func _checkNames(t *testing.T, exp, got []string, after, via string) {
	t.Helper()
	tassert.Fatalf(t, len(got) == len(exp), "start-after %q %s: expected %d, got %d\n  exp: %v\n  got: %v",
		after, via, len(exp), len(got), exp, got)
	for i := range got {
		tassert.Fatalf(t, got[i] == exp[i], "start-after %q %s [%d]: expected %q, got %q", after, via, i, exp[i], got[i])
	}
}

// create-inventory --force (remove and replace an existing inventory)
func TestInventoryReplace(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	var (
		smap = tools.GetClusterMap(t, tools.GetPrimaryURL())
		m    = &ioContext{
			t:      t,
			num:    12*smap.CountActiveTs() + 1,
			bck:    cliBck,
			prefix: "nbi-replace-" + cos.GenTie() + "/",
		}
		r = &_nbiReplace{m: m, bp: tools.BaseAPIParams()}
	)
	_nbiIniCln(t, m.bck)
	m.init(true /*cleanup*/)
	m.remotePuts(true /*evict*/)

	idle := tools.GetClusterConfig(t).Lso.IdleTime
	tools.SetClusterConfig(t, cos.StrKVs{"lso.idle_time": "1m"})
	t.Cleanup(func() {
		tools.SetClusterConfig(t, cos.StrKVs{"lso.idle_time": idle.String()})
	})

	t.Run("list-across-force", func(t *testing.T) {
		oldInv, newInv := "inv-old-"+cos.GenTie(), "inv-new-"+cos.GenTie()
		r.create(t, oldInv)
		err := r.listAcross(t, oldInv, func() { r.create(t, newInv) })
		tassert.Fatalf(t, cmn.IsStatusNotFound(err) && strings.Contains(err.Error(), "removed while listing"),
			"expecting 'removed while listing', got: %v", err)
	})

	t.Run("list-across-same-name", func(t *testing.T) {
		invName := "inv-same-" + cos.GenTie()
		r.create(t, invName)
		err := r.listAcross(t, invName, func() { r.create(t, invName) })
		tassert.Fatalf(t, cmn.IsStatusGone(err), "expecting 'gone' (replaced while listing), got: %v", err)

		r.listAll(t, invName)
	})

	t.Run("force-corrupted", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal})
		for _, xattr := range []string{fs.XattrLOM, fs.XattrNBI} {
			invName := "inv-corrupt-" + cos.GenTie()
			r.create(t, invName)
			r.listAll(t, invName)
			r.corrupt(t, invName, xattr, true /*all targets*/)
			if xattr == fs.XattrLOM {
				tassert.CheckFatal(t, api.ClearLcache(r.bp, "" /*all targets*/))
				_, err := r.list(r.lsmsg(), invName)
				tassert.Fatalf(t, err != nil && !cmn.IsStatusNotFound(err),
					"listing of inventory %q: expecting error other than 'not found', got: %v", invName, err)
			} else {
				r.listAll(t, invName)
			}

			r.create(t, invName)
			r.listAll(t, invName)
		}
	})

	t.Run("rm-corrupted", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal})
		for _, xattr := range []string{fs.XattrLOM, fs.XattrNBI} {
			invName := "inv-rm-" + cos.GenTie()
			r.create(t, invName)
			tassert.Fatalf(t, len(r.chunks(t, invName)) > 0, "inventory %q: expecting chunks", invName)
			r.corrupt(t, invName, xattr, true /*all targets*/)
			tassert.CheckFatal(t, api.ClearLcache(r.bp, "" /*all targets*/))

			tassert.CheckFatal(t, api.DestroyNBI(r.bp, r.m.bck, invName))
			chunks := r.chunks(t, invName)
			tassert.Fatalf(t, len(chunks) == 0, "%s: inventory %q: %d chunks left after rm: %v", xattr, invName, len(chunks), chunks)
		}
	})

	t.Run("rm-corrupted-version", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal})
		invName := "inv-rm-ver-" + cos.GenTie()
		r.create(t, invName)
		tassert.Fatalf(t, len(r.chunks(t, invName)) > 0, "inventory %q: expecting chunks", invName)
		sysBck, objName := meta.SysBckNBI().Bucket(), r.sysObjName(t, invName)
		for _, tsi := range tools.GetClusterMap(t, r.bp.URL).Tmap {
			if tsi.InMaintOrDecomm() {
				continue
			}
			fqn := fntlTargetFQN(t, r.bp, tsi, *sysBck, objName)
			buf, err := fs.GetXattr(fqn, fs.XattrNBI)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(buf) > 0, "inventory %q: missing NBI metadata", invName)
			buf[0]++ // unsupported version; the remaining metadata still unpacks
			tassert.CheckFatal(t, fs.SetXattr(fqn, fs.XattrNBI, buf))
		}

		tassert.CheckFatal(t, api.DestroyNBI(r.bp, r.m.bck, invName))
		chunks := r.chunks(t, invName)
		tassert.Fatalf(t, len(chunks) == 0, "inventory %q: %d chunks left after rm: %v", invName, len(chunks), chunks)
		err := api.DestroyNBI(r.bp, r.m.bck, invName)
		tassert.Fatalf(t, cmn.IsStatusNotFound(err), "second rm of inventory %q: expecting 'not found', got: %v", invName, err)
	})

	t.Run("show-partly-corrupted", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal, MinTargets: 2})
		invName := "inv-partly-" + cos.GenTie()
		r.create(t, invName)
		r.corrupt(t, invName, fs.XattrNBI, false /*all targets*/)

		infos, err := api.GetNBI(r.bp, r.m.bck, invName)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(infos) == 1, "inventory %q: expecting one entry, got %s", invName, cos.MustMarshal(infos))
		for _, info := range infos {
			tassert.Fatalf(t, info.Prefix == r.m.prefix, "inventory %q: expecting prefix %q, got %q", invName, r.m.prefix, info.Prefix)
		}
		r.listAll(t, invName)
	})

	t.Run("rm-name-prefix", func(t *testing.T) {
		invName := "inv-prefix-" + cos.GenTie()
		other := invName + ".12345678"
		r.create(t, other)

		err := api.DestroyNBI(r.bp, r.m.bck, invName)
		tassert.Fatalf(t, cmn.IsStatusNotFound(err), "rm of missing inventory %q: expecting 'not found', got: %v", invName, err)
		r.listAll(t, other)
	})

	t.Run("unnamed-rm-while-listing", func(t *testing.T) {
		invName := "inv-unnamed-" + cos.GenTie()
		r.create(t, invName)

		msg := r.lsmsg()
		lst, err := api.ListObjectsPage(r.bp, r.m.bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, lst.ContinuationToken != "", "expecting more than one page")

		tassert.CheckFatal(t, api.DestroyNBI(r.bp, r.m.bck, invName))
		msg.ContinuationToken = lst.Entries[0].Name
		_, err = api.ListObjectsPage(r.bp, r.m.bck, msg, api.ListArgs{})
		tassert.Fatalf(t, cmn.IsStatusNotFound(err), "expecting 'not found' (removed while listing), got: %v", err)
	})

	t.Run("list-missing-then-create", func(t *testing.T) {
		invName := "inv-missing-" + cos.GenTie()
		_, err := r.list(r.lsmsg(), invName)
		tassert.Fatalf(t, cmn.IsStatusNotFound(err), "missing inventory %q: expecting 'not found', got: %v", invName, err)
		r.create(t, invName)
	})

	t.Run("evict-then-create", func(t *testing.T) {
		invName := "inv-evict-" + cos.GenTie()
		r.create(t, invName)
		r.listAll(t, invName)
		tools.EvictRemoteBucket(t, r.bp.URL, m.bck, false /*keepMD*/)

		r.create(t, invName)
		r.listAll(t, invName)
	})

	primaryOwner := smap.CountActivePs() < 2
	t.Run("terminate-rm", func(t *testing.T) {
		invName := "inv-term-rm-" + cos.GenTie()
		r.create(t, invName)
		msg := r.startOwned(t, invName, smap, primaryOwner)
		tassert.CheckFatal(t, api.DestroyNBI(r.bp, r.m.bck, invName))
		r.checkTerm(t, invName, msg, "'not found'", cmn.IsStatusNotFound)
	})
	t.Run("terminate-force", func(t *testing.T) {
		oldInv, newInv := "inv-term-old-"+cos.GenTie(), "inv-term-new-"+cos.GenTie()
		r.create(t, oldInv)
		msg := r.startOwned(t, oldInv, smap, primaryOwner)
		r.create(t, newInv)
		r.checkTerm(t, oldInv, msg, "'not found'", cmn.IsStatusNotFound)
	})
	t.Run("terminate-same-name", func(t *testing.T) {
		invName := "inv-term-same-" + cos.GenTie()
		r.create(t, invName)
		msg := r.startOwned(t, invName, smap, primaryOwner)
		r.create(t, invName)
		r.checkTerm(t, invName, msg, "'gone'", cmn.IsStatusGone)
		r.listAll(t, invName)
	})
	t.Run("terminate-evict", func(t *testing.T) {
		invName := "inv-term-evict-" + cos.GenTie()
		r.create(t, invName)
		msg := r.startOwned(t, invName, smap, primaryOwner)
		tools.EvictRemoteBucket(t, r.bp.URL, m.bck, false /*keepMD*/)
		r.checkTerm(t, invName, msg, "'not found'", cmn.IsStatusNotFound)
	})
}

func TestInventoryListAbort(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})

	var (
		smap = tools.GetClusterMap(t, tools.GetPrimaryURL())
		m    = &ioContext{
			t:      t,
			num:    12*smap.CountActiveTs() + 1,
			bck:    cliBck,
			prefix: "nbi-abort-" + cos.GenTie() + "/",
		}
		r       = &_nbiReplace{m: m, bp: tools.BaseAPIParams()}
		invName = "inv-abort-" + cos.GenTie()
	)
	_nbiIniCln(t, m.bck)
	m.init(true /*cleanup*/)
	m.remotePuts(true /*evict*/)
	r.create(t, invName)

	owners := []bool{true}
	if smap.CountActivePs() >= 2 {
		owners = append(owners, false)
	}
	for _, primaryOwner := range owners {
		t.Run(fmt.Sprintf("by-uuid/primary-owner=%t", primaryOwner), func(t *testing.T) {
			msg := r.startOwned(t, invName, smap, primaryOwner)
			tassert.CheckFatal(t, api.AbortXaction(r.bp, &xact.ArgsMsg{ID: msg.UUID, Kind: apc.ActList}))
			r.checkAborted(t, invName, msg)
		})
	}
	t.Run("by-kind-and-bucket", func(t *testing.T) {
		msg := r.startOwned(t, invName, smap, smap.CountActivePs() < 2)
		tassert.CheckFatal(t, api.AbortXaction(r.bp, &xact.ArgsMsg{Kind: apc.ActList, Bck: m.bck}))
		r.checkAborted(t, invName, msg)
	})
	t.Run("after-target-idle", func(t *testing.T) {
		msg := r.startOwned(t, invName, smap, smap.CountActivePs() < 2)
		idle := tools.GetClusterConfig(t).Lso.IdleTime.D()
		xargs := &xact.ArgsMsg{ID: msg.UUID, Kind: apc.ActList, Timeout: 3 * idle}
		_, err := api.WaitForSnaps(r.bp, xargs, func(snaps xact.MultiSnap) (bool, bool, error) {
			return allTargetsFinished(snaps, smap.CountActiveTs()), false, nil
		})
		tassert.CheckFatal(t, err)
		tassert.CheckFatal(t, api.AbortXaction(r.bp, &xact.ArgsMsg{ID: msg.UUID, Kind: apc.ActList}))
		r.checkAborted(t, invName, msg)
	})
	t.Run("live-listing", func(t *testing.T) {
		msg := &apc.LsoMsg{Prefix: m.prefix, Props: apc.GetPropsName, PageSize: 4}
		lst, err := api.ListObjectsPage(r.bp, m.bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, lst.ContinuationToken != "", "expecting more than one page")
		tassert.CheckFatal(t, api.AbortXaction(r.bp, &xact.ArgsMsg{ID: msg.UUID, Kind: apc.ActList}))
		_, err = api.ListObjectsPage(r.bp, m.bck, msg, api.ListArgs{})
		herr := cmn.AsErrHTTP(err)
		tassert.Fatalf(t, herr != nil && herr.TypeCode == "ErrAborted",
			"listing %s (token %q) after the stop: expecting ErrAborted, got: %v", msg.UUID, msg.ContinuationToken, err)
	})
	t.Run("unknown-provider", func(t *testing.T) {
		msg := r.startOwned(t, invName, smap, smap.CountActivePs() < 2)
		err := api.AbortXaction(r.bp, &xact.ArgsMsg{Kind: apc.ActList, Bck: cmn.Bck{Provider: "unknown"}})
		herr := cmn.AsErrHTTP(err)
		tassert.Fatalf(t, herr != nil && herr.Status == http.StatusBadRequest && strings.Contains(herr.Message, "invalid backend provider"),
			"expecting 400 invalid backend provider, got: %v", err)
		_, err = r.list(msg, invName)
		tassert.CheckFatal(t, err)
	})
}

// TestInventoryReplace helpers
type _nbiReplace struct {
	m  *ioContext
	bp api.BaseParams
}

func (r *_nbiReplace) lsmsg() *apc.LsoMsg {
	return &apc.LsoMsg{Prefix: r.m.prefix, Props: apc.GetPropsName, PageSize: 4, Flags: apc.LsNBI}
}

func (r *_nbiReplace) list(msg *apc.LsoMsg, invName string) (*cmn.LsoRes, error) {
	args := api.ListArgs{Header: http.Header{apc.HdrInvName: []string{invName}}}
	return api.ListObjectsPage(r.bp, r.m.bck, msg, args)
}

// listing UUID owned by the primary or by another proxy
func ownedUUID(t *testing.T, smap *meta.Smap, primaryOwner bool) string {
	for {
		uuid := cos.GenUUID()
		owner, err := smap.HrwProxyTask(uuid)
		tassert.CheckFatal(t, err)
		if (owner.ID() == smap.Primary.ID()) == primaryOwner {
			tlog.Logfln("listing %s: owner %s (primary %s)", uuid, owner.StringEx(), smap.Primary.StringEx())
			return uuid
		}
	}
}

// start a multi-page listing owned by the primary or by another proxy
func (r *_nbiReplace) startOwned(t *testing.T, invName string, smap *meta.Smap, primaryOwner bool) *apc.LsoMsg {
	msg := r.lsmsg()
	msg.UUID = ownedUUID(t, smap, primaryOwner)
	lst, err := r.list(msg, invName)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, lst.ContinuationToken != "", "expecting more than one page")
	return msg
}

func (r *_nbiReplace) checkAborted(t *testing.T, invName string, msg *apc.LsoMsg) {
	r.checkTerm(t, invName, msg, "ErrAborted", func(err error) bool {
		herr := cmn.AsErrHTTP(err)
		return herr != nil && herr.TypeCode == "ErrAborted"
	})
	r.listAll(t, invName)
}

func (r *_nbiReplace) checkTerm(t *testing.T, invName string, msg *apc.LsoMsg, expect string, cond func(error) bool) {
	retry := *msg
	retry.ContinuationToken = ""
	for _, lsmsg := range []*apc.LsoMsg{msg, &retry} {
		token := lsmsg.ContinuationToken
		_, err := r.list(lsmsg, invName)
		tassert.Fatalf(t, cond(err), "listing %s (token %q): expecting %s, got: %v", msg.UUID, token, expect, err)
	}
}

func (r *_nbiReplace) create(t *testing.T, invName string) {
	msg := &apc.CreateNBIMsg{
		Name:          invName,
		LsoMsg:        apc.LsoMsg{Prefix: r.m.prefix, Props: apc.GetPropsName, PageSize: 1},
		NamesPerChunk: 4,
		Force:         true,
	}
	// TODO: share the inventory create-and-wait code with lsoMode.prepare.
	xid, err := api.CreateNBI(r.bp, r.m.bck, msg)
	tassert.CheckFatal(t, err)
	wargs := xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
	status, err := api.WaitForXactionIC(r.bp, &wargs)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, status.IsFinished() && !status.IsAborted() && status.ErrMsg == "",
		"create inventory %q did not complete successfully: %s", invName, cos.MustMarshal(status))
}

func (r *_nbiReplace) listAcross(t *testing.T, invName string, change func()) error {
	msg := r.lsmsg()
	lst, err := r.list(msg, invName)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, lst.ContinuationToken != "", "expecting more than one page")
	change()
	for err == nil && lst.ContinuationToken != "" {
		lst, err = r.list(msg, invName)
	}
	tassert.Fatalf(t, err != nil, "listing of inventory %q completed with no error", invName)
	tlog.Logfln("listing %q: %v", invName, err)
	return err
}

func (r *_nbiReplace) listAll(t *testing.T, invName string) {
	var (
		msg = r.lsmsg()
		n   int
	)
	for {
		lst, err := r.list(msg, invName)
		tassert.CheckFatal(t, err)
		n += len(lst.Entries)
		if lst.ContinuationToken == "" {
			break
		}
	}
	tassert.Fatalf(t, n == r.m.num, "inventory %q: expected %d names, got %d", invName, r.m.num, n)
}

// (local deployment)
func (r *_nbiReplace) sysObjName(t *testing.T, invName string) string {
	initMountpaths(t, r.bp.URL)
	bck := r.m.bck
	if bck.IsRemoteAIS() {
		bck.Ns.UUID = tools.RemoteCluster.UUID
	}
	return meta.CloneBck(&bck).SysObjName(invName)
}

func (r *_nbiReplace) corrupt(t *testing.T, invName, xattr string, all bool) {
	var (
		sysBck  = meta.SysBckNBI().Bucket()
		objName = r.sysObjName(t, invName)
	)
	for _, tsi := range tools.GetClusterMap(t, r.bp.URL).Tmap {
		fqn := fntlTargetFQN(t, r.bp, tsi, *sysBck, objName)
		tassert.CheckFatal(t, fs.SetXattr(fqn, xattr, []byte("corrupted")))
		if !all {
			return
		}
	}
}

func (r *_nbiReplace) chunks(t *testing.T, invName string) (fqns []string) {
	var (
		sysBck  = meta.SysBckNBI().Bucket()
		objName = r.sysObjName(t, invName)
	)
	for _, mi := range fs.GetAvail() {
		matches, err := filepath.Glob(mi.MakePathFQN(sysBck, fs.ChunkCT, objName) + ".*")
		tassert.CheckFatal(t, err)
		fqns = append(fqns, matches...)
	}
	return fqns
}

func _lsoNames(entries []*cmn.LsoEnt) []string {
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name
	}
	return names
}

func _nbiIniCln(t *testing.T, bck cmn.Bck) {
	if !bck.IsRemote() {
		return
	}
	proxyURL := tools.GetPrimaryURL()
	t.Cleanup(func() {
		tools.EvictRemoteBucket(t, proxyURL, bck, false /*keepMD*/)
	})
}
