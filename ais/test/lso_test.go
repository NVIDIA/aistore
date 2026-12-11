// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"path"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

// Inventories are built on the first list after provisioning, never between pages.
// Requests are cloned; callers advance pagination explicitly from the returned page.
// NBI assertions use snapshot metadata; regular listing assertions may check live cache state.
type lsoMode struct {
	nbi         bool
	invName     string
	inventories cos.StrSet
}

// Run both modes when the dataset and target membership stay fixed during listing.
func runLsoModes(t *testing.T, bck cmn.Bck, test func(*testing.T, *lsoMode)) {
	t.Helper()
	if !bck.IsRemote() {
		test(t, &lsoMode{})
		return
	}
	for _, tc := range []struct {
		name string
		nbi  bool
	}{
		{name: "regular"},
		{name: "nbi", nbi: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode := &lsoMode{nbi: tc.nbi}
			if mode.nbi {
				mode.invName = "lso-parity-" + cos.GenTie()
				mode.inventories = make(cos.StrSet)
			}
			test(t, mode)
		})
	}
}

func runLsoProviderTests(t *testing.T, test func(*testing.T, *meta.Bck, *lsoMode)) {
	t.Helper()
	runProviderTests(t, func(t *testing.T, bck *meta.Bck) {
		runLsoModes(t, bck.Clone(), func(t *testing.T, mode *lsoMode) {
			test(t, bck, mode)
		})
	})
}

func (mode *lsoMode) prepare(t *testing.T, bp api.BaseParams, bck cmn.Bck, msg *apc.LsoMsg, args api.ListArgs) (*apc.LsoMsg, api.ListArgs) {
	t.Helper()
	if msg == nil {
		msg = &apc.LsoMsg{}
	} else {
		msg = msg.Clone()
	}
	if !mode.nbi {
		return msg, args
	}
	name := mode.invName
	key := string(bck.MakeUname(name))
	if !mode.inventories.Contains(key) {
		// Do not replace an unrelated inventory on a caller-supplied remote bucket.
		infos, err := api.GetNBI(bp, bck, "")
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(infos) == 0, "bucket %s already has an inventory; NBI listing tests require no pre-existing inventory", bck.Cname(""))
		create := &apc.CreateNBIMsg{Name: name, NamesPerChunk: 17}
		create.Props = strings.Join(apc.GetPropsAll, ",")
		t.Cleanup(func() {
			delete(mode.inventories, key)
			err := api.DestroyNBI(bp, bck, name)
			if !cmn.IsErrHTTPNotFound(err) {
				tassert.CheckError(t, err)
			}
		})
		// TODO: share the inventory create-and-wait code with _nbiReplace.create.
		xid, err := api.CreateNBI(bp, bck, create)
		tassert.CheckFatal(t, err)
		wargs := &xact.ArgsMsg{ID: xid, Kind: apc.ActCreateNBI, Timeout: nbiCreateTimeout}
		status, err := api.WaitForXactionIC(bp, wargs)
		if err != nil {
			// Stop a timed-out build before cleanup removes its partial inventory.
			tassert.CheckError(t, api.AbortXaction(bp, wargs))
			tassert.CheckError(t, api.WaitForXaction(bp, wargs))
		}
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, status.IsFinished() && !status.IsAborted() && status.ErrMsg == "", "inventory creation failed: %+v", status)
		mode.inventories.Set(key)
	}
	msg.SetFlag(apc.LsNBI)
	args.Header = args.Header.Clone()
	if args.Header == nil {
		args.Header = make(http.Header)
	}
	args.Header.Set(apc.HdrInvName, name)
	return msg, args
}

func (mode *lsoMode) list(t *testing.T, bp api.BaseParams, bck cmn.Bck, msg *apc.LsoMsg, args api.ListArgs) (*cmn.LsoRes, error) {
	t.Helper()
	msg, args = mode.prepare(t, bp, bck, msg, args)
	return api.ListObjects(bp, bck, msg, args)
}

func (mode *lsoMode) checkCount(t *testing.T, bp api.BaseParams, bck cmn.Bck, msg *apc.LsoMsg, args api.ListArgs, expected int) {
	t.Helper()
	lst, err := mode.list(t, bp, bck, msg, args)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, len(lst.Entries) == expected, "number of listed objects (%d) is different from expected (%d)", len(lst.Entries), expected)
}

func (mode *lsoMode) page(t *testing.T, bp api.BaseParams, bck cmn.Bck, msg *apc.LsoMsg) (*cmn.LsoRes, error) {
	t.Helper()
	msg, args := mode.prepare(t, bp, bck, msg, api.ListArgs{})
	return api.ListObjectsPage(bp, bck, msg, args)
}

func TestLso(t *testing.T) {
	type objEntry struct {
		name string
		size int64
	}

	var (
		iterations  = 10
		workerCount = 10
		dirLen      = 10

		bck = cmn.Bck{
			Name:     t.Name() + "Bucket-" + cos.GenTie(),
			Provider: apc.AIS,
			Ns:       genBucketNs(),
		}
		wg = &sync.WaitGroup{}

		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	if testing.Short() {
		iterations = 3
	}

	tests := []struct {
		pageSize int64
	}{
		{pageSize: 0},
		{pageSize: 2000},
		{pageSize: rand.Int64N(15000)},
	}

	for _, test := range tests {
		var name string
		if test.pageSize == 0 {
			name = "pagesize:default"
		} else {
			name += "pagesize:" + strconv.FormatUint(uint64(test.pageSize), 10)
		}
		t.Run(name, func(t *testing.T) {
			var (
				objs     sync.Map
				prefixes sync.Map
			)

			tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

			p := bck.DefaultProps(initialClusterConfig)

			totalObjects := 0
			for iter := 1; iter <= iterations; iter++ {
				tlog.Logfln("listing iteration: %d/%d (total_objs: %d)", iter, iterations, totalObjects)
				objectCount := rand.IntN(800) + 1010
				totalObjects += objectCount
				for wid := range workerCount {
					wg.Add(1)
					go func(wid int) {
						defer wg.Done()
						objectSize := int64(rand.IntN(256) + 20)
						objDir := tools.RandomObjDir(dirLen, 5)
						objectsToPut := objectCount / workerCount
						if wid == workerCount-1 { // last worker puts leftovers
							objectsToPut += objectCount % workerCount
						}
						objNames := tools.PutRR(t, baseParams, objectSize, p.Cksum.Type, bck, objDir, objectsToPut)
						for _, objName := range objNames {
							objs.Store(objName, objEntry{
								name: objName,
								size: objectSize,
							})
						}

						if objDir != "" {
							prefixes.Store(objDir, objectsToPut)
						}
					}(wid)
				}
				wg.Wait()

				// Confirm PUTs by listing objects.
				msg := &apc.LsoMsg{PageSize: test.pageSize}
				msg.AddProps(apc.GetPropsChecksum, apc.GetPropsAtime, apc.GetPropsVersion, apc.GetPropsCopies, apc.GetPropsSize)
				lst, err := api.ListObjects(baseParams, bck, msg, api.ListArgs{})
				tassert.CheckFatal(t, err)

				if lst.ContinuationToken != "" {
					t.Errorf("continuation token was unexpectedly set to: %s", lst.ContinuationToken)
				}

				empty := &cmn.LsoEnt{}
				for _, en := range lst.Entries {
					e, exists := objs.Load(en.Name)
					if !exists {
						t.Errorf("failed to locate %s", bck.Cname(en.Name))
						continue
					}

					obj := e.(objEntry)
					if obj.size != en.Size {
						t.Errorf(
							"sizes do not match for object %s, expected: %d, got: %d",
							obj.name, obj.size, en.Size,
						)
					}

					if en.Version == empty.Version {
						t.Errorf("%s version is empty (not set)", bck.Cname(en.Name))
					} else if en.Checksum == empty.Checksum ||
						en.Atime == empty.Atime ||
						en.Flags == empty.Flags ||
						en.Copies == empty.Copies {
						t.Errorf("some fields of %s are empty (not set): %#v", bck.Cname(en.Name), en)
					}
				}

				// Check if names in the entries are unique.
				objs.Range(func(key, _ any) bool {
					objName := key.(string)
					i := sort.Search(len(lst.Entries), func(i int) bool {
						return lst.Entries[i].Name >= objName
					})
					if i == len(lst.Entries) || lst.Entries[i].Name != objName {
						t.Errorf("object %s was not found in the result of bucket listing", objName)
					}
					return true
				})

				if len(lst.Entries) != totalObjects {
					t.Fatalf("actual objects %d, expected: %d", len(lst.Entries), totalObjects)
				}

				// Check listing bucket with predefined prefix.
				prefixes.Range(func(key, value any) bool {
					prefix := key.(string)
					expectedObjCount := value.(int)

					msg := &apc.LsoMsg{
						Prefix: prefix,
					}
					lst, err = api.ListObjects(baseParams, bck, msg, api.ListArgs{})
					tassert.CheckFatal(t, err)

					if expectedObjCount != len(lst.Entries) {
						t.Errorf(
							"(prefix: %s), actual objects %d, expected: %d",
							prefix, len(lst.Entries), expectedObjCount,
						)
					}

					for _, en := range lst.Entries {
						if !strings.HasPrefix(en.Name, prefix) {
							t.Errorf("object %q does not have expected prefix: %q", en.Name, prefix)
						}
					}
					return true
				})
			}
		})
	}
}

func TestLsoRemoteBucketVersions(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, RemoteBck: true, Bck: cliBck})
	p, err := api.HeadBucket(tools.BaseAPIParams(), cliBck, false /* don't add */)
	tassert.CheckFatal(t, err)
	if !p.Versioning.Enabled {
		t.Skipf("%s requires a remote bucket with enabled versioning", t.Name())
	}
	runLsoModes(t, cliBck, func(t *testing.T, mode *lsoMode) {
		if mode.nbi && cliBck.Provider == apc.AWS {
			setBucketFeatures(t, cliBck, p, p.Features|feat.S3ListObjectVersions)
		}
		testLsoRemoteBucketVersions(t, mode)
	})
}

func testLsoRemoteBucketVersions(t *testing.T, mode *lsoMode) {
	var (
		m = ioContext{
			t:        t,
			bck:      cliBck,
			num:      50,
			fileSize: 128,
			prefix:   trand.String(6) + "-",
		}
		baseParams = tools.BaseAPIParams()
	)

	m.init(true /*cleanup*/)

	m.puts()

	tlog.Logfln("Listing %q objects", m.bck.String())
	msg := &apc.LsoMsg{Prefix: m.prefix}
	msg.AddProps(apc.GetPropsVersion, apc.GetPropsSize)
	bckObjs, err := mode.list(t, baseParams, m.bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	tlog.Logfln("Checking %q object versions [total: %d]", m.bck.String(), len(bckObjs.Entries))
	for _, en := range bckObjs.Entries {
		tassert.Errorf(t, en.Size != 0, "object %s does not have size", en.Name)
		tassert.Errorf(t, en.Version != "", "object %s does not have version", en.Name)
	}
}

// Minimalistic list objects test to check that everything works correctly.
func TestLsoSmoke(t *testing.T) {
	runLsoProviderTests(t, func(t *testing.T, bck *meta.Bck, mode *lsoMode) {
		var (
			baseParams = tools.BaseAPIParams()
			m          = ioContext{
				t:                   t,
				num:                 100,
				bck:                 bck.Clone(),
				deleteRemoteBckObjs: true,
				fileSize:            5 * cos.KiB,
			}

			iters = 5
			msg   = &apc.LsoMsg{PageSize: 10}
		)

		m.init(true /*cleanup*/)
		m.puts()

		// Run couple iterations to see that we get deterministic results.
		tlog.Logfln("run %d list objects iterations", iters)
		for iter := range iters {
			lst, err := mode.list(t, baseParams, m.bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			tassert.Errorf(
				t, len(lst.Entries) == m.num,
				"unexpected number of entries (got: %d, expected: %d) on iter: %d",
				len(lst.Entries), m.num, iter,
			)
		}
	})
}

func TestLsoGoBack(t *testing.T) {
	runLsoProviderTests(t, func(t *testing.T, bck *meta.Bck, mode *lsoMode) {
		var (
			baseParams = tools.BaseAPIParams()
			m          = ioContext{
				t:        t,
				num:      2000,
				bck:      bck.Clone(),
				fileSize: 128,
			}

			msg = &apc.LsoMsg{PageSize: 50}
		)

		if !bck.IsAIS() {
			m.num = 300
		}

		m.init(true /*cleanup*/)
		m.puts()
		if m.bck.IsRemote() {
			defer m.del()
		}
		var (
			tokens          []string
			entries         cmn.LsoEntries
			expectedEntries cmn.LsoEntries
		)
		tlog.Logln("listing couple pages to move iterator on targets")
		for range m.num / int(msg.PageSize) {
			tokens = append(tokens, msg.ContinuationToken)
			objPage, err := mode.page(t, baseParams, m.bck, msg)
			tassert.CheckFatal(t, err)
			msg.UUID, msg.ContinuationToken = objPage.UUID, objPage.ContinuationToken
			expectedEntries = append(expectedEntries, objPage.Entries...)
		}

		tlog.Logln("list bucket's content in reverse order")

		for i := len(tokens) - 1; i >= 0; i-- {
			msg.ContinuationToken = tokens[i]
			objPage, err := mode.page(t, baseParams, m.bck, msg)
			tassert.CheckFatal(t, err)
			entries = append(entries, objPage.Entries...)
		}

		cmn.SortLso(entries)
		cmn.SortLso(expectedEntries)

		tassert.Fatalf(
			t, len(expectedEntries) == m.num,
			"unexpected number of expected entries (got: %d, expected: %d)",
			len(expectedEntries), m.num,
		)

		tassert.Fatalf(
			t, len(entries) == len(expectedEntries),
			"unexpected number of entries (got: %d, expected: %d)",
			len(entries), len(expectedEntries),
		)

		for idx := range expectedEntries {
			tassert.Errorf(
				t, entries[idx].Name == expectedEntries[idx].Name,
				"unexpected en (got: %q, expected: %q)",
				entries[idx].Name, expectedEntries[idx].Name,
			)
		}
	})
}

func TestLsoRerequestPage(t *testing.T) {
	runLsoProviderTests(t, func(t *testing.T, bck *meta.Bck, mode *lsoMode) {
		var (
			baseParams = tools.BaseAPIParams()
			m          = ioContext{
				t:                   t,
				bck:                 bck.Clone(),
				deleteRemoteBckObjs: true,
				num:                 500,
				fileSize:            128,
			}
			rerequests = 5
		)

		if !bck.IsAIS() {
			m.num = 50
		}

		m.init(true /*cleanup*/)
		m.puts()
		if m.bck.IsRemote() {
			defer m.del()
		}
		var (
			err error
			lst *cmn.LsoRes

			totalCnt = 0
			msg      = &apc.LsoMsg{PageSize: 10}
		)
		tlog.Logln("starting rerequesting routine...")
		for {
			prevToken := msg.ContinuationToken
			for range rerequests {
				msg.ContinuationToken = prevToken
				request := msg.Clone()
				lst, err = mode.page(t, baseParams, m.bck, msg)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, reflect.DeepEqual(msg, request), "listing fixture modified the caller's request")
				msg.UUID, msg.ContinuationToken = lst.UUID, lst.ContinuationToken
			}
			totalCnt += len(lst.Entries)
			if lst.ContinuationToken == "" {
				break
			}
		}
		tassert.Fatalf(
			t, totalCnt == m.num,
			"unexpected total number of objects (got: %d, expected: %d)", totalCnt, m.num,
		)
	})
}

func checkLsoPages(t *testing.T, bp api.BaseParams, bck cmn.Bck, expCnt int, flags uint64, pageSizes []int64) {
	t.Helper()
	for _, pageSize := range pageSizes {
		var (
			numPages int
			names    = make(cos.StrSet, expCnt)
			msg      = &apc.LsoMsg{PageSize: pageSize, Flags: flags}
		)
		for {
			lst, err := api.ListObjectsPage(bp, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			numPages++
			for _, en := range lst.Entries {
				tassert.Fatalf(t, !names.Contains(en.Name), "page-size %d: %q listed twice", pageSize, en.Name)
				names.Set(en.Name)
			}
			if lst.ContinuationToken == "" {
				break
			}
		}
		expPages := max(1, (expCnt+int(pageSize)-1)/int(pageSize))
		tassert.Errorf(t, numPages == expPages,
			"page-size %d: unexpected number of pages (got: %d, expected: %d)", pageSize, numPages, expPages)
		tassert.Errorf(t, len(names) == expCnt,
			"page-size %d: unexpected total number of objects (got: %d, expected: %d)", pageSize, len(names), expCnt)
	}
}

func TestLsoRecursiveResizedRetry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags uint64
	}{
		{"local", 0},
		{"remote-cached", apc.LsCached},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testLsoRecursiveResizedRetry(t, tc.flags)
		})
	}
}

func testLsoRecursiveResizedRetry(t *testing.T, flags uint64) {
	bck := cmn.Bck{Name: trand.String(15), Provider: apc.AIS}
	if flags == apc.LsCached {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
		bck.Ns.UUID = tools.RemoteCluster.UUID
	}
	m := ioContext{t: t, bck: bck, num: 64, fileSize: 128, skipRemoteEvict: true}
	m.init(false)
	tools.CreateBucket(t, m.proxyURL, bck, nil, true)
	m.puts()
	slices.Sort(m.objNames)
	bp := tools.BaseAPIParams(m.proxyURL)
	msg := &apc.LsoMsg{Flags: flags, PageSize: 1}
	first, err := api.ListObjectsPage(bp, bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(first.Entries) == 1 && first.ContinuationToken == m.objNames[0], "unexpected first page")
	retry := msg.Clone()
	second, err := api.ListObjectsPage(bp, bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(second.Entries) == 1 && second.Entries[0].Name == m.objNames[1], "unexpected second page")

	// Restart page two at the same marker. The remaining 63 objects fill three pages exactly.
	retry.PageSize = 21
	for offset := 1; offset < m.num; offset += 21 {
		page, err := api.ListObjectsPage(bp, bck, retry, api.ListArgs{})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(page.Entries) == 21, "at offset %d: requested %d entries, got %d (next token %q)",
			offset, retry.PageSize, len(page.Entries), page.ContinuationToken)
		for i, en := range page.Entries {
			tassert.Fatalf(t, en.Name == m.objNames[offset+i], "got %q, expected %q", en.Name, m.objNames[offset+i])
		}
		wantToken := ""
		if offset+21 < m.num {
			wantToken = m.objNames[offset+20]
		}
		tassert.Fatalf(t, page.ContinuationToken == wantToken, "got token %q, expected %q", page.ContinuationToken, wantToken)
	}
}

func TestLsoExactPageBoundary(t *testing.T) {
	var (
		bp = tools.BaseAPIParams()
		m  = ioContext{
			t:        t,
			num:      120,
			fileSize: 128,
		}
	)

	m.init(true /*cleanup*/)

	tools.CreateBucket(t, m.proxyURL, m.bck, nil, true /*cleanup*/)
	m.puts()

	// 120, 60, 30 divide the total evenly - the last page is full _and_ final;
	// 50 and 7 leave a partial last page (20 and 1 entries respectively)
	checkLsoPages(t, bp, m.bck, m.num, 0, []int64{int64(m.num), int64(m.num) / 2, int64(m.num) / 4, 50, 7})
}

func TestLsoLocalPageSizeLimit(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})
	m := ioContext{t: t, num: apc.MaxPageSizeAIS + 3, fileSize: 128}
	m.init(false /* cleanup */)
	tools.CreateBucket(t, m.proxyURL, m.bck, nil, true /* cleanup */)
	m.puts()

	msg := &apc.LsoMsg{Props: apc.GetPropsName}
	checkLsoPageSizeLimit(t, tools.BaseAPIParams(m.proxyURL), m.bck, msg, api.ListArgs{}, m.objNames)
}

func TestLsoRemotePageSizeLimit(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true, Long: true})
	m := ioContext{
		t: t, num: apc.MaxPageSizeAIS + 3, fileSize: 128, skipRemoteEvict: true,
		bck: cmn.Bck{Name: "lso-page-size-" + cos.GenTie(), Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID}},
	}
	m.init(false)
	tools.CreateBucket(t, m.proxyURL, m.bck, nil, true)
	m.puts()

	bp := tools.BaseAPIParams(m.proxyURL)
	t.Run("cached", func(t *testing.T) {
		msg := &apc.LsoMsg{Props: apc.GetPropsName, Flags: apc.LsCached}
		checkLsoPageSizeLimit(t, bp, m.bck, msg, api.ListArgs{}, m.objNames)
	})
	t.Run("nbi", func(t *testing.T) {
		mode := lsoMode{nbi: true, invName: "inv-" + cos.GenTie(), inventories: make(cos.StrSet)}
		msg, args := mode.prepare(t, bp, m.bck, &apc.LsoMsg{Props: apc.GetPropsName}, api.ListArgs{})
		checkLsoPageSizeLimit(t, bp, m.bck, msg, args, m.objNames)
	})
}

func checkLsoPageSizeLimit(t *testing.T, bp api.BaseParams, bck cmn.Bck, template *apc.LsoMsg, args api.ListArgs, names []string) {
	t.Helper()
	const limit = apc.MaxPageSizeAIS
	slices.Sort(names)

	for _, tc := range []struct {
		name     string
		pageSize int64
		want     int
	}{
		{name: "default", want: limit},
		{name: "below-limit", pageSize: limit - 1, want: limit - 1},
		{name: "at-limit", pageSize: limit, want: limit},
		{name: "above-limit", pageSize: limit * 2, want: limit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := template.Clone()
			msg.PageSize = tc.pageSize
			seen := 0
			for _, want := range []int{tc.want, len(names) - tc.want} {
				page, err := api.ListObjectsPage(bp, bck, msg, args)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, len(page.Entries) == want, "expected %d entries, got %d", want, len(page.Entries))
				for _, entry := range page.Entries {
					tassert.Fatalf(t, entry.Name == names[seen], "entry %d: expected %q, got %q", seen, names[seen], entry.Name)
					seen++
				}
				token := ""
				if seen < len(names) {
					token = names[seen-1]
				}
				tassert.Fatalf(t, page.ContinuationToken == token, "expected continuation token %q, got %q", token, page.ContinuationToken)
			}
		})
	}
}

// n-way mirrored bucket: the copies live on other mountpaths of the same target.
func TestLsoExactPageBoundaryMirrored(t *testing.T) {
	const copies = 3

	tools.CheckSkip(t, &tools.SkipTestArgs{MinMountpaths: copies})

	var (
		bp = tools.BaseAPIParams()
		m  = ioContext{
			t:          t,
			num:        120,
			fileSize:   128,
			chunksConf: &ioCtxChunksConf{}, // mirroring requires monolithic objects
		}
		props = &cmn.BpropsToSet{
			Mirror: &cmn.MirrorConfToSet{
				Enabled: apc.Ptr(true),
				Copies:  apc.Ptr[int64](copies),
			},
		}
	)

	m.init(true /*cleanup*/)

	tools.CreateBucket(t, m.proxyURL, m.bck, props, true /*cleanup*/)
	m.puts()

	xargs := xact.ArgsMsg{Kind: apc.ActPutCopies, Bck: m.bck, Timeout: tools.RebalanceTimeout}
	api.WaitForXaction(bp, &xargs)
	m.ensureNumCopies(bp, copies, false /*greaterOk*/)

	checkLsoPages(t, bp, m.bck, m.num, 0, []int64{int64(m.num), int64(m.num) / 2, int64(m.num) / 4})
}

// The proxy merges what every target reports.
func TestLsoPageBoundaryDistribution(t *testing.T) {
	var (
		bp   = tools.BaseAPIParams()
		smap = tools.GetClusterMap(t, tools.GetPrimaryURL())
		nat  = smap.CountActiveTs()
	)

	tests := []struct {
		name      string
		num       int
		pageSizes []int64
	}{
		{name: "empty_bucket", num: 0, pageSizes: []int64{1, 10}},
		{name: "single_object", num: 1, pageSizes: []int64{1, 2, 10}},
		{name: "fewer_objects_than_targets", num: max(1, nat-1), pageSizes: []int64{1, 2}},
		{name: "one_object_per_target", num: nat, pageSizes: []int64{1, int64(nat)}},
		{name: "page_size_one", num: 20, pageSizes: []int64{1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m := ioContext{t: t, num: test.num, fileSize: 128}
			m.init(true /*cleanup*/)

			tools.CreateBucket(t, m.proxyURL, m.bck, nil, true /*cleanup*/)
			if test.num > 0 {
				m.puts()
			}

			checkLsoPages(t, bp, m.bck, test.num, 0, test.pageSizes)
		})
	}
}

// Objects that were PUT while a target was in maintenance become misplaced when it rejoins.
func TestLsoMisplacedPagination(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, MinTargets: 3})

	var (
		bp = tools.BaseAPIParams()
		m  = ioContext{
			t:        t,
			num:      120,
			fileSize: 128,
		}
		pageSizes = []int64{120, 60, 30}
	)

	m.initAndSaveState(true /*cleanup*/)

	config := tools.GetClusterConfig(t)
	t.Cleanup(func() {
		tools.SetClusterConfig(t, cos.StrKVs{"rebalance.enabled": strconv.FormatBool(config.Rebalance.Enabled)})
	})
	tools.DisableRebalance(t)

	target := m.startMaintenanceNoRebalance()
	t.Cleanup(func() {
		smap := tools.GetClusterMap(t, m.proxyURL)
		if tsi := smap.GetNode(target.ID()); tsi != nil && tsi.InMaintOrDecomm() {
			_, err := stopMaintenanceRetry(t, bp, &apc.ActValRmNode{DaemonID: target.ID()})
			tassert.CheckError(t, err)
		}
	})

	tools.CreateBucket(t, m.proxyURL, m.bck, nil, true /*cleanup*/)
	m.puts()

	rebID := m.stopMaintenance(target)
	tassert.Fatalf(t, rebID == "", "rebalance %q started - misplaced objects would be repaired mid-listing", rebID)
	m.waitAndCheckCluState()

	// apc.LsMissing: misplaced objects included, so the count is known exactly
	checkLsoPages(t, bp, m.bck, m.num, apc.LsMissing, pageSizes)

	// default: misplaced objects are filtered out
	placed := -1
	for _, pageSize := range pageSizes {
		var (
			cnt   int
			names = make(cos.StrSet, m.num)
			msg   = &apc.LsoMsg{PageSize: pageSize}
		)
		for {
			lst, err := api.ListObjectsPage(bp, m.bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			for _, en := range lst.Entries {
				tassert.Fatalf(t, !names.Contains(en.Name), "page-size %d: %q listed twice", pageSize, en.Name)
				names.Set(en.Name)
			}
			cnt = len(names)
			if lst.ContinuationToken == "" {
				break
			}
		}
		tassert.Fatalf(t, cnt <= m.num, "page-size %d: listed %d objects, bucket has %d", pageSize, cnt, m.num)
		if placed < 0 {
			placed = cnt
			tlog.Logfln("%s: %d of %d objects properly placed", m.bck.Cname(""), placed, m.num)
		}
		tassert.Errorf(t, cnt == placed,
			"page-size %d: unexpected total number of objects (got: %d, expected: %d)", pageSize, cnt, placed)
	}
}

func TestLsoStartAfter(t *testing.T) {
	runLsoProviderTests(t, func(t *testing.T, bck *meta.Bck, mode *lsoMode) {
		var (
			baseParams = tools.BaseAPIParams()
			m          = ioContext{
				t:        t,
				num:      200,
				bck:      bck.Clone(),
				fileSize: 128,
				prefix:   trand.String(8) + "/",
			}
		)

		if !bck.IsAIS() {
			m.num = 20
		}

		m.init(true /*cleanup*/)
		m.puts()
		if m.bck.IsRemote() {
			defer m.del()
		}
		lst, err := mode.list(t, baseParams, m.bck, &apc.LsoMsg{Prefix: m.prefix}, api.ListArgs{})
		tassert.CheckFatal(t, err)

		middleObjName := lst.Entries[m.num/2-1].Name
		tlog.Logfln("start listing bucket after: %q...", middleObjName)

		msg := &apc.LsoMsg{Prefix: m.prefix, PageSize: 10, StartAfter: middleObjName}
		lst, err = mode.list(t, baseParams, m.bck, msg, api.ListArgs{})

		switch {
		case mode.nbi || bck.IsAIS() || bck.IsRemoteS3() || bck.IsRemoteGCP():
			tassert.CheckFatal(t, err)
			tassert.Errorf(
				t, len(lst.Entries) == m.num/2,
				"unexpected number of entries (got: %d, expected: %d)",
				len(lst.Entries), m.num/2,
			)
		case err != nil:
			herr := cmn.AsErrHTTP(err)
			tlog.Logfln("Error is expected here, got %q", herr)
		default:
			tassert.Errorf(t, false, "expected an error, got nil")
		}
	})
}

// start-after w/ no recursion (S3 delimiter): skip directories with no names past start-after
// - ais:// bucket (A-flow)
// - optional: s3:// or gs:// cliBck (R-flow)
func TestLsoStartAfterNoRecursion(t *testing.T) {
	t.Run("ais", func(t *testing.T) {
		bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		tools.CreateBucket(t, tools.RandomProxyURL(t), bck, nil, true /*cleanup*/)
		testLsoStartAfterNoRecursion(t, bck, &lsoMode{})
	})
	for _, provider := range []string{apc.AWS, apc.GCP} {
		t.Run(apc.ToScheme(provider), func(t *testing.T) {
			tools.CheckSkip(t, &tools.SkipTestArgs{RequiredCloudProvider: provider, Bck: cliBck})
			runLsoModes(t, cliBck, func(t *testing.T, mode *lsoMode) {
				testLsoStartAfterNoRecursion(t, cliBck, mode)
			})
		})
	}
}

func testLsoStartAfterNoRecursion(t *testing.T, bck cmn.Bck, mode *lsoMode) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		remote     = bck.IsRemote()
		base       = trand.String(8)
		dirs       = []string{"a", "b", "c"}

		top = ioContext{t: t, bck: bck, num: 10, prefix: base + "/", fileSize: cos.KiB, fixedSize: true}
		sub = make([]ioContext, len(dirs))
	)
	top.init(remote) // cleanup (remote): delete all under base/
	top.puts()
	for i, d := range dirs {
		sub[i] = ioContext{t: t, bck: bck, num: 4, prefix: base + "/" + d + "/", fileSize: cos.KiB, fixedSize: true,
			skipRemoteEvict: true}
		sub[i].init(false /*cleanup*/)
		sub[i].puts()
	}

	// start after the first name in "b/": skip "a/" and "b/"
	bnames := append([]string(nil), sub[1].objNames...)
	sort.Strings(bnames)
	after := bnames[0]
	expected := map[string]bool{base + "/c/": true}
	for _, name := range top.objNames {
		if name > after {
			expected[name] = true
		}
	}

	msg := &apc.LsoMsg{Prefix: base + "/", Flags: apc.LsNoRecursion, StartAfter: after}
	lst, err := mode.list(t, baseParams, bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	got := make(map[string]bool, len(lst.Entries))
	for _, en := range lst.Entries {
		got[en.Name] = true
		tassert.Fatalf(t, expected[en.Name], "unexpected entry %q (start-after %q)", en.Name, after)
	}
	for name := range expected {
		tassert.Fatalf(t, got[name], "missing entry %q (start-after %q)", name, after)
	}

	tlog.Logfln("start-after %q: listed %d entries", after, len(lst.Entries))
}

// Page boundaries after an object marker, with and without a directory delimiter.
func TestLsoStartAfterPages(t *testing.T) {
	t.Run("ais", func(t *testing.T) {
		bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		tools.CreateBucket(t, tools.RandomProxyURL(t), bck, nil, true /*cleanup*/)
		testLsoStartAfterPages(t, bck, &lsoMode{})
	})
	for _, provider := range []string{apc.AWS, apc.GCP} {
		t.Run(apc.ToScheme(provider), func(t *testing.T) {
			tools.CheckSkip(t, &tools.SkipTestArgs{RequiredCloudProvider: provider, Bck: cliBck})
			runLsoModes(t, cliBck, func(t *testing.T, mode *lsoMode) {
				testLsoStartAfterPages(t, cliBck, mode)
			})
		})
	}
}

func testLsoStartAfterPages(t *testing.T, bck cmn.Bck, mode *lsoMode) {
	var (
		bp     = tools.BaseAPIParams()
		prefix = trand.String(8) + "/"
	)
	for _, key := range []string{"a/1", "b/1", "b/2", "c", "d/1", "e"} {
		name := prefix + key
		_, err := api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: name, Reader: readers.NewBytes([]byte("x"))})
		tassert.CheckFatal(t, err)
		if bck.IsRemote() {
			t.Cleanup(func() { tassert.CheckError(t, api.DeleteObject(bp, bck, name)) })
		}
	}
	for _, tc := range []struct {
		after     string
		flags     uint64
		firstPage []string
	}{
		{after: "b/2", firstPage: []string{prefix + "c", prefix + "d/1"}},
		// Without recursion, "b/" sorts before the marker "b/1" even though its child "b/2" sorts after it.
		{after: "b/1", flags: apc.LsNoRecursion, firstPage: []string{prefix + "c", prefix + "d/"}},
		// The backend can return "c" before "a/" and "b/". The proxy sorts the surviving entries.
		{after: "a/1", flags: apc.LsNoRecursion, firstPage: []string{prefix + "b/", prefix + "c", prefix + "d/"}},
	} {
		msg := &apc.LsoMsg{Prefix: prefix, StartAfter: prefix + tc.after, PageSize: int64(len(tc.firstPage)), Flags: tc.flags}
		for i, want := range [][]string{tc.firstPage, {prefix + "e"}} {
			page, err := mode.page(t, bp, bck, msg)
			tassert.CheckFatal(t, err)
			msg.UUID, msg.ContinuationToken = page.UUID, page.ContinuationToken
			names := _lsoNames(page.Entries)
			tassert.Fatalf(t, slices.Equal(names, want), "after %q page %d: got %q, expected %q", tc.after, i+1, names, want)
			tassert.Fatalf(t, (page.ContinuationToken != "") == (i == 0), "after %q page %d: unexpected continuation token", tc.after, i+1)
		}
	}
}

func TestLsoProps(t *testing.T) {
	runProviderTests(t, func(t *testing.T, bck *meta.Bck) {
		if bck.IsRemoteAIS() {
			// TestNbiRequestedProps covers inventory properties on remote AIS.
			t.Run("regular", func(t *testing.T) {
				testLsoProps(t, bck, &lsoMode{})
			})
			return
		}
		runLsoModes(t, bck.Clone(), func(t *testing.T, mode *lsoMode) {
			testLsoProps(t, bck, mode)
		})
	})
}

func testLsoProps(t *testing.T, bck *meta.Bck, mode *lsoMode) {
	var (
		baseParams = tools.BaseAPIParams()
		m          = ioContext{
			t:                   t,
			num:                 rand.IntN(5000) + 1000,
			bck:                 bck.Clone(),
			fileSize:            128,
			deleteRemoteBckObjs: true,
		}
		expectVersion = bck.IsAIS()
	)

	if !bck.IsAIS() {
		m.num = rand.IntN(250) + 100
	}

	m.init(true /*cleanup*/)
	m.puts()
	if m.bck.IsRemote() {
		t.Cleanup(func() { m.del() })

		s := "disabled"
		p, err := api.HeadBucket(baseParams, m.bck, false /* don't add */)
		tassert.CheckFatal(t, err)
		if p.Versioning.Enabled {
			s = "enabled"
			// TestLsoRemoteBucketVersions covers the opt-in S3 inventory versions.
			expectVersion = !mode.nbi || m.bck.RemoteBck().Provider != apc.AWS
		}
		tlog.Logfln("%s: versioning is %s", m.bck.Cname(""), s)
	}
	checkProps := func(props []string, f func(en *cmn.LsoEnt)) {
		msg := &apc.LsoMsg{PageSize: 100}
		msg.AddProps(props...)
		lst, err := mode.list(t, baseParams, m.bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)
		tassert.Errorf(
			t, len(lst.Entries) == m.num,
			"unexpected number of entries (got: %d, expected: %d)", len(lst.Entries), m.num,
		)
		for _, en := range lst.Entries {
			tassert.Errorf(t, en.Name != "", "name is not set")
			f(en)
		}
	}

	tlog.Logfln("trying empty (minimal) subset of props...")
	checkProps([]string{}, func(en *cmn.LsoEnt) {
		tassert.Errorf(t, en.Name != "", "name is not set")
		tassert.Errorf(t, en.Size != 0, "size is not set")

		tassert.Errorf(t, en.Atime == "", "atime is set")
		tassert.Errorf(t, en.Location == "", "target location is set %q", en.Location)
		tassert.Errorf(t, en.Copies == 0, "copies is set")
	})

	tlog.Logfln("trying ais-default subset of props...")
	checkProps(apc.GetPropsDefaultAIS, func(en *cmn.LsoEnt) {
		tassert.Errorf(t, en.Size != 0, "size is not set")
		tassert.Errorf(t, en.Checksum != "", "checksum is not set")
		if !mode.nbi {
			tassert.Errorf(t, en.Atime != "", "atime is not set")
		}

		tassert.Errorf(t, en.Location == "", "target location is set %q", en.Location)
		tassert.Errorf(t, en.Copies == 0, "copies is set")
	})

	tlog.Logfln("trying cloud-default subset of props...")
	checkProps(apc.GetPropsDefaultCloud, func(en *cmn.LsoEnt) {
		tassert.Errorf(t, en.Size != 0, "size is not set")
		tassert.Errorf(t, en.Checksum != "", "checksum is not set")
		if expectVersion {
			tassert.Errorf(t, en.Version != "", "version is not set")
		}
		tassert.Errorf(t, !m.bck.IsCloud() || en.Custom != "", "custom is not set")

		tassert.Errorf(t, en.Atime == "", "atime is set")
		tassert.Errorf(t, en.Copies == 0, "copies is set")
	})

	tlog.Logfln("trying specific subset of props...")
	checkProps(
		[]string{apc.GetPropsChecksum, apc.GetPropsVersion, apc.GetPropsCopies}, func(en *cmn.LsoEnt) {
			tassert.Errorf(t, en.Checksum != "", "checksum is not set")
			if expectVersion {
				tassert.Error(t, en.Version != "", "version is not set: "+m.bck.Cname(en.Name))
			}
			if !mode.nbi {
				tassert.Error(t, en.Copies > 0, "copies is not set")
			}

			tassert.Error(t, en.Atime == "", "atime is set")
			tassert.Errorf(t, en.Location == "", "target location is set %q", en.Location)
		})

	tlog.Logfln("trying small subset of props...")
	checkProps([]string{apc.GetPropsSize}, func(en *cmn.LsoEnt) {
		tassert.Errorf(t, en.Size != 0, "size is not set")

		tassert.Errorf(t, en.Atime == "", "atime is set")
		tassert.Errorf(t, en.Location == "", "target location is set %q", en.Location)
		tassert.Errorf(t, en.Copies == 0, "copies is set")
	})

	tlog.Logfln("trying all props...")
	checkProps(apc.GetPropsAll, func(en *cmn.LsoEnt) {
		tassert.Errorf(t, en.Size != 0, "size is not set")
		if expectVersion {
			tassert.Error(t, en.Version != "", "version is not set: "+m.bck.Cname(en.Name))
		}
		tassert.Errorf(t, en.Checksum != "", "checksum is not set")
		if !mode.nbi {
			tassert.Errorf(t, en.Atime != "", "atime is not set")
			tassert.Errorf(t, en.Location != "", "target location is not set [%#v]", en)
			tassert.Errorf(t, en.Copies != 0, "copies is not set")
		}
	})
}

// Runs remote list objects with `cached == true` (for both evicted and not evicted objects).
func TestLsoRemoteCached(t *testing.T) {
	var (
		baseParams = tools.BaseAPIParams()
		m          = ioContext{
			t:        t,
			bck:      cliBck,
			num:      rand.IntN(100) + 10,
			fileSize: 128,
			prefix:   "lso-remote-cached-" + cos.GenTie() + "/",
		}

		remoteVersioning bool
		s                = "disabled"
	)
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck})

	p, err := api.HeadBucket(baseParams, m.bck, false /* don't add */)
	tassert.CheckFatal(t, err)
	if remoteVersioning = p.Versioning.Enabled; remoteVersioning {
		s = "enabled"
	}
	tlog.Logfln("%s: versioning is %s", m.bck.Cname(""), s)

	m.init(true /*cleanup*/)

	for _, evict := range []bool{false, true} {
		tlog.Logfln("list remote objects with evict=%t", evict)
		m.remotePuts(false /*evict*/)
		if evict {
			m.evictWithWait()
		}

		msg := &apc.LsoMsg{Prefix: m.prefix, PageSize: 10, Flags: apc.LsCached}
		msg.AddProps(apc.GetPropsDefaultAIS...)
		msg.AddProps(apc.GetPropsVersion)

		lst, err := api.ListObjects(baseParams, m.bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)
		if evict {
			tassert.Errorf(
				t, len(lst.Entries) == 0,
				"unexpected number of entries (got: %d, expected: 0)", len(lst.Entries),
			)
		} else {
			tassert.Errorf(
				t, len(lst.Entries) == m.num,
				"unexpected number of entries (got: %d, expected: %d)", len(lst.Entries), m.num,
			)
			for _, en := range lst.Entries {
				tassert.Errorf(t, en.Name != "", "name is not set")
				tassert.Errorf(t, en.Size != 0, "size is not set")
				tassert.Errorf(t, en.Checksum != "", "checksum is not set")
				tassert.Errorf(t, en.Atime != "", "atime is not set")
				if remoteVersioning {
					tassert.Errorf(t, en.Version != "", "version is not set")
				}
				tassert.Errorf(t, en.Location == "", "target location is set %q", en.Location)
				tassert.Errorf(t, en.Copies == 0, "copies is set")
			}
		}
	}
}

// Runs remote list objects while a target goes into maintenance (every page must return).
// - check propagation before requesting the next page in a healthy cluster
// TODO -- FIXME: reject NBI continuation when a membership change makes an inventory shard unavailable.
// Completing an NBI listing across membership changes requires a full NBI durability feature.
func TestLsoRemoteMembershipChange(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, RemoteBck: true, Bck: cliBck, MinTargets: 3})

	const maxWait = 30 * time.Second
	var (
		baseParams = tools.BaseAPIParams()
		m          = ioContext{
			t:        t,
			bck:      cliBck,
			num:      50,
			fileSize: 128,
			prefix:   "lso-remote-membership-" + cos.GenTie() + "/",
		}
	)
	m.initAndSaveState(true /*cleanup*/)
	m.remotePuts(false /*evict*/)

	msg := &apc.LsoMsg{Prefix: m.prefix, PageSize: 2}
	msg.AddProps(apc.GetPropsDefaultAIS...)
	lst, err := api.ListObjectsPage(baseParams, m.bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, msg.ContinuationToken != "", "expecting more than one page")
	names := make([]string, 0, m.num)
	for _, en := range lst.Entries {
		names = append(names, en.Name)
	}

	// keep the designated (paging) target
	dt, err := m.smap.HrwTargetTask(msg.UUID)
	tassert.CheckFatal(t, err)
	var target *meta.Snode
	for _, tsi := range m.smap.Tmap {
		if tsi.ID() != dt.ID() && !tsi.InMaintOrDecomm() {
			target = tsi
			break
		}
	}
	tlog.Logfln("Put %s in maintenance (designated %s)", target.StringEx(), dt.StringEx())
	_, err = startMaintenanceRetry(t, baseParams, &apc.ActValRmNode{DaemonID: target.ID(), SkipRebalance: true})
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		rebID := m.stopMaintenance(target)
		m.waitAndCheckCluState()
		tools.WaitForRebalanceByID(t, baseParams, rebID)
	})

	// maintenance may return before metasync completes
	_, err = tools.WaitForClusterState(m.proxyURL, "maintenance Smap propagation", m.smap.Version,
		m.smap.CountActivePs(), m.smap.CountActiveTs()-1)
	tassert.CheckFatal(t, err)

	for _, nmap := range []meta.NodeMap{m.smap.Pmap, m.smap.Tmap} {
		for _, si := range nmap {
			nsmap, err := api.GetNodeClusterMap(baseParams, si.ID())
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, nsmap.InMaintOrDecomm(target.ID()), "%s: %s not in maintenance in %s",
				si.StringEx(), target.StringEx(), nsmap.StringEx())
		}
	}

	for page := 2; ; page++ {
		errCh := make(chan error, 1)
		go func() {
			lst, err := api.ListObjectsPage(baseParams, m.bck, msg, api.ListArgs{})
			if err == nil {
				for _, en := range lst.Entries {
					names = append(names, en.Name)
				}
			}
			errCh <- err
		}()
		select {
		case err = <-errCh:
		case <-time.After(maxWait):
			t.Fatalf("page %d did not return in %v", page, maxWait)
		}
		if err != nil || msg.ContinuationToken == "" {
			tlog.Logfln("page %d: %v", page, err)
			break
		}
	}
	if err != nil {
		tassert.Errorf(t, strings.Contains(err.Error(), "membership change"), "expecting membership change, got: %v", err)
	} else {
		expected := slices.Clone(m.objNames)
		slices.Sort(expected)
		tassert.Fatalf(t, slices.Equal(names, expected), "successful listing lost, duplicated, or reordered objects after membership change: got %d, expected %d", len(names), len(expected))
	}
}

// Aborts remote list objects between pages; continuation within lso.quiescent fails with ErrAborted
// (previous x-list still holds the transport endpoint; compare w/ TestLsoRemotePageFailure retry)
func TestLsoRemoteAbortContinuation(t *testing.T) {
	var (
		baseParams = tools.BaseAPIParams()
		m          = ioContext{
			t:        t,
			bck:      cliBck,
			num:      10,
			fileSize: 128,
			prefix:   "lso-remote-abort-" + cos.GenTie() + "/",
		}
	)
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck, MinTargets: 2})

	m.initAndSaveState(true /*cleanup*/)
	m.remotePuts(false /*evict*/)

	msg := &apc.LsoMsg{Prefix: m.prefix, PageSize: 2}
	msg.AddProps(apc.GetPropsDefaultAIS...)
	_, err := api.ListObjectsPage(baseParams, m.bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, msg.ContinuationToken != "", "expecting more than one page")

	tlog.Logfln("Abort %s", xact.Cname(apc.ActList, msg.UUID))
	err = api.AbortXaction(baseParams, &xact.ArgsMsg{ID: msg.UUID, Kind: apc.ActList})
	tassert.CheckFatal(t, err)

	_, err = api.ListObjectsPage(baseParams, m.bck, msg, api.ListArgs{})
	tassert.Fatalf(t, err != nil, "expecting page 2 to fail after abort")
	tlog.Logfln("page 2: %v", err)
	herr := cmn.AsErrHTTP(err)
	tassert.Errorf(t, herr != nil && herr.TypeCode == "ErrAborted", "expecting ErrAborted, got: %v", err)
}

// Runs remote list objects while the designated target is frozen (other targets must stop waiting).
func TestLsoRemoteDesignatedFrozen(t *testing.T) {
	const listTimeout = 10 * time.Second
	var (
		baseParams = tools.BaseAPIParams()
		m          = ioContext{
			t:        t,
			bck:      cliBck,
			num:      4,
			fileSize: 128,
			prefix:   "lso-remote-frozen-" + cos.GenTie() + "/",
		}
	)
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, RemoteBck: true, Bck: m.bck, MinTargets: 3,
		RequiredDeployment: tools.ClusterTypeLocal})

	m.initAndSaveState(true /*cleanup*/)
	m.remotePuts(false /*evict*/)

	config := tools.GetClusterConfig(t)
	t.Cleanup(func() {
		tools.SetClusterConfig(t, cos.StrKVs{"client.list_timeout": config.Client.ListObjTimeout.String()})
	})
	tools.SetClusterConfig(t, cos.StrKVs{"client.list_timeout": listTimeout.String()})

	msg := &apc.LsoMsg{Prefix: m.prefix, PageSize: 2}
	msg.AddProps(apc.GetPropsDefaultAIS...)
	_, err := api.ListObjectsPage(baseParams, m.bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, msg.ContinuationToken != "", "expecting more than one page")

	dt, err := m.smap.HrwTargetTask(msg.UUID)
	tassert.CheckFatal(t, err)
	tlog.Logfln("Freeze designated %s", dt.StringEx())
	resume, err := tools.PauseNode(dt)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		tassert.CheckError(t, resume())
		tassert.CheckError(t, tools.WaitNodeReady(dt.URL(cmn.NetPublic)))
	})

	_, err = api.ListObjectsPage(baseParams, m.bck, msg, api.ListArgs{})
	tassert.Fatalf(t, err != nil, "expecting page 2 to fail with %s frozen", dt.StringEx())
	tlog.Logfln("page 2: %v", err)
	tassert.Errorf(t, strings.Contains(err.Error(), "deadline exceeded") || strings.Contains(err.Error(), "timed out waiting"),
		"expecting page 2 to time out, got: %v", err)

	checkPeersAborted(t, m.smap, msg.UUID, dt, listTimeout, "timed out waiting")
}

// Runs remote list objects while the designated target aborts between pages (only T2T tells the other targets).
func TestLsoRemoteDesignatedAbort(t *testing.T) {
	var (
		baseParams = tools.BaseAPIParams()
		m          = ioContext{
			t:        t,
			bck:      cliBck,
			num:      4,
			fileSize: 128,
			prefix:   "lso-remote-abort-" + cos.GenTie() + "/",
		}
	)
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, RemoteBck: true, Bck: m.bck, MinTargets: 3,
		NoProxyMediation: true})

	m.initAndSaveState(true /*cleanup*/)
	m.remotePuts(false /*evict*/)

	msg := &apc.LsoMsg{Prefix: m.prefix, PageSize: 2}
	msg.AddProps(apc.GetPropsDefaultAIS...)
	_, err := api.ListObjectsPage(baseParams, m.bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, msg.ContinuationToken != "", "expecting more than one page")

	// wait for page 1 streams to tear down
	time.Sleep(tools.GetClusterConfig(t).Transport.IdleTeardown.D() + time.Second)

	// 2PC abort on the designated target only
	dt, err := m.smap.HrwTargetTask(msg.UUID)
	tassert.CheckFatal(t, err)
	tlog.Logfln("Abort designated %s between pages", dt.StringEx())
	bp := tools.BaseAPIParams(dt.URL(cmn.NetPublic))
	bp.Method = http.MethodGet
	req := api.AllocRp()
	req.BaseParams = bp
	bck := m.bck
	if bck.IsRemoteAIS() && bck.Ns.UUID == tools.RemoteCluster.Alias {
		bck.Ns.UUID = tools.RemoteCluster.UUID
	}
	req.Path = apc.URLPathBuckets.Join(bck.Name, apc.Abort2PC)
	req.Query = bck.AddToQuery(nil)
	req.Body = cos.MustMarshal(&apc.ActMsg{Action: apc.ActList, Value: msg})
	err = req.DoRequest()
	api.FreeRp(req)
	tassert.CheckFatal(t, err)

	checkPeersAborted(t, m.smap, msg.UUID, dt, 10*time.Second, "2pc abort")
}

func checkPeersAborted(t *testing.T, smap *meta.Smap, xid string, dt *meta.Snode, timeout time.Duration, cause string) {
	baseParams := tools.BaseAPIParams()
	for _, tsi := range smap.Tmap {
		if tsi.ID() == dt.ID() {
			continue
		}
		args := &xact.ArgsMsg{ID: xid, Kind: apc.ActList, DaemonID: tsi.ID(), Timeout: timeout}
		if _, err := api.WaitForSnaps(baseParams, args, args.Finished()); err != nil {
			tlog.Logfln("%s: %v", tsi.StringEx(), err)
		}
		snaps, err := api.QueryXactionSnaps(baseParams, args)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, len(snaps[tsi.ID()]) > 0, "%s: no %s", tsi.StringEx(), xid)
		for _, snap := range snaps[tsi.ID()] {
			tassert.Errorf(t, snap.IsAborted() && strings.Contains(snap.AbortErr, cause),
				"%s: %s not aborted with %q (aborted: %t %q)", tsi.StringEx(), snap.ID, cause, snap.IsAborted(), snap.AbortErr)
		}
	}
}

// Runs standard list objects but selects new random proxy every page.
func TestLsoRandProxy(t *testing.T) {
	runLsoProviderTests(t, func(t *testing.T, bck *meta.Bck, mode *lsoMode) {
		var (
			m = ioContext{
				t:                   t,
				bck:                 bck.Clone(),
				num:                 rand.IntN(5000) + 1000,
				fileSize:            5 * cos.KiB,
				deleteRemoteBckObjs: true,
			}

			totalCnt = 0
			msg      = &apc.LsoMsg{PageSize: 100}
		)

		if !bck.IsAIS() {
			m.num = rand.IntN(300) + 100
		}

		m.init(true /*cleanup*/)
		m.puts()
		if m.bck.IsRemote() {
			defer m.del()
		}
		for {
			baseParams := tools.BaseAPIParams()
			lst, err := mode.page(t, baseParams, m.bck, msg)
			tassert.CheckFatal(t, err)
			msg.UUID, msg.ContinuationToken = lst.UUID, lst.ContinuationToken
			totalCnt += len(lst.Entries)
			if lst.ContinuationToken == "" {
				break
			}
		}
		tassert.Fatalf(
			t, totalCnt == m.num,
			"unexpected total number of objects (got: %d, expected: %d)", totalCnt, m.num,
		)
	})
}

// Runs standard list objects but changes the page size every request.
func TestLsoRandPageSize(t *testing.T) {
	runLsoProviderTests(t, func(t *testing.T, bck *meta.Bck, mode *lsoMode) {
		var (
			totalCnt   int
			baseParams = tools.BaseAPIParams()
			m          = ioContext{
				t:        t,
				bck:      bck.Clone(),
				num:      rand.IntN(5000) + 1000,
				fileSize: 128,
			}
			msg = &apc.LsoMsg{Flags: apc.LsCached}
		)

		if mode.nbi {
			msg.ClearFlag(apc.LsCached) // inventory pagination, not cached-object listing
		}
		if !bck.IsAIS() {
			m.num = rand.IntN(200) + 100
		}

		m.init(true /*cleanup*/)
		m.puts()
		if m.bck.IsRemote() {
			defer m.del()
		}
		for {
			msg.PageSize = rand.Int64N(50) + 50

			lst, err := mode.page(t, baseParams, m.bck, msg)
			tassert.CheckFatal(t, err)
			msg.UUID, msg.ContinuationToken = lst.UUID, lst.ContinuationToken
			totalCnt += len(lst.Entries)
			if lst.ContinuationToken == "" {
				break
			}
			tassert.Errorf(t, len(lst.Entries) == int(msg.PageSize), "wrong page size %d (expected %d)",
				len(lst.Entries), msg.PageSize,
			)
		}
		tassert.Fatalf(
			t, totalCnt == m.num,
			"unexpected total number of objects (got: %d, expected: %d)", totalCnt, m.num,
		)
	})
}

func TestLsoPrefix(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	providers := []string{apc.AIS}
	if cliBck.IsRemote() {
		providers = append(providers, cliBck.Provider)
	}

	for _, provider := range providers {
		t.Run(provider, func(t *testing.T) {
			const objCnt = 30
			var (
				customPage = true
				bck        cmn.Bck
			)
			bckTest := cmn.Bck{Provider: provider, Ns: cmn.NsGlobal}
			if bckTest.IsRemote() {
				bck = cliBck

				tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: bck})

				bckProp, err := api.HeadBucket(baseParams, bck, false /* don't add */)
				tassert.CheckFatal(t, err)
				customPage = bckProp.Provider != apc.Azure

				tlog.Logfln("Cleaning up the remote bucket %s", bck.String())
				lst, err := api.ListObjects(baseParams, bck, nil, api.ListArgs{})
				tassert.CheckFatal(t, err)
				for _, en := range lst.Entries {
					err := tools.Del(proxyURL, bck, en.Name, nil, nil, false /*silent*/)
					tassert.CheckFatal(t, err)
				}
			} else {
				bck = cmn.Bck{Name: testBucketName + "-" + cos.GenTie(), Provider: provider}
				tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
			}

			objNames := make([]string, 0, objCnt)

			t.Cleanup(func() {
				for _, objName := range objNames {
					err := tools.Del(proxyURL, bck, objName, nil, nil, true /*silent*/)
					tassert.CheckError(t, err)
				}
			})

			for i := range objCnt {
				objName := fmt.Sprintf("prefix/obj%d", i+1)
				objNames = append(objNames, objName)

				r, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: fileSize, CksumType: cos.ChecksumNone})
				_, err := api.PutObject(&api.PutArgs{
					BaseParams: baseParams,
					Bck:        bck,
					ObjName:    objName,
					Reader:     r,
					Size:       fileSize,
				})
				tassert.CheckFatal(t, err)
			}

			runLsoModes(t, bck, func(t *testing.T, mode *lsoMode) {
				testLsoPrefix(t, baseParams, bck, mode, customPage, objCnt)
			})
		})
	}
}

func testLsoPrefix(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, mode *lsoMode, customPage bool, objCnt int) {
	// Keep the inventory alive until all prefix cases finish.
	mode.prepare(t, baseParams, bck, nil, api.ListArgs{})
	tests := []struct {
		name     string
		prefix   string
		pageSize int64
		limit    int64
		expected int
	}{
		{
			"full_list_default_pageSize_no_limit",
			"prefix", 0, 0,
			objCnt,
		},
		{
			"full_list_small_pageSize_no_limit",
			"prefix", int64(objCnt / 7), 0,
			objCnt,
		},
		{
			"full_list_limited",
			"prefix", 0, 8,
			8,
		},
		{
			"full_list_prefixed",
			"prefix/obj1", 0, 0,
			11, // obj1 and obj10..obj19
		},
		{
			"full_list_overlimited_prefixed",
			"prefix/obj1", 0, 20,
			11, // obj1 and obj10..obj19
		},
		{
			"full_list_limited_prefixed",
			"prefix/obj1", 0, 2,
			2, // obj1 and obj10
		},
		{
			"empty_list_prefixed",
			"prefix/nothing", 0, 0,
			0,
		},
	}

	for _, test := range tests {
		if test.pageSize != 0 && !customPage {
			tlog.Logfln("Bucket %s does not support custom paging, skipping...", bck.String())
			continue
		}
		t.Run(test.name, func(t *testing.T) {
			tlog.Logfln("Prefix: %q, Expected objects: %d", test.prefix, test.expected)
			msg := &apc.LsoMsg{PageSize: test.pageSize, Prefix: test.prefix}
			mode.checkCount(t, baseParams, bck, msg, api.ListArgs{Limit: test.limit}, test.expected)
		})
	}
}

func TestLsoCache(t *testing.T) {
	var (
		baseParams = tools.BaseAPIParams()
		m          = ioContext{
			t:        t,
			num:      rand.IntN(3000) + 1481,
			fileSize: cos.KiB,
		}
		totalIters = 10
	)

	if testing.Short() {
		m.num = 250 + rand.IntN(500)
		totalIters = 5
	}

	m.init(true /*cleanup*/)

	tools.CreateBucket(t, m.proxyURL, m.bck, nil, true /*cleanup*/)
	m.puts()

	// Do it N times - first: fill the cache; next calls: use it.
	for iter := range totalIters {
		var (
			started = time.Now()
			msg     = &apc.LsoMsg{PageSize: rand.Int64N(20) + 4}
		)
		lst, err := api.ListObjects(baseParams, m.bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)

		tlog.Logf(
			"[iter: %d] page_size: %d, time: %s\n",
			iter, msg.PageSize, time.Since(started),
		)

		tassert.Errorf(
			t, len(lst.Entries) == m.num,
			"unexpected number of entries (got: %d, expected: %d)", len(lst.Entries), m.num,
		)
	}
}

//
// with rebalance -------------------------------------------------
//

func TestLsoWithRebalance(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	var (
		baseParams = tools.BaseAPIParams()
		wg         = &sync.WaitGroup{}
		m          = ioContext{
			t:        t,
			num:      10000,
			fileSize: 128,
		}
		rebID string
	)

	m.initAndSaveState(true /*cleanup*/)
	m.expectTargets(2)

	tools.CreateBucket(t, m.proxyURL, m.bck, nil, true /*cleanup*/)

	target := m.startMaintenanceNoRebalance()

	m.puts()

	wg.Go(func() {
		rebID = m.stopMaintenance(target)
	})

	wg.Go(func() {
		for i := range 15 {
			tlog.Logfln("listing all objects, iter: %d", i)
			lst, err := api.ListObjects(baseParams, m.bck, nil, api.ListArgs{})
			tassert.CheckFatal(t, err)
			if lst.Flags == 0 {
				tassert.Errorf(t, len(lst.Entries) == m.num, "entries mismatch (%d vs %d)", len(lst.Entries), m.num)
			} else if len(lst.Entries) != m.num {
				tlog.Logfln("List objects while rebalancing: %d vs %d", len(lst.Entries), m.num)
			}

			time.Sleep(time.Second)
		}
	})

	wg.Wait()
	m.waitAndCheckCluState()
	tools.WaitForRebalanceByID(t, baseParams, rebID)
}

//
// with location
//

func TestLsoLocalGetLocation(t *testing.T) {
	var (
		m = ioContext{
			t:         t,
			num:       1000,
			fileSize:  cos.KiB,
			fixedSize: true,
		}

		targets    = make(map[string]struct{})
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		smap       = tools.GetClusterMap(t, proxyURL)

		// Starting v5.0, target locations are not directly accessible when
		// AuthN or intra-cluster signing requires proxy mediation.
		config                = tools.GetClusterConfig(t)
		directAccessForbidden = config.Auth.RequiresProxyMediation()
	)
	if testing.Short() {
		m.num = 100
	}

	m.initAndSaveState(true /*cleanup*/)
	m.expectTargets(1)

	tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)

	m.puts()

	msg := &apc.LsoMsg{Props: apc.GetPropsLocation}
	lst, err := api.ListObjects(baseParams, m.bck, msg, api.ListArgs{Limit: int64(m.num)})
	tassert.CheckFatal(t, err)

	if len(lst.Entries) != m.num {
		t.Errorf("Expected %d bucket list entries, found %d\n", m.num, len(lst.Entries))
	}

	for _, e := range lst.Entries {
		if e.Location == "" {
			t.Fatalf("[%#v]: location is empty", e)
		}
		tname, _ := core.ParseObjLoc(e.Location)
		tid := meta.N2ID(tname)
		targets[tid] = struct{}{}
		tsi := smap.GetTarget(tid)
		url := tsi.URL(cmn.NetPublic)
		baseParams := tools.BaseAPIParams(url)

		oah, err := api.GetObject(baseParams, m.bck, e.Name, nil)
		if directAccessForbidden {
			tassert.Fatalf(t, err != nil, "expected direct access to fail when (auth.client_auth_required=%t, intra_cluster.request_auth=%t)",
				config.Auth.ClientAuthRequired, config.Auth.IntraRequestAuthConfigured())
			continue
		}
		tassert.CheckFatal(t, err)
		if uint64(oah.Size()) != m.fileSize {
			t.Errorf("Expected filesize: %d, actual filesize: %d\n", m.fileSize, oah.Size())
		}
	}

	if smap.CountActiveTs() != len(targets) { // The objects should have been distributed to all targets
		t.Errorf("Expected %d different target URLs, actual: %d different target URLs",
			smap.CountActiveTs(), len(targets))
	}

	// Ensure no target URLs are returned when the property is not requested
	msg.Props = ""
	lst, err = api.ListObjects(baseParams, m.bck, msg, api.ListArgs{Limit: int64(m.num)})
	tassert.CheckFatal(t, err)

	if len(lst.Entries) != m.num {
		t.Errorf("Expected %d bucket list entries, found %d\n", m.num, len(lst.Entries))
	}

	for _, e := range lst.Entries {
		if e.Location != "" {
			t.Fatalf("[%#v]: location expected to be empty\n", e)
		}
	}
}

func TestLsoCloudGetLocation(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck})
	var (
		m = ioContext{
			t:         t,
			bck:       cliBck,
			num:       100,
			fileSize:  cos.KiB,
			fixedSize: true,
		}
		targets    = make(map[string]struct{})
		bck        = cliBck
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		smap       = tools.GetClusterMap(t, proxyURL)

		// starting v5.0
		config                = tools.GetClusterConfig(t)
		directAccessForbidden = config.Auth.RequiresProxyMediation()
	)

	m.initAndSaveState(true /*cleanup*/)
	m.expectTargets(2)

	m.puts()

	listObjectsMsg := &apc.LsoMsg{Props: apc.GetPropsLocation, Flags: apc.LsCached}
	lst, err := api.ListObjects(baseParams, bck, listObjectsMsg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	if len(lst.Entries) < m.num {
		t.Errorf("Bucket %s has %d objects, expected %d", m.bck.String(), len(lst.Entries), m.num)
	}
	for _, e := range lst.Entries {
		if e.Location == "" {
			t.Fatalf("[%#v]: location is empty", e)
		}
		tmp := strings.Split(e.Location, apc.LocationPropSepa)
		tid := meta.N2ID(tmp[0])
		targets[tid] = struct{}{}
		tsi := smap.GetTarget(tid)
		tassert.Fatalf(t, tsi != nil, "location %q does not name a target in this cluster", e.Location)
		url := tsi.URL(cmn.NetPublic)
		baseParams := tools.BaseAPIParams(url)

		oah, err := api.GetObject(baseParams, bck, e.Name, nil)
		if directAccessForbidden {
			tassert.Fatalf(t, err != nil, "expected direct access to fail when (auth.client_auth_required=%t, intra_cluster.request_auth=%t)",
				config.Auth.ClientAuthRequired, config.Auth.IntraRequestAuthConfigured())
			continue
		}
		tassert.CheckFatal(t, err)
		if uint64(oah.Size()) != m.fileSize {
			t.Errorf("Expected fileSize: %d, actual fileSize: %d\n", m.fileSize, oah.Size())
		}
	}

	// The objects should have been distributed to all targets
	if m.originalTargetCount != len(targets) {
		t.Errorf("Expected %d different target URLs, actual: %d different target URLs", m.originalTargetCount, len(targets))
	}

	// Ensure no target URLs are returned when the property is not requested
	listObjectsMsg.Props = ""
	lst, err = api.ListObjects(baseParams, bck, listObjectsMsg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	if len(lst.Entries) != m.num {
		t.Errorf("Expected %d bucket list entries, found %d\n", m.num, len(lst.Entries))
	}

	for _, e := range lst.Entries {
		if e.Location != "" {
			t.Fatalf("[%#v]: location expected to be empty\n", e)
		}
	}
}

//
// no recursion --------------------------------------------------------------------
//

func TestLsoNoRecursion(t *testing.T) {
	type test struct {
		prefix string
		count  int
	}
	var (
		bck = cmn.Bck{
			Name:     t.Name() + "Bucket-" + cos.GenTie(),
			Provider: apc.AIS,
		}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		objs       = []string{
			"img001", "vid001",
			"img-test/obj1", "img-test/vid1", "img-test/pics/obj01",
			"img003", "img-test/pics/vid01"}
		tests = []test{
			{prefix: "", count: 4},         // img001, vid001, img003, img-test/ (dir)
			{prefix: "img-test", count: 3}, // obj1, vid1, pics/ (dir)
			{prefix: "img-test/", count: 3},
			{prefix: "img-test/pics", count: 2},  // obj01, vid01 (no subdirs)
			{prefix: "img-test/pics/", count: 2}, // obj01, vid01 (no subdirs)
		}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	for _, nm := range objs {
		objectSize := int64(rand.IntN(256) + 20)
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: objectSize, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    nm,
			Reader:     reader,
		})
		tassert.CheckFatal(t, err)
	}

	msg := &apc.LsoMsg{Props: apc.GetPropsName}
	lst, err := api.ListObjects(baseParams, bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(lst.Entries) == len(objs), "Invalid number of objects %d vs %d", len(lst.Entries), len(objs))

	for idx, tst := range tests {
		msg := &apc.LsoMsg{Flags: apc.LsNoRecursion | apc.LsNameSize, Prefix: tst.prefix}
		lst, err := api.ListObjects(baseParams, bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)

		if tst.count != len(lst.Entries) {
			tlog.Logfln("Failed test #%d (prefix %s). Expected %d, got %d",
				idx, tst.prefix, tst.count, len(lst.Entries))
			for idx, en := range lst.Entries {
				tlog.Logfln("%d. %s (%v)", idx, en.Name, en.Flags)
			}
			tassert.Fatalf(t, false, "[%s] expected %d entries, got %d", tst.prefix, tst.count, len(lst.Entries))
		}
	}
}

// test non-recursive listing with pagination,
// specifically covering edge cases where directories and files interact with continuation tokens.
func TestLsoNoRecursionPagination(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	t.Run("MoreSubdirsThanPageSize", func(t *testing.T) {
		bck := cmn.Bck{
			Name:     "NonRecurs_" + path.Base(t.Name()) + "-" + cos.GenTie(),
			Provider: apc.AIS,
		}
		tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
		// Scenario: 5 subdirectories, 2 files, pageSize=3
		// Expected: Page1=[d1,d2,d3], Page2=[d4,d5,f1], Page3=[f2]
		// This tests that directories don't get duplicated across pages
		objs := []string{
			"prefix/d1/file1",
			"prefix/d2/file1",
			"prefix/d3/file1",
			"prefix/d4/file1",
			"prefix/d5/file1",
			"prefix/file1",
			"prefix/file2",
		}
		for _, nm := range objs {
			reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 128, CksumType: cos.ChecksumNone})
			_, err := api.PutObject(&api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    nm,
				Reader:     reader,
			})
			tassert.CheckFatal(t, err)
		}

		// List with small page size
		msg := &apc.LsoMsg{
			Prefix:   "prefix/",
			Flags:    apc.LsNoRecursion,
			PageSize: 3,
		}

		var allEntries []*cmn.LsoEnt
		pageCount := 0
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			allEntries = append(allEntries, lst.Entries...)
			pageCount++
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		// Should have 5 dirs + 2 files = 7 entries, no duplicates
		expectedCount := 7
		tassert.Fatalf(t, len(allEntries) == expectedCount,
			"expected %d entries, got %d", expectedCount, len(allEntries))

		// Check for duplicates and count dirs/files
		var dirCount, fileCount int
		seen := make(map[string]bool)
		for _, e := range allEntries {
			tassert.Fatalf(t, !seen[e.Name], "duplicate entry %q", e.Name)
			seen[e.Name] = true
			if e.IsAnyFlagSet(apc.EntryIsDir) {
				dirCount++
				// Directory entries must have trailing slash
				tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
					"directory entry %q missing trailing slash", e.Name)
			} else {
				fileCount++
				// File entries must NOT have trailing slash
				tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
					"file entry %q should not have trailing slash", e.Name)
			}
		}
		tassert.Fatalf(t, dirCount == 5, "expected 5 directories, got %d", dirCount)
		tassert.Fatalf(t, fileCount == 2, "expected 2 files, got %d", fileCount)
	})

	t.Run("TokenFromFileDirsAlreadyShown", func(t *testing.T) {
		// Scenario: 1 subdirectory, 2 files, pageSize=3
		// Expected: Page1=[subdir,file1,file2], token=file2, Page2=[]
		// This tests that when token is from a file, directories don't reappear
		bck := cmn.Bck{
			Name:     "NonRecurs_" + path.Base(t.Name()) + "-" + cos.GenTie(),
			Provider: apc.AIS,
		}
		tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
		objs := []string{
			"test2/subdir/nested",
			"test2/aaa",
			"test2/zzz",
		}
		for _, nm := range objs {
			reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 128, CksumType: cos.ChecksumNone})
			_, err := api.PutObject(&api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    nm,
				Reader:     reader,
			})
			tassert.CheckFatal(t, err)
		}

		msg := &apc.LsoMsg{
			Prefix:   "test2/",
			Flags:    apc.LsNoRecursion,
			PageSize: 3,
		}

		var allEntries []*cmn.LsoEnt
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			allEntries = append(allEntries, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		// Should have 1 dir + 2 files = 3 entries
		expectedCount := 3
		tassert.Fatalf(t, len(allEntries) == expectedCount,
			"expected %d entries, got %d", expectedCount, len(allEntries))

		// Check no duplicates and validate dir/file counts
		var dirCount, fileCount int
		seen := make(map[string]bool)
		for _, e := range allEntries {
			tassert.Fatalf(t, !seen[e.Name], "duplicate entry %q", e.Name)
			seen[e.Name] = true
			if e.IsAnyFlagSet(apc.EntryIsDir) {
				dirCount++
				// Directory entries must have trailing slash
				tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
					"directory entry %q missing trailing slash", e.Name)
			} else {
				fileCount++
				// File entries must NOT have trailing slash
				tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
					"file entry %q should not have trailing slash", e.Name)
			}
		}
		tassert.Fatalf(t, dirCount == 1, "expected 1 directory, got %d", dirCount)
		tassert.Fatalf(t, fileCount == 2, "expected 2 files, got %d", fileCount)
	})

	t.Run("DeepNestingSmallPages", func(t *testing.T) {
		// Scenario: Deeply nested structure with small page size
		// Tests that nested directories are properly skipped and direct children shown
		bck := cmn.Bck{
			Name:     "NonRecurs_" + path.Base(t.Name()) + "-" + cos.GenTie(),
			Provider: apc.AIS,
		}
		tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
		objs := []string{
			"deep/a/file1",
			"deep/b/c/file1",
			"deep/b/c/d/file1",
			"deep/file1",
			"deep/file2",
			"deep/file3",
		}
		for _, nm := range objs {
			reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 128, CksumType: cos.ChecksumNone})
			_, err := api.PutObject(&api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    nm,
				Reader:     reader,
			})
			tassert.CheckFatal(t, err)
		}

		msg := &apc.LsoMsg{
			Prefix:   "deep/",
			Flags:    apc.LsNoRecursion,
			PageSize: 2,
		}

		var allEntries []*cmn.LsoEnt
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			allEntries = append(allEntries, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		// Should have: deep/a/ (dir), deep/b/ (dir), deep/file1, deep/file2, deep/file3 = 5 entries
		expectedCount := 5
		tassert.Fatalf(t, len(allEntries) == expectedCount,
			"expected %d entries, got %d", expectedCount, len(allEntries))

		// Check no duplicates, verify expected entries, and count dirs/files
		expected := map[string]bool{
			"deep/a/": true, "deep/b/": true,
			"deep/file1": true, "deep/file2": true, "deep/file3": true,
		}
		var dirCount, fileCount int
		seen := make(map[string]bool)
		for _, e := range allEntries {
			tassert.Fatalf(t, !seen[e.Name], "duplicate entry %q", e.Name)
			seen[e.Name] = true
			tassert.Fatalf(t, expected[e.Name], "unexpected entry %q", e.Name)
			if e.IsAnyFlagSet(apc.EntryIsDir) {
				dirCount++
				// Directory entries must have trailing slash
				tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
					"directory entry %q missing trailing slash", e.Name)
			} else {
				fileCount++
				// File entries must NOT have trailing slash
				tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
					"file entry %q should not have trailing slash", e.Name)
			}
		}
		tassert.Fatalf(t, dirCount == 2, "expected 2 directories, got %d", dirCount)
		tassert.Fatalf(t, fileCount == 3, "expected 3 files, got %d", fileCount)
	})

	// NOTE:
	// objname (e.g.) "aaa/bbb" will collide (`cos.ErrMv`) with a same-name
	// virtual directory when both land on the same mountpath
	t.Run("DirNameIsPrefixOfFileName", func(t *testing.T) {
		bck := cmn.Bck{
			Name:     "NonRecurs_" + path.Base(t.Name()) + "-" + cos.GenTie(),
			Provider: apc.AIS,
		}
		tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

		prefix := "dirprefix/"
		objs := []string{
			prefix + "aaa/nested",  // makes prefix+"aaa/" a directory
			prefix + "aaa111",      // file with name that starts with "aaa" but is NOT inside "aaa/"
			prefix + "aaa222",      // another sibling file with similar prefix
			prefix + "bbb/deep/f1", // makes prefix+"bbb/" a directory
			prefix + "bbb123",      // file with name that starts with "bbb" but is NOT inside "bbb/"
			prefix + "zzz",         // trailing file
		}
		for _, nm := range objs {
			reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 128, CksumType: cos.ChecksumNone})
			_, err := api.PutObject(&api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    nm,
				Reader:     reader,
			})
			tassert.CheckFatal(t, err)
		}

		// page size of 1 to stress the continuation token mechanism
		msg := &apc.LsoMsg{
			Prefix:   prefix,
			Flags:    apc.LsNoRecursion,
			PageSize: 1,
		}

		var allEntries []*cmn.LsoEnt
		pageCount := 0
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			allEntries = append(allEntries, lst.Entries...)
			pageCount++
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		// expected lexicographically:
		// 1. prefix+aaa/     (directory)
		// 2. prefix+aaa111   (file)
		// 3. prefix+aaa222   (file)
		// 4. prefix+bbb/     (directory)
		// 5. prefix+bbb123   (file)
		// 6. prefix+zzz      (file)
		expectedCount := 6
		tassert.Fatalf(t, len(allEntries) == expectedCount,
			"expected %d entries, got %d", expectedCount, len(allEntries))

		seen := make(map[string]bool, expectedCount)
		for _, e := range allEntries {
			tassert.Fatalf(t, !seen[e.Name], "duplicate entry %q", e.Name)
			seen[e.Name] = true
		}

		expectedEntries := map[string]bool{
			prefix + "aaa/":   true,
			prefix + "aaa111": false,
			prefix + "aaa222": false,
			prefix + "bbb/":   true,
			prefix + "bbb123": false,
			prefix + "zzz":    false,
		}

		for _, e := range allEntries {
			expectedIsDir, exists := expectedEntries[e.Name]
			tassert.Fatalf(t, exists, "unexpected entry %q", e.Name)

			isDir := e.IsAnyFlagSet(apc.EntryIsDir)
			tassert.Fatalf(t, isDir == expectedIsDir,
				"entry %q: expected isDir=%v, got isDir=%v", e.Name, expectedIsDir, isDir)

			if isDir {
				tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
					"directory entry %q missing trailing slash", e.Name)
			} else {
				tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
					"file entry %q should not have trailing slash", e.Name)
			}
		}

		for i := 1; i < len(allEntries); i++ {
			tassert.Fatalf(t, allEntries[i-1].Name < allEntries[i].Name,
				"entries not in lexicographical order: %q >= %q",
				allEntries[i-1].Name, allEntries[i].Name)
		}

		tlog.Logf("DirNameIsPrefixOfFileName: %d pages for %d entries\n", pageCount, len(allEntries))
	})
}

// test non-recursive listing with a larger dataset
// using default page size, ensuring correctness at scale with complex directory structures.
func TestLsoNoRecursionLargeScale(t *testing.T) {
	var (
		bck = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// Create a complex directory structure with more entries than default page size (10000):
	// - 5500 top-level directories (dir00001-dir05500), each with 1 file
	// - 5500 top-level files (file00001-file05500)
	// Total: 11000 objects, expecting 11000 entries at root level (5500 dirs + 5500 files)
	const (
		numDirs  = 5500
		numFiles = 5500
	)
	var objs = make([]string, 0, numDirs+numFiles)

	// Create directories with nested files
	for i := 1; i <= numDirs; i++ {
		dirName := fmt.Sprintf("dir%05d", i)
		objs = append(objs, dirName+"/file")
	}

	// Create top-level files
	for i := 1; i <= numFiles; i++ {
		objs = append(objs, fmt.Sprintf("file%05d", i))
	}

	tlog.Logf("Creating %d objects...\n", len(objs))
	for _, nm := range objs {
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 32, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    nm,
			Reader:     reader,
		})
		tassert.CheckFatal(t, err)
	}

	t.Run("DefaultPageSizeRootLevel", func(t *testing.T) {
		// List with default page size (0 = apc.MaxPageSizeAIS = 10000)
		// We have 11000 entries, so this should require multiple pages
		msg := &apc.LsoMsg{
			Flags: apc.LsNoRecursion,
		}

		var allEntries []*cmn.LsoEnt
		pageCount := 0
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			allEntries = append(allEntries, lst.Entries...)
			pageCount++
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		tlog.Logf("DefaultPageSizeRootLevel: %d pages, %d total entries\n", pageCount, len(allEntries))

		// Should have 5500 directories + 5500 files = 11000 entries
		expectedCount := numDirs + numFiles
		tassert.Fatalf(t, len(allEntries) == expectedCount,
			"expected %d entries, got %d", expectedCount, len(allEntries))

		// Should require at least 2 pages (11000 / 10000 = 2 pages)
		tassert.Fatalf(t, pageCount >= 2, "expected at least 2 pages, got %d", pageCount)

		// Verify no duplicates and count dirs/files
		var dirCount, fileCount int
		seen := make(map[string]bool)
		for _, e := range allEntries {
			tassert.Fatalf(t, !seen[e.Name], "duplicate entry %q", e.Name)
			seen[e.Name] = true

			if e.IsAnyFlagSet(apc.EntryIsDir) {
				dirCount++
				// Directory entries must have trailing slash
				tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
					"directory entry %q missing trailing slash", e.Name)
			} else {
				fileCount++
				// File entries must NOT have trailing slash
				tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
					"file entry %q should not have trailing slash", e.Name)
			}
		}
		tassert.Fatalf(t, dirCount == numDirs, "expected %d directories, got %d", numDirs, dirCount)
		tassert.Fatalf(t, fileCount == numFiles, "expected %d files, got %d", numFiles, fileCount)
	})

	t.Run("SmallPageSizeManyPages", func(t *testing.T) {
		// Use very small page size to force many pagination iterations
		const (
			pageSize = 77 // Prime number to create uneven pages
		)
		msg := &apc.LsoMsg{
			Flags:    apc.LsNoRecursion,
			PageSize: pageSize,
		}

		var allEntries []*cmn.LsoEnt
		pageCount := 0
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			allEntries = append(allEntries, lst.Entries...)
			pageCount++
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		tlog.Logf("SmallPageSizeManyPages: %d pages, %d total entries\n", pageCount, len(allEntries))

		// Should have 5500 directories + 5500 files = 11000 entries
		expectedCount := numDirs + numFiles
		tassert.Fatalf(t, len(allEntries) == expectedCount,
			"expected %d entries, got %d", expectedCount, len(allEntries))

		// Should have taken multiple pages
		expectedMinPages := expectedCount / pageSize // at least 142 pages
		tassert.Fatalf(t, pageCount >= expectedMinPages,
			"expected at least %d pages, got %d", expectedMinPages, pageCount)

		// Verify no duplicates and count dirs/files
		var dirCount, fileCount int
		seen := make(map[string]bool)
		for _, e := range allEntries {
			tassert.Fatalf(t, !seen[e.Name], "duplicate entry %q", e.Name)
			seen[e.Name] = true

			if e.IsAnyFlagSet(apc.EntryIsDir) {
				dirCount++
				// Directory entries must have trailing slash
				tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
					"directory entry %q missing trailing slash", e.Name)
			} else {
				fileCount++
				// File entries must NOT have trailing slash
				tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
					"file entry %q should not have trailing slash", e.Name)
			}
		}
		tassert.Fatalf(t, dirCount == numDirs, "expected %d directories, got %d", numDirs, dirCount)
		tassert.Fatalf(t, fileCount == numFiles, "expected %d files, got %d", numFiles, fileCount)
	})

	t.Run("SubdirectoryListing", func(t *testing.T) {
		// List inside a specific directory
		msg := &apc.LsoMsg{
			Prefix: "dir00025/",
			Flags:  apc.LsNoRecursion,
		}

		lst, err := api.ListObjects(baseParams, bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)

		// dir00025 has 1 file, no subdirectories
		tassert.Fatalf(t, len(lst.Entries) == 1, "expected 1 entry, got %d", len(lst.Entries))

		// The entry should be a file, not a directory
		tassert.Fatalf(t, !lst.Entries[0].IsAnyFlagSet(apc.EntryIsDir),
			"expected file, got directory %q", lst.Entries[0].Name)
	})

	t.Run("ConsistencyCheck", func(t *testing.T) {
		// Run the same query multiple times to ensure consistency
		msg := &apc.LsoMsg{
			Flags:    apc.LsNoRecursion,
			PageSize: 1000,
		}

		var firstRun []*cmn.LsoEnt
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			firstRun = append(firstRun, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		// Validate first run has expected counts
		expectedCount := numDirs + numFiles
		tassert.Fatalf(t, len(firstRun) == expectedCount,
			"first run: expected %d entries, got %d", expectedCount, len(firstRun))

		// Second run
		msg.ContinuationToken = ""
		var secondRun []*cmn.LsoEnt
		for {
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			secondRun = append(secondRun, lst.Entries...)
			if lst.ContinuationToken == "" {
				break
			}
			msg.ContinuationToken = lst.ContinuationToken
		}

		// Both runs should produce identical results
		tassert.Fatalf(t, len(firstRun) == len(secondRun),
			"runs differ in length: %d vs %d", len(firstRun), len(secondRun))

		for i := range firstRun {
			tassert.Fatalf(t, firstRun[i].Name == secondRun[i].Name,
				"entry %d differs: %q vs %q", i, firstRun[i].Name, secondRun[i].Name)
		}

		// Validate counts and trailing slash convention
		var dirCount, fileCount int
		for _, e := range firstRun {
			if e.IsAnyFlagSet(apc.EntryIsDir) {
				dirCount++
				// Directory entries must have trailing slash
				tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
					"directory entry %q missing trailing slash", e.Name)
			} else {
				fileCount++
				// File entries must NOT have trailing slash
				tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
					"file entry %q should not have trailing slash", e.Name)
			}
		}
		tassert.Fatalf(t, dirCount == numDirs, "expected %d directories, got %d", numDirs, dirCount)
		tassert.Fatalf(t, fileCount == numFiles, "expected %d files, got %d", numFiles, fileCount)
	})
}

// stress test non-recursive listing with randomized inputs:
// random page sizes, random directory names, and random file names.
func TestLsoNoRecursionRandom(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	var (
		bck = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// Use deterministic structure to avoid any path conflicts:
	// - Directories use "D_" prefix with sequential numbers
	// - Top-level files use "F_" prefix with sequential numbers
	// This guarantees no conflicts between files and directory paths.
	//
	// Note: The edge case where a file and directory share the same name
	// (e.g., "aaa" as file and "aaa/" as directory) is tested separately
	// in DirNameIsPrefixOfFileName subtest. That scenario has filesystem
	// constraints on local AIS buckets.
	numTopDirs := 50 + rand.IntN(51)  // 50-100
	numTopFiles := 50 + rand.IntN(51) // 50-100

	var (
		objs          = make([]string, 0, numTopDirs+numTopFiles) // all objects
		expectedDirs  = make(map[string]bool)                     // top-level dirs (with trailing slash)
		topLevelFiles = make(map[string]bool)                     // top-level files
		allDirInfos   = make([]struct{ name string }, 0, numTopDirs)
	)

	// Create directories: D_0001, D_0002, etc. with nested files
	for i := range numTopDirs {
		dirName := fmt.Sprintf("D_%04d", i)
		expectedDirs[dirName+"/"] = true
		allDirInfos = append(allDirInfos, struct{ name string }{dirName})

		// Add 1-3 files inside each directory
		numFiles := 1 + rand.IntN(3)
		for f := range numFiles {
			objs = append(objs, fmt.Sprintf("%s/file_%03d", dirName, f))
		}
	}

	// Create top-level files: F_0001, F_0002, etc.
	for i := range numTopFiles {
		fileName := fmt.Sprintf("F_%04d", i)
		topLevelFiles[fileName] = true
		objs = append(objs, fileName)
	}

	tlog.Logf("Creating %d objects (%d top-level dirs, %d top-level files)...\n",
		len(objs), len(expectedDirs), len(topLevelFiles))

	// Create all objects
	for _, nm := range objs {
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 32, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    nm,
			Reader:     reader,
		})
		tassert.CheckFatal(t, err)
	}

	expectedTotal := len(expectedDirs) + len(topLevelFiles)

	t.Run("RandomPageSizes", func(t *testing.T) {
		// Run multiple iterations with different random page sizes
		for iter := range 5 {
			pageSize := int64(1 + rand.IntN(50)) // Random page size 1-50
			msg := &apc.LsoMsg{
				Flags:    apc.LsNoRecursion,
				PageSize: pageSize,
			}

			var allEntries []*cmn.LsoEnt
			pageCount := 0
			for {
				lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
				tassert.CheckFatal(t, err)
				allEntries = append(allEntries, lst.Entries...)
				pageCount++
				if lst.ContinuationToken == "" {
					break
				}
				msg.ContinuationToken = lst.ContinuationToken
			}

			tlog.Logf("Iter %d: pageSize=%d, pages=%d, entries=%d\n", iter, pageSize, pageCount, len(allEntries))

			// Verify count
			tassert.Fatalf(t, len(allEntries) == expectedTotal,
				"iter %d: expected %d entries, got %d", iter, expectedTotal, len(allEntries))

			// Verify no duplicates and correct types
			seen := make(map[string]bool)
			var dirCount, fileCount int
			for _, e := range allEntries {
				tassert.Fatalf(t, !seen[e.Name], "iter %d: duplicate entry %q", iter, e.Name)
				seen[e.Name] = true

				if e.IsAnyFlagSet(apc.EntryIsDir) {
					dirCount++
					tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
						"iter %d: directory %q missing trailing slash", iter, e.Name)
					tassert.Fatalf(t, expectedDirs[e.Name],
						"iter %d: unexpected directory %q", iter, e.Name)
				} else {
					fileCount++
					tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
						"iter %d: file %q has trailing slash", iter, e.Name)
					tassert.Fatalf(t, topLevelFiles[e.Name],
						"iter %d: unexpected file %q", iter, e.Name)
				}
			}
			tassert.Fatalf(t, dirCount == len(expectedDirs),
				"iter %d: expected %d dirs, got %d", iter, len(expectedDirs), dirCount)
			tassert.Fatalf(t, fileCount == len(topLevelFiles),
				"iter %d: expected %d files, got %d", iter, len(topLevelFiles), fileCount)

			// Verify lexicographical order
			for i := 1; i < len(allEntries); i++ {
				tassert.Fatalf(t, allEntries[i-1].Name < allEntries[i].Name,
					"iter %d: not in order: %q >= %q", iter, allEntries[i-1].Name, allEntries[i].Name)
			}
		}
	})

	t.Run("RandomPrefixes", func(t *testing.T) {
		// Test listing with random prefixes from existing directories
		for _, di := range allDirInfos[:min(10, len(allDirInfos))] {
			pageSize := int64(1 + rand.IntN(20)) // Random small page size
			msg := &apc.LsoMsg{
				Prefix:   di.name + "/",
				Flags:    apc.LsNoRecursion,
				PageSize: pageSize,
			}

			var allEntries []*cmn.LsoEnt
			for {
				lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
				tassert.CheckFatal(t, err)
				allEntries = append(allEntries, lst.Entries...)
				if lst.ContinuationToken == "" {
					break
				}
				msg.ContinuationToken = lst.ContinuationToken
			}

			// Should have at least 1 entry (files or subdirs)
			tassert.Fatalf(t, len(allEntries) >= 1,
				"prefix %q: expected at least 1 entry, got %d", di.name+"/", len(allEntries))

			// Verify no duplicates and all entries have correct prefix
			seen := make(map[string]bool)
			for _, e := range allEntries {
				tassert.Fatalf(t, !seen[e.Name], "prefix %q: duplicate entry %q", di.name+"/", e.Name)
				seen[e.Name] = true
				tassert.Fatalf(t, strings.HasPrefix(e.Name, di.name+"/"),
					"prefix %q: entry %q doesn't have expected prefix", di.name+"/", e.Name)

				// Verify trailing slash convention
				if e.IsAnyFlagSet(apc.EntryIsDir) {
					tassert.Fatalf(t, cos.IsLastB(e.Name, '/'),
						"prefix %q: directory %q missing trailing slash", di.name+"/", e.Name)
				} else {
					tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'),
						"prefix %q: file %q has trailing slash", di.name+"/", e.Name)
				}
			}

			// Verify lexicographical order
			for i := 1; i < len(allEntries); i++ {
				tassert.Fatalf(t, allEntries[i-1].Name < allEntries[i].Name,
					"prefix %q: not in order: %q >= %q", di.name+"/", allEntries[i-1].Name, allEntries[i].Name)
			}
		}
	})
}

func TestLsoNoRecursion_PageSizesUpTo1000(t *testing.T) {
	var (
		bck        = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// Deterministic, mixed dataset:
	// - 40 top-level dirs (each with 2 nested files)
	// - 40 top-level files
	const (
		numDirs  = 40
		numFiles = 40
	)
	for i := range numDirs {
		dir := fmt.Sprintf("d%03d", i)
		for j := range 2 {
			nm := fmt.Sprintf("%s/f%02d", dir, j)
			reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
			_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nm, Reader: reader})
			tassert.CheckFatal(t, err)
		}
	}
	for i := range numFiles {
		nm := fmt.Sprintf("f%03d", i)
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nm, Reader: reader})
		tassert.CheckFatal(t, err)
	}

	expectedTotal := numDirs + numFiles

	// random page sizes in [1..1000]
	rng := cos.NowRand()
	pageSizes := []int64{1, 2, 3, 7, 31, 77, 128, 255, 512, 999, 1000}
	for range 10 {
		pageSizes = append(pageSizes, int64(1+rng.IntN(1000)))
	}

	for _, ps := range pageSizes {
		t.Run(fmt.Sprintf("pagesize_%d", ps), func(t *testing.T) {
			msg := &apc.LsoMsg{Flags: apc.LsNoRecursion, PageSize: ps}

			var (
				allEntries []*cmn.LsoEnt
				pageCount  int
			)
			for {
				lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
				tassert.CheckFatal(t, err)

				allEntries = append(allEntries, lst.Entries...)
				pageCount++
				if lst.ContinuationToken == "" {
					break
				}
				msg.ContinuationToken = lst.ContinuationToken
			}

			tassert.Fatalf(t, len(allEntries) == expectedTotal,
				"pageSize=%d: expected %d entries, got %d (pages=%d)",
				ps, expectedTotal, len(allEntries), pageCount)

			expPages := max(1, (expectedTotal+int(ps)-1)/int(ps))
			tassert.Fatalf(t, pageCount == expPages,
				"pageSize=%d: expected %d page(s), got %d", ps, expPages, pageCount)

			seen := make(map[string]bool, expectedTotal)
			var dirCount, fileCount int
			for _, e := range allEntries {
				tassert.Fatalf(t, !seen[e.Name], "pageSize=%d: duplicate %q", ps, e.Name)
				seen[e.Name] = true

				if e.IsAnyFlagSet(apc.EntryIsDir) {
					dirCount++
					tassert.Fatalf(t, cos.IsLastB(e.Name, '/'), "dir %q missing trailing slash", e.Name)
				} else {
					fileCount++
					tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'), "file %q must not have trailing slash", e.Name)
				}
			}
			tassert.Fatalf(t, dirCount == numDirs, "pageSize=%d: expected %d dirs, got %d", ps, numDirs, dirCount)
			tassert.Fatalf(t, fileCount == numFiles, "pageSize=%d: expected %d files, got %d", ps, numFiles, fileCount)

			// Must be lexicographical for token correctness.
			for i := 1; i < len(allEntries); i++ {
				tassert.Fatalf(t, allEntries[i-1].Name < allEntries[i].Name,
					"pageSize=%d: not lex-ordered: %q >= %q", ps, allEntries[i-1].Name, allEntries[i].Name)
			}
		})
	}
}

func TestLsoNoRecursionExactPageBoundary(t *testing.T) {
	const (
		numDirs       = 15
		perDir        = 4
		numFiles      = 45
		expectedTotal = numDirs + numFiles
	)

	var (
		bck      = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		proxyURL = tools.RandomProxyURL(t)
		bp       = tools.BaseAPIParams(proxyURL)
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	put := func(nm string) {
		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		_, err = api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: nm, Reader: reader})
		tassert.CheckFatal(t, err)
	}
	for i := range numDirs {
		for j := range perDir {
			put(fmt.Sprintf("d%03d/f%02d", i, j))
		}
	}
	for i := range numFiles {
		put(fmt.Sprintf("f%03d", i))
	}

	checkLsoPages(t, bp, bck, expectedTotal, apc.LsNoRecursion, []int64{60, 30, 20, 15, 12, 10, 5, 3, 2, 1})

	msg := &apc.LsoMsg{Flags: apc.LsNoRecursion, PageSize: 7}
	lst, err := api.ListObjects(bp, bck, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	var dirCount, fileCount int
	for _, en := range lst.Entries {
		if en.IsAnyFlagSet(apc.EntryIsDir) {
			dirCount++
		} else {
			fileCount++
		}
	}
	tassert.Errorf(t, dirCount == numDirs, "expected %d dirs, got %d", numDirs, dirCount)
	tassert.Errorf(t, fileCount == numFiles, "expected %d files, got %d", numFiles, fileCount)
}

func TestLsoNoRecursion_NonExistingAndPartialPrefixes(t *testing.T) {
	var (
		bck        = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// populate a few well-known names to probe prefix behavior
	objs := []string{
		"alpha/file1",
		"alpha/file2",
		"alpha/beta/x1",
		"alpha/beta/x2",
		"alpha2/top",
		"alphabet/soup",
		"zeta",
	}
	for _, nm := range objs {
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nm, Reader: reader})
		tassert.CheckFatal(t, err)
	}

	type tc struct {
		name   string
		prefix string
		// expected entry names (dirs must include trailing slash)
		want map[string]bool
	}

	tests := []tc{
		{
			name:   "non_existing_prefix_no_matches",
			prefix: "does-not-exist/",
			want:   map[string]bool{}, // expect empty
		},
		{
			name: "partial_prefix_without_slash_matches_multiple_groups",

			// match alpha/, alpha2, alphabet/
			// it should still be lex-ordered; entries returned must start with "alp".
			prefix: "alp",

			// validate via invariants below
			want: nil,
		},
		{
			name:   "prefix_is_not_dir_boundary",
			prefix: "alpha/b", // matches alpha/beta/... but isn't "alpha/b/"
			want:   nil,
		},
		{
			name:   "existing_dir_prefix_with_slash",
			prefix: "alpha/",
			want: map[string]bool{
				"alpha/beta/": true,
				"alpha/file1": true,
				"alpha/file2": true,
			},
		},
		{
			name:   "existing_nested_dir_prefix_with_slash",
			prefix: "alpha/beta/",
			want: map[string]bool{
				"alpha/beta/x1": true,
				"alpha/beta/x2": true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := &apc.LsoMsg{Prefix: tt.prefix, Flags: apc.LsNoRecursion, PageSize: 3}

			var allEntries []*cmn.LsoEnt
			for {
				lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
				tassert.CheckFatal(t, err)
				allEntries = append(allEntries, lst.Entries...)
				if lst.ContinuationToken == "" {
					break
				}
				msg.ContinuationToken = lst.ContinuationToken
			}

			// check invariants: no dups, lex order, trailing slash for dirs, all names must have the prefix
			seen := make(map[string]bool)
			for i, e := range allEntries {
				tassert.Fatalf(t, strings.HasPrefix(e.Name, tt.prefix),
					"entry %d %q does not have prefix %q", i, e.Name, tt.prefix)

				tassert.Fatalf(t, !seen[e.Name], "duplicate %q", e.Name)
				seen[e.Name] = true

				if e.IsAnyFlagSet(apc.EntryIsDir) {
					tassert.Fatalf(t, cos.IsLastB(e.Name, '/'), "dir %q missing trailing slash", e.Name)
				} else {
					tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'), "file %q must not have trailing slash", e.Name)
				}
			}
			for i := 1; i < len(allEntries); i++ {
				tassert.Fatalf(t, allEntries[i-1].Name < allEntries[i].Name,
					"not lex-ordered: %q >= %q", allEntries[i-1].Name, allEntries[i].Name)
			}

			// validate
			if tt.want != nil {
				tassert.Fatalf(t, len(allEntries) == len(tt.want),
					"expected %d entries, got %d", len(tt.want), len(allEntries))
				for _, e := range allEntries {
					tassert.Fatalf(t, tt.want[e.Name], "unexpected entry %q", e.Name)
				}
			}
		})
	}
}

func TestLsoNoRecursion_DirBoundaryVsUnderscoreCollision(t *testing.T) {
	var (
		bck        = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// corner cases including:
	//   p/aaa/bbb/1
	//   p/aaa/bbb/2
	//   p/aaa/bbb_object
	objs := []string{
		"p/aaa/bbb/1",
		"p/aaa/bbb/2",
		"p/aaa/bbb_object_name",
		"p/aaa/bbb0",
		"p/aaa/ccc/1",
		"p/aaa/ccc_object",
	}
	for _, nm := range objs {
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nm, Reader: reader})
		tassert.CheckFatal(t, err)
	}

	msg := &apc.LsoMsg{
		Prefix:   "p/aaa/",
		Flags:    apc.LsNoRecursion,
		PageSize: 1, // maximize token pressure + ordering dependency
	}

	var allEntries []*cmn.LsoEnt
	for {
		lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
		tassert.CheckFatal(t, err)
		allEntries = append(allEntries, lst.Entries...)
		if lst.ContinuationToken == "" {
			break
		}
		msg.ContinuationToken = lst.ContinuationToken
	}

	// expected:
	want := map[string]bool{
		"p/aaa/bbb/":            true,
		"p/aaa/ccc/":            true,
		"p/aaa/bbb0":            true,
		"p/aaa/bbb_object_name": true,
		"p/aaa/ccc_object":      true,
	}
	tassert.Fatalf(t, len(allEntries) == len(want), "expected %d entries, got %d", len(want), len(allEntries))

	seen := make(map[string]bool)
	for _, e := range allEntries {
		tassert.Fatalf(t, want[e.Name], "unexpected entry %q", e.Name)
		tassert.Fatalf(t, !seen[e.Name], "duplicate entry %q", e.Name)
		seen[e.Name] = true

		if e.IsAnyFlagSet(apc.EntryIsDir) {
			tassert.Fatalf(t, cos.IsLastB(e.Name, '/'), "dir %q missing trailing slash", e.Name)
		} else {
			tassert.Fatalf(t, !cos.IsLastB(e.Name, '/'), "file %q must not have trailing slash", e.Name)
		}
	}

	// lex order must hold
	for i := 1; i < len(allEntries); i++ {
		tassert.Fatalf(t, allEntries[i-1].Name < allEntries[i].Name,
			"not lex-ordered: %q >= %q", allEntries[i-1].Name, allEntries[i].Name)
	}
}

// paging must not lose the siblings of a directory that sort before it
func TestLsoDirSiblingsBeforeSlash(t *testing.T) {
	var (
		bck        = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		objs       []string
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	for i := range 20 {
		objs = append(objs, fmt.Sprintf("p/d/%03d", i))
	}
	for i := range 10 {
		objs = append(objs, fmt.Sprintf("p/d.%03d", i), fmt.Sprintf("p/d-%03d", i), fmt.Sprintf("p/d+%03d", i))
	}
	objs = append(objs, "p/d.x/a", "p/d.x/b")
	for _, nm := range objs {
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nm, Reader: reader})
		tassert.CheckFatal(t, err)
	}

	wantNoRecurs := []string{"p/d.x/", "p/d/"}
	for _, nm := range objs {
		if !strings.HasPrefix(nm, "p/d/") && !strings.HasPrefix(nm, "p/d.x/") {
			wantNoRecurs = append(wantNoRecurs, nm)
		}
	}

	tests := []struct {
		name  string
		flags uint64
		want  []string
	}{
		{name: "recursive", want: objs},
		{name: "no-recursion", flags: apc.LsNoRecursion, want: wantNoRecurs},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want := slices.Sorted(slices.Values(test.want))
			for _, pageSize := range []int64{1, 3, 7} {
				var (
					names []string
					msg   = &apc.LsoMsg{Prefix: "p/", Flags: test.flags, PageSize: pageSize}
				)
				for {
					lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
					tassert.CheckFatal(t, err)
					for _, en := range lst.Entries {
						names = append(names, en.Name)
					}
					if lst.ContinuationToken == "" {
						break
					}
					msg.ContinuationToken = lst.ContinuationToken
				}
				tassert.Fatalf(t, slices.Equal(names, want), "page-size %d: listed %q, expected %q", pageSize, names, want)
			}
		})
	}
}

// ls --diff must report the remotely deleted names before a directory and after the last remote name
func TestLsoDiffDirSiblings(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		remoteBP   = tools.BaseAPIParams(tools.RemoteCluster.URL)
		remoteBck  = cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
		bck        = cmn.Bck{Name: remoteBck.Name, Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID}}
		smap       = tools.GetClusterMap(t, proxyURL)
		middle     = "p/d/000."
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// page size one: the owner of the deletion has no remote entry on page two
	if smap.CountActiveTs() > 1 {
		middle = tools.GenerateObjectNameForTarget("p/d/001", middle, bck, smap, false)
	}
	removed := []string{"p/d-1", "p/d.json", middle, "p/e"}
	objs := slices.Clone(removed)
	for i := range 10 {
		objs = append(objs, fmt.Sprintf("p/d/%03d", i))
	}
	for _, nm := range objs {
		reader, _ := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nm, Reader: reader})
		tassert.CheckFatal(t, err)
	}
	for _, nm := range removed {
		tassert.CheckFatal(t, api.DeleteObject(remoteBP, remoteBck, nm))
	}

	slices.Sort(objs)
	for _, pageSize := range []int64{1, 3} {
		var (
			names, got []string
			msg        = &apc.LsoMsg{Prefix: "p/", PageSize: pageSize}
		)
		msg.AddProps(apc.GetPropsName, apc.GetPropsSize, apc.GetPropsCustom)
		msg.SetFlag(apc.LsDiff)
		for {
			req := msg.Clone()
			lst, err := api.ListObjectsPage(baseParams, bck, msg, api.ListArgs{})
			tassert.CheckFatal(t, err)
			if req.ContinuationToken != "" {
				replay, err := api.ListObjectsPage(baseParams, bck, req, api.ListArgs{})
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, reflect.DeepEqual(replay, lst), "page-size %d: replay differs after %d entries", pageSize, len(names))
			}
			for _, en := range lst.Entries {
				names = append(names, en.Name)
				if en.IsAnyFlagSet(apc.EntryVerRemoved) {
					got = append(got, en.Name)
				}
			}
			if lst.ContinuationToken == "" {
				break
			}
		}
		tassert.Fatalf(t, slices.Equal(names, objs), "page-size %d: listed %q, expected %q", pageSize, names, objs)
		tassert.Fatalf(t, slices.Equal(got, removed),
			"page-size %d: version-removed %v, expected %v", pageSize, got, removed)
	}
}
