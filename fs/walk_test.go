// Package fs_test provides tests for fs package
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2027 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"
)

func TestWalkBck(t *testing.T) {
	var (
		bck   = cmn.Bck{Name: "name", Provider: apc.AIS}
		tests = []struct {
			name     string
			mpathCnt int
			sorted   bool
		}{
			{name: "simple_sorted", mpathCnt: 1, sorted: true},
			{name: "10mpaths_sorted", mpathCnt: 10, sorted: true},
		}
	)

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fs.NewTestMFS(mock.NewIOS())

			mpaths := make([]string, 0, test.mpathCnt)
			defer func() {
				for _, mpath := range mpaths {
					os.RemoveAll(mpath)
				}
			}()

			for range test.mpathCnt {
				mpath := t.TempDir()

				err := cos.CreateDir(mpath)
				tassert.CheckFatal(t, err)

				_, err = fs.AddTestMpath(mpath, "daeID")
				tassert.CheckFatal(t, err)

				mpaths = append(mpaths, mpath)
			}

			avail, _ := fs.Get()
			var fileNames []string
			for _, mpath := range avail {
				dir := mpath.MakePathCT(&bck, fs.ObjCT)
				err := cos.CreateDir(dir)
				tassert.CheckFatal(t, err)

				_, names := tools.PrepareDirTree(t, tools.DirTreeDesc{
					InitDir: dir,
					Dirs:    rand.Int()%100 + 1,
					Files:   rand.Int()%100 + 1,
					Depth:   rand.Int()%4 + 1,
					Empty:   false,
				})
				fileNames = append(fileNames, names...)
			}

			var (
				objs = make([]string, 0, 100)
				fqns = make([]string, 0, 100)
			)
			err := fs.WalkBck(&fs.WalkBckOpts{
				WalkOpts: fs.WalkOpts{
					Bck: bck,
					CTs: []string{fs.ObjCT},
					Callback: func(fqn string, _ fs.DirEntry) error {
						var parsed fs.ParsedFQN
						err := parsed.Init(fqn)
						tassert.CheckError(t, err)
						objs = append(objs, parsed.ObjName)
						fqns = append(fqns, fqn)
						return nil
					},
					Sorted: test.sorted,
				},
			})
			tassert.CheckFatal(t, err)

			sorted := sort.IsSorted(sort.StringSlice(objs))
			tassert.Fatalf(t, sorted == test.sorted, "expected the output to be sorted=%t", test.sorted)

			sort.Strings(fqns)
			sort.Strings(fileNames)
			tassert.Fatalf(t, reflect.DeepEqual(fqns, fileNames), "found objects don't match expected objects")
		})
	}
}

func TestWalkBckSkipDir(t *testing.T) {
	rnd := cos.NowRand()
	type (
		mpathMeta struct {
			total int
			done  bool
		}
	)

	var (
		bck           = cmn.Bck{Name: "name", Provider: apc.AIS}
		mpathCnt      = 5 + rnd.Int()%5
		minObjectsCnt = 10
		mpaths        = make(map[string]*mpathMeta)
	)

	fs.NewTestMFS(mock.NewIOS())

	defer func() {
		for mpath := range mpaths {
			os.RemoveAll(mpath)
		}
	}()

	for range mpathCnt {
		mpath := t.TempDir()

		err := cos.CreateDir(mpath)
		tassert.CheckFatal(t, err)

		_, err = fs.AddTestMpath(mpath, "daeID")
		tassert.CheckFatal(t, err)
		mpaths[mpath] = &mpathMeta{total: 0, done: false}
	}

	avail, _ := fs.Get()
	for _, mpath := range avail {
		dir := mpath.MakePathCT(&bck, fs.ObjCT)
		err := cos.CreateDir(dir)
		tassert.CheckFatal(t, err)

		totalFilesCnt := rand.Int()%100 + minObjectsCnt
		for range totalFilesCnt {
			f, err := os.CreateTemp(dir, "")
			tassert.CheckFatal(t, err)
			f.Close()
		}
	}

	fqns := make([]string, 0, 100)
	err := fs.WalkBck(&fs.WalkBckOpts{
		WalkOpts: fs.WalkOpts{
			Bck: bck,
			CTs: []string{fs.ObjCT},
			Callback: func(fqn string, _ fs.DirEntry) error {
				fqns = append(fqns, fqn)
				return nil
			},
			Sorted: true,
		},
		ValidateCb: func(fqn string, de fs.DirEntry) error {
			var parsed fs.ParsedFQN
			if de.IsDir() {
				return nil
			}
			err := parsed.Init(fqn)
			tassert.CheckError(t, err)
			cos.Assert(!mpaths[parsed.Mountpath.Path].done)
			if rand.Int()%10 == 0 {
				mpaths[parsed.Mountpath.Path].done = true
				return filepath.SkipDir
			}
			mpaths[parsed.Mountpath.Path].total++
			return nil
		},
	})
	tassert.CheckFatal(t, err)

	expectedTotal := 0
	for _, meta := range mpaths {
		expectedTotal += meta.total
	}
	tassert.Fatalf(t, expectedTotal == len(fqns), "expected %d objects, got %d", expectedTotal, len(fqns))
}

// SkipDir on a file skips the remaining siblings, including in unsorted walks
func TestWalkCallbacks(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"prune", "skip", "keep"} {
		sub := filepath.Join(root, dir)
		tassert.CheckFatal(t, os.Mkdir(sub, cos.PermRWXRX))
		for _, name := range []string{"first", "second"} {
			tassert.CheckFatal(t, os.WriteFile(filepath.Join(sub, name), nil, cos.PermRWR))
		}
	}
	for _, sorted := range []bool{false, true} {
		t.Run(fmt.Sprintf("sorted=%t", sorted), func(t *testing.T) {
			opts := fs.WalkOpts{Dir: root, Sorted: sorted}
			var skipped, kept int
			opts.Callback = func(fqn string, de fs.DirEntry) error {
				if de.IsDir() {
					if filepath.Base(fqn) == "prune" {
						return filepath.SkipDir
					}
					return nil
				}
				switch filepath.Base(filepath.Dir(fqn)) {
				case "skip":
					skipped++
					return filepath.SkipDir
				case "keep":
					kept++
					return os.ErrNotExist // object disappeared
				default:
					t.Fatalf("visited %s", fqn)
				}
				return nil
			}
			tassert.CheckFatal(t, fs.Walk(&opts))
			tassert.Fatalf(t, skipped == 1 && kept == 2, "skipped %d, kept %d", skipped, kept)

			for _, stop := range []error{fs.ErrWalkStopped, cmn.NewErrAisBckNotFound(&cmn.Bck{Name: "gone", Provider: apc.AIS})} {
				n := 0
				opts.Callback = func(_ string, de fs.DirEntry) error {
					if de.IsDir() {
						return nil
					}
					n++
					return stop
				}
				err := fs.Walk(&opts)
				want := stop
				if stop == fs.ErrWalkStopped {
					want = nil
				}
				tassert.Fatalf(t, err == want && n == 1, "visited %d files, got %v, want %v", n, err, want)
			}
		})
	}
}

// LPI must see the first error, including one that Walk would skip
func TestWalkSortedError(t *testing.T) {
	root := t.TempDir()
	tassert.CheckFatal(t, os.WriteFile(filepath.Join(root, "object"), nil, cos.PermRWR))
	err := fs.WalkSorted(root, func(_ string, de fs.DirEntry) error {
		if de.IsDir() {
			return nil
		}
		return os.ErrNotExist
	})
	tassert.Fatalf(t, err == os.ErrNotExist, "got %v", err)
}

func TestWalkPrefix(t *testing.T) {
	bck := cmn.Bck{Name: "name", Provider: apc.AIS}
	fs.NewTestMFS(mock.NewIOS())
	mpath := t.TempDir()
	mi, err := fs.AddTestMpath(mpath, "daeID")
	tassert.CheckFatal(t, err)
	bdir := mi.MakePathCT(&bck, fs.ObjCT)

	short := fs.ShortenFntl("long")
	for _, name := range []string{"abc/x", "abc/y/z", "abcdef", "abcd/w", "ab/q", "zzz", short} {
		fqn := filepath.Join(bdir, name)
		tassert.CheckFatal(t, cos.CreateDir(filepath.Dir(fqn)))
		tassert.CheckFatal(t, os.WriteFile(fqn, nil, cos.PermRWR))
	}

	tests := []struct {
		prefix string
		want   []string
	}{
		{"abc/", []string{short, "abc/x", "abc/y/z"}},
		{"abc", []string{short, "abc/x", "abc/y/z", "abcd/w", "abcdef"}},
		{"abc/y", []string{short, "abc/y/z"}},
		{"ab/", []string{short, "ab/q"}},
	}
	for _, test := range tests {
		var got []string
		opts := &fs.WalkOpts{
			Mi:  mi,
			Bck: bck,
			CTs: []string{fs.ObjCT},
			Callback: func(fqn string, de fs.DirEntry) error {
				if !de.IsDir() {
					got = append(got, fqn[len(bdir)+1:])
				}
				return nil
			},
		}
		tassert.CheckFatal(t, fs.WalkPrefix(opts, test.prefix))
		sort.Strings(got)
		tassert.Errorf(t, reflect.DeepEqual(got, test.want), "prefix %q: got %v, want %v", test.prefix, got, test.want)
	}
}

// keep the directory and its prefixed siblings on the same mountpath
func TestWalkBckPrefix(t *testing.T) {
	bck := cmn.Bck{Name: "name", Provider: apc.AIS}
	fs.NewTestMFS(mock.NewIOS())
	mi, err := fs.AddTestMpath(t.TempDir(), "daeID")
	tassert.CheckFatal(t, err)
	bdir := mi.MakePathCT(&bck, fs.ObjCT)

	// shortened (FNTL) name at the bucket root: original name may have the prefix
	short := fs.ShortenFntl("long-name")
	tassert.CheckFatal(t, cos.CreateDir(bdir))
	tassert.CheckFatal(t, os.WriteFile(filepath.Join(bdir, short), nil, cos.PermRWR))

	for _, dir := range []string{"", "p/q/"} {
		for _, name := range []string{"ab-1", "ab/x", "ab/y/z", "ab0/w", "ac", "other/file"} {
			fqn := filepath.Join(bdir, dir+name)
			tassert.CheckFatal(t, cos.CreateDir(filepath.Dir(fqn)))
			tassert.CheckFatal(t, os.WriteFile(fqn, nil, cos.PermRWR))
		}
		for _, test := range []struct {
			prefix string
			want   []string
		}{
			{"ab", []string{"ab-1", "ab/x", "ab/y/z", "ab0/w"}},
			{"ab/", []string{"ab/x", "ab/y/z"}},
			{"ab-", []string{"ab-1"}},
			{"ab-1/", nil},
			{"ab-1/x", nil},
			{"ab-1/x/", nil},
			{"missing/x", nil},
		} {
			var got []string
			opts := &fs.WalkBckOpts{WalkOpts: fs.WalkOpts{
				Bck: bck, CTs: []string{fs.ObjCT}, Sorted: true, Prefix: dir + test.prefix,
				Callback: func(fqn string, _ fs.DirEntry) error {
					got = append(got, fqn[len(bdir)+1:])
					return nil
				},
			}}
			tassert.CheckFatal(t, fs.WalkBck(opts))
			for i := range test.want {
				test.want[i] = dir + test.want[i]
			}
			if !strings.Contains(opts.Prefix, "/") {
				test.want = append([]string{short}, test.want...)
			}
			tassert.Errorf(t, reflect.DeepEqual(got, test.want), "prefix %q: got %v, want %v", opts.Prefix, got, test.want)
		}
	}
}

// an object on one mountpath must not mask a directory on another
func TestWalkBckPrefixAcrossMountpaths(t *testing.T) {
	bck := cmn.Bck{Name: "name", Provider: apc.AIS}
	fs.NewTestMFS(mock.NewIOS())
	var want string
	for _, name := range []string{"a", "a/b/c"} {
		mi, err := fs.AddTestMpath(t.TempDir(), "daeID")
		tassert.CheckFatal(t, err)
		fqn := mi.MakePathFQN(&bck, fs.ObjCT, name)
		tassert.CheckFatal(t, cos.CreateDir(filepath.Dir(fqn)))
		tassert.CheckFatal(t, os.WriteFile(fqn, nil, cos.PermRWR))
		if name == "a/b/c" {
			want = fqn
		}
	}

	var got []string
	err := fs.WalkBck(&fs.WalkBckOpts{WalkOpts: fs.WalkOpts{
		Bck: bck, CTs: []string{fs.ObjCT}, Sorted: true, Prefix: "a/b/",
		Callback: func(fqn string, _ fs.DirEntry) error {
			got = append(got, fqn)
			return nil
		},
	}})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(got) == 1 && got[0] == want, "got %q, expected %q", got, want)
}

// compare a directory, a partial name and a miss in the same wide parent
func BenchmarkWalkPrefix(b *testing.B)     { benchmarkWalkPrefix(b, 10_000) }
func BenchmarkWalkPrefix100K(b *testing.B) { benchmarkWalkPrefix(b, 100_000) }

func benchmarkWalkPrefix(b *testing.B, count int) {
	bck := cmn.Bck{Name: "name", Provider: apc.AIS}
	fs.NewTestMFS(mock.NewIOS())
	mi, err := fs.AddTestMpath(b.TempDir(), "daeID")
	tassert.CheckFatal(b, err)
	root := mi.MakePathCT(&bck, fs.ObjCT)
	tassert.CheckFatal(b, cos.CreateDir(filepath.Join(root, "p/q/ab")))
	for i := range 64 {
		tassert.CheckFatal(b, os.WriteFile(filepath.Join(root, "p/q/ab", strconv.Itoa(i)), nil, cos.PermRWR))
	}
	for i := range count {
		name := fmt.Sprintf("p/q/other-%08x", uint32(i)*2654435761)
		tassert.CheckFatal(b, os.WriteFile(filepath.Join(root, name), nil, cos.PermRWR))
	}
	for _, prefix := range []string{"p/q/ab/", "p/q/ab", "p/q/a", "p/q/missing", "p/q/other-"} {
		b.Run(prefix, func(b *testing.B) {
			opts := &fs.WalkOpts{
				Mi: mi, Bck: bck, CTs: []string{fs.ObjCT}, Sorted: true, Prefix: prefix,
				Callback: func(string, fs.DirEntry) error { return nil },
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := fs.Walk(opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
