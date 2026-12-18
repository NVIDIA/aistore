// Package fs_test provides tests for fs package
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs_test

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"sort"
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
