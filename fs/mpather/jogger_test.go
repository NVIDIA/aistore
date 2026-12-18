// Package mpather provides per-mountpath concepts.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package mpather_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/fs/mpather"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"
)

func TestJoggerGroup(t *testing.T) {
	var (
		desc = tools.ObjectsDesc{
			CTs: []tools.ContentTypeDesc{
				{Type: fs.WorkCT, ContentCnt: 10},
				{Type: fs.ObjCT, ContentCnt: 500},
			},
			MountpathsCnt: 10,
			ObjectSize:    cos.KiB,
		}
		out     = tools.PrepareObjects(t, desc)
		counter = atomic.NewInt32(0)
	)
	defer os.RemoveAll(out.Dir)

	opts := &mpather.JgroupOpts{
		Bck: *out.Bck,
		CTs: []string{fs.ObjCT},
		VisitObj: func(_ *core.LOM, buf []byte) error {
			tassert.Errorf(t, len(buf) == 0, "buffer expected to be empty")
			counter.Inc()
			return nil
		},
	}
	jg := mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
	jg.Run()
	<-jg.ListenFinished()

	tassert.Errorf(
		t, int(counter.Load()) == len(out.FQNs[fs.ObjCT]),
		"invalid number of objects visited (%d vs %d)", counter.Load(), len(out.FQNs[fs.ObjCT]),
	)

	err := jg.Stop()
	tassert.CheckFatal(t, err)
}

func TestJoggerGroupNoPreload(t *testing.T) {
	var (
		desc = tools.ObjectsDesc{
			CTs: []tools.ContentTypeDesc{
				{Type: fs.WorkCT, ContentCnt: 10},
				{Type: fs.ObjCT, ContentCnt: 500},
			},
			MountpathsCnt: 10,
			ObjectSize:    cos.KiB,
		}
		out     = tools.PrepareObjects(t, desc)
		counter = atomic.NewInt32(0)
	)
	defer os.RemoveAll(out.Dir)

	opts := &mpather.JgroupOpts{
		Bck: *out.Bck,
		CTs: []string{fs.ObjCT},
		VisitObj: func(lom *core.LOM, buf []byte) error {
			tassert.Fatalf(t, len(buf) == 0, "buffer expected to be empty")
			tassert.Errorf(t, lom.Lsize(true /*unit-test bypass*/) == 0, "jogger unexpectedly pre-loaded LOM")
			if err := lom.Load(false, false); err != nil {
				return err
			}
			tassert.Errorf(t, lom.Lsize() == desc.ObjectSize, "unexpected object size after callback-side load")
			counter.Inc()
			return nil
		},
	}
	jg := mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
	jg.Run()
	<-jg.ListenFinished()

	tassert.Errorf(
		t, int(counter.Load()) == len(out.FQNs[fs.ObjCT]),
		"invalid number of objects visited (%d vs %d)", counter.Load(), len(out.FQNs[fs.ObjCT]),
	)

	err := jg.Stop()
	tassert.CheckFatal(t, err)
}

func TestJoggerGroupError(t *testing.T) {
	var (
		desc = tools.ObjectsDesc{
			CTs: []tools.ContentTypeDesc{
				{Type: fs.ObjCT, ContentCnt: 50},
			},
			MountpathsCnt: 4,
			ObjectSize:    cos.KiB,
		}
		out     = tools.PrepareObjects(t, desc)
		counter = atomic.NewInt32(0)
	)
	defer os.RemoveAll(out.Dir)

	opts := &mpather.JgroupOpts{
		Bck: *out.Bck,
		CTs: []string{fs.ObjCT},
		VisitObj: func(_ *core.LOM, _ []byte) error {
			counter.Inc()
			return errors.New("oops")
		},
	}
	jg := mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
	jg.Run()
	<-jg.ListenFinished()

	tassert.Errorf(
		t, int(counter.Load()) <= desc.MountpathsCnt,
		"joggers should not visit more than #mountpaths objects",
	)

	err := jg.Stop()
	tassert.Errorf(t, err != nil && strings.Contains(err.Error(), "oops"), "expected an error")
}

// This test checks if single LOM error will cause all joggers to stop.
func TestJoggerGroupOneErrorStopsAll(t *testing.T) {
	var (
		totalObjCnt = 5000
		mpathsCnt   = 4
		failAt      = int32(totalObjCnt/mpathsCnt) / 5 // Fail more or less at 20% of objects jogged.
		desc        = tools.ObjectsDesc{
			CTs: []tools.ContentTypeDesc{
				{Type: fs.ObjCT, ContentCnt: totalObjCnt},
			},
			MountpathsCnt: mpathsCnt,
			ObjectSize:    cos.KiB,
		}
		out = tools.PrepareObjects(t, desc)

		mpaths      = fs.GetAvail()
		counters    = make(map[string]*atomic.Int32, len(mpaths))
		failOnMpath *fs.Mountpath
		failed      atomic.Bool
	)
	defer os.RemoveAll(out.Dir)

	for _, failOnMpath = range mpaths {
		counters[failOnMpath.Path] = atomic.NewInt32(0)
	}

	opts := &mpather.JgroupOpts{
		Bck: *out.Bck,
		CTs: []string{fs.ObjCT},
		VisitObj: func(lom *core.LOM, _ []byte) error {
			cnt := counters[lom.Mountpath().Path].Inc()

			// Fail only once, on one mpath.
			if cnt == failAt && failed.CAS(false, true) {
				failOnMpath = lom.Mountpath()
				return errors.New("oops")
			}
			return nil
		},
	}
	jg := mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
	jg.Run()
	<-jg.ListenFinished()

	for mpath, counter := range counters {
		// Expected at least one object to be skipped at each mountpath, when error occurred at 20% of objects jogged.
		visitCount := counter.Load()
		if mpath == failOnMpath.Path {
			tassert.Fatalf(t, visitCount == failAt, "jogger on fail mpath %q expected to visit %d: visited %d",
				mpath, failAt, visitCount)
		}
		tassert.Errorf(t, int(visitCount) <= out.MpathObjectsCnt[mpath],
			"jogger on mpath %q expected to visit at most %d, visited %d",
			mpath, out.MpathObjectsCnt[mpath], counter.Load())
	}

	err := jg.Stop()
	tassert.Errorf(t, err != nil && strings.Contains(err.Error(), "oops"), "expected an error")
}

func TestJoggerGroupMultiContentTypes(t *testing.T) {
	var (
		cts  = []string{fs.ObjCT, fs.ECSliceCT, fs.ECMetaCT}
		desc = tools.ObjectsDesc{
			CTs: []tools.ContentTypeDesc{
				{Type: fs.WorkCT, ContentCnt: 10},
				{Type: fs.ObjCT, ContentCnt: 541},
				{Type: fs.ECSliceCT, ContentCnt: 244},
				{Type: fs.ECMetaCT, ContentCnt: 405},
			},
			MountpathsCnt: 10,
			ObjectSize:    cos.KiB,
		}
		out = tools.PrepareObjects(t, desc)
	)
	defer os.RemoveAll(out.Dir)

	counters := make(map[string]*atomic.Int32, len(cts))
	for _, ct := range cts {
		counters[ct] = atomic.NewInt32(0)
	}
	opts := &mpather.JgroupOpts{
		Bck: *out.Bck,
		CTs: cts,
		VisitObj: func(_ *core.LOM, buf []byte) error {
			tassert.Errorf(t, len(buf) == 0, "buffer expected to be empty")
			counters[fs.ObjCT].Inc()
			return nil
		},
		VisitCT: func(ct *core.CT, buf []byte) error {
			tassert.Errorf(t, len(buf) == 0, "buffer expected to be empty")
			counters[ct.ContentType()].Inc()
			return nil
		},
	}
	jg := mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
	jg.Run()
	<-jg.ListenFinished()

	// NOTE: No need to check `fs.WorkCT == 0` since we would get panic when
	//  increasing the counter (counter for `fs.WorkCT` is not allocated).
	for _, ct := range cts {
		tassert.Errorf(
			t, int(counters[ct].Load()) == len(out.FQNs[ct]),
			"invalid number of %q visited (%d vs %d)", ct, counters[ct].Load(), len(out.FQNs[ct]),
		)
	}

	err := jg.Stop()
	tassert.CheckFatal(t, err)
}

// prefix must apply when joggers run selected buckets (`JgroupOpts.Buckets`)
func TestJoggerGroupBucketsPrefix(t *testing.T) {
	var (
		desc = tools.ObjectsDesc{
			CTs:           []tools.ContentTypeDesc{{Type: fs.ObjCT, ContentCnt: 300}},
			MountpathsCnt: 4,
			ObjectSize:    cos.KiB,
		}
		out   = tools.PrepareObjects(t, desc)
		names = make(chan string, 300)
	)
	defer os.RemoveAll(out.Dir)

	// all names
	opts := &mpather.JgroupOpts{
		Bck:      *out.Bck,
		CTs:      []string{fs.ObjCT},
		VisitObj: func(lom *core.LOM, _ []byte) error { names <- lom.ObjName; return nil },
	}
	jg := mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
	jg.Run()
	<-jg.ListenFinished()
	tassert.CheckFatal(t, jg.Stop())
	close(names)

	var (
		prefix   string
		expected int
		all      = make([]string, 0, 300)
	)
	for name := range names {
		all = append(all, name)
	}
	tassert.Fatalf(t, len(all) > 0, "no objects")
	prefix = all[0][:1]
	for _, name := range all {
		if strings.HasPrefix(name, prefix) {
			expected++
		}
	}
	tassert.Fatalf(t, expected < len(all), "prefix %q matches all %d objects - not a meaningful test", prefix, len(all))

	// selected buckets with prefix
	counter := atomic.NewInt32(0)
	opts = &mpather.JgroupOpts{
		Buckets: cmn.Bcks{*out.Bck},
		Prefix:  prefix,
		CTs:     []string{fs.ObjCT},
		VisitObj: func(lom *core.LOM, _ []byte) error {
			tassert.Errorf(t, strings.HasPrefix(lom.ObjName, prefix), "%q does not have prefix %q", lom.ObjName, prefix)
			counter.Inc()
			return nil
		},
	}
	jg = mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
	jg.Run()
	<-jg.ListenFinished()
	tassert.CheckFatal(t, jg.Stop())

	tassert.Errorf(t, int(counter.Load()) == expected, "prefix %q: visited %d, expected %d (of %d)",
		prefix, counter.Load(), expected, len(all))
}

// scoped walks skip ambiguous short names and visit matching literal names
func TestJoggerCorruptShortName(t *testing.T) {
	desc := tools.ObjectsDesc{
		CTs:           []tools.ContentTypeDesc{{Type: fs.ObjCT, ContentCnt: 50}},
		MountpathsCnt: 2,
		ObjectSize:    cos.KiB,
	}
	out := tools.PrepareObjects(t, desc)
	defer os.RemoveAll(out.Dir)

	avail := fs.GetAvail()
	tassert.Fatalf(t, len(avail) > 0, "no mountpaths")
	var fqn string
	for _, mi := range avail {
		fqn = mi.MakePathFQN(out.Bck, fs.ObjCT, fs.ShortenFntl("corrupt"))
		tassert.CheckFatal(t, os.WriteFile(fqn, []byte("x"), cos.PermRWR))
		tassert.CheckFatal(t, fs.SetXattr(fqn, fs.XattrLOM, []byte("not-lmeta")))
		break
	}

	run := func(prefix string) error {
		opts := &mpather.JgroupOpts{
			Bck:      *out.Bck,
			CTs:      []string{fs.ObjCT},
			Prefix:   prefix,
			VisitObj: func(lom *core.LOM, _ []byte) error { return lom.Load(false, false) },
		}
		jg := mpather.NewJgroup(opts, cmn.GCO.Get(), nil)
		jg.Run()
		<-jg.ListenFinished()
		return jg.Stop()
	}
	tassert.CheckFatal(t, run("o"))
	err := run("")
	tassert.Errorf(t, cmn.IsErrLmetaCorrupted(err), "unscoped walk: %v", err)

	// same length as a shortened name, but the slash makes it a literal
	const prefix = ".xdir/"
	literal := prefix + strings.Repeat("a", 60)
	tassert.CheckFatal(t, cos.Rename(fqn, filepath.Join(filepath.Dir(fqn), literal)))
	err = run(prefix)
	tassert.Errorf(t, cmn.IsErrLmetaCorrupted(err), "scoped walk of %q: %v", literal, err)
}
