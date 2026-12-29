// Package core provides core metadata and in-cluster API
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package core

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/tools/tassert"

	onexxh "github.com/OneOfOne/xxhash"
)

//
// headbatch ----------------------------------------------------------------
//

type (
	hdbTarget struct {
		Target
		batchErr error                    // HeadBatchT2T fails with this error
		onBatch  func()                   // HeadBatchT2T calls it first
		nop      bool                     // HeadBatchT2T answers and records nothing (benchmark)
		status   map[string]apc.HdbStatus // HeadBatchT2T answer by "bck/obj"
		heads    map[string]hdbHead       // HeadObjT2T answer by "bck/obj"
		names    map[string][]string      // the objects in all HeadBatchT2T calls by peer ID
		items    map[string]cmn.HdbIn     // the last request item by "bck/obj"
		size     int64                    // sum of the sizes in all HeadBatchT2T requests
		sowner   hdbSowner
		smap     *meta.Smap   // the current Smap at NewHdbBatcher
		cs       fs.CapStatus // zero: best-effort
		nmpath   int          // mountpaths and senders (zero: one)
		mu       sync.Mutex   // protects names, items, and size
	}
	hdbHead struct {
		op  *cmn.ObjectPropsV2
		err error
	}
	hdbDone   map[string]HdbEnt
	hdbBowner struct{ meta.BMD }
	// the batcher calls only Get
	hdbSowner struct {
		meta.Sowner
		smap atomic.Pointer[meta.Smap]
	}
	// IsAborted and ChanAbort as in xact.Base
	hdbStopper struct {
		cos.Stopper
		ch      chan error
		aborted atomic.Bool
	}
	// the first callback blocks until release (holds the sender)
	hdbBlockingCB struct {
		entered chan struct{}
		open    chan struct{}
		first   sync.Once
		once    sync.Once
	}
)

var hdbOa = &cmn.ObjAttrs{Cksum: cos.NewCksum(cos.ChecksumOneXxh, "0123456789abcdef")}

// above the high watermark: strict
var hdbHigh = fs.CapStatus{HighWM: 90, PctMax: 91}

func (t *hdbTarget) HeadBatchT2T(req *cmn.HdbReq, tsi *meta.Snode) (*apc.HdbResp, error) {
	if t.onBatch != nil {
		t.onBatch()
	}
	if t.batchErr != nil {
		return nil, t.batchErr
	}
	resp := apc.NewHdbResp(len(req.In))
	if t.nop {
		return resp, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range req.In {
		in := &req.In[i]
		name := req.Bcks[in.Bidx].Name + "/" + in.Name
		t.names[tsi.ID()] = append(t.names[tsi.ID()], name)
		cp := *in
		cp.CustomMD, cp.Cksum = maps.Clone(in.CustomMD), in.Cksum.Clone()
		t.items[name] = cp
		t.size += in.Size
		status, ok := t.status[name]
		if !ok {
			status = apc.HdbSame
		}
		var cause error
		if status == apc.HdbDiverged {
			cause = errors.New("diverged " + name)
		}
		resp.Set(i, status, cause)
	}
	return resp, nil
}

func (*hdbTarget) Bowner() meta.Bowner { return hdbBuckets }

func (t *hdbTarget) Sowner() meta.Sowner { return &t.sowner }

func (o *hdbSowner) Get() *meta.Smap { return o.smap.Load() }

func (t *hdbTarget) HeadObjT2T(lom *LOM, _ *meta.Snode, _ ...string) (*cmn.ObjectPropsV2, error) {
	h := t.heads[lom.Bck().Name+"/"+lom.ObjName]
	return h.op, h.err
}

func newHdbStopper() *hdbStopper { return &hdbStopper{ch: make(chan error, 1)} }

func (s *hdbStopper) IsAborted() bool         { return s.aborted.Load() }
func (s *hdbStopper) ChanAbort() <-chan error { return s.ch }

func (s *hdbStopper) abort() {
	s.aborted.Store(true)
	s.ch <- errors.New("abort")
	close(s.ch)
}

func (d hdbDone) cb(ent *HdbEnt) { d[hdbKey(ent)] = *ent }

func newHdbBlockingCB() *hdbBlockingCB {
	return &hdbBlockingCB{entered: make(chan struct{}), open: make(chan struct{})}
}

func (g *hdbBlockingCB) release() { g.once.Do(func() { close(g.open) }) }

func (g *hdbBlockingCB) cb(*HdbEnt) {
	g.first.Do(func() {
		close(g.entered)
		<-g.open
	})
}

var hdbBuckets = newHdbBowner()

// buckets "a", "b", and "c" (lif.LOM needs them)
func newHdbBowner() *hdbBowner {
	o := &hdbBowner{meta.BMD{Providers: make(meta.Providers)}}
	for i, name := range []string{"a", "b", "c"} {
		o.Add(meta.NewBck(name, apc.AIS, cmn.NsGlobal, &cmn.Bprops{BID: NewBID(uint64(i+1), true)}))
	}
	return o
}

func (o *hdbBowner) Get() *meta.BMD { return &o.BMD }

// install the peer and make a batcher
func hdbInit(tb testing.TB, tt *hdbTarget, args *HdbArgs) (*HdbBatcher, hdbDone) {
	prev := T
	T = tt
	tb.Cleanup(func() { T = prev })
	tt.names, tt.items = make(map[string][]string), make(map[string]cmn.HdbIn)
	if args.Smap == nil {
		args.Smap = hdbSmap(1, nil, "t1", "t2")
	}
	tt.sowner.smap.Store(cos.NonZero(tt.smap, args.Smap))
	fs.NewTestMFS(nil)
	for i := range max(tt.nmpath, 1) {
		_, err := fs.AddTestMpath(tb.TempDir(), fmt.Sprintf("t%d", i))
		tassert.CheckFatal(tb, err)
	}
	done := make(hdbDone)
	if args.Cb == nil {
		args.Cb = done.cb
	}
	if args.Abort == nil {
		args.Abort = newHdbStopper()
	}
	hb := NewHdbBatcher(args)
	hb.capFn = func() fs.CapStatus { return tt.cs }
	hdbPinLoad(hb, 0) // not the load of the host
	return hb, done
}

// pin the load sample (zero: do not throttle)
func hdbPinLoad(hb *HdbBatcher, sleep time.Duration) {
	hb.thr.sleep.Store(int64(sleep))
	hb.thr.next.Store(math.MaxInt64)
}

// wait until an Add waits for a sender
func hdbWaited(tb testing.TB, hb *HdbBatcher) {
	deadline := time.Now().Add(10 * time.Second)
	for hb.cnt.waited.Load() == 0 {
		tassert.Fatalf(tb, time.Now().Before(deadline), "Add did not wait for a sender")
		time.Sleep(time.Millisecond)
	}
}

// the LOM of the object with the attributes
func hdbLOM(tb testing.TB, bck, name string, oa *cmn.ObjAttrs) *LOM {
	lom := AllocLOM(name)
	b := meta.Bck{Name: bck, Provider: apc.AIS, Ns: cmn.NsGlobal}
	tassert.CheckFatal(tb, lom.InitBck(&b))
	lom.setbid(lom.Bprops().BID) // loaded
	lom.CopyAttrs(oa, false /*skipCksum*/)
	return lom
}

// the batcher must not keep the LOM
func hdbAdd(tb testing.TB, hb *HdbBatcher, tsi *meta.Snode, bck, name string, oa *cmn.ObjAttrs) {
	lom := hdbLOM(tb, bck, name, oa)
	hb.Add(lom, tsi)
	FreeLOM(lom)
}

func hdbKey(ent *HdbEnt) string { return ent.bck.Name + "/" + ent.name }

func hdbPeer(tid string) *meta.Snode { return &meta.Snode{DaeID: tid} }

func hdbSmap(ver int64, pids []string, tids ...string) *meta.Smap {
	smap := &meta.Smap{Version: ver, Pmap: make(meta.NodeMap), Tmap: make(meta.NodeMap)}
	for _, pid := range pids {
		smap.Pmap[pid] = hdbPeer(pid)
	}
	for _, tid := range tids {
		smap.Tmap[tid] = hdbPeer(tid)
	}
	return smap
}

func hdbCheckStats(tb testing.TB, st, want HdbStats) {
	tassert.Errorf(tb, st == want, "stats: got %+v, expected %+v", st, want)
}

// full groups go out at once and End sends the partial groups
func TestHdbBatcherBatches(t *testing.T) {
	tt := &hdbTarget{status: map[string]apc.HdbStatus{"a/o2": apc.HdbMissing, "b/o3": apc.HdbDiverged}, cs: hdbHigh}
	hb, done := hdbInit(t, tt, &HdbArgs{Size: 4})
	for i := range 5 {
		bck := []string{"a", "b"}[i%2]
		hdbAdd(t, hb, hdbPeer("t1"), bck, fmt.Sprintf("o%d", i), &cmn.ObjAttrs{Size: int64(i + 1)})
	}
	for i := range 3 {
		hdbAdd(t, hb, hdbPeer("t2"), "c", fmt.Sprintf("o%d", i), hdbOa)
	}
	st := hb.End()

	tassert.Errorf(t, slices.Equal(tt.names["t1"], []string{"a/o0", "b/o1", "a/o2", "b/o3"}) && len(tt.names["t2"]) == 3,
		"batches: %v", tt.names)
	tassert.Errorf(t, tt.size == 1+2+3+4, "the request must carry the attributes: size %d", tt.size)
	tassert.Errorf(t, done["a/o2"].Status == apc.HdbMissing && done["b/o3"].Status == apc.HdbDiverged &&
		done["b/o3"].Cause == "diverged b/o3", "a/o2: %s, b/o3: %s %q", done["a/o2"].Status, done["b/o3"].Status, done["b/o3"].Cause)
	tassert.Errorf(t, len(done) == 8, "%d completed", len(done))
	hdbCheckStats(t, st, HdbStats{Batches: 2, Fellback: 1, Partial: 2})
}

// an unsupported peer gets per-object HEAD
func TestHdbBatcherFallback(t *testing.T) {
	var (
		cksum = cos.NewCksum(cos.ChecksumOneXxh, "0123456789abcdef")
		props = func(size int64, md cos.StrKVs) hdbHead {
			return hdbHead{op: &cmn.ObjectPropsV2{ObjAttrs: cmn.ObjAttrs{Size: size, Cksum: cksum, CustomMD: md}}}
		}
	)
	tests := map[string]struct {
		head   hdbHead
		status apc.HdbStatus
	}{
		"same":     {props(10, nil), apc.HdbSame},
		"diverged": {props(20, nil), apc.HdbDiverged},
		"crc32c":   {props(10, cos.StrKVs{cmn.CRC32CObjMD: "bb"}), apc.HdbDiverged}, // only a custom key differs
		"missing":  {hdbHead{err: cmn.NewErrHTTP(nil, cos.NewErrNotFound(nil, "object"), http.StatusNotFound)}, apc.HdbMissing},
		"bucket":   {hdbHead{err: &cmn.ErrHTTP{Status: http.StatusNotFound, TypeCode: "ErrBckNotFound"}}, apc.HdbFailed},
		"untyped":  {hdbHead{err: &cmn.ErrHTTP{Status: http.StatusNotFound}}, apc.HdbFailed},
		"failed":   {hdbHead{err: errors.New("broken pipe")}, apc.HdbFailed},
		"noprops":  {hdbHead{}, apc.HdbFailed},
	}
	oa := &cmn.ObjAttrs{Size: 10, Cksum: cksum, CustomMD: cos.StrKVs{cmn.CRC32CObjMD: "aa"}}
	tt := &hdbTarget{batchErr: fmt.Errorf("t1: %w", cmn.ErrHdbUnsupported), heads: make(map[string]hdbHead, len(tests)), cs: hdbHigh}
	hb, done := hdbInit(t, tt, &HdbArgs{})
	for name, test := range tests {
		tt.heads["a/"+name] = test.head
		hdbAdd(t, hb, hdbPeer("t1"), "a", name, oa)
	}
	st := hb.End()

	for name, test := range tests {
		ent := done["a/"+name]
		tassert.Errorf(t, ent.Status == test.status, "%s: got %s, expected %s", name, ent.Status, test.status)
		if ent.Status == apc.HdbFailed {
			tassert.Errorf(t, cmn.IsErrBucketLevel(ent.FailedErr()) == (name == "bucket"), "%s: unexpected failure %q", name, ent.Cause)
		}
	}
	hdbCheckStats(t, st, HdbStats{Batches: 1, Fellback: int64(len(tests)), Partial: 1})
}

// AddAs: the peer checks the name in the other bucket
func TestHdbBatcherAddAs(t *testing.T) {
	notFound := hdbHead{err: cmn.NewErrHTTP(nil, cos.NewErrNotFound(nil, "object"), http.StatusNotFound)}
	for name, batchErr := range map[string]error{"batch": nil, "fallback": fmt.Errorf("t1: %w", cmn.ErrHdbUnsupported)} {
		t.Run(name, func(t *testing.T) {
			tt := &hdbTarget{
				batchErr: batchErr,
				status:   map[string]apc.HdbStatus{"b/o2": apc.HdbMissing},
				heads:    map[string]hdbHead{"b/o2": notFound},
			}
			hb, done := hdbInit(t, tt, &HdbArgs{Size: 2})
			for _, objName := range []string{"o1", "o2"} {
				lom := hdbLOM(t, "a", objName, hdbOa)
				hb.AddAs(lom, &cmn.Bck{Name: "b", Provider: apc.AIS}, hdbPeer("t1"))
				FreeLOM(lom)
			}
			hb.End()
			ent := done["b/o2"]
			tassert.Errorf(t, ent.Status == apc.HdbMissing && ent.LIF.Cname() == "ais://a/o2", "got %s for %s", ent.Status, ent.LIF.Cname())
		})
	}
}

// a failed batch: no answer, 429 (peer-busy, no fallback), or the abort during the per-object fallback
func TestHdbBatcherBatchErr(t *testing.T) {
	for name, test := range map[string]struct {
		err   error
		abort bool
		want  HdbStats
	}{
		"refused": {err: errors.New("connection refused"), want: HdbStats{Batches: 1, Unanswered: 2}},
		"busy":    {err: cmn.NewErrTooManyRequests(errors.New("rejected"), http.StatusTooManyRequests), want: HdbStats{Batches: 1, PeerBusy: 2}},
		"abort":   {err: fmt.Errorf("t1: %w", cmn.ErrHdbUnsupported), abort: true, want: HdbStats{Batches: 1, Dropped: 2}},
	} {
		t.Run(name, func(t *testing.T) {
			ab := newHdbStopper()
			tt := &hdbTarget{batchErr: test.err}
			if test.abort {
				tt.onBatch = ab.abort
			}
			hb, done := hdbInit(t, tt, &HdbArgs{Size: 2, Abort: ab})
			hdbAdd(t, hb, hdbPeer("t1"), "a", "o1", hdbOa)
			hdbAdd(t, hb, hdbPeer("t1"), "a", "o2", hdbOa)
			hdbCheckStats(t, hb.End(), test.want)
			for key, ent := range done {
				tassert.Errorf(t, ent.Status == apc.HdbNone && ent.Cause == test.err.Error(), "%s: %s %q", key, ent.Status, ent.Cause)
			}
		})
	}
}

// the request carries the attributes that CheckEq reads and nothing from the previous batch
func TestHdbBatcherRequest(t *testing.T) {
	tt := &hdbTarget{cs: hdbHigh}
	hb, _ := hdbInit(t, tt, &HdbArgs{Size: 2})
	oa := &cmn.ObjAttrs{Size: 7, Cksum: cos.NewCksum(cos.ChecksumOneXxh, "0123456789abcdef"), CustomMD: cos.StrKVs{
		cos.HdrContentType: "application/x-tar", // CheckEq does not read it
	}}
	want := make(cos.StrKVs)
	for _, key := range cmn.CheckEqKeys {
		want[key] = "v-" + key
		oa.SetCustomKey(key, want[key])
	}
	hdbAdd(t, hb, hdbPeer("t1"), "a", "o1", oa)
	hdbAdd(t, hb, hdbPeer("t1"), "a", "o2", oa)
	// the next batch reuses the items
	hdbAdd(t, hb, hdbPeer("t1"), "a", "o3", &cmn.ObjAttrs{Size: 8})
	hdbAdd(t, hb, hdbPeer("t1"), "a", "o4", &cmn.ObjAttrs{Size: 8})
	hb.End()

	in := tt.items["a/o1"]
	tassert.Errorf(t, in.Size == 7 && in.Cksum.Equal(oa.Cksum), "a/o1: %v", &in.ObjAttrs)
	tassert.Errorf(t, maps.Equal(in.CustomMD, want), "a/o1: custom MD %v, expected %v", in.CustomMD, want)
	in = tt.items["a/o3"]
	tassert.Errorf(t, in.Size == 8 && cos.NoneC(in.Cksum) && len(in.CustomMD) == 0, "a/o3: %v", &in.ObjAttrs)
}

// a copy that changed after the peer compared it must not pass
func TestHdbEntUnchanged(t *testing.T) {
	hdbInit(t, &hdbTarget{}, &HdbArgs{})
	attrs := func(size int64, cksum, etag string) *cmn.ObjAttrs {
		return &cmn.ObjAttrs{Size: size, Cksum: cos.NewCksum(cos.ChecksumOneXxh, cksum), CustomMD: cos.StrKVs{cmn.ETag: etag}}
	}
	var ent HdbEnt
	lom := hdbLOM(t, "a", "o1", attrs(10, "0123456789abcdef", "e1"))
	ent.init(lom, lom.Bucket())
	FreeLOM(lom)
	put := attrs(10, "0123456789abcdef", "e1")
	put.SetVersion("2")
	for name, test := range map[string]struct {
		oa   *cmn.ObjAttrs
		want bool
	}{
		"same":     {attrs(10, "0123456789abcdef", "e1"), true},
		"size":     {attrs(11, "0123456789abcdef", "e1"), false},
		"checksum": {attrs(10, "fedcba9876543210", "e1"), false},
		"etag":     {attrs(10, "0123456789abcdef", "e2"), false},
		"version":  {put, false},
	} {
		lom := hdbLOM(t, "a", "o1", test.oa)
		tassert.Errorf(t, ent.Unchanged(lom) == test.want, "%s: expected %t", name, test.want)
		FreeLOM(lom)
	}
}

// all senders are busy: Add waits until a sender is free or the job aborts
func TestHdbBatcherWait(t *testing.T) {
	for name, want := range map[string]HdbStats{
		"release": {Batches: 2, Fellback: 2, Waited: 1, Partial: 2},
		"abort":   {Batches: 1, Dropped: 1 + 2 + 1 + 1, Waited: 1, Partial: 1},
	} {
		t.Run(name, func(t *testing.T) {
			g, ab := newHdbBlockingCB(), newHdbStopper()
			hb, _ := hdbInit(t, &hdbTarget{}, &HdbArgs{Size: 2, Abort: ab, Cb: g.cb}) // one mountpath, one sender
			t.Cleanup(g.release)
			hdbAdd(t, hb, hdbPeer("t2"), "a", "o0", hdbOa)
			hdbAdd(t, hb, hdbPeer("t1"), "a", "o1", hdbOa)
			hdbAdd(t, hb, hdbPeer("t1"), "a", "o2", hdbOa)
			<-g.entered
			hdbAdd(t, hb, hdbPeer("t1"), "b", "o0", hdbOa)
			added := make(chan struct{})
			go func() {
				hdbAdd(t, hb, hdbPeer("t1"), "b", "o1", hdbOa) // the group is full (wait for the sender)
				close(added)
			}()
			hdbWaited(t, hb)
			if name == "abort" {
				ab.abort()
			}
			g.release()
			<-added
			hdbAdd(t, hb, hdbPeer("t1"), "c", "o0", hdbOa)
			hdbCheckStats(t, hb.End(), want)
		})
	}
}

// at Critical load, best-effort drops the groups while strict sleeps and then sends them
func TestHdbBatcherThrottle(t *testing.T) {
	const sleep = 20 * time.Millisecond
	for name, test := range map[string]struct {
		cs     fs.CapStatus
		strict bool
		min    time.Duration // strict sleeps
		want   HdbStats
	}{
		"best-effort": {want: HdbStats{Dropped: 3, Throttled: 3, Partial: 1}},
		"strict":      {cs: hdbHigh, min: 2 * sleep, want: HdbStats{Batches: 1, Fellback: 1, Throttled: 3, Partial: 1}},
		"strict-args": {strict: true, min: 2 * sleep, want: HdbStats{Batches: 1, Fellback: 1, Throttled: 3, Partial: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			hb, _ := hdbInit(t, &hdbTarget{cs: test.cs}, &HdbArgs{Size: 2, Strict: test.strict})
			hdbPinLoad(hb, sleep)
			started := time.Now()
			for i := range 3 { // a full group and a partial group
				hdbAdd(t, hb, hdbPeer("t1"), "a", fmt.Sprintf("o%d", i), hdbOa)
			}
			hdbCheckStats(t, hb.End(), test.want)
			tassert.Errorf(t, time.Since(started) >= test.min, "took %v, expected at least %v", time.Since(started), test.min)
		})
	}
}

// a new target stops the requests
func TestHdbBatcherSmap(t *testing.T) {
	for name, test := range map[string]struct {
		smap *meta.Smap
		want HdbStats
	}{
		"target": {hdbSmap(2, nil, "t1", "t2", "t3"), HdbStats{SmapChanged: 3, Partial: 1}},
		"proxy":  {hdbSmap(2, []string{"p1"}, "t1", "t2"), HdbStats{Batches: 1, Fellback: 1, Partial: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			tt := &hdbTarget{cs: hdbHigh, smap: test.smap}
			hb, _ := hdbInit(t, tt, &HdbArgs{Size: 2})
			for i := range 3 {
				hdbAdd(t, hb, hdbPeer("t1"), "a", fmt.Sprintf("o%d", i), hdbOa)
			}
			hdbCheckStats(t, hb.End(), test.want)
		})
	}
}

// each object completes once
func TestHdbBatcherConcurrent(t *testing.T) {
	const (
		nprod  = 8
		nobj   = 200
		nmpath = 4
	)
	var (
		mu   sync.Mutex
		tt   = &hdbTarget{cs: hdbHigh, nmpath: nmpath}
		done = make(map[string]int, nprod*nobj)
		wg   sync.WaitGroup
	)
	cb := func(ent *HdbEnt) {
		mu.Lock()
		done[ent.Tsi.ID()+":"+hdbKey(ent)]++
		mu.Unlock()
	}
	hb, _ := hdbInit(t, tt, &HdbArgs{Size: 16, Cb: cb})
	tassert.Fatalf(t, cap(hb.idle) == nmpath, "%d senders, expected %d", cap(hb.idle), nmpath)
	for p := range nprod {
		wg.Add(1)
		go hdbProduce(t, hb, &wg, p, nobj)
	}
	wg.Wait()
	st := hb.End()

	tassert.Errorf(t, len(done) == nprod*nobj, "%d completed, expected %d", len(done), nprod*nobj)
	for key, cnt := range done {
		tassert.Fatalf(t, cnt == 1, "%s: %d callbacks", key, cnt)
	}
	tassert.Errorf(t, st.Dropped == 0 && st.SmapChanged == 0 && st.Unanswered == 0, "stats: %+v", st)
}

// `nobj` objects across three peers
func hdbProduce(tb testing.TB, hb *HdbBatcher, wg *sync.WaitGroup, p, nobj int) {
	defer wg.Done()
	peers := []*meta.Snode{hdbPeer("t1"), hdbPeer("t2"), hdbPeer("t3")}
	for i := range nobj {
		hdbAdd(tb, hb, peers[i%len(peers)], "a", fmt.Sprintf("p%d-o%d", p, i), hdbOa)
	}
}

// allocations for each Add
func BenchmarkHdbBatcher(b *testing.B) {
	hb, _ := hdbInit(b, &hdbTarget{nop: true, cs: hdbHigh}, &HdbArgs{Cb: func(*HdbEnt) {}})
	lom := hdbLOM(b, "a", "o1", hdbOa)
	defer FreeLOM(lom)
	tsi := hdbPeer("t1")

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		hb.Add(lom, tsi)
	}
	if st := hb.End(); st.Dropped+st.SmapChanged != 0 {
		b.Fatalf("%+v", st)
	}
}

//
// lcache -------------------------------------------------------------------
//

const lcacheTestCksum = cos.ChecksumOneXxh

type (
	lcacheTestTarget struct {
		Target
		t   *testing.T
		bmd lcacheTestBowner
	}
	lcacheTestBowner struct{ meta.BMD }
	lcacheTestStats  struct{ cos.StatsUpdater }
)

func (tt *lcacheTestTarget) Bowner() meta.Bowner         { return &tt.bmd }
func (*lcacheTestTarget) PageMM() *memsys.MMSA           { return memsys.PageMM() }
func (*lcacheTestTarget) ByteMM() *memsys.MMSA           { return memsys.ByteMM() }
func (*lcacheTestTarget) StatsUpdater() cos.StatsUpdater { return lcacheTestStats{} }
func (o *lcacheTestBowner) Get() *meta.BMD               { return &o.BMD }
func (lcacheTestStats) Inc(string)                       {}

func (tt *lcacheTestTarget) FSHC(err error, _ *fs.Mountpath, fqn string) {
	tt.t.Errorf("unexpected filesystem error on %s: %v", fqn, err)
}

func newLcacheTest(t *testing.T, policy apc.WritePolicy) *LOM {
	t.Helper()
	mi, err := fs.NewMountpath(t.TempDir(), cos.TestMpathLabel)
	tassert.CheckFatal(t, err)

	// install the mountpath without probing block devices
	fs.NewTestMFS(nil)
	fs.PutMPI(fs.MPI{mi.Path: mi}, nil)
	t.Cleanup(func() { fs.PutMPI(nil, nil) })

	bck := meta.NewBck("lcache-test", apc.AIS, cmn.NsGlobal, &cmn.Bprops{
		BID:         NewBID(1, true),
		Cksum:       cmn.CksumConf{Type: lcacheTestCksum},
		WritePolicy: cmn.WritePolicyConf{MD: policy},
	})
	prev := T
	tt := &lcacheTestTarget{t: t}
	tt.bmd.Providers = make(meta.Providers)
	tt.bmd.Add(bck)
	Tinit(tt, nil, false /*run HK*/)
	t.Cleanup(func() { T = prev })

	lom := &LOM{ObjName: "object"}
	tassert.CheckFatal(t, lom.InitBck(bck))
	tassert.CheckFatal(t, os.MkdirAll(filepath.Dir(lom.FQN), 0o755))
	return lom
}

func lcacheTestChecksum(data string) *cos.Cksum {
	return cos.NewCksum(lcacheTestCksum, cos.ChecksumB2S([]byte(data), lcacheTestCksum))
}

func lcacheTestWrite(t *testing.T, lom *LOM, data string) {
	t.Helper()
	work := lom.GenFQN(fs.WorkCT, fs.WorkfilePut)
	tassert.CheckFatal(t, os.MkdirAll(filepath.Dir(work), 0o755))
	tassert.CheckFatal(t, os.WriteFile(work, []byte(data), 0o600))
	lom.Lock(true)
	defer lom.Unlock(true)
	lom.SetSize(int64(len(data)))
	lom.SetCksum(lcacheTestChecksum(data))
	lom.SetAtimeUnix(time.Now().Add(-time.Hour).UnixNano())
	tassert.CheckFatal(t, lom.RenameFinalize(work))
	tassert.CheckFatal(t, lom.PersistMain(false /*chunked*/))
}

func lcacheTestCandidate(t *testing.T, lom *LOM) (*evct, *lcacheEntry) {
	t.Helper()
	cache, md := lom.fromCache()
	if md == nil {
		t.Fatal("expected a cached LOM")
	}
	e := &evct{mi: lom.mi, cache: cache, parent: &lchk{}, now: time.Now().Add(time.Hour)}
	e.adv.Batch = 0xff // keep these passes independent of sampled system load
	return e, md
}

func lcacheTestCheckDisk(t *testing.T, lom *LOM, want string) {
	t.Helper()
	fresh := &LOM{ObjName: lom.ObjName}
	tassert.CheckFatal(t, fresh.InitBck(lom.Bck()))
	tassert.CheckFatal(t, fresh.FromFS())
	data, err := os.ReadFile(fresh.FQN)
	tassert.CheckFatal(t, err)
	if string(data) != want || fresh.Lsize(true) != int64(len(data)) ||
		!lcacheTestChecksum(string(data)).Equal(fresh.Checksum()) {
		t.Fatalf("disk content %q and LOM size/checksum %d/%v, want %q and matching metadata",
			data, fresh.Lsize(true), fresh.Checksum(), want)
	}
}

func lcacheTestCheckNoXattr(t *testing.T, lom *LOM) {
	t.Helper()
	fresh := &LOM{ObjName: lom.ObjName}
	tassert.CheckFatal(t, fresh.InitBck(lom.Bck()))
	if err := fresh.LoadMetaFromFS(); !cmn.IsErrLmetaNotFound(err) {
		t.Fatalf("expected no LOM xattr, got %v", err)
	}
}

func TestLcacheSetAtime(t *testing.T) {
	for _, policy := range []apc.WritePolicy{apc.WriteImmediate, apc.WriteDelayed} {
		t.Run(string(policy), func(t *testing.T) {
			lom := newLcacheTest(t, policy)
			lcacheTestWrite(t, lom, "warm GET")
			e, md := lcacheTestCandidate(t, lom)
			e.now, e.d = time.Now().Truncate(time.Second), time.Minute
			want := e.now.UnixNano()

			// HK selected the old entry, then two GETs finished out of order
			prev := md.atime.Load()
			lom.Lock(false)
			tassert.CheckFatal(t, lom.LoadSetAtime(want))
			if lom.AtimeUnix() != prev {
				t.Fatal("LOM must retain previous access time")
			}
			tassert.CheckFatal(t, lom.LoadSetAtime(want-1))
			lom.Unlock(false)
			if md.evict(e.cache, lom.digest, prev) {
				t.Fatal("evicted an entry accessed during flush")
			}
			e.f(lom.digest, md)
			if cur, _ := e.cache.Load(lom.digest); cur != md {
				t.Fatal("replaced or evicted a recently accessed entry")
			}
			tassert.CheckFatal(t, lom.Load(false, false))
			if lom.AtimeUnix() != want || md.isDirty() != (policy == apc.WriteDelayed) {
				t.Fatalf("atime %d, want %d, dirty %t", lom.AtimeUnix(), want, md.isDirty())
			}

			// once cold, flush the latest atime and evict
			e.now = e.now.Add(time.Hour)
			e.f(lom.digest, md)
			if e.evicted != 1 {
				t.Fatal("expected eviction")
			}
			_, atime, _, err := lom.Fstat(true)
			tassert.CheckFatal(t, err)
			if atime != want {
				t.Fatalf("flushed atime %d, want %d", atime, want)
			}

			// not cached: load from disk, and cache with the new atime
			lom.Lock(false)
			defer lom.Unlock(false)
			tassert.CheckFatal(t, lom.LoadSetAtime(want+1))
			if lom.AtimeUnix() != want {
				t.Fatalf("loaded atime %d, want %d", lom.AtimeUnix(), want)
			}
			tassert.CheckFatal(t, lom.Load(false, true))
			if lom.AtimeUnix() != want+1 || lom.md.atimefs != uint64(want) {
				t.Fatalf("cached atime %d, want %d", lom.AtimeUnix(), want+1)
			}
		})
	}
}

func TestLcacheConcurrentMiss(t *testing.T) {
	var (
		cache sync.Map
		lom   LOM
		name  = "object"
		other = "other"
	)
	lom.md.uname = &name
	lom.setbid(1)
	lom.SetAtimeUnix(10)

	// HEAD and GET both missed; HEAD caches first
	lom.cacheFromFS(&cache, 0)
	v, _ := cache.Load(lom.digest)
	md := v.(*lcacheEntry)
	lom.cacheFromFS(&cache, 20)
	if cur, _ := cache.Load(lom.digest); cur != md || md.atime.Load() != 20 || lom.AtimeUnix() != 10 {
		t.Fatal("GET must advance the existing entry's atime only")
	}

	// same digest, different uname or bucket incarnation
	lom.md.uname = &other
	lom.cacheFromFS(&cache, 30)
	lom.md.uname = &name
	lom.setbid(2)
	lom.cacheFromFS(&cache, 40)
	if cur, _ := cache.Load(lom.digest); cur != md || md.atime.Load() != 20 {
		t.Fatal("updated an unrelated entry")
	}
}

func TestLcacheSetAtimePrefetch(t *testing.T) {
	lom := newLcacheTest(t, apc.WriteDelayed)
	lcacheTestWrite(t, lom, "prefetched")
	want := time.Now().UnixNano()
	lom.Lock(true)
	lom.SetAtimeUnix(-want)
	atimefs := uint64(want-1) | lomDirtyMask
	lom.md.atimefs = atimefs
	lom.Recache()
	lom.Unlock(true)

	lom.Lock(false)
	defer lom.Unlock(false)
	tassert.CheckFatal(t, lom.LoadSetAtime(want))
	if lom.AtimeUnix() != -want {
		t.Fatal("lost prefetch atime")
	}
	tassert.CheckFatal(t, lom.Load(false, true))
	if lom.AtimeUnix() != want || lom.md.atimefs != atimefs {
		t.Fatal("first GET must advance atime and preserve filesystem atime and dirty bit")
	}
}

func TestLcacheEvictConcurrentRead(t *testing.T) {
	const (
		content = "read while evicting"
		n       = 4
		rounds  = 64
	)
	lom := newLcacheTest(t, apc.WriteImmediate)
	lcacheTestWrite(t, lom, content)
	e, old := lcacheTestCandidate(t, lom)
	want := lcacheTestChecksum(content)
	oldAtime := old.atime.Load()

	readers := make([]LOM, n)
	for i := range readers {
		readers[i].ObjName = lom.ObjName
		tassert.CheckFatal(t, readers[i].InitBck(lom.Bck()))
	}
	start := make(chan struct{})
	var ready, workers sync.WaitGroup
	ready.Add(n)
	for i := range readers {
		reader := &readers[i]
		workers.Go(func() {
			reader.Lock(false)
			err := reader.Load(true /*cache it*/, true /*locked*/)
			ready.Done()
			<-start
			reader.Unlock(false)
			if err != nil {
				t.Errorf("initial load: %v", err)
				return
			}

			for j := range rounds {
				reader.Lock(false)
				err = reader.LoadSetAtime(time.Now().Add(-time.Duration(i%2) * time.Second).UnixNano())
				if err != nil || reader.Lsize() != int64(len(content)) || !want.Equal(reader.Checksum()) {
					reader.Unlock(false)
					t.Errorf("load %d: size=%d checksum=%v err=%v", j, reader.Lsize(), reader.Checksum(), err)
					return
				}
				reader.Unlock(false)
			}
		})
	}

	ready.Wait()
	done := make(chan struct{})
	go func() {
		e.f(lom.digest, old)
		close(done)
	}()
	// clean eviction proceeds even with readers holding the lock
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		close(start)
		workers.Wait()
		<-done
		t.Fatal("clean eviction waited for readers")
	}
	firstEvicted := e.evicted
	close(start)
	for range rounds {
		if current, ok := e.cache.Load(lom.digest); ok {
			e.f(lom.digest, current)
		}
		runtime.Gosched()
	}
	workers.Wait()

	if firstEvicted != 1 {
		t.Fatalf("expected clean eviction while readers held the lock, got %d", firstEvicted)
	}
	if old.base.uname == nil || *old.base.uname != lom.Uname() || old.atime.Load() != oldAtime ||
		old.base.Size != int64(len(content)) || !want.Equal(old.base.Cksum) {
		t.Fatal("eviction changed metadata still held by a reader")
	}
	lcacheTestCheckDisk(t, lom, content)
}

func TestLcacheEvictDirtyBusy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		exclusive bool
	}{
		{"reader", false},
		{"writer", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const content = "dirty while locked"
			lom := newLcacheTest(t, apc.WriteDelayed)
			lcacheTestWrite(t, lom, content)
			e, md := lcacheTestCandidate(t, lom)
			if !md.isDirty() {
				t.Fatal("expected a dirty candidate")
			}

			lom.Lock(tc.exclusive)
			done := make(chan struct{})
			go func() {
				e.f(lom.digest, md)
				close(done)
			}()
			select {
			case <-done:
				lom.Unlock(tc.exclusive)
			case <-time.After(5 * time.Second):
				lom.Unlock(tc.exclusive)
				<-done
				t.Fatal("eviction waited for the object lock")
			}

			if current, _ := e.cache.Load(lom.digest); current != md || e.evicted != 0 || !md.isDirty() {
				t.Fatal("eviction removed or cleaned a busy dirty entry")
			}
			lcacheTestCheckNoXattr(t, lom)

			e.f(lom.digest, md)
			if _, ok := e.cache.Load(lom.digest); ok || e.evicted != 1 {
				t.Fatal("expected writeback and eviction after releasing the lock")
			}
			lcacheTestCheckDisk(t, lom, content)
		})
	}
}

func TestLcacheEvictDirtyOverwrite(t *testing.T) {
	const replacement = "a different size and checksum"
	lom := newLcacheTest(t, apc.WriteDelayed)
	lcacheTestWrite(t, lom, "old")
	e, old := lcacheTestCandidate(t, lom)
	if !old.isDirty() {
		t.Fatal("expected a dirty candidate")
	}

	// replace the file after the walk has selected the old entry
	lcacheTestWrite(t, lom, replacement)
	_, current := lcacheTestCandidate(t, lom)
	if current == old || !current.isDirty() {
		t.Fatal("expected a new dirty entry after overwrite")
	}
	lcacheTestCheckNoXattr(t, lom)
	e.f(lom.digest, old)
	if value, _ := e.cache.Load(lom.digest); value != current || e.evicted != 0 {
		t.Fatal("stale eviction removed the replacement entry")
	}
	lcacheTestCheckNoXattr(t, lom)

	e.f(lom.digest, current)
	if _, ok := e.cache.Load(lom.digest); ok || e.evicted != 1 {
		t.Fatal("expected the current entry to flush and evict")
	}
	lcacheTestCheckDisk(t, lom, replacement)
}

//
// lom xattr ----------------------------------------------------------------
//

// fixed-size values containing the record separator at every offset
var lmetaSepaValues = []uint64{
	0xe32fbd0102030405,
	0x01e32fbd02030405,
	0x0102e32fbd030405,
	0x010203e32fbd0405,
	0x01020304e32fbd05,
	0x0102030405e32fbd,
	0x01e32fe32fbd0203, // partial separator followed by the full one
}

// set record separator (not initialized w/o core.Init)
func lmetaTestSepa(t *testing.T) {
	saved := recdupSepa
	copy(recdupSepa[:], cmn.RecordSepa)
	t.Cleanup(func() { recdupSepa = saved })
}

// prepend preamble and checksum: malformed records must pass checksum verification to exercise the parser
func lmetaUnpackRaw(payload []byte) (md lmeta, err error) {
	buf := []byte{MetaverLOM, mdCksumTyXXHash}
	buf = binary.BigEndian.AppendUint64(buf, 0)
	buf = append(buf, payload...)
	binary.BigEndian.PutUint64(buf[2:], onexxh.Checksum64S(buf[prefLen:], cos.MLCG32))
	err = md.unpack(buf)
	return md, err
}

func lmetaFixedRec(key uint16, value uint64) []byte {
	b := binary.BigEndian.AppendUint16(nil, key)
	return binary.BigEndian.AppendUint64(b, value)
}

func lmetaVerRec(ver string) []byte {
	return append(binary.BigEndian.AppendUint16(nil, packedVer), ver...)
}

func TestLmetaUnpackFixedRecords(t *testing.T) {
	lmetaTestSepa(t)

	for _, tc := range []struct {
		name string
		key  uint16
	}{
		{"size", packedSize},
		{"lid", packedLid},
		{"flags", packedFlags},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unpack := func(record []byte) (lmeta, error) {
				var payload []byte
				if tc.key != packedSize {
					payload = lmetaFixedRec(packedSize, 0)
					payload = append(payload, recdupSepa[:]...)
				}
				return lmetaUnpackRaw(append(payload, record...))
			}

			for _, value := range lmetaSepaValues {
				if tc.key == packedFlags && value&lmflHRW != 0 {
					continue // persisted flags never carry HRW
				}
				record := lmetaFixedRec(tc.key, value)
				for _, trailing := range []bool{false, true} {
					t.Run(fmt.Sprintf("value=%x/trailing=%t", value, trailing), func(t *testing.T) {
						b := append([]byte(nil), record...)
						if !trailing {
							b = append(b, recdupSepa[:]...)
							b = append(b, lmetaVerRec("v1")...)
						}
						md, err := unpack(b)
						tassert.CheckFatal(t, err)
						var got uint64
						switch tc.key {
						case packedSize:
							got = uint64(md.Size)
						case packedLid:
							got = uint64(md.lid)
						case packedFlags:
							got = md.flags
						}
						tassert.Errorf(t, got == value, "expected %x, got %x", value, got)
						if !trailing {
							tassert.Errorf(t, md.Version() == "v1", "expected following version record, got %q", md.Version())
						}
					})
				}
			}

			record := lmetaFixedRec(tc.key, 0x01e32fbd12345678)
			for n := range cos.SizeofI64 {
				t.Run(fmt.Sprintf("short=%d", n), func(t *testing.T) {
					_, err := unpack(record[:cos.SizeofI16+n])
					tassert.Errorf(t, err != nil && err.Error() == badLmeta+": short binary record", "unexpected error: %v", err)
				})
			}
			for _, tail := range []string{"x", cmn.RecordSepa[:1], cmn.RecordSepa[:2], "\xe3/\xbc"} {
				t.Run(fmt.Sprintf("separator=%x", tail), func(t *testing.T) {
					_, err := unpack(append(append([]byte(nil), record...), tail...))
					tassert.Errorf(t, err != nil && err.Error() == badLmeta+": missing record separator", "unexpected error: %v", err)
				})
			}
			for _, tail := range []string{cmn.RecordSepa, cmn.RecordSepa + "\x00"} {
				t.Run(fmt.Sprintf("trailing-separator=%x", tail), func(t *testing.T) {
					_, err := unpack(append(append([]byte(nil), record...), tail...))
					tassert.Errorf(t, err != nil && err.Error() == badLmeta+": invalid record", "unexpected error: %v", err)
				})
			}
		})
	}
}

// records shorter than the key: empty, 1-byte, leading separator, trailing separator
func TestLmetaUnpackShortRecords(t *testing.T) {
	lmetaTestSepa(t)

	var (
		sepa = recdupSepa[:]
		size = lmetaFixedRec(packedSize, 0x01e32fbd12345678)
		ver  = lmetaVerRec("v1")
		join = func(parts ...[]byte) (b []byte) {
			for _, p := range parts {
				b = append(b, p...)
			}
			return b
		}
	)
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{"empty", join(size, sepa, sepa, ver)},
		{"1-byte", join(size, sepa, []byte{0}, sepa, ver)},
		{"leading-separator", join(sepa, size)},
		{"trailing-separator", join(size, sepa, ver, sepa)},
		{"trailing-1-byte", join(size, sepa, ver, sepa, []byte{0})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := lmetaUnpackRaw(tc.payload)
			tassert.Errorf(t, err != nil && err.Error() == badLmeta+": invalid record", "unexpected error: %v", err)
		})
	}
}

//
// lombid -------------------------------------------------------------------
//

func TestLomBid(t *testing.T) {
	tests := []struct {
		bid1, bid2 uint64
		flags      lomFlags
	}{
		{1, 2, lmflFntl},
		{1234567, 9876543, lmflChunk},
		{1<<59 - 1, 42, lmflFntl | lmflChunk}, // max bucket ID
	}

	for _, test := range tests {
		var lid lomBID

		lid = lid.setbid(test.bid1)
		lid = lid.setlmfl(test.flags)

		tassert.Errorf(t, test.bid1 == lid.bid(), "expected bid %x, got %x", test.bid1, lid.bid())
		tassert.Errorf(t, test.flags == lid.flags(), "expected flags %x, got %x", test.flags, lid.flags())
		tassert.Errorf(t, lid.haslmfl(test.flags), "expected flags %x to be set", test.flags)

		lid = lid.clrlmfl(test.flags)
		tassert.Errorf(t, test.bid1 == lid.bid(), "bid should remain %x after clearing flags", test.bid1)
		tassert.Errorf(t, lomFlags(0) == lid.flags(), "flags should be cleared")

		lid = lid.setbid(test.bid2)
		lid = lid.setlmfl(test.flags)

		tassert.Errorf(t, test.bid2 == lid.bid(), "expected bid %x, got %x", test.bid2, lid.bid())
		tassert.Errorf(t, test.flags == lid.flags(), "expected flags %x, got %x", test.flags, lid.flags())
	}
}

//
// rreaders -----------------------------------------------------------------
//

func TestRangeReadersReserve(t *testing.T) {
	var s rreaders
	if n := s.Reserve(3, 4); n != 3 {
		t.Fatalf("reserve: got %d, want 3", n)
	}
	if n := s.Reserve(3, 4); n != 1 {
		t.Fatalf("reserve near the cap: got %d, want 1", n)
	}
	if n := s.Reserve(3, 4); n != 0 {
		t.Fatalf("reserve at the cap: got %d, want 0", n)
	}
	if got := s.Inflight(); got != 4 {
		t.Fatalf("in-flight: got %d, want 4", got)
	}
	if n := s.Reserve(1, 2); n != 0 {
		t.Fatalf("reserve against a lower cap: got %d, want 0", n)
	}
	s.Release(4)
	if got := s.Inflight(); got != 0 {
		t.Fatalf("in-flight after release: got %d, want 0", got)
	}
}

func TestRangeReadersThrottle(t *testing.T) {
	var (
		s       rreaders
		config  = &cmn.Config{}
		plain   = &cmn.Bprops{}
		limited = &cmn.Bprops{}
		errx    = errors.New("remote error")
	)
	limited.RateLimit.Backend.Enabled = true

	if s.Throttle(plain, config, http.StatusInternalServerError, errx) || s.BackingOff(plain) {
		t.Fatal("non-throttling status must not start backoff")
	}
	if s.Throttle(limited, config, http.StatusTooManyRequests, errx) || s.BackingOff(plain) {
		t.Fatal("bucket with rate_limit.backend must not start backoff")
	}
	if !s.Throttle(plain, config, http.StatusServiceUnavailable, errx) {
		t.Fatal("503 must start backoff")
	}
	if !s.BackingOff(plain) {
		t.Fatal("expected backoff")
	}
	if s.BackingOff(limited) {
		t.Fatal("bucket with rate_limit.backend is not subject to backoff")
	}
	if !s.Throttle(plain, config, 0, cmn.NewErrTooManyRequests(errx, http.StatusTooManyRequests)) {
		t.Fatal("ErrTooManyRequests must start backoff")
	}
}
