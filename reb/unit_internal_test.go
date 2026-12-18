// Package reb provides global cluster-wide rebalance upon adding/removing storage nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package reb

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/prob"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/xact/xreg"
	"github.com/NVIDIA/aistore/xact/xs"
)

//
// cleanup ------------------------------------------------------------------
//

const tstCksum = "0123456789abcdef"

// the HRW peer decides: identical copy => remove; different content => keep
func TestCleanupVerifyRemove(t *testing.T) {
	tests := []struct {
		name      string
		peerCksum string
		remove    bool
	}{
		{"identical", tstCksum, true},
		{"diverged", "fedcba9876543210", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mi, bck := tstInitMpath(t)
			fqn := tstPutObj(t, bck, "obj.bin", tstObjSpec{cksum: tstCksum})

			clnArgs := tstClnArgs(t)
			tstHeadT2T(t, func(*core.LOM, *meta.Snode, ...string) (*cmn.ObjectPropsV2, error) {
				return tstPeerProps(tc.peerCksum), nil
			})

			tstWalkCleanup(t, clnArgs, mi, bck)

			_, statErr := os.Stat(fqn)
			if tc.remove {
				if cnt := clnArgs.stats.removeMisplaced.Load(); cnt != 1 || !os.IsNotExist(statErr) {
					t.Errorf("expecting removal: removed=%d on-disk=%v (%s)", cnt, statErr, tstClnStats(clnArgs))
				}
			} else if cnt := clnArgs.stats.keepDiverged.Load(); cnt != 1 || statErr != nil {
				t.Errorf("expecting keep: kept-diverged=%d on-disk=%v (%s)", cnt, statErr, tstClnStats(clnArgs))
			}
		})
	}
}

//
// helpers
//

func tstClnArgs(t *testing.T) *clnArgs {
	t.Helper()
	return &clnArgs{rargs: *tstRargs(t)}
}

type (
	tstTarget struct {
		*mock.TargetMock
		head func(*core.LOM, *meta.Snode, ...string) (*cmn.ObjectPropsV2, error)
	}
	tstSowner struct {
		meta.Sowner
		smap *meta.Smap
	}
)

func (o *tstSowner) Get() *meta.Smap { return o.smap }

// interface guard
var _ core.Target = (*tstTarget)(nil)

func (t *tstTarget) HeadObjT2T(lom *core.LOM, tsi *meta.Snode, reqProps ...string) (*cmn.ObjectPropsV2, error) {
	return t.head(lom, tsi, reqProps...)
}

func tstHeadT2T(t *testing.T, f func(*core.LOM, *meta.Snode, ...string) (*cmn.ObjectPropsV2, error)) {
	t.Helper()
	tm, ok := core.T.(*mock.TargetMock)
	if !ok {
		t.Fatalf("expecting *mock.TargetMock, got %T", core.T)
	}
	core.T = &tstTarget{TargetMock: tm, head: f}
	t.Cleanup(func() { core.T = tm })
}

func tstPeerProps(cksumVal string) *cmn.ObjectPropsV2 {
	op := &cmn.ObjectPropsV2{}
	op.Size = tstObjSize
	op.SetCksum(cos.ChecksumOneXxh, cksumVal)
	return op
}

// run the cleanup jogger over a single mountpath with the head-batcher of the run
func tstWalkCleanup(t *testing.T, clnArgs *clnArgs, mi *fs.Mountpath, bck cmn.Bck) {
	t.Helper()

	rargs := &clnArgs.rargs
	core.T.(*tstTarget).SO = &tstSowner{smap: rargs.smap}
	clnArgs.initHdb()
	cl := &clnJogger{
		rebJogger: rebJogger{rargs: rargs, ver: rargs.smap.Version, wg: &sync.WaitGroup{}},
		clnArgs:   clnArgs,
	}
	cl.opts.Mi = mi
	cl.opts.CTs = []string{fs.ObjCT}
	cl.opts.Sorted = false
	cl.opts.Callback = cl.visitObj

	if stopRange := cl.walkBck(meta.NewBck(bck.Name, apc.AIS, cmn.NsGlobal)); stopRange {
		t.Fatal("walkBck stopped bmd.Range")
	}
	st := clnArgs.hdb.Load().End()
	if v := clnArgs.stats.visits.Load(); v != 1 {
		t.Fatalf("visited %d objects, expecting 1", v)
	}
	// one object: the head-batcher sends it as a per-object HEAD
	if st.Throttled > 0 {
		t.Skipf("head-batch: the host is at Critical load (%+v)", st)
	}
	if st.Fellback != 1 {
		t.Fatalf("head-batch: %+v, expecting the object in Fellback (%s)", st, tstClnStats(clnArgs))
	}
}

func tstClnStats(clnArgs *clnArgs) string {
	var sb cos.SB
	sb.Init(128)
	clnArgs.ctlMsg(clnArgs.xreb, &sb)
	return sb.String()
}

//
// globrun ------------------------------------------------------------------
//

const (
	tstBck  = "reb-test-bucket"
	tstPeer = "t-peer"
)

func TestRebStatusDuringInstall(t *testing.T) {
	prev := core.T
	t.Cleanup(func() { core.T = prev })
	smap := &meta.Smap{Version: 5}
	core.T = &mock.TargetMock{SO: &tstSowner{smap: smap}}

	reb := &Reb{}
	next := &rargs{m: reb, id: 11, smap: smap, xreb: &xs.Rebalance{}, stages: newNodeStages()}
	next.xreb.InitBase(t.Context(), "g11", apc.ActRebalance, nil)
	next.stages.stage.Store(rebStageInit)
	// health can run after cur is installed but before id is updated
	reb.id.Store(10)
	reb.cur.Store(next)

	var status Status
	reb.RebStatus(&status)
	if status.RebID != 11 || status.RebVersion != smap.Version || status.Stage != rebStageInit || !status.Running {
		t.Fatalf("expected the installed generation in init, got %+v", status)
	}
}

func TestRebalanceDMHandoff(t *testing.T) {
	// synctest.Wait: run each check only after the waiter blocks on the occupied slot
	synctest.Test(t, func(t *testing.T) {
		reb := &Reb{runSlot: cos.NewSemaphore(1)}
		prev, next := &xs.Rebalance{}, &xs.Rebalance{}
		prev.InitBase(t.Context(), "g10", apc.ActRebalance, nil)
		next.InitBase(t.Context(), "g11", apc.ActRebalance, nil)
		if err := reb.acquireRun(prev, false); err != nil {
			t.Fatal(err)
		}
		prev.Abort(cmn.ErrXactRenewAbort)
		if err := reb.acquireRun(next, true); !cmn.IsErrBusy(err) {
			t.Fatalf("cleanup must refuse while the aborted generation owns the slot: %v", err)
		}

		// waiter aborted while blocked on the occupied slot
		result := make(chan error, 1)
		go func() { result <- reb.acquireRun(next, false) }()
		synctest.Wait()
		next.Abort(cmn.ErrXactRenewAbort)
		if err := <-result; !errors.Is(err, cmn.ErrXactRenewAbort) {
			t.Fatalf("waiting generation must stop on abort: %v", err)
		}

		// waiter acquires once the predecessor releases
		latest := &xs.Rebalance{}
		latest.InitBase(t.Context(), "g12", apc.ActRebalance, nil)
		go func() { result <- reb.acquireRun(latest, false) }()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("successor must wait while the slot is occupied: %v", err)
		default:
		}
		reb.runSlot.Release()
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		reb.runSlot.Release()
	})
}

func TestRebalanceHandoffTimeout(t *testing.T) {
	reb := &Reb{}
	config := &cmn.Config{}
	config.Transport = &cmn.TransportConf{}
	prev := &rargs{config: config, xreb: &xs.Rebalance{}}
	prev.xreb.InitBase(t.Context(), "g10", apc.ActRebalance, nil)
	reb.cur.Store(prev)

	for _, tt := range []struct{ quiesce, want time.Duration }{
		{0, 16 * time.Second},
		{10 * time.Second, 24 * time.Second},
		{20 * time.Second, 44 * time.Second},
		{time.Minute, time.Minute},
	} {
		config.Transport.QuiesceTime = cos.Duration(tt.quiesce)
		if got := reb.handoffTimeout(); got != tt.want {
			t.Errorf("quiescence %v: got %v, want %v", tt.quiesce, got, tt.want)
		}
	}
	// aborted predecessor: same budget as a live one (below the cap)
	config.Transport.QuiesceTime = cos.Duration(10 * time.Second)
	prev.xreb.Abort(cmn.ErrXactRenewAbort)
	if got := reb.handoffTimeout(); got != 24*time.Second {
		t.Fatalf("aborted predecessor: got %v, want %v", got, 24*time.Second)
	}
}

// propagate drain failures without counting success or changing the existing object
func TestRecvDrainError(t *testing.T) {
	want := cmn.NewErrSlowSendingPeer(os.ErrDeadlineExceeded, 16*time.Second, cos.MiB)
	for _, tc := range []struct {
		name      string
		duplicate bool
		fail      bool
	}{
		{"duplicate-ok", true, false},
		{"duplicate-timeout", true, true},
		{"discard-timeout", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev := core.T
			t.Cleanup(func() { core.T = prev })
			mi, bck := tstInitMpath(t)
			t.Cleanup(func() { fs.Remove(mi.Path) })
			fqn := tstPutObj(t, bck, "obj", tstObjSpec{cksum: tstCksum})
			lom := core.AllocLOM("obj")
			defer core.FreeLOM(lom)
			if err := lom.InitCmnBck(&bck); err != nil {
				t.Fatal(err)
			}
			if err := lom.Load(false, false); err != nil {
				t.Fatal(err)
			}
			hdr := &transport.ObjHdr{Bck: bck, ObjName: "obj", ObjAttrs: *lom.ObjAttrs()}
			if !tc.duplicate {
				hdr.ObjAttrs.Size++
				lom.Bprops().Versioning.Enabled = true
			}
			rargs := tstRargs(t)
			xreb := rargs.xreb
			xreb.Args = &xreg.RebArgs{}
			rargs.stages.stage.Store(rebStageTraverse)
			var reader io.Reader = strings.NewReader(strings.Repeat("x", int(hdr.ObjAttrs.Size)))
			if tc.fail {
				reader = io.MultiReader(reader, iotest.ErrReader(want))
			}
			err := rargs.recvObjRegular(hdr, reader)
			if tc.fail {
				if !errors.Is(err, want) || xreb.InObjs() != 0 {
					t.Fatalf("lost drain failure: err=%v, received=%d", err, xreb.InObjs())
				}
			} else if err != nil || xreb.InObjs() != 1 {
				t.Fatalf("failed healthy drain: err=%v, received=%d", err, xreb.InObjs())
			}
			if info, err := os.Stat(fqn); err != nil || info.Size() != tstObjSize {
				t.Fatalf("existing object changed: %v, %v", info, err)
			}
		})
	}
}

// a nonmatching logical directory on a flattened file must not prune its physical siblings
func TestFntlRebalancePrefix(t *testing.T) {
	mi, bck := tstInitMpath(t)
	name := "other/" + strings.Repeat("a", 280)
	ofqn := mi.MakePathFQN(&bck, fs.ObjCT, name)
	fqn := tstPutObj(t, bck, fs.ShortenFntl(ofqn), tstObjSpec{})
	var lom core.LOM
	if err := lom.InitFQN(fqn, &bck); err != nil {
		t.Fatal(err)
	}
	lom.Lock(true)
	if err := lom.Load(false, true); err != nil {
		t.Fatal(err)
	}
	lom.SetCustomKey(cmn.OrigFntl, ofqn)
	if err := lom.Persist(); err != nil {
		t.Fatal(err)
	}
	lom.UncacheDel()
	lom.Unlock(true)

	args := tstClnArgs(t)
	args.prefix, args.bck = "wanted/", meta.NewBck(bck.Name, apc.AIS, cmn.NsGlobal)
	j := &clnJogger{rebJogger: rebJogger{rargs: &args.rargs}, clnArgs: args}
	if _, err := j.rebJogger._lwalk(&core.LOM{}, fqn); err != cmn.ErrSkip {
		t.Fatalf("migration: %v", err)
	}
	if err := j._lwalk(&core.LOM{}, fqn); err != cmn.ErrSkip {
		t.Fatalf("cleanup: %v", err)
	}
}

// a per-object failure must not truncate the mountpath walk
func TestJoggerWalkContinuesOnObjErr(t *testing.T) {
	const numObjs = 3 // NOTE: must stay under cos.Errs cap

	mi, bck := tstInitMpath(t)

	for range numObjs {
		tstCorruptedObj(t, bck, "corrupted-"+cos.GenTie()+".bin")
	}

	var (
		visits int
		rargs  = tstRargs(t)
		rj     = &rebJogger{rargs: rargs, ver: rargs.smap.Version, wg: &sync.WaitGroup{}}
	)
	// keep in sync with rebJogger.jog
	rj.opts.Mi = mi
	rj.opts.CTs = []string{fs.ObjCT}
	rj.opts.Sorted = false
	rj.opts.Callback = func(fqn string, de fs.DirEntry) error {
		if !de.IsDir() {
			visits++
		}
		return rj.visitObj(fqn, de)
	}

	stopRange := rj.walkBck(meta.NewBck(bck.Name, apc.AIS, cmn.NsGlobal))

	if visits != numObjs {
		t.Errorf("walk truncated: visited %d out of %d objects", visits, numObjs)
	}
	if stopRange {
		t.Error("walkBck stopped bmd.Range - remaining buckets would not be rebalanced")
	}
	if cnt := rargs.xreb.ErrCnt(); cnt != numObjs {
		t.Errorf("recorded %d errors, expected one per object (%d)", cnt, numObjs)
	}
	if cnt := rargs.stats.errRead.Load(); cnt != numObjs {
		t.Errorf("err-read counter: got %d, expected %d", cnt, numObjs)
	}
	if rargs.xreb.IsAborted() {
		t.Error("unexpected abort on a per-object failure")
	}
}

// an object a client removes mid-walk is a benign race (not a rebalance error)
func TestJoggerWalkSilentOnObjNought(t *testing.T) {
	const numObjs = 3

	mi, bck := tstInitMpath(t)
	for range numObjs {
		tstCorruptedObj(t, bck, "vanishing-"+cos.GenTie()+".bin")
	}

	var (
		visits int
		rargs  = tstRargs(t)
		rj     = &rebJogger{rargs: rargs, ver: rargs.smap.Version, wg: &sync.WaitGroup{}}
	)
	// keep in sync with rebJogger.jog
	rj.opts.Mi = mi
	rj.opts.CTs = []string{fs.ObjCT}
	rj.opts.Sorted = false
	rj.opts.Callback = func(fqn string, de fs.DirEntry) error {
		if !de.IsDir() {
			visits++
			if err := os.Remove(fqn); err != nil {
				t.Fatal(err)
			}
		}
		return rj.visitObj(fqn, de)
	}

	if stopRange := rj.walkBck(meta.NewBck(bck.Name, apc.AIS, cmn.NsGlobal)); stopRange {
		t.Error("walkBck stopped bmd.Range")
	}
	if visits != numObjs {
		t.Errorf("walk truncated: visited %d out of %d objects", visits, numObjs)
	}
	if cnt := rargs.xreb.ErrCnt(); cnt != 0 {
		t.Errorf("benign delete-vs-walk race recorded as %d rebalance error(s)", cnt)
	}
	if cnt := rargs.stats.errRead.Load(); cnt != 0 {
		t.Errorf("err-read counter: got %d, expected 0", cnt)
	}
}

//
// helpers
//

func tstInitMpath(t *testing.T) (*fs.Mountpath, cmn.Bck) {
	t.Helper()
	cos.InitShortID(0)

	mpath := filepath.Join(t.TempDir(), "mpath")
	if err := cos.CreateDir(mpath); err != nil {
		t.Fatal(err)
	}

	fs.NewTestMFS(mock.NewIOS())
	mi, err := fs.AddTestMpath(mpath, "daeID")
	if err != nil {
		t.Fatal(err)
	}

	bck := cmn.Bck{Name: tstBck, Provider: apc.AIS, Ns: cmn.NsGlobal}
	props := &cmn.Bprops{
		Cksum:  cmn.CksumConf{Type: cos.ChecksumNone},
		Access: apc.AccessAll,
		BID:    0xb1c2d3e4,
	}
	bmd := mock.NewBaseBownerMock(meta.NewBck(bck.Name, apc.AIS, cmn.NsGlobal, props))
	core.T = mock.NewTarget(bmd)

	return mi, bck
}

const tstObjSize = 1024

type tstObjSpec struct {
	cksum    string // persist this xxhash value
	truncate bool   // on-disk size != persisted lmeta size (corruption or tampering)
	uncache  bool   // drop the lcache entry (force lom.Load to go to disk)
}

// create and persist one object; return its FQN
func tstPutObj(t *testing.T, bck cmn.Bck, objName string, spec tstObjSpec) string {
	t.Helper()

	lom := &core.LOM{ObjName: objName}
	if err := lom.InitCmnBck(&bck); err != nil {
		t.Fatal(err)
	}
	fh, err := cos.CreateFile(lom.FQN)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(make([]byte, tstObjSize)); err != nil {
		t.Fatal(err)
	}
	cos.Close(fh)

	lom.SetSize(tstObjSize)
	if spec.cksum != "" {
		lom.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, spec.cksum))
	}
	lom.SetAtimeUnix(time.Now().UnixNano())
	lom.Lock(true)
	err = lom.Persist()
	lom.Unlock(true)
	if err != nil {
		t.Fatal(err)
	}
	if spec.uncache {
		lom.Uncache()
	}
	if spec.truncate {
		if err := os.Truncate(lom.FQN, tstObjSize+1); err != nil {
			t.Fatal(err)
		}
	}
	return lom.FQN
}

func tstCorruptedObj(t *testing.T, bck cmn.Bck, objName string) {
	t.Helper()
	tstPutObj(t, bck, objName, tstObjSpec{truncate: true, uncache: true})
}

func tstRargs(t *testing.T) *rargs {
	t.Helper()

	smap := &meta.Smap{
		Version: 1,
		Tmap: meta.NodeMap{
			tstPeer: &meta.Snode{DaeID: tstPeer, DaeType: apc.Target, IDDigest: 0xfeedface},
		},
	}
	xreb := &xs.Rebalance{}
	xreb.InitBase(context.Background(), cos.GenUUID(), apc.ActRebalance, nil)

	return &rargs{
		m:      &Reb{filterGFN: prob.NewDefaultFilter()},
		stages: newNodeStages(),
		smap:   smap,
		config: cmn.GCO.Get(),
		xreb:   xreb,
		logHdr: "test",
	}
}

// slice sent by rebalance carries its own checksum (from its metafile)
func TestCTAttrsSliceCksum(t *testing.T) {
	md := &ec.Metadata{Size: 10, Data: 2, Parity: 1, SliceID: 2, CksumType: cos.ChecksumCesXxh, CksumValue: "0123456789abcdef"}
	oah := ctAttrs(md)
	if oah.Size != 5 {
		t.Errorf("slice size %d, expected 5", oah.Size)
	}
	if !oah.Cksum.Equal(cos.NewCksum(md.CksumType, md.CksumValue)) {
		t.Errorf("slice checksum %v, expected %s", oah.Cksum, md.CksumValue)
	}
}

// detection never waits: busy while finalizing (or rolling back)
func TestDetectLocalCTFinalize(t *testing.T) {
	_, bck := tstInitMpath(t)
	ct, err := core.NewCTFromBO(meta.CloneBck(&bck), "provisional", fs.ECSliceCT)
	if err != nil {
		t.Fatal(err)
	}
	ctMeta := ct.Clone(fs.ECMetaCT)
	old := &ec.Metadata{MDVersion: ec.MDVersionLast, Generation: 7, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	if err := cos.CreateDir(filepath.Dir(ctMeta.FQN())); err != nil {
		t.Fatal(err)
	}
	provisional := *old
	provisional.Generation = 8
	if err := ctMeta.Write(bytes.NewReader(provisional.NewPack()), -1, ""); err != nil {
		t.Fatal(err)
	}
	incoming := *old
	incoming.Daemons = cos.MapStrUint16{core.T.SID(): 1}
	req := &stageNtfn{md: &incoming, action: ecActRebCT}

	ct.Lock(true)
	md, _, err := detectLocalCT(req, ct)
	if !cmn.IsErrBusy(err) {
		ct.Unlock(true)
		t.Fatalf("read provisional metadata: %+v, err=%v", md, err)
	}
	if err := ctMeta.Write(bytes.NewReader(old.NewPack()), -1, ""); err != nil {
		ct.Unlock(true)
		t.Fatal(err)
	}
	ct.Unlock(true)
	md, _, err = detectLocalCT(req, ct)
	if err != nil || md.Generation != 7 {
		t.Fatalf("read rolled-back generation: %+v, err=%v", md, err)
	}
}

// placement from the sender cannot prove that this target has no local CT
func TestDetectLocalCTUnlisted(t *testing.T) {
	_, bck := tstInitMpath(t)
	for _, err := range fs.CreateBucket(&bck, false) {
		if err != nil {
			t.Fatal(err)
		}
	}
	ct, err := core.NewCTFromBO(meta.CloneBck(&bck), "unlisted", fs.ECSliceCT)
	if err != nil {
		t.Fatal(err)
	}
	incoming := &ec.Metadata{MDVersion: ec.MDVersionLast, Generation: 7, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	req := &stageNtfn{md: incoming, action: ecActRebCT} // no local target in Daemons
	md, examined, err := detectLocalCT(req, ct)
	if err != nil || !examined || md != nil {
		t.Fatalf("absence not examined: md=%+v, examined=%t, err=%v", md, examined, err)
	}
	local := *incoming
	local.SliceID = 2
	if err := ct.Clone(fs.ECMetaCT).Write(bytes.NewReader(local.NewPack()), -1, ""); err != nil {
		t.Fatal(err)
	}
	md, examined, err = detectLocalCT(req, ct)
	if err != nil || !examined || md == nil || md.SliceID != 2 {
		t.Fatalf("local slice not examined: md=%+v, examined=%t, err=%v", md, examined, err)
	}
	ct.Lock(true)
	_, examined, err = detectLocalCT(req, ct)
	ct.Unlock(true)
	if !cmn.IsErrBusy(err) || examined {
		t.Fatalf("read provisional metadata: examined=%t, err=%v", examined, err)
	}
	// damaged: examined (the commit repairs it), distinct from absence
	if err := os.WriteFile(ct.Clone(fs.ECMetaCT).FQN(), []byte("damaged"), cos.PermRWR); err != nil {
		t.Fatal(err)
	}
	md, examined, err = detectLocalCT(req, ct)
	if !ec.IsErrDamagedMetafile(err) || !examined || md != nil {
		t.Fatalf("damaged metafile: md=%+v, examined=%t, err=%v", md, examined, err)
	}
}
