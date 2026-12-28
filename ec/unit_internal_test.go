// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec //nolint:testpackage // internal unit tests

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/prob"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/xact"

	"github.com/klauspost/reedsolomon"
)

type ecReadFunc func([]byte) (int, error)

func (f ecReadFunc) Read(p []byte) (int, error) { return f(p) }

func initECFiles(t *testing.T) *meta.Bck {
	prevTarget, prevPMM, prevSMM, prevGen := core.T, g.pmm, g.smm, g.gen
	prevTestFSP := cmn.GCO.Get().TestFSP
	config := cmn.GCO.BeginUpdate()
	config.TestFSP.Count = 1
	cmn.GCO.CommitUpdate(config)
	fs.NewTestMFS(mock.NewIOS())
	_, err := fs.AddTestMpath(t.TempDir(), "ec-test")
	tassert.CheckFatal(t, err)
	bck := meta.NewBck("ec-commit-test", apc.AIS, cmn.NsGlobal, &cmn.Bprops{
		Cksum: cmn.CksumConf{Type: cos.ChecksumNone},
	})
	mock.NewTarget(mock.NewBaseBownerMock(bck))
	g.pmm, g.smm = memsys.PageMM(), memsys.ByteMM()
	g.gen = &generationClock{}
	for _, err := range fs.CreateBucket(bck.Bucket(), false) {
		tassert.CheckFatal(t, err)
	}
	t.Cleanup(func() {
		core.T, g.pmm, g.smm = prevTarget, prevPMM, prevSMM
		g.gen = prevGen
		config := cmn.GCO.BeginUpdate()
		config.TestFSP = prevTestFSP
		cmn.GCO.CommitUpdate(config)
	})
	return bck
}

// ec-encode with recovery: upon abort (or finish) release idle joggers and blocked senders
func TestBckEncodeRelease(t *testing.T) {
	bck := initECFiles(t)
	xact.Init(func() {})
	newXact := func(size int) (*XactBckEncode, *rcvyJogger) {
		r := &XactBckEncode{bck: bck, checkAndRecover: true, probFilter: prob.NewDefaultFilter()}
		r.InitBase(context.Background(), cos.GenUUID(), apc.ActECEncode, bck)
		mi := fs.GetAvail()
		r.rcvyJG = make(map[string]*rcvyJogger, len(mi))
		var j *rcvyJogger
		for path := range mi {
			j = &rcvyJogger{mi: mi[path], workCh: make(chan *core.LOM, size), r: r}
			r.rcvyJG[path] = j
		}
		return r, j
	}
	wait := func(t *testing.T, ch chan struct{}, tag string) {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal(tag + " is still blocked")
		}
	}
	abort := func(r *XactBckEncode) { r.Abort(errors.New("test")) }
	for name, stop := range map[string]func(*XactBckEncode){"abort": abort, "finish": (*XactBckEncode).Finish} {
		t.Run("idle-jogger/"+name, func(t *testing.T) {
			r, j := newXact(1)
			ch := make(chan struct{})
			go func() { j.run(); close(ch) }()
			stop(r)
			wait(t, ch, "jogger")
		})
		t.Run("blocked-sender/"+name, func(t *testing.T) {
			r, j := newXact(1)
			ch := make(chan struct{})
			go func() {
				for i := range 2 {
					lom := core.AllocLOM(fmt.Sprintf("%s-%d", name, i))
					if err := lom.InitBck(bck); err != nil {
						t.Error(err)
					}
					r.RecvRecover(lom)
				}
				close(ch)
			}()
			for len(j.workCh) == 0 {
				time.Sleep(time.Millisecond)
			}
			time.Sleep(10 * time.Millisecond) // (the second one)
			stop(r)
			wait(t, ch, "sender")
		})
	}
}

func TestECCommit(t *testing.T) {
	bck := initECFiles(t)
	for _, replica := range []bool{false, true} {
		name := "slice"
		if replica {
			name = "replica"
		}
		t.Run(name, func(t *testing.T) {
			lom := core.AllocLOM(name)
			tassert.CheckFatal(t, lom.InitBck(bck))
			defer core.FreeLOM(lom)
			ctType := fs.ECSliceCT
			if replica {
				ctType = fs.ObjCT
			}
			ct := core.NewCTFromLOM(lom, ctType)
			md := &Metadata{MDVersion: MDVersionLast, Size: 3, Data: 1, Parity: 1, Generation: 1}
			if !replica {
				md.SliceID = 1
			}
			stage := func(generation int64, data string, expectedSize int64) *writeCtx {
				md.Generation = generation
				lom.SetSize(expectedSize)
				args := &WriteArgs{MD: md.NewPack(), Generation: generation, Reader: strings.NewReader(data)}
				c := newWriteCtx(ct, nil, args)
				if replica {
					c.lom = lom
				}
				tassert.CheckFatal(t, c.stage(args, expectedSize))
				return c
			}
			check := func(data string, generation int64) {
				t.Helper()
				b, err := os.ReadFile(ct.FQN())
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, string(b) == data, "data=%q, want %q", b, data)
				stored, err := LoadMetafile(ct.GenFQN(fs.ECMetaCT))
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, stored.Generation == generation, "generation=%d, want %d", stored.Generation, generation)
			}

			// the network reader must run outside the object lock
			reader := strings.NewReader("one")
			args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: ecReadFunc(func(p []byte) (int, error) {
				locked := ct.TryLock(true)
				tassert.Errorf(t, locked, "receive held the object lock")
				if locked {
					ct.Unlock(true)
				}
				return reader.Read(p)
			})}
			if replica {
				lom.SetSize(3)
				tassert.CheckFatal(t, WriteReplicaAndMeta(lom, args))
			} else {
				hdr := &transport.ObjHdr{Bck: *bck.Bucket(), ObjName: name, ObjAttrs: cmn.ObjAttrs{Size: 3}}
				tassert.CheckFatal(t, WriteSliceAndMeta(hdr, args))
			}
			check("one", 1)

			stale := stage(2, "two", 3)
			tassert.CheckFatal(t, stage(3, "new", 3).submit())
			err := stale.submit()
			tassert.Fatalf(t, errors.Is(err, ErrorNewerGeneration), "expected skipped stale commit, got %v", err)
			check("new", 3)

			// a failed receive must leave the finalized pair untouched
			args = &WriteArgs{MD: md.NewPack(), Generation: 4, Reader: iotest.ErrReader(io.ErrUnexpectedEOF)}
			failed := newWriteCtx(ct, nil, args)
			err = failed.stage(args, 3)
			tassert.Fatalf(t, err != nil, "expected receive failure")
			failed.finish(err)
			check("new", 3)

			// queueing must not wait for an ongoing transmission
			pending := stage(4, "end", 3)
			result := make(chan error, 1)
			pending.onCommit = func(err error) { result <- err }
			parent := &XactPut{}
			j := &putJogger{parent: parent, putCh: make(chan *request, 1), commitCh: make(chan struct{}, 1)}
			ct.Lock(false)
			tassert.CheckFatal(t, j.queueCommit(pending))
			select {
			case <-result:
				t.Fatal("committed while the source was rlocked")
			default:
			}
			stop, done := driveCommits(j)
			select {
			case <-result:
				t.Fatal("worker committed while the source was rlocked")
			case <-time.After(3 * cos.PollSleepShort): // a few retries
			}
			ct.Unlock(false)
			select {
			case err := <-result:
				tassert.CheckFatal(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("deferred commit did not finish")
			}
			close(stop)
			<-done
			tassert.Errorf(t, parent.Pending() == 0, "pending=%d", parent.Pending())
			check("end", 4)

			// over the bound: release private files and report failure once (without blocking)
			first, second := stage(5, "fst", 3), stage(6, "snd", 3)
			first.onCommit = func(err error) { result <- err }
			second.onCommit = func(err error) { result <- err }
			tassert.CheckFatal(t, j.queueCommit(first))
			tassert.Errorf(t, j.queueCommit(second) != nil, "admitted over the bound")
			tassert.Errorf(t, recvResult(t, result, "rejected commit callback") != nil, "missing failure callback")
			_, err = os.Stat(second.work)
			tassert.Errorf(t, cos.IsNotExist(err), "private file survived rejection: %v", err)
			j.commitPending()
			tassert.CheckFatal(t, recvResult(t, result, "deferred commit callback"))
			check("fst", 5)

			// rejected work releases its private files and reports failure once
			pending = stage(7, "bad", 3)
			pending.onCommit = func(err error) { result <- err }
			j.stopping = true
			tassert.Errorf(t, j.queueCommit(pending) != nil, "accepted work after stop")
			tassert.Errorf(t, recvResult(t, result, "rejected commit callback") != nil, "missing failure callback")
			_, err = os.Stat(pending.work)
			tassert.Errorf(t, cos.IsNotExist(err), "private file survived rejection: %v", err)
			check("fst", 5)
		})
	}
}

// receive: reject a slice with the expected length but different content
func TestECSliceCksumMismatch(t *testing.T) {
	bck := initECFiles(t)
	h := cos.NewCksumHash(cos.ChecksumCesXxh)
	h.H.Write([]byte("abc"))
	h.Finalize()
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	hdr := &transport.ObjHdr{Bck: *bck.Bucket(), ObjName: "slice-cksum", ObjAttrs: cmn.ObjAttrs{Size: 3}}
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("abd"), Cksum: h.Clone()}
	err := WriteSliceAndMeta(hdr, args)
	tassert.Errorf(t, err != nil, "accepted a slice with mismatching content")
	ct, errN := core.NewCTFromBO(bck, hdr.ObjName, fs.ECSliceCT)
	tassert.CheckFatal(t, errN)
	_, err = os.Stat(ct.FQN())
	tassert.Errorf(t, cos.IsNotExist(err), "mismatching slice finalized: %v", err)
}

// generation: advance past the local metafile even when the wall clock moved backward
func TestECNextGeneration(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("next-gen")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	ctMeta := core.NewCTFromLOM(lom, fs.ECMetaCT)

	now := time.Now().UnixNano()
	gen, err := nextGeneration(ctMeta)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, gen >= now, "no metafile: expected wall clock")

	future := now + int64(time.Hour)
	md := &Metadata{MDVersion: MDVersionLast, Generation: future, Size: 3, Data: 1, Parity: 1}
	tassert.CheckFatal(t, ctMeta.Write(bytes.NewReader(md.NewPack()), -1, ""))
	gen, err = nextGeneration(ctMeta)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, gen == future+1, "generation %d, expected %d", gen, future+1)
}

// failed encode: drop a metafile describing another version (no stale restore); keep a matching one
func TestECEncodeFailureInvalidate(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("invalidate")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)

	// current object (version B)
	lom.Lock(true)
	tassert.CheckFatal(t, os.WriteFile(lom.FQN, []byte("version-b"), cos.PermRWR))
	lom.SetSize(9)
	lom.SetVersion("B")
	lom.SetAtimeUnix(time.Now().UnixNano())
	tassert.CheckFatal(t, lom.PersistMain(false /*isChunked*/))
	lom.Unlock(true)

	ctMeta := core.NewCTFromLOM(lom, fs.ECMetaCT)
	j := &putJogger{parent: &XactPut{}}
	for _, tc := range []struct {
		size    int64
		version string
		keep    bool
	}{{9, "B", true}, {9, "A", false}, {9, "", false}, {3, "", false}} {
		md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: tc.size, Data: 1, Parity: 1, ObjVersion: tc.version}
		tassert.CheckFatal(t, ctMeta.Write(bytes.NewReader(md.NewPack()), -1, ""))
		j.invalidate(lom)
		_, err := os.Stat(ctMeta.FQN())
		tassert.Errorf(t, (err == nil) == tc.keep, "size %d: keep=%t, stat err %v", tc.size, tc.keep, err)
	}
}

// receive a commit callback result; fail (rather than hang) when it does not arrive
func recvResult(t *testing.T, result <-chan error, what string) error {
	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: not called", what)
		return nil
	}
}

// wait until the worker has taken all but n queued deferred commits
func waitQueued(t *testing.T, j *putJogger, n int) {
	for range 1000 {
		j.commitMu.Lock()
		l := len(j.commits)
		j.commitMu.Unlock()
		if l == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("deferred commits: expected %d queued", n)
}

// commitPending: one entry per run-loop iteration; re-signal when more remain
func TestECDeferredCommitOnePerPass(t *testing.T) {
	bck := initECFiles(t)
	ct, err := core.NewCTFromBO(bck, "deferred-pass", fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	result := make(chan error, 2)
	stage := func(gen int64, data string) *writeCtx {
		md := &Metadata{MDVersion: MDVersionLast, Generation: gen, Size: 3, Data: 1, Parity: 1, SliceID: 1}
		args := &WriteArgs{MD: md.NewPack(), Generation: gen, Reader: strings.NewReader(data)}
		c := newWriteCtx(ct, nil, args)
		tassert.CheckFatal(t, c.stage(args, 3))
		c.onCommit = func(err error) { result <- err }
		return c
	}
	parent := &XactPut{}
	j := &putJogger{parent: parent, mi: ct.Mountpath(), putCh: make(chan *request, 2), commitCh: make(chan struct{}, 1)}
	j.stopCh.Init()
	tassert.CheckFatal(t, j.queueCommit(stage(1, "one")))
	tassert.CheckFatal(t, j.queueCommit(stage(2, "two")))
	<-j.commitCh // taken by the run loop

	j.commitPending()
	tassert.CheckFatal(t, recvResult(t, result, "first commit callback"))
	waitQueued(t, j, 1)
	select {
	case <-j.commitCh:
	default:
		t.Fatal("expected re-signal with one entry remaining")
	}
	j.commitPending()
	tassert.CheckFatal(t, recvResult(t, result, "second commit callback"))
	waitQueued(t, j, 0)
	select {
	case <-j.commitCh:
		t.Fatal("unexpected re-signal with nothing queued")
	default:
	}
	tassert.Errorf(t, parent.Pending() == 0, "pending=%d", parent.Pending())
}

type ecCommitBowner struct {
	meta.Bowner
	entered, resume chan struct{}
	once            sync.Once
}

func (o *ecCommitBowner) Get() *meta.BMD {
	o.once.Do(func() { close(o.entered); <-o.resume })
	return o.Bowner.Get()
}

// taking an entry does not free its admission slot before completion
func TestECDeferredCommitAdmission(t *testing.T) {
	bck := initECFiles(t)
	result := make(chan error, 2)
	stage := func(name string) *writeCtx {
		ct, err := core.NewCTFromBO(bck, name, fs.ECSliceCT)
		tassert.CheckFatal(t, err)
		md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, SliceID: 1}
		args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("one")}
		pending := newWriteCtx(ct, nil, args)
		tassert.CheckFatal(t, pending.stage(args, 3))
		pending.onCommit = func(err error) { result <- err }
		return pending
	}
	first, second := stage("admitted"), stage("rejected")
	parent := &XactPut{}
	j := &putJogger{parent: parent, mi: first.ct.Mountpath(), putCh: make(chan *request, 1), commitCh: make(chan struct{}, 1)}
	j.stopCh.Init()
	tassert.CheckFatal(t, j.queueCommit(first))

	owner := &ecCommitBowner{Bowner: core.T.Bowner(), entered: make(chan struct{}), resume: make(chan struct{})}
	core.T.(*mock.TargetMock).BO = owner
	done := make(chan struct{})
	go func() { defer close(done); j.commitPending() }()
	// always release the worker before initECFiles restores the target
	defer func() { close(owner.resume); <-done; j.stop() }()
	select {
	case <-owner.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not take the commit")
	}
	tassert.Errorf(t, j.queueCommit(second) != nil, "freed the admission slot while committing")
	_, err := os.Stat(second.work)
	tassert.Errorf(t, cos.IsNotExist(err), "rejected work survived: %v", err)
}

// commit: skip when the local CT is no longer the one the caller examined
func TestECCommitRecheck(t *testing.T) {
	bck := initECFiles(t)
	ct, err := core.NewCTFromBO(bck, "recheck", fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	write := func(sliceID int, data string, examined *Metadata, recheck bool) error {
		md := &Metadata{MDVersion: MDVersionLast, Generation: 7, Size: 3, Data: 1, Parity: 1, SliceID: sliceID}
		args := &WriteArgs{MD: md.NewPack(), Generation: 7, Reader: strings.NewReader(data), Examined: examined, Recheck: recheck}
		c := newWriteCtx(ct, nil, args)
		tassert.CheckFatal(t, c.stage(args, 3))
		return c.submit()
	}
	check := func(data string, sliceID int) {
		t.Helper()
		b, err := os.ReadFile(ct.FQN())
		tassert.CheckFatal(t, err)
		stored, err := LoadMetafile(ct.GenFQN(fs.ECMetaCT))
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, string(b) == data && stored.SliceID == sliceID, "got (%q, slice %d), want (%q, slice %d)",
			b, stored.SliceID, data, sliceID)
	}
	examined := func(sliceID int) *Metadata { return &Metadata{Generation: 7, SliceID: sliceID} }

	// examined: none; finalized since
	tassert.CheckFatal(t, write(2, "two", nil, false))
	err = write(1, "one", nil, true)
	tassert.Errorf(t, errors.Is(err, ErrorCTChanged), "overwrote a slice finalized after detection: %v", err)
	check("two", 2)

	// examined: slice 1; replaced by slice 2 since
	err = write(1, "one", examined(1), true)
	tassert.Errorf(t, errors.Is(err, ErrorCTChanged), "overwrote a slice changed after detection: %v", err)
	check("two", 2)

	// examined and unchanged
	tassert.CheckFatal(t, write(1, "one", examined(2), true))
	check("one", 1)

	// placement changed since examined (e.g., concurrent metadata update)
	moved := examined(1)
	moved.Daemons = cos.MapStrUint16{"t1": 1}
	err = write(2, "two", moved, true)
	tassert.Errorf(t, errors.Is(err, ErrorCTChanged), "ignored a placement change after detection: %v", err)
	check("one", 1)

	// examined: damaged metafile; valid metadata finalized since
	writeDamaged := func(sliceID int, data string) error {
		md := &Metadata{MDVersion: MDVersionLast, Generation: 7, Size: 3, Data: 1, Parity: 1, SliceID: sliceID}
		args := &WriteArgs{MD: md.NewPack(), Generation: 7, Reader: strings.NewReader(data), Damaged: true, Recheck: true}
		c := newWriteCtx(ct, nil, args)
		tassert.CheckFatal(t, c.stage(args, 3))
		return c.submit()
	}
	err = writeDamaged(2, "two")
	tassert.Errorf(t, errors.Is(err, ErrorCTChanged), "overwrote valid metadata finalized after detection: %v", err)
	check("one", 1)

	// examined: damaged metafile; still damaged - repair
	tassert.CheckFatal(t, os.WriteFile(ct.GenFQN(fs.ECMetaCT), []byte("damaged"), cos.PermRWR))
	_, err = LoadMetafile(ct.GenFQN(fs.ECMetaCT))
	tassert.Fatalf(t, IsErrDamagedMetafile(err), "expected damaged metafile, got %v", err)
	tassert.CheckFatal(t, writeDamaged(2, "two"))
	check("two", 2)
}

// emulate the run loop: serve commitCh until stopped
func driveCommits(j *putJogger) (stop, done chan struct{}) {
	stop, done = make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-j.commitCh:
				j.commitPending()
			case <-stop:
				if j.commitTimer != nil {
					j.commitTimer.Stop()
				}
				return
			}
		}
	}()
	return stop, done
}

// busy: retry by timer (no spinning) until the deadline; then fail with cmn.ErrBusy
func TestECDeferredCommitBusy(t *testing.T) {
	bck := initECFiles(t)
	ct, err := core.NewCTFromBO(bck, "deferred-busy", fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	result := make(chan error, 1)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("one")}
	pending := newWriteCtx(ct, nil, args)
	tassert.CheckFatal(t, pending.stage(args, 3))
	pending.onCommit = func(err error) { result <- err }
	parent := &XactPut{}
	j := &putJogger{parent: parent, mi: ct.Mountpath(), putCh: make(chan *request, 2), commitCh: make(chan struct{}, 1)}
	j.stopCh.Init()

	ct.Lock(false) // emulate an ongoing transmission
	defer ct.Unlock(false)
	tassert.CheckFatal(t, j.queueCommit(pending))
	<-j.commitCh
	j.commitPending() // busy: requeue for a later retry
	waitQueued(t, j, 1)
	<-j.commitCh
	j.commitPending() // not due: arm the timer, no re-signal
	select {
	case <-j.commitCh:
		t.Fatal("re-signaled before the retry was due")
	default:
	}
	select {
	case <-j.commitCh: // timer
	case <-time.After(5 * time.Second):
		t.Fatal("retry timer did not fire")
	}
	j.commitTimer.Stop()

	// past the deadline: fail, release private files
	pending.retryAt, pending.deadline = 0, mono.NanoTime()
	j.commitPending()
	err = recvResult(t, result, "busy commit callback")
	tassert.Errorf(t, cmn.IsErrBusy(err), "expected busy, got %v", err)
	waitQueued(t, j, 0)
	_, err = os.Stat(pending.work)
	tassert.Errorf(t, cos.IsNotExist(err), "private file survived: %v", err)
	_, err = os.Stat(ct.FQN())
	tassert.Errorf(t, cos.IsNotExist(err), "busy commit finalized: %v", err)
	tassert.Errorf(t, parent.Pending() == 0, "pending=%d", parent.Pending())
}

// stop: cancel deferred commits not yet started, including a busy one being retried
func TestECDeferredCommitStop(t *testing.T) {
	bck := initECFiles(t)
	ct, err := core.NewCTFromBO(bck, "deferred-stop", fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	result := make(chan error, 2)
	stage := func(gen int64, data string) *writeCtx {
		md := &Metadata{MDVersion: MDVersionLast, Generation: gen, Size: 3, Data: 1, Parity: 1, SliceID: 1}
		args := &WriteArgs{MD: md.NewPack(), Generation: gen, Reader: strings.NewReader(data)}
		c := newWriteCtx(ct, nil, args)
		tassert.CheckFatal(t, c.stage(args, 3))
		c.onCommit = func(err error) { result <- err }
		return c
	}
	parent := &XactPut{}
	j := &putJogger{parent: parent, mi: ct.Mountpath(), putCh: make(chan *request, 2), commitCh: make(chan struct{}, 1)}
	j.stopCh.Init()
	first, second := stage(1, "one"), stage(2, "two")

	ct.Lock(false) // emulate an ongoing transmission
	defer ct.Unlock(false)
	tassert.CheckFatal(t, j.queueCommit(first))
	tassert.CheckFatal(t, j.queueCommit(second))
	// busy: never wait on the object lock - requeue and return
	done := make(chan struct{})
	go func() { j.commitPending(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waited for the transmission rlock")
	}
	waitQueued(t, j, 2)
	select {
	case err := <-result:
		t.Fatalf("finished a busy commit: %v", err)
	default:
	}
	j.stop()

	for range 2 {
		err := recvResult(t, result, "canceled commit callback")
		tassert.Errorf(t, errors.Is(err, errJoggerStopped), "expected cancellation, got %v", err)
	}
	_, err = os.Stat(ct.FQN())
	tassert.Errorf(t, cos.IsNotExist(err), "canceled commit finalized: %v", err)
	for _, c := range []*writeCtx{first, second} {
		_, err = os.Stat(c.work)
		tassert.Errorf(t, cos.IsNotExist(err), "private file survived cancellation: %v", err)
	}
	tassert.Errorf(t, parent.Pending() == 0, "pending=%d", parent.Pending())
}

// commit: when either finalize step fails, keep the previous (data, metafile) pair
func TestECCommitFinalizeFailure(t *testing.T) {
	bck := initECFiles(t)
	for _, replica := range []bool{false, true} {
		name := fmt.Sprintf("finalize-failure-%t", replica)
		t.Run(name, func(t *testing.T) {
			var (
				lom *core.LOM
				ct  *core.CT
				err error
				md  = &Metadata{MDVersion: MDVersionLast, Size: 3, Data: 1, Parity: 1}
			)
			if replica {
				lom = core.AllocLOM(name)
				tassert.CheckFatal(t, lom.InitBck(bck))
				defer core.FreeLOM(lom)
				lom.SetSize(3)
				ct = core.NewCTFromLOM(lom, fs.ObjCT)
			} else {
				md.SliceID = 1
				ct, err = core.NewCTFromBO(bck, name, fs.ECSliceCT)
				tassert.CheckFatal(t, err)
			}
			write := func(gen int64, data string) *writeCtx {
				md.Generation = gen
				args := &WriteArgs{MD: md.NewPack(), Generation: gen, Reader: strings.NewReader(data)}
				c := newWriteCtx(ct, lom, args)
				tassert.CheckFatal(t, c.stage(args, 3))
				return c
			}
			check := func(data string, gen int64) {
				b, err := os.ReadFile(ct.FQN())
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, string(b) == data, "data %q, expected %q", b, data)
				m, err := LoadMetafile(ct.GenFQN(fs.ECMetaCT))
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, m.Generation == gen, "generation %d, expected %d", m.Generation, gen)
			}

			tassert.CheckFatal(t, write(7, "old").submit())
			check("old", 7)

			// fail the first step (metafile)
			c := write(8, "new")
			tassert.CheckFatal(t, os.Remove(c.metaWork))
			tassert.Errorf(t, c.submit() != nil, "expected finalize failure")
			check("old", 7)

			// fail the second step (data) after the first (metafile) succeeds
			c = write(9, "new")
			tassert.CheckFatal(t, os.Remove(c.work))
			tassert.Errorf(t, c.submit() != nil, "expected finalize failure")
			check("old", 7)

			// cannot put the previous metafile back: never leave the new one over the old data
			metaFQN := ct.GenFQN(fs.ECMetaCT)
			prev, err := os.ReadFile(metaFQN)
			tassert.CheckFatal(t, err)
			c = write(10, "new")
			defer c.finish(nil)
			tassert.CheckFatal(t, os.Remove(metaFQN))
			tassert.CheckFatal(t, os.Mkdir(metaFQN, 0o755)) // (write fails; remove succeeds)
			c.restoreMeta(prev)
			_, err = os.Stat(metaFQN)
			tassert.Errorf(t, cos.IsNotExist(err), "expected no metafile, got %v", err)
			b, err := os.ReadFile(ct.FQN())
			tassert.Errorf(t, err == nil && string(b) == "old", "data %q, err %v", b, err)

			tassert.CheckFatal(t, os.MkdirAll(filepath.Join(metaFQN, "x"), 0o755)) // (both fail)
			c.restoreMeta(prev)
			_, err = os.Stat(ct.FQN())
			tassert.Errorf(t, cos.IsNotExist(err), "old data left under the new metafile: %v", err)
		})
	}
}

// commit: replace a metafile that cannot be decoded; reject one that cannot be read
func TestECCommitDamagedMetafile(t *testing.T) {
	bck := initECFiles(t)
	const name = "damaged-meta"
	ct, err := core.NewCTFromBO(bck, name, fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	metaFQN := ct.GenFQN(fs.ECMetaCT)
	tassert.CheckFatal(t, cos.CreateDir(filepath.Dir(metaFQN)))
	tassert.CheckFatal(t, os.WriteFile(metaFQN, []byte("garbage"), cos.PermRWR))

	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	hdr := &transport.ObjHdr{Bck: *bck.Bucket(), ObjName: name, ObjAttrs: cmn.ObjAttrs{Size: 3}}
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("one")}
	tassert.CheckFatal(t, WriteSliceAndMeta(hdr, args))
	loaded, err := LoadMetafile(metaFQN)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, loaded.Generation == 1, "generation %d", loaded.Generation)

	// I/O failure (not a decode failure): keep rejecting
	tassert.CheckFatal(t, os.Remove(metaFQN))
	tassert.CheckFatal(t, os.Mkdir(metaFQN, 0o755))
	args = &WriteArgs{MD: md.NewPack(), Generation: 2, Reader: strings.NewReader("two")}
	err = WriteSliceAndMeta(hdr, args)
	tassert.Errorf(t, err != nil && !errors.Is(err, errDamagedMetafile), "expected I/O failure, got %v", err)
	b, err := os.ReadFile(ct.FQN())
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, string(b) == "one", "slice replaced: %q", b)
}

// restore: a PUT that completes during the download (before staging) must not be replaced
func TestECRestoreCommitConcurrentPut(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("restore-concurrent-put")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	baseline, _ := replicaFileInfo(lom) // absent when requested
	// emulate a user PUT while the replica is being downloaded
	put := core.AllocLOM(lom.ObjName)
	tassert.CheckFatal(t, put.InitBck(bck))
	put.Lock(true)
	tassert.CheckFatal(t, os.WriteFile(put.FQN, []byte("user-put"), cos.PermRWR))
	put.SetSize(8)
	put.SetAtimeUnix(time.Now().UnixNano())
	tassert.CheckFatal(t, put.PersistMain(false /*isChunked*/))
	put.Unlock(true)
	core.FreeLOM(put)

	lom.SetSize(3)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1}
	args := &WriteArgs{
		MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("old"),
		baseline: baseline, restoring: true,
	}
	c := newWriteCtx(core.NewCTFromLOM(lom, fs.ObjCT), lom, args)
	tassert.CheckFatal(t, c.stage(args, 3))
	tassert.Errorf(t, c.submit() != nil, "restore overwrote user PUT")
	b, err := os.ReadFile(lom.FQN)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, string(b) == "user-put", "user PUT replaced: %q", b)
}

func TestECReplicaCommitConcurrentPut(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("concurrent-put")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	lom.SetSize(3)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1}
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("old")}
	c := newWriteCtx(core.NewCTFromLOM(lom, fs.ObjCT), lom, args)
	tassert.CheckFatal(t, c.stage(args, 3))
	// emulate a user PUT after staging, without changing EC metadata
	lom.Lock(true)
	tassert.CheckFatal(t, os.WriteFile(lom.FQN, []byte("user-put"), cos.PermRWR))
	lom.Unlock(true)
	tassert.Errorf(t, c.submit() != nil, "stale receive overwrote user PUT")
	b, err := os.ReadFile(lom.FQN)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, string(b) == "user-put", "user PUT replaced: %q", b)
}

// header and payload checksums must also agree with the EC snapshot
func TestECReplicaMetadataMismatch(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("metadata-mismatch")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	checksum := func(data string) *cos.Cksum {
		h := cos.NewCksumHash(cos.ChecksumCesXxh)
		h.H.Write([]byte(data))
		h.Finalize()
		return h.Clone()
	}
	a, b := checksum("aaa"), checksum("bbb")
	md := &Metadata{MDVersion: MDVersionLast, Generation: 7, Size: 3, Data: 1, Parity: 1, IsCopy: true,
		ObjVersion: "1", CksumType: a.Ty(), ObjCksum: a.Value()}
	lom.SetSize(3)
	lom.SetVersion("2")
	lom.SetCksum(b)
	args := &WriteArgs{MD: md.NewPack(), Generation: 7, Reader: strings.NewReader("bbb"), Cksum: b}
	tassert.Errorf(t, WriteReplicaAndMeta(lom, args) != nil, "accepted another version's EC metadata")
	// same version string is still insufficient when the checksums contradict
	lom.SetVersion("1")
	args.Reader = strings.NewReader("bbb")
	tassert.Errorf(t, WriteReplicaAndMeta(lom, args) != nil, "accepted another object's EC checksum")
	_, err := os.Stat(lom.FQN)
	tassert.Errorf(t, cos.IsNotExist(err), "inconsistent replica finalized: %v", err)
}

// a failed encode must not keep an old, equal-sized unchecked generation
func TestECInvalidateEqualSize(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("equal-size")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	lom.SetSize(3)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, IsCopy: true}
	tassert.CheckFatal(t, WriteReplicaAndMeta(lom, &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("aaa")}))
	lom.Lock(true)
	work := lom.GenFQN(fs.WorkCT, "test-put")
	tassert.CheckFatal(t, os.WriteFile(work, []byte("bbb"), cos.PermRWR))
	tassert.CheckFatal(t, lom.RenameFinalize(work))
	lom.SetAtimeUnix(time.Now().UnixNano())
	tassert.CheckFatal(t, lom.PersistMain(false))
	lom.Unlock(true)
	j := &putJogger{parent: &XactPut{}}
	j.invalidate(lom)
	_, err := LoadMetafile(lom.GenFQN(fs.ECMetaCT))
	tassert.Errorf(t, cos.IsNotExist(err), "old generation survived equal-size PUT: %v", err)
}

// a failed encode must not remove the generation when the object cannot be loaded
func TestECInvalidateLoadError(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("load-error")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	lom.SetSize(3)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, IsCopy: true}
	tassert.CheckFatal(t, WriteReplicaAndMeta(lom, &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("aaa")}))
	lom.UncacheDel()
	tassert.CheckFatal(t, fs.SetXattr(lom.FQN, fs.XattrLOM, []byte("corrupted")))
	lom.Lock(false)
	errL := lom.Load(false, true)
	lom.Unlock(false)
	tassert.Fatalf(t, errL != nil && !cos.IsNotExist(errL), "expected load error, got %v", errL)

	j := &putJogger{parent: &XactPut{}}
	j.invalidate(lom)
	_, err := LoadMetafile(lom.GenFQN(fs.ECMetaCT))
	tassert.Errorf(t, err == nil, "generation removed on load error: %v", err)
}

// encode: after finalizing, remove the metafile only when the bucket is gone (no object load)
func TestECFinalizeMeta(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("finalize")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	lom.SetSize(3)
	newMD := func(gen int64) *Metadata {
		return &Metadata{MDVersion: MDVersionLast, Generation: gen, Size: 3, Data: 1, Parity: 1, IsCopy: true}
	}
	md := newMD(1)
	tassert.CheckFatal(t, WriteReplicaAndMeta(lom, &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("aaa")}))
	ctMeta := core.NewCTFromLOM(lom, fs.ECMetaCT)
	finalize := func(gen int64) error {
		lom.Lock(false)
		defer lom.Unlock(false)
		return finalizeMeta(lom, ctMeta, newMD(gen))
	}

	// unreadable object metadata does not affect finalizing
	lom.UncacheDel()
	tassert.CheckFatal(t, fs.SetXattr(lom.FQN, fs.XattrLOM, []byte("corrupted")))
	tassert.CheckFatal(t, finalize(2))
	stored, err := LoadMetafile(ctMeta.FQN())
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, stored.Generation == 2, "generation=%d, want 2", stored.Generation)

	// bucket destroyed: the metafile is obsolete
	core.T.(*mock.TargetMock).BO = mock.NewBaseBownerMock()
	err = finalize(3)
	tassert.Errorf(t, cmn.IsErrBckNotFound(err), "expected bucket not found, got %v", err)
	_, err = LoadMetafile(ctMeta.FQN())
	tassert.Errorf(t, cos.IsNotExist(err), "metafile survived bucket destruction: %v", err)
}

// a failed encode must not reuse a generation after removing the metafile
func TestECGenerationInvalidate(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("generation-invalidate")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	ctMeta := core.NewCTFromLOM(lom, fs.ECMetaCT)
	future := time.Now().UnixNano() + int64(time.Hour)
	md := &Metadata{MDVersion: MDVersionLast, Generation: future, Size: 3, Data: 1, Parity: 1}
	tassert.CheckFatal(t, ctMeta.Write(bytes.NewReader(md.NewPack()), -1, ""))
	first, err := nextGeneration(ctMeta)
	tassert.CheckFatal(t, err)
	j := &putJogger{parent: &XactPut{}}
	j.invalidate(lom) // absent destination: the metafile is obsolete
	_, err = LoadMetafile(ctMeta.FQN())
	tassert.Errorf(t, cos.IsNotExist(err), "metafile survived invalidation: %v", err)
	next, err := nextGeneration(ctMeta)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, next > first, "generation reset after invalidation: %d <= %d", next, first)
}

// wall-clock rollback and concurrent encodes must not reuse a generation in this process
func TestECGenerationConcurrent(t *testing.T) {
	const workers, count = 8, 100
	c := &generationClock{last: 1000}
	values := make(chan int64, workers*count)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range count {
				values <- c.next(0, 500)
			}
		})
	}
	wg.Wait()
	close(values)
	seen := make(map[int64]struct{}, workers*count)
	for gen := range values {
		if gen <= 1000 || gen > 1000+workers*count {
			t.Errorf("generation out of range: %d", gen)
		}
		if _, ok := seen[gen]; ok {
			t.Errorf("duplicate generation: %d", gen)
		}
		seen[gen] = struct{}{}
	}
}

// callers cannot pair old metadata with a newly finalized CT
func TestECOpenCTSnapshot(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("open-snapshot")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	lom.SetSize(3)
	lom.SetVersion("2")
	md := &Metadata{MDVersion: MDVersionLast, Generation: 2, Size: 3, Data: 1, Parity: 1, ObjVersion: "2"}
	tassert.CheckFatal(t, WriteReplicaAndMeta(lom, &WriteArgs{MD: md.NewPack(), Generation: 2, Reader: strings.NewReader("new")}))
	ct := CT{core.NewCTFromLOM(lom, fs.ObjCT)}
	old := *md
	old.Generation--
	_, _, err := ct.Open(&old)
	tassert.Errorf(t, errors.Is(err, ErrorCTChanged), "opened a newer replica with old metadata: %v", err)
	old = *md
	old.ObjVersion = "1"
	_, _, err = ct.Open(&old)
	tassert.Errorf(t, errors.Is(err, ErrorCTChanged), "opened another version with the same generation: %v", err)
	reader, attrs, err := ct.Open(md)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, attrs.Version() == "2", "version=%s", attrs.Version())
	if lom.TryLock(true) {
		lom.Unlock(true)
		t.Fatal("source was not pinned")
	}
	tassert.CheckFatal(t, reader.Close())
	locked := lom.TryLock(true)
	tassert.Errorf(t, locked, "source rlock leaked")
	if locked {
		lom.Unlock(true)
	}

	// removed since selected (rebalance skips it)
	tassert.CheckFatal(t, cos.RemoveFile(core.NewCTFromLOM(lom, fs.ECMetaCT).FQN()))
	_, _, err = ct.Open(md)
	tassert.Errorf(t, cos.IsNotExist(err), "expected not-exist, got %v", err)
}

func hrwLOM(t *testing.T, bck *meta.Bck, objName string) *core.LOM {
	lom := core.AllocLOM(objName)
	tassert.CheckFatal(t, lom.InitBck(bck))
	return lom
}

// rebalance send: open the selected replica, including one at a non-HRW mountpath
func TestECOpenMisplacedReplica(t *testing.T) {
	bck := initECFiles(t)
	other, err := fs.AddTestMpath(t.TempDir(), "ec-test-other")
	tassert.CheckFatal(t, err)
	for _, err := range fs.CreateBucket(bck.Bucket(), false) {
		tassert.CheckFatal(t, err)
	}
	lom := core.AllocLOM("dir/" + strings.Repeat("m", 280))
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	lom.SetSize(3)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1}
	tassert.CheckFatal(t, WriteReplicaAndMeta(lom, &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("abc")}))
	lom.UncacheDel()

	// move the (replica, metafile) pair off its HRW mountpath
	dst := other
	if lom.Mountpath().Path == other.Path {
		for _, mi := range fs.GetAvail() {
			if mi.Path != other.Path {
				dst = mi
			}
		}
	}
	objFQN := lom.PathOn(dst, fs.ObjCT)
	metaFQN := lom.PathOn(dst, fs.ECMetaCT)
	tassert.CheckFatal(t, cos.Rename(lom.FQN, objFQN))
	tassert.CheckFatal(t, cos.Rename(core.NewCTFromLOM(lom, fs.ECMetaCT).FQN(), metaFQN))

	ct, err := core.NewCTFromFQN(objFQN, core.T.Bowner())
	tassert.CheckFatal(t, err)
	replica := CT{ct}
	stored, err := replica.LoadMetafile()
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, stored.Generation == md.Generation, "generation %d", stored.Generation)
	reader, _, err := replica.Open(md)
	tassert.CheckFatal(t, err)
	b, err := io.ReadAll(reader)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, reader.Close())
	tassert.Errorf(t, string(b) == "abc", "read %q", b)
	locked := lom.TryLock(true)
	tassert.Errorf(t, locked, "rlock leaked")
	if locked {
		lom.Unlock(true)
	}
}

// a receiver starts with the wire name; a later request must find the same replica and metafile
func TestECFntlReplica(t *testing.T) {
	bck := initECFiles(t)
	name := "dir/" + strings.Repeat("r", 280)
	hdr := &transport.ObjHdr{Bck: *bck.Bucket(), ObjName: name, ObjAttrs: cmn.ObjAttrs{Size: 3}}
	lom, err := AllocLomFromHdr(hdr)
	tassert.CheckFatal(t, err)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, IsCopy: true}
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("abc")}
	tassert.CheckFatal(t, WriteReplicaAndMeta(lom, args))
	lom.UncacheDel()
	stored, err := ObjectMetadata(bck, name)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, stored.Generation == md.Generation, "generation %d", stored.Generation)

	var attrs cmn.ObjAttrs
	reader, err := newReplicaResponse(&attrs, hrwLOM(t, bck, name), md)
	tassert.CheckFatal(t, err)
	data, err := io.ReadAll(reader)
	tassert.CheckFatal(t, reader.Close())
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "abc", "replica data %q", data)
}

func TestFntlLegacyEC(t *testing.T) {
	bck := initECFiles(t)
	_, err := fs.AddTestMpath(t.TempDir(), "ec-other")
	tassert.CheckFatal(t, err)
	for _, err := range fs.CreateBucket(bck.Bucket(), false) {
		tassert.CheckFatal(t, err)
	}
	const payload = "abc"
	for _, oldSender := range []bool{false, true} {
		for _, replica := range []bool{false, true} {
			t.Run(fmt.Sprintf("sender-basename=%t/replica=%t", oldSender, replica), func(t *testing.T) {
				name := t.Name() + "/" + strings.Repeat("n", 280)
				sender := &fs.Mountpath{Path: "/old-primary/mp"}
				key := fs.ShortenFntl(sender.MakePathFQN(bck.Bucket(), fs.ObjCT, name))
				wire, base := name, fs.ShortenFntl(name)
				if oldSender {
					// exercise HRW(sender basename) on a different mountpath
					logical := hrwLOM(t, bck, name)
					defer core.FreeLOM(logical)
					for i := range 100 {
						sender.Path = fmt.Sprintf("/old-primary/mp%d", i)
						key = fs.ShortenFntl(sender.MakePathFQN(bck.Bucket(), fs.ObjCT, name))
						mi, _, err := fs.Hrw(bck.MakeUname(key))
						tassert.CheckFatal(t, err)
						if mi != logical.Mountpath() {
							wire, base = key, key
							break
						}
					}
					tassert.Fatalf(t, wire == key, "failed to place the old peer on a different mountpath")
				}
				lom := hrwLOM(t, bck, wire)
				defer core.FreeLOM(lom)
				mi := lom.Mountpath()
				md := &Metadata{MDVersion: MDVersionLast, Generation: 42, Size: int64(len(payload)), Data: 1, Parity: 1, FullReplica: "old-primary", IsCopy: replica}
				if replica {
					lom.Lock(true)
					fh, err := lom.Create()
					tassert.CheckFatal(t, err)
					_, err = fh.Write([]byte(payload))
					tassert.CheckFatal(t, err)
					tassert.CheckFatal(t, fh.Close())
					lom.SetSize(md.Size)
					lom.SetAtimeUnix(time.Now().UnixNano())
					tassert.CheckFatal(t, lom.PersistMain(false))
					lom.UncacheDel()
					lom.Unlock(true)
				} else {
					md.SliceID = 1
					tassert.CheckFatal(t, os.WriteFile(mi.MakePathFQN(bck.Bucket(), fs.ECSliceCT, base), []byte(payload), cos.PermRWR))
				}
				md.Daemons = cos.MapStrUint16{md.FullReplica: 0, core.T.SID(): uint16(md.SliceID)}
				tassert.CheckFatal(t, os.WriteFile(mi.MakePathFQN(bck.Bucket(), fs.ECMetaCT, base), md.NewPack(), cos.PermRWR))
				_, err := ObjectMetadata(bck, name)
				tassert.Fatalf(t, cos.IsNotExist(err), "unexpected canonical sidecar: %v", err)
				_, err = LegacyMetadata(bck, name, key, md.Generation+1, md.FullReplica)
				tassert.Fatalf(t, cos.IsNotExist(err), "accepted another generation: %v", err)
				_, err = LegacyMetadata(bck, name, key, md.Generation, "another-owner")
				tassert.Fatalf(t, cos.IsNotExist(err), "accepted another owner: %v", err)
				_, err = LegacyMetadata(bck, name, key, 0, md.FullReplica)
				tassert.Fatalf(t, cos.IsNotExist(err), "accepted an unverified generation: %v", err)
				wrong := *md
				wrong.Daemons = cos.MapStrUint16{md.FullReplica: 0}
				old, err := findLegacyCT(bck, name, key, md.Generation, md.FullReplica)
				tassert.CheckFatal(t, err)
				var attrs cmn.ObjAttrs
				_, err = old.open(&attrs, &wrong, !replica)
				tassert.Fatalf(t, errors.Is(err, ErrorCTChanged), "accepted an unlisted peer: %v", err)
				old, err = findLegacyCT(bck, name, key, md.Generation, md.FullReplica)
				tassert.CheckFatal(t, err)
				reader, err := old.open(&attrs, md, !replica)
				tassert.CheckFatal(t, err)
				data, err := io.ReadAll(reader)
				tassert.CheckFatal(t, reader.Close())
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, string(data) == payload, "read %q", data)
			})
		}
	}
}

func TestECTransmissionRlock(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("send")
	tassert.CheckFatal(t, lom.InitBck(bck))
	defer core.FreeLOM(lom)
	lom.SetSize(3)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1}
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("abc")}
	tassert.CheckFatal(t, WriteReplicaAndMeta(lom, args))
	var attrs cmn.ObjAttrs
	reader, err := newReplicaResponse(&attrs, hrwLOM(t, bck, lom.ObjName), md)
	tassert.CheckFatal(t, err)
	second, err := reader.Open()
	tassert.CheckFatal(t, err)
	third, err := reader.Open()
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, reader.Close())
	tassert.CheckFatal(t, third.Close())
	if lom.TryLock(true) {
		lom.Unlock(true)
		t.Fatal("rlock released before the last destination completed")
	}
	b, err := io.ReadAll(second)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, string(b) == "abc", "remaining destination read %q", b)
	tassert.CheckFatal(t, second.Close())
	locked := lom.TryLock(true)
	tassert.Errorf(t, locked, "rlock leaked after all destinations completed")
	if locked {
		lom.Unlock(true)
	}
	md.Generation++
	_, err = newReplicaResponse(&attrs, hrwLOM(t, bck, lom.ObjName), md)
	tassert.Errorf(t, err != nil, "served a replica from another EC generation")
	locked = lom.TryLock(true)
	tassert.Errorf(t, locked, "rejected response leaked its rlock")
	if locked {
		lom.Unlock(true)
	}
}

func TestECCleanupGeneration(t *testing.T) {
	bck := initECFiles(t)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 2, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	hdr := &transport.ObjHdr{Bck: *bck.Bucket(), ObjName: "cleanup", ObjAttrs: cmn.ObjAttrs{Size: 3}}
	args := &WriteArgs{MD: md.NewPack(), Generation: 2, Reader: strings.NewReader("new")}
	tassert.CheckFatal(t, WriteSliceAndMeta(hdr, args))
	ct, err := core.NewCTFromBO(bck, hdr.ObjName, fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	r := &XactRespond{}
	stale := *md
	stale.Generation--
	tassert.CheckFatal(t, r.removeObjAndMeta(bck, hdr.ObjName, &stale, bck.Props.BID))
	b, err := os.ReadFile(ct.FQN())
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, string(b) == "new", "stale cleanup removed newer data")
	tassert.CheckFatal(t, r.removeObjAndMeta(bck, hdr.ObjName, md, bck.Props.BID))
	_, err = os.Stat(ct.FQN())
	tassert.Errorf(t, cos.IsNotExist(err), "matching cleanup did not remove the slice")
}

func TestECCTSnapshot(t *testing.T) {
	bck := initECFiles(t)
	lom := core.AllocLOM("pooled")
	tassert.CheckFatal(t, lom.InitBck(bck))
	lif := lom.LIF()
	lom.Lock(false)
	ct := core.NewCTFromLOM(lom, fs.ECMetaCT)
	core.FreeLOM(lom)
	tassert.Errorf(t, ct.Cname() == bck.Cname("pooled"), "CT retained the pooled LOM's bucket")
	locked := ct.TryLock(true)
	if locked {
		ct.Unlock(true)
	}
	tassert.Errorf(t, !locked, "CT lost the LOM's lock identity")
	lif.Unlock(false)
	locked = ct.TryLock(true)
	tassert.Errorf(t, locked, "CT lock remained busy after the LOM unlocked")
	if locked {
		ct.Unlock(true)
	}
}

type ecFinalizeBowner struct {
	before, after *meta.BMD
	finalized     string
	switched      bool
}

func (o *ecFinalizeBowner) Get() *meta.BMD {
	if !o.switched {
		_, err := os.Stat(o.finalized)
		o.switched = err == nil
	}
	if o.switched {
		return o.after
	}
	return o.before
}

func TestECCommitBucketRecreated(t *testing.T) {
	bck := initECFiles(t)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	ct, err := core.NewCTFromBO(bck, "recreated", fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("old"), BID: bck.Props.BID}
	c := newWriteCtx(ct, nil, args)
	tassert.CheckFatal(t, c.stage(args, 3))

	before := core.T.Bowner().Get()
	afterBck := meta.NewBck(bck.Name, apc.AIS, cmn.NsGlobal, &cmn.Bprops{})
	after := mock.NewBaseBownerMock(afterBck)
	afterBck.Props.BID = bck.Props.BID + 1
	owner := &ecFinalizeBowner{before: before, after: after.Get(), finalized: ct.FQN()}
	// model recreation after finalizing data, without relying on scheduler timing
	core.T.(*mock.TargetMock).BO = owner
	tassert.Errorf(t, c.submit() != nil, "accepted data for a recreated bucket")
	tassert.Errorf(t, owner.switched, "bucket did not change while finalizing")
	for _, fqn := range []string{ct.FQN(), c.meta.FQN(), c.work, c.metaWork} {
		_, err := os.Stat(fqn)
		tassert.Errorf(t, cos.IsNotExist(err), "old bucket file survived: %s (%v)", fqn, err)
	}
}

//
// manager ------------------------------------------------------------------
//

func TestECStreamAfterBucketDeletion(t *testing.T) {
	previousTarget := core.T
	t.Cleanup(func() { core.T = previousTarget })
	collector := transport.Init(mock.NewStatsTracker(), nil, nil, false)
	done := make(chan struct{})
	go func() { collector.Run(); close(done) }()
	t.Cleanup(func() { collector.Stop(nil); <-done })
	srv := httptest.NewServer(http.HandlerFunc(transport.RxAnyStream))
	t.Cleanup(srv.Close)

	mgr := &Manager{}
	for _, tc := range []struct {
		name    string
		recv    transport.RecvObj
		opcode  int
		payload string
	}{
		{ReqStreamName, mgr.recvRequest, reqDel, ""},
		{RespStreamName, mgr.recvResponse, reqPut, "slice payload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deleted := meta.NewBck("deleted", apc.AIS, cmn.NsGlobal, &cmn.Bprops{EC: cmn.ECConf{Enabled: true}})
			live := meta.NewBck("live", apc.AIS, cmn.NsGlobal, &cmn.Bprops{EC: cmn.ECConf{Enabled: true}})
			bmd := mock.NewBaseBownerMock(deleted, live)
			mock.NewTarget(bmd)
			received := make(chan string, 1)
			err := transport.Handle(tc.name, func(hdr *transport.ObjHdr, r io.Reader, err error) error {
				if hdr.Bck.Name == deleted.Name {
					// The first message has arrived, but its bucket is deleted before EC handles it.
					tassert.Errorf(t, bmd.Del(deleted), "bucket was already missing")
					return tc.recv(hdr, r, err)
				}
				// Check the next bucket's message without starting an EC job.
				defer transport.DrainAndFreeReader(r)
				if err != nil {
					return err
				}
				tassert.CheckError(t, meta.CloneBck(&hdr.Bck).Init(bmd))
				payload, err := io.ReadAll(r)
				received <- string(payload)
				return err
			})
			tassert.CheckFatal(t, err)
			t.Cleanup(func() { tassert.CheckError(t, transport.Unhandle(tc.name)) })
			stream := transport.NewObjStream(transport.NewIntraDataClient(), srv.URL+transport.ObjURLPath(tc.name), "peer", &transport.Extra{Config: cmn.GCO.Get()})
			t.Cleanup(stream.Stop)
			for _, bck := range []*meta.Bck{deleted, live} {
				tassert.CheckFatal(t, stream.Send(&transport.Obj{
					Hdr: transport.ObjHdr{
						Bck: *bck.Bucket(), ObjName: "object", Opcode: tc.opcode,
						Opaque: newIntraReq(tc.opcode, nil, bck).NewPack(nil), ObjAttrs: cmn.ObjAttrs{Size: int64(len(tc.payload))},
					},
					Reader: io.NopCloser(strings.NewReader(tc.payload)),
				}))
			}
			stream.Fin()
			tassert.Fatalf(t, len(received) == 1, "live bucket message was not received")
			payload := <-received
			tassert.Errorf(t, payload == tc.payload, "received %q, want %q", payload, tc.payload)
		})
	}
}

//
// getjogger ----------------------------------------------------------------
//

// restore: discard (treat as missing) a downloaded slice that would silently corrupt reconstruction
func TestRestoreCheckSlice(t *testing.T) {
	const size = 1000
	ctx := &restoreCtx{
		lom:      &core.LOM{ObjName: "obj"},
		meta:     &Metadata{ObjVersion: "2", Generation: 2},
		idToNode: map[int]string{1: "tgt1"},
	}
	for _, tc := range []struct {
		name string
		sl   *slice
		ok   bool
	}{
		{"valid", &slice{n: size, version: "2"}, true},
		{"unversioned", &slice{n: size}, true},
		{"short", &slice{n: size - 1, version: "2"}, false},
		{"overrun", &slice{n: size + 1, version: "2"}, false},
		{"other version", &slice{n: size, version: "1"}, false},
		{"receive error", &slice{n: size, version: "2", rxErr: io.ErrUnexpectedEOF}, false},
		{"same generation", &slice{n: size, version: "2", generation: 2}, true},
		{"other generation", &slice{n: size, version: "2", generation: 1}, false},
	} {
		err := ctx.checkSlice(tc.sl, 1, size)
		if (err == nil) != tc.ok {
			t.Errorf("%s: err=%v, want ok=%t", tc.name, err, tc.ok)
		}
		if err != nil && !strings.Contains(err.Error(), "slice 1 from "+meta.Tname("tgt1")) {
			t.Errorf("%s: missing slice/target in %q", tc.name, err)
		}
	}
	if err := ctx.checkSlice(&slice{n: size, rxErr: io.ErrUnexpectedEOF}, 1, size); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("expected wrapped io.ErrUnexpectedEOF, got %v", err)
	}
	ctx.meta.ObjVersion = ""
	if err := ctx.checkSlice(&slice{n: size, version: "1"}, 1, size); err != nil {
		t.Errorf("unversioned metadata: %v", err)
	}
}

// receive: record the error (e.g., object truncated by the sender) for the waiting restore
func TestWriterReceiveError(t *testing.T) {
	prev := g.pmm
	g.pmm = memsys.PageMM()
	t.Cleanup(func() { g.pmm = prev })

	sl := &slice{writer: &bytes.Buffer{}, twg: cos.NewTimeoutGroup()}
	sl.twg.Add(1)
	reader := io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(io.ErrUnexpectedEOF))
	err := _writerReceive(sl, true, cmn.ObjAttrs{}, reader)
	tassert.Fatalf(t, errors.Is(err, io.ErrUnexpectedEOF), "expected io.ErrUnexpectedEOF, got %v", err)
	tassert.Errorf(t, errors.Is(sl.rxErr, io.ErrUnexpectedEOF), "receive error not recorded: %v", sl.rxErr)
	tassert.Errorf(t, !sl.twg.WaitTimeout(time.Second), "waiter not released")
}

//
// putjogger ----------------------------------------------------------------
//

type errorWriter struct{ err error }

func (w errorWriter) Write([]byte) (int, error) { return 0, w.err }

func TestFinalizeSlicesChecksumsPaddedData(t *testing.T) {
	for _, cksumType := range []string{cos.ChecksumCesXxh, cos.ChecksumSHA256} {
		t.Run(cksumType, func(t *testing.T) {
			ctx := newInitializedTestCtx([]byte("abcde"), 2, 1)
			writers, parity := newParityTestWriters(ctx)

			if err := finalizeSlices(ctx, writers, cksumType); err != nil {
				t.Fatal(err)
			}

			assertSliceChecksum(t, ctx.slices[0].cksum, []byte("abc"), cksumType)
			assertSliceChecksum(t, ctx.slices[1].cksum, []byte{'d', 'e', 0}, cksumType)
			assertSliceChecksum(t, ctx.slices[2].cksum, parity[0].Bytes(), cksumType)
		})
	}
}

func TestFinalizeSlicesChecksumsUnpaddedData(t *testing.T) {
	const cksumType = cos.ChecksumCesXxh

	ctx := newInitializedTestCtx([]byte("abcdef"), 2, 1)
	writers, parity := newParityTestWriters(ctx)

	if err := finalizeSlices(ctx, writers, cksumType); err != nil {
		t.Fatal(err)
	}

	assertSliceChecksum(t, ctx.slices[0].cksum, []byte("abc"), cksumType)
	assertSliceChecksum(t, ctx.slices[1].cksum, []byte("def"), cksumType)
	assertSliceChecksum(t, ctx.slices[2].cksum, parity[0].Bytes(), cksumType)
}

func TestFinalizeSlicesChecksumsMultipleParity(t *testing.T) {
	const cksumType = cos.ChecksumCesXxh

	ctx := newInitializedTestCtx([]byte("abcdef"), 2, 2)
	writers, parity := newParityTestWriters(ctx)

	if err := finalizeSlices(ctx, writers, cksumType); err != nil {
		t.Fatal(err)
	}

	assertSliceChecksum(t, ctx.slices[2].cksum, parity[0].Bytes(), cksumType)
	assertSliceChecksum(t, ctx.slices[3].cksum, parity[1].Bytes(), cksumType)
}

func TestInitializeSlices(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want [][]byte
	}{
		{name: "padded", data: []byte("abcde"), want: [][]byte{[]byte("abc"), {'d', 'e', 0}}},
		{name: "unpadded", data: []byte("abcdef"), want: [][]byte{[]byte("abc"), []byte("def")}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := newInitializedTestCtx(test.data, len(test.want), 1)
			for i, want := range test.want {
				got, err := io.ReadAll(ctx.slices[i].reader)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("slice %d: got %v, expected %v", i, got, want)
				}
			}
		})
	}
}

func TestFinalizeSlicesNoPartialChecksums(t *testing.T) {
	const cksumType = cos.ChecksumCesXxh

	ctx := &encodeCtx{
		dataSlices:   2,
		paritySlices: 1,
		slices:       make([]*slice, 3),
	}
	ctx.slices[0] = &slice{reader: cos.NewByteReader([]byte("abcd"))}
	ctx.slices[1] = &slice{reader: cos.NewByteReader([]byte("abc"))}
	writers, _ := newParityTestWriters(ctx)

	if err := finalizeSlices(ctx, writers, cksumType); err == nil {
		t.Fatal("expected unequal data slice lengths to fail encoding")
	}
	for i, sl := range ctx.slices {
		if sl.cksum != nil {
			t.Fatalf("slice %d set a checksum after failed encoding", i)
		}
	}
}

func TestFinalizeSlicesFailsOnParityWriteError(t *testing.T) {
	const cksumType = cos.ChecksumCesXxh

	errInjected := errors.New("injected parity write error")
	tests := []struct {
		name        string
		failIndices []int
	}{
		{name: "first parity writer", failIndices: []int{0}},
		{name: "second parity writer", failIndices: []int{1}},
		{name: "all parity writers", failIndices: []int{0, 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := newInitializedTestCtx([]byte("abcdef"), 2, 2)
			writers, _ := newParityTestWriters(ctx)
			for _, i := range test.failIndices {
				writers[i] = errorWriter{err: errInjected}
			}

			err := finalizeSlices(ctx, writers, cksumType)
			var writeErr reedsolomon.StreamWriteError
			if !errors.As(err, &writeErr) {
				t.Fatalf("expected reedsolomon.StreamWriteError, got %v", err)
			}
			if !slices.Contains(test.failIndices, writeErr.Stream) {
				t.Fatalf("error reported for parity writer %d, expected one of %v", writeErr.Stream, test.failIndices)
			}
			if !errors.Is(writeErr.Err, errInjected) {
				t.Fatalf("expected injected write error, got %v", writeErr.Err)
			}
			for i, sl := range ctx.slices {
				if sl.cksum != nil {
					t.Fatalf("slice %d set a checksum after failed encoding", i)
				}
			}
		})
	}
}

// make sure short reads get rejected (see finalizeSlices() for details)
func TestFinalizeSlicesRejectsShortDataSlices(t *testing.T) {
	tests := []struct {
		name       string
		dataSlices int
		data       [][]byte
	}{
		{name: "single data slice", dataSlices: 1, data: [][]byte{[]byte("abcd")}},
		{name: "uniformly short", dataSlices: 2, data: [][]byte{[]byte("abcd"), []byte("efgh")}},
	}
	for _, cksumType := range []string{cos.ChecksumCesXxh, cos.ChecksumNone} {
		t.Run(cksumType, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					ctx := &encodeCtx{
						dataSlices:   test.dataSlices,
						paritySlices: 1,
						sliceSize:    8, // deliberately larger than what the readers hold
						slices:       make([]*slice, test.dataSlices+1),
					}
					for i, data := range test.data {
						ctx.slices[i] = &slice{reader: cos.NewByteReader(data)}
					}
					writers, _ := newParityTestWriters(ctx)

					err := finalizeSlices(ctx, writers, cksumType)
					if !errors.Is(err, io.ErrUnexpectedEOF) {
						t.Fatalf("expected io.ErrUnexpectedEOF, got %v", err)
					}
					for i, sl := range ctx.slices {
						if sl.cksum != nil {
							t.Fatalf("slice %d set a checksum after a short encode", i)
						}
					}
				})
			}
		})
	}
}

func TestFinalizeSlicesWithoutChecksums(t *testing.T) {
	ctx := newInitializedTestCtx([]byte("abcdef"), 2, 1)
	writers, _ := newParityTestWriters(ctx)

	if err := finalizeSlices(ctx, writers, cos.ChecksumNone); err != nil {
		t.Fatal(err)
	}
	for i, sl := range ctx.slices {
		if sl.cksum != nil {
			t.Fatalf("slice %d unexpectedly has a checksum", i)
		}
	}
}

func newInitializedTestCtx(data []byte, dataSlices, paritySlices int) *encodeCtx {
	ctx := &encodeCtx{
		// this LomHandle carries no LOM - only enough for reading and slicing (and unit testing)
		lh: &core.LomHandle{
			LomReader: cos.NewByteReader(data),
		},
		dataSlices:   dataSlices,
		paritySlices: paritySlices,
	}
	initializeSlices(ctx, int64(len(data)))
	return ctx
}

func newParityTestWriters(ctx *encodeCtx) ([]io.Writer, []*bytes.Buffer) {
	writers := make([]io.Writer, ctx.paritySlices)
	parity := make([]*bytes.Buffer, ctx.paritySlices)
	for i := range ctx.paritySlices {
		parity[i] = &bytes.Buffer{}
		ctx.slices[i+ctx.dataSlices] = &slice{}
		writers[i] = parity[i]
	}
	return writers, parity
}

func assertSliceChecksum(t *testing.T, actual *cos.Cksum, data []byte, cksumType string) {
	t.Helper()
	expected, err := cos.ChecksumBytes(data, cksumType)
	if err != nil {
		t.Fatal(err)
	}
	if !actual.Equal(expected) {
		t.Fatalf("checksum mismatch: got %s, expected %s", actual, expected)
	}
}

// best-effort receive: never wait on the object lock
func TestECNoWait(t *testing.T) {
	bck := initECFiles(t)
	md := &Metadata{MDVersion: MDVersionLast, Generation: 1, Size: 3, Data: 1, Parity: 1, SliceID: 1}
	hdr := &transport.ObjHdr{Bck: *bck.Bucket(), ObjName: "no-wait", ObjAttrs: cmn.ObjAttrs{Size: 3}}
	ct, err := core.NewCTFromBO(bck, hdr.ObjName, fs.ECSliceCT)
	tassert.CheckFatal(t, err)

	ct.Lock(false)
	args := &WriteArgs{MD: md.NewPack(), Generation: 1, Reader: strings.NewReader("abc"), NoWait: true}
	err = WriteSliceAndMeta(hdr, args)
	ct.Unlock(false)
	tassert.Fatalf(t, cmn.IsErrBusy(err), "expected busy, got %v", err)
	_, err = os.Stat(ct.FQN())
	tassert.Errorf(t, cos.IsNotExist(err), "busy receive finalized: %v", err)
}

// slice conflict: displace and restore the local slice only if it is still the one examined
func TestECDisplaceSlice(t *testing.T) {
	bck := initECFiles(t)
	ct, err := core.NewCTFromBO(bck, "displace", fs.ECSliceCT)
	tassert.CheckFatal(t, err)
	ctMeta := ct.Clone(fs.ECMetaCT)
	setMeta := func(gen int64) {
		md := &Metadata{MDVersion: MDVersionLast, Generation: gen, Size: 3, Data: 1, Parity: 1, SliceID: 1}
		tassert.CheckFatal(t, ctMeta.Write(bytes.NewReader(md.NewPack()), -1, ""))
	}
	setSlice := func() { tassert.CheckFatal(t, ct.Write(strings.NewReader("abc"), 3, "")) }
	exists := func(fqn string) bool { _, err := os.Stat(fqn); return err == nil }
	workFQN := ct.GenFQN(fs.WorkCT, "reb-slice-conflict")
	c := newWriteCtx(ct, nil, &WriteArgs{Displace: &Metadata{Generation: 7, SliceID: 1}, DisplaceFQN: workFQN})

	// unchanged: displaced, then restored
	setSlice()
	setMeta(7)
	tassert.CheckFatal(t, c.displaceSlice())
	tassert.Fatalf(t, exists(workFQN) && !exists(ct.FQN()), "expected displaced slice")
	tassert.CheckFatal(t, c.undoDisplace())
	tassert.Fatalf(t, exists(ct.FQN()) && !exists(workFQN), "expected restored slice")

	// a newer generation committed after detection: do not move it
	setMeta(8)
	err = c.displaceSlice()
	tassert.Fatalf(t, errors.Is(err, ErrorCTChanged) && !exists(workFQN) && exists(ct.FQN()),
		"moved a slice of another generation: %v", err)

	// changed while displaced: do not restore the stale slice under the newer metadata
	setMeta(7)
	tassert.CheckFatal(t, c.displaceSlice())
	setMeta(8)
	tassert.CheckFatal(t, c.undoDisplace())
	tassert.Fatalf(t, !exists(ct.FQN()) && !exists(workFQN), "restored a slice under newer metadata (or kept the workfile)")

	// deleted after detection: skip the receive
	setSlice()
	tassert.CheckFatal(t, os.Remove(ctMeta.FQN()))
	err = c.displaceSlice()
	tassert.Fatalf(t, errors.Is(err, ErrorCTChanged) && !exists(workFQN) && exists(ct.FQN()), "missing metadata: %v", err)

	// slice removed after detection (metafile remains): skip the receive
	setMeta(7)
	tassert.CheckFatal(t, os.Remove(ct.FQN()))
	err = c.displaceSlice()
	tassert.Fatalf(t, errors.Is(err, ErrorCTChanged) && !exists(workFQN), "missing slice: %v", err)
	setSlice()

	// metadata I/O failure while displaced: retain the displaced data
	setMeta(7)
	tassert.CheckFatal(t, c.displaceSlice())
	backup := ctMeta.FQN() + ".saved"
	tassert.CheckFatal(t, os.Rename(ctMeta.FQN(), backup))
	tassert.CheckFatal(t, os.Mkdir(ctMeta.FQN(), 0o755))
	tassert.Errorf(t, c.undoDisplace() != nil, "ignored metadata I/O failure")
	tassert.Fatalf(t, exists(workFQN), "lost displaced data")
	tassert.CheckFatal(t, os.Remove(ctMeta.FQN()))
	tassert.CheckFatal(t, os.Rename(backup, ctMeta.FQN()))
	tassert.CheckFatal(t, c.undoDisplace())
	b, err := os.ReadFile(ct.FQN())
	tassert.Fatalf(t, err == nil && string(b) == "abc", "restore: data=%q err=%v", b, err)
}
