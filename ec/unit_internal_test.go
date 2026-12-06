// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec //nolint:testpackage // internal unit tests

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/transport"

	"github.com/klauspost/reedsolomon"
)

type ecReadFunc func([]byte) (int, error)

func (f ecReadFunc) Read(p []byte) (int, error) { return f(p) }

func initECFiles(t *testing.T) *meta.Bck {
	prevTarget, prevPMM, prevSMM := core.T, g.pmm, g.smm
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
	for _, err := range fs.CreateBucket(bck.Bucket(), false) {
		tassert.CheckFatal(t, err)
	}
	t.Cleanup(func() {
		core.T, g.pmm, g.smm = prevTarget, prevPMM, prevSMM
		config := cmn.GCO.BeginUpdate()
		config.TestFSP = prevTestFSP
		cmn.GCO.CommitUpdate(config)
	})
	return bck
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
				stored, err := LoadMetadata(ct.GenFQN(fs.ECMetaCT))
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
			tassert.CheckFatal(t, stale.submit())
			check("new", 3)

			// a failed receive must leave the published pair untouched
			args = &WriteArgs{MD: md.NewPack(), Generation: 4, Reader: iotest.ErrReader(io.ErrUnexpectedEOF)}
			failed := newWriteCtx(ct, nil, args)
			err := failed.stage(args, 3)
			tassert.Fatalf(t, err != nil, "expected receive failure")
			failed.finish(err)
			check("new", 3)

			// queueing must not wait for an ongoing transmission
			pending := stage(4, "end", 3)
			result := make(chan error, 1)
			pending.onCommit = func(err error) { result <- err }
			parent := &XactPut{}
			j := &putJogger{parent: parent, commitCh: make(chan struct{}, 1)}
			ct.Lock(false)
			tassert.CheckFatal(t, j.queueCommit(pending))
			select {
			case <-result:
				t.Fatal("committed while the source was rlocked")
			default:
			}
			done := make(chan struct{})
			go func() { j.commitPending(); close(done) }()
			ct.Unlock(false)
			select {
			case err := <-result:
				tassert.CheckFatal(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("deferred commit did not finish")
			}
			<-done
			tassert.Errorf(t, parent.Pending() == 0, "pending=%d", parent.Pending())
			check("end", 4)

			// rejected work releases its private files and reports failure once
			pending = stage(5, "bad", 3)
			pending.onCommit = func(err error) { result <- err }
			j.stopping = true
			tassert.Errorf(t, j.queueCommit(pending) != nil, "accepted work after stop")
			tassert.Errorf(t, <-result != nil, "missing failure callback")
			_, err = os.Stat(pending.work)
			tassert.Errorf(t, cos.IsNotExist(err), "private file survived rejection: %v", err)
			check("end", 4)
		})
	}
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
	reader, err := newReplicaResponse(&attrs, bck, lom.ObjName, md)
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
	_, err = newReplicaResponse(&attrs, bck, lom.ObjName, md)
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

type ecPublishBowner struct {
	before, after *meta.BMD
	published     string
	switched      bool
}

func (o *ecPublishBowner) Get() *meta.BMD {
	if !o.switched {
		_, err := os.Stat(o.published)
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
	owner := &ecPublishBowner{before: before, after: after.Get(), published: ct.FQN()}
	// model recreation after publishing data, without relying on scheduler timing
	core.T.(*mock.TargetMock).BO = owner
	tassert.Errorf(t, c.submit() != nil, "accepted data for a recreated bucket")
	tassert.Errorf(t, owner.switched, "bucket did not change during publication")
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

func TestFinalizeSlicesDoesNotPublishPartialChecksums(t *testing.T) {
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
			t.Fatalf("slice %d published a checksum after failed encoding", i)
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
					t.Fatalf("slice %d published a checksum after failed encoding", i)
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
							t.Fatalf("slice %d published a checksum after a short encode", i)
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
