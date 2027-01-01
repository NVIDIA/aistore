// Package xs is a collection of eXtended actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

//
// archive ---------------------------------------------------------------
//

type archiveFinalizeFailTarget struct {
	core.Target
	size int64
}

func (tt *archiveFinalizeFailTarget) FinalizeObj(lom *core.LOM, _ string, _ core.Xact, _ cmn.OWT, _ bool) (int, error) {
	tt.size = lom.Lsize()
	return http.StatusInternalServerError, syscall.EIO
}

func TestArchiveAppendFinalizeFailure(t *testing.T) {
	fs.NewTestMFS(mock.NewIOS())
	mpath := t.TempDir()
	mi, err := fs.AddTestMpath(mpath, "daeID")
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { fs.Remove(mpath) })
	bck := meta.NewBck("archive-rollback", apc.AIS, cmn.NsGlobal, &cmn.Bprops{})
	tt := &archiveFinalizeFailTarget{Target: &mock.TargetMock{BO: mock.NewBaseBownerMock(bck)}}
	prev := core.T
	core.Tinit(tt, nil, false /*run HK*/)
	t.Cleanup(func() { core.T = prev })
	tassert.CheckFatal(t, mi.CreateMissingBckDirs(bck.Bucket()))

	lom := core.AllocLOM("shard.tar")
	tassert.CheckFatal(t, lom.InitBck(bck))
	mainFQN := lom.FQN
	var orig bytes.Buffer
	tw := tar.NewWriter(&orig)
	data := []byte("original entry")
	tassert.CheckFatal(t, tw.WriteHeader(&tar.Header{Name: "original", Mode: 0o644, Size: int64(len(data))}))
	_, err = tw.Write(data)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, tw.Close())
	tassert.CheckFatal(t, os.WriteFile(mainFQN, orig.Bytes(), cos.PermRWR))
	lom.SetSize(int64(orig.Len()))
	lom.SetAtimeUnix(time.Now().UnixNano())
	tassert.CheckFatal(t, lom.Persist())

	r := &XactArch{}
	r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActArchive, bck)
	wi := &archwi{
		r: r, archlom: lom, fqn: lom.GenFQN(fs.WorkCT, fs.WorkfileCreateArch),
		msg: &cmn.ArchiveBckMsg{ArchiveMsg: apc.ArchiveMsg{Mime: archive.ExtTar, AppendIfExists: true}},
	}
	wi.cksum.Init(cos.ChecksumNone)
	tassert.CheckFatal(t, wi.initWriter())
	appended := bytes.Repeat([]byte{1}, 4*cos.KiB)
	tassert.CheckFatal(t, wi.writer.Write("appended", &cmn.ObjAttrs{Size: int64(len(appended))}, bytes.NewReader(appended)))
	wi.cnt.Inc()

	ecode, err := r.finalize(wi)
	tassert.Fatalf(t, ecode == http.StatusInternalServerError && err == syscall.EIO, "expected failed finalization, got %d, %v", ecode, err)
	tassert.Fatalf(t, tt.size > int64(orig.Len()), "expected an enlarged archive at finalization, got %d", tt.size)
	got, err := os.ReadFile(mainFQN)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, bytes.Equal(got, orig.Bytes()), "expected original TAR (%d bytes), got %d bytes", orig.Len(), len(got))
}

//
// blob-download ----------------------------------------------------------------------
//

func TestBlobDlChunkReadTimeout(t *testing.T) {
	tests := []struct {
		name                   string
		requested, limit, want time.Duration
	}{
		{"default", 0, 5 * time.Minute, 5 * time.Minute},
		{"explicit", 30 * time.Second, 5 * time.Minute, 30 * time.Second},
		{"explicit-capped", 10 * time.Minute, 5 * time.Minute, 5 * time.Minute},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			config := &cmn.Config{}
			config.Timeout.SendFile = cos.Duration(tc.limit)
			r := XactBlobDl{
				args:   &core.BlobParams{Msg: &apc.BlobMsg{ChunkReadTimeout: cos.Duration(tc.requested)}},
				config: config,
			}
			r.setChunkReadTimeout()
			tassert.Fatalf(t, r.timeout == tc.want, "expected %v, got %v", tc.want, r.timeout)
		})
	}
}

// NOTE: unit tests do not LoadConfig, so cmn.Rom.testingEnv is left false - which is
// what keeps the `load.High && streaming` rejection reachable here (and only here).
func TestBlobDlMemErr(t *testing.T) {
	tassert.Fatalf(t, !cmn.Rom.TestingEnv(), "expecting unset cmn.Rom: this test covers the non-testing-env branch")

	const (
		sglCost = 4 * cos.MiB
		bufCost = 32 * cos.KiB
	)
	tests := []struct {
		name      string
		memLoad   load.Load
		streaming bool
		wantErr   bool
	}{
		{"critical-streaming", load.Critical, true, true},
		{"critical-background", load.Critical, false, true},
		{"high-streaming", load.High, true, true},
		{"high-background", load.High, false, false},
		{"moderate-streaming", load.Moderate, true, false},
		{"low-streaming", load.Low, true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := XactBlobDl{cname: "blob-dl[" + tc.name + "]"}
			err := r.memErr(tc.memLoad, tc.streaming, sglCost, bufCost)
			tassert.Fatalf(t, (err != nil) == tc.wantErr, "expected err=%t, got %v", tc.wantErr, err)
			if err != nil {
				tassert.Fatalf(t, IsErrBlobDlAdmission(err), "expected admission error, got %v", err)
			}
		})
	}
}

//
// NBI ----------------------------------------------------------------------
//

func TestNBICachedChunkRewind(t *testing.T) {
	fs.NewTestMFS(mock.NewIOS())
	mpath := filepath.Join(t.TempDir(), "mpath")
	tassert.CheckFatal(t, cos.CreateDir(mpath))
	mi, err := fs.AddTestMpath(mpath, "daeID")
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { fs.Remove(mpath) })
	bck := meta.NewBck("nbi-cache", apc.AIS, cmn.NsGlobal, &cmn.Bprops{})
	mock.NewTarget(mock.NewBaseBownerMock(bck))
	tassert.CheckFatal(t, mi.CreateMissingBckDirs(bck.Bucket()))
	lom := &core.LOM{ObjName: "inventory"}
	tassert.CheckFatal(t, lom.InitBck(bck))
	ufest, err := core.NewUfest("", lom, false /*must-exist*/)
	tassert.CheckFatal(t, err)
	w := &XactNBI{lom: lom, ufest: ufest, buf: make([]byte, cmn.MsgpLsoBufSize), cksum: cos.NewCksumHash(cos.ChecksumCRC32C)}
	chunks := []cmn.LsoEntries{
		{{Name: "a"}, {Name: "b"}, {Name: "c"}, {Name: "d"}, {Name: "e"}, {Name: "f"}},
		{{Name: "g"}, {Name: "h"}, {Name: "i"}},
		{{Name: "j"}, {Name: "k"}, {Name: "l"}, {Name: "m"}, {Name: "n"}, {Name: "o"}},
	}
	for i, entries := range chunks {
		tassert.CheckFatal(t, w.writeChunk(i+1, entries))
	}
	fh, err := cos.CreateFile(lom.FQN)
	tassert.CheckFatal(t, err)
	cos.Close(fh)
	const started = 1
	tassert.CheckFatal(t, fs.SetNBI(lom.FQN, &apc.NBIMeta{Started: started}, make([]byte, 256)))
	newCtxS3 := func(s3 bool) *nbiCtx {
		t.Helper()
		nbi := &nbiCtx{lom: lom, started: started, bck: bck, ufest: ufest, s3: s3,
			buf: make([]byte, cmn.MsgpLsoBufSize), cksum: cos.NewCksumHash(cos.ChecksumCRC32C)}
		tassert.CheckFatal(t, nbi.readChunk(1, ""))
		return nbi
	}
	newCtx := func() *nbiCtx { return newCtxS3(false) }
	checkNames := func(entries, expected cmn.LsoEntries) {
		t.Helper()
		tassert.Fatalf(t, len(entries) == len(expected), "expected %d entries, got %d", len(expected), len(entries))
		for i, e := range entries {
			tassert.Fatalf(t, e.Name == expected[i].Name, "[%d]: expected %q, got %q", i, expected[i].Name, e.Name)
		}
	}

	// short chunk must not overwrite objects referenced by the cache
	nbi := newCtx()
	nbi.cacheIt()
	tassert.CheckFatal(t, nbi.readChunk(2, ""))
	checkNames(nbi.cache.entries, chunks[0])

	// restore the cached chunk, then traverse it and subsequent chunks
	tassert.CheckFatal(t, nbi.seekAfter("b"))
	checkNames(nbi.entries, chunks[0])
	msg := &apc.LsoMsg{ContinuationToken: "b", PageSize: 1}
	lst := &cmn.LsoRes{}
	tassert.CheckFatal(t, nbi.nextPage(msg, lst, 0))
	expected := append(cmn.LsoEntries(nil), chunks[0][2:]...)
	expected = append(expected, chunks[1]...)
	expected = append(expected, chunks[2][:3]...)
	checkNames(lst.Entries, expected)
	tassert.Fatalf(t, lst.ContinuationToken == "l", "expected token l, got %q", lst.ContinuationToken)
	checkNames(nbi.cache.entries, chunks[1])

	// proxy-selected marker can rewind into the shorter cached chunk again
	msg.ContinuationToken = "h"
	tassert.CheckFatal(t, nbi.nextPage(msg, lst, 0))
	expected = append(cmn.LsoEntries(nil), chunks[1][2:]...)
	expected = append(expected, chunks[2]...)
	checkNames(lst.Entries, expected)
	tassert.Fatalf(t, lst.ContinuationToken == "", "expected exhausted inventory, got token %q", lst.ContinuationToken)

	// marker equal to an earlier page token must not match a stale iterator position
	msg.ContinuationToken = "l"
	tassert.CheckFatal(t, nbi.nextPage(msg, lst, 0))
	checkNames(lst.Entries, chunks[2][3:])

	// rewind after a header skip past the end must not use stale entries
	nbi = newCtx()
	tassert.CheckFatal(t, nbi.nextPage(&apc.LsoMsg{StartAfter: "o"}, lst, 0))
	checkNames(lst.Entries, nil)
	tassert.CheckFatal(t, nbi.nextPage(&apc.LsoMsg{ContinuationToken: "h"}, lst, 0))
	expected = append(cmn.LsoEntries(nil), chunks[1][2:]...)
	expected = append(expected, chunks[2]...)
	checkNames(lst.Entries, expected)

	// retry the same seek after: a) open error and b) partial decode
	nbi = newCtx()
	lastChunk, err := ufest.GetChunk(3)
	tassert.CheckFatal(t, err)
	path := lastChunk.Path()
	data, err := os.ReadFile(path)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, os.Remove(path))

	msg.ContinuationToken = "l"
	err = nbi.nextPage(msg, lst, 0)
	tassert.Fatalf(t, cos.IsNotExist(err), "expected missing chunk, got %v", err)
	tassert.Fatalf(t, nbi.chunkNum == 2 && nbi.hdr.last == "i" && len(nbi.entries) == 0, "expected only chunk 2 header")

	tassert.CheckFatal(t, os.WriteFile(path, data[:len(data)-1], cos.PermRWR))
	err = nbi.nextPage(msg, lst, 0)
	tassert.Fatalf(t, err != nil, "expected truncated chunk payload")
	tassert.Fatalf(t, nbi.chunkNum == 3 && nbi.hdr.last == "o" && len(nbi.entries) == 0, "expected only chunk 3 header")

	tassert.CheckFatal(t, os.WriteFile(path, data, cos.PermRWR))
	tassert.CheckFatal(t, nbi.nextPage(msg, lst, 0))
	checkNames(lst.Entries, chunks[2][3:])

	// final page exactly filled: names after "e" == minPageSize (effective page size for PageSize=1)
	remaining := len(chunks[0][5:]) + len(chunks[1]) + len(chunks[2])
	tassert.Fatalf(t, remaining == minPageSize, "test setup: %d names remain vs page size %d", remaining, minPageSize)
	msg = &apc.LsoMsg{ContinuationToken: "e", PageSize: 1}
	tassert.CheckFatal(t, nbi.nextPage(msg, lst, 0))
	tassert.Fatalf(t, len(lst.Entries) == minPageSize && lst.ContinuationToken == "", "expected full final page, got %d entries, token %q",
		len(lst.Entries), lst.ContinuationToken)

	// stop at pageBytes, not below minPageSize (S3 counts the filled atime)
	s3atime := ufest.Created().UTC().Format(time.RFC3339)
	esize := (&cmn.LsoEnt{Name: "a"}).MemSize()
	for _, tc := range []struct {
		limit int64
		n     int
		atime string
	}{
		{1, minPageSize, ""},
		{12 * esize, 12, ""},
		{12 * (esize + int64(len(s3atime))), 12, s3atime},
	} {
		nbi = newCtxS3(tc.atime != "")
		msg = &apc.LsoMsg{PageSize: 100}
		tassert.CheckFatal(t, nbi.nextPage(msg, lst, tc.limit))
		tassert.Fatalf(t, len(lst.Entries) == tc.n && lst.ContinuationToken == lst.Entries[tc.n-1].Name && lst.Entries[0].Atime == tc.atime,
			"limit %d: expected %d entries, got %d, token %q, atime %q", tc.limit, tc.n, len(lst.Entries), lst.ContinuationToken, lst.Entries[0].Atime)
	}

	// rewind past an unreadable payload using its intact header
	mid, err := ufest.GetChunk(2)
	tassert.CheckFatal(t, err)
	midData, err := os.ReadFile(mid.Path())
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, os.Truncate(mid.Path(), int64(len(midData)-1)))
	nbi = newCtx()
	tassert.CheckFatal(t, nbi.readChunk(3, ""))
	first := nbi.entries[0]
	for _, token := range []string{"i-", "i"} {
		tassert.CheckFatal(t, nbi.seekAfter(token))
		tassert.Fatalf(t, nbi.chunkNum == 3 && nbi.nidx == 0 && nbi.entries[0] == first,
			"token %q: expected to retain the loaded chunk", token)
	}
	tassert.CheckFatal(t, nbi.seekAfter("0"))
	checkNames(nbi.entries[nbi.nidx:], chunks[0])

	// the gap after chunk 1 selects chunk 2 and must read its payload
	tassert.CheckFatal(t, nbi.readChunk(3, ""))
	err = nbi.seekAfter("f-")
	tassert.Fatalf(t, err != nil, "expected truncated chunk payload")
	tassert.CheckFatal(t, os.WriteFile(mid.Path(), midData, cos.PermRWR))
	tassert.CheckFatal(t, nbi.seekAfter("f-"))
	checkNames(nbi.entries[nbi.nidx:], chunks[1])

	// rewind by header across a replaced inventory
	tassert.CheckFatal(t, nbi.readChunk(3, ""))
	tassert.CheckFatal(t, fs.SetNBI(lom.FQN, &apc.NBIMeta{Started: started + 1}, make([]byte, 256)))
	err = nbi.seekAfter("b")
	tassert.Fatalf(t, errors.Is(err, errNBIReplaced), "expected %v, got %v", errNBIReplaced, err)
}

// TCB peer completion: push (T2T 'done') and pull (status reply)

func TestTCBPeerDone(t *testing.T) {
	const a, b = "peerA", "peerB"
	prev := core.T
	mock.NewTarget(mock.NewBaseBownerMock())
	t.Cleanup(func() { core.T = prev })

	r := &XactTCB{dm: &bundle.DM{}}
	r.Base.InitBase(context.Background(), cos.GenUUID(), apc.ActCopyBck, nil)
	s := &r.sntl
	smap := &meta.Smap{Tmap: meta.NodeMap{a: {DaeID: a}, b: {DaeID: b}}}
	s.init(r, &r.Base, r.dm, cmn.GCO.Get(), smap, 3)
	s.initLast(1)

	reply := func(xctn core.Xact) (core.RunState, xact.StatusFlags) {
		rs, flags, _, err := xact.ParseStatusReply(xact.StatusReply(xctn))
		tassert.CheckFatal(t, err)
		return rs, flags
	}
	done := func(sid string) error { return r.RecvCtrl(xact.NoneWID, sid, xact.OpcodeDone, nil) }

	// reject: unknown or self sid, wrong opcode, wid, or body
	tassert.Fatalf(t, done("unknown") != nil, "expected error (unknown sid)")
	tassert.Fatalf(t, done(core.T.SID()) != nil, "expected error (self)")
	tassert.Fatalf(t, r.RecvCtrl(xact.NoneWID, a, xact.OpcodeStatus, nil) != nil, "expected error (opcode)")
	tassert.Fatalf(t, r.RecvCtrl("wid", a, xact.OpcodeDone, nil) != nil, "expected error (wid)")
	tassert.Fatalf(t, r.RecvCtrl(xact.NoneWID, a, xact.OpcodeDone, []byte("x")) != nil, "expected error (body)")
	tassert.Fatalf(t, len(s.pend.last) == 2, "rejected 'done' changed pending: %v", s.pend.last)

	// duplicate push, followed by a 'running' reply that was in flight: 'a' must stay done
	tassert.CheckFatal(t, done(a))
	tassert.CheckFatal(t, done(a))
	running := &XactTCB{}
	running.Base.InitBase(context.Background(), cos.GenUUID(), apc.ActCopyBck, nil)
	rs, flags := reply(running)
	tassert.Fatalf(t, rs == core.RunStateRunning && flags == 0, "expected running, got %s, %d", rs, flags)
	s.onStatus(a, rs, flags, "")
	s.pending()
	tassert.Fatalf(t, len(s.pend.p) == 1 && s.pend.p[0] == b, "pending: %v", s.pend.p)

	// recover b's missed push while b is still quiescing (done sending)
	quiescing := &XactTCB{}
	quiescing.Base.InitBase(context.Background(), cos.GenUUID(), apc.ActCopyBck, nil)
	quiescing.sntl.txDone.Store(true)
	rs, flags = reply(quiescing)
	tassert.Fatalf(t, rs == core.RunStateRunning && flags.IsSet(xact.StatusDoneSending),
		"expected running and done sending, got %s, %d", rs, flags)
	s.onStatus(b, rs, flags, "")
	tassert.Fatalf(t, s.qcb(0) == core.QuiDone, "still waiting for done")

	s.cleanup()
	tassert.CheckFatal(t, done(b)) // late push after cleanup
}

func TestTCBPeerAbort(t *testing.T) {
	const (
		peer  = "peerA"
		cause = "archive read failed: disk I/O error"
	)
	prev := core.T
	mock.NewTarget(mock.NewBaseBownerMock())
	t.Cleanup(func() { core.T = prev })

	for _, doneSending := range []bool{false, true} {
		t.Run(cos.Ternary(doneSending, "after-done", "before-done"), func(t *testing.T) {
			source := &XactTCB{}
			source.Base.InitBase(context.Background(), cos.GenUUID(), apc.ActCopyBck, nil)
			source.sntl.txDone.Store(doneSending)
			source.Abort(errors.New(cause))

			rs, flags, got, err := xact.ParseStatusReply(xact.StatusReply(source))
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, rs == core.RunStateAborted && flags == 0 && got == cause,
				"expected aborted with original cause, got %s, %d, %q", rs, flags, got)

			r := &XactTCB{dm: &bundle.DM{}}
			r.Base.InitBase(context.Background(), cos.GenUUID(), apc.ActCopyBck, nil)
			s := &r.sntl
			smap := &meta.Smap{Tmap: meta.NodeMap{peer: {DaeID: peer}}}
			s.init(r, &r.Base, r.dm, cmn.GCO.Get(), smap, 2)
			s.onStatus(peer, rs, flags, got)
			err = r.AbortErr()
			tassert.Fatalf(t, err != nil && err.Error() == cause, "lost original cause: %v", err)
			tassert.Fatalf(t, xact.IsErrRecvAbortXact(err) && r.SkipAbortBcast(err), "received abort would be re-broadcast")
			tassert.Fatalf(t, len(s.pend.last) == 1, "aborted peer was marked done")
		})
	}
}

type tcoRecvTarget struct{ core.Target }

func (*tcoRecvTarget) PutObject(_ *core.LOM, params *core.PutParams) error {
	_, err := io.Copy(io.Discard, params.Reader)
	return err
}

func TestTCORecvError(t *testing.T) {
	want := cmn.NewErrSlowSendingPeer(os.ErrDeadlineExceeded, 16*time.Second, cos.MiB)
	t.Run("header", func(t *testing.T) {
		r := &XactTCO{}
		r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActCopyObjects, nil)
		err := r.recv(&transport.ObjHdr{SID: "peer"}, nil, want)
		tassert.Fatalf(t, err == want && r.ErrCnt() == 1, "lost incoming receive error: %v (count %d)", err, r.ErrCnt())
	})

	fs.NewTestMFS(mock.NewIOS())
	mpath := t.TempDir()
	_, err := fs.AddTestMpath(mpath, "daeID")
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { fs.Remove(mpath) })
	bck := meta.NewBck("tco-recv", apc.AIS, cmn.NsGlobal, &cmn.Bprops{})
	prev := core.T
	tm := mock.NewTarget(mock.NewBaseBownerMock(bck))
	core.T = &tcoRecvTarget{Target: tm}
	t.Cleanup(func() { core.T = prev })

	for _, cause := range []error{want, io.ErrUnexpectedEOF, syscall.EIO} {
		t.Run(cause.Error(), func(t *testing.T) {
			r := &XactTCO{}
			r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActCopyObjects, bck)
			lom := core.AllocLOM("obj")
			defer core.FreeLOM(lom)
			hdr := &transport.ObjHdr{Bck: bck.Clone(), ObjAttrs: cmn.ObjAttrs{Size: 1024}}
			hdr.ObjAttrs.Atime = time.Now().UnixNano()
			reader := io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(cause))
			err := r._put(hdr, reader, lom)
			tassert.Fatalf(t, errors.Is(err, cause), "lost original PUT error: %v", err)
			tassert.Fatalf(t, r.ErrCnt() == 1 && r.ctl.rxPut.Load() == 0, "failed receive counted as successful")
		})
	}
}

// accept peer completion after the demand job starts stopping
func TestTCOPeerControl(t *testing.T) {
	const a, b = "peerA", "peerB"
	fs.NewTestMFS(mock.NewIOS())
	prev := core.T
	mock.NewTarget(mock.NewBaseBownerMock())
	t.Cleanup(func() { core.T = prev })
	xreg.Init()
	newXact := func() *XactTCO {
		r := &XactTCO{
			streamingX: streamingX{p: &streamingF{dm: &bundle.DM{}}},
			args:       &xreg.TCOArgs{BckTo: meta.NewBck("dst", apc.AIS, cmn.NsGlobal)},
		}
		r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActCopyObjects, nil)
		smap := &meta.Smap{Tmap: meta.NodeMap{a: {DaeID: a}, b: {DaeID: b}}}
		r.sntl.init(r, &r.Base, r.p.dm, cmn.GCO.Get(), smap, 3)
		r.sntl.initLast(1)
		return r
	}

	t.Run("done", func(t *testing.T) {
		r := newXact()
		done := func(sid string) error { return r.RecvCtrl(xact.NoneWID, sid, xact.OpcodeDone, nil) }
		tassert.Fatalf(t, done("unknown") != nil, "accepted unknown peer")
		tassert.Fatalf(t, done(core.T.SID()) != nil, "accepted self")
		tassert.Fatalf(t, r.RecvCtrl(xact.NoneWID, a, xact.OpcodeStatus, nil) != nil, "accepted wrong opcode")
		tassert.Fatalf(t, r.RecvCtrl("txn", a, xact.OpcodeDone, nil) != nil, "accepted transaction done")
		tassert.Fatalf(t, r.RecvCtrl(xact.NoneWID, a, xact.OpcodeDone, []byte("x")) != nil, "accepted body")
		tassert.Fatalf(t, len(r.sntl.pend.last) == 2, "rejected control changed pending peers")
		tassert.Fatalf(t, r.StatusFlags() == 0, "premature done-sending flag")

		r.SetStopping()
		r.sntl.txDone.Store(true)
		rs, flags, cause, err := xact.ParseStatusReply(xact.StatusReply(r))
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, rs == core.RunStateRunning && flags.IsSet(xact.StatusDoneSending) && cause == "",
			"invalid stopping status: %s, %d, %q", rs, flags, cause)
		tassert.CheckFatal(t, done(a))
		tassert.CheckFatal(t, done(a))
		r.sntl.onStatus(a, core.RunStateRunning, 0, "") // stale reply must not resurrect a
		tassert.Fatalf(t, len(r.sntl.pend.last) == 1, "duplicate done or stale status changed pending peers")

		r.sntl.onStatus(b, rs, flags, cause) // recover a missed push
		tassert.Fatalf(t, r.sntl.qcb(0) == core.QuiDone, "still waiting for peers")
		r.sntl.cleanup()
		tassert.CheckFatal(t, done(b)) // late push after cleanup
		r.Finish()
		tassert.Fatalf(t, !r.Abort(errors.New("late abort")) && !r.IsAborted(), "finished job accepted abort")
		tassert.Fatalf(t, !r.AbortByOwner(errors.New("late owner abort")) && !r.IsAborted(), "finished job accepted owner abort")
	})

	t.Run("abort", func(t *testing.T) {
		const cause = "peer failed to drain outbound data"
		source, r := newXact(), newXact()
		source.sntl.txDone.Store(true)
		source.Abort(errors.New(cause))
		rs, flags, got, err := xact.ParseStatusReply(xact.StatusReply(source))
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, rs == core.RunStateAborted && flags == 0 && got == cause,
			"invalid aborted status: %s, %d, %q", rs, flags, got)
		r.sntl.onStatus(a, rs, flags, got)
		err = r.AbortErr()
		tassert.Fatalf(t, err != nil && err.Error() == cause, "lost original cause: %v", err)
		tassert.Fatalf(t, xact.IsErrRecvAbortXact(err) && r.SkipAbortBcast(err), "received abort would be re-broadcast")
		tassert.Fatalf(t, len(r.sntl.pend.last) == 2, "aborted peer was marked done")
	})

	t.Run("abort-owner", func(t *testing.T) {
		const cause = "peer failed to drain outbound data"

		// pull: a peer reports aborted while this job is stopping
		r := newXact()
		r.SetStopping()
		tassert.Fatalf(t, !r.Abort(errors.New("outside abort")) && !r.IsAborted(), "accepted outside abort while stopping")
		r.sntl.onStatus(a, core.RunStateAborted, 0, cause)
		err := r.AbortErr()
		tassert.Fatalf(t, err != nil && err.Error() == cause && xact.IsErrRecvAbortXact(err), "lost peer abort while stopping: %v", err)
		rs, _, got, err := xact.ParseStatusReply(xact.StatusReply(r))
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, rs == core.RunStateAborted && got == cause, "invalid status after abort: %s, %q", rs, got)
		tassert.Fatalf(t, r.EndTime().IsZero(), "owner abort finished before teardown")
		r.Finish()

		// owner: sentinel timeout and failed close while stopping
		r = newXact()
		r.SetStopping()
		tassert.Fatalf(t, r.sntl._qabort(errors.New(cause)) == core.QuiAborted && r.IsAborted(), "lost sentinel abort while stopping")
		tassert.Fatalf(t, !r.AbortByOwner(errors.New("second abort")), "accepted second abort")
		err = r.AbortErr()
		tassert.Fatalf(t, err != nil && err.Error() == cause && !xact.IsErrRecvAbortXact(err), "invalid abort cause: %v", err)
	})

	t.Run("txn-pages", func(t *testing.T) {
		// list-then-copy: one txn, pages 2+ via continueTCO w/out BeginMsg (ref050724)
		txn := cos.GenUUID()
		r := newXact()
		r.workCh = make(chan *cmn.TCOMsg, 4)
		r.pend.m = make(map[string]*tcowi, 1)
		page := func() *cmn.TCOMsg { return &cmn.TCOMsg{TxnUUID: txn} }

		tassert.CheckFatal(t, r.BeginMsg(page()))
		r.ContMsg(page()) // page 1
		r.ContMsg(page()) // page 2, queued while page 1 runs
		r.wiDone(txn)
		tassert.Fatalf(t, r.pend.m[txn] != nil, "removed txn with a queued page")
		r.wiDone(txn)
		tassert.Fatalf(t, len(r.pend.m) == 0, "txn not removed after its last page")

		r.ContMsg(page()) // page 3, after the work item was removed
		tassert.Fatalf(t, r.pend.m[txn] != nil, "lost page of a removed txn")
		r.wiDone(txn)
		tassert.Fatalf(t, len(r.pend.m) == 0, "txn not removed after its last page")
	})

	t.Run("in-band", func(t *testing.T) {
		for _, wid := range []string{"", cos.GenUUID()} {
			r := newXact()
			err := r._recv(&transport.ObjHdr{Opcode: transport.OpcDone, SID: a, Opaque: []byte(wid)}, nil)
			tassert.Fatalf(t, err != nil && strings.Contains(err.Error(), "mixed-version") && r.IsAborted(),
				"accepted in-band done (wid %q): %v", wid, err)
		}
	})
}

// xaction-level T2T 'done'; reject in-band 'done' (older peer)
func TestArchPeerDone(t *testing.T) {
	const a, b = "peerA", "peerB"
	fs.NewTestMFS(mock.NewIOS())
	xreg.Init()
	prev := core.T
	mock.NewTarget(mock.NewBaseBownerMock())
	t.Cleanup(func() { core.T = prev })
	newXact := func() *XactArch {
		r := &XactArch{streamingX: streamingX{p: &streamingF{dm: &bundle.DM{}}}}
		r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActArchive, nil)
		smap := &meta.Smap{Tmap: meta.NodeMap{a: {DaeID: a}, b: {DaeID: b}}}
		r.sntl.init(r, &r.Base, r.p.dm, cmn.GCO.Get(), smap, 3)
		r.sntl.initLast(1)
		return r
	}

	t.Run("done", func(t *testing.T) {
		r := newXact()
		done := func(sid string) error { return r.RecvCtrl(xact.NoneWID, sid, xact.OpcodeDone, nil) }
		tassert.Fatalf(t, done("unknown") != nil, "accepted unknown peer")
		tassert.Fatalf(t, done(core.T.SID()) != nil, "accepted self")
		tassert.Fatalf(t, r.RecvCtrl(xact.NoneWID, a, xact.OpcodeStatus, nil) != nil, "accepted wrong opcode")
		tassert.Fatalf(t, r.RecvCtrl(xact.NoneWID, a, xact.OpcodeDone, []byte("1")) != nil, "accepted body")
		tassert.Fatalf(t, len(r.sntl.pend.last) == 2, "rejected control changed pending peers")
		tassert.Fatalf(t, r.StatusFlags() == 0, "premature done-sending flag")

		r.SetStopping()
		r.sntl.txDone.Store(true)
		rs, flags, cause, err := xact.ParseStatusReply(xact.StatusReply(r))
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, rs == core.RunStateRunning && flags.IsSet(xact.StatusDoneSending) && cause == "",
			"invalid stopping status: %s, %d, %q", rs, flags, cause)
		tassert.CheckFatal(t, done(a))
		tassert.CheckFatal(t, done(a))
		r.sntl.onStatus(a, core.RunStateRunning, 0, "") // stale reply must not resurrect a
		tassert.Fatalf(t, len(r.sntl.pend.last) == 1, "duplicate done or stale status changed pending peers")
		r.sntl.onStatus(b, rs, flags, cause) // recover b's missing push while it is still stopping
		tassert.Fatalf(t, r.sntl.qcb(0) == core.QuiDone, "still waiting for peers")
		r.sntl.cleanup()
		tassert.CheckFatal(t, done(b)) // late push after cleanup
	})

	t.Run("work-item", func(t *testing.T) {
		r := newXact()
		wid := cos.GenUUID()
		wi := &archwi{r: r, tsi: core.T.Snode()}
		wi.peersLeft.Store(2)
		r.pending.m = map[string]*archwi{wid: wi}
		tassert.CheckFatal(t, r.RecvCtrl(wid, a, xact.OpcodeDone, []byte("3")))
		tassert.Fatalf(t, wi.peersLeft.Load() == 1 && wi.nrx.Load() == 3 && len(r.sntl.pend.last) == 2,
			"work-item done changed xaction completion")
		tassert.CheckFatal(t, r.RecvCtrl(xact.NoneWID, b, xact.OpcodeDone, nil))
		tassert.Fatalf(t, wi.peersLeft.Load() == 1 && wi.nrx.Load() == 3 && r.pending.m[wid] == wi,
			"xaction done changed the pending work item")
		tassert.CheckFatal(t, r.RecvCtrl(wid, b, xact.OpcodeDone, []byte("0")))
		tassert.Fatalf(t, wi.peersLeft.Load() == 0 && wi.nrx.Load() == 3 && len(r.sntl.pend.last) == 1,
			"completed work-item reports completed the xaction")
		tassert.CheckFatal(t, r.RecvCtrl(xact.NoneWID, a, xact.OpcodeDone, nil))
		tassert.Fatalf(t, r.sntl.qcb(0) == core.QuiDone && wi.nrx.Load() == 3,
			"xaction completion consumed outstanding work-item receives")
	})

	t.Run("abort-status", func(t *testing.T) {
		const cause = "peer failed to drain archive data"
		source, r := newXact(), newXact()
		source.SetStopping()
		source.sntl.txDone.Store(true)
		source.AbortByOwner(errors.New(cause))
		rs, flags, got, err := xact.ParseStatusReply(xact.StatusReply(source))
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, rs == core.RunStateAborted && flags == 0 && got == cause,
			"invalid aborted status: %s, %d, %q", rs, flags, got)
		r.SetStopping()
		r.sntl.onStatus(a, rs, flags, got)
		err = r.AbortErr()
		tassert.Fatalf(t, err != nil && err.Error() == cause && xact.IsErrRecvAbortXact(err), "lost peer abort cause: %v", err)
		tassert.Fatalf(t, r.SkipAbortBcast(err), "received abort would be re-broadcast")
		tassert.Fatalf(t, r.EndTime().IsZero() && len(r.sntl.pend.last) == 2, "peer abort finished the owner or completed a peer")
	})

	t.Run("in-band", func(t *testing.T) {
		for _, wid := range []string{"", cos.GenUUID()} {
			r := newXact()
			err := r.ctrl(&transport.ObjHdr{Opcode: transport.OpcDone, SID: a, Opaque: []byte(wid)})
			tassert.Fatalf(t, err != nil && strings.Contains(err.Error(), "mixed-version") && r.IsAborted(),
				"accepted in-band done (wid %q): %v", wid, err)
		}
	})
}

type archiveCloseFailTarget struct {
	core.Target
	ctrlCalls atomic.Int64
}

func (tt *archiveCloseFailTarget) IntraCtrlPost(*meta.Snode, string, []byte) ([]byte, error) {
	tt.ctrlCalls.Add(1)
	return nil, errors.New("unexpected archive control after failed close")
}

// late data for an unknown (finished or cleaned up) work item: drop, keep the stream and the job
func TestArchDropLateData(t *testing.T) {
	r := &XactArch{}
	r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActArchive, nil)
	r._recv(&transport.ObjHdr{ObjName: "late", Opaque: []byte(cos.GenUUID())}, strings.NewReader("x"))
	tassert.Fatalf(t, !r.IsAborted() && r.ErrCnt() == 0, "late data affected the job: %v", r.AbortErr())
}

func TestArchWriteErrorQuiesce(t *testing.T) {
	r := &XactArch{}
	r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActArchive, nil)
	wi := &archwi{r: r}
	wi.peersLeft.Store(1) // a failed entry must not keep waiting for this peer's done
	wi.nrx.Store(1)
	wi.werr.Store(true)
	if q := wi.quiesce(); q != core.QuiAborted {
		t.Fatalf("failed entry quiesce = %v, want aborted", q)
	}
	if r.IsAborted() || !r.EndTime().IsZero() {
		t.Fatal("failed work item terminated the shared xaction")
	}
}

func TestArchCloseDMError(t *testing.T) {
	prev := core.T
	tt := &archiveCloseFailTarget{Target: mock.NewTarget(mock.NewBaseBownerMock())}
	core.Tinit(tt, nil, false /*run HK*/)
	t.Cleanup(func() { core.T = prev })
	sc := transport.Init(mock.NewStatsTracker(), nil, nil, false /*useIPv6*/)
	collected := make(chan struct{})
	go func() {
		_ = sc.Run()
		close(collected)
	}()
	t.Cleanup(func() {
		sc.Stop(nil)
		<-collected
	})

	var fins atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		n, _ := io.Copy(io.Discard, req.Body)
		if n > 0 {
			fins.Add(1)
			w.WriteHeader(http.StatusConflict)
		}
	}))
	t.Cleanup(ts.Close)
	netinfo := meta.NetInfo{URL: ts.URL}
	peer := &meta.Snode{DaeID: "peer-close", PubNet: netinfo, ControlNet: netinfo, DataNet: netinfo}
	smap := &meta.Smap{Tmap: meta.NodeMap{tt.SID(): tt.Snode(), peer.ID(): peer}}
	config := *cmn.GCO.Get()
	config.Timeout.SendFile = cos.Duration(5 * time.Second)
	config.Transport.MaxHeaderSize = cmn.DfltTransportHeader
	config.Transport.Burst = cmn.TransportBurstMin
	config.Transport.IdleTeardown = cos.Duration(cmn.DfltTransportIdleTeardown)
	r := &XactArch{streamingX: streamingX{p: &streamingF{}}}
	r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActArchive, nil)
	dm := bundle.NewDM("arch-close-"+cos.GenUUID(), func(_ *transport.ObjHdr, reader io.Reader, err error) error {
		transport.DrainAndFreeReader(reader)
		return err
	}, cmn.OwtPut, bundle.Extra{Config: &config, Smap: smap, XactConf: cmn.XactConf{SbundleMult: 2}})
	r.p.dm = dm
	dm.SetXact(r)
	tassert.CheckFatal(t, dm.RegRecv())
	dm.Open()
	closed := false
	t.Cleanup(func() {
		if !closed {
			dm.Close(errors.New("test cleanup"))
			dm.UnregRecv()
		}
	})
	r.sntl.init(r, &r.Base, dm, &config, smap, 2)
	r.SetStopping()
	r.sntl.closeDM(dm)
	closed = true

	err := r.AbortErr()
	herr := cmn.AsErrHTTP(err)
	tassert.Fatalf(t, r.IsAborted() && herr != nil && herr.Status == http.StatusConflict, "lost graceful-close error: %v", err)
	tassert.Fatalf(t, r.StatusFlags() == 0 && tt.ctrlCalls.Load() == 0, "failed close advertised completion")
	tassert.Fatalf(t, r.EndTime().IsZero(), "closeDM finished before its owner")
	tassert.Fatalf(t, !dm.IsOpen() && fins.Load() == 2, "closed %d of 2 data streams", fins.Load())
	r.sntl.cleanup()
}

func TestMossAbortAfterStopping(t *testing.T) {
	r := &XactMoss{}
	r.Base.InitBase(t.Context(), cos.GenUUID(), apc.ActGetBatch, nil)
	tassert.Fatalf(t, r.SetStopping(), "failed to claim cleanup")
	err := errors.New("late peer abort")
	tassert.Fatalf(t, !r.Base.Abort(err), "base allowed abort after cleanup was claimed")
	tassert.Fatalf(t, !r.Abort(err), "abort entered cleanup owned by fini")
	tassert.Fatalf(t, !r.IsAborted(), "abort changed state after cleanup was claimed")
}

//
// list-objects ----------------------------------------------------------
//

func TestLsoInflight(t *testing.T) {
	var l lsoInflight
	for range 3 {
		l.inc()
	}
	l.n.Dec()
	l.n.Dec()

	vals := l.snapshot()
	tassert.Fatalf(t, vals == [2]int64{1, 3}, "unexpected %v", vals)
	vals = l.snapshot()
	tassert.Fatalf(t, vals == [2]int64{1, 1}, "peak not reset: %v", vals)
}

type bckErrXact struct{ xact.Base }

func (*bckErrXact) Run(*sync.WaitGroup) {}
func (*bckErrXact) CtlMsg() string      { return "" }
func (*bckErrXact) Snap() *core.Snap    { return nil }

func TestAbortBckErr(t *testing.T) {
	bck := meta.NewBck("abc", apc.AIS, cmn.NsGlobal)
	errBck := cmn.NewErrBckNotFound(bck.Bucket())
	for _, tc := range []struct {
		name             string
		err              error
		stopping         bool
		handled, aborted bool
		recorded         bool
	}{
		{"bucket", errBck, false, true, true, false},
		{"bucket, wrapped", fmt.Errorf("failed to load: %w", errBck), false, true, true, false},
		{"bucket, stopping", errBck, true, true, false, true},
		{"object", cos.NewErrNotFound(nil, "obj"), false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &bckErrXact{}
			r.InitBase(context.Background(), cos.GenUUID(), apc.ActCopyObjects, bck)
			if tc.stopping {
				r.SetStopping()
			}
			handled := abortBckErr(r, tc.err)
			tassert.Errorf(t, handled == tc.handled && r.IsAborted() == tc.aborted && (r.ErrCnt() > 0) == tc.recorded,
				"handled %t, aborted %t, num errors %d", handled, r.IsAborted(), r.ErrCnt())
		})
	}
}

// prefix names a virtual directory: S3 (delimiter=/) vs native
func TestCheckDirNoRecurs(t *testing.T) {
	for _, test := range []struct {
		prefix, dir string
		flags       uint64
		add, skip   bool
	}{
		{"ab", "ab", apc.LsIsS3, true, true},
		{"ab/", "ab", apc.LsIsS3, false, false},
		{"ab", "ab0", apc.LsIsS3, true, true},
		{"ab", "ab", 0, false, false},
		{"ab", "ab0", 0, true, true},
	} {
		msg := &apc.LsoMsg{Prefix: test.prefix, Flags: test.flags | apc.LsNoRecursion}
		add, err := checkDirNoRecurs(msg, test.dir)
		if add != test.add || (err == filepath.SkipDir) != test.skip {
			t.Errorf("prefix %q, dir %q, flags %#x: got (%t, %v)", test.prefix, test.dir, test.flags, add, err)
		}
	}
}
