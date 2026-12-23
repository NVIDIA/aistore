// Package transport provides long-lived http/tcp connections for intra-cluster communications
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"

	"github.com/pierrec/lz4/v4"
)

//
// transport header ---------------------------------------------------------
//

func TestExtObjHeader(t *testing.T) {
	expected := testObjHdr()
	body := encodeObjHdr(expected)
	actual, err := ExtObjHeader(body, len(body))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(actual, *expected) {
		t.Fatalf("header mismatch:\nactual:   %+v\nexpected: %+v", actual, expected)
	}
}

func TestExtObjHeaderMalformed(t *testing.T) {
	body := encodeObjHdr(testObjHdr())
	for n := range body {
		_, err := ExtObjHeader(body, n)
		if !errors.Is(err, ErrHdrMalformed) || n > 0 && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated at %d: unexpected error %v", n, err)
		}
	}

	for _, hlen := range []int{-1, len(body) + 1} {
		expected := fmt.Sprintf("%v: declared %d, buffer %d", ErrHdrMalformed, hlen, len(body))
		if _, err := ExtObjHeader(body, hlen); !errors.Is(err, ErrHdrMalformed) || err.Error() != expected {
			t.Fatalf("expected %q, got %v", expected, err)
		}
	}

	body = append(body, 0)
	expected := fmt.Sprintf("%v: decoded %d of %d bytes", ErrHdrLength, len(body)-1, len(body))
	if _, err := ExtObjHeader(body, len(body)); !errors.Is(err, ErrHdrLength) || err.Error() != expected {
		t.Fatalf("expected %q, got %v", expected, err)
	}
}

func TestExtObjHeaderLengthPrefixes(t *testing.T) {
	hdr := &ObjHdr{ObjAttrs: cmn.ObjAttrs{CustomMD: cos.StrKVs{"k": "v"}}}
	body := encodeObjHdr(hdr)
	if len(body) != 48 {
		t.Fatalf("unexpected test header length %d", len(body))
	}

	fields := []struct {
		name string
		off  int
	}{
		{"SID", 0},
		{"bucket name", 4},
		{"provider", 6},
		{"namespace name", 8},
		{"namespace UUID", 10},
		{"object name", 12},
		{"opaque", 14},
		{"demux", 16},
		{"checksum type", 34},
		{"checksum value", 36},
		{"version", 38},
		{"custom key", 40},
		{"custom value", 43},
		{"custom terminator", 46},
	}
	for _, field := range fields {
		t.Run(field.name, func(t *testing.T) {
			malformed := append([]byte(nil), body...)
			binary.BigEndian.PutUint16(malformed[field.off:], math.MaxUint16)
			expected := fmt.Sprintf("%v: at offset %d: %v", ErrHdrMalformed, field.off+cos.SizeofI16,
				io.ErrUnexpectedEOF)
			if _, err := ExtObjHeader(malformed, len(malformed)); err == nil || err.Error() != expected {
				t.Fatalf("expected %q, got %v", expected, err)
			}
			if _, err := extObjHeader(malformed, len(malformed), hdr); err == nil || err.Error() != expected {
				t.Fatalf("cached: expected %q, got %v", expected, err)
			}
		})
	}
}

func TestExtObjHeaderCache(t *testing.T) {
	firstBody := encodeObjHdr(testObjHdr())
	var prev ObjHdr
	first, err := extObjHeader(firstBody, len(firstBody), &prev)
	if err != nil {
		t.Fatal(err)
	}
	prev = first
	prev.Opaque = nil

	expected := testObjHdr()
	expected.Bck.Name = "next-bucket"
	expected.ObjName = "next-object"
	expected.Opaque = []byte("next-opaque")
	expected.ObjAttrs.Size++
	expected.ObjAttrs.Atime++
	expected.ObjAttrs.SetCksum(cos.ChecksumCesXxh, "fedcba9876543210")
	expected.ObjAttrs.SetCustomKey("key", "next-value")
	body := encodeObjHdr(expected)

	actual, err := extObjHeader(body, len(body), &prev)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(actual, *expected) {
		t.Fatalf("cached decode mismatch:\nactual:   %+v\nexpected: %+v", actual, expected)
	}
}

func TestExtObjHeaderConcurrent(t *testing.T) {
	const (
		streams    = 64
		iterations = 128
	)
	errCh := make(chan error, streams)
	var wg sync.WaitGroup
	for stream := range streams {
		wg.Add(1)
		go func() {
			defer wg.Done()
			headers := [2]*ObjHdr{testObjHdr(), testObjHdr()}
			streamSuffix := fmt.Sprintf("-%d", stream)
			for i, hdr := range headers {
				variantSuffix := fmt.Sprintf("-%d", i)
				hdr.SID += streamSuffix
				hdr.Bck.Name += streamSuffix + variantSuffix
				hdr.Bck.Ns.Name += streamSuffix
				hdr.Demux += streamSuffix
				hdr.ObjName += variantSuffix
				hdr.Opaque = []byte(variantSuffix)
			}
			bodies := [2][]byte{encodeObjHdr(headers[0]), encodeObjHdr(headers[1])}
			var prev ObjHdr
			for i := range iterations {
				idx := i & 1
				actual, err := extObjHeader(bodies[idx], len(bodies[idx]), &prev)
				if err != nil || !reflect.DeepEqual(actual, *headers[idx]) {
					errCh <- fmt.Errorf("stream %d iteration %d: header mismatch: %v", stream, i, err)
					return
				}
				prev = actual
				prev.Opaque = nil
				if _, err := extObjHeader(bodies[idx], 1, &prev); !errors.Is(err, ErrHdrMalformed) {
					errCh <- fmt.Errorf("stream %d iteration %d: unexpected error: %v", stream, i, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

func testObjHdr() *ObjHdr {
	hdr := &ObjHdr{
		Bck: cmn.Bck{
			Name:     "bucket",
			Provider: apc.AIS,
			Ns:       cmn.Ns{Name: "namespace", UUID: "uuid"},
		},
		ObjName: "object",
		SID:     "sender",
		Demux:   "xaction",
		Opaque:  []byte("opaque"),
		ObjAttrs: cmn.ObjAttrs{
			Size:     123,
			Atime:    456,
			Cksum:    cos.NewCksum(cos.ChecksumCesXxh, "0123456789abcdef"),
			CustomMD: cos.StrKVs{"key": "value"},
		},
		Opcode: OpcDone,
	}
	hdr.ObjAttrs.SetVersion("version")
	return hdr
}

func encodeObjHdr(hdr *ObjHdr) []byte {
	buf := make([]byte, 1024)
	n := insObjHeader(buf, hdr, false)
	return append([]byte(nil), buf[sizeProtoHdr:n]...)
}

//
// PDU --------------------------------------------------------------
//

func TestRecvPDUPayloadLength(t *testing.T) {
	tests := []struct {
		name    string
		bufSize int
		plen    int
		wantErr bool
	}{
		{"maximum valid", maxSizePDU, maxSizePDU - sizeProtoHdr, false},
		{"header overflow", maxSizePDU, maxSizePDU - sizeProtoHdr + 1, true},
		{"receive buffer overflow", sizeProtoHdr + 1, 2, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			hdr := make([]byte, sizeProtoHdr)
			send := &spdu{pdu: pdu{buf: hdr, woff: sizeProtoHdr + test.plen}}
			send.insHeader()

			recv := newRecvPDU(&iterator{body: bytes.NewReader(hdr)}, make([]byte, test.bufSize))
			err := recv.readHdr()
			if (err != nil) != test.wantErr {
				t.Fatalf("readHdr() error = %v, wantErr %t", err, test.wantErr)
			}
		})
	}
}

type rxSizeStats struct {
	cos.StatsUpdater
	bytes int64
}

func (s *rxSizeStats) Add(name string, val int64) {
	if name == cos.StreamsInObjSize {
		s.bytes += val
	}
}

func TestRxUnsizedPDUStats(t *testing.T) {
	orig := g.tstats
	stats := &rxSizeStats{StatsUpdater: orig}
	g.tstats = stats
	t.Cleanup(func() { g.tstats = orig })

	it := &iterator{
		handler: &handler{rxObj: func(_ *ObjHdr, r io.Reader, err error) error {
			DrainAndFreeReader(r)
			return err
		}},
		hbuf: make([]byte, 1024),
	}
	hdr := &ObjHdr{ObjAttrs: cmn.ObjAttrs{Size: SizeUnknown}}
	var want int64
	for _, chunks := range [][]string{{"some", " bytes"}, {""}} {
		header := make([]byte, 1024)
		end := insObjHeader(header, hdr, true /*usePDU*/)
		body := bytes.NewBuffer(header[sizeProtoHdr:end])
		for i, chunk := range chunks {
			frame := make([]byte, sizeProtoHdr+len(chunk))
			copy(frame[sizeProtoHdr:], chunk)
			send := &spdu{pdu: pdu{buf: frame, woff: len(frame), last: i == len(chunks)-1}}
			send.insHeader()
			body.Write(frame)
			want += int64(len(chunk))
		}

		it.body = body
		it.pdu = newRecvPDU(it, make([]byte, 64))
		if err := it.rxObj(end - sizeProtoHdr); err != nil {
			t.Fatal(err)
		}
		if stats.bytes != want {
			t.Fatalf("stream.in.size = %d, want %d", stats.bytes, want)
		}
	}
}

func TestRecvPDUObjectEOF(t *testing.T) {
	tests := []struct {
		name string
		body string
		plen int
		last bool
		size int64
		read int64
		want error
	}{
		{"final", "abc", 3, true, SizeUnknown, 3, nil},
		{"empty final", "", 0, true, SizeUnknown, 0, nil},
		{"short final", "ab", 3, true, SizeUnknown, 2, io.ErrUnexpectedEOF},
		{"short nonfinal", "ab", 3, false, SizeUnknown, 2, io.ErrUnexpectedEOF},
		{"missing final", "abc", 3, false, SizeUnknown, 3, io.ErrUnexpectedEOF},
		{"sized", "abc", 3, true, 3, 3, nil},
		{"sized overrun", "abcd", 4, true, 3, 0, io.ErrUnexpectedEOF},
		{"sized nonfinal overrun", "abcd", 4, false, 3, 0, io.ErrUnexpectedEOF},
		{"sized short final", "ab", 2, true, 3, 0, io.ErrUnexpectedEOF},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			hdr := &ObjHdr{ObjAttrs: cmn.ObjAttrs{Size: test.size}}
			header := make([]byte, 1024)
			end := insObjHeader(header, hdr, true)
			frame := make([]byte, sizeProtoHdr+len(test.body))
			copy(frame[sizeProtoHdr:], test.body)
			send := &spdu{pdu: pdu{buf: frame, woff: sizeProtoHdr + test.plen, last: test.last}}
			send.insHeader()
			wire := bytes.NewBuffer(header[sizeProtoHdr:end])
			wire.Write(frame)

			it := &iterator{
				body: iotest.DataErrReader(wire),
				hbuf: make([]byte, 1024),
				handler: &handler{rxObj: func(hdr *ObjHdr, r io.Reader, _ error) error {
					defer FreeRecv(r)
					n, err := io.Copy(io.Discard, r)
					if n != test.read || !errors.Is(err, test.want) {
						t.Errorf("read = (%d, %v), want (%d, %v)", n, err, test.read, test.want)
					}
					if err == nil && hdr.ObjSize() != n {
						t.Errorf("final size = %d, want %d", hdr.ObjSize(), n)
					}
					return nil // simulate a callback discarding a drain error
				}},
			}
			it.pdu = newRecvPDU(it, make([]byte, 64))
			if err := it.rxObj(end - sizeProtoHdr); !errors.Is(err, test.want) {
				t.Fatalf("rxObj() error = %v, want %v", err, test.want)
			}
		})
	}
}

//
// sendobj -----------------------------------------------------------------------
//

type closeErrReader struct {
	io.Reader
	closes int
}

func (r *closeErrReader) Close() error {
	r.closes++
	return io.ErrUnexpectedEOF
}

func TestDoCmplRetainsNonFinalError(t *testing.T) {
	expected := errors.New("destination failed")
	var (
		called int
		gotErr error
	)

	objs := [3]*Obj{AllocSend(), AllocSend(), AllocSend()}
	objs[0].SentCB = func(_ *ObjHdr, _ io.ReadCloser, _ any, err error) {
		called++
		gotErr = err
	}
	objs[0].SetCmpl(len(objs))
	*objs[1], *objs[2] = *objs[0], *objs[0]
	reader := &closeErrReader{}
	objs[0].Reader = reader

	s := &Stream{}
	s.doCmpl(objs[0], expected)
	s.doCmpl(objs[1], errors.New("another destination failed"))
	s.doCmpl(objs[2], nil)

	if reader.closes != 1 {
		t.Fatalf("reader closed %d times, expected 1", reader.closes)
	}
	if called != 1 {
		t.Fatalf("completion count %d, expected 1", called)
	}
	if !errors.Is(gotErr, expected) {
		t.Fatalf("completion error %v, expected %v", gotErr, expected)
	}
}

// termination is visible while the sender is still posting its final completion
func TestCollectorWaitsForRemove(t *testing.T) {
	s := &Stream{}
	s.streamer = s
	eos := errEndOfStream
	s.term.err.Store(&eos)
	s.time.ticks = 1
	s.workCh = make(chan *Obj)
	s.cmplCh = make(chan cmpl)
	s.maxhdr, _ = g.mm.Alloc()
	gc := &collector{streams: map[int64]*base{s.sessID: &s.base}, ticker: time.NewTicker(time.Hour)}
	defer gc.ticker.Stop()

	gc.do()
	if len(gc.streams) != 1 {
		t.Fatal("reaped stream before remove")
	}
	gc.apply(&ctrl{s: &s.base})
	gc.do()
	if len(gc.streams) != 0 {
		t.Fatal("did not reap stream after remove")
	}
}

func TestFinCanceledDuringCleanup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	peerErr := errors.New("peer rejected FIN")
	for _, tc := range []struct {
		name                    string
		term, pending, finished error
	}{
		{"peer-error", peerErr, peerErr, peerErr},
		{"end-of-stream", errEndOfStream, context.Canceled, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Stream{}
			s.stopCh.Init()
			s.finCh = make(chan struct{})
			term := tc.term
			s.term.err.Store(&term)
			if err := s.FinContext(ctx); err != tc.pending {
				t.Fatalf("during cleanup: got %v, want %v", err, tc.pending)
			}
			close(s.finCh)
			if err := s.FinContext(ctx); err != tc.finished {
				t.Fatalf("after cleanup: got %v, want %v", err, tc.finished)
			}
		})
	}
}

// collector cleanup must wait until FIN stops trying to enqueue
func TestFinDuringCollectorCleanup(t *testing.T) {
	for range 64 {
		s := &Stream{workCh: make(chan *Obj), cmplCh: make(chan cmpl)}
		s.stopCh.Init()
		s.finCh = make(chan struct{})
		s.maxhdr, _ = g.mm.Alloc()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		done := make(chan error, 1)
		go func() { done <- s.FinContext(ctx) }()
		// FIN is trying to enqueue into the unbuffered work queue
		for s.sessST.Load() != active && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		want := errors.New("request failed")
		s.term.err.Store(&want)
		s.Stop()
		s.closeAndFree()
		close(s.finCh)
		if err := <-done; err != want {
			t.Fatalf("got %v, want %v", err, want)
		}
		cancel()
	}
}

// a post may arrive after sendLoop has already started its first request
func TestNextRequestAfterTermination(t *testing.T) {
	for _, finished := range []bool{false, true} {
		for range 64 {
			s := &base{postCh: make(chan struct{}, 1)}
			s.lastCh.Init()
			s.stopCh.Init()
			want := errStopped
			if finished {
				s.lastCh.Close()
				want = errEndOfStream
			} else {
				s.stopCh.Close()
			}
			s.postCh <- struct{}{}
			if err := s.isNextReq(); err != want {
				t.Fatalf("finished=%t: got %v, want %v", finished, err, want)
			}
		}
	}
}

type countReadCloser struct {
	*bytes.Reader
	reads int
}

func (r *countReadCloser) Read(b []byte) (int, error) {
	r.reads++
	return r.Reader.Read(b)
}

func (*countReadCloser) Close() error { return nil }

// time out before the first header byte, then fail the retry
type retryStream struct {
	*Stream
	attempts int
}

func (s *retryStream) doRequest() error {
	s.attempts++
	if s.attempts == 1 {
		if _, err := s.Read(nil); err != nil {
			return err
		}
		s.idleTick() // collector deactivates the session before retry
		return context.DeadlineExceeded
	}
	return io.ErrUnexpectedEOF
}

func (s *retryStream) terminate(err error) error {
	close(s.workCh)
	return err
}

func TestSendRetryCompletion(t *testing.T) {
	obj := &Obj{}
	s := &retryStream{Stream: &Stream{workCh: make(chan *Obj, 1), cmplCh: make(chan cmpl, 2)}}
	s.streamer = s
	s.maxhdr = make([]byte, cmn.DfltTransportHeader)
	s.sessST.Store(active)
	s.stopCh.Init()
	s.finCh = make(chan struct{})
	s.cmplDone = make(chan struct{})
	close(s.cmplDone) // inspect completions directly
	s.workCh <- obj

	// retry must not wait for another send
	timer := time.AfterFunc(3*time.Second, s.Stop)
	defer timer.Stop()
	s.sendLoop(&cmn.Config{}, false)
	if s.sessST.Load() != inactive {
		t.Fatal("retry reactivated the idle session")
	}
	if s.attempts != 2 || len(s.cmplCh) != 1 {
		t.Fatalf("got %d attempts, %d completions", s.attempts, len(s.cmplCh))
	}
	if c := <-s.cmplCh; c.obj != obj || c.err != io.ErrUnexpectedEOF {
		t.Fatalf("completion %p, want %p, err %v", c.obj, obj, c.err)
	}
}

// slow reader; count reads after close
type lateReader struct {
	size   int
	closed atomic.Bool
	late   *atomic.Int64
}

func (r *lateReader) Read(b []byte) (int, error) {
	time.Sleep(100 * time.Microsecond)
	if r.closed.Load() {
		r.late.Inc()
	}
	n := min(len(b), r.size, 4*cos.KiB)
	r.size -= n
	return n, nil
}

func (r *lateReader) Close() error {
	r.closed.Store(true)
	return nil
}

// receiver replies before request EOF:
// complete each object exactly once; never read it afterwards
func TestSendEarlyReply(t *testing.T) {
	t.Run("500", func(t *testing.T) { testSendEarlyReply(t, http.StatusInternalServerError) })
	if whichClient() == "net/http" {
		t.Run("200", func(t *testing.T) { testSendEarlyReply(t, http.StatusOK) })
	}
}

func testSendEarlyReply(t *testing.T, status int) {
	const num = 4
	reply := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Length: 0\r\n\r\n", status, http.StatusText(status))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = io.CopyN(io.Discard, conn, 16*cos.KiB)
				_, _ = io.WriteString(conn, reply)
				_, _ = io.Copy(io.Discard, conn) // keep receiving
			}()
		}
	}()
	for _, sizePDU := range []int32{0, 16 * cos.KiB} {
		var (
			late    atomic.Int64
			cnt     [20][num]atomic.Int64
			streams [len(cnt)]*Stream
			extra   = &Extra{Config: cmn.GCO.Get(), SizePDU: sizePDU}
		)
		for i := range streams {
			s := NewObjStream(NewIntraDataClient(), "http://"+ln.Addr().String(), cos.GenTie(), extra)
			streams[i] = s
			size := 64*cos.KiB + i*cos.KiB
			for j := range num {
				obj := AllocSend()
				obj.Hdr = ObjHdr{ObjName: "early", ObjAttrs: cmn.ObjAttrs{Size: int64(size)}}
				obj.Reader = &lateReader{size: size, late: &late}
				obj.SentCB = func(*ObjHdr, io.ReadCloser, any, error) { cnt[i][j].Inc() }
				_ = s.Send(obj) // (may already be terminated)
			}
		}
		for i, s := range streams {
			select {
			case <-s.finCh:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for stream to terminate")
			}
			if status == http.StatusOK && !errors.Is(s.TermInfo(), io.ErrUnexpectedEOF) {
				t.Fatalf("pdu=%d: stream %d: expected unexpected EOF, got %v", sizePDU, i, s.TermInfo())
			}
			for j := range num {
				if c := cnt[i][j].Load(); c != 1 {
					t.Fatalf("pdu=%d: object %d completed %d times", sizePDU, j, c)
				}
			}
		}
		if n := late.Load(); n != 0 {
			t.Fatalf("pdu=%d: %d reads after close", sizePDU, n)
		}
	}
}

// the declared size is authoritative; never issue another read to probe EOF
func TestSizedSendNoEOFProbe(t *testing.T) {
	const size = int64(1024 - sizeProtoHdr)
	for _, framed := range []bool{false, true} {
		r := &countReadCloser{Reader: bytes.NewReader(make([]byte, size+1))}
		obj := &Obj{Hdr: ObjHdr{ObjAttrs: cmn.ObjAttrs{Size: size}}, Reader: r}
		s := &Stream{
			cmplCh:  make(chan cmpl, 1),
			sendoff: sendoff{ins: inData, obj: obj},
		}
		buf := make([]byte, size)
		if framed {
			s.pdu = newSendPDU(make([]byte, 1024))
			s.sendoff.ins = inPDU
			buf = make([]byte, 1024)
		}
		if _, err := s.Read(buf); err != nil {
			t.Fatal(err)
		}
		if r.reads != 1 || r.Len() != 1 || s.sendoff.ins != inEOB {
			t.Fatalf("pdu=%t: reads=%d, unread=%d, state=%d", framed, r.reads, r.Len(), s.sendoff.ins)
		}
		if c := <-s.cmplCh; c.err != nil || c.obj != obj || s.sendoff.obj != nil {
			t.Fatalf("pdu=%t: completion %p, want %p, pending %p, err %v", framed, c.obj, obj, s.sendoff.obj, c.err)
		}
	}
}

func TestSendPDUObjectEOF(t *testing.T) {
	sourceErr := errors.New("source failed")
	tests := []struct {
		name string
		body io.Reader
		size int64
		want error
	}{
		{"unsized", strings.NewReader("abc"), SizeUnknown, nil},
		{"empty unsized", strings.NewReader(""), SizeUnknown, nil},
		{"sized", iotest.DataErrReader(strings.NewReader("abc")), 3, nil},
		{"short sized", strings.NewReader("abc"), 4, io.ErrUnexpectedEOF},
		{"source error", io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(sourceErr)), SizeUnknown, sourceErr},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := &Stream{
				cmplCh: make(chan cmpl, 1),
				pdu:    newSendPDU(make([]byte, 1024)),
				sendoff: sendoff{ins: inPDU, obj: &Obj{
					Hdr:    ObjHdr{ObjAttrs: cmn.ObjAttrs{Size: test.size}},
					Reader: io.NopCloser(test.body),
				}},
			}
			// read just one byte so the frame stays available for inspection
			n, err := s.Read(make([]byte, 1))
			if test.want == nil {
				if n != 1 || err != nil || !s.pdu.last {
					t.Fatalf("Read() = (%d, %v), last = %t, want one byte of the final pdu", n, err, s.pdu.last)
				}
				return
			}
			if n != 0 || !errors.Is(err, test.want) {
				t.Fatalf("Read() = (%d, %v), want (0, %v)", n, err, test.want)
			}
			// sendLoop owns completion after the request fails
			obj := s.sendoff.obj
			s.errCmpl(err)
			select {
			case c := <-s.cmplCh:
				if c.obj != obj || s.sendoff.obj != nil {
					t.Fatalf("completion %p, want %p, pending %p", c.obj, obj, s.sendoff.obj)
				}
				if !errors.Is(c.err, test.want) {
					t.Fatalf("completion error %v, want %v", c.err, test.want)
				}
			default:
				t.Fatal("expected completion")
			}
		})
	}
}

//
// Rx timeout -----------------------------------------------------------------------
//

type rxtoutWriter struct {
	http.ResponseWriter
	deadlines []time.Time
}

func (w *rxtoutWriter) SetReadDeadline(deadline time.Time) error {
	w.deadlines = append(w.deadlines, deadline)
	return nil
}

type rxtoutConnWriter struct {
	http.ResponseWriter
	conn net.Conn
}

func (w *rxtoutConnWriter) SetReadDeadline(deadline time.Time) error {
	return w.conn.SetReadDeadline(deadline)
}

// isolate deadline management, including the runtime timer reset (no network I/O)
func BenchmarkRxTimeoutRead(b *testing.B) {
	for _, mode := range []string{"disabled", "lazy", "every-read"} {
		b.Run(mode, func(b *testing.B) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			defer listener.Close()
			peer, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			defer peer.Close()
			conn, err := listener.Accept()
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			ctrl := http.NewResponseController(&rxtoutConnWriter{conn: conn})
			data := []byte("x")
			body := bytes.NewReader(data)
			r := newRxtout(body, ctrl, time.Minute)
			buf := make([]byte, 1)
			b.ReportAllocs()
			for b.Loop() {
				body.Reset(data)
				switch mode {
				case "disabled":
					_, _ = body.Read(buf)
				case "every-read":
					if err := ctrl.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
						b.Fatal(err)
					}
					_, _ = body.Read(buf)
				default:
					_, _ = r.Read(buf)
				}
			}
		})
	}
}

func TestRxTimeoutRenewal(t *testing.T) {
	w := &rxtoutWriter{}
	r := newRxtout(strings.NewReader(strings.Repeat("x", 256)), http.NewResponseController(w), time.Hour)
	buf := make([]byte, 1)
	for range 100 {
		if _, err := r.Read(buf); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.deadlines) != 1 || !w.deadlines[0].After(time.Now()) {
		t.Fatalf("100 reads set %d deadlines, want 1", len(w.deadlines))
	}
	r.deadline = time.Now().Add(r.tout - r.tout/3) // less than 2/3 of the window remains
	if _, err := r.Read(buf); err != nil {
		t.Fatal(err)
	}
	if len(w.deadlines) != 2 {
		t.Fatal("did not renew an old deadline")
	}
	// one window for the entire request: never cleared between objects
	for _, d := range w.deadlines {
		if d.IsZero() {
			t.Fatal("cleared the request-wide deadline")
		}
	}
}

func TestRxTimeoutReadSize(t *testing.T) {
	tests := []struct {
		window time.Duration
		want   int
	}{
		{time.Nanosecond, 1},
		{600 * time.Millisecond, 26214}, // 400ms at 64KiB/s
		{16 * time.Second, 699050},      // default idle timeout permits a renewal size below 1MiB
		{5 * time.Minute, 25 * cos.MiB / 2},
		{time.Hour, cmn.XferMaxRenew},
	}
	for _, test := range tests {
		t.Run(test.window.String(), func(t *testing.T) {
			buf := make([]byte, test.want+1)
			body := bytes.NewReader(buf)
			r := newRxtout(body, http.NewResponseController(&rxtoutWriter{}), test.window)
			if n, err := r.Read(buf); n != test.want || err != nil {
				t.Fatalf("read %d bytes, err=%v, want %d", n, err, test.want)
			}
			if n, err := r.Read(buf[:1]); n != 1 || err != nil || body.Len() != 0 {
				t.Fatalf("remaining read: n=%d, err=%v, unread=%d", n, err, body.Len())
			}
		})
	}
}

type rxtoutFailWriter struct {
	http.ResponseWriter
	err error
}

func (w *rxtoutFailWriter) SetReadDeadline(time.Time) error { return w.err }

// failed renewal (e.g., connection closed): fail the read and keep the error (compare w/ GET wdlWriter)
func TestRxTimeoutRenewError(t *testing.T) {
	want := net.ErrClosed
	body := strings.NewReader("x")
	r := newRxtout(body, &rxtoutFailWriter{err: want}, time.Hour)
	for range 2 {
		if n, err := r.Read(make([]byte, 1)); n != 0 || err != want {
			t.Fatalf("read after failed renewal: n=%d, err=%v, want %v", n, err, want)
		}
	}
	if body.Len() != 1 {
		t.Fatal("read the body after failed renewal")
	}
}

// writer w/o read deadline support: proceed w/o Rx timeout (compare w/ GET initWdl)
func TestRxTimeoutNotSupported(t *testing.T) {
	name := "rx-unsupp-" + cos.GenTie()
	received := make(chan string, 1)
	err := Handle(name, func(_ *ObjHdr, reader io.Reader, err error) error {
		if err != nil {
			return err
		}
		defer FreeRecv(reader)
		if rx := &reader.(*objReader).parent.rx; rx.ctrl != nil {
			return errors.New("expecting no Rx timeout")
		}
		data, err := io.ReadAll(reader)
		received <- string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := Unhandle(name); err != nil {
			t.Error(err)
		}
	})
	// hide SetReadDeadline and Unwrap
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		RxAnyStream(struct{ http.ResponseWriter }{w}, req)
	}))
	t.Cleanup(ts.Close)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, ts.URL+ObjURLPath(name),
		bytes.NewReader(rxTestFrame("unsupp", "abc", false)))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	rxTestReceived(t, received, "abc")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP %d w/o read deadline support", resp.StatusCode)
	}
}

func TestRxTimeoutReadError(t *testing.T) {
	for _, want := range []error{&net.DNSError{IsTimeout: true}, io.ErrUnexpectedEOF, io.EOF} {
		t.Run(want.Error(), func(t *testing.T) {
			w := &rxtoutWriter{}
			r := newRxtout(iotest.ErrReader(want), http.NewResponseController(w), time.Hour)
			if _, err := r.Read(make([]byte, 1)); err != want {
				t.Fatalf("read error %v, want %v", err, want)
			}
			r.body = strings.NewReader("x")
			n, err := r.Read(make([]byte, 1))
			if want == io.EOF {
				if r.err != nil || n != 1 || err != nil {
					t.Fatalf("EOF poisoned the next read: %d, %v", n, err)
				}
			} else if n != 0 || err != want {
				t.Fatalf("lost sticky error: %d, %v", n, err)
			}
		})
	}
}

// use a real HTTP/1.1 body: clearing the connection deadline must not hide a read timeout
func TestRxTimeoutStalledPayload(t *testing.T) {
	const timeout = 150 * time.Millisecond
	for _, compressed := range []bool{false, true} {
		for _, pdu := range []bool{false, true} {
			name := "plain"
			if compressed {
				name = "lz4"
			}
			if pdu {
				name += "-pdu"
			}
			t.Run(name, func(t *testing.T) {
				payloadErr := make(chan error, 1)
				write, finish := rxTestHTTP(t, timeout, true, compressed, func(_ *ObjHdr, r io.Reader, err error) error {
					if err == nil {
						_, err = io.Copy(io.Discard, r)
					}
					FreeRecv(r)
					payloadErr <- err
					return nil // deliberately discard the callback's read error
				})
				frame := rxTestFrame("stalled", "abc", pdu)
				write(frame[:len(frame)-1])
				select {
				case err := <-payloadErr:
					var timeoutErr net.Error
					if !errors.As(err, &timeoutErr) || !timeoutErr.Timeout() {
						t.Fatalf("payload error %v, want timeout", err)
					}
					if !cmn.IsErrSlowSendingPeer(err) {
						t.Fatalf("payload error %v, want slow sending peer", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("stalled payload did not time out")
				}
				if status := finish(); status < http.StatusBadRequest {
					t.Fatalf("discarded read error produced HTTP %d", status)
				}
			})
		}
	}
}

func TestRxTimeoutIdleAndProcessing(t *testing.T) {
	const timeout = 100 * time.Millisecond
	for _, enabled := range []bool{false, true} {
		for _, compressed := range []bool{false, true} {
			name := "disabled"
			if enabled {
				name = "enabled"
			}
			if compressed {
				name += "-lz4"
			}
			t.Run(name, func(t *testing.T) {
				readFirst := make(chan struct{})
				release := make(chan struct{})
				defer close(release)
				received := make(chan string, 3)
				write, finish := rxTestHTTP(t, timeout, enabled, compressed, func(hdr *ObjHdr, r io.Reader, err error) error {
					defer FreeRecv(r)
					if err != nil {
						return err
					}
					if hdr.IsHeaderOnly() {
						received <- ""
						return nil
					}
					if hdr.ObjName == "processing" {
						var buf [1]byte
						if _, err := io.ReadFull(r, buf[:]); err != nil {
							return err
						}
						close(readFirst)
						select {
						case <-release:
						case <-time.After(5 * time.Second):
							return errors.New("test did not release local processing")
						}
						data, err := io.ReadAll(r)
						received <- string(buf[:]) + string(data)
						return err
					}
					data, err := io.ReadAll(r)
					received <- string(data)
					return err
				})
				// incomplete headers and inter-object idle gaps within 2/3 of the window
				frame := rxTestFrame("first", "abc", false)
				write(frame[:1])
				time.Sleep(timeout / 2)
				write(frame[1:])
				rxTestReceived(t, received, "abc")
				time.Sleep(timeout / 2)
				write(rxTestFrame("empty", "", false))
				rxTestReceived(t, received, "")
				frame = rxTestFrame("processing", "xyz", false)
				write(frame[:len(frame)-2])
				select {
				case <-readFirst:
				case <-time.After(5 * time.Second):
					t.Fatal("did not start local processing")
				}
				// let the connection deadline expire without a read observing it
				time.Sleep(2 * timeout)
				write(frame[len(frame)-2:])
				release <- struct{}{}
				rxTestReceived(t, received, "xyz")
				if status := finish(); status != http.StatusOK {
					t.Fatalf("HTTP %d after idle/processing gaps", status)
				}
			})
		}
	}
}

// the window covers headers: a stall between objects beyond the window fails the request
func TestRxTimeoutStalledHeader(t *testing.T) {
	const timeout = 150 * time.Millisecond
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			received := make(chan string, 2)
			write, finish := rxTestHTTP(t, timeout, enabled, false, func(_ *ObjHdr, r io.Reader, err error) error {
				defer FreeRecv(r)
				if err != nil {
					return err
				}
				data, err := io.ReadAll(r)
				received <- string(data)
				return err
			})
			write(rxTestFrame("first", "abc", false)) // (sets this request's window)
			rxTestReceived(t, received, "abc")
			frame := rxTestFrame("second", "xyz", false)
			write(frame[:2])
			time.Sleep(3 * timeout)
			if enabled {
				if status := finish(); status < http.StatusBadRequest {
					t.Fatalf("stalled header produced HTTP %d", status)
				}
				return
			}
			write(frame[2:])
			rxTestReceived(t, received, "xyz")
			if status := finish(); status != http.StatusOK {
				t.Fatalf("HTTP %d for an opted-out header stall", status)
			}
		})
	}
}

func TestRxTimeoutProgress(t *testing.T) {
	const timeout = 400 * time.Millisecond
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			received := make(chan string, 1)
			reading := make(chan struct{})
			write, finish := rxTestHTTP(t, timeout, enabled, false, func(_ *ObjHdr, r io.Reader, err error) error {
				defer FreeRecv(r)
				close(reading)
				if err != nil {
					return err
				}
				data, err := io.ReadAll(r)
				received <- string(data)
				return err
			})
			const payload = "0123456789"
			frame := rxTestFrame("progress", payload, false)
			end := len(frame) - len(payload) + 1
			write(frame[:end])
			select {
			case <-reading:
			case <-time.After(5 * time.Second):
				t.Fatal("did not start payload read")
			}
			if enabled {
				for _, b := range frame[end:] {
					time.Sleep(timeout / 4)
					write([]byte{b})
				}
			} else {
				// opting out must allow a single network read to stall beyond send_file
				time.Sleep(2 * timeout)
				write(frame[end:])
			}
			rxTestReceived(t, received, payload)
			if status := finish(); status != http.StatusOK {
				t.Fatalf("HTTP %d for progressing/opted-out payload", status)
			}
		})
	}
}

// idle teardown must end the request before its read deadline; the next send reopens it
func TestRxTimeoutIdleReopen(t *testing.T) {
	const idle = cmn.DfltTransportTick
	config := *cmn.GCO.Get()
	tconf := *config.Transport
	config.Transport = &tconf
	tconf.IdleTeardown = cos.Duration(idle)
	tconf.RxTimeout = cos.Duration(3*(idle+cmn.DfltTransportTick) + time.Nanosecond)
	if err := tconf.Validate(); err != nil {
		t.Fatal(err)
	}
	name := "rx-idle-" + cos.GenTie()
	received := make(chan string, 2)
	ended := make(chan struct{}, 3)
	err := Handle(name, func(_ *ObjHdr, reader io.Reader, err error) error {
		if err != nil {
			return err
		}
		defer FreeRecv(reader)
		d := &reader.(*objReader).parent.rx
		*d = newRxtout(d.body, d.ctrl, tconf.RxTimeout.D())
		// simulate a window near renewal, with just over 2/3 left
		d.deadline = time.Now().Add(d.tout - d.tout/3 + cmn.DfltTransportTick/10)
		if err := d.ctrl.SetReadDeadline(d.deadline); err != nil {
			return err
		}
		data, err := io.ReadAll(reader)
		received <- string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := Unhandle(name); err != nil {
			t.Error(err)
		}
	})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		RxAnyStream(w, req)
		ended <- struct{}{}
	}))
	t.Cleanup(ts.Close)
	extra := &Extra{Config: &config, IdleTeardown: idle}
	s := NewObjStream(NewIntraDataClient(), ts.URL+ObjURLPath(name), cos.GenTie(), extra)
	t.Cleanup(s.Stop)
	for _, data := range []string{"first", "second"} {
		obj := &Obj{Hdr: ObjHdr{ObjName: data, ObjAttrs: cmn.ObjAttrs{Size: int64(len(data))}}, Reader: io.NopCloser(strings.NewReader(data))}
		if err := s.Send(obj); err != nil {
			t.Fatal(err)
		}
		rxTestReceived(t, received, data)
		select {
		case <-ended:
		case <-time.After(4 * idle):
			t.Fatal("sender did not end the idle request before its read deadline")
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.FinContext(ctx); err != nil {
		t.Fatalf("idle teardown or reopen failed: %v", err)
	}
}

// minimum transfer rate: one HTTP chunk carries the object; chunked decoding fills each read
// from many socket reads under one deadline (see newRxtout)
type rxSlowPeerStats struct {
	cos.StatsUpdater
	cnt atomic.Int64
}

func (s *rxSlowPeerStats) Inc(name string) {
	if name == cos.ErrStreamsInSlowPeerCount {
		s.cnt.Add(1)
	}
}

func (s *rxSlowPeerStats) Get(name string) int64 {
	if name == cos.ErrStreamsInSlowPeerCount {
		return s.cnt.Load()
	}
	return s.StatsUpdater.Get(name)
}

func TestRxTimeoutChunkProgress(t *testing.T) {
	const window = 600 * time.Millisecond // blocked read: >= 400ms
	readAll := func(r io.Reader, size int) (int64, error) {
		n, err := io.ReadFull(r, make([]byte, size))
		return int64(n), err
	}
	t.Run("above", func(t *testing.T) {
		// 2KiB every 20ms (100KiB/s): one 128KiB read must split at the cap to avoid timing out
		n, status, err := rxTestChunked(t, window, 128*cos.KiB, 2*cos.KiB, 20*time.Millisecond, readAll)
		if err != nil || n != 128*cos.KiB || status != http.StatusOK {
			t.Fatalf("progress above the rate: received %d/%d, HTTP %d, err=%v", n, 128*cos.KiB, status, err)
		}
	})
	t.Run("below", func(t *testing.T) {
		stats := rxTestSlowPeerStats(t)

		// 128B every 75ms (~1.7KiB/s): filling a 4KiB read takes ~2.4s
		n, status, err := rxTestChunked(t, window, 4*cos.KiB, 128, 75*time.Millisecond, readAll)
		var timeoutErr net.Error
		if !errors.As(err, &timeoutErr) || !timeoutErr.Timeout() || n >= 4*cos.KiB {
			t.Fatalf("progress below the rate: received %d/%d, err=%v (want timeout)", n, 4*cos.KiB, err)
		}
		if !cmn.IsErrSlowSendingPeer(err) || status != http.StatusRequestTimeout {
			t.Fatalf("expected slow sending peer and HTTP %d, got HTTP %d, err=%v", http.StatusRequestTimeout, status, err)
		}
		if cnt := stats.cnt.Load(); cnt != 1 {
			t.Fatalf("%s = %d, want 1", cos.ErrStreamsInSlowPeerCount, cnt)
		}
	})
	t.Run("local-error-first", func(t *testing.T) {
		stats := rxTestSlowPeerStats(t)

		// destination write fails first (e.g., ENOSPC); draining the rest then times out
		errLocal := errors.New("no space left on device")
		_, status, err := rxTestChunked(t, window, 4*cos.KiB, 128, 75*time.Millisecond, func(r io.Reader, _ int) (int64, error) {
			cos.DrainReader(r)
			return 0, errLocal
		})
		if err != errLocal || status == http.StatusRequestTimeout {
			t.Fatalf("expected the original error and HTTP status other than %d, got HTTP %d, err=%v",
				http.StatusRequestTimeout, status, err)
		}
		if cnt := stats.cnt.Load(); cnt != 0 {
			t.Fatalf("%s = %d, want 0 (the callback's error takes precedence)", cos.ErrStreamsInSlowPeerCount, cnt)
		}
	})
}

func rxTestSlowPeerStats(t *testing.T) *rxSlowPeerStats {
	orig := g.tstats
	stats := &rxSlowPeerStats{StatsUpdater: orig}
	g.tstats = stats
	t.Cleanup(func() { g.tstats = orig })
	return stats
}

// send one object in a single HTTP chunk over a raw connection; trickle its payload
// - read: receive callback body
// - return its result and the HTTP status, once the request has ended
func rxTestChunked(t *testing.T, window time.Duration, size, piece int, every time.Duration,
	read func(io.Reader, int) (int64, error)) (int64, int, error) {
	t.Helper()
	type result struct {
		n   int64
		err error
	}
	var (
		resCh   = make(chan result, 1)
		started = make(chan struct{})
		ended   = make(chan struct{})
		name    = "rx-chunked-" + cos.GenTie()
	)
	err := Handle(name, func(_ *ObjHdr, reader io.Reader, err error) error {
		if err != nil {
			return err
		}
		defer FreeRecv(reader)
		rx := &reader.(*objReader).parent.rx
		*rx = newRxtout(rx.body, rx.ctrl, window)
		close(started)
		n, err := read(reader, size)
		resCh <- result{n, err}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := Unhandle(name); err != nil {
			t.Error(err)
		}
	})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		RxAnyStream(w, req)
		close(ended)
	}))
	t.Cleanup(ts.Close)
	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	frame := rxTestFrame("progress", string(make([]byte, size)), false)
	if _, err := fmt.Fprintf(conn, "PUT %s HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n",
		ObjURLPath(name), len(frame)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(frame[:len(frame)-size]); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("did not receive object header")
	}

	stop, done := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(stop); conn.Close(); <-done })
	go func() {
		defer close(done)
		tick := time.NewTicker(every)
		defer tick.Stop()
		for off := len(frame) - size; off < len(frame); off += piece {
			if _, err := conn.Write(frame[off:min(off+piece, len(frame))]); err != nil {
				return
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
		fmt.Fprint(conn, "\r\n0\r\n\r\n")
	}()

	var r result
	select {
	case r = <-resCh:
	case <-time.After(10 * time.Second):
		t.Fatal("read did not return")
	}
	if r.err == nil {
		<-done // let the sender finish the HTTP chunk
	}
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not end")
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return r.n, resp.StatusCode, r.err
}

func rxTestReceived(t *testing.T, received <-chan string, want string) {
	t.Helper()
	select {
	case got := <-received:
		if got != want {
			t.Fatalf("received %q, want %q", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not receive object")
	}
}

func rxTestFrame(name, payload string, usePDU bool) []byte {
	hdr := &ObjHdr{ObjName: name, ObjAttrs: cmn.ObjAttrs{Size: int64(len(payload))}}
	if usePDU {
		hdr.ObjAttrs.Size = SizeUnknown
	}
	buf := make([]byte, 1024)
	end := insObjHeader(buf, hdr, usePDU)
	if !usePDU {
		return append(buf[:end], payload...)
	}
	frame := make([]byte, sizeProtoHdr+len(payload))
	copy(frame[sizeProtoHdr:], payload)
	pdu := &spdu{pdu: pdu{buf: frame, woff: len(frame), last: true}}
	pdu.insHeader()
	return append(buf[:end], frame...)
}

func rxTestHTTP(t *testing.T, timeout time.Duration, enabled, compressed bool, recv RecvObj) (func([]byte), func() int) {
	t.Helper()
	name := "rx-tout-" + cos.GenTie()
	callback := func(hdr *ObjHdr, reader io.Reader, err error) error {
		if enabled && reader != nil {
			// set only this request's bound; drop the deadline armed with the config value
			d := &reader.(*objReader).parent.rx
			*d = newRxtout(d.body, d.ctrl, timeout)
		}
		return recv(hdr, reader, err)
	}
	if err := Handle(name, callback, !enabled /*skipRxTimeout*/); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := Unhandle(name); err != nil {
			t.Error(err)
		}
	})
	ts := httptest.NewServer(http.HandlerFunc(RxAnyStream))
	t.Cleanup(ts.Close)
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close(); _ = pr.Close() })
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, ts.URL+ObjURLPath(name), pr)
	if err != nil {
		t.Fatal(err)
	}
	var writer io.Writer = pw
	var compressor *lz4.Writer
	if compressed {
		req.Header.Set(apc.HdrCompress, apc.LZ4Compression)
		compressor = lz4.NewWriter(pw)
		writer = compressor
	}
	type response struct {
		status int
		err    error
	}
	result := make(chan response, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = pw.Close()
		_ = pr.Close()
		<-done
	})
	go func() {
		defer close(done)
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			result <- response{err: err}
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		result <- response{status: resp.StatusCode}
	}()
	write := func(buf []byte) {
		t.Helper()
		if _, err := io.Copy(writer, bytes.NewReader(buf)); err != nil {
			t.Fatal(err)
		}
		if compressor != nil {
			if err := compressor.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	finish := func() int {
		t.Helper()
		if compressor != nil {
			_ = compressor.Close()
		}
		_ = pw.Close()
		r := <-result
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.status
	}
	return write, finish
}
