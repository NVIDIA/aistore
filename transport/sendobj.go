// Package transport provides long-lived http/tcp connections for intra-cluster communications
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport

import (
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/memsys"

	"github.com/pierrec/lz4/v4"
)

// TODO:
// - short payloads: send header and payload of the same object in one write;
//   do not hold a finished object while reading the next one
// - connect timeout: retry; currently, terminates the stream even though nothing has been sent
//   (`reopen` requires an object in flight; fasthttp.ErrDialTimeout is not a net.Error timeout)
// - closed Rx endpoint replies 200 without reading (see errAlreadyClosedTrname):
//   small objects complete with no error

// object stream & private types
type (
	Stream struct {
		workCh  chan *Obj // send queue (SQ): next object to stream
		cmplCh  chan cmpl // SCQ (note: SQ and SCQ form a FIFO)
		sentCB  SentCB    // to free SGLs, close files, etc. cleanup
		lz4s    *lz4Stream
		sendoff sendoff
		base
		chanFull cos.ChanFull
		finMu    sync.RWMutex // FIN enqueue vs collector channel closure (no object-send locking)
	}
	lz4Stream struct {
		s             *Stream
		zw            *lz4.Writer // orig reader => zw
		sgl           *memsys.SGL // zw => bb => network
		blockMaxSize  int         // *uncompressed* block max size
		frameChecksum bool        // true: checksum lz4 frames
	}
	sendoff struct {
		obj *Obj
		off int64
		ins int // in-send enum
	}
	cmpl struct {
		err error
		obj *Obj
	}
)

// interface guard
// (curerently, a single implementation but keeping it interfaced for possible futures)
var _ streamer = (*Stream)(nil)

///////////////////
// object stream //
///////////////////

// terminate the stream: publish the termination error (errEndOfStream, errStopped, or actual error)
// and return the effective one (first wins)
func (s *Stream) terminate(err error) (actErr error) {
	ok := s.term.err.CompareAndSwap(nil, &err)
	debug.Func(func() { debug.Assert(ok, s.String()) })
	actErr = *s.term.err.Load()

	s.Stop()
	s.cmplCh <- cmpl{} // end of completions

	// notify stream collector to remove stream and close its workCh
	gc.remove(&s.base)

	if s.compressed() {
		s.lz4s.sgl.Free()
		if s.lz4s.zw != nil {
			s.lz4s.zw.Reset(nil)
		}
	}
	return actErr
}

func (s *Stream) initCompression(extra *Extra) {
	s.lz4s = &lz4Stream{}
	s.lz4s.s = s
	s.lz4s.blockMaxSize = int(extra.Config.Transport.LZ4BlockMaxSize)
	s.lz4s.frameChecksum = extra.Config.Transport.LZ4FrameChecksum
	if s.lz4s.blockMaxSize >= memsys.MaxPageSlabSize {
		s.lz4s.sgl = g.mm.NewSGL(memsys.MaxPageSlabSize, memsys.MaxPageSlabSize)
	} else {
		s.lz4s.sgl = g.mm.NewSGL(cos.KiB*64, cos.KiB*64)
	}
}

func (s *Stream) compressed() bool { return s.lz4s != nil }
func (s *Stream) usePDU() bool     { return s.pdu != nil }

func (s *Stream) resetCompression() {
	s.lz4s.sgl.Reset()
	s.lz4s.zw.Reset(nil)
}

func (s *Stream) cmplLoop() {
	for cmpl := range s.cmplCh {
		if cmpl.obj == nil {
			break
		}
		s.doCmpl(cmpl.obj, cmpl.err)
	}
	close(s.cmplDone)
}

// handle the last interrupted transmission and pending SQ/SCQ
func (s *Stream) abortPending(err error, completions bool) {
	for obj := range s.workCh {
		s.doCmpl(obj, err)
	}
	if completions {
		for cmpl := range s.cmplCh {
			if cmpl.obj != nil {
				s.doCmpl(cmpl.obj, cmpl.err)
			}
		}
	}
}

// refcount to invoke the has-been-sent callback only once
// and *always* close the reader (sic!)
func (s *Stream) doCmpl(obj *Obj, err error) {
	var (
		rc    int64
		cbErr = err
	)
	if obj.cmpl != nil && err != nil {
		obj.cmpl.err.CompareAndSwap(nil, new(err)) // allocate only on error
	}

	// Close before decrementing the shared refcount: since each destination closes
	// its own reader _before_ its Dec, rc == 0 implies that every destination reader
	// has been released. (The one exception below is a reader that was already closed.)
	if obj.Reader != nil {
		if err != nil && cmn.IsReaderClosed(err) {
			nlog.Errorf("%s %s: %v", s, obj, err)
		} else {
			cmn.CloseRemote(obj.Reader, obj, 4, cos.ModTransport)
		}
	}

	if obj.cmpl != nil {
		rc = obj.cmpl.refs.Dec()
		debug.Assert(rc >= 0)
		if rc == 0 {
			// last destination: every other one has already stored its error
			// (CAS strictly precedes Dec) - the load below must observe any stored error
			if perr := obj.cmpl.err.Load(); perr != nil {
				cbErr = *perr
			}
		}
	}

	// SCQ completion callback
	if rc == 0 {
		if obj.SentCB != nil {
			obj.SentCB(&obj.Hdr, obj.Reader, obj.CmplArg, cbErr)
		} else if s.sentCB != nil {
			s.sentCB(&obj.Hdr, obj.Reader, obj.CmplArg, cbErr)
		}
	}
	freeSend(obj)
}

// Retry is currently only safe if we haven't sent any bytes yet
// (neither header nor data).
// Once any bytes are on the wire, the receiver may have partial state and we'd
// need protocol-level reset/rewind to safely retry.
func (s *Stream) reopen() bool {
	return s.sendoff.off == 0 && s.sendoff.ins == inHdr
}

func (s *Stream) doRequest() error {
	s.numCur, s.sizeCur = 0, 0
	if !s.compressed() {
		return s.doPlain(s)
	}
	s.lz4s.sgl.Reset()
	if s.lz4s.zw == nil {
		s.lz4s.zw = lz4.NewWriter(s.lz4s.sgl)
	} else {
		s.lz4s.zw.Reset(s.lz4s.sgl)
	}

	err := s.lz4s.zw.Apply(
		lz4.BlockChecksumOption(false),
		lz4.ChecksumOption(s.lz4s.frameChecksum),
		lz4.BlockSizeOption(lz4.BlockSize(s.lz4s.blockMaxSize)),
	)
	debug.AssertNoErr(err)

	return s.doCmpr(s.lz4s)
}

// as io.Reader
func (s *Stream) Read(b []byte) (n int, err error) {
	s.time.inSend.Store(true) // for collector to delay cleanup
	switch s.sendoff.ins {
	case inData:
		obj := s.sendoff.obj
		if !obj.IsHeaderOnly() {
			return s.sendData(b)
		}
		if obj.Hdr.isFin() {
			return 0, io.EOF
		}
		s.eoObj(nil)
	case inPDU:
		for !s.pdu.done {
			err = s.pdu.readFrom(&s.sendoff)
			switch err {
			case nil, io.EOF:
			default:
				return 0, err
			}
			if s.pdu.done {
				// validate the final sized frame before sending any of it
				obj := s.sendoff.obj
				if s.pdu.last && !obj.IsUnsized() {
					if off := s.sendoff.off + int64(s.pdu.plength()); off != obj.Size() {
						return 0, s.errSize(obj, off)
					}
				}
				s.pdu.insHeader()
				break
			}
		}
		if s.pdu.rlength() > 0 {
			n = s.sendPDU(b)
			if s.pdu.rlength() == 0 {
				s.sendoff.off += int64(s.pdu.slength())
				if s.pdu.last {
					s.eoObj(nil)
				}
				s.pdu.reset()
			}
		}
		return n, nil
	case inHdr:
		return s.sendHdr(b)
	}
repeat:
	select {
	case obj, ok := <-s.workCh: // next object OR idle tick
		if !ok {
			err := fmt.Errorf("%s closed prior to stopping", s)
			nlog.Warningln(err)
			return 0, err
		}
		if obj.Hdr.isIdleTick() {
			if len(s.workCh) > 0 {
				goto repeat
			}
			return s.deactivate()
		}
		l := insObjHeader(s.maxhdr, &obj.Hdr, s.usePDU())
		s.header = s.maxhdr[:l]
		s.sendoff = sendoff{obj: obj, ins: inHdr}
		return s.sendHdr(b)
	case <-s.stopCh.Listen():
		if cmn.Rom.V(5, cos.ModTransport) {
			nlog.Infoln(s.String(), "stopped [", s.numCur, "]")
		}
		return 0, io.EOF
	}
}

func (s *Stream) sendHdr(b []byte) (n int, err error) {
	n = copy(b, s.header[s.sendoff.off:])
	s.sendoff.off += int64(n)
	if s.sendoff.off < int64(len(s.header)) {
		return
	}
	debug.Assert(s.sendoff.off == int64(len(s.header)))

	obj := s.sendoff.obj
	if s.usePDU() && !obj.IsHeaderOnly() {
		s.sendoff.ins = inPDU
	} else {
		s.sendoff.ins = inData
	}
	if cmn.Rom.V(5, cos.ModTransport) && s.numCur&0x3f == 2 {
		nlog.Infoln(s.String(), obj.Hdr.Cname(), "[", s.numCur, "]")
	}
	s.sendoff.off = 0
	if obj.Hdr.isFin() {
		err = io.EOF
		s.lastCh.Close()
	}
	return
}

// send exactly the header-declared size, or fail the request
// - excess bytes would break the framing (receiver parses them as the next header)
// - detect excess bytes returned by this read; never probe EOF with another read
// - no debug.Assert: TestSendSizeMismatch exercises this path in debug builds
func (s *Stream) sendData(b []byte) (int, error) {
	var (
		obj     = s.sendoff.obj
		objSize = obj.Size()
		rem     = objSize - s.sendoff.off
	)
	if int64(len(b)) > rem {
		b = b[:rem+1]
	}
	n, err := obj.Reader.Read(b)
	switch {
	case int64(n) > rem:
		return 0, s.errSize(obj, s.sendoff.off+int64(n))
	case err != nil && err != io.EOF:
		return 0, err
	}
	s.sendoff.off += int64(n)
	if s.sendoff.off == objSize {
		s.eoObj(nil)
		return n, nil
	}
	if err == io.EOF {
		return 0, s.errSize(obj, s.sendoff.off)
	}
	return n, nil
}

// sized object: payload does not match the header-declared size
// (return any error but io.EOF, to have the HTTP client abort the request)
func (s *Stream) errSize(obj *Obj, read int64) error {
	if read < obj.Size() {
		return fmt.Errorf("%s: %s size mismatch: read %d, size %d: %w", s, obj, read, obj.Size(), io.ErrUnexpectedEOF)
	}
	return fmt.Errorf("%s: %s size mismatch: read %d, size %d", s, obj, read, obj.Size())
}

func (s *Stream) sendPDU(b []byte) (n int) {
	n = s.pdu.read(b)
	return
}

// end-of-object:
// - update stats, reset idle timeout, and post completion
// - note that reader.Close() is done by `doCmpl`
func (s *Stream) eoObj(err error) {
	obj := s.sendoff.obj
	objSize := obj.Size()
	if obj.IsUnsized() {
		objSize = s.sendoff.off
	}
	s.sizeCur += s.sendoff.off
	if err != nil {
		goto exit
	}
	if s.sendoff.off != objSize {
		err = fmt.Errorf("%s: %s offset %d != size", s, obj, s.sendoff.off)
		goto exit
	}
	// this stream stats
	s.numCur++
	if cmn.Rom.V(5, cos.ModTransport) && s.numCur&0x3f == 3 {
		nlog.Infoln(s.String(), obj.Hdr.Cname(), "[", s.numCur, "]")
	}

	// stream Tx stats: data only
	debug.AssertFunc(func() bool { return !obj.Hdr.IsControl() || (objSize == 0 && obj.Hdr.ObjAttrs.Size == 0) })
	if !obj.Hdr.IsControl() {
		g.tstats.Inc(cos.StreamsOutObjCount)
		g.tstats.Add(cos.StreamsOutObjSize, objSize) // actual size
	}
exit:
	if err != nil {
		nlog.Errorln(err)
	}

	s.postCmpl(err)
}

// transfer ownership of the original object to the completion queue
func (s *Stream) postCmpl(err error) {
	obj := s.sendoff.obj
	s.sendoff = sendoff{ins: inEOB}
	s.cmplCh <- cmpl{err, obj}
}

func (s *Stream) dryrun() {
	var (
		body = io.NopCloser(s)
		h    = &handler{trname: s.trname}
		it   = iterator{
			handler: h,
			body:    body,
			hbuf:    make([]byte, cmn.DfltTransportHeader),
			loghdr:  s.String(),
		}
	)
	for {
		hlen, flags, err := it.nextProtoHdr()
		if err == io.EOF {
			break
		}
		debug.AssertNoErr(err)
		debug.Assert(flags&msgFl == 0)
		obj, err := it.nextObj(hlen)
		if obj != nil {
			cos.DrainReader(obj) // TODO: recycle `objReader` here
			continue
		}
		if err != nil {
			break
		}
	}
}

func (s *Stream) errCmpl(err error) {
	if obj := s.sendoff.obj; obj != nil && !obj.Hdr.isFin() {
		s.postCmpl(err)
	}
}

// gc: drain terminated stream
func (s *Stream) drain(err error) {
	for {
		select {
		case obj, ok := <-s.workCh:
			if ok {
				s.doCmpl(obj, err)
			}
		default:
			return
		}
	}
}

// gc:
func (s *Stream) closeAndFree() {
	s.finMu.Lock()
	close(s.workCh)
	close(s.cmplCh)
	s.finMu.Unlock()

	g.mm.Free(s.maxhdr)
	if s.pdu != nil {
		s.pdu.free(g.mm)
	}
}

// gc: post idle tick if idle
func (s *Stream) idleTick() {
	if len(s.workCh) == 0 && s.sessST.CAS(active, inactive) {
		s.workCh <- &Obj{Hdr: ObjHdr{Opcode: opcIdleTick}}
		if cmn.Rom.V(5, cos.ModTransport) {
			nlog.Infoln(s.String(), "active => inactive")
		}
	}
}

///////////////
// lz4Stream //
///////////////

func (lz4s *lz4Stream) Read(b []byte) (n int, err error) {
	var (
		sendoff = &lz4s.s.sendoff
		last    = sendoff.obj != nil && sendoff.obj.Hdr.isFin()
		retry   = maxInReadRetries // insist on returning n > 0 (note that lz4 compresses /blocks/)
	)
	if lz4s.sgl.Len() > 0 {
		lz4s.zw.Flush()
		n, err = lz4s.sgl.Read(b)
		if err == io.EOF { // reusing/rewinding this buf multiple times
			err = nil
		}
		goto ex
	}
re:
	n, err = lz4s.s.Read(b)
	if err != nil && err != io.EOF {
		return 0, err // fail the request without flushing partial compressed data
	}
	_, _ = lz4s.zw.Write(b[:n])
	if last {
		lz4s.zw.Flush()
		retry = 0
	} else if lz4s.s.sendoff.ins == inEOB || err != nil {
		lz4s.zw.Flush()
		retry = 0
	}
	n, _ = lz4s.sgl.Read(b)
	if n == 0 {
		if retry > 0 {
			retry--
			runtime.Gosched()
			goto re
		}
		lz4s.zw.Flush()
		n, _ = lz4s.sgl.Read(b)
	}
ex:
	if lz4s.sgl.Len() == 0 {
		lz4s.sgl.Reset()
	}
	if last && err == nil {
		err = io.EOF
	}
	return n, err
}
