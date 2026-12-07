// Package transport provides long-lived http/tcp connections for intra-cluster communications
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"runtime"
	"strconv"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/memsys"

	"github.com/pierrec/lz4/v4"
)

// TODO:
// - see "amend all callers" below
// - err.IsBenign()

// private types
type (
	handler struct {
		rxObj         RecvObj
		trname        string
		skipRxTimeout bool // see Handle
	}
	iterator struct {
		handler *handler
		// read chain, bottom up: request body, Rx timeout (optional), lz4 (optional)
		body io.Reader // top of the chain
		rx   rxtout    // enabled when rx.ctrl != nil
		lz4  *lz4.Reader
		// current object
		hbuf []byte
		prev ObjHdr // previous header on this stream; best-effort string-reuse source
		pdu  *rpdu
		off  int64 // current object offset, valid after reader recycle
		// logging
		sid    string
		loghdr string
	}
	objReader struct {
		body   io.Reader
		pdu    *rpdu
		parent *iterator
		hdr    ObjHdr
	}
)

type (
	rdeadliner interface {
		SetReadDeadline(time.Time) error // *http.response, *http.ResponseController
	}
	// Rx timeout: request body with one lazily refreshed read deadline for the entire request
	// (headers, PDU framing, payload); see README.md#stream-lifecycle-and-read-deadlines
	rxtout struct {
		body     io.Reader // http.Request.Body
		ctrl     rdeadliner
		err      error         // sticky (non-EOF) read error
		deadline time.Time     // current read deadline
		tout     time.Duration // window (see cmn.TransportConf.RxTimeout)
		size     int           // renewal size: max bytes per read (see newRxtout)
	}
)

// global
var (
	nextSessionID atomic.Int64 // next unique session ID
)

// main Rx objects
func RxAnyStream(w http.ResponseWriter, r *http.Request) {
	var (
		trname = path.Base(r.URL.Path)
		mm     = memsys.PageMM()
	)
	// Rx handler
	h, err := oget(trname)
	if err != nil {
		//
		//  Try reading `nextProtoHdr` containing transport.ObjHdr -
		//  that's because low-level `Stream.Fin` (sending graceful `opcFin`)
		//  could be the cause for `errUnknownTrname` and `errAlreadyClosedTrname`.
		//  Secondly, `errAlreadyClosedTrname` is considered benign, attributed
		//  to xaction abort and such - the fact that'd be difficult to confirm
		//  at the lowest level (and with no handler and its rxObj cb).
		//
		if _, ok := err.(*errAlreadyClosedTrname); ok {
			if cmn.Rom.V(5, cos.ModTransport) {
				nlog.Errorln(trname, "err:", err)
			}
		} else {
			cmn.WriteErr(w, r, err, 0)
		}
		return
	}

	// intra-cluster security
	if g.verify != nil {
		sessID, err := strconv.ParseInt(r.Header.Get(apc.HdrSessID), 10, 64)
		if err != nil {
			cmn.WriteErr(w, r, err, http.StatusBadRequest)
			return
		}
		senderID := r.Header.Get(apc.HdrSenderID)
		if err := g.verify(trname, sessID, senderID, r); err != nil {
			cmn.WriteErr(w, r, err, http.StatusForbidden)
			return
		}
	}

	var (
		config = cmn.GCO.Get()
		it     = &iterator{handler: h, sid: r.Header.Get(apc.HdrSenderID)}
	)
	debug.Assert(config.Transport.IdleTeardown > 0, "invalid config ", config.Transport)
	it.initBody(w, r)
	it.hbuf, _ = mm.AllocSize(_sizeHdr(config, 0))
	it.loghdr = _loghdr(h.trname, it.sid, core.T.SID(), false /*transmit*/, it.lz4 != nil)

	// receive loop (until eof or error)
	err = it.rxloop(mm)
	it.cleanup(mm)

	switch {
	case cos.IsOkEOF(err):
	case cmn.IsErrSlowSendingPeer(err): // (not it.rx.err - an earlier callback error takes precedence)
		it.slowPeer(err)
		cmn.WriteErr(w, r, err, http.StatusRequestTimeout, 1 /*silent*/)
	default:
		cmn.WriteErr(w, r, err)
	}
}

////////////////
// Rx handler //
////////////////

// begin t2t session
func (h *handler) recv(hdr *ObjHdr, objReader io.Reader, err error) error {
	return h.rxObj(hdr, objReader, err)
}

//////////////////////////////////
// next(obj, msg, pdu) iterator //
//////////////////////////////////

// build the read chain, bottom up: request body, Rx timeout (optional), lz4 (optional)
func (it *iterator) initBody(w http.ResponseWriter, r *http.Request) {
	it.body = r.Body
	if tout := cmn.Rom.RxTimeout(); !it.handler.skipRxTimeout && tout > 0 {
		it.initRx(w, r.Body, tout)
	}
	if compressionType := r.Header.Get(apc.HdrCompress); compressionType != "" {
		debug.Assert(compressionType == apc.LZ4Compression)
		it.lz4 = lz4.NewReader(it.body)
		it.body = it.lz4
	}
}

// initial read deadline: one window (compare w/ ais/tgtobj.go initWdl)
// - net/http resets the read deadline for the next request (keep-alive safe)
// - not supported (wrapped writer w/o Unwrap(), test recorder): proceed w/o Rx timeout
func (it *iterator) initRx(w http.ResponseWriter, body io.Reader, tout time.Duration) {
	// *http.response implements it directly - no allocation; otherwise, ResponseController to unwrap
	rd, ok := w.(rdeadliner)
	if !ok {
		rd = http.NewResponseController(w)
	}
	rx := newRxtout(body, rd, tout)
	if err := rx.renew(time.Now()); err != nil {
		return
	}
	it.rx = rx
	it.body = &it.rx
}

func (it *iterator) cleanup(mm *memsys.MMSA) {
	if it.lz4 != nil {
		it.lz4.Reset(nil)
	}
	if it.pdu != nil {
		it.pdu.free(mm)
	}
	mm.Free(it.hbuf)
}

func (it *iterator) Read(p []byte) (n int, err error) { return it.body.Read(p) }

// peer sending below minimum transfer rate: count and (sparsely) log
func (it *iterator) slowPeer(err error) {
	g.tstats.Inc(cos.ErrStreamsInSlowPeerCount)
	cos.SparseWarn(cmn.Rom.V(5, cos.ModTransport), g.tstats.Get(cos.ErrStreamsInSlowPeerCount), "(receive)", it.loghdr, "err:", err)
}

func (it *iterator) rxloop(mm *memsys.MMSA) (err error) {
	for err == nil {
		var (
			flags uint64
			hlen  int
		)
		hlen, flags, err = it.nextProtoHdr()

		// Protocol header read - first line of defense for transport errors.
		// Note that io.EOF from sender's Stream.Fin() (opcFin) is normal termination
		// (hence, cos.IsOkEOF() filter below).
		//
		// We do call recv() for all other errors (connection reset, malformed headers,
		// unexpected EOF, etc.) so receivers can see and handle transport failures.
		//
		// Compare w/ recv() callbacks below that handle object-header and object-payload
		// level errors.

		if err != nil {
			if !cos.IsOkEOF(err) { //
				if errCb := it.handler.recv(&ObjHdr{SID: it.sid}, nil, err); errCb != nil {
					err = errCb
				}
			}
			break
		}
		if hlen <= 0 {
			// object frames always carry a non-empty header; cf. zero-length
			// last PDU, which never reaches here
			err = it.newErr(nil, sbrObjHdrInvalid, "hlen="+strconv.Itoa(hlen))
			break
		}
		if hlen > cap(it.hbuf) {
			if hlen > cmn.MaxTransportHeader {
				err = it.newErr(err, sbrProtoHdrTooLong, fmt.Sprintf("%d>%d", hlen, cmn.MaxTransportHeader))
				break
			}
			// grow
			nlog.Warningf("%s: header length %d exceeds the current buffer %d", it.loghdr, hlen, cap(it.hbuf))
			mm.Free(it.hbuf)
			it.hbuf, _ = mm.AllocSize(min(int64(hlen)<<1, cmn.MaxTransportHeader))
		}

		debug.Assert(flags&msgFl == 0) //  messaging: not used, removed
		if flags&pduStreamFl != 0 {
			if it.pdu == nil {
				pbuf, _ := mm.AllocSize(maxSizePDU)
				it.pdu = newRecvPDU(it, pbuf)
			} else {
				it.pdu.reset()
			}
		}
		err = it.rxObj(hlen)
	}

	return err
}

func (it *iterator) rxObj(hlen int) (err error) {
	var (
		obj *objReader
		h   = it.handler
	)
	obj, err = it.nextObj(hlen)
	if obj != nil {
		if !obj.hdr.IsHeaderOnly() {
			obj.pdu = it.pdu
		}
		err = eofOK(err)

		var (
			size    = obj.hdr.ObjAttrs.Size
			pdu     = obj.pdu
			control = obj.hdr.IsControl() // callback may recycle obj
		)
		// (the callback may have discarded the read error)
		if errCb := h.recv(&obj.hdr, obj, err); errCb != nil {
			err = errCb
		} else if pdu != nil && pdu.err != nil {
			err = pdu.err
		} else if it.rx.err != nil {
			err = it.newErr(it.rx.err, sbrObjData, "payload read")
		}
		debug.DeadBeefSmall(it.hbuf[:hlen])

		// stream Rx stats: data only
		if err == nil && !control {
			g.tstats.Inc(cos.StreamsInObjCount) // stats/target_stats.go

			if size < 0 {
				debug.Assert(size == SizeUnknown)
				size = it.off
			}
			g.tstats.Add(cos.StreamsInObjSize, size)
		}
	} else if err != nil && err != io.EOF {
		if errCb := h.recv(&ObjHdr{SID: it.sid}, nil, err); errCb != nil {
			err = errCb
		}
	}
	return err
}

func eofOK(err error) error {
	if err == io.EOF {
		err = nil
	}
	return err
}

// nextProtoHdr receives and handles 16 bytes of the protocol header (not to confuse with transport.Obj.Hdr)
// returns:
// - hlen: header length for transport.Obj (and formerly, message length for transport.Msg)
// - flags: msgFl | pduFl | pduLastFl | pduStreamFl
// - error
func (it *iterator) nextProtoHdr() (int, uint64, error) {
	n, err := io.ReadFull(it, it.hbuf[:sizeProtoHdr])
	if err != nil {
		switch {
		case cos.IsOkEOF(err):
			debug.Assertf(n == 0, "ReadFull returns EOF iff n == 0 (%v, %d)", err, n)
			// ok
		case errors.Is(err, io.ErrUnexpectedEOF):
			err = it.newErr(io.ErrUnexpectedEOF, sbrProtoHdr, "n="+strconv.Itoa(n))
		default:
			err = it.newErr(err, sbrProtoHdr, "n="+strconv.Itoa(n))
		}
		return 0, 0, err
	}
	debug.Assert(n == sizeProtoHdr, n, " vs ", sizeProtoHdr)
	// extract and validate hlen
	return it.extProtoHdr(it.hbuf)
}

func (it *iterator) nextObj(hlen int) (*objReader, error) {
	n, err := io.ReadFull(it, it.hbuf[:hlen])
	if err != nil {
		// EOF is never ok here (compare w/ pdu.readHdr)
		if cos.IsAnyEOF(err) {
			err = io.ErrUnexpectedEOF
		}
		return nil, it.newErr(err, sbrObjHdrTooShort, fmt.Sprintf("%d<%d", n, hlen))
	}
	debug.Assert(hlen > 0 && n == hlen, n, " vs ", hlen)
	hdr, errParse := extObjHeader(it.hbuf, hlen, &it.prev)
	if errParse != nil {
		return nil, it.newErr(errParse, sbrObjHdrInvalid, "hlen="+strconv.Itoa(hlen))
	}
	if hdr.isFin() {
		return nil, io.EOF
	}

	it.prev = hdr
	it.prev.Opaque = nil

	obj := allocRecv()
	obj.body, obj.hdr, obj.parent = it.body, hdr, it
	it.off = 0 // new object (see also Stream.dryrun)
	return obj, nil
}

func (it *iterator) newErr(err error, code, ctx string) error {
	return &ErrSBR{
		err:    err,
		loghdr: it.loghdr,
		sid:    it.sid,
		code:   code,
		ctx:    ctx,
		ts:     mono.NanoTime(),
	}
}

///////////////
// objReader //
///////////////

func (obj *objReader) Read(b []byte) (n int, err error) {
	if obj.pdu != nil {
		return obj.readPDU(b)
	}
	debug.AssertFunc(func() bool { return obj.Size() >= 0 })

	it := obj.parent
	rem := obj.Size() - it.off
	if rem < int64(len(b)) && rem >= 0 {
		b = b[:int(rem)]
	}

	n, err = obj.body.Read(b)
	it.off += int64(n)

	switch err {
	case nil:
		if it.off >= obj.Size() {
			// ok (w/ EOF to the caller)
			err = io.EOF
		}
	case io.EOF:
		// premature EOF
		if it.off != obj.Size() {
			err = it.newErr(io.ErrUnexpectedEOF, sbrObjDataEOF, obj.String())
		}
	default:
		// ditto, w/ error
		if it.off < obj.Size() {
			err = it.newErr(err, sbrObjDataSize, obj.String())
		} else {
			err = it.newErr(err, sbrObjData, obj.String())
		}
	}
	return n, err
}

func (obj *objReader) String() string {
	return fmt.Sprintf("%s(size=%d)", obj.hdr.Cname(), obj.Size())
}

func (obj *objReader) Size() int64     { return obj.hdr.ObjSize() }
func (obj *objReader) IsUnsized() bool { return obj.hdr.IsUnsized() }

//
// pduReader
//

func (obj *objReader) readPDU(b []byte) (n int, err error) {
	pdu, it := obj.pdu, obj.parent
	if pdu.err != nil {
		return 0, pdu.err
	}
	if pdu.woff == 0 {
		if pdu.err = pdu.readHdr(); pdu.err != nil {
			return 0, pdu.err
		}
		// reject invalid sized frames before exposing their payload
		if !obj.IsUnsized() {
			off := it.off + int64(pdu.plen)
			if off > obj.Size() || (pdu.last && off != obj.Size()) {
				pdu.err = it.newErr(io.ErrUnexpectedEOF, sbrPDUDataSize, obj.String())
				return 0, pdu.err
			}
		}
	}
	for !pdu.done {
		if _, err = pdu.readFrom(); err != nil {
			pdu.err = it.newErr(err, sbrPDUData, obj.String())
			break
		}
		if !pdu.done {
			runtime.Gosched()
		}
	}
	n = pdu.read(b)
	it.off += int64(n)

	if pdu.err != nil {
		return n, pdu.err
	}
	if pdu.rlength() == 0 {
		if pdu.last {
			err = io.EOF
			if obj.IsUnsized() {
				obj.hdr.ObjAttrs.Size = it.off
			}
		} else {
			pdu.reset()
		}
	}
	return n, err
}

// DrainAndFreeReader:
// 1) reads and discards all the data from `r` - the `objReader`;
// 2) frees this objReader back to the `recvPool`.
// As such, this function is intended for usage only and exclusively by
// `transport.RecvObj` implementations.
func DrainAndFreeReader(r io.Reader) {
	if r == nil {
		return
	}
	obj, ok := r.(*objReader)
	debug.Assert(ok)
	if obj.body != nil && !obj.hdr.IsHeaderOnly() {
		cos.DrainReader(obj)
	}
	FreeRecv(obj)
}

////////////
// rxtout //
////////////

// a blocked read gets at least 2/3 of the window (see Read); one read collects at most
// the renewal size for that time => minimum transfer rate cmn.XferMinRate, until clamped
// (lower layers, e.g. HTTP chunked decoding and TLS records, may assemble a read
// from many socket reads under one deadline)
func newRxtout(body io.Reader, ctrl rdeadliner, tout time.Duration) rxtout {
	// no GET-specific 1MiB floor (rounding up would require a higher rate)
	size := int64((tout - tout/3).Seconds() * cmn.XferMinRate)
	return rxtout{body: body, ctrl: ctrl, tout: tout, size: int(cos.ClampI64(size, 1, cmn.XferMaxRenew))}
}

// refresh the read deadline lazily (compare w/ x-moss write deadline; compare with GET minimum transfer rate)
// - an expired, unobserved deadline can be refreshed (HTTP/1.1, net.Conn)
// - local processing between reads therefore does not fail the next read
// - a blocked read gets at least 2/3 of tout (see cmn.TransportConf.RxTimeout)
func (r *rxtout) Read(p []byte) (n int, err error) {
	if r.err != nil {
		return 0, r.err
	}
	// refresh when less than 2/3 of the window remains (a zero deadline is always refreshed)
	if now := time.Now(); r.deadline.Sub(now) < r.tout-r.tout/3 {
		if err = r.renew(now); err != nil {
			r.err = err // e.g., connection closed (compare w/ ais/tgtobj.go wdlWriter)
			return 0, err
		}
	}
	if len(p) > r.size {
		p = p[:r.size]
	}
	n, err = r.body.Read(p)
	if err != nil && err != io.EOF {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			err = cmn.NewErrSlowSendingPeer(err, r.tout, int64(r.size))
		}
		r.err = err
	}
	return n, err
}

func (r *rxtout) renew(now time.Time) error {
	deadline := now.Add(r.tout)
	if err := r.ctrl.SetReadDeadline(deadline); err != nil {
		return err
	}
	r.deadline = deadline
	return nil
}
