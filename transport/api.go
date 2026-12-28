// Package transport provides long-lived http/tcp connections for intra-cluster communications
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport

import (
	"context"
	"io"
	ratomic "sync/atomic"
	"time"
	"unsafe"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/memsys"
)

///////////////////
// object stream //
///////////////////

const (
	SizeUnknown = cos.ContentLengthUnknown // -1: obj size unknown (not set)

	dfltSizePDU = memsys.DefaultBufSize
	maxSizePDU  = memsys.MaxPageSlabSize

	// see also: cmn/config for (max, default) transport header sizes
)

const sizeofh = int(unsafe.Sizeof(Obj{}))

// ObjHdr represents the transport header passed to recv callbacks.
//
// NOTE:
//   - received *ObjHdr is part of the mem-pooled objReader (see FreeRecv)
//   - ObjHdr.Opaque aliases a temporary buffer (`it.hbuf`) reused on the next iteration of RxAnyStream
//   - string fields (ObjName, Bck.Name, etc.) do not alias any of the above - can be retained as is
//
// Therefore:
//
//   • DO NOT retain *ObjHdr or its Opaque beyond the recv() call
//   • DO NOT pass *ObjHdr to goroutines
//   • DO NOT store *ObjHdr in long-lived structures
//
// Correct usage: consume ObjHdr synchronously and inline inside the recv() callback.

type (
	// object-sent callback that has the following signature can optionally be defined on a:
	// a) per-stream basis (via NewStream constructor - see Extra struct above)
	// b) for a given object that is being sent (for instance, to support a call-per-batch semantics)
	// Naturally, object callback "overrides" the per-stream one: when object callback is defined
	// (i.e., non-nil), the stream callback is ignored/skipped.
	// NOTE: if defined, the callback executes asynchronously as far as the sending part is concerned
	SentCB func(*ObjHdr, io.ReadCloser, any, error)

	// scope: stream
	// flow: connection dead => terminate => TermedCB => [reconnect() => fresh stream to same peer]
	TermedCB func(dstID string, err error)

	// usage and scope:
	// - entire stream's lifetime (all Send() calls)
	// - additional stream control
	// - global or optional params (to override defaults)
	Parent struct {
		Xact     core.Xact // sender ID; abort
		SentCB   SentCB    // to free SGLs, close files, etc. cleanup
		TermedCB TermedCB  // when err-ed
	}
	Extra struct {
		Parent       *Parent
		Config       *cmn.Config   // (to optimize-out GCO.Get())
		Smap         *meta.Smap    // (e.g., when caller already has the current Smap and used it to make decisions)
		Compression  string        // see CompressAlways, etc. enum
		XactBurst    int           // parent xaction work chan cap (optional)
		Burst        int           // this stream's burst capacity (may indirectly relate to the above)
		SbundleMult  int           // so-many TCP connections per Rx endpoint, with round-robin
		SizePDU      int32         // NOTE: 0(zero): no PDUs; must be <= `maxSizePDU`; unknown size _requires_ PDUs
		MaxHdrSize   int32         // overrides config.Transport.MaxHeaderSize
		IdleTeardown time.Duration // when exceeded, causes PUT to terminate (and to renew upon the very next send)
	}

	// _object_ header (not to confuse w/ objects in buckets)
	ObjHdr struct {
		Bck      cmn.Bck
		ObjName  string
		SID      string       // sender node ID
		Demux    string       // for shared data mover(s), to demux on the receive side
		Opaque   []byte       // custom control (optional)
		ObjAttrs cmn.ObjAttrs // attributes/metadata of the object that's being transmitted
		Opcode   int          // (see reserved range above)
	}
	// object to transmit
	// NOTE caller's responsibility: must ensure Reader cannot block indefinitely
	// (Stream.Stop does not interrupt an in-flight Read, and Stream.Close is called upon completion)
	Obj struct {
		Reader  io.ReadCloser // reader (to read the object, and close when done)
		CmplArg any           // optional context passed to the SentCB callback
		SentCB  SentCB        // called when the last byte is sent _or_ when the stream terminates (see term.reason)
		cmpl    *sendCmpl     // shared send-completion state for multi-destination sends
		Hdr     ObjHdr
	}
	sendCmpl struct {
		refs atomic.Int64
		err  ratomic.Pointer[error]
	}

	// stream collector
	StreamCollector struct{}

	// Rx callbacks
	RecvObj func(hdr *ObjHdr, objReader io.Reader, err error) error
)

// shared data mover (SDM)
type (
	Receiver interface {
		ID() string
		RecvObj(hdr *ObjHdr, objReader io.Reader, err error) error // Rx callback above
	}
)

///////////////////
// object stream //
///////////////////

func NewObjStream(client Client, dstURL, dstID string, extra *Extra) (s *Stream) {
	// caller is expected to provide:
	debug.Assert(extra != nil)
	debug.Assert(extra.Config != nil)
	debug.Assert(extra.Config.Transport.Burst > 0)

	s = &Stream{}
	s.initBase(client, dstURL, dstID, extra)
	s.base.streamer = s
	if extra.Parent != nil {
		s.sentCB = extra.Parent.SentCB
	}
	if extra.Compressed() {
		s.initCompression(extra)
	}
	debug.AssertFunc(func() bool { return s.usePDU() == extra.UsePDU() })

	burst := cos.NonZero(extra.Burst, extra.Config.Transport.Burst)
	if burst <= 0 {
		burst = cmn.TransportBurstMin // defensive; assert above
	}
	s.workCh = make(chan *Obj, burst) // Send Queue (SQ)
	s.cmplCh = make(chan cmpl, burst) // Send Completion Queue (SCQ)

	go s.sendLoop(extra.Config, dryrun()) // handle SQ
	go s.cmplLoop()                       // handle SCQ

	gc.add(&s.base)
	return
}

// Asynchronously send an object (transport.Obj) defined by its header and its reader.
//
// The sending pipeline is implemented as a pair (SQ, SCQ) where the former is a send
// queue realized as workCh, and the latter is a send completion queue (cmplCh).
// Together SQ and SCQ form a FIFO.
//
//   - header-only objects are supported; when there's no data to send (that is,
//     when the header's Dsize field is set to zero), the reader is not required and the
//     corresponding argument in Send() can be set to nil.
//   - object reader is *always* closed irrespectively of whether the Send() succeeds
//     or fails. On success, if send-completion (SentCB) callback is provided
//     (i.e., non-nil), the closing is done by doCmpl().
//   - optional reference counting is also done by (and in) the doCmpl, so that the
//     SentCB gets called if and only when the refcount (if provided i.e., non-nil)
//     reaches zero.
//   - for every transmission of every object there's always an doCmpl() completion
//     (with its refcounting and reader-closing). This holds true in all cases including
//     network errors that may cause sudden and instant termination of the underlying
//     stream(s).
//   - transport takes ownership of `obj` itself - not just of its reader.
//
// Callers must not access `obj` after calling Send, including when Send returns an error.
func (s *Stream) Send(obj *Obj) (err error) {
	debug.Assertf(len(obj.Hdr.Opaque) < len(s.maxhdr)-sizeofh, "(%d, %d)", len(obj.Hdr.Opaque), len(s.maxhdr))
	debug.Assert(!obj.IsUnsized() || s.usePDU(), "expecting PDUs for unsized")

	if err = s.startSend(obj); err != nil {
		s.doCmpl(obj, err) // take a shortcut
		return
	}

	l, c := len(s.workCh), cap(s.workCh)
	s.chanFull.Check(l, c)

	s.workCh <- obj

	return
}

// finish the stream and return its terminal error, if any
func (s *Stream) Fin() error {
	return s.FinContext(context.Background())
}

// ctx bounds both enqueueing FIN and draining the stream
func (s *Stream) FinContext(ctx context.Context) error {
	s.finMu.RLock()
	if !s.IsTerminated() {
		fin := &Obj{Hdr: ObjHdr{Opcode: opcFin}}
		if err := s.startSend(fin); err == nil {
			select {
			case s.workCh <- fin:
			case <-s.stopCh.Listen():
			case <-ctx.Done():
				s.finMu.RUnlock()
				return s.finCanceled(ctx.Err())
			}
		}
	}
	s.finMu.RUnlock()
	select {
	case <-s.finCh:
	case <-ctx.Done():
		return s.finCanceled(ctx.Err())
	}
	if err := s.TermInfo(); err != errEndOfStream {
		return err
	}
	return nil
}

// preserve a known failure even if cleanup outlasts the caller's deadline
func (s *Stream) finCanceled(cause error) error {
	perr := s.term.err.Load()
	if perr == nil {
		s.Stop()
		return cause
	}
	if err := *perr; err != errEndOfStream {
		return err
	}
	select {
	case <-s.finCh:
		return nil
	default:
		return cause
	}
}

//////////////////////
// receive-side API //
//////////////////////

// register a receive endpoint; bound stalled reads unless explicitly skipped
// see README.md#stream-lifecycle-and-read-deadlines
func Handle(trname string, rxObj RecvObj, skipRxTimeout ...bool) error {
	h := &handler{trname: trname, rxObj: rxObj}
	if len(skipRxTimeout) > 0 {
		h.skipRxTimeout = skipRxTimeout[0]
	}
	return oput(trname, h)
}

func Unhandle(trname string) error { return odel(trname) }

////////////////////
// stats and misc //
////////////////////

func ObjURLPath(trname string) string { return _urlPath(apc.ObjStream, trname) }

func _urlPath(endp, trname string) string {
	if trname == "" {
		return cos.JoinW0(apc.Version, endp)
	}
	return cos.JoinW0(apc.Version, endp, trname)
}
