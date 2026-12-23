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
	"net/url"
	"os"
	"path"
	"runtime"
	"strconv"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
)

// stream TCP/HTTP session: inactive <=> active transitions
const (
	inactive = iota
	active
)

// in-send states
const (
	inHdr = iota + 1
	inPDU
	inData
	inEOB
)

const (
	maxInReadRetries = 64 // Tx: lz4 stream read; Rx: partial object header
)

// Stream termination sentinel errors (not failure conditions).
// For actual errors, use the error itself.
var (
	// errEndOfStream signals normal/graceful stream termination via Fin()
	errEndOfStream = errors.New(TermEndOfStream)
	// errStopped signals explicit stream stop request via Stop()
	errStopped = errors.New(TermStopped)
)

type (
	streamer interface {
		compressed() bool
		dryrun()
		terminate(error) error // returns errEndOfStream, errStopped, or actual error
		doRequest() error
		reopen() bool
		abortPending(error, bool)
		errCmpl(error)
		resetCompression()
		// gc
		closeAndFree()
		drain(err error)
		idleTick()
	}
	base struct {
		streamer streamer
		client   Client // stream's http client
		parent   *Parent
		stopCh   cos.StopCh    // stop/abort stream
		lastCh   cos.StopCh    // end-of-stream
		pdu      *spdu         // PDU buffer
		postCh   chan struct{} // to indicate that workCh has work
		cmplDone chan struct{} // completion loop finished
		finCh    chan struct{} // send loop finished, including cleanup
		trname   string        // http endpoint: (trname, dstURL, dstID)
		dstURL   string
		dstID    string
		loghdr   string // log prefix
		maxhdr   []byte // transport header buf must be large enough to accommodate max-size for this stream
		header   []byte // object header (slice of the maxhdr with bucket/objName, etc. fields packed/serialized)
		term     struct {
			err  ratomic.Pointer[error] // set once upon termination: errEndOfStream, errStopped, or actual error
			once atomic.Bool            // log "dropping..." upon termination (once)
		}
		time struct {
			idleTeardown time.Duration // idle timeout
			inSend       atomic.Bool   // true upon Send() or Read() - info for Collector to delay cleanup
			ticks        int           // num 1s ticks until idle timeout
			reaping      bool          // collector received remove after the final completion was posted
		}
		sessST   atomic.Int64 // state of the TCP/HTTP session: active (connected) | inactive (disconnected)
		sessID   int64        // stream session ID
		numCur   int64        // gets reset to zero upon each timeout
		sizeCur  int64        // ditto
		chanFull atomic.Int64
	}
)

////////////////
// base //
////////////////

// allow the caller's FIN deadline to expire first when a peer withholds its reply
func replyTimeout(config *cmn.Config) time.Duration { return 2 * config.Timeout.SendFile.D() }

func (s *Stream) initBase(client Client, dstURL, dstID string, extra *Extra) {
	var (
		u, err = url.Parse(dstURL)
	)
	debug.AssertNoErr(err)

	s.base.client = client
	s.base.parent = extra.Parent
	s.base.dstURL = dstURL
	s.base.dstID = dstID

	s.sessID = nextSessionID.Inc()
	s.trname = path.Base(u.Path)

	s.lastCh.Init()
	s.stopCh.Init()
	s.postCh = make(chan struct{}, 1)
	s.cmplDone = make(chan struct{})
	s.finCh = make(chan struct{})

	// NOTE: PDU-based traffic - a MUST-have for "unsized" transmissions
	if extra.UsePDU() {
		if extra.SizePDU > maxSizePDU {
			debug.Assert(false)
			extra.SizePDU = maxSizePDU
		}
		buf, _ := g.mm.AllocSize(int64(extra.SizePDU))
		s.pdu = newSendPDU(buf)
	}
	// idle time
	s.time.idleTeardown = cos.NonZero(extra.IdleTeardown, extra.Config.Transport.IdleTeardown.D())
	debug.Assert(s.time.idleTeardown >= cmn.DfltTransportTick, s.time.idleTeardown, " vs ", cmn.DfltTransportTick)

	s.time.ticks = int(s.time.idleTeardown / cmn.DfltTransportTick)

	sid := core.T.SID()
	s.loghdr = _loghdr(s.trname, sid, dstID, true, extra.Compressed())
	s.maxhdr, _ = g.mm.AllocSize(_sizeHdr(extra.Config, int64(extra.MaxHdrSize)))

	// fsm: initiate HTTP session upon the first arrival
	s.sessST.Store(inactive)
}

// (used on the receive side as well)
func _sizeHdr(config *cmn.Config, size int64) int64 {
	if size != 0 {
		debug.Assert(size <= cmn.MaxTransportHeader, size)
		size = min(size, cmn.MaxTransportHeader)
	} else {
		debug.Assert(config.Transport.MaxHeaderSize > 0)
		size = int64(config.Transport.MaxHeaderSize)
	}
	return size
}

func (s *base) startSend(streamable fmt.Stringer) (err error) {
	s.time.inSend.Store(true) // StreamCollector to postpone cleanups

	if s.IsTerminated() {
		// slow path
		err = s.newErr("dropping " + streamable.String())
		if s.term.once.CAS(false, true) {
			nlog.Errorln(err)
		}
		return
	}

	if s.sessST.CAS(inactive, active) {
		select {
		case s.postCh <- struct{}{}:
		default: // already posted
		}
		if cmn.Rom.V(5, cos.ModTransport) {
			nlog.Infoln(s.String(), "inactive => active")
		}
	}
	return
}

func (s *base) newErr(ctx string) error {
	return &errStreamTerm{
		err:    s.TermInfo(), // errEndOfStream, errStopped, or actual error - always non-nil
		dst:    s.dstID,
		loghdr: s.loghdr,
		ctx:    ctx,
	}
}

func (s *base) Stop()               { s.stopCh.Close() }
func (s *base) URL() string         { return s.dstURL }
func (s *base) ID() (string, int64) { return s.trname, s.sessID } // usage: test only
func (s *base) String() string      { return s.loghdr }

func (s *base) Abort() { s.Stop() } // (DM =>) SB => s.Abort() sequence (e.g. usage see otherXreb.Abort())

func (s *base) IsTerminated() bool { return s.term.err.Load() != nil }

// call only when terminated (see IsTerminated); returns non-nil:
//   - errEndOfStream for normal end-of-stream (success via Fin())
//   - errStopped for explicit stop request (via Stop())
//   - actual error for failures
func (s *base) TermInfo() error {
	if perr := s.term.err.Load(); perr != nil {
		return *perr
	}
	err := errors.New("not terminated")
	debug.Assert(false, s.String(), " ", err)
	return err
}

// isNextReq returns:
//   - errEndOfStream for normal end-of-stream (graceful termination via Fin())
//   - errStopped for explicit stop request (via Stop())
//   - nil to continue processing
func (s *base) isNextReq() error {
	for {
		select {
		case <-s.lastCh.Listen():
			if cmn.Rom.V(5, cos.ModTransport) {
				nlog.Infoln(s.String(), "end-of-stream")
			}
			return errEndOfStream // Normal termination
		case <-s.stopCh.Listen():
			if cmn.Rom.V(5, cos.ModTransport) {
				nlog.Infoln(s.String(), "stopped")
			}
			return errStopped // Explicit stop
		case <-s.postCh:
			// a delayed post must not reopen a finished or stopped stream
			select {
			case <-s.lastCh.Listen():
				return errEndOfStream
			case <-s.stopCh.Listen():
				return errStopped
			default:
			}
			s.sessST.Store(active)
			if cmn.Rom.V(5, cos.ModTransport) {
				nlog.Infoln(s.String(), "active <- posted")
			}
			return nil // Continue processing
		}
	}
}

func (s *base) deactivate() (n int, err error) {
	err = io.EOF
	if cmn.Rom.V(5, cos.ModTransport) {
		nlog.Infoln(s.String(), "connection teardown: [", s.numCur, "]")
	}
	return
}

func (s *base) sendLoop(config *cmn.Config, dryrun bool) {
	var (
		err   error
		retry *rtry
	)

	// main loop
	for {
		if retry != nil || s.sessST.Load() == active {
			// consume an early post; isNextReq also handles a delayed one
			select {
			case <-s.postCh:
			default:
			}
			if dryrun {
				s.streamer.dryrun()
			} else {
				err = s.streamer.doRequest()
			}
			if err == nil {
				if retry != nil {
					retry.oklog()
					retry = nil
				}
			} else {
				if !cos.IsErrNetTimeoutConn(err) {
					if cmn.Rom.V(4, cos.ModTransport) {
						nlog.Errorln(s.String(), "not retriable:", err)
					}
					break // err already set to actual error
				}
				if retry == nil {
					retry = newRtry(config, s.String())
				}
				if retry.timeout(err) {
					break // err already set to actual error
				}

				if !s.streamer.reopen() {
					break // err already set to actual error
				}

				retry.sleep(err)
				if !s.stopCh.Stopped() {
					// scenario: collector marks the stream inactive
					// while sendLoop sleeps between retries
					continue
				}
			}
		}
		if termErr := s.isNextReq(); termErr != nil {
			err = termErr // errEndOfStream or errStopped
			break
		}
	}

	if err != errEndOfStream {
		s.streamer.errCmpl(err)
	}
	err = s.streamer.terminate(err)

	if err == errEndOfStream { // ok (via hdr.Opcode = opcFin => lastCh.Close)
		<-s.cmplDone
		close(s.finCh)
		return
	}

	// termination is caused by anything other than Fin() ---------------
	// 1) errStopped via Stop(), or
	// 2) broken pipe, connection reset, etc.
	// steps:
	// - abort parent xaction if defined AND the parent's TermedCB is nil
	// - wait and complete
	// - call parent's TermedCB if defined ---------- (notice "either/OR")

	if err != errStopped {
		if s.parent != nil && s.parent.Xact != nil && s.parent.TermedCB == nil {
			s.parent.Xact.Abort(s.newErr(""))
		}
	}

	// wait for the SCQ/cmplCh to empty
	<-s.cmplDone

	// cleanup; signal FinContext before TermedCB (which may close the bundle)
	s.streamer.abortPending(err, false /*completions*/)
	close(s.finCh)

	if err != errStopped {
		if s.parent != nil && s.parent.TermedCB != nil {
			s.parent.TermedCB(s.dstID, err)
		}
	}

	// TODO: use cos.ChanFull instead
	if cnt := s.chanFull.Load(); cnt > 0 {
		verbose := cmn.Rom.V(4, cos.ModTransport)
		if verbose || (cnt >= 10 && cnt <= 20) || (cnt <= 1000 && cnt%100 == 0) || cnt&(cnt-1) == 0 {
			nlog.Warningln(s.String(), cos.ErrWorkChanFull, "cnt:", cnt)
		}
	}
}

func (s *base) yelp(err error) {
	nlog.WarningDepth(1, "Error:", s.String(), "[", err, "]")
}

///////////
// Extra //
///////////

func (extra *Extra) UsePDU() bool { return extra.SizePDU > 0 }

func (extra *Extra) Compressed() bool {
	return extra.Compression != "" && extra.Compression != apc.CompressNever
}

//
// misc
//

func dryrun() (dryrun bool) {
	var err error
	if a := os.Getenv("AIS_STREAM_DRY_RUN"); a != "" {
		if dryrun, err = strconv.ParseBool(a); err != nil {
			nlog.Errorln(err)
		}
	}
	return
}

func _loghdr(trname, from, to string, transmit, compressed bool) string {
	var (
		sb cos.SB
		l  = len(trname) + len(from) + len(to) + 16
	)
	sb.Init(l)

	sb.WriteString(trname)
	sb.WriteUint8('[')
	if compressed {
		sb.WriteString("(z)")
	}
	sb.WriteString(from)
	sb.WriteString(cos.Ternary(transmit, "=>", "<="))
	sb.WriteString(to)
	sb.WriteUint8(']')
	return sb.String()
}

//////////
// rtry //
//////////

// exponential backoff (1.5x growth) with approx. 3% jitter
// typical behavior: 7-9 retry attempts over 6-10 seconds total

type rtry struct {
	sname    string
	now      int64
	total    time.Duration
	nxtSleep time.Duration
	maxSleep time.Duration
	cnt      int
}

func newRtry(config *cmn.Config, sname string) *rtry {
	ini := cos.ClampDuration(config.Timeout.CplaneOperation.D()/2, 100*time.Millisecond, 2*time.Second)
	return &rtry{
		sname:    sname,
		now:      mono.NanoTime(),
		nxtSleep: ini,
		maxSleep: cos.ClampDuration(config.Timeout.MaxKeepalive.D(), 2*time.Second, 5*time.Second),
	}
}

func (r *rtry) sleep(err error) {
	r.cnt++
	d := r.nxtSleep
	if r.cnt == 1 {
		nlog.WarningDepth(1, "retry", r.sname, "[", err, r.cnt, r.total, "]")
	} else {
		d = cos.Jitter(r.nxtSleep, r.now+int64(r.total))
		runtime.Gosched()
	}
	time.Sleep(d)
	r.total += d
	r.nxtSleep = min(r.nxtSleep+r.nxtSleep>>1, r.maxSleep)
}

func (r *rtry) timeout(err error) bool {
	if r.total < min(r.maxSleep*3, 10*time.Second) {
		return false
	}
	nlog.ErrorDepth(1, "retry timeout", r.sname, "[", err, r.cnt, r.total, "]")
	return true
}

func (r *rtry) oklog() {
	nlog.InfoDepth(1, "retry success", r.sname, "[", r.cnt, r.total, "]")
}
