// Package xact provides core functionality for the AIStore eXtended Actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xact

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/nl"
)

// lifecycle notes:
// - IsRunning: accepting work
// - IsDone:    not accepting work (stopping OR finished)
// - EndTime:   non-zero iff fully finished
// - see "Finishing and aborting" in README.md in this package
const finishSentinel = uint64(1)

type (
	// Base must be initialized via InitBase before use.
	Base struct {
		ctx    context.Context    // backend calls only (see BackendCtx)
		cancel context.CancelFunc // (abort, finish)
		notif  *NotifXact
		bck    meta.Bck
		abort  struct {
			ch      chan error
			err     ratomic.Pointer[error]
			done    atomic.Bool
			closed  atomic.Bool
			cluster atomic.Bool // every target gets this abort on its own
		}
		id   string
		kind string
		_nam string
		err  cos.Errs
		// TODO: add archived files counts
		stats core.Stats
		// starting and stopping
		sutime atomic.Int64
		eutime atomic.Uint64
	}
	Marked struct {
		Xact        core.Xact
		Interrupted bool // (rebalance | resilver) interrupted
		Restarted   bool // node restarted
	}
)

// common helper to go-run and wait until it actually starts running
func GoRunW(xctn core.Xact) {
	wg := &sync.WaitGroup{}
	wg.Add(1)
	go xctn.Run(wg)
	wg.Wait()
}

//////////////
// Base - partially implements `core.Xact` interface
//////////////

func (xctn *Base) InitBase(parent context.Context, id, kind string, bck *meta.Bck) {
	debug.AssertFunc(func() bool { return kind == apc.ActETLInline || IsValidUUID(id) }, id)
	debug.AssertFunc(func() bool { return IsValidKind(kind) }, kind)

	xctn.id, xctn.kind = id, kind

	if parent == nil {
		parent = context.Background()
	}
	xctn.ctx, xctn.cancel = context.WithCancel(parent)
	xctn.err = cos.NewErrs()
	xctn.abort.ch = make(chan error, 1)
	if bck != nil {
		xctn.bck = *bck
	}
	xctn.setStartTime(time.Now())

	// name never changes
	xctn._nam = "x-" + xctn.Kind() + LeftID + xctn.ID() + RightID
	if !xctn.bck.IsEmpty() {
		xctn._nam += "-" + xctn.bck.Cname("")
	}
}

func (xctn *Base) ID() string   { return xctn.id }
func (xctn *Base) Kind() string { return xctn.kind }

func (xctn *Base) Bck() *meta.Bck { return &xctn.bck }

// context for backend calls - canceled upon abort and finish
// - not a lifecycle signal: use ChanAbort, IsAborted, IsDone
func (xctn *Base) BackendCtx() context.Context { return xctn.ctx }

// return true if 'stopping' OR 'finished'
func (xctn *Base) IsDone() bool { return xctn.eutime.Load() != 0 }

// mark the xaction as stopping (and finishing soon);
// callers that perform terminal cleanup can use the return value to decide
// whether they own that cleanup path
func (xctn *Base) SetStopping() bool {
	return xctn.eutime.CAS(0, cos.MSB64)
}

func (xctn *Base) IsRunning() (yes bool) {
	yes = xctn.sutime.Load() != 0 && !xctn.IsDone() && !xctn.IsAborted()
	debug.Func(func() { debug.Assert(!yes || xctn.ID() != "", xctn.String()) })
	return
}

// NOTE on existing legacy:
// * default idle == not-running
// * Demand-based xactions override as needed
// * Python SDK's Job.wait_for_idle() and, potentially, other callers currently expect this behavior
// * this MAY change in the future
func (xctn *Base) IsIdle() bool { return !xctn.IsRunning() }

// return current run state in order of precedence: aborted, finished, running
// (see DemandBase.RunState for idle)
func (xctn *Base) RunState() core.RunState {
	switch {
	case xctn.IsAborted():
		return core.RunStateAborted
	case !xctn.EndTime().IsZero(): // not IsDone: tco and archive call Stop before Quiesce
		return core.RunStateFinished
	default:
		return core.RunStateRunning
	}
}

func (*Base) FromTo() (*meta.Bck, *meta.Bck) { return nil, nil }

//
// aborting
// - outside callers vs owner path: see "Ownership" in README.md in this package
//

func (xctn *Base) ChanAbort() <-chan error { return xctn.abort.ch }

func (xctn *Base) IsAborted() bool { return xctn.abort.done.Load() }

func (xctn *Base) SetClusterAbort()     { xctn.abort.cluster.Store(true) }
func (xctn *Base) IsClusterAbort() bool { return xctn.abort.cluster.Load() }

func (xctn *Base) AbortErr() error {
	if !xctn.IsAborted() {
		return nil
	}
	// (is aborted)
	// normally, is expected to return `abort.err` without any sleep
	// but may also poll up to 4 times for 1s total
	const wait = time.Second
	sleep := cos.ProbingFrequency(wait)
	for elapsed := time.Duration(0); elapsed < wait; elapsed += sleep {
		perr := xctn.abort.err.Load()
		if perr != nil {
			return *perr
		}
		time.Sleep(sleep)
	}
	return cmn.NewErrAborted(xctn.Name(), "base.abort-err.timeout", nil)
}

func (xctn *Base) AbortedAfter(d time.Duration) (err error) {
	sleep := cos.ProbingFrequency(d)
	for elapsed := time.Duration(0); elapsed < d; elapsed += sleep {
		if err = xctn.AbortErr(); err != nil {
			break
		}
		time.Sleep(sleep)
	}
	return
}

func (xctn *Base) Abort(err error) bool {
	if xctn.IsDone() {
		return false
	}
	return xctn._abort(err)
}

// record abort on behalf of the path responsible for calling Finish
// - includes helpers joined by that path; does not perform teardown
// - accepted while running or stopping, rejected once finishing
// - outside callers must use Abort
func (xctn *Base) AbortByOwner(err error) bool {
	if end := xctn.eutime.Load(); end != 0 && end != cos.MSB64 {
		return false
	}
	return xctn._abort(err)
}

func (xctn *Base) _abort(err error) bool {
	if !xctn.abort.done.CAS(false, true) {
		return false
	}
	xctn.SetStopping()

	if err == nil {
		err = cmn.ErrXactUserAbort // NOTE: only user can cause no-errors abort
	} else if errAborted := cmn.AsErrAborted(err); errAborted != nil {
		if errCause := errAborted.Unwrap(); errCause != nil {
			err = errCause
		}
	}
	perr := xctn.abort.err.Swap(&err)
	debug.Func(func() { debug.Assert(perr == nil, xctn.String()) })
	debug.Func(func() { debug.Assert(len(xctn.abort.ch) == 0, xctn.String()) }) // CAS above
	xctn.cancel()

	if xctn.abort.closed.CAS(false, true) {
		xctn.abort.ch <- err
		close(xctn.abort.ch)
	}

	if (!Table[xctn.kind].Quiet || cmn.Rom.V(4, cos.ModXs)) && ShouldLogAbort(err, cos.ModXs) {
		nlog.InfoDepth(1, xctn.Name(), err)
	}
	return true
}

func (xctn *Base) Finish() {
	// - CAS 0 -> finishSentinel: running => finishing
	// - CAS MSB int64 -> finishSentinel: stopping => finishing
	// - otherwise, nothing to do
	if !xctn.eutime.CAS(0, finishSentinel) && !xctn.eutime.CAS(cos.MSB64, finishSentinel) {
		return
	}
	xctn.cancel()

	// serialized path
	var (
		err     error
		n, xerr = xctn._nerr()
		xname   = xctn.String()
		now     = time.Now()
		aborted bool
	)
	xctn.eutime.Store(uint64(now.UnixNano()))
	if aborted = xctn.IsAborted(); aborted {
		if perr := xctn.abort.err.Load(); perr != nil {
			err = *perr
		}
	}

	if xctn.abort.closed.CAS(false, true) {
		close(xctn.abort.ch)
	}

	if err == nil {
		debug.Assert(!aborted) // expecting xctn.abort.err
		err = xerr
	}

	xctn.onFinished(err, aborted)

	// log
	quiet := Table[xctn.kind].Quiet && !cmn.Rom.V(4, cos.ModXs)
	switch {
	case err == nil:
		debug.Assert(n == 0, n)
		if !quiet {
			nlog.Infoln(xname, "finished")
		}
		return
	case quiet:
		return
	case aborted:
		if xerr == nil && !ShouldLogAbort(err, cos.ModXs) {
			return
		}
		nlog.Warningln(xname, "aborted:", err)
	default:
		nlog.Warningln(xname, "finished w/err: [", err, "]")
	}
	if xerr != nil && xerr != err {
		nlog.Warningln("\t\t[", xerr, n, "]")
	}
}

//
// multi-error
//

func (xctn *Base) AddErr(err error, logExtra ...int) {
	if xctn.IsAborted() { // no more errors once aborted
		return
	}
	debug.Assert(err != nil)

	xctn.err.Add(err)
	// just add
	if len(logExtra) == 0 {
		return
	}
	// log error
	level := logExtra[0]
	if level == 0 {
		nlog.ErrorDepth(1, err)
		return
	}
	// finally, V
	module := cos.ModXs
	if len(logExtra) > 1 {
		module = logExtra[1]
	}
	if cmn.Rom.V(level, module) {
		nlog.InfoDepth(1, "Warning:", err)
	}
}

func (xctn *Base) _nerr() (n int, err error) {
	if n = xctn.ErrCnt(); n > 0 {
		err = &xctn.err
	}
	return
}

func (xctn *Base) Err() (err error) {
	if xctn.ErrCnt() > 0 {
		err = &xctn.err
	}
	return
}

func (xctn *Base) JoinErr() (int, error) { return xctn.err.JoinErr() }
func (xctn *Base) ErrCnt() int           { return xctn.err.Cnt() }

// count all the way to duration; reset and adjust every time activity is detected
func (xctn *Base) Quiesce(d time.Duration, cb core.QuiCB) core.QuiRes {
	var (
		idle, total time.Duration
		sleep       = cos.ProbingFrequency(d)
		dur         = d
	)
	if xctn.IsAborted() {
		return core.QuiAborted
	}
	for idle < dur {
		time.Sleep(sleep)
		if xctn.IsAborted() {
			return core.QuiAborted
		}
		total += sleep
		switch qui := cb(total); qui {
		case core.QuiInactiveCB: // used by callbacks, converts to one of the returned codes
			idle += sleep
		case core.QuiActive:
			idle = 0                   // reset
			dur = min(dur+sleep, d<<1) // bump inactivity duration (cannot increase beyond 2x initial)
		case core.QuiActiveDontBump: //       reset, don't bump
			idle = 0
		case core.QuiActiveRet:
			return core.QuiActiveRet
		case core.QuiDone:
			return core.QuiDone
		case core.QuiTimeout:
			return core.QuiTimeout
		case core.QuiAborted:
			return core.QuiAborted
		}
	}
	return core.Quiescent
}

func (xctn *Base) Cname() string { return Cname(xctn.Kind(), xctn.ID()) }

func (xctn *Base) Name() string { return xctn._nam }

func (xctn *Base) String() string {
	var (
		sb cos.SB
		l  = 256
	)
	sb.Init(l)

	sb.WriteString(xctn._nam)
	sb.WriteUint8('-')
	sb.WriteString(cos.FormatTime(xctn.StartTime(), cos.StampMicro))

	if !xctn.IsDone() { // ok to (rarely) miss _aborted_ state as this is purely informational
		return sb.String()
	}
	etime := cos.FormatTime(xctn.EndTime(), cos.StampMicro)
	if xctn.IsAborted() {
		sb.WriteString(fmt.Sprintf("-[abrt: %v]", xctn.AbortErr()))
	}
	sb.WriteUint8('-')
	sb.WriteString(etime)

	return sb.String()
}

func (xctn *Base) StartTime() time.Time {
	u := xctn.sutime.Load()
	if u != 0 {
		return time.Unix(0, u)
	}
	return time.Time{}
}

func (xctn *Base) setStartTime(s time.Time) { xctn.sutime.Store(s.UnixNano()) }

func (xctn *Base) EndTime() time.Time {
	u := xctn.eutime.Load() &^ cos.MSB64
	if u > finishSentinel {
		return time.Unix(0, int64(u))
	}
	return time.Time{}
}

// upon completion, all xactions optionally notify listener(s) and refresh local capacity stats
func (xctn *Base) onFinished(err error, aborted bool) {
	// notifications
	if xctn.notif != nil {
		nl.OnFinished(xctn.notif, err, aborted)
	}
	xactRecord := Table[xctn.kind]
	if xactRecord.RefreshCap {
		// currently, ignoring returned err-cap and not calling t.OOS()
		// both (conditions) handled by periodic stats
		fs.CapRefresh(cmn.GCO.Get(), nil /*tcdf*/)
	}

	g.incFinished() // in re: HK cleanup long-time finished
}

func (xctn *Base) AddNotif(n core.Notif) {
	xctn.notif = n.(*NotifXact)
	debug.Assert(xctn.notif.Xact != nil && xctn.notif.F != nil)                                // always fin-notif and points to self
	debug.AssertFunc(func() bool { return !n.Upon(core.UponProgress) || xctn.notif.P != nil }) // progress notification is optional
}

//
// RebID helpers
//

func RebID2S(id int64) string          { return "g" + strconv.FormatInt(id, 10) }
func S2RebID(id string) (int64, error) { return strconv.ParseInt(id[1:], 10, 64) }

func IsValidRebID(id string) (valid bool) {
	if len(id) > 1 {
		_, err := S2RebID(id)
		valid = err == nil
	}
	return valid
}

func CompareRebIDs(someID, fltID string) int {
	ai, err := S2RebID(someID)
	if err != nil {
		return -1 // m.b. less than
	}
	bi, err := S2RebID(fltID)
	debug.Assert(err == nil, fltID)
	if ai < bi {
		return -1
	}
	if ai > bi {
		return 1
	}
	return 0
}
