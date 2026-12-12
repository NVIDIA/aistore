// Package reb provides global cluster-wide rebalance upon adding/removing storage nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package reb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/cmn/prob"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
	"github.com/NVIDIA/aistore/xact/xs"

	jsoniter "github.com/json-iterator/go"
	"golang.org/x/sync/errgroup"
)

const (
	trname = "reb"
)

// rebalance stage enum (see reb/stages.go for `isInStage` etc. helpers)
const (
	rebStageInactive = iota
	rebStageInit
	rebStageTraverse
	rebStagePostTraverse // post-traverse (post-Tx) barrier
	rebStageFin
	rebStageFinStreams
	rebStageDone
	rebStageAbort // one target aborts the rebalancing and notifies all (wire-only stage: never set, only sent)
)

type (
	Reb struct {
		cur       ratomic.Pointer[rargs] // installed generation (nil when idle)
		filterGFN *prob.Filter
		ecClient  *http.Client
		// latest installed generation (survives fini; compare w/ cur.id)
		id      atomic.Int64
		runSlot *cos.Semaphore // serialize the installed run through DM teardown
	}
	ExtArgs struct {
		Tstats cos.StatsUpdater
		Notif  *xact.NotifXact
		Bck    *meta.Bck // advanced usage, limited scope
		Prefix string    // ditto
		NID    int64     // newRMD version
		Flags  uint32    // xact.ArgsMsg.Flags
	}
)

const regOpaqueSize = 1 + cos.SizeofI64

type (
	rebJogger struct {
		rargs *rargs
		opts  fs.WalkOpts
		ver   int64
		wg    *sync.WaitGroup
	}
	// internal runtime context (lifecycle: a single reb.run())
	rargs struct {
		m      *Reb
		smap   *meta.Smap
		config *cmn.Config
		xreb   *xs.Rebalance
		dm     *bundle.DM          // this generation's data mover (nil when no streams)
		bck    *meta.Bck           // advanced usage, limited scope
		nwp    *nwp                // num-workers parallelism (when not used read-and-transmit happens in joggers)
		avail  fs.MPI              // mountpaths
		logHdr string              // prefix "t[xyz] g[ID] smap V..." in log records
		prefix string              // ditto, as in: traverse only bck[/prefix]
		id     int64               // as in "g[id]"
		opaque [regOpaqueSize]byte // []byte{rebMsgRegular, rebID} => hdr.Opaque
		stages *nodeStages         // local and peer stages
		lastrx atomic.Int64        // mono time of last receive
		stats  rebStats            // observability: stage waiting times, counters via CtlMsg (`ais show job`)
		ecUsed bool
	}
)

var stages = map[uint32]string{
	rebStageInactive:     "<inactive>",
	rebStageInit:         "<init>",
	rebStageTraverse:     "<traverse>",
	rebStagePostTraverse: "<post-traverse>",
	rebStageFin:          "<fin>",
	rebStageFinStreams:   "<fin-streams>",
	rebStageDone:         "<done>",
	rebStageAbort:        "<abort>",
}

func New(config *cmn.Config) *Reb {
	var (
		reb = &Reb{
			filterGFN: prob.NewDefaultFilter(),
			runSlot:   cos.NewSemaphore(1),
		}
		cargs = cmn.TransportArgs{ClientTimeout: config.Client.Timeout.D()}
	)
	if config.Net.HTTP.UseHTTPS {
		reb.ecClient = cmn.NewIntraClientTLS(cargs, config)
	} else {
		reb.ecClient = cmn.NewClient(cargs)
	}

	return reb
}

const (
	dmHandoffMin    = 16 * time.Second
	dmHandoffMax    = time.Minute
	dmHandoffMargin = 4 * time.Second
)

// run a global rebalance; xreg resolves generation conflicts, and runSlot
// protects the installed run through stream close and receiver unregistration.
//
// A note on stage management:
//  1. Non-EC and EC rebalances run in parallel
//  2. Execution starts after the `Reb` sets the current stage to rebStageTraverse
//  3. Only EC rebalance changes the current stage
//  4. Global rebalance performs checks such as `stage > rebStageTraverse` or
//     `stage < rebStagePostTraverse`. Since all EC stages are between
//     `Traverse` and `PostTraverse` non-EC rebalance does not "notice" stage changes.
//
// See also: README.md in this package.
func (reb *Reb) Run(smap *meta.Smap, extArgs *ExtArgs) {
	if reb.skip(extArgs.NID) {
		return
	}
	logHdr := logHdr(extArgs.NID, smap)

	if extArgs.Bck != nil && extArgs.Bck.IsEmpty() {
		extArgs.Bck = nil
	}

	var (
		bmd = core.T.Bowner().Get()
		// runtime context (scope: this uniquely ID-ed rebalance)
		rargs = &rargs{
			m:      reb,
			id:     extArgs.NID, // == newRMD.Version
			smap:   smap,
			config: cmn.GCO.Get(),
			bck:    extArgs.Bck,    // advanced usage
			prefix: extArgs.Prefix, // ditto
			logHdr: logHdr,
			ecUsed: bmd.IsECUsed(),
		}
	)
	if rargs.bck != nil {
		debug.AssertFunc(func() bool { return !rargs.bck.IsEmpty() }, extArgs.Bck)
		rargs.logHdr += "::" + rargs.bck.Cname(rargs.prefix)
	}
	if !rargs.pingall() {
		return
	}
	if reb.skip(extArgs.NID) {
		return
	}

	// transport.Hdr.Opaque: message kind + this rebalance ID (checked by recv)
	rargs.opaque[0] = rebMsgRegular
	binary.BigEndian.PutUint64(rargs.opaque[1:], uint64(rargs.id))

	haveStreams := smap.HasPeersToRebalance(core.T.SID())
	if bmd.IsEmpty() {
		haveStreams = false
	}
	if !reb.initRenew(rargs, extArgs, rargs.ctlMsg, haveStreams) {
		return
	}
	defer reb.runSlot.Release()
	if !haveStreams {
		debug.Assert(rargs.dm == nil)
		// cleanup and leave
		nlog.Infof("%s: nothing to do: %s, %s", logHdr, smap.StringEx(), bmd.StringEx())
		rargs.stages.stage.Store(rebStageDone)
		fs.RemoveMarker(fname.RebalanceMarker, extArgs.Tstats, false /*stopping*/)
		fs.RemoveMarker(fname.NodeRestartedPrev, extArgs.Tstats, false)
		rargs.xreb.Finish()
		reb.cur.Store(nil)
		return
	}

	debug.Assert(rargs.dm != nil)
	debug.AssertFunc(func() bool { return rargs.dm.IsOpen() })
	if extArgs.Bck == nil {
		nlog.Infoln(logHdr, "initializing")
	} else {
		nlog.Warningln(logHdr, "initializing - limited scope: [", extArgs.Bck.Cname(extArgs.Prefix), "]")
	}

	// abort all running xactions that have `AbortByReb: true`
	// in static descriptor table (xact.Table)
	xreg.AbortByNewReb(errors.New("reason: starting " + rargs.xreb.Name()))

	// only one rebalance is running -----------------

	if rargs.ecUsed {
		// rebalance can open EC streams; it has no authority, however, to close them - primary has
		// that's why all we do here is decrement ref-count back to what it was before this run
		ec.ECM.OpenStreams(true /*with refc*/)
		defer ec.ECM.CloseStreams(true /*just refc*/)
	}
	onGFN()

	// starting a new rebalance: set Rebalancing and clear a stale RebalanceInterrupted
	// left over from a previously aborted/interrupted run (or a node restart)
	extArgs.Tstats.SetClrFlag(cos.NodeAlerts, cos.Rebalancing, cos.RebalanceInterrupted)

	// run: rebalance joggers (no-EC[, EC]) and nwp workers (if any)
	err := reb.run(rargs)

	if err == nil {
		// synchronize: wait for peers to finish traversing
		rargs.changeStage(rebStagePostTraverse)
		nlog.Infof("%s: poll peers for stage >= %s", rargs.logHdr, stages[rebStagePostTraverse])
		errCnt := bcast(rargs, reb.waitPostTraverse)
		if err = rargs.xreb.AbortErr(); err != nil {
			nlog.Infoln(rargs.logHdr, "post-traverse abort", err, "num-fail", errCnt)
		} else if errCnt > 0 {
			nlog.Warningln(rargs.logHdr, "post-traverse num-fail", errCnt)
		}
	} else {
		nlog.Errorln(logHdr, "fail => stage-fin:", err)
	}

	rargs.changeStage(rebStageFin)

	reb.fini(rargs, err, extArgs.Tstats)
	rargs.xreb.FinalCtlMsg()
	extArgs.Tstats.ClrFlag(cos.NodeAlerts, cos.Rebalancing)

	offGFN()
}

func (reb *Reb) skip(nid int64) bool {
	// before _renew() commits successfully, reb.rebID() still reflects the previous generation
	cur := reb.rebID()
	switch {
	case cur < nid:
		return false
	case cur > nid:
		nlog.Warningf("skip rebalance g[%d] - already superseded by newer g[%d]", nid, cur)
		return true
	default:
		return true
	}
}

// To optimize goroutine creation:
//  1. One bucket case just calls a single rebalance worker depending on
//     whether a bucket is erasure coded (goroutine is not used).
//  2. Multi-bucket rebalance may start both non-EC and EC in parallel.
//     It then waits until everything finishes.
func (reb *Reb) run(rargs *rargs) error {
	rargs.stages.stage.Store(rebStageTraverse)
	rargs.stats.stage(rebStageTraverse)

	// wait for peers before starting either traversal
	errCnt := bcast(rargs, reb.rxReady) // ignore timeout
	if err := rargs.xreb.AbortErr(); err != nil {
		nlog.Infoln(rargs.logHdr, "abort rx-ready", err, "num-fail", errCnt)
		return err
	}
	if errCnt > 0 {
		nlog.Errorln(rargs.logHdr, "rx-ready num-fail:", errCnt)
	}

	// No EC-enabled buckets - run only regular rebalance
	if !rargs.ecUsed {
		reb.runNwp(rargs)
		return reb.runNoEC(rargs)
	}

	// In all other cases run both rebalances simultaneously
	group := &errgroup.Group{}
	group.Go(func() error {
		return reb.runNoEC(rargs)
	})
	group.Go(func() error {
		return rargs.runEC()
	})
	return group.Wait()
}

func (reb *Reb) initRenew(rargs *rargs, extArgs *ExtArgs, ctlMsg func(core.Xact, *cos.SB), haveStreams bool) bool {
	xargs := &xreg.RebArgs{
		Bck:    rargs.bck,
		Prefix: rargs.prefix,
		CtlMsg: ctlMsg,
		Flags:  extArgs.Flags,
	}
	rns := xreg.RenewRebalance(rargs.id, xargs)
	if rns.Err != nil {
		nlog.Warningln(rargs.logHdr, "not renewed:", rns.Err)
		return false
	}
	if !rns.IsNew() {
		return false
	}
	xctn := rns.Entry.Get()
	xreb, ok := xctn.(*xs.Rebalance)
	debug.Assert(ok)
	if xreb.RebID() != rargs.id {
		err := fmt.Errorf("reb-id mismatch: g[%d] != g[%d]", xreb.RebID(), rargs.id)
		debug.AssertNoErr(err)
		return false
	}

	extArgs.Notif.Xact = xreb
	xreb.AddNotif(extArgs.Notif)

	cleanup := extArgs.Flags&xact.FlagRemoveMisplaced != 0
	err := reb.acquireRun(xreb, cleanup)
	acquired := err == nil
	if acquired {
		err = xreb.AbortErr()
		if err == nil {
			err = reb._renew(rargs, xreb, haveStreams)
		}
		if err == nil {
			nlog.Infoln(rargs.logHdr, "- running", xreb.String())
			return true
		}
	}
	xreb.AbortByOwner(err)
	xreb.Finish()
	if acquired {
		reb.runSlot.Release()
	}
	nlog.Errorln(rargs.logHdr, "not started:", err)
	return false
}

// wait for the installed run to release its resources; xreg owns preemption
func (reb *Reb) acquireRun(xreb *xs.Rebalance, cleanup bool) error {
	select {
	case <-reb.runSlot.TryAcquire():
		return nil
	default:
	}
	if cleanup {
		return cmn.NewErrBusy("rebalance", "previous generation still active or closing")
	}

	timeout := reb.handoffTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-reb.runSlot.TryAcquire():
		return nil
	case <-xreb.ChanAbort():
		if err := xreb.AbortErr(); err != nil {
			return err
		}
		return cmn.ErrXactRenewAbort
	case <-timer.C:
		return fmt.Errorf("previous rebalance did not release its runtime within %v", timeout)
	}
}

func (reb *Reb) handoffTimeout() time.Duration {
	config := cmn.GCO.Get()
	if prev := reb.cur.Load(); prev != nil {
		config = prev.config
	}
	// budget for rebalance quiescence and Rx drain; cap before doubling
	// - upper bound, aborted or not: acquireRun returns as soon as the slot is released
	quiesce := min(config.Transport.QuiesceTime.D(), dmHandoffMax/2)
	return cos.ClampDuration(2*quiesce+dmHandoffMargin, dmHandoffMin, dmHandoffMax)
}

func (reb *Reb) _renew(rargs *rargs, xreb *xs.Rebalance, haveStreams bool) error {
	rargs.xreb = xreb

	smapCurr := core.T.Sowner().Get()
	if err := rargs.smap.CheckSameTargets(smapCurr, xreb.Name()+" post-renew"); err != nil {
		return err
	}
	if haveStreams {
		extra := bundle.Extra{
			RecvAck:          rargs.recvAckNtfn,
			Config:           rargs.config,
			Smap:             rargs.smap,
			XactConf:         rargs.config.Rebalance.XactConf,
			SkipGenericStats: true, // do not auto-increment In/OutObjs
		}
		dm := bundle.NewDM(trname, rargs.recvObj, cmn.OwtRebalance, extra)
		rargs.dm = dm
		dm.SetXact(xreb)
		if err := dm.RegRecv(); err != nil {
			return err
		}
		dm.Open()
	}

	fatalErr, warnErr := fs.PersistMarker(fname.RebalanceMarker, true /*quiet*/)
	if fatalErr != nil {
		if dm := rargs.dm; dm != nil {
			dm.Close(fatalErr)
			dm.UnregRecv()
		}
		return fatalErr
	}
	if warnErr != nil {
		nlog.Warningln(core.T.String(), xreb.Name(), "[ mark err:", warnErr, "]")
	}

	// install this generation only after its DM is ready, then advertise its ID
	rargs.stages = newNodeStages()
	rargs.stages.stage.Store(rebStageInit)
	reb.cur.Store(rargs)
	reb.id.Store(rargs.id)
	return nil
}

func (rargs *rargs) endStreams(err error) (ok bool, stage uint32) {
	stage = rargs.stages.stage.Load()
	ok = rargs.stages.stage.CAS(rebStageFin, rebStageFinStreams)

	dm := rargs.dm
	debug.Assert(dm != nil || !ok, "rebalance fin-streams without DM")

	if dm != nil {
		if ok {
			rargs.stats.stage(rebStageFinStreams)
		}
		dm.Close(err)
		dm.UnregRecv()
		if ok {
			rargs.stats.finalize()
		}
	}
	return
}

// when at least one bucket has EC enabled
func (rargs *rargs) runEC() error {
	nlog.Infoln(rargs.logHdr, "start ec run")

	rargs.runECjoggers()

	if err := rargs.xreb.AbortErr(); err != nil {
		nlog.Warningln(rargs.logHdr, "finish ec run, abort ec-joggers: [", err)
		return err
	}
	nlog.Infoln(rargs.logHdr, "finish ec run")
	return nil
}

// when not a single bucket has EC enabled (or in parallel with runEC, with no nwp workers)
func (reb *Reb) runNoEC(rargs *rargs) error {
	debug.Assert(rargs.m == reb)
	nlog.Infoln(rargs.logHdr, "start no-ec run")

	var (
		wg  = &sync.WaitGroup{}
		ver = rargs.smap.Version
	)
	for _, mi := range rargs.avail {
		rl := &rebJogger{
			rargs: rargs,
			ver:   ver,
			wg:    wg,
		}
		rl.opts.Callback = rl.visitObj
		wg.Add(1)
		go rl.jog(mi)
	}
	wg.Wait()

	// drain workers
	if nwp := rargs.nwp; nwp != nil {
		close(nwp.workCh)
		nwp.wg.Wait()
		debug.Assert(len(rargs.nwp.workCh) == 0)
	}

	if err := rargs.xreb.AbortErr(); err != nil {
		nlog.Warningln(rargs.logHdr, "finish no-ec run, abort joggers: [", err, "]")
		return err
	}
	nlog.Infoln(rargs.logHdr, "finish no-ec run")
	return nil
}

func (reb *Reb) fini(rargs *rargs, err error, tstats cos.StatsUpdater) {
	var (
		stats core.Stats
		qui   = &qui{rargs: rargs, reb: reb}
		xreb  = rargs.xreb
		ecnt  = xreb.ErrCnt()
	)
	if ecnt == 0 {
		nlog.Infoln(rargs.logHdr, "fini => quiesce")
	} else {
		nlog.Warningln(rargs.logHdr, "fini [ errors:", ecnt, "] => quiesce")
	}

	// prior to closing streams
	que := xreb.Quiesce(rargs.config.Transport.QuiesceTime.D(), qui.quicb)
	ecnt = xreb.ErrCnt()

	// cleanup markers
	if que != core.QuiAborted && que != core.QuiTimeout {
		// TODO: fix race condition where a stop request arrives after Quiesce() returns but before xreb.Finish().
		// The marker is already removed here, but the xaction is still running, so the stop is accepted.
		// Finish() then records it as aborted while the marker and Prometheus flag indicate success.
		if fs.RemoveMarker(fname.RebalanceMarker, tstats, false /*stopping*/) {
			nlog.Infoln(rargs.logHdr, "removed marker ok")
		}
		_ = fs.RemoveMarker(fname.NodeRestartedPrev, tstats, false /*stopping*/)
	} else {
		tstats.SetFlag(cos.NodeAlerts, cos.RebalanceInterrupted)
	}

	// Close and Rx-unregister data mover:
	// - inbound drain is bounded by transport.Quiescent (Config.Transport.QuiesceTime, default 10s) of inbound silence;
	// - enforced by UnregRecv inside endStreams;
	// - endStreams transitions stage to <fin-streams>;
	// - MUST run lock-free.
	ok, curStage := rargs.endStreams(err)
	if !ok {
		nlog.Warningln(rargs.logHdr, "ended streams when curr. stage:", stages[curStage])
	}

	debug.Assert(reb.cur.Load() == rargs)
	reb.filterGFN.Reset()

	xreb.ToStats(&stats)

	var finStats string
	if stats.Objs > 0 || stats.OutObjs > 0 || stats.InObjs > 0 {
		s, e := jsoniter.MarshalIndent(&stats, "", " ")
		debug.AssertNoErr(e)
		finStats = string(s)
	}
	rargs.stages.stage.Store(rebStageDone)

	xreb.Finish()
	xname := xreb.String()

	reb.cur.Store(nil)

	if finStats != "" {
		nlog.Infoln(finStats)
	}
	if nwp := rargs.nwp; nwp != nil {
		if a := nwp.chanFull.Load(); a > 0 {
			nlog.Warningln(rargs.logHdr, "work channel full (final)", a)
		}
	}
	switch {
	case que != core.QuiAborted && que != core.QuiTimeout && ecnt == 0:
		nlog.Infoln(rargs.logHdr, "done", xname)
	default:
		nlog.Warningln(rargs.logHdr, "finished [ que:", que, "errors:", ecnt, "]", xname)
	}
}

//////////////////////////////
// rebJogger: global non-EC //
//////////////////////////////

func (rj *rebJogger) jog(mi *fs.Mountpath) {
	debug.Assert(rj.opts.Callback != nil) // caller (globrun, cleanup) must set it
	defer rj.wg.Done()
	{
		rj.opts.Mi = mi
		rj.opts.CTs = []string{fs.ObjCT}
		rj.opts.Sorted = false
	}
	// limited scope
	if rj.rargs.bck != nil {
		rj.walkBck(rj.rargs.bck)
		return
	}
	// global
	bmd := core.T.Bowner().Get()
	bmd.Range(nil, nil, rj.walkBck)
}

func (rj *rebJogger) walkBck(bck *meta.Bck) bool {
	rj.opts.Bck.Copy(bck.Bucket())
	err := fs.Walk(&rj.opts)
	xreb := rj.rargs.xreb
	if err == nil {
		return xreb.IsAborted()
	}
	if xreb.IsAborted() {
		nlog.Infoln(xreb.Name(), "aborting traversal")
		return true
	}
	// fs.Walk halted this bucket: record the failure and resume with the remaining ones
	nlog.Errorln(core.T.String(), xreb.Name(), "failed to traverse", bck.Cname(""), err)
	xreb.AddErr(err)
	return false
}

func (rj *rebJogger) visitObj(fqn string, de fs.DirEntry) error {
	xreb := rj.rargs.xreb
	if err := xreb.AbortErr(); err != nil {
		nlog.Infoln(xreb.Name(), "rj-walk-visit aborted", err)
		return err
	}
	if de.IsDir() {
		return nil
	}
	lom := core.AllocLOM(fqn)
	handedOff, err := rj._lwalk(lom, fqn)
	if err != nil {
		if !handedOff {
			core.FreeLOM(lom)
		}
		if err == cmn.ErrSkip {
			err = nil
		}
	}
	return err
}

// handedOff => objSentCallback frees the LOM via doCmpl
func (rj *rebJogger) _lwalk(lom *core.LOM, fqn string) (bool /*handedOff*/, error) {
	if err := lom.InitFQN(fqn, nil); err != nil {
		if cmn.IsErrBucketLevel(err) {
			nlog.Errorln(rj.rargs.logHdr, err)
			return false, err
		}
		return false, cmn.ErrSkip
	}
	// skip EC.Enabled bucket - leave the job for EC rebalance
	if lom.ECEnabled() {
		return false, filepath.SkipDir
	}

	rargs := rj.rargs

	// limited scope
	if rargs.prefix != "" {
		debug.Assert(rargs.bck != nil)
		if !cmn.ObjHasPrefix(lom.ObjName, rargs.prefix) {
			//
			// TODO: unify via (fs.WalkBck => validateCb => cmn.DirHasOrIsPrefix)
			//
			i := strings.IndexByte(lom.ObjName, filepath.Separator)
			if i > 0 && !cmn.DirHasOrIsPrefix(lom.ObjName[:i], rargs.prefix) {
				if cmn.Rom.V(4, cos.ModReb) {
					nlog.Warningln(rargs.logHdr, "skip-dir", lom.ObjName, "prefix", rargs.prefix)
				}
				return false, filepath.SkipDir
			}
			return false, cmn.ErrSkip
		}
	}

	tsi, err := rargs.smap.HrwObjHash2T(lom.Bck(), lom.Digest())
	if err != nil {
		rargs.xreb.Abort(err) // smap unusable (abort the whole xaction)
		return false, err
	}
	if tsi.ID() == core.T.SID() {
		return false, cmn.ErrSkip
	}

	// skip objects that were already sent via GFN (due to probabilistic filtering
	// false-positives, albeit rare, are still possible)
	uname := lom.UnamePtr()
	bname := cos.UnsafeBptr(uname)
	m := rargs.m
	if m.filterGFN.Lookup(*bname) {
		m.filterGFN.Delete(*bname)
		return false, cmn.ErrSkip
	}

	// nwp: delegate to a worker
	if nwp := rargs.nwp; nwp != nil {
		l, c := len(nwp.workCh), cap(nwp.workCh)
		nwp.chanFull.Check(l, c) // TODO: consider to-jogger "fallback" when full
		nwp.workCh <- wi{lom, tsi}
		return false, nil
	}

	// no workers: jogger does everything
	var roc cos.ReadOpenCloser
	if roc, err = getROC(lom); err != nil { // rlock, load, new roc
		rargs.addErrRead(lom, err)
		return false, cmn.ErrSkip
	}

	// transmit (unlock via transport completion => roc.Close)
	if err := rargs.doSend(lom, tsi, roc); err != nil {
		rargs.xreb.Abort(err) // NOTE: failure to send == abort
		return true, err
	}

	return true, nil
}

// getROC error: count and record all but benign object-level races
func (rargs *rargs) addErrRead(lom *core.LOM, err error) {
	if err == cmn.ErrSkip || cmn.IsErrObjLevel(err) {
		return
	}
	rargs.stats.errRead.Inc()
	// cname: cos.Errs dedups by message and lom.Load errors carry none
	rargs.xreb.AddErr(fmt.Errorf("%s: %w", lom.Cname(), err), 5, cos.ModReb)
}

// upon success: take rlock and keep it until Close()
// on error: always unlock
func getROC(lom *core.LOM) (cos.ReadOpenCloser, error) {
	lom.Lock(false)
	if err := lom.Load(false /*cache it*/, true /*locked*/); err != nil {
		lom.Unlock(false)
		return nil, err
	}
	if lom.IsLoadedUnresolvedFntl() {
		lom.Unlock(false)
		return nil, cmn.NewErrFntlUnresolved(lom.FQN)
	}
	if lom.IsCopy() {
		lom.Unlock(false)
		return nil, cmn.ErrSkip
	}
	if lom.Checksum() == nil {
		if _, err := lom.ComputeSetCksum(true); err != nil {
			lom.Unlock(false)
			return nil, err
		}
	}
	debug.Func(func() { debug.Assert(lom.Checksum() != nil, lom.String()) })
	return lom.NewDeferROC(true /*loaded*/)
}

///////////
// rargs //
///////////

func (rargs *rargs) pingall() bool {
	debug.Assert(rargs.smap.Version > 0) // validated in _runRe

	// whether other targets are up and running
	if errCnt := bcast(rargs, _pingTarget); errCnt > 0 {
		nlog.Errorln(rargs.logHdr, "not starting: ping err-s", errCnt)
		return false
	}
	rargs.avail = fs.GetAvail()
	return true
}

func (rargs *rargs) doSend(lom *core.LOM, tsi *meta.Snode, roc cos.ReadOpenCloser) error {
	debug.AssertFunc(func() bool { return tsi.ID() != core.T.SID() }, "unexpected local destination")
	o := transport.AllocSend()
	o.Hdr.Bck.Copy(lom.Bucket())
	o.Hdr.ObjName = lom.OrigObjName()
	o.Hdr.Opaque = rargs.opaque[:]
	o.Hdr.ObjAttrs.CopyFrom(lom.ObjAttrs(), false /*skip cksum*/)
	o.SentCB, o.CmplArg = rargs.objSentCallback, lom
	return rargs.dm.Send(o, roc, tsi)
}

// send completion
func (rargs *rargs) objSentCallback(hdr *transport.ObjHdr, _ io.ReadCloser, arg any, err error) {
	lom, ok := arg.(*core.LOM)
	debug.Assert(ok)
	if err == nil {
		rargs.xreb.OutObjsAdd(1, hdr.ObjAttrs.Size)
		if ok {
			core.FreeLOM(lom)
		}
		return
	}

	// err
	if cmn.Rom.V(4, cos.ModReb) || !cos.IsErrRetriableConn(err) {
		if !rargs.xreb.IsAborted() {
			switch {
			case bundle.IsErrDestinationMissing(err):
				nlog.Errorf("%s: %v, %s", rargs.xreb.Name(), err, rargs.smap.StringEx())
			case cmn.IsErrStreamTerminated(err):
				rargs.xreb.Abort(err)
				nlog.Errorln("stream term-ed: [", err, rargs.xreb.Name(), "]")
			default:
				nlog.Errorf("%s: %s failed to send %s: %v (%T)", core.T, rargs.xreb.Name(), lom, err, err) // abort???
			}
		}
	}
	if ok {
		core.FreeLOM(lom)
	}
}
