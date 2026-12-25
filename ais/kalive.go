// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"fmt"
	"sync"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/sys"
)

const (
	kaErrorMsg   = "error"
	kaStopMsg    = "stop"
	kaResumeMsg  = "resume"
	kaSuspendMsg = "suspend"
)

const (
	waitSelfJoin = cos.PollSleepMedium
	waitStandby  = 5 * time.Second
)

type (
	keepaliver interface {
		sendKalive(*smapX, time.Duration, int64 /*now*/, bool) (string, int, error)
		heardFrom(sid string) int64
		do(config *cmn.Config) (stopped bool)
		timeToPing(sid string) bool
		ctrl(msg string)
		paused() bool
		cfg(config *cmn.Config) *cmn.KeepaliveTrackerConf
		cluUptime(int64) time.Duration
	}
	talive struct {
		t *target
		keepalive
	}
	palive struct {
		p          *proxy
		stoppedCh  chan struct{}
		toRemoveCh chan *meta.Snode
		other      ratomic.Pointer[meta.Snode] // another primary, if detected
		keepalive
	}
	keepalive struct {
		k            keepaliver
		hb           hbTracker
		statsT       stats.Tracker
		controlCh    chan controlSignal
		retryStop    *cos.StopCh // closed on suspend or stop
		ctrlMu       sync.Mutex
		startedUp    *atomic.Bool
		name         string
		interval     time.Duration // config.Keepalive.Target.Interval or config.Keepalive.Proxy.Interval (10s)
		inProgress   atomic.Bool
		tickerPaused atomic.Bool // suspended (not set when stopped)
	}
	controlSignal struct {
		err error
		msg string
	}

	hbTracker interface {
		HeardFrom(id string, now int64) int64 // callback for 'id' to respond
		TimedOut(id string) bool              // true if 'id' didn't keepalive or called (via "heard") within the interval (above)

		reg(id string)
		set(interval time.Duration) bool
	}
	heartBeat struct {
		last     sync.Map
		interval atomic.Int64 // timeout (ns)
	}
)

// interface guard
var (
	_ cos.Runner = (*talive)(nil)
	_ cos.Runner = (*palive)(nil)

	_ keepaliver = (*talive)(nil)
	_ keepaliver = (*palive)(nil)

	_ hbTracker = (*heartBeat)(nil)
)

////////////
// talive //
////////////

func newTalive(t *target, statsT stats.Tracker, startedUp *atomic.Bool) *talive {
	config := cmn.GCO.Get()
	tkr := &talive{t: t}
	tkr.keepalive.init(tkr, statsT, startedUp, "talive", config.Keepalive.Target.Interval.D())
	return tkr
}

func (tkr *talive) Run() error {
	if stopped := tkr.wait(); stopped {
		return nil
	}

	tkr.prepopulate(tkr.t.owner.smap.get(), tkr.t.SID())

	nlog.Infoln("Starting", tkr.Name())
	tkr._run()
	return nil
}

func (*talive) cfg(config *cmn.Config) *cmn.KeepaliveTrackerConf {
	return &config.Keepalive.Target
}

func (tkr *talive) cluUptime(now int64) time.Duration {
	return tkr.t.cluUptime(now)
}

func (tkr *talive) sendKalive(smap *smapX, timeout time.Duration, _ int64, fast bool) (pid string, status int, err error) {
	t := tkr.t
	if fast {
		// additionally
		interrupted, restarted := t.interruptedRestarted()
		fast = !interrupted && !restarted
	}
	if fast {
		debug.Assert(ec.ECM != nil)
		pid, _, err = t.fastKalive(smap, timeout, ec.ECM.IsActive())
		return pid, 0, err
	}
	return t.slowKalive(smap, tkr.t, timeout)
}

func (tkr *talive) do(config *cmn.Config) (stopped bool) {
	smap := tkr.t.owner.smap.get()
	if smap == nil || smap.validate() != nil {
		return
	}
	if !tkr.timeToPing(smap.Primary.ID()) { // skip sending keepalive
		return
	}
	if stopped = tkr.keepalive.do(smap, tkr.t.si, config); stopped {
		tkr.t.onPrimaryDown(nil /*proxy*/, "")
	}
	return
}

////////////
// palive //
////////////

func newPalive(p *proxy, statsT stats.Tracker, startedUp *atomic.Bool) *palive {
	config := cmn.GCO.Get()
	pkr := &palive{p: p}
	pkr.keepalive.init(pkr, statsT, startedUp, "palive", config.Keepalive.Proxy.Interval.D())
	return pkr
}

func (pkr *palive) Run() error {
	if stopped := pkr.wait(); stopped {
		return nil
	}

	pkr.prepopulate(pkr.p.owner.smap.get(), pkr.p.SID())

	nlog.Infoln("Starting", pkr.Name())
	pkr._run()
	return nil
}

func (*palive) cfg(config *cmn.Config) *cmn.KeepaliveTrackerConf {
	return &config.Keepalive.Proxy
}

func (pkr *palive) cluUptime(now int64) time.Duration {
	return pkr.p.cluUptime(now)
}

func (pkr *palive) sendKalive(smap *smapX, timeout time.Duration, now int64, fast bool) (string, int, error) {
	debug.AssertFunc(func() bool { return !smap.isPrimary(pkr.p.si) })

	if fast {
		pid, hdr, err := pkr.p.fastKalive(smap, timeout, false)
		if err == nil {
			// (shared streams; EC streams)
			if pkr.p.ec.isActive(hdr) {
				pkr.p.ec.setActive(now)
			}
		}
		return pid, 0, err
	}

	return pkr.p.slowKalive(smap, nil /*htext*/, timeout)
}

func (pkr *palive) do(config *cmn.Config) (stopped bool) {
	smap := pkr.p.owner.smap.get()
	if smap == nil || smap.validate() != nil {
		return false
	}
	if smap.isPrimary(pkr.p.si) {
		if !pkr.inProgress.CAS(false, true) {
			nlog.Warningln(pkr.p.String(), "primary keepalive in progress") // NOTE: see wg.Wait() below
			return false
		}
		stopped = pkr.updateSmap(config)
		pkr.inProgress.Store(false)
		return stopped
	}
	if !pkr.timeToPing(smap.Primary.ID()) { // skip sending keepalive
		return false
	}
	if stopped = pkr.keepalive.do(smap, pkr.p.si, config); stopped {
		pkr.p.onPrimaryDown(pkr.p /*self*/, "")
	}
	return stopped
}

// keep-alive nodes in parallel; nodes that fail to respond get removed from the cluster map (Smap)
// (see 'maintenance-mode' comment below)
func (pkr *palive) updateSmap(config *cmn.Config) (stopped bool) {
	var (
		p    = pkr.p
		smap = p.owner.smap.get()
		cnt  = smap.Count()
	)
	pkr.openCh(cnt)
	pkr.other.Store(nil)
	wg := cos.NewClusterWaitGroup(sys.NumCPU(), cnt) // limit parallelism
	for _, nm := range []meta.NodeMap{smap.Tmap, smap.Pmap} {
		for sid, si := range nm {
			if sid == p.SID() {
				continue
			}
			// skipping
			if !pkr.timeToPing(sid) {
				continue
			}
			// in re maintenance-mode nodes:
			// for future activation, passively (ie, no keepalives) keeping them in the cluster map -
			// use apc.ActRmNodeUnsafe to remove, if need be
			if si.InMaintOrDecomm() {
				continue
			}

			// suspended or stopped (when unreachable, each direct call below takes `cplane_operation`)
			if pkr.retryStop.Stopped() {
				wg.Wait()
				pkr.closeCh()
				return true
			}

			// direct call first
			started := mono.NanoTime()
			status, err := pkr.ping(si, config.Timeout.CplaneOperation.D(), false /*retry pub-addr*/)
			if err == nil {
				now := mono.NanoTime()
				pkr.statsT.Add(stats.KeepAliveLatency, now-started)
				pkr.hb.HeardFrom(si.ID(), now) // effectively, yes
				continue
			}
			// otherwise, go keepalive with retries
			nlog.Warningln(pkr.p.String(), "failed to fast-kalive", si.StringEx(), "err: [", err, status, "]")

			pkr.statsT.Inc(stats.ErrKaliveCount)
			wg.Add(1)
			go pkr.goping(si, wg, smap, config)
		}
	}
	wg.Wait()

	if stopped = len(pkr.stoppedCh) > 0; stopped {
		pkr.closeCh()
		return true
	}
	if len(pkr.toRemoveCh) > 0 {
		if pkr.other.Load() == nil {
			pkr.remove()
		} else {
			pkr.closeCh()
		}
	}
	if psi := pkr.other.Load(); psi != nil {
		p.demote(psi)
	}
	return false
}

// discard this sweep's candidates on every exit, including a concurrent handoff
func (pkr *palive) remove() {
	defer pkr.closeCh()
	if !pkr.canRemove(pkr.p.owner.smap.get()) {
		return
	}
	ctx := &smapModifier{pre: pkr._pre, final: pkr._final}
	err := pkr.p.owner.smap.modify(ctx)
	if err != nil {
		if ctx.msg != nil {
			nlog.Errorln("FATAL:", err)
		} else {
			nlog.Warningln(err)
		}
	}
}

// before removing anybody, ask everybody (including nodes skipped by this sweep)
// do not remove when:
// - a vote is in progress or a newer Smap names another primary
// - a majority of active nodes don't confirm this primary (compare with tallyVotes)
func (pkr *palive) canRemove(smap *smapX) bool {
	if !smap.isPrimary(pkr.p.si) {
		return false
	}
	if _, err := smap.HrwProxy(pkr.p.SID()); err != nil {
		return true // no other proxy to elect
	}
	c := pkr.p.bcastCii(smap, true /*checkAll*/)
	if c.voting {
		nlog.Warningln(pkr.p, "vote in progress, keeping", smap.StringEx())
		return false
	}
	if c.other != nil {
		other := &c.other.Smap
		psi := smap.GetProxy(other.Primary.ID)
		if psi == nil { // joined and got elected while we were isolated
			psi = &meta.Snode{}
			psi.Init(other.Primary.ID, apc.Proxy, nil)
			psi.ControlNet.URL = other.Primary.CtrlURL
		}
		pkr.other.Store(psi)
		nlog.Errorf("%s: not removing nodes: another primary %s, Smap v%d - keeping %s", pkr.p, other.Primary.ID, other.Version, smap.StringEx())
		return false
	}

	// decide
	var (
		total        = smap.CountActivePs() + smap.CountActiveTs()
		lost         = total - 1 - c.cntPrimary
		lostMajority = 2*lost > total // the candidate doesn't vote: require a one-vote margin
	)
	if lostMajority {
		nlog.Errorf("%s: not removing nodes: %d out of %d don't confirm this primary - keeping %s", pkr.p, lost, total, smap.StringEx())
		return false
	}
	return true
}

// a proxy disputing our role is alive, including on the last retry
// use the current Smap: this node may have already handed over the primary role (see _setPrimary)
func (pkr *palive) ping(si *meta.Snode, tout time.Duration, retry bool) (int, error) {
	smap := pkr.p.owner.smap.get()
	_, status, err := pkr.p.reqHealth(si, tout, nil, smap, retry)
	if err != nil && si.IsProxy() && isErrPrimaryConflict(err) {
		nlog.Warningln(pkr.p.String(), si.StringEx(), err, smap.StringEx())
		pkr.other.Store(si)
		return status, nil
	}
	return status, err
}

// "slow-kalive"
func (pkr *palive) goping(si *meta.Snode, wg cos.WG, smap *smapX, config *cmn.Config) {
	if len(pkr.stoppedCh) > 0 {
		wg.Done()
		return
	}
	ok, stopped := pkr._pingRetry(si, smap, config)
	if stopped {
		pkr.stoppedCh <- struct{}{}
	}
	if !ok {
		pkr.toRemoveCh <- si
	}
	wg.Done()
}

func (pkr *palive) _pingRetry(si *meta.Snode, smap *smapX, config *cmn.Config) (ok, stopped bool) {
	var (
		tout         = config.Timeout.CplaneOperation.D()
		started      = mono.NanoTime()
		pname, sname = pkr.p.String(), si.StringEx()
	)
	status, err := pkr.ping(si, tout, true /*retry via pub-addr, if different*/)
	if err == nil {
		now := mono.NanoTime()
		pkr.statsT.Add(stats.KeepAliveLatency, now-started)
		pkr.hb.HeardFrom(si.ID(), now) // effectively, yes
		if cmn.Rom.V(5, cos.ModKalive) {
			nlog.Infoln(pname, "slow-kalive", sname, "OK after the first attempt")
		}
		return true, false
	}

	tout = config.Timeout.MaxKeepalive.D()
	nlog.Warningln(pname, "failed to slow-kalive", sname, "- retrying [", err, status, tout, smap.StringEx(), "]")
	pkr.statsT.Inc(stats.ErrKaliveCount)

	ticker := time.NewTicker(cmn.KeepaliveRetryDuration(config))
	ok, stopped = pkr.retry(si, ticker, tout, config.Keepalive.NumRetries)
	ticker.Stop()

	return ok, stopped
}

func (pkr *palive) openCh(daemonCnt int) {
	if pkr.stoppedCh == nil || cap(pkr.stoppedCh) < daemonCnt {
		pkr.stoppedCh = make(chan struct{}, daemonCnt*2)
		pkr.toRemoveCh = make(chan *meta.Snode, daemonCnt*2)
	}
	debug.Assert(len(pkr.stoppedCh) == 0)
	debug.Assert(len(pkr.toRemoveCh) == 0)
}

func (pkr *palive) closeCh() {
	close(pkr.stoppedCh)
	close(pkr.toRemoveCh)
	pkr.stoppedCh, pkr.toRemoveCh = nil, nil
}

// after keepalive retries fail, remove only the node incarnations we probed
func (pkr *palive) _pre(ctx *smapModifier, clone *smapX) error {
	// recheck under the Smap lock after discovery (nodes may keep joining)
	if !ctx.smap.isPrimary(pkr.p.si) {
		return newErrNotPrimary(pkr.p.si, ctx.smap)
	}
	if pkr.p.settingNewPrimary.Load() || pkr.retryStop.Stopped() {
		return fmt.Errorf("%s: interrupted, keeping %s", pkr.p, ctx.smap.StringEx())
	}

	var (
		cnt int
		sb  cos.SB
	)
	sb.Grow(96)
	sb.WriteString("keepalive: removing [")
	for range len(pkr.toRemoveCh) { // no more senders
		probed := <-pkr.toRemoveCh
		sid := probed.ID()
		// may have replied to the discovery broadcast or checked in since the last retry
		if !pkr.timeToPing(sid) {
			continue
		}
		// the node may have entered maintenance or re-registered during retries or discovery
		si := clone.GetActiveNode(sid)
		if si == nil || !si.EqNetID(probed) || !si.SameIncarnation(probed) {
			continue
		}
		if si.IsProxy() {
			clone.delProxy(sid)
			clone.staffIC()
		} else {
			clone.delTarget(sid)
		}
		cnt++
		sb.WriteString(" [")
		sb.WriteString(si.Type())
		sb.WriteUint8(':')
		sb.WriteString(sid)
		sb.WriteString("] ")

		// Remove reverse proxy entry for the node.
		pkr.p.rproxy.nodes.Delete(sid)
	}
	sb.WriteUint8(']')
	metaction := sb.String()
	if cnt == 0 {
		return fmt.Errorf("%s: nothing to do [%s, %s]", pkr.p.si, ctx.smap.StringEx(), metaction)
	}
	ctx.msg = &apc.ActMsg{Value: metaction}
	return nil
}

// after keepalive removes nodes, distribute the Smap and update any new IC members
func (pkr *palive) _final(ctx *smapModifier, clone *smapX) {
	msg := pkr.p.newAmsg(ctx.msg, nil)
	debug.Assert(len(clone.encoded) != 0)
	_ = pkr.p.metasyncer.sync(revsPair{clone, msg})
	pkr.p.syncNewICOwners(ctx.smap, clone)
}

// NOTE: total number of keepalive failures prior to removing a node from Smap: (1 + 1 + kaNumRetries)
func (pkr *palive) retry(si *meta.Snode, ticker *time.Ticker, tout time.Duration, kaNumRetries int) (ok, stopped bool) {
	var i int
	for {
		if !pkr.timeToPing(si.ID()) {
			return true, false
		}
		select {
		case <-ticker.C:
			if !pkr.timeToPing(si.ID()) {
				return true, false // heard from the node, skipping health check
			}
			var (
				started = mono.NanoTime()
				smap    = pkr.p.owner.smap.get()
			)
			status, err := pkr.ping(si, tout, true /*retry via pub-addr, if different*/)
			if pkr.retryStop.Stopped() {
				return false, true
			}
			if err == nil {
				now := mono.NanoTime()
				pkr.statsT.Add(stats.KeepAliveLatency, now-started)
				return true, false
			}

			pkr.statsT.Inc(stats.ErrKaliveCount)
			i++

			if i >= kaNumRetries {
				debug.Assert(i == kaNumRetries)
				nlog.Errorln("slow-kalive failure after", i, "attempts for", si.StringEx(), smap.StringEx())
				return false, false
			}

			if cos.IsUnreachable(err, status) {
				continue
			}
			nlog.Warningf("unexpected error %v(%d) from %s", err, status, si.StringEx())
		case <-pkr.retryStop.Listen():
			return false, true
		}
	}
}

///////////////
// keepalive //
///////////////

func (k *keepalive) Name() string { return k.name }

func (k *keepalive) init(keepaliver keepaliver, statsT stats.Tracker, startedUp *atomic.Bool, name string, ival time.Duration) {
	k.name = name
	k.k = keepaliver
	k.statsT = statsT
	k.startedUp = startedUp
	k.controlCh = make(chan controlSignal) // unbuffered on purpose
	k.retryStop = cos.NewStopCh()
	k.interval = ival
	k.hb = newHB(ival)
}

func (k *keepalive) heardFrom(sid string) int64 {
	return k.hb.HeardFrom(sid, 0 /*now*/)
}

// wait for stats-runner to set startedUp=true
func (k *keepalive) wait() (stopped bool) {
	var ticker *time.Ticker
	if daemon.cli.target.standby {
		ticker = time.NewTicker(waitStandby)
	} else {
		ticker = time.NewTicker(waitSelfJoin)
	}
	stopped = k._wait(ticker)
	ticker.Stop()
	return
}

func (k *keepalive) _wait(ticker *time.Ticker) (stopped bool) {
	for {
		select {
		case <-ticker.C:
			if k.startedUp.Load() { // i.e., `statsRunner.startedUp`
				return false
			}
		case _, ok := <-k.controlCh:
			if !ok {
				return true
			}
		}
	}
}

// prepopulate hb
func (k *keepalive) prepopulate(smap *smapX, self string) {
	for _, nm := range []meta.NodeMap{smap.Pmap, smap.Tmap} {
		for sid := range nm {
			if sid == self {
				continue
			}
			k.hb.reg(sid)
		}
	}
}

func (k *keepalive) _run() {
	var (
		ticker    = time.NewTicker(k.interval)
		lastCheck int64
	)
	if k.paused() { // suspended during startup
		ticker.Stop()
	}
	for {
		select {
		case <-ticker.C:
			lastCheck = mono.NanoTime()
			config := cmn.GCO.Get()
			k.k.do(config)
			k.configUpdate(k.k.cfg(config))
		case sig, ok := <-k.controlCh:
			if !ok {
				ticker.Stop()
				return
			}
			switch sig.msg {
			case kaResumeMsg:
				ticker.Reset(k.interval)
			case kaSuspendMsg:
				ticker.Stop()
			case kaErrorMsg:
				config := cmn.GCO.Get()
				if !k.paused() && mono.Since(lastCheck) >= cmn.KeepaliveRetryDuration(config) {
					lastCheck = mono.NanoTime()
					nlog.Infoln("triggered by", sig.err)
					if stopped := k.k.do(config); stopped && !k.paused() {
						ticker.Stop()
						return
					}
				}
			}
		}
	}
}

func (k *keepalive) configUpdate(cfg *cmn.KeepaliveTrackerConf) {
	if k.hb.set(cfg.Interval.D()) {
		k.interval = cfg.Interval.D()
	}
}

// keepalive => primary
// is called by non-primary proxies and all targets
func (k *keepalive) do(smap *smapX, si *meta.Snode, config *cmn.Config) (stopped bool) {
	var (
		pid     = smap.Primary.ID()
		pname   = meta.Pname(pid)
		tout    = config.Timeout.CplaneOperation.D()
		started = mono.NanoTime()
		sname   = si.String()
	)
	if nlog.Stopping() {
		return true
	}
	fast := k.k.cluUptime(started) > max(k.interval<<2, config.Timeout.Startup.D()>>1)
	cpid, status, err := k.k.sendKalive(smap, tout, started, fast)
	if err == nil {
		now := mono.NanoTime()
		k.statsT.Add(stats.KeepAliveLatency, now-started)
		k.hb.HeardFrom(pid, now) // effectively, yes
		return false
	}

	k.statsT.Inc(stats.ErrKaliveCount)

	if isErrKaliveRejected(err) {
		nlog.Warningln(sname, "=>", meta.Pname(cpid), err)
		return false
	}

	debug.AssertFunc(func() bool { return cpid == pid && cpid != si.ID() })
	nlog.Warningln(sname, "=>", pname, "failure - retrying: [", fast, tout, err, status, "]")

	//
	// retry
	//
	var (
		ticker = time.NewTicker(cmn.KeepaliveRetryDuration(config))
		i      int
	)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			// NOTE: suspecting primary down, not checking k.timeToPing(smap.Primary),
			// and therefore not skipping keepalive req (compare with palive.retry)
			i++
			started := mono.NanoTime()
			pid, status, err = k.k.sendKalive(nil, tout, started, false /*fast*/)
			if pid == si.ID() || k.retryStop.Stopped() {
				return false // elected or interrupted during the request
			}
			pname = meta.Pname(pid)
			if err == nil {
				now := mono.NanoTime()
				k.statsT.Add(stats.KeepAliveLatency, now-started)
				nlog.Infoln(sname, "=>", pname, "OK after", i, "attempt"+cos.Plural(i), "tout", tout)
				return false
			}
			if isErrKaliveRejected(err) {
				nlog.Warningln(sname, "=>", pname, err)
				return false
			}
			// repeat up to `kaNumRetries` times with max-keepalive timeout
			tout = config.Timeout.MaxKeepalive.D()

			if i == config.Keepalive.NumRetries {
				nlog.Warningln(sname, "=>", pname, "failed after", i, "attempts")
				return true
			}
			if cos.IsUnreachable(err, status) {
				continue
			}
			if nlog.Stopping() {
				return true
			}
			err = fmt.Errorf("%s: unexpected response from %s: %w(%d)", sname, pname, err, status)
			nlog.Warningln(err)
		case <-k.retryStop.Listen():
			return false // interrupted locally, no election
		}
	}
}

func (k *keepalive) timeToPing(sid string) bool {
	return k.hb.TimedOut(sid)
}

func (k *keepalive) Stop(err error) {
	nlog.Infof("Stopping %s, err: %v", k.Name(), err)
	k.ctrl(kaStopMsg)
}

func (k *keepalive) ctrl(msg string) {
	// only the runner receives control messages. suspend waits for all retries
	// to return before resume can replace retryStop.
	k.ctrlMu.Lock()
	defer k.ctrlMu.Unlock()
	if k.retryStop.Stopped() && !k.paused() {
		return // stopped
	}
	switch msg {
	case kaStopMsg:
		k.tickerPaused.Store(false)
		k.retryStop.Close()
		close(k.controlCh)
		return
	case kaSuspendMsg:
		if k.paused() {
			return
		}
		k.tickerPaused.Store(true)
		k.retryStop.Close()
	case kaResumeMsg:
		if !k.paused() {
			return
		}
		k.retryStop = cos.NewStopCh()
		k.tickerPaused.Store(false)
	}
	nlog.Infof("Sending %q on the control channel", msg)
	k.controlCh <- controlSignal{msg: msg}
}

func (k *keepalive) paused() bool { return k.tickerPaused.Load() }

///////////////
// heartBeat //
///////////////

func newHB(interval time.Duration) *heartBeat {
	hb := &heartBeat{}
	hb.interval.Store(int64(interval))
	return hb
}

func (hb *heartBeat) HeardFrom(id string, now int64) int64 {
	var (
		val   *int64
		v, ok = hb.last.Load(id)
	)
	if now == 0 {
		now = mono.NanoTime()
	}
	if ok {
		val = v.(*int64) // almost always
	} else {
		val = new(int64)
		hb.last.Store(id, val)
	}
	ratomic.StoreInt64(val, now)
	return now
}

func (hb *heartBeat) TimedOut(id string) bool {
	v, ok := hb.last.Load(id)
	if !ok {
		return true
	}
	val := v.(*int64)
	tim := ratomic.LoadInt64(val)

	return mono.Since(tim) > time.Duration(hb.interval.Load())
}

func (hb *heartBeat) reg(id string) { hb.last.Store(id, new(int64)) }

func (hb *heartBeat) set(interval time.Duration) bool {
	return hb.interval.Swap(int64(interval)) != int64(interval)
}
