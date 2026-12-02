// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	ratomic "sync/atomic"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/xact"
)

// Rebalance metadata is distributed to trigger global (a.k.a. cluster) rebalance.
// This (distribution) happens:
// - when a new target node joins cluster;
// - at startup, when cluster detects unfinished (aborted) rebalance;
// - when we remove a target while some bucket(s) are erasure-coded
//   (we then must redistribute slices);
// - upon bucket rename:
//    1. bucket is renamed (and the paths of the objects change)
//    2. rebalance must be started to redistribute the objects to the targets
//       depending on HRW;
// - when requested by user (`ais start rebalance` or REST API);
// - upon target node powercycle (and more).

type (
	// rebMD is revs (see metasync) which is distributed by primary proxy to
	// the targets. It is distributed when some kind of rebalance is required.
	rebMD struct {
		meta.RMD
		doneSmapVer atomic.Int64 // primary only: Smap version covered by this (completed, full) rebalance
	}

	// rmdOwner is used to keep the information about the rebalances. Currently
	// it keeps the Version of the latest rebalance.
	rmdOwner struct {
		rmd   ratomic.Pointer[rebMD]
		cluID string
		fpath string
		sync.Mutex
		interrupted atomic.Bool // when joining target reports interrupted rebalance
		starting    atomic.Bool // when starting up
	}

	rmdModifier struct {
		pre   func(ctx *rmdModifier, clone *rebMD)
		final func(ctx *rmdModifier, clone *rebMD)

		prev    *rebMD // pre-modification rmd
		cur     *rebMD // CoW clone
		p       *proxy
		smapCtx *smapModifier
		bck     *cmn.Bck // optional bucket scope for status queries

		rebID string // cluster-wide rebalance ID, "g[uuid]" in the logs
		cluID string // cluster ID (== smap.UUID) - never changes

		wait    bool
		limited bool // cleanup mode or limited-scope (bucket[/prefix]) - not a full rebalance
	}
)

// interface guard
var _ revs = (*rebMD)(nil)

// as revs
func (*rebMD) tag() string       { return revsRMDTag }
func (r *rebMD) version() int64  { return r.Version }
func (r *rebMD) uuid() string    { return r.CluID }
func (r *rebMD) marshal() []byte { return cos.MustMarshal(r) }
func (*rebMD) jit(p *proxy) revs { return p.owner.rmd.get() }
func (*rebMD) sgl() *memsys.SGL  { return nil }

func (r *rebMD) inc() { r.Version++ }

func (r *rebMD) clone() *rebMD {
	return &rebMD{RMD: r.RMD}
}

func (r *rebMD) String() string {
	if r == nil {
		return "RMD <nil>"
	}
	return fmt.Sprintf("RMD v%d[%s, %v]", r.Version, r.CluID, r.TargetIDs)
}

//////////////
// rmdOwner //
//////////////

func newRMDOwner(config *cmn.Config) *rmdOwner {
	rmdo := &rmdOwner{fpath: filepath.Join(config.ConfigDir, fname.Rmd)}
	rmdo.put(&rebMD{})
	return rmdo
}

func (r *rmdOwner) persist(rmd *rebMD) error {
	return jsp.SaveMeta(r.fpath, rmd, nil /*wto*/)
}

func (r *rmdOwner) load() {
	rmd := &rebMD{}
	_, err := jsp.LoadMeta(r.fpath, rmd)
	if err == nil {
		r.put(rmd)
		return
	}
	if !cos.IsNotExist(err) {
		nlog.Errorln("failed to load RMD:", err)
		nlog.Infoln("Warning: make sure to properly decommission previously deployed clusters, proceeding anyway...")
	}
}

func (r *rmdOwner) put(rmd *rebMD) { r.rmd.Store(rmd) }
func (r *rmdOwner) get() *rebMD    { return r.rmd.Load() }

func (r *rmdOwner) synch(rmd *rebMD, locked bool) (err error) {
	if !locked {
		r.Lock()
	}
	r.put(rmd)
	err = r.persist(rmd)
	debug.AssertNoErr(err)
	if !locked {
		r.Unlock()
	}
	return err
}

func (r *rmdOwner) modify(ctx *rmdModifier) (clone *rebMD, err error) {
	r.Lock()
	clone, err = r.do(ctx)
	r.Unlock()

	if err == nil && ctx.final != nil {
		ctx.final(ctx, clone)
	}
	return
}

const rmdFromAnother = `
%s: RMD v%d (cluster ID %q) belongs to a different cluster %q

-----------------
To troubleshoot:
1. first, make sure you are not trying to run two different clusters that utilize (or include) the same machine
2. remove possibly misplaced RMD from the %s (located at %s)
3. restart %s
-----------------`

func (r *rmdOwner) newClusterIntegrityErr(node, otherCID, haveCID string, version int64) (err error) {
	return fmt.Errorf(rmdFromAnother, node, version, haveCID, otherCID, node, r.fpath, node)
}

func (r *rmdOwner) do(ctx *rmdModifier) (clone *rebMD, err error) {
	ctx.prev = r.get()

	if r.cluID == "" {
		r.cluID = ctx.cluID
	}
	if ctx.smapCtx == nil {
		return
	}
	if r.cluID == "" {
		r.cluID = ctx.smapCtx.smap.UUID
	} else if r.cluID != ctx.smapCtx.smap.UUID {
		err := r.newClusterIntegrityErr("primary", ctx.smapCtx.smap.UUID, r.cluID, ctx.prev.Version)
		cos.ExitLog(err) // FATAL
	}

	clone = ctx.prev.clone()
	clone.TargetIDs = nil
	clone.PlacementBMDVersion = 0
	clone.CluID = r.cluID
	debug.AssertFunc(func() bool { return cos.IsValidUUID(clone.CluID) }, clone.CluID)
	ctx.pre(ctx, clone) // `pre` callback

	if err = r.persist(clone); err == nil {
		r.put(clone)
	}
	ctx.cur = clone
	ctx.rebID = xact.RebID2S(clone.Version) // new rebID
	return
}

/////////////////
// rmdModifier //
/////////////////

func rmdInc(_ *rmdModifier, clone *rebMD) { clone.inc() }

// via `rmdModifier.final`
func rmdSync(m *rmdModifier, clone *rebMD) {
	debug.Assert(m.cur == clone)
	m.listen(nil)

	msg := &actMsgExt{
		ActMsg: apc.ActMsg{
			Value:  m.smapCtx.msg.Value, // from the original action msg
			Name:   m.smapCtx.msg.Name,  // ditto
			Action: apc.ActRebalance,
		},
		UUID: m.rebID, // user-requested rebalance
	}
	wg := m.p.metasyncer.sync(revsPair{m.cur, msg})
	if m.wait {
		wg.Wait()
	}
}

// Admin-initiated membership-change serialization is based on two markers
// that are intended to overlap:
// - [ beginMembership .. endMembership ]
//   - [ listen() ............... notifs.done ] => postRm
//
// The flow:
// - with a single exception of self-join,
//   listen() is called strictly from inside (beginMembership, endMembership) bracket
// - it installs notification listener, that in turn
// - will fail errRebRunning() when there's an attempt to start concurrent membership change
// - with postRm() below - the final closing bracket
//
// See also:
// - `receiveRMD` (upon termination, notify IC)
//
// TODO: listen() must gracefully terminate in two cases:
// - a participating target removes itself (rmSelf, e.g. pod deletion), so its
//   final rebalance notification may never arrive;
// - a target self-joins (via restart or new start) while a membership change is in progress
//   (leading to new Smap still carrying unresolved maintenance/decommission state)

func (m *rmdModifier) listen(cb func(nl nl.Listener)) {
	var (
		tsis meta.Nodes // case: apc.ActStopMaintenance
		tids []string   // case: apc.ActSelfJoinTarget

		nl        *xact.NotifXactListener
		notifiers meta.NodeMap
		action    = m.smapCtx.msg.Action
	)

	// left in maintenance w/out post-rebalance
	maint := _bareMaint(m.smapCtx.smap)

	switch action {
	case apc.ActSelfJoinTarget:
		// manually add joining target to notifiers
		debug.Assert(m.smapCtx.nsi != nil) // ('n' for "new")
		tids = m.cur.TargetIDs

		debug.Func(func() {
			debug.Assertf(len(tids) > 0 && slices.Contains(tids, m.smapCtx.nsi.ID()),
				"expecting RMD/Smap consistency, got %v vs %q", tids, m.smapCtx.nsi.ID())
		})

		// expecting 'rebalanced-finished' notification from the joining target as well
		notifiers = m.smapCtx.smap.Tmap.ActiveMap()
		notifiers[m.smapCtx.nsi.ID()] = m.smapCtx.nsi

	case apc.ActStopMaintenance:
		// manually add (maintenance => active) targets to notifiers
		notifiers = m.smapCtx.smap.Tmap.ActiveMap()
		for _, sid := range m.smapCtx.nodeIDs() {
			debug.Func(func() { debug.AssertNoErr(cos.ValidateDaemonID(sid)) })
			si := m.smapCtx.smap.GetNode(sid)
			debug.Func(func() {
				debug.Assertf(si != nil, "%s: missing %s in %s", apc.ActStopMaintenance, sid, m.smapCtx.smap.StringEx())
			})
			if si != nil && si.IsTarget() {
				// as far as rebalancing, proxy stop-maintenance is inconsequential
				tsis = append(tsis, si)
				notifiers[si.ID()] = si
			}
		}
	}
	if len(maint) > 0 {
		if notifiers == nil {
			notifiers = m.smapCtx.smap.Tmap.ActiveMap()
		}
		for _, tsi := range maint {
			notifiers[tsi.ID()] = tsi
		}
	}

	//
	// construct notification listener and start listening (in prxnotif)
	//
	var bcks []*cmn.Bck
	if m.bck != nil {
		bcks = []*cmn.Bck{m.bck}
	}
	nl = xact.NewXactNL(m.rebID, apc.ActRebalance, &m.smapCtx.smap.Smap, notifiers, bcks...)
	nl = nl.WithCause(action)
	nl.SetOwner(equalIC)

	f := m.log
	if cb != nil {
		f = cb
	}
	if len(maint) != 0 {
		f = m.withCompleteMaint(f, maint)
	}
	if !m.limited {
		f = m.withRebDone(f)
	}
	nl.F = f

	for _, tsi := range tsis {
		// apc.ActStopMaintenance: the target is transitioning: maintenance => active
		// - the target is excluded from nl.ActiveSrsc via NewNLB=>ActiveSrcs=>ActiveMap() construction
		// - add it back
		nl.ActiveSrcs[tsi.ID()] = tsi
	}
	for _, tsi := range maint {
		nl.ActiveSrcs[tsi.ID()] = tsi // ditto
	}
	if cmn.Rom.V(4, cos.ModAIS) {
		nlog.Infoln("rmd.listen:", action, "nodes:", m.smapCtx.nodeIDs(),
			"reb:", m.rebID, "notifiers:", len(nl.Notifiers()), "active:", nl.ActiveCount())
	}
	err := m.p.notifs.add(nl)
	debug.AssertNoErr(err)
}

// record Smap version upon successful completion (see fast rejoin)
func (m *rmdModifier) withRebDone(f func(nl.Listener)) func(nl.Listener) {
	sver := m.smapCtx.nver
	if sver == 0 {
		sver = m.smapCtx.smap.Version
	}
	return func(l nl.Listener) {
		if !l.IsAborted() && l.ErrCnt() == 0 {
			m.cur.doneSmapVer.Store(sver)
		}
		f(l)
	}
}

// called when rebalance is done:
// deactivate or remove node from the cluster (as per msg.Action)
func (m *rmdModifier) postRm(nl nl.Listener) {
	if cmn.Rom.V(4, cos.ModAIS) {
		nlog.Infoln("rmd.postRm:", m.smapCtx.msg.Action, "nodes:", m.smapCtx.nodeIDs(), "reb:", nl.UUID(), "errors:", nl.ErrCnt())
	}
	var (
		p      = m.p
		smap   = p.owner.smap.get()
		sids   = m.smapCtx.nodeIDs()
		nodes  = make(meta.Nodes, 0, len(sids))
		snames = make([]string, 0, len(sids))
		xname  = "rebalance[" + nl.UUID() + "]"
		warn   string
	)
	for _, sid := range m.smapCtx.nodeIDs() {
		si := m.smapCtx.smap.GetNode(sid)
		debug.Func(func() { debug.Assertf(si != nil, "missing %s in %s", sid, m.smapCtx.smap.StringEx()) })
		if si != nil {
			nodes = append(nodes, si)
			snames = append(snames, si.StringEx())
		}
	}
	if m.smapCtx.msg.Action == apc.ActStartMaintenance || m.smapCtx.msg.Action == apc.ActShutdownNode {
		warn = fmt.Sprintf("mark %v for maintenance mode in the current %s", snames, smap.StringEx())
	} else {
		warn = fmt.Sprintf("remove %v from the current %s", snames, smap.StringEx())
	}
	debug.AssertFunc(func() bool { return nl.UUID() == m.rebID })

	if nl.ErrCnt() == 0 {
		nlog.Infoln("post-rebalance commit:", warn)
		if _, err := p.rmNodesFinal(m.smapCtx.msg, nodes, snames, m.smapCtx); err != nil {
			nlog.Errorln(err)
		}
		return
	}

	m.log(nl)
	nlerr := nl.Err()

	rmd := p.owner.rmd.get()
	if nlerr == cmn.ErrXactRenewAbort || nlerr.Error() == cmn.ErrXactRenewAbort.Error() || m.cur.Version < rmd.Version {
		nlog.Errorf("Warning: %s (%s) got renewed (interrupted) - will not %s (%s)", xname, m.smapCtx.smap, warn, rmd)
		return
	}
	if m.smapCtx.msg.Action != apc.ActRmNodeUnsafe && m.smapCtx.msg.Action != apc.ActDecommissionNode {
		nlog.Errorf("operation %q => %s (%s) failed - will not %s", m.smapCtx.msg.Action, xname, m.smapCtx.smap, warn)
		return
	}

	// go ahead to decommission anyway
	nlog.Errorf("given %q operation and despite [%v] - proceeding to %s", m.smapCtx.msg.Action, nlerr, warn)
	if _, err := p.rmNodesFinal(m.smapCtx.msg, nodes, snames, m.smapCtx); err != nil {
		nlog.Errorln(err)
	}

	//
	// TODO: bcast targets to re-rebalance for the same `m.rebID` iff there isn't a new one that's running or about to run
	//
}

// targets in maintenance mode w/out post-rebalance - transition interrupted:
// - rebalance renewed or aborted, or
// - completed w/ --no-rebalance
// see: "Incomplete Transitions" in docs/lifecycle_node.md
func _bareMaint(smap *smapX) (maint meta.Nodes) {
	for _, tsi := range smap.Tmap {
		if tsi.Flags.IsAnySet(meta.SnodeMaintPostReb | meta.SnodeDecomm) {
			continue
		}
		if tsi.Flags.IsSet(meta.SnodeMaint) { // same as tsi.InMaint()
			maint = append(maint, tsi)
		}
	}
	return maint
}

func (m *rmdModifier) withCompleteMaint(f func(nl.Listener), maint meta.Nodes) func(nl.Listener) {
	return func(nl nl.Listener) {
		f(nl)
		m.completeMaint(nl, maint)
	}
}

// upon full and successful global rebalance (that is, not renewed, not aborted,
// no errors, and not limited in scope): complete maintenance transition for all
// participating bare-maintenance targets
func (m *rmdModifier) completeMaint(nl nl.Listener, maint meta.Nodes) {
	const tag = "complete-maint-post-reb:"
	if m.limited || nl.ErrCnt() > 0 || nl.IsAborted() {
		return
	}
	p := m.p
	sids := make([]string, 0, len(maint))
	for _, tsi := range maint {
		sids = append(sids, tsi.ID())
	}
	msg := &apc.ActMsg{Action: apc.ActStartMaintenance}
	val := &apc.ActValRmNode{}
	val.SetIDs(sids...)
	msg.Value = val

	ctx := &smapModifier{
		pre:   func(ctx *smapModifier, clone *smapX) error { return p._completeMaintPostReb(ctx, clone, m) },
		final: p._syncFinal,
		sids:  sids,
		msg:   msg,
	}
	if err := p.owner.smap.modify(ctx); err != nil && !errors.Is(err, errSmapNoChange) {
		nlog.Warningln(p.String(), tag, "rebalance["+nl.UUID()+"]", sids, err)
	}
}

func (m *rmdModifier) log(nl nl.Listener) {
	debug.AssertFunc(func() bool { return nl.UUID() == m.rebID })
	var (
		err  = nl.Err()
		abrt = nl.IsAborted()
		name = "rebalance[" + nl.UUID() + "]"
	)
	switch {
	case err == nil && !abrt:
		nlog.InfoDepth(1, name, "done")
	case abrt:
		debug.Func(func() { debug.Assert(err != nil, nl.String()+" - aborted w/ no errors") })
		nlog.ErrorDepth(1, name, err)
	default:
		nlog.ErrorDepth(1, name, "failed:", err)
	}
}
