// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/hk"
)

// Software compatibility between nodes running different versions (rolling upgrade).
// Rules:
// - members of a mixed-version cluster must always be able to exchange cluster-level metadata;
// - an added `omitempty` field stays zero until every member decodes it; downgrade is not supported;
// - set stored-data fields (placement, on-demand RL, on-disk format) only when every member supports them.
//   once set, refuse to join older nodes (see joinReq).
// - Smap.SoftVersion: persisted minimum version for joining nodes, independent of the primary's build;
// - Snode.SoftVersion: last known version for display and proxy selection;
// - elections: prefer proxies at or above the primary's version. Smap.SoftVersion never overrides a majority vote.
// - release thresholds and MinVerNodeJoin: cmn/ver_const.go.
//
// Node-version tracking (primary-side): only direct reports from the current term.
// - observed: absence means unknown, including after primary reelection;
// - startup discovery: fill missing observations from HdrNodeVersion in Smap-vote replies;
// - check incarnation when relying on a report, not when comparing a fresh header;
// - clean up the map after all members report our version; restart on a mixed join;
// - self-join, admin-join, and slow keepalive: recorded under the Smap lock once accepted;
// - fast keepalive: first and unchanged reports skip the Smap lock; changed reports take it;
// - callers must enforce the version boundary first.
//
// TODO:
// - once cmn.MinVerNodeJoin >= 5.3:
//   * stamp Snode.SoftVersion upon join
//   * remove code marked "[backward compatibility]" with pre-5.2 and pre-5.3 (see cmn/ver_const.go)
// - joinReq: add cmn.Bprops.OnDiskFormat once the first format bit is defined
// - raise Smap.SoftVersion beyond cmn.Ver5_3: when and by whom
// - force-join: check every source node against the destination's join requirements before commit (ais/psetforce)
// - housekeeping: reset the publication backoff upon an admitted version change
// - one Smap update per member after electing a primary that missed the publication
//   * what: votes recover Smap.SoftVersion but not the members' versions; the next keepalive from
//     each member then updates and metasyncs the Smap (see joinKalive)
//   * how: record the reports without updating the Smap, set all versions at once when housekeeping
//   * whether: correct and rare; only matters with hundreds of nodes (see logSoftVersion)
// - missed Smap.SoftVersion when the only nodes that have it do not reply to the vote request
//   * what: joinReq may admit pre-5.3 nodes until the new primary publishes (about timeout.startup_time)
//   * how: following an election with unanswered votes, reject pre-5.3 joins until all members report
//   * whether: probably not; requires a partial publication, primary failure, no reply from the nodes
//     that have it, and a pre-5.3 node joining - all within about a minute

// both the primary and the joining node require at least cmn.MinVerNodeJoin
// (pre-5.0 nodes do not send apc.HdrNodeVersion - hence, empty is rejected)
const (
	uptip = "(tip: upgrade the cluster to " + cmn.MinVerNodeJoin + " or later first)"
)

// primary: retry intervals to publish node software versions
const (
	softVerRetryMin = 10 * time.Second // recheck after pruning a stale report
	softVerRetryMax = time.Hour
)

type nodeReport struct {
	ver string
	key []byte // immutable verifying key
}

func (p *proxy) noteNodeVersion(nsi *meta.Snode, nverStr string, nversParsed cos.Version) {
	debug.Assert(nverStr != "", nsi) // boundary enforced prior to tracking
	versions := p.primary().reg.softVers.Load()
	if versions == nil {
		return
	}
	old, ok := versions.Swap(nsi.ID(), &nodeReport{nverStr, nsi.VerifyingKey})
	if nverStr != cmn.VersionAIStore && (!ok || old.(*nodeReport).ver != nverStr) {
		_warnNodeVer(nsi, nverStr, nversParsed)
	}
}

// fill gaps from startup discovery; a join or keepalive takes precedence
func (p *proxy) noteDiscoveredVersions(smap *smapX, results sliceResults) {
	p.owner.smap.mu.Lock()
	defer p.owner.smap.mu.Unlock()
	if p.owner.smap.get() != smap || p.prim == nil {
		return
	}
	versions := p.prim.reg.softVers.Load()
	if versions == nil {
		return
	}
	for _, res := range results {
		if res.err != nil {
			continue
		}
		cm := res.v.(*cluMeta)
		ver := res.header.Get(apc.HdrNodeVersion)
		if !cos.VersionAtLeast(ver, cmn.MinVerNodeJoin) || !res.si.EqNetID(cm.SI) || !res.si.SameIncarnation(cm.SI) {
			continue
		}
		versions.LoadOrStore(res.si.ID(), &nodeReport{ver, res.si.VerifyingKey})
	}
}

// never use a saved or relayed Snode version to authorize a change
func (pr *primary) nodeVer(si *meta.Snode) string {
	ver, _ := pr._nodeVer(si, false)
	return ver
}

// prune only while holding the Smap lock and checking the current membership
func (pr *primary) _nodeVer(si *meta.Snode, prune bool) (ver string, pruned bool) {
	versions := pr.reg.softVers.Load()
	if versions == nil {
		return cmn.VersionAIStore, false
	}
	if v, ok := versions.Load(si.ID()); ok {
		report := v.(*nodeReport)
		if cos.CryptoEqual(si.VerifyingKey, report.key) {
			return report.ver, false
		}
		if prune {
			// let the next fast keepalive refresh even an unchanged version
			pruned = versions.CompareAndDelete(si.ID(), report)
		}
	}
	return "", pruned
}

// node name => version: published Smap entries, otherwise the primary's observations
func (p *proxy) softVersions(smap *smapX) *apc.SoftVersions {
	var (
		pr  = p.primary()
		out = &apc.SoftVersions{Nodes: cos.NewStrKVs(smap.Count()), Level: smap.SoftVersion}
	)
	for _, nodes := range []meta.NodeMap{smap.Pmap, smap.Tmap} {
		for sid, si := range nodes {
			ver := si.SoftVersion
			switch {
			case sid == p.SID():
				ver = cmn.VersionAIStore
			case ver == "":
				ver = pr.nodeVer(si)
			}
			out.Nodes[si.Name()] = ver
		}
	}
	return out
}

// skip the housekeeping timer; recheck under the Smap lock as usual
func (p *proxy) forceSoftVersion(w http.ResponseWriter, r *http.Request) {
	var err error
	p.owner.smap.mu.Lock()
	if smap := p.owner.smap.get(); smap.SoftVersion == "" {
		err = p._checkMembersVer(smap, apc.ActSetSoftVersion, cmn.Ver5_3, 0, "", true /*prune*/)
	}
	p.owner.smap.mu.Unlock()
	if err != nil {
		p.writeErr(w, r, err, http.StatusConflict)
		return
	}
	if err = p.publishSoftVersions(); err != nil {
		if err == errSmapNoChange {
			p.writeErrStatusf(w, r, http.StatusConflict, "%s: membership or node versions changed - retry", apc.ActSetSoftVersion)
			return
		}
		p.writeErr(w, r, err)
	}
}

// under the Smap lock, including members in maintenance
func (p *proxy) cleanupSoftVers(smap *smapX) bool {
	pr := p.primary()
	if smap.SoftVersion == "" || !smap.isPrimary(p.si) || smap != p.owner.smap.get() {
		return false
	}
	all := true
	for _, nodes := range []meta.NodeMap{smap.Pmap, smap.Tmap} {
		for sid, si := range nodes {
			if sid == p.SID() {
				continue
			}
			if ver, _ := pr._nodeVer(si, true /*prune*/); ver != cmn.VersionAIStore || si.SoftVersion != cmn.VersionAIStore {
				all = false // keep pruning
			}
		}
	}
	if !all {
		return false
	}
	if versions := pr.reg.softVers.Swap(nil); versions != nil {
		versions.Clear()
		nlog.Infoln(p.String(), "cleaned up node version reports:", smap.StringEx(), "all members run", cmn.VersionAIStore)
	}
	return true
}

const hkSoftVersions = "soft-versions" + hk.NameSuffix

type softVersionHK struct {
	p     *proxy
	retry time.Duration // owned by hk, reset on promotion
	busy  atomic.Bool
}

// primary startup, election, force-join rollback, or first mixed join
func (p *proxy) regSoftVersionHK() {
	smap := p.owner.smap.get()
	if !smap.isPrimary(p.si) || p.primary().reg.softVers.Load() == nil {
		return
	}
	startup := cmn.GCO.Get().Timeout.Startup.D()
	h := &softVersionHK{p: p, retry: min(startup, softVerRetryMax)}
	// rapid re-election may precede the previous callback's next run
	hk.UnregIf(hkSoftVersions, h.housekeep)
	hk.Reg(hkSoftVersions, h.housekeep, startup)
}

func (h *softVersionHK) backoff() time.Duration {
	d := h.retry
	h.retry = min(2*d, softVerRetryMax)
	return d
}

func (h *softVersionHK) housekeep(now int64) time.Duration {
	p := h.p
	smap := p.owner.smap.get()
	if !smap.isPrimary(p.si) || p.primary().reg.softVers.Load() == nil || nlog.Stopping() {
		return hk.UnregInterval
	}
	if remaining := cmn.GCO.Get().Timeout.Startup.D() - p.cluUptime(now); remaining > 0 {
		return remaining
	}
	if p.owner.rmd.starting.Load() {
		return h.backoff()
	}

	if !p.owner.smap.mu.TryLock() {
		return h.retry // busy: retry without growing the backoff
	}
	defer p.owner.smap.mu.Unlock()
	smap = p.owner.smap.get()
	if !smap.isPrimary(p.si) {
		return hk.UnregInterval
	}
	if smap.SoftVersion != "" {
		if p.cleanupSoftVers(smap) {
			return hk.UnregInterval
		}
		return h.backoff()
	}

	// check all members (including maintenance) before cloning the Smap
	var (
		pr     = p.primary()
		nwait  int    // number of members with unknown or older versions
		first  string // the first one, to log
		pruned bool
	)
	for _, nodes := range []meta.NodeMap{smap.Pmap, smap.Tmap} {
		for sid, si := range nodes {
			if sid == p.SID() {
				continue
			}
			ver, stale := pr._nodeVer(si, true /*prune*/)
			if !cos.VersionAtLeast(ver, cmn.Ver5_3) {
				if nwait == 0 {
					first = _verTag(si, ver)
				}
				nwait++ // keep pruning
			}
			pruned = pruned || stale
		}
	}
	if nwait > 0 {
		nlog.Infoln(p.String(), "waiting to publish node software versions:", nwait, "unknown or older, including", first)
		if pruned {
			// the next keepalive refreshes the report: recheck soon, without growing the backoff
			ka := cmn.GCO.Get().Keepalive
			d := max(ka.Proxy.Interval.D(), ka.Target.Interval.D())
			return cos.ClampDuration(2*d, softVerRetryMin, h.retry)
		}
		return h.backoff()
	}

	// stop on the next run after cleanup or demotion
	if h.busy.CAS(false, true) {
		go func() {
			defer h.busy.Store(false)
			if err := p.publishSoftVersions(); err != nil && err != errSmapNoChange {
				nlog.Errorln(err)
			}
		}()
	}
	return h.backoff()
}

func (p *proxy) publishSoftVersions() error {
	// retry metasync even if Smap.SoftVersion was already saved locally
	smap := p.owner.smap.get()
	if smap.SoftVersion == "" {
		ctx := &smapModifier{pre: p._publishVersions, final: func(_ *smapModifier, clone *smapX) {
			smap = clone
		}}
		if err := p.owner.smap.modify(ctx); err != nil {
			return err
		}
	}
	if !smap.isPrimary(p.si) || p.settingNewPrimary.Load() {
		return errSmapNoChange
	}

	// outside the Smap lock; a drained request never updates the count
	failed := atomic.NewInt32(-1)
	msg := p.newAmsgStr("publish node software versions", nil)
	p.metasyncer.syncWithCount(failed, revsPair{smap, msg}).Wait()
	cur := p.owner.smap.get()
	ok := failed.Load() == 0 && !nlog.Stopping()
	// a rejoin can advance the Smap while metasync retries
	if ok && cur.Version > smap.Version && cur.isPrimary(p.si) &&
		cur.UUID == smap.UUID && cur.SoftVersion == smap.SoftVersion {
		nlog.Infof("%s: software level %s retained in %s (advanced from %s during metasync)", p, cur.SoftVersion, cur, smap)
		return nil
	}
	if !ok || cur != smap {
		err := fmt.Errorf("%s: software level %s saved locally, distribution unconfirmed for %s - retry", p, smap.SoftVersion, smap)
		return cmn.NewErrHTTP(nil, err, http.StatusServiceUnavailable)
	}
	nlog.Infoln(p.String(), "published node software versions:", smap.StringEx(), "cluster software level", smap.SoftVersion)
	return nil
}

// before first publication, recheck the primary and all member versions under the Smap lock
func (p *proxy) _publishVersions(ctx *smapModifier, clone *smapX) error {
	if !clone.isPrimary(p.si) || clone.SoftVersion != "" || p.settingNewPrimary.Load() {
		return errSmapNoChange
	}
	if !p.primary().setSoftVersion(clone, p.SID()) {
		return errSmapNoChange
	}
	clone.SoftVersion = cmn.Ver5_3
	clone.Version++
	// the same completed rebalance still covers this Smap (fast rejoin)
	ctx.post = func(ctx *smapModifier, clone *smapX) {
		p.owner.rmd.get().doneSmapVer.CAS(ctx.smap.Version, clone.Version)
		p.cleanupSoftVers(clone)
	}
	return nil
}

// upon promotion, log cluster software version and the number of members with missing versions
// (each one takes a separate Smap update - see TODO)
func (p *proxy) logSoftVersion(smap *smapX) {
	if smap.SoftVersion == "" {
		nlog.Infoln(p.String(), "new primary: cluster software version not published")
		return
	}
	var missing int
	for _, nodes := range []meta.NodeMap{smap.Pmap, smap.Tmap} {
		for _, si := range nodes {
			if si.SoftVersion == "" {
				missing++
			}
		}
	}
	nlog.Infoln(p.String(), "new primary: cluster software version", smap.SoftVersion, "missing node versions:", missing)
}

func supportedSoftVersion(level string) bool {
	return cos.VersionAtLeast(level, cmn.Ver5_3) && cos.VersionAtLeast(cmn.VersionAIStore, level)
}

func (m *smapX) checkSoftVersion() error {
	level := m.SoftVersion
	if level != "" && !supportedSoftVersion(level) {
		return fmt.Errorf("%s: unsupported cluster software level %q (running %s)", m, level, cmn.VersionAIStore)
	}
	return nil
}

// compare cluster software versions independently of the Smap revision
func (m *smapX) higherSoftVersion(other *smapX) bool {
	return m.SoftVersion != "" && m.SoftVersion != other.SoftVersion && !cos.VersionAtLeast(other.SoftVersion, m.SoftVersion)
}

// under the Smap lock:
// - first publication requires all reports (including maintenance)
// - startup: stamp compatible reports, keep the rest as last known (recheckStartup removes known incompatible members)
func (pr *primary) setSoftVersion(clone *smapX, pid string) bool {
	level := cos.Left(clone.SoftVersion, cmn.Ver5_3)
	for _, nodes := range []meta.NodeMap{clone.Pmap, clone.Tmap} {
		for sid, si := range nodes {
			if sid == pid {
				continue
			}
			ver := pr.nodeVer(si)
			if cos.VersionAtLeast(ver, level) {
				si.SoftVersion = ver
				continue
			}
			if clone.SoftVersion == "" {
				return false
			}
		}
	}
	clone.Primary.SoftVersion = cmn.VersionAIStore
	return true
}

// a returning member may be the first to report a cluster software version missed during failover.
// keep our membership and direct reports, never the peer's saved node versions.
func (c *clupost) restoreSoftVersion() error {
	p, saved := c.p, c.regReq.Smap
	if err := c.smap.validateUUID(p.si, saved, c.nsi.StringEx(), cieSmapUUIDJoin); err != nil {
		return err
	}
	if p.primary().startingUp {
		return nil // see startupWeights
	}
	if p.settingNewPrimary.Load() {
		return newErrJoinUnresolved(c.r, fmt.Errorf("%s: changing primary", p))
	}
	if c.smap.UUID != saved.UUID || !saved.isPresent(c.nsi) || !cos.VersionAtLeast(c.nversStr, saved.SoftVersion) {
		return newErrJoinRejected(c.r, fmt.Errorf("cannot restore software level %s from %s", saved.SoftVersion, c.nsi))
	}

	clone := c.smap.clone()
	clone.SoftVersion = saved.SoftVersion
	// already checked the joiner's current version; record it only upon admission
	if err := p._checkMembersVer(clone, apc.SelfJoin, saved.SoftVersion, 0, c.nsi.ID(), false); err != nil {
		return cmn.NewErrHTTP(c.r, err, http.StatusConflict)
	}
	p.primary().setSoftVersion(clone, p.SID())
	if si := clone.GetNode(c.nsi.ID()); si != nil && si.SameIncarnation(c.nsi) {
		si.SoftVersion = c.nversStr
	}
	clone.Version = max(clone.Version, saved.Version) + 1
	if err := p.owner.smap.persist(clone); err != nil {
		return err
	}
	p.owner.smap.put(clone)
	c.smap, c.restored = clone, clone
	return nil
}

// am primary here
func _warnNodeVer(nsi *meta.Snode, nverStr string, nversParsed cos.Version) {
	selfVer, ok := cos.ParseVersion(cmn.VersionAIStore)
	debug.Assert(ok)

	sname := nsi.StringEx()
	switch {
	case nversParsed.Major > selfVer.Major || (nversParsed.Major == selfVer.Major && nversParsed.Minor > selfVer.Minor):
		// TODO: configurable option to fail the join
		nlog.Errorln(sname, "runs newer version:", nverStr, "[ have:", cmn.VersionAIStore, "]")
	case nversParsed.Major < selfVer.Major || (nversParsed.Major == selfVer.Major && nversParsed.Minor < selfVer.Minor):
		// expected during rolling upgrade
		nlog.Warningln(sname, "runs older version:", nverStr)
	default:
		nlog.Warningln(sname, "runs version:", nverStr, "with a different (release candidate) suffix [ have:", cmn.VersionAIStore, "]")
	}
}

// node (self) => primary
func checkPrimVer(sname string, hdr http.Header) error {
	primVer := hdr.Get(apc.HdrNodeVersion)
	if !cos.VersionAtLeast(primVer, cmn.MinVerNodeJoin) {
		return fmt.Errorf("%s: %s node cannot join via primary older than %s: '%s=%s'\n"+uptip,
			sname, cmn.VersionAIStore, cmn.MinVerNodeJoin, apc.HdrNodeVersion, primVer)
	}
	return nil
}

// check the last reported software version of each member:
// - minVer == "": same as the primary's; otherwise, at least minVer
// - skip: pass zero to include every member; nodes in maintenance are version-checked on rejoin (see joinReq)
func (p *proxy) checkMembersVer(smap *smapX, action, minVer string, skip cos.BitFlags) error {
	return p._checkMembersVer(smap, action, minVer, skip, "", false)
}

func (p *proxy) _checkMembersVer(smap *smapX, action, minVer string, skip cos.BitFlags, joining string, prune bool) error {
	if !smap.isPrimary(p.si) {
		return newErrNotPrimary(p.si, smap, action)
	}
	var (
		differ  []string
		unknown []string
		primary = p.primary()
		// Smap.SoftVersion guarantees only a minimum version
		covered = minVer != "" && cos.VersionAtLeast(smap.SoftVersion, minVer)
	)
	for _, nodes := range []meta.NodeMap{smap.Pmap, smap.Tmap} {
		for sid, si := range nodes {
			if sid == p.SID() || sid == joining || si.Flags.IsAnySet(skip) {
				continue
			}
			ver, _ := primary._nodeVer(si, prune)
			switch {
			case ver == "":
				if !covered {
					unknown = append(unknown, si.StringEx())
				}
			case minVer == "" && ver != cmn.VersionAIStore, minVer != "" && !cos.VersionAtLeast(ver, minVer):
				differ = append(differ, _verTag(si, ver))
			}
		}
	}
	switch {
	case len(differ) > 0:
		for _, name := range unknown {
			differ = append(differ, name+"(unknown)")
		}
		slices.Sort(differ)
		return &errNodeVersDiffer{si: p.si, action: action, differ: differ}
	case len(unknown) > 0:
		slices.Sort(unknown)
		return cmn.NewErrBusy(membershipTag, action,
			fmt.Sprintf("node versions not yet known: %v", unknown))
	}
	return nil
}

// hold the Smap lock through BMD persistence, including when removing a placement override
func lockSmapForBprops(old, nprops *cmn.Bprops) bool {
	return nprops.Placement != nil || (old != nil && old.Placement != nil) || nprops.RateLimit.Backend.OnDemand
}

// check new bucket props (old == nil) or an update and report whether to rebalance
// - adding a placement override or moving objects requires the same build on active nodes
func (p *proxy) checkBpropsVer(old, nprops *cmn.Bprops, smap *smapX, action string) (replace bool, err error) {
	replace = old != nil && _rePlacement(old, nprops, smap)
	if replace || (nprops.Placement != nil && (old == nil || old.Placement == nil)) {
		if err := p.checkMembersVer(smap, action, "" /*same*/, meta.SnodeMaintDecomm); err != nil {
			return false, cmn.NewErrHTTP(nil, err, http.StatusConflict)
		}
	}
	if nprops.RateLimit.Backend.OnDemand && (old == nil || !old.RateLimit.Backend.OnDemand) {
		err = p.checkRLOnDemandVer(smap, action)
	}
	return replace, err
}

// [backward compatibility] pre-5.3 members block on-demand rate limiting in bucket props and cluster config
func (p *proxy) checkRLOnDemandVer(smap *smapX, action string) error {
	if err := p.checkMembersVer(smap, action, cmn.Ver5_3, 0); err != nil {
		return cmn.NewErrHTTP(nil, err, http.StatusConflict)
	}
	return nil
}

func _verTag(si *meta.Snode, ver string) string {
	if ver == "" {
		ver = "unknown"
	}
	return si.StringEx() + "(" + ver + ")"
}

// return the minimum version required to join the cluster in its current state,
// and what requires it (empty for cmn.MinVerNodeJoin)
// - check requirements newer than Smap.SoftVersion first
// - fast keepalive, self-join, admin-join, and slow keepalive (see clupost.checkJoinVer)
func (p *proxy) joinReq(smap *smapX, bmd *bucketMD) (minVer, what string) {
	if smap.SoftVersion != "" {
		return smap.SoftVersion, "published software level"
	}
	// [backward compatibility] pre-5.3 nodes cannot join with on-demand rate limiting
	if p.owner.config.diskRLOnDemand.Load() || rlBackendOnDemand(cmn.GCO.Get().RateLimit) {
		return cmn.Ver5_3, "backend on-demand rate limiting"
	}
	if bmd.minVer == cmn.Ver5_3 {
		return bmd.minVer, bmd.requiredBy
	}
	// [backward compatibility] pre-5.2 nodes cannot join with placement weights or bucket overrides
	if smap.weighted {
		return cmn.Ver5_2, "placement weights"
	}
	if bmd.minVer != "" {
		return bmd.minVer, bmd.requiredBy
	}
	return cmn.MinVerNodeJoin, ""
}

// joining node => primary: admit the node's version given the cluster's current state
func (c *clupost) checkJoinVer(smap *smapX, bmd *bucketMD) error {
	if c.nversStr == cmn.VersionAIStore {
		return nil
	}
	minVer, what := c.p.joinReq(smap, bmd)
	if cos.VersionAtLeast(c.nversStr, minVer) {
		return nil
	}
	if what == "" {
		return fmt.Errorf("%s: cannot join %s (version %q) "+uptip, c.p, c.nsi.StringEx(), c.nversStr)
	}
	return fmt.Errorf("%s: cannot join %s (version %q) - cluster has %s that requires version %s or later",
		c.p, c.nsi.StringEx(), c.nversStr, what, minVer)
}
