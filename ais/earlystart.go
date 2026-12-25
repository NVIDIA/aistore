// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
)

const maxVerConfirmations = 3 // NOTE: minimum number of max-ver confirmations required to make the decision

const (
	metaction1 = "early-start-have-registrations"
	metaction2 = "primary-started-up"
	metaction3 = "primary-startup-resume-rebalance"
)

const (
	fmtErrNetInfoChanged = "%s: net-info changed upon restart (on K8s?) - excluding self from the broadcast (%q, %q)"
)

type (
	bmds  map[*meta.Snode]*bucketMD
	smaps map[*meta.Snode]*smapX

	// sourced from: (env, config, smap)
	primRes struct {
		url    string
		isSmap bool // <-- loaded Smap
		isCfg  bool // <-- config.proxy.primary_url
		isEP   bool // <-- env AIS_PRIMARY_EP
	}
)

// Background:
//   - Each proxy/gateway stores a local copy of the cluster map (Smap)
//   - Each Smap instance is versioned; the versioning is monotonic (increasing)
//   - Only the primary (leader) proxy distributes Smap updates to all other clustered nodes
//   - Bootstrap sequence includes /steps/ intended to resolve all the usual conflicts that may arise.
func (p *proxy) bootstrap() {
	// 1: load a local copy and try to utilize it for discovery
	var (
		smap, reliable = p.loadSmap()
		isSelf         string
	)
	if !reliable {
		smap = nil
		nlog.Infoln(p.String() + ": starting without Smap")
	} else {
		if smap.Primary.ID() == p.SID() {
			isSelf = ", where primary is self"
		}
		nlog.Infoln(p.String()+": loaded", smap.StringEx()+isSelf)
	}

	// 2. make preliminary _primary_ decision
	config := cmn.GCO.Get()
	prim := p.determineRole(smap, config)

	// 3. differentiate: (new cluster) vs (restarting w/no Smap)
	if !prim.isSmap && (prim.isCfg || prim.isEP) {
		rsmap, confirmed := p.tryConfirmPrimaryViaConfig(config, &prim)
		if rsmap != nil {
			nlog.Warningf("%s: discovered existing cluster %+v (%d confirmation%s) - joining as non-primary",
				p, rsmap, confirmed, cos.Plural(confirmed))
		}
	}

	// 4: start as provisional primary
	if prim.isSmap || prim.isCfg || prim.isEP {
		// log
		switch {
		case prim.isSmap:
			nlog.Infof("%s: assuming primary role _for now_ %+v", p, prim)
		case prim.isEP && isSelf != "":
			nlog.Infof("%s: assuming primary role (and note that env %s=%s is redundant)", p, env.AisPrimaryEP, daemon.EP)
		default:
			nlog.Infof("%s: assuming primary role as per: %+v", p, prim)
		}
		// go
		p.iniPrimaryState()
		go p.primaryStartup(smap, config, daemon.cli.primary.ntargets, prim)
		return
	}

	// 5: otherwise, join as non-primary
	nlog.Infoln(p.String() + ": starting up as non-primary")
	debug.Assert(p.prim == nil)
	err := p.secondaryStartup(smap, prim.url)
	if err != nil {
		if reliable {
			cm := p.uncoverMeta(smap)
			if cm.Smap != nil && cm.Smap.Primary != nil {
				nlog.Infoln(p.String()+": second attempt - joining via", cm.Smap.String())
				err = p.secondaryStartup(cm.Smap)
			}
		}
	}
	if err != nil {
		cos.ExitLog(p.String(), "(non-primary) failed to join:", err)
	}
}

// make the *primary* decision taking into account both the environment and loaded Smap, if exists
// (cases 1 through 3 below):
// 1, environment "AIS_PRIMARY_EP" takes precedence unconditionally (in that exact sequence);
// 3: next, loaded Smap (but it can be overridden by newer versions from other nodes);
// 3: finally, if none of the above applies, take into account cluster config (its "proxy" section).
// See also: "change-of-mind"
func (p *proxy) determineRole(smap *smapX /*loaded*/, config *cmn.Config) (prim primRes) {
	switch {
	case daemon.EP != "":
		// 1. user override local Smap (if exists) via env-set primary URL
		prim.isEP = daemon.EP == p.si.URL(cmn.NetIntraControl) || daemon.EP == p.si.URL(cmn.NetPublic)
		if !prim.isEP {
			prim.isEP = p.si.HasURL(daemon.EP)
		}
		if prim.isEP {
			daemon.EP = ""
		} else {
			prim.url = daemon.EP
		}
	case smap != nil:
		// 2. relying on local copy of Smap (double-checking its version though)
		prim.isSmap = smap.isPrimary(p.si)
		if prim.isSmap {
			nsti, cnt := p.bcastHealth(smap, true /*checkAll*/)
			if nsti != nil && nsti.Smap.Version > smap.version() {
				if nsti.Smap.Primary.ID != p.SID() || cnt < maxVerConfirmations {
					nlog.Warningf("%s: cannot assume the primary role: local %s < v%d(%s, cnt=%d)",
						p.si, smap, nsti.Smap.Version, nsti.Smap.Primary.ID, cnt)
					prim.isSmap = false
					prim.url = nsti.Smap.Primary.PubURL
				} else {
					nlog.Warningf("%s: proceeding as primary even though local %s < v%d(%s, cnt=%d)",
						p.si, smap, nsti.Smap.Version, nsti.Smap.Primary.ID, cnt)
				}
			}
		}
	default:
		// 3. initial deployment
		prim.isCfg = config.Proxy.PrimaryURL == p.si.URL(cmn.NetIntraControl) ||
			config.Proxy.PrimaryURL == p.si.URL(cmn.NetPublic)
		if !prim.isCfg {
			prim.isCfg = p.si.HasURL(config.Proxy.PrimaryURL)
		}
	}

	return prim
}

func (p *proxy) tryConfirmPrimaryViaConfig(config *cmn.Config, prim *primRes) (out *cos.NodeStateInfo, confirmed int) {
	out, confirmed = p.confirmPrimary(p._tryPrimaryURLs(config, prim), config)
	if out == nil {
		return nil, 0
	}

	// change-of-mind #0: override local config's hint
	prim.isCfg, prim.isEP = false, false
	prim.url = out.Smap.Primary.PubURL

	return out, confirmed
}

func (p *proxy) _tryPrimaryURLs(config *cmn.Config, prim *primRes) []string {
	var (
		urls                = make([]string, 0, 2)
		selfPub, pubValid   = cos.ParseURL(p.si.URL(cmn.NetPublic))
		selfCtrl, ctrlValid = cos.ParseURL(p.si.URL(cmn.NetIntraControl))
		selfPubH, selfCtrlH string
	)
	if pubValid {
		selfPubH = selfPub.Host
	}
	if ctrlValid {
		selfCtrlH = selfCtrl.Host
	}
	// validate and append unique candidate URLs;
	// if local config says this node is primary, PrimaryURL is self by definition - skip it
	if !prim.isCfg {
		urls = _addCan(config.Proxy.PrimaryURL, selfPubH, selfCtrlH, urls)
	}
	urls = _addCan(config.Proxy.DiscoveryURL, selfPubH, selfCtrlH, urls)
	urls = _addCan(config.Proxy.OriginalURL, selfPubH, selfCtrlH, urls)
	return urls
}

// join cluster
// (point of no return: starting up as non-primary; see also: "change-of-mind")
func (p *proxy) secondaryStartup(smap *smapX, primaryURLs ...string) error {
	if smap == nil {
		smap = newSmap()
	} else if smap.Primary.ID() == p.SID() {
		nlog.Infof("%s: zeroing-out primary=self in %s", p, smap)
		smap.Primary = nil
	}
	p.owner.smap.put(smap)
	if status, err := p.joinCluster(apc.ActSelfJoinProxy, primaryURLs...); err != nil {
		nlog.Errorf("%s failed to join cluster: %v(%d)", p, err, status)
		return err
	}

	p.markNodeStarted()
	go p.gojoin(cmn.GCO.Get())

	return nil
}

// include our version at startup only if the cluster has published its software level
func (p *proxy) startupSelf(smap *smapX) *meta.Snode {
	si := p.si.Clone()
	if smap != nil && smap.SoftVersion != "" {
		si.SoftVersion = cmn.VersionAIStore
	}
	return si
}

// membership and cluster software version can come from different revisions
func maxStartupSmap(a, b *smapX) *smapX {
	if a == nil {
		return b
	}
	if a.Version < b.Version {
		a, b = b, a
	}
	return keepSoftVersion(a, b)
}

// adopt membership and revision, keeping the higher Smap.SoftVersion for the same cluster UUID
// (the self-join that follows reports it - see restoreSoftVersion)
func keepSoftVersion(adopted, known *smapX) *smapX {
	if known != nil && adopted.UUID == known.UUID && known.higherSoftVersion(adopted) {
		adopted = adopted.clone()
		adopted.SoftVersion = known.SoftVersion
	}
	return adopted
}

// change-of-mind #1 and #2 bypass startupWeights: include joins during discovery
func (p *proxy) adoptStartupSmap(smap *smapX) *smapX {
	p.owner.smap.mu.Lock()
	defer p.owner.smap.mu.Unlock()

	smap = keepSoftVersion(smap, p.owner.smap.get())
	pr := p.primary()
	pr.reg.mpl.Lock()
	for _, reg := range pr.reg.pool {
		smap = keepSoftVersion(smap, reg.Smap)
	}
	pr.reg.pool = nil
	pr.reg.mpl.Unlock()
	smap.Pmap[p.SID()] = p.startupSelf(smap)
	p.owner.smap.put(smap)
	return smap
}

// keep the higher Smap.SoftVersion even if it comes from an older Smap revision
func (p *proxy) mergeSoftVersions(clone, other *smapX) {
	if other.higherSoftVersion(clone) {
		clone.SoftVersion = other.SoftVersion
	}
	if clone.SoftVersion == "" {
		return
	}
	debug.Assert(clone.isPrimary(p.si))
	if err := clone.checkSoftVersion(); err != nil {
		cos.ExitLog(err)
	}
	p.primary().setSoftVersion(clone, p.SID())
}

// Provisional primary: proxy/gateway that is, potentially, the leader of the cluster.
// It waits a configured time for other nodes to join,
// discovers cluster-wide metadata, and resolves remaining conflicts.
// It then either starts the cluster as primary or yields to the elected one (see "change-of-mind").
//
// Background:
//   - Each proxy/gateway stores a local copy of the cluster map (Smap)
//   - Each Smap instance is versioned; the versioning is monotonic (increasing)
//   - Only the primary (leader) proxy distributes Smap updates to all other clustered nodes
//   - Bootstrap sequence includes /steps/ intended to resolve all the usual conflicts that may arise.
//
// Primary startup and node net-info updates (e.g., IPv4 <-> IPv6 switch):
//
// Leader election and Smap assembly happen in stages. Understanding the sequence
// is key to understanding how network address changes propagate:
//
// 1. Primary starts with a fresh Smap seeded with self. The loaded Smap, if any,
//    contributes UUID, version, creation time and SoftVersion - its Pmap/Tmap entries are intentionally
//    discarded during this first phase. This eliminates stale-address conflicts and
//    helps the primary determine whether it is truly the designated leader
//    (with no prior joins, the chances of a "change-of-mind" are minimized).
//
// 2. acceptRegistrations(): primary waits for nodes to self-join. Each joining
//    node reports its current net-info (addresses discovered at startup using
//    the effective IP family from config). Joins are handled by _joinKalive(),
//    which during early startup (!ClusterStarted) takes a fast path: putNode()
//    unconditionally inserts the node into the Smap. Since the working Smap
//    has no prior entries for these nodes (step 1), this is always a "new join"
//    (osi == nil from the current Smap's perspective) - no reconciliation needed.
//
// 3. regpoolMaxVer(): after registration closes, the primary reconciles metadata
//    versions (Smap, BMD, RMD, Config) from the regpool - i.e., from what the
//    joining nodes reported. _updSnode() iterates the regpool and reconciles
//    each node's net-info (via NetEq) and verifying key against the current Smap.
//    If either differs, putNode() overwrites the entry (osi.Flags preserved).
//    Because a restarted node generates a new keypair, its verifying key
//    always changes (whereas net-info rarely does).
//
// 4. _updSnode() matters in multi-proxy deployments where a joining node's regReq
//    carries a stale Smap (from a previous run) with outdated addresses for other
//    nodes. In that case, regpoolMaxVer may adopt the higher-version Smap, and
//    _updSnode() corrects any stale entries using the freshly reported node info.
//
// 5. discoverMeta(): final consistency check - primary broadcasts to all nodes,
//    collects max-version metadata, and merges. At this point, all net-info
//    is already current.
//
// In short: IP/hostname address changes propagate naturally
// through the "new join" path at step 2. No special-case handling is required -
// nodes discover their addresses at startup, report them on join, and the primary
// builds the Smap from scratch with current information.
//
// The rereg() path (in httpclupost / _joinKalive) handles address changes after
// the cluster is fully started - e.g., a node restarts with a new IP while the
// cluster is running.

func (p *proxy) primaryStartup(loadedSmap *smapX, config *cmn.Config, ntargets int, prim primRes) {
	var (
		smap              = newSmap()
		uuid, created     string
		haveJoins, newClu bool
	)
	// 1: init Smap to accept reg-s
	p.owner.smap.mu.Lock()
	si := p.startupSelf(loadedSmap)
	smap.Primary = si
	smap.addProxy(si)
	p.primary().startingUp = true
	if loadedSmap != nil && loadedSmap.IsWeighted() {
		p.primary().wver.Store(-1)
	}
	if loadedSmap != nil {
		smap.UUID = loadedSmap.UUID
		smap.Version = loadedSmap.Version
		smap.SoftVersion = loadedSmap.SoftVersion
		smap.CreationTime = loadedSmap.CreationTime
	}
	p.owner.smap.put(smap)
	p.owner.smap.mu.Unlock()

	p.markNodeStarted()

	if !daemon.cli.primary.skipStartup {
		maxVerSmap := p.acceptRegistrations(smap, loadedSmap, config, ntargets)
		if maxVerSmap != nil {
			if _, err := maxVerSmap.IsDupNet(p.si); err != nil {
				cos.ExitLogf("%s: %v", cmn.BadSmapPrefix, err)
			}
			p.warnStartupJoins(p.owner.smap.get(), maxVerSmap)
			maxVerSmap = p.adoptStartupSmap(maxVerSmap)
			nlog.Infof("%s: change-of-mind #1: joining via %s[P])", p.si, maxVerSmap.Primary.StringEx())
			if err := p.secondaryStartup(maxVerSmap); err != nil {
				cos.ExitLogf("%s: %v", cmn.BadSmapPrefix, err)
			}
			return
		}
	}

	p.owner.smap.mu.Lock()
	smap = p.owner.smap.get()
	haveJoins = smap.CountTargets() > 0 || smap.CountProxies() > 1

	if loadedSmap != nil {
		smap = smap.mergeNodeProps(loadedSmap)
	}

	// 2: merging local => boot
	if haveJoins {
		var (
			before, after cluMeta
			added         int
		)
		// NOTE: use regpool to try to upgrade all the four revs: Smap, BMD, RMD, and global Config
		before.Smap, before.BMD, before.RMD, before.EtlMD = smap, p.owner.bmd.get(), p.owner.rmd.get(), p.owner.etl.get()
		before.Config, _ = p.owner.config.get()

		forcePrimaryChange := prim.isEP
		smap, newClu = p.regpoolMaxVer(&before, &after, loadedSmap, forcePrimaryChange)
		if !smap.isPrimary(p.si) {
			p.owner.smap.put(smap)
			p.owner.smap.mu.Unlock()
			p.clearRegpool()
			p.warnStartupJoins(before.Smap, smap)
			nlog.Infof("%s: change-of-mind #3: joining via %s", p, smap.Primary.StringEx())
			if err := p.secondaryStartup(smap); err != nil {
				cos.ExitLogf("%s: %v", cmn.BadSmapPrefix, err)
			}
			return
		}

		uuid, created = smap.UUID, smap.CreationTime

		p.owner.smap.put(smap)
		p.owner.smap.mu.Unlock()

		msg := p.newAmsgStr(metaction1, after.BMD)
		wg := p.metasyncer.sync(revsPair{smap, msg}, revsPair{after.BMD, msg})

		// before and after
		if loadedSmap != nil {
			nlog.Infoln(p.String(), "loaded", loadedSmap.StringEx(), "merged", before.Smap.StringEx(), "added", added)
		}

		nlog.Infof("before: %s, %s, %s, %s", before.BMD.StringEx(), before.RMD, before.Config, before.EtlMD)
		nlog.Infof("after:  %s, %s, %s, %s", after.BMD.StringEx(), after.RMD, after.Config, after.EtlMD)
		nlog.Infoln("after: ", smap.StringEx())
		wg.Wait()
	} else {
		if loadedSmap != nil {
			smap = loadedSmap
			if smap.SoftVersion != "" && smap.isPrimary(p.si) {
				smap = loadedSmap.clone()
				smap.Primary = p.startupSelf(loadedSmap)
				smap.Pmap[p.SID()] = smap.Primary
				smap.Version++
			}
			p.owner.smap.put(smap)
		}
		p.owner.smap.mu.Unlock()
		nlog.Infoln(p.String() + ": no registrations yet")
		if loadedSmap != nil {
			nlog.Infoln(p.String()+": keep going w/ local", loadedSmap.StringEx())
		}
	}

	// 3: discover cluster meta and resolve remaining conflicts, if any
	p.discoverMeta(smap)

	// 4: still primary?
	p.owner.smap.mu.Lock() // -------------------------------------------- begin
	smap = p.owner.smap.get()
	if !smap.isPrimary(p.si) {
		p.owner.smap.mu.Unlock()
		nlog.Infoln(p.String()+": registering with primary", smap.Primary.StringEx())
		if err := p.secondaryStartup(smap); err != nil {
			cos.ExitLog(err)
		}
		return
	}

	// 4.5: recheck admission after discovery and resolve placement weights
	s, placementMsgs := p.startupWeights(smap)
	if primary := p.primary(); primary.wver.Load() != 0 || smap.IsWeighted() {
		primary.wver.Store(s.Version)
	}
	if s != smap {
		p.owner.smap.put(s)
		smap = s
	}

	// 5:  persist and finalize w/ sync + BMD
	if smap.UUID == "" {
		clone := smap.clone()
		if uuid == "" {
			newClu = true
			if err := clone.initCluUUID(); err != nil {
				cos.ExitLogf("%s: %v", p, err)
			}
		} else {
			clone.UUID, clone.CreationTime = uuid, created
		}
		clone.Version++
		p.owner.smap.put(clone)
		smap = clone
	}

	// 6: try to start with a fully staffed IC
	clone := smap.clone()
	if clone.staffIC() {
		clone.Version++
		smap = clone
		p.owner.smap.put(smap)
	}
	if err := p.owner.smap.persist(smap); err != nil {
		cos.ExitLog(p.String(), "(primary):", err)
	}
	p.cleanupSoftVers(smap)
	p.owner.smap.mu.Unlock() // ----------------------------------------------- end
	for _, msg := range placementMsgs {
		nlog.Errorln(msg)
	}

	// 7. initialize BMD
	bmd := p.owner.bmd.get().clone()
	p.warnStartupMetadata(smap, bmd, newClu)
	if bmd.Version == 0 {
		bmd.Version = 1 // init BMD
		bmd.UUID = smap.UUID
		if err := p.owner.bmd.putPersist(bmd, nil); err != nil {
			cos.ExitLog(err)
		}
	}

	// 8. mark RMD as starting up to prevent joining targets from triggering rebalance
	ok := p.owner.rmd.starting.CAS(false, true)
	debug.Assert(ok)

	// 9. initialize etl
	etlMD := p.owner.etl.get().clone()
	if etlMD.Version > 0 {
		if err := p.owner.etl.putPersist(etlMD, nil); err != nil {
			nlog.Errorf("%s: failed to persist etl metadata, err %v - proceeding anyway...", p, err)
		}
	}

	// 10. cluster config: load existing _or_ initialize brand new v1
	cluConfig, err := p._cluConfig(smap)
	if err != nil {
		cos.ExitLog(err)
	}

	// 11. metasync (all cluster-level meta) and startup as primary
	smap = p.owner.smap.get()
	var (
		actMsgExt = p.newAmsgStr(metaction2, bmd)
		pairs     = []revsPair{{smap, actMsgExt}, {bmd, actMsgExt}, {cluConfig, actMsgExt}}
	)

	wg := p.metasyncer.sync(pairs...)
	wg.Wait()
	p.markClusterStarted()
	p.regSoftVersionHK()
	nlog.Infoln(p.String(), "primary: cluster started up")
	nlog.Infoln(smap.StringEx()+",", bmd.StringEx())

	if etlMD.Version > 0 {
		_ = p.metasyncer.sync(revsPair{etlMD, actMsgExt})
	}

	// 12. clear regpool
	p.clearRegpool()

	// 13. resume rebalance if needed
	if config.Rebalance.Enabled {
		p.resumeReb(smap, config)
	}
	p.owner.rmd.starting.Store(false)
}

// change-of-mind #1 and #3 skip the first metasync (see startupPoll)
func (p *proxy) warnStartupJoins(boot, elected *smapX) {
	if nt, np := boot.CountTargets(), boot.CountProxies()-1; nt > 0 || np > 0 {
		nlog.Warningf("%s: yielding to %s after registrations (t=%d, p=%d) - nodes waiting for a Smap may need to rejoin",
			p, elected.Primary.StringEx(), nt, np)
	}
}

// check after discovery, before initializing an empty BMD
func (p *proxy) warnStartupMetadata(smap *smapX, bmd *bucketMD, newClu bool) {
	cfg, rmd := cmn.GCO.Get(), p.owner.rmd.get()
	if newClu {
		if bmd.Version != 0 || cfg.UUID != "" || rmd.CluID != "" {
			nlog.Warningf("%s: no Smap recovered - generated new cluster UUID %s despite existing metadata: %s, %s, %s",
				p, smap.UUID, bmd.StringEx(), &cfg.ClusterConfig, rmd)
		}
		return
	}
	if bmd.Version == 0 {
		nlog.Warningf("%s: recovered %s without BMD - initializing empty BMD v1 (interrupted first startup or missing BMD replicas)",
			p, smap.StringEx())
	} else if bmd.UUID != smap.UUID {
		nlog.Warningf("%s: different UUIDs in %s and %s", p, smap.StringEx(), bmd.StringEx())
	}
	if (cfg.UUID != "" && cfg.UUID != smap.UUID) || (rmd.CluID != "" && rmd.CluID != smap.UUID) {
		nlog.Warningf("%s: cluster UUID mismatch: %s, %s, %s", p, smap.StringEx(), &cfg.ClusterConfig, rmd)
	}
}

func (p *proxy) clearRegpool() {
	primary := p.primary()
	primary.reg.mpl.Lock()
	primary.reg.pool = nil
	primary.reg.mpl.Unlock()
}

// resolve unweighted targets once the Smap is assembled (under Smap lock)
// - weighted when a super-majority of targets is: assign the mean to the rest
// - otherwise, or when the resulting weights are invalid: start unweighted
// - exclude incompatible members before counting weights
func (p *proxy) startupWeights(smap *smapX) (*smapX, []string) {
	primary := p.primary()
	primary.startingUp = false
	// joins during discovery may report a higher Smap.SoftVersion after regpoolMaxVer
	primary.reg.mpl.RLock()
	for _, reg := range primary.reg.pool {
		if saved := reg.Smap; saved != nil && saved.UUID == smap.UUID && saved.higherSoftVersion(smap) {
			smap = smap.clone()
			p.mergeSoftVersions(smap, saved)
			smap.Version = max(smap.Version, saved.Version) + 1
		}
	}
	primary.reg.mpl.RUnlock()
	clone, msgs := p.recheckStartup(smap)
	if !clone.IsWeighted() {
		return clone, msgs
	}
	if clone == smap {
		clone = smap.clone()
	}
	var (
		n, nw   = len(clone.Tmap), 0
		mean    = clone.MeanPlacementWeight()
		weights = make(map[string]int64, n)
	)
	for tid, tsi := range clone.Tmap {
		w := tsi.PlacementWeight()
		if w > 0 {
			nw++
		} else {
			w = mean
		}
		weights[tid] = w
	}

	// use weighted placement if there's a strict supermajority
	// otherwise, clear weights and log an error
	if nw < n*2/3+1 {
		msgs = append(msgs, fmt.Sprintf("%s starting unweighted: %d out of %d targets are weighted (no super-majority)", p, nw, n))
		_clearWeights(clone)
		clone.Version++
		return clone, msgs
	}
	if _, err := meta.CheckPlacementWeights(weights); err != nil {
		msgs = append(msgs, fmt.Sprintf("%s starting unweighted: %v", p, err))
		_clearWeights(clone)
		clone.Version++
		return clone, msgs
	}
	if len(msgs) == 0 && nw == n {
		return smap, nil
	}
	for tid, tsi := range clone.Tmap {
		tsi.SetPlacementWeight(weights[tid])
	}
	clone.Version++
	return clone, msgs
}

func _clearWeights(clone *smapX) {
	for _, tsi := range clone.Tmap {
		tsi.SetPlacementWeight(0)
	}
}

// stateless proxies alone cannot tell a new cluster from a restart with late targets
func (m *smapX) initCluUUID() error {
	if m.CountTargets() == 0 && !daemon.cli.primary.skipStartup {
		return fmt.Errorf("cannot create cluster with no (compatible) targets, %s", m.StringEx())
	}
	m.UUID = cos.GenUUID()
	m.CreationTime = time.Now().UTC().Format(cos.DateTimeSec)
	return nil
}

func (p *proxy) _cluConfig(smap *smapX) (config *globalConfig, err error) {
	var orig, disc string
	if config, err = p.owner.config.get(); err != nil {
		return nil, err
	}
	if config != nil && config.version() > 0 {
		orig, disc = smap.configURLsIC(config.Proxy.OriginalURL, config.Proxy.DiscoveryURL)
		if orig == config.Proxy.OriginalURL && disc == config.Proxy.DiscoveryURL {
			// no changes, good to go
			return config, nil
		}
		if orig == "" && disc == "" {
			// likely no IC members yet, nothing can do
			return config, nil
		}
	}

	// on primary startup, initialize or refresh the cluster UUID and intra-control URLs
	config, err = p.modifyConfig(&configModifier{
		pre: func(_ *configModifier, clone *globalConfig) (bool /*updated*/, error) {
			clone.Proxy.PrimaryURL = p.si.URL(cmn.NetIntraControl)
			if orig != "" {
				clone.Proxy.OriginalURL = orig
			}
			if disc != "" {
				clone.Proxy.DiscoveryURL = disc
			}
			clone.UUID = smap.UUID
			return true, nil
		},
	})

	return config, err
}

// [cluster startup]: resume rebalance if `interrupted`
func (p *proxy) resumeReb(smap *smapX, config *cmn.Config) {
	debug.Func(func() { debug.AssertNoErr(smap.validate()) })
	ver := smap.version()

	// initial quiet time
	nojoins := config.Timeout.MaxKeepalive.D()
	if p.owner.rmd.interrupted.Load() {
		nojoins = config.Timeout.MaxHostBusy.D()
	}
	sleep := cos.ProbingFrequency(nojoins)
until:
	// until (last-Smap-update + nojoins)
	for elapsed := time.Duration(0); elapsed < nojoins; {
		time.Sleep(sleep)
		elapsed += sleep
		smap = p.owner.smap.get()
		if !smap.IsPrimary(p.si) {
			debug.Func(func() { debug.AssertNoErr(newErrNotPrimary(p.si, smap)) })
			return
		}
		if smap.version() != ver {
			debug.AssertFunc(func() bool { return smap.version() > ver })
			elapsed = 0
			nojoins = min(nojoins+sleep, config.Timeout.Startup.D())
			if p.owner.rmd.interrupted.Load() {
				nojoins = max(nojoins+sleep, config.Timeout.MaxHostBusy.D())
			}
			ver = smap.version()
		}
	}

	if smap.CountTargets() < 2 && p.owner.smap.get().CountTargets() < 2 {
		// nothing to do even if interrupted
		return
	}

	// NOTE: continue under lock to serialize concurrent node joins (`httpclupost`), if any

	p.owner.smap.mu.Lock()
	if !p.owner.rmd.interrupted.CAS(true, false) {
		p.owner.smap.mu.Unlock() // nothing to do
		return
	}
	smap = p.owner.smap.get()
	if smap.version() != ver {
		p.owner.smap.mu.Unlock()
		goto until // repeat
	}

	// do
	var (
		msg       = &apc.ActMsg{Action: apc.ActRebalance, Value: metaction3}
		actMsgExt = p.newAmsg(msg, nil)
		ctx       = &rmdModifier{
			pre:     func(_ *rmdModifier, clone *rebMD) { clone.Version += 100 },
			smapCtx: &smapModifier{smap: smap, msg: msg},
			p:       p,
			cluID:   smap.UUID,
		}
	)
	rmd, err := p.owner.rmd.modify(ctx)
	if err != nil {
		cos.ExitLog(err)
	}
	ctx.listen(nil)
	wg := p.metasyncer.sync(revsPair{rmd, actMsgExt})

	p.owner.rmd.starting.Store(false) // done
	p.owner.smap.mu.Unlock()

	wg.Wait()
	nlog.Errorln("Warning: resumed global rebalance", ctx.rebID, smap.StringEx(), rmd.String())
}

// return maxVerSmap != nil iff there's a primary change _and_ the cluster has moved on
func (p *proxy) acceptRegistrations(smap, loadedSmap *smapX, config *cmn.Config, ntargets int) *smapX {
	const (
		quiescentIter = 4 // Number of iterations to consider the cluster quiescent.
	)
	var (
		deadlineTime         = config.Timeout.Startup.D()
		checkClusterInterval = deadlineTime / quiescentIter
		sleepDuration        = checkClusterInterval / 5

		definedTargetCnt = ntargets > 0
		doClusterCheck   = loadedSmap != nil && loadedSmap.CountTargets() != 0
	)
	for wait, iter := time.Duration(0), 0; wait < deadlineTime && iter < quiescentIter; wait += sleepDuration {
		time.Sleep(sleepDuration)

		// Check the cluster Smap only once at max.
		if doClusterCheck && wait >= checkClusterInterval {
			if maxVerSmap := p.bcastMaxVerBestEffort(loadedSmap); maxVerSmap != nil {
				return maxVerSmap
			}
			doClusterCheck = false
		}

		prevTargetCnt := smap.CountTargets()
		smap = p.owner.smap.get()
		if !smap.isPrimary(p.si) {
			break
		}

		targetCnt := smap.CountTargets()
		if targetCnt > prevTargetCnt || (definedTargetCnt && targetCnt < ntargets) {
			// Reset the counter in case there are new targets or we wait for
			// targets but we still don't have enough of them.
			iter = 0
		} else {
			iter++
		}
	}

	targetCnt := p.owner.smap.get().CountTargets()

	// log
	s1 := "target" + cos.Plural(targetCnt)
	if definedTargetCnt {
		switch {
		case targetCnt == ntargets:
			nlog.Infoln(p.String(), "reached the expected membership of", ntargets, s1)
		case targetCnt > ntargets:
			nlog.Infoln(p.String(), "joined", targetCnt, s1, "( greater than expected", ntargets, " )")
		default:
			s2 := fmt.Sprintf("%s timed out waiting for %d target%s:", p, ntargets, cos.Plural(ntargets))
			if targetCnt > 0 {
				nlog.Warningln(s2, "joined", targetCnt, "so far", targetCnt)
			} else {
				nlog.Warningln(s2, "joined none so far")
			}
		}
	} else {
		nlog.Infoln(p.String(), "joined", targetCnt, s1)
	}

	return nil
}

// the final major step in the primary startup sequence:
// discover cluster-wide metadata and resolve remaining conflicts
func (p *proxy) discoverMeta(smap *smapX) {
	// NOTE [ref0417]:
	// in addition, consider to return meta.NodeMap(all responded snodes)
	// and use them
	cm := p.uncoverMeta(smap)

	if cm.BMD != nil {
		p.owner.bmd.Lock()
		bmd := p.owner.bmd.get()
		if bmd == nil || bmd.version() < cm.BMD.version() {
			nlog.Infoln(p.String()+"override local", bmd.String(), "with", cm.BMD.String())
			if err := p.owner.bmd.putPersist(cm.BMD, nil); err != nil {
				cos.ExitLog(err)
			}
		}
		p.owner.bmd.Unlock()
	}
	if cm.RMD != nil {
		p.owner.rmd.Lock()
		rmd := p.owner.rmd.get()
		if rmd == nil || rmd.version() < cm.RMD.version() {
			nlog.Infoln(p.String()+"override local", rmd.String(), "with", cm.RMD.String())
			p.owner.rmd.put(cm.RMD)
		}
		p.owner.rmd.Unlock()
	}

	if cm.Config != nil && cm.Config.UUID != "" {
		p.owner.config.Lock()
		config := cmn.GCO.Get()
		if config.Version < cm.Config.version() {
			if !cos.IsValidUUID(cm.Config.UUID) {
				debug.Func(func() { debug.Assert(false, cm.Config.String()) })
				cos.ExitLogf("%s: invalid config UUID: %s", p, cm.Config)
			}
			if cos.IsValidUUID(config.UUID) && config.UUID != cm.Config.UUID {
				nlog.Errorf("Warning: configs have different UUIDs: (%s, %s) vs %s - proceeding anyway",
					p, config, cm.Config)
			} else {
				nlog.Infoln(p.String(), "override local", config.String(), "with", cm.Config.String())
			}
			cmn.GCO.Update(&cm.Config.ClusterConfig)
		}
		p.owner.config.Unlock()
	}

	if cm.Smap == nil || cm.Smap.version() == 0 {
		nlog.Infoln(p.String() + ": no max-ver Smaps")
		return
	}
	nlog.Infoln(p.String(), "local", smap.StringEx(), "max-ver", cm.Smap.StringEx())
	smapUUID, sameUUID, sameVersion, eq := smap.Compare(&cm.Smap.Smap)
	if !sameUUID {
		// FATAL: cluster integrity error (cie)
		cos.ExitLogf("%s: split-brain uuid [%s %s] vs %s", ciError(cieMetadataUUID), p, smap.StringEx(), cm.Smap.StringEx())
	}
	if eq && sameVersion && cm.Smap.SoftVersion == smap.SoftVersion {
		return
	}
	if cm.Smap.Primary != nil && cm.Smap.Primary.ID() != p.SID() {
		if cm.Smap.version() > smap.version() {
			if dupNode, err := cm.Smap.IsDupNet(p.si); err != nil {
				if !cm.Smap.IsPrimary(dupNode) {
					cos.ExitLog(err)
				}
				// If the primary in max-ver Smap version and current node only differ by `DaemonID`,
				// overwrite the proxy entry with current `Snode` and proceed to merging Smap.
				// TODO: Add validation to ensure `dupNode` and `p.si` only differ in `DaemonID`.
				cm.Smap.Primary = p.startupSelf(cm.Smap)
				cm.Smap.delProxy(dupNode.ID())
				cm.Smap.Pmap[p.SID()] = cm.Smap.Primary
				goto merge
			}
			nlog.Infof("%s: change-of-mind #2 %s <= max-ver %s", p, smap.StringEx(), cm.Smap.StringEx())
			p.adoptStartupSmap(cm.Smap)
			return
		}
		// FATAL: cluster integrity error (cie)
		cos.ExitLogf("%s: split-brain local [%s %s] vs %s", ciError(ciePrimarySmapConflict), p, smap.StringEx(), cm.Smap.StringEx())
	}
merge:
	p.owner.smap.mu.Lock()
	clone := p.owner.smap.get().clone()
	if !eq {
		nlog.Infof("%s: merge local %s <== %s", p, clone, cm.Smap)
		_, err := cm.Smap.merge(clone, false /*err if detected (IP, port) duplicates*/)
		if err != nil {
			cos.ExitLogf("%s: %v vs %s", p, err, cm.Smap.StringEx())
		}
	} else {
		clone.UUID = smapUUID
	}
	p.mergeSoftVersions(clone, cm.Smap)
	clone.Version = max(clone.version(), cm.Smap.version()) + 1
	p.owner.smap.put(clone)
	p.owner.smap.mu.Unlock()
	nlog.Infof("%s: merged %s", p, clone.pp())
}

func (p *proxy) uncoverMeta(bcastSmap *smapX) (cm cluMeta) {
	var (
		err         error
		suuid       string
		config      = cmn.GCO.Get()
		now         = time.Now()
		deadline    = now.Add(config.Timeout.Startup.D())
		l           = bcastSmap.Count()
		bmds        = make(bmds, l)
		smaps       = make(smaps, l)
		done, slowp bool
	)
	for {
		if nlog.Stopping() {
			cm.Smap = nil
			return cm
		}
		last := time.Now().After(deadline)
		cm, done, slowp = p.bcastMaxVer(bcastSmap, bmds, smaps)
		if done || last {
			break
		}
		time.Sleep(config.Timeout.CplaneOperation.D())
	}
	if !slowp {
		return cm
	}
	nlog.Infoln(p.String(), "(primary) slow path...")
	if cm.BMD, err = resolveUUIDBMD(bmds); err != nil {
		if _, split := err.(*errBmdUUIDSplit); split {
			cos.ExitLog(p.String(), "(primary), err:", err) // cluster integrity error
		}
		nlog.Errorln(err)
	}
	for si, smap := range smaps {
		if !si.IsTarget() {
			continue
		}
		if !cos.IsValidUUID(smap.UUID) {
			continue
		}
		if suuid == "" {
			suuid = smap.UUID
			if suuid != "" {
				nlog.Infof("%s: set Smap UUID = %s(%s)", p, si, suuid)
			}
		} else if suuid != smap.UUID {
			// FATAL: cluster integrity error (cie)
			cos.ExitLogf("%s: split-brain [%s %s] vs [%s %s]", ciError(cieTargetSmapUUID), p, suuid, si, smap.UUID)
		}
	}
	for _, smap := range smaps {
		if smap.UUID != suuid {
			continue
		}
		cm.Smap = maxStartupSmap(cm.Smap, smap)
	}

	return cm
}

func (p *proxy) bcastMaxVer(bcastSmap *smapX, bmds bmds, smaps smaps) (out cluMeta, done, slowp bool) {
	var (
		borigin, sorigin string
		args             = allocBcArgs()
	)
	args.req = cmn.HreqArgs{
		Path:  apc.URLPathDae.S,
		Query: url.Values{apc.QparamWhat: []string{apc.WhatSmapVote}},
	}
	args.smap = bcastSmap
	args.to = core.SelectedNodes

	args.nodes = make([]meta.NodeMap, 0, 2)
	if len(bcastSmap.Tmap) > 0 {
		args.nodes = append(args.nodes, bcastSmap.Tmap)
	}
	pmap := make(meta.NodeMap, len(bcastSmap.Pmap))
	ctrl := p.si.URL(cmn.NetIntraControl)
	for pid, si := range bcastSmap.Pmap {
		if pid == p.SID() {
			continue
		}
		if si.URL(cmn.NetIntraControl) == ctrl {
			nlog.Warningf(fmtErrNetInfoChanged, p, si.StringEx(), ctrl)
			continue
		}
		pmap[pid] = si
	}
	args.nodes = append(args.nodes, pmap)

	args.cresv = cresjGeneric[cluMeta]{}
	results := p.bcastGroup(args)
	freeBcArgs(args)
	done = true

	clear(bmds)
	clear(smaps)

	for _, res := range results {
		if res.err != nil {
			done = false
			continue
		}
		cm, ok := res.v.(*cluMeta)
		debug.Assert(ok)
		if cm.BMD != nil && cm.BMD.version() > 0 {
			switch {
			case out.BMD == nil: // 1. init
				borigin, out.BMD = cm.BMD.UUID, cm.BMD
			case borigin != "" && borigin != cm.BMD.UUID: // 2. slow path
				slowp = true
			case !slowp && out.BMD.Version < cm.BMD.Version: // 3. fast path max(version)
				out.BMD = cm.BMD
				borigin = cm.BMD.UUID
			}
		}
		if cm.RMD != nil && cm.RMD.version() > 0 {
			if out.RMD == nil { // 1. init
				out.RMD = cm.RMD
			} else if !slowp && out.RMD.Version < cm.RMD.Version { // 3. fast path max(version)
				out.RMD = cm.RMD
			}
		}
		if cm.Config != nil && cm.Config.version() > 0 {
			if out.Config == nil { // 1. init
				out.Config = cm.Config
			} else if !slowp && out.Config.version() < cm.Config.version() { // 3. fast path max(version)
				out.Config = cm.Config
			}
		}

		// TODO: maxver of EtlMD

		if cm.Smap != nil && cm.Flags.IsSet(cos.VoteInProgress) {
			var s string
			if cm.Smap.Primary != nil {
				s = " of the current one " + cm.Smap.Primary.ID()
			}
			nlog.Warningln(p.String(), "starting up as primary(?) during reelection"+s)
			out.Smap, out.BMD, out.RMD = nil, nil, nil // zero-out as unusable
			done = false
			break
		}
		if cm.Smap != nil && cm.Smap.version() > 0 {
			switch {
			case out.Smap == nil: // 1. init
				sorigin, out.Smap = cm.Smap.UUID, cm.Smap
			case sorigin != "" && sorigin != cm.Smap.UUID: // 2. slow path
				slowp = true
			case !slowp:
				out.Smap = maxStartupSmap(out.Smap, cm.Smap)
				sorigin = out.Smap.UUID
			}
		}
		if bmds != nil && cm.BMD != nil && cm.BMD.version() > 0 {
			bmds[res.si] = cm.BMD
		}
		if smaps != nil && cm.Smap != nil && cm.Smap.version() > 0 {
			smaps[res.si] = cm.Smap
		}
	}
	if bcastSmap.isPrimary(p.si) {
		p.noteDiscoveredVersions(bcastSmap, results)
	}
	freeBcastRes(results)

	return out, done, slowp
}

func (p *proxy) bcastMaxVerBestEffort(smap *smapX) *smapX {
	cm, _, slowp := p.bcastMaxVer(smap, nil, nil)
	if cm.Smap != nil && !slowp {
		if cm.Smap.UUID == smap.UUID && cm.Smap.version() > smap.version() && cm.Smap.validate() == nil {
			if cm.Smap.Primary.ID() != p.SID() {
				nlog.Warningln(p.String(), "detected primary change, whereby local", smap.StringEx(),
					"is older than max-ver", cm.Smap.StringEx())
				return cm.Smap
			}
		}
	}
	return nil
}

// reconcile registration metadata and finalize the startup Smap under the caller's Smap lock
func (p *proxy) regpoolMaxVer(before, after *cluMeta, loadedSmap *smapX, forcePrimaryChange bool) (*smapX, bool /*newClu*/) {
	var (
		loadedSmapVer int64
		newClu        bool
	)
	if loadedSmap != nil {
		loadedSmapVer = loadedSmap.version()
	}
	voteInProgress := p.regpoolMeta(before, after, loadedSmapVer)
	if !voteInProgress && !forcePrimaryChange {
		local := p.owner.smap.get()
		primary := p.primary()
		primary.reg.mpl.RLock()
		nreg := len(primary.reg.pool)
		primary.reg.mpl.RUnlock()

		confirmed := p.regpoolConfirmPrimary(before.Smap, after.Smap)

		primary.reg.mpl.RLock()
		changed := p.owner.smap.get() != local || len(primary.reg.pool) != nreg
		primary.reg.mpl.RUnlock()
		if changed {
			// the handshake released the Smap lock: recover current state before deciding
			// - re-apply node props merged from the loaded Smap (flags, weights)
			before.Smap = p.owner.smap.get().mergeNodeProps(before.Smap)
			before.BMD, before.RMD, before.EtlMD = p.owner.bmd.get(), p.owner.rmd.get(), p.owner.etl.get()
			before.Config, _ = p.owner.config.get()
			voteInProgress = p.regpoolMeta(before, after, loadedSmapVer)
		}
		// reuse the confirmation only if it covers the latest recovered leadership
		if confirmed != nil && !voteInProgress && after.Smap.validate() == nil &&
			after.Smap.Primary.IsProxy() && !after.Smap.Primary.InMaintOrDecomm() &&
			after.Smap.UUID == confirmed.UUID && after.Smap.Primary.ID() == confirmed.Primary.ID() &&
			after.Smap.Version <= confirmed.Version {
			// a node may have reported a higher Smap.SoftVersion during confirmation
			confirmed = keepSoftVersion(confirmed, after.Smap)
			confirmed.Pmap[p.SID()] = p.startupSelf(confirmed)
			return confirmed, false
		}
	}

	// not interfering with elections
	if voteInProgress {
		before.Smap = before.Smap.clone() // (may be the current Smap - re: UUID/creation)
		before.Smap.UUID, before.Smap.CreationTime = after.Smap.UUID, after.Smap.CreationTime
		if after.Smap.higherSoftVersion(before.Smap) {
			p.mergeSoftVersions(before.Smap, after.Smap)
			before.Smap.Version++
		}
		nlog.Errorln("voting is in progress, continuing with potentially older", before.Smap.StringEx())
		after.Smap = before.Smap
	} else {
		runtime.Gosched()
		newClu = p.regpoolSmap(before, after, forcePrimaryChange)
	}

	// registrations may have supplied a newer BMD or config than we admitted against
	smap, msgs := p.recheckStartup(after.Smap)
	for _, msg := range msgs {
		nlog.Errorln(msg)
	}
	// count only targets that passed the admission recheck
	if newClu {
		if err := smap.initCluUUID(); err != nil {
			cos.ExitLogf("%s: %v", p, err)
		}
		nlog.Infoln(p.String(), "new cluster UUID:", smap.UUID)
	}
	return smap, newClu
}

// confirm recovered leadership, temporarily releasing the caller's Smap lock
func (p *proxy) regpoolConfirmPrimary(local, recovered *smapX) *smapX {
	if recovered.Primary == nil || !recovered.Primary.IsProxy() || recovered.isPrimary(p.si) {
		return nil
	}
	if err := recovered.validate(); err != nil || recovered.Primary.InMaintOrDecomm() {
		return nil
	}
	psi := recovered.Primary
	if fresh := local.GetProxy(psi.ID()); fresh != nil {
		psi = fresh // recovered Smap may carry obsolete endpoints and verifying key
	}
	// if this proxy took over the recovered primary's address under a new ID,
	// probing that address would reach self instead of a live peer primary
	if err := psi.Validate(); err != nil || psi.URL(cmn.NetIntraControl) == p.si.URL(cmn.NetIntraControl) {
		return nil
	}

	p.owner.smap.mu.Unlock()
	defer p.owner.smap.mu.Lock()

	cm := p.askPrimary(psi, local)
	if cm == nil || cm.SI.NetEq(psi) != nil || cm.Smap.UUID != recovered.UUID || cm.Smap.Version < recovered.Version {
		nlog.Warningln(p.String(), "cannot confirm primary", psi.StringEx(), "- proceeding with primary startup")
		return nil
	}
	return cm.Smap
}

// ask another primary for its cluster metadata
// return nil unless it has started, is not voting, and is the primary in its own Smap
func (p *proxy) askPrimary(psi *meta.Snode, local *smapX) *cluMeta {
	cargs := allocCargs()
	cargs.si = psi
	cargs.req = cmn.HreqArgs{
		Method: http.MethodGet,
		Path:   apc.URLPathDae.S,
		Query:  url.Values{apc.QparamWhat: []string{apc.WhatSmapVote}},
	}
	cargs.timeout = cmn.Rom.CplaneOperation()
	cargs.cresv = cresjGeneric[cluMeta]{}
	res := p.call(cargs, local)
	freeCargs(cargs)
	defer freeCR(res)
	if res.err != nil {
		nlog.Warningf("%s: failed to get cluster metadata from %s: %v", p, psi.StringEx(), res.err)
		return nil
	}

	cm := res.v.(*cluMeta)
	smap := cm.Smap
	if cm.SI.Validate() != nil || !cm.SI.IsProxy() || cm.SI.ID() != psi.ID() || smap.validate() != nil {
		nlog.Warningln(p.String(), "invalid cluster metadata from", psi.StringEx())
		return nil
	}
	if !cm.Flags.IsSet(cos.ClusterStarted) || cm.Flags.IsSet(cos.VoteInProgress) ||
		!smap.Primary.IsProxy() || !smap.isPrimary(cm.SI) || smap.Primary.InMaintOrDecomm() || smap.Primary.NetEq(cm.SI) != nil {
		nlog.Warningln(p.String(), psi.StringEx(), "is not (or not yet) primary:", smap.StringEx(), "flags", cm.Flags.String())
		return nil
	}
	if _, err := smap.IsDupNet(p.si); err != nil {
		nlog.Warningf("%s: cannot adopt %s: %v", p, smap.StringEx(), err)
		return nil
	}
	return cm
}

// change-of-mind #4: same as #3, by a running primary:
// - this proxy was isolated for a while; the rest of the cluster has elected another primary
// - confirm the latter, adopt its (newer) Smap and all other cluster metadata, and join as non-primary
// - if anything does not check out: remain primary until the next conflict
func (p *proxy) demote(psi *meta.Snode) {
	if !p.settingNewPrimary.CAS(false, true) {
		return
	}
	defer p.settingNewPrimary.Store(false)

	smap := p.owner.smap.get()
	if !smap.isPrimary(p.si) {
		return
	}
	cm := p.askPrimary(psi, smap)
	if cm == nil {
		return
	}
	if err := cm.validate(); err != nil {
		nlog.Errorln(p.String(), "invalid cluster metadata from", psi.StringEx(), "err:", err)
		return
	}
	if cm.Smap.UUID != smap.UUID || cm.Smap.Version <= smap.Version {
		nlog.Errorln(p.String(), "remaining primary:", smap.StringEx(), "vs", cm.Smap.StringEx())
		return
	}

	next := keepSoftVersion(cm.Smap, smap)
	self := p.startupSelf(next)
	self.Flags = self.Flags.Clear(meta.SnodeIC) // up to the new primary (see staffIC)
	next.Pmap[p.SID()] = self
	if err := p.owner.smap.synchronize(p.si, next, nil, p.smapOnUpdate); err != nil {
		nlog.Errorln(p.String(), "remaining primary, err:", err)
		return
	}
	if p.owner.smap.get().isPrimary(p.si) {
		return // changed in the interim
	}
	p.metasyncer.becomeNonPrimary()
	nlog.Warningln(p.String(), "change-of-mind #4:", smap.StringEx(), "=>", next.StringEx())

	p.overrideCluMeta(cm, psi.StringEx())

	if status, err := p.joinCluster(apc.ActSelfJoinProxy); err != nil {
		nlog.Errorln(p.String(), "failed to join", psi.StringEx(), "err: [", err, status, "] - keepalive to retry")
	}
}

// replace local BMD, config, RMD, and EtlMD regardless of their versions:
// - discard changes made by this proxy while isolated, if any
// - same version does not imply same content
func (p *proxy) overrideCluMeta(cm *cluMeta, sender string) {
	msg := p.newAmsgActVal(apc.ActPrimaryForce, nil)
	nlog.Warningln(p.String(), "discarding local", p.owner.bmd.get().StringEx(), "and", cmn.GCO.Get().String(),
		"=>", cm.BMD.StringEx(), "and", cm.Config.String())

	if err := p.receiveConfig(cm.Config, msg, nil, sender); err != nil {
		nlog.Errorln(err)
	}
	if err := p.receiveBMD(cm.BMD, msg, nil, sender); err != nil {
		nlog.Errorln(err)
	}
	if cm.RMD != nil {
		if err := p.receiveRMD(cm.RMD, msg, sender); err != nil {
			nlog.Errorln(err)
		}
	}
	if err := p.receiveEtlMD(cm.EtlMD, msg, nil, sender, nil); err != nil {
		nlog.Errorln(err)
	}
}

// recover max-version metadata from registrations and apply BMD, RMD, and config updates
func (p *proxy) regpoolMeta(before, after *cluMeta, loadedSmapVer int64) (voteInProgress bool) {
	*after = *before

	primary := p.primary()
	primary.reg.mpl.RLock()
	defer primary.reg.mpl.RUnlock()

	if len(primary.reg.pool) == 0 {
		return false
	}
	// compare against the loaded version rather than the working map, whose version was bumped by joins
	maxSmapVer := loadedSmapVer
	for _, regReq := range primary.reg.pool {
		nsi := regReq.SI
		if err := nsi.Validate(); err != nil {
			nlog.Errorln("Warning:", err)
			continue
		}
		voteInProgress = voteInProgress || regReq.Flags.IsSet(cos.VoteInProgress)
		if regReq.Smap != nil && regReq.Smap.version() > 0 && cos.IsValidUUID(regReq.Smap.UUID) {
			if after.Smap != nil && after.Smap.version() > 0 {
				if cos.IsValidUUID(after.Smap.UUID) && after.Smap.UUID != regReq.Smap.UUID {
					cos.ExitLogf("%s: Smap UUIDs don't match: [%s %s] vs %s", ciError(cieMetadataUUID),
						p, after.Smap.StringEx(), regReq.Smap.StringEx())
				}
			}
			if maxSmapVer < regReq.Smap.version() {
				after.Smap = keepSoftVersion(regReq.Smap, after.Smap)
				maxSmapVer = regReq.Smap.version()
			} else {
				after.Smap = keepSoftVersion(after.Smap, regReq.Smap)
			}
		}
		if regReq.BMD != nil && regReq.BMD.version() > 0 && cos.IsValidUUID(regReq.BMD.UUID) {
			if after.BMD != nil && after.BMD.version() > 0 {
				if cos.IsValidUUID(after.BMD.UUID) && after.BMD.UUID != regReq.BMD.UUID {
					cos.ExitLogf("%s: BMD UUIDs don't match: [%s %s] vs %s", ciError(cieMetadataUUID),
						p.si, after.BMD.StringEx(), regReq.BMD.StringEx())
				}
			}
			if after.BMD == nil || after.BMD.version() < regReq.BMD.version() {
				after.BMD = regReq.BMD
			}
		}
		if regReq.RMD != nil && regReq.RMD.version() > 0 {
			if after.RMD == nil || after.RMD.version() < regReq.RMD.version() {
				after.RMD = regReq.RMD
			}
		}
		if regReq.Config != nil && regReq.Config.version() > 0 && cos.IsValidUUID(regReq.Config.UUID) {
			if after.Config != nil && after.Config.version() > 0 {
				if cos.IsValidUUID(after.Config.UUID) && after.Config.UUID != regReq.Config.UUID {
					cos.ExitLogf("%s: Global Config UUIDs don't match: [%s %s] vs %s", ciError(cieMetadataUUID),
						p.si, after.Config, regReq.Config)
				}
			}
			if after.Config == nil || after.Config.version() < regReq.Config.version() {
				after.Config = regReq.Config
			}
		}
	}
	if after.BMD != before.BMD {
		if err := p.owner.bmd.putPersist(after.BMD, nil); err != nil {
			cos.ExitLog(err)
		}
	}
	if after.RMD != before.RMD {
		p.owner.rmd.put(after.RMD)
	}
	if after.Config != before.Config {
		var err error
		// persist the newer config recovered from joining nodes
		after.Config, err = p.modifyConfig(&configModifier{
			pre: func(_ *configModifier, clone *globalConfig) (bool, error) {
				*clone = *after.Config
				return true, nil
			},
		})
		if err != nil {
			cos.ExitLog(err)
		}
	}

	return voteInProgress
}

// reconcile joining nodes and finalize primary ownership, Smap version, and primary URL
func (p *proxy) regpoolSmap(before, after *cluMeta, forcePrimaryChange bool) (newClu bool) {
	var cloned bool
	primary := p.primary()

	// NOTE [ref0417]:
	// - always update joining nodes' net-infos;
	// - alternatively, narrow it down to only proxies (as targets always restart on the same K8s nodes)

	primary.reg.mpl.RLock()
	for _, regReq := range primary.reg.pool {
		after.Smap, cloned = _updSnode(after.Smap, regReq.SI, cloned, regReq.JoinWeight)
	}
	primary.reg.mpl.RUnlock()

	if after.Smap.version() == 0 || !cos.IsValidUUID(after.Smap.UUID) {
		if !cloned {
			after.Smap = after.Smap.clone() // regpoolMaxVer assigns the UUID after rechecking joins
		}
		return true
	}
	if before.Smap == after.Smap {
		if !forcePrimaryChange {
			return false
		}
	} else {
		nlog.Warningln("before:", before.Smap.StringEx(), "after:", after.Smap.StringEx())
	}

	if after.Smap.Primary.ID() != p.SID() {
		nlog.Warningln(p.String() + ": taking over as primary")
	}
	if !cloned {
		after.Smap = after.Smap.clone()
	}
	after.Smap.Primary = p.startupSelf(after.Smap)
	after.Smap.Pmap[p.SID()] = after.Smap.Primary
	p.mergeSoftVersions(after.Smap, before.Smap)

	after.Smap.Version = max(after.Smap.Version, before.Smap.Version) + 50

	// point the recovered config at the proxy taking over as primary
	config, errN := p.modifyConfig(&configModifier{
		pre: func(_ *configModifier, clone *globalConfig) (bool, error) {
			clone.Proxy.PrimaryURL = p.si.URL(cmn.NetIntraControl)
			clone.Version++
			return true, nil
		},
	})
	if errN != nil {
		cos.ExitLog(errN)
	}
	after.Config = config
	return false
}

func _updSnode(smap *smapX, nsi *meta.Snode, cloned bool, weight int64) (*smapX, bool) {
	if nsi.Validate() != nil {
		return smap, cloned
	}
	if weight == 0 {
		weight = nsi.PlacementWeight()
	}
	osi := smap.GetNode(nsi.ID())
	if osi == nil {
		// admitted during startup but absent from the adopted (regpool) Smap
		if !cloned {
			smap = smap.clone()
			cloned = true
		}
		nsi = nsi.Clone()
		smap.putNode(nsi, nsi.Flags)
		nsi.SetPlacementWeight(weight)
		nlog.Warningln("adding", nsi.StringEx(), "to", smap.StringEx())
		return smap, cloned
	}
	if osi.Type() != nsi.Type() {
		return smap, cloned
	}

	if assigned := osi.PlacementWeight(); assigned > 0 {
		weight = assigned // recovered assignment wins; otherwise retain the join request
	}
	renew := weight != osi.PlacementWeight()
	if err := osi.NetEq(nsi); err != nil {
		nlog.Warningln("renewing", err)
		renew = true
	} else if !cos.CryptoEqual(osi.VerifyingKey, nsi.VerifyingKey) {
		ofp, _ := cos.NodeVerifyingKeyFingerprint(osi.VerifyingKey)
		nfp, _ := cos.NodeVerifyingKeyFingerprint(nsi.VerifyingKey)
		nlog.Warningln("renewing", nsi.StringEx(), "[ verifying key changed:", ofp, "=>", nfp, "]")
		renew = true
	}

	if !renew {
		return smap, cloned
	}
	if !cloned {
		smap = smap.clone()
		cloned = true
	}
	nsi = nsi.Clone()
	smap.putNode(nsi, osi.Flags) // logged above ("renewing")
	nsi.SetPlacementWeight(weight)
	return smap, cloned
}
