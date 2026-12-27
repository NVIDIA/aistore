// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"net/http"
	"path"
	"strconv"
	"sync"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/xact"

	jsoniter "github.com/json-iterator/go"
)

// This source handles POST /v1/cluster/{operation}: admin-join, self-join, and slow keepalive.
//
// The handler is structured as a small sequential state machine carried by the `clupost` context.
// Phases are ordered:
//
// decode -> pre-authenticate -> validate -> handshake -> resume-reb -> version -> admit -> dispatch
//
// Rules:
// - fast keepalive returns before `clupost` is created;
// - when configured, explicit self-joins and absent-node keepalives are authenticated (see docs/auth_node_join.md);
// - validation resolves node flags and the action for the current operation;
// - keepalives do not carry rebalance markers (see htrun.regTo): verify clears them;
// - joinKalive runs under the Smap lock and decides whether Smap mutation is needed;
// - dispatch performs externally visible responses and metasync/rebalance work.

// rebalance markers: self-join only (see htrun.regTo)
const rebMarkerFlags = cos.RebalanceInterrupted | cos.NodeRestarted | cos.FastRejoin

type clupost struct {
	p      *proxy
	w      http.ResponseWriter
	r      *http.Request
	smap   *smapX
	bmd    *bucketMD
	config *cmn.Config
	nsi    *meta.Snode
	msg    *apc.ActMsg
	joined *smapX      // Smap that joinStartup modified under lock (to log outside)
	osi    *meta.Snode // node with the same ID that nsi replaced (see putNode)

	restored *smapX // higher software level learned on self-join
	regReq   cluMeta
	body     []byte // exact request bytes retained for admission authentication

	apiOp  string // handler path: version check, dispatch response, admission mode
	action string // cluster action message (apc.ActMsg) semantics

	nversStr    string      // enforce/track software versioning
	nversParsed cos.Version // ditto

	flags      cos.BitFlags // nsi.Flags snapshot, taken after flag resolution
	joinWeight int64        // admitted weight for c.smap

	// keepalive with changed net-info: confirmed outside Smap lock (see handshake, kalive)
	confirm struct {
		osi     *meta.Snode
		err     error
		smapVer int64
		ok      bool
		// (v5.3)
		fastRejoined bool // target receives completed RMD in the join response
	}
}

// +gen:endpoint POST /v1/cluster/{operation}
// Handle cluster join operations and node keepalives.
func (p *proxy) httpclupost(w http.ResponseWriter, r *http.Request, isPub bool) {
	debug.AssertFunc(func() bool { return reqIsPub(r) == isPub })

	apiItems, err := p.parseURL(w, r, apc.URLPathClu.L, 1, true)
	if err != nil {
		return
	}
	if p.forwardCP(w, r, nil, "httpclupost") {
		return
	}

	apiOp := apiItems[0]
	if len(apiItems) > 1 && apiOp != apc.Keepalive {
		p.writeErrURL(w, r)
		return
	}

	if p.settingNewPrimary.Load() {
		// ignore or fail
		if apiOp != apc.Keepalive {
			var s string
			if apiOp == apc.AdminJoin {
				s = " (retry in a few seconds)"
			}
			p.writeErr(w, r, errors.New("setting new primary - transitioning"+s), http.StatusServiceUnavailable)
		}
		return
	}

	var (
		smap   = p.owner.smap.get()
		bmd    = p.owner.bmd.get()
		config = cmn.GCO.Get()
	)
	// fast keepalive (the length guard above guarantees apiOp == Keepalive)
	if len(apiItems) > 1 {
		p.fastKaliveRsp(w, r, smap, config, apiItems[1] /*sid*/)
		return
	}

	c := &clupost{p: p, w: w, r: r, smap: smap, bmd: bmd, config: config, apiOp: apiOp}

	// decode (per-op) and validate; resolve action and node flags; check node version
	if c.decode(isPub) {
		return
	}
	if err := c.verify(); err != nil {
		p.writeErr(w, r, err)
		return
	}
	if c.validate() {
		return
	}

	// handshake (admin-join) | duplicate check (self-join) | net-info confirmation (keepalive)
	if c.handshake() {
		return
	}

	// active target, new incarnation, no restart flags
	c.inferRestarted()

	// resume interrupted rebalance
	c.resumeReb()

	c.msg = &apc.ActMsg{Action: c.action, Name: c.nsi.ID()}

	// fast path: quick admission during cluster startup/restart
	p.owner.smap.mu.Lock()
	update, _, err := c.joinKalive()
	if err == nil && (c.apiOp == apc.SelfJoin || c.apiOp == apc.AdminJoin) && !p.ClusterStarted() {
		// retain peer metadata together with its Smap entry for primary startup
		primary := p.primary()
		primary.reg.mpl.Lock()
		primary.reg.pool = append(primary.reg.pool, c.regReq)
		primary.reg.mpl.Unlock()
	}
	p.owner.smap.mu.Unlock()
	if c.restored != nil {
		msg := p.newAmsgStr("restore cluster software level", nil)
		_ = p.metasyncer.sync(revsPair{c.restored, msg})
	}
	if c.joined != nil {
		_logPutNode(c.nsi, c.osi, c.joined, false /*silent*/)
	}
	if err != nil {
		if errors.Is(err, errKaliveRejected) {
			herr := cmn.NewErrHTTP(r, err, http.StatusConflict)
			herr.TypeCode = tcodeKaliveRejected
			p.writeErr(w, r, herr)
			return
		}
		p.writeErr(w, r, err)
		return
	}
	c.dispatch(update)
}

// respond to fastKalive from nodes
func (p *proxy) fastKaliveRsp(w http.ResponseWriter, r *http.Request, smap *smapX, config *cmn.Config, sid string) {
	var (
		primary = p.primary()
		fast    = primary.fastKalive.Load()
	)
	if !fast {
		var (
			now       = mono.NanoTime()
			cfg       = config.Keepalive
			minUptime = max(cfg.Target.Interval.D(), cfg.Proxy.Interval.D()) << 1
		)
		if fast = p.keepalive.cluUptime(now) > minUptime; fast {
			primary.fastKalive.Store(true) // not resetting upon a change of primary
		}
	}
	if fast {
		var (
			senderID   = r.Header.Get(apc.HdrSenderID)
			senderSver = r.Header.Get(apc.HdrSenderSmapVer)
		)
		if senderID == sid && senderSver != "" && senderSver == smap.vstr {
			if si := smap.GetNode(sid); si != nil {
				if !p.fastKaliveVer(r, si, smap) {
					p.writeErr(w, r, errFastKalive, 0, Silent)
					return
				}
				now := p.keepalive.heardFrom(sid)

				// shared streams
				if si.IsTarget() {
					// (target kalive => primary)
					p.ec.recvKalive(p, r.Header, now, p.ec.timeout())
				} else {
					// (primary kalive response => non-primary)
					p.ec.respKalive(w.Header(), now, p.ec.timeout())
				}
				return
			}
		}
	}
	p.writeErr(w, r, errFastKalive, 0, Silent)
}

// fast keepalive: check and record the sender's version
// - [backward compatibility] pre-5.2 senders omit the header: obtain their version via slow keepalive once
func (p *proxy) fastKaliveVer(r *http.Request, si *meta.Snode, smap *smapX) bool {
	ver := r.Header.Get(apc.HdrNodeVersion)
	pr := p.primary()
	versions := pr.reg.softVers.Load()
	if versions == nil {
		return ver == cmn.VersionAIStore // any change requires admission
	}
	if smap.SoftVersion != "" && (ver == "" || ver != si.SoftVersion) {
		return false // refresh the Smap via slow keepalive
	}
	var known string
	if ver == "" {
		known = pr.nodeVer(si) // legacy sender, no fresh report
	} else if v, ok := versions.Load(si.ID()); ok {
		known = v.(*nodeReport).ver
	}
	if known == cmn.VersionAIStore && ver == known {
		return true
	}
	if ver == "" && known != "" && !cos.VersionAtLeast(known, cmn.Ver5_2) {
		minVer, _ := p.joinReq(smap, p.owner.bmd.get())
		return cos.VersionAtLeast(known, minVer)
	}

	switch {
	case ver == known:
	case known == "":
		// first report in this term: publication and cleanup recheck under the Smap lock
		// and treat a missing report as blocking
		if !noteFirstKaliveVer(versions, si, ver) {
			return false
		}
	default:
		// serialize changed reports with admission and promotion
		p.owner.smap.mu.Lock()
		defer p.owner.smap.mu.Unlock()
		if p.owner.smap.get() != smap || !smap.isPrimary(p.si) {
			return false
		}
		if !p.noteKaliveVer(versions, si, ver) {
			return false
		}
	}
	if smap.SoftVersion != "" {
		return cos.VersionAtLeast(ver, smap.SoftVersion)
	}
	minVer, _ := p.joinReq(smap, p.owner.bmd.get())
	return cos.VersionAtLeast(ver, minVer)
}

// use only the observed term's map; a concurrent join or report wins
func noteFirstKaliveVer(versions *sync.Map, si *meta.Snode, ver string) bool {
	parsed, ok := cos.ParseVersion(ver)
	if !ok || !cos.VersionAtLeast(ver, cmn.MinVerNodeJoin) {
		return false
	}
	if v, loaded := versions.LoadOrStore(si.ID(), &nodeReport{ver, si.VerifyingKey}); loaded {
		return v.(*nodeReport).ver == ver
	}
	if ver != cmn.VersionAIStore {
		_warnNodeVer(si, ver, parsed)
	}
	return true
}

// discard invalid fast keepalive reports and versions below cmn.MinVerNodeJoin
func (p *proxy) noteKaliveVer(versions *sync.Map, si *meta.Snode, ver string) bool {
	parsed, ok := cos.ParseVersion(ver)
	if !ok || !cos.VersionAtLeast(ver, cmn.MinVerNodeJoin) {
		versions.Delete(si.ID())
		return false
	}
	p.noteNodeVersion(si, ver, parsed)
	return true
}

/////////////
// clupost //
/////////////

// decode the request body and resolve nsi (per operation)
func (c *clupost) decode(isPub bool) (stop bool) {
	p, w, r := c.p, c.w, c.r
	switch c.apiOp {
	case apc.Keepalive:
		body, err := p.readCtrlBody(w, r, cmn.MaxLargeCtrlBodySize) // (cluster metadata)
		if err != nil {
			return true
		}
		c.body = body
		if err := jsoniter.Unmarshal(body, &c.regReq); err != nil {
			cmn.WriteErrJSON(w, r, &c.regReq, err)
			return true
		}
		c.nsi = c.regReq.SI
	case apc.AdminJoin: // (administrative join)
		debug.Assert(isPub)
		if err := p.checkAccess(w, r, nil, apc.AceAdmin); err != nil {
			return true
		}
		if p.readCtrlJSON(w, r, &c.regReq.SI, cmn.MaxCtrlBodySize) != nil {
			return true
		}
		c.nsi = c.regReq.SI
		// must be reachable and must respond
		c.regReq.JoinWeight = c.nsi.PlacementWeight()
		si, err := p._getSI(c.nsi)
		if err != nil {
			p.writeErrf(w, r, "%s: failed to obtain node info from %s: %v", p.si, c.nsi.StringEx(), err)
			return true
		}
		// NOTE: node ID and 3-networks configuration is obtained from the node itself
		*c.nsi = *si
	case apc.SelfJoin: // (auto-join at node startup)
		body, err := p.readCtrlBody(w, r, cmn.MaxLargeCtrlBodySize) // (cluster metadata)
		if err != nil {
			return true
		}
		c.body = body
		if err := jsoniter.Unmarshal(body, &c.regReq); err != nil {
			cmn.WriteErrJSON(w, r, &c.regReq, err)
			return true
		}
		// NOTE: ditto
		c.nsi = c.regReq.SI
	default:
		p.writeErrURL(w, r)
		return true
	}
	return false
}

func (c *clupost) verify() error {
	switch c.apiOp {
	case apc.SelfJoin: // TODO: support admin-join as well
		if err := c.verifyJoinSecret(); err != nil {
			return err
		}
	case apc.Keepalive:
		// keepalives do not carry rebalance markers (see htrun.regTo)
		c.regReq.Flags = c.regReq.Flags.Clear(rebMarkerFlags)
	}
	// (authenticated, if configured) ignore invalid Smap (see htrun.regTo)
	if c.regReq.Smap != nil && c.regReq.Smap.validate() != nil {
		c.regReq.Smap = nil
	}
	return nil
}

func (c *clupost) verifyJoinSecret() error {
	if len(c.p.joinSecret) == 0 {
		return nil
	}
	maxSkew := c.config.Auth.NonceWindow()
	if err := verifyNodeJoin(nodeJoinRequestHMACDomain, c.p.joinSecret, c.body, c.r.Header, maxSkew); err != nil {
		return cmn.NewErrHTTP(c.r, err, http.StatusUnauthorized)
	}
	return nil
}

func (c *clupost) setActionCheckVer() (stop bool) {
	switch c.apiOp {
	case apc.AdminJoin:
		if c.nsi.IsProxy() {
			c.action = apc.ActAdminJoinProxy
		} else {
			c.action = apc.ActAdminJoinTarget
		}
	case apc.SelfJoin:
		if err := c.checkJoinVer(c.smap, c.bmd); err != nil {
			c.noteRejectedVer()
			c.p.writeErr(c.w, c.r, err, http.StatusConflict)
			return true
		}
		// [backward compatibility] pre-5.1 nodes have no verifying key
		debug.AssertFunc(func() bool {
			return c.nsi.VerifyingKey == nil || cos.VersionAtLeast(c.nversStr, cmn.Ver5_1)
		})

		if c.nsi.IsProxy() {
			c.action = apc.ActSelfJoinProxy
		} else {
			c.action = apc.ActSelfJoinTarget
		}
	case apc.Keepalive:
		// slow keepalive only (fast path already returned via fastKaliveRsp)
		c.action = apc.ActKeepaliveUpdate
	default:
		debug.Assert(false, "unexpected op: ", c.apiOp)
		return true
	}

	return false
}

// validate the joining node; resolve msg.Action and node flags
func (c *clupost) validate() (stop bool) {
	p, w, r := c.p, c.w, c.r
	nsi := c.nsi
	if err := nsi.Validate(); err != nil {
		p.writeErr(w, r, err)
		return true
	}
	if c.regReq.JoinWeight < 0 || (c.regReq.JoinWeight > 0 && !nsi.IsTarget()) {
		err := fmt.Errorf("invalid requested placement weight %d for %s (expecting a positive target weight)", c.regReq.JoinWeight, nsi.StringEx())
		p.writeErr(w, r, newErrJoinRejected(r, err))
		return true
	}

	// parse the joining node's software version
	c.nversStr = r.Header.Get(apc.HdrNodeVersion)
	if c.nversStr != "" {
		nversParsed, ok := cos.ParseVersion(c.nversStr)
		if !ok {
			if c.apiOp != apc.AdminJoin { // admin caller's header is not a peer report
				c.noteRejectedVer()
			}
			p.writeErrf(w, r, "%s joining %s: failed to parse '%s=%s'", p, c.nsi, apc.HdrNodeVersion, c.nversStr)
			return true
		}
		c.nversParsed = nversParsed
	}

	if c.setActionCheckVer() {
		return true
	}

	// more validation && non-electability
	if p.NodeStarted() {
		if err := c.bmd.validateUUID(c.regReq.BMD, p.si, nsi, ""); err != nil {
			p.writeErr(w, r, err)
			return true
		}
	}
	// in re useIPv6 - joining node must have the same
	if _, err := cmn.ParseHost2IP(nsi.PubNet.Hostname, false /*local*/, g.netServ.control.useIPv6); err != nil {
		werr := fmt.Errorf("%s: failed to %s %s: invalid hostname: %v", p.si, c.apiOp, nsi.StringEx(), err)
		if cos.IsErrDNSLookup(err) {
			werr = newErrJoinUnresolved(r, werr)
		}
		p.writeErr(w, r, werr)
		return true
	}

	// node flags
	if osi := c.smap.GetNode(nsi.ID()); osi != nil {
		if nsi.Flags != osi.Flags {
			nlog.Warningln(p.String(), nsi.StringEx(), "reported flags", nsi.Fl2S(),
				"vs", osi.Fl2S(), "in", c.smap.String(), "- overriding")
		}
		nsi.Flags = osi.Flags
	}
	if s := r.Header.Get(apc.HdrNodeFlags); s != "" {
		fl, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			p.writeErrf(w, r, "%s joining %s: failed to parse %s: %v", p, nsi, apc.HdrNodeFlags, err)
			return true
		}
		flags := cos.BitFlags(fl)
		if flags != 0 {
			// apc.HdrNodeFlags header currently supports only proxy non-electability
			if !nsi.IsProxy() || flags != meta.SnodeNonElectable {
				p.writeErrf(w, r, "%s joining %s: expecting only 'non-electable' bit (and only proxies), got %s=%q",
					p, nsi, apc.HdrNodeFlags, s)
				return true
			}
			nsi.Flags = nsi.Flags.Set(meta.SnodeNonElectable)
		}
	} else if c.apiOp == apc.AdminJoin && nsi.IsProxy() {
		nsi.Flags = nsi.Flags.Clear(meta.SnodeNonElectable)
	}

	c.flags = nsi.Flags
	return false
}

// handshake (admin-join) | duplicate check (self-join) | net-info confirmation (keepalive)
func (c *clupost) handshake() (stop bool) {
	p, w, r := c.p, c.w, c.r
	nsi := c.nsi
	switch c.apiOp {
	case apc.AdminJoin:
		// call the node with cluster-metadata included
		if ecode, err := c.adminJoinHandshake(); err != nil {
			p.writeErr(w, r, err, ecode)
			return true
		}
	case apc.SelfJoin:
		//
		// check for: a) different node, duplicate node ID, or b) same node, net-info change
		//
		if osi := c.smap.GetNode(nsi.ID()); osi != nil && !osi.EqNetID(nsi) {
			ok, err := c.confirmSnode(osi) // handshake (expecting nsi in response)
			if err != nil {
				if !cos.IsErrRetriableConn(err) {
					p.writeErrf(w, r, "failed to obtain node info: %v", err)
					return true
				}
				// starting up, not listening yet
				// NOTE [ref0417]
				// TODO: try to confirm asynchronously
			} else if !ok {
				p.writeErrf(w, r, "duplicate node ID %q (%s, %s)", nsi.ID(), osi.StringEx(), nsi.StringEx())
				return true
			}
			nlog.Warningf("%s: self-joining %s [err %v, confirmed %t]", p, nsi.StringEx(), err, ok)
		}
	case apc.Keepalive:
		if osi := c.smap.GetNode(nsi.ID()); osi != nil && !osi.EqNetID(nsi) {
			c.confirm.osi = osi
			c.confirm.smapVer = c.smap.Version
			c.confirm.ok, c.confirm.err = c.confirmSnode(osi) // intra-cluster GET(what=snode)
		}
	}
	return false
}

// self-join by a target that is still in the Smap but presents a new verifying key:
// the previous instance did not exit gracefully (graceful exit removes self from the Smap)
// - treat it as restarted, e.g., when the node-restarted marker is lost
// - no fast rejoin (not requested): regular self-join and rebalance
// - not during cluster startup, when all nodes rejoin with new keys
// - not for a fresh-state replacement (no saved Smap of this cluster)
func (c *clupost) inferRestarted() {
	if c.apiOp != apc.SelfJoin || !c.nsi.IsTarget() || c.regReq.Flags.IsSet(cos.NodeRestarted) {
		return
	}
	if !c.p.ClusterStarted() || c.p.owner.rmd.starting.Load() {
		return
	}
	// previous state retained (crash) - not a fresh-state replacement with the same ID
	if smap := c.regReq.Smap; smap == nil || smap.UUID != c.smap.UUID || smap.validate() != nil {
		return
	}
	osi := c.smap.GetTarget(c.nsi.ID())
	if osi == nil || !_newVerifyingKey(osi.VerifyingKey, c.nsi.VerifyingKey) || osi.InMaintPostReb() {
		return
	}
	nlog.Warningln(c.p.String(), "self-join:", c.nsi.StringEx(), "new incarnation w/o restart flag - assuming restarted")
	c.regReq.Flags = c.regReq.Flags.Set(cos.NodeRestarted)
}

// resume interrupted rebalance bookkeeping
func (c *clupost) resumeReb() {
	if !c.config.Rebalance.Enabled {
		return
	}

	var (
		p           = c.p
		flags       = c.regReq.Flags
		interrupted = flags.IsSet(cos.RebalanceInterrupted)
		restarted   = flags.IsSet(cos.NodeRestarted)
	)
	if c.nsi.IsTarget() && (interrupted || restarted) {
		if a, b := p.ClusterStarted(), p.owner.rmd.starting.Load(); !a || b {
			// handle via rmd.starting + resumeReb
			if p.owner.rmd.interrupted.CAS(false, true) {
				nlog.Warningf("%s: will resume rebalance %s(%t, %t)", p, c.nsi.StringEx(), interrupted, restarted)
			}
		}
	}
}

// update means the admission path left the membership change for dispatch to commit
func (c *clupost) dispatch(update bool) {
	if update {
		nlog.Infof("%s: %s(%q) %s (%s)", c.p, c.apiOp, c.action, c.nsi.StringEx(), c.regReq.Smap)
	}
	switch c.apiOp {
	case apc.AdminJoin:
		c.dispatchAdminJoin(update)
	case apc.SelfJoin:
		c.dispatchSelfJoin(update)
	case apc.Keepalive:
		if update {
			c.mcastJoinedAsync()
		}
	}
}

func (c *clupost) dispatchAdminJoin(update bool) {
	p, w, r := c.p, c.w, c.r
	result := apc.JoinNodeResult{DaemonID: c.nsi.ID()}
	if !update {
		// TODO: respond !updated (nop)
		p.writeJSON(w, r, result, "")
		return
	}

	// serialize admin-join with other membership changes
	if err := p.beginMembership(c.msg.Action); err != nil {
		p.writeErr(w, r, err)
		return
	}
	defer p.endMembership()

	rebID, err := c.mcastJoined()
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	result.RebalanceID = rebID
	p.writeJSON(w, r, result, "")
}

func (c *clupost) dispatchSelfJoin(update bool) {
	p, w, r := c.p, c.w, c.r
	replySmap := c.rejoinSmap()
	if !update && replySmap == nil {
		if len(p.joinSecret) > 0 {
			c.signJoinResponse(nil)
		}
		return
	}

	md, err := p.cluMeta(cmetaFillOpt{skipSmap: true})
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	md.Smap = replySmap

	// fast rejoin commits before replying and includes the committed Smap and RMD
	var (
		ctx   *smapModifier
		clone *smapX
	)
	if update && c.regReq.Flags.IsSet(cos.FastRejoin) {
		ctx, clone = c.fastRejoin(md)
	}
	c.setVerHdr()
	p.writeJoinJSON(w, r, md, path.Join(c.msg.Action, c.nsi.ID()), nodeJoinResponseHMACDomain)

	// publish after replying; a retry may only need the Smap in the reply
	switch {
	case clone != nil:
		c._joinedFinal(ctx, clone)
	case update:
		c.mcastJoinedAsync()
	}
}

// use the admission Smap to bootstrap metasync for an existing member (target or proxy)
// - no Smap: the node accepts metasync from any primary until cluster startup (see checkIntra)
func (c *clupost) rejoinSmap() *smapX {
	saved, current := c.regReq.Smap, c.smap
	if saved == nil || !c.p.ClusterStarted() {
		return nil
	}
	if saved.UUID == current.UUID && saved.Version > current.Version {
		nlog.Warningf("%s: self-joining %s has Smap v%d, newer than local %s - may reject metasync as a downgrade",
			c.p, c.nsi.StringEx(), saved.Version, current.StringEx())
	}
	if current.GetNode(c.nsi.ID()) == nil {
		return nil
	}

	// recover a changed or restarted primary only when the member can install this map
	primary := c.p.si
	if saved.UUID != current.UUID || saved.Version >= current.Version {
		return nil
	}

	// metasync can update a stale map if the member knows the sender and can verify it
	// (including restarted primary with the same ID and a new verifying key)
	sender := saved.GetProxy(primary.ID())
	if sender == nil || (c.config.Auth.IntraRequestAuthConfigured() && !sender.SameIncarnation(primary)) {
		return current
	}
	return nil
}

func (c *clupost) mcastJoinedAsync() {
	go func() {
		if _, err := c.mcastJoined(); err != nil {
			nlog.Errorf("%s: failed to join %s: %v", c.p, c.nsi.StringEx(), err)
		}
	}()
}

// fast rejoin (best-effort): commit new incarnation without rebalance
// - respond with the new Smap and the completed RMD
// - return nil when declined (fall back to regular self-join)
func (c *clupost) fastRejoin(md *cluMeta) (*smapModifier, *smapX) {
	var (
		p      = c.p
		owner  = p.owner.smap
		ctx    = &smapModifier{pre: c._joinedPre, final: c._joinedFinal, msg: c.msg, nsi: c.nsi, flags: c.flags}
		clone  *smapX
		err    error
		reason string
	)
	owner.mu.Lock()
	switch {
	case c.smap != owner.get() || c.bmd != p.owner.bmd.get() || md.RMD != p.owner.rmd.get():
		reason = "cluster metadata changed"
	case p.canRebalance(c.smap, false /*cleanup mode*/) != nil:
		reason = "cannot rebalance"
	default:
		reason = c.checkFastRejoin(md.RMD)
	}
	if reason == "" {
		if clone, err = owner.prepost(ctx); err == nil {
			c.noteVersion()
			md.RMD.doneSmapVer.Store(clone.Version) // still covered: same placement
		}
	}
	owner.mu.Unlock()

	switch {
	case reason != "":
		nlog.Infoln(p.String(), "fast rejoin", c.nsi.StringEx(), "declined:", reason)
		return nil, nil
	case err != nil:
		nlog.Warningln(p.String(), "fast rejoin", c.nsi.StringEx(), "failed:", err)
		return nil, nil
	}
	c.confirm.fastRejoined = true
	md.Flags = md.Flags.Set(cos.FastRejoin)
	md.Smap = clone
	nlog.Infoln(p.String(), "fast rejoin", c.nsi.StringEx(), clone.StringEx(), "- no rebalance:",
		xact.RebID2S(md.RMD.Version), "completed")
	return ctx, clone
}

// return empty string when eligible, the reason otherwise
func (c *clupost) checkFastRejoin(rmd *rebMD) string {
	req := &c.regReq
	switch {
	case !c.nsi.IsTarget():
		return "not a target"
	case !req.Flags.IsSet(cos.NodeRestarted) || req.Flags.IsSet(cos.RebalanceInterrupted):
		return "flags: " + req.Flags.String()
	case rmd.doneSmapVer.Load() != c.smap.Version:
		return xact.RebID2S(rmd.Version) + " not completed at " + c.smap.String()
	case req.Smap == nil || req.Smap.UUID != c.smap.UUID || req.Smap.Version != c.smap.Version:
		return "local Smap differs from " + c.smap.String()
	case req.BMD == nil || req.BMD.UUID != c.bmd.UUID || req.BMD.Version != c.bmd.Version:
		return "local BMD differs from " + c.bmd.String()
	}

	var (
		old   = c.smap.GetTarget(c.nsi.ID())
		saved = req.Smap.GetTarget(c.nsi.ID())
	)
	switch {
	case old == nil || saved == nil:
		return "not present in " + c.smap.String()
	case old.InMaintOrDecomm() || old.Flags != c.flags:
		return "node flags: " + old.Fl2S()
	case old.PlacementWeight() != c.joinWeight:
		return "placement weight changed"
	case len(old.VerifyingKey) == 0 || len(c.nsi.VerifyingKey) == 0:
		return "no verifying key"
	case !old.SameIncarnation(saved):
		return "local Smap records a different incarnation"
	case old.SameIncarnation(c.nsi):
		return "same incarnation"
	}
	return ""
}

func (c *clupost) signJoinResponse(body []byte) {
	debug.Assert(len(c.p.joinSecret) > 0) // bootstrap loaded the configured secret
	debug.Assert(c.apiOp == apc.SelfJoin) // only self-join responses use this proof

	// An empty body authenticates a successful no-op self-join response.
	signNodeJoin(nodeJoinResponseHMACDomain, c.p.joinSecret, body, c.w.Header())
}

// primary => node: stamp the response with our software version (see version-boundary enforcement)
func (c *clupost) setVerHdr() {
	c.w.Header().Set(apc.HdrNodeVersion, cmn.VersionAIStore)
}

// when joining manually: update the node with cluster meta that does not include Smap
// (the later gets finalized and metasync-ed upon success)
func (c *clupost) adminJoinHandshake() (int, error) {
	p, nsi := c.p, c.nsi
	cm, err := p.cluMeta(cmetaFillOpt{skipSmap: true})
	if err != nil {
		return http.StatusInternalServerError, err
	}
	nlog.Infof("%s: %s %s => (%s)", p, c.apiOp, nsi.StringEx(), p.owner.smap.get().StringEx())
	// TODO: authenticate admin-join with node_join_secret_path before exchanging cluster metadata.

	cargs := allocCargs()
	{
		cargs.si = nsi
		cargs.req = cmn.HreqArgs{Method: http.MethodPost, Path: apc.URLPathDaeAdminJoin.S, Body: cos.MustMarshal(cm)}
		cargs.timeout = cmn.Rom.CplaneOperation()
	}
	res := p.call(cargs, c.smap)
	err = res.err
	status := res.status
	if err != nil {
		if cos.IsErrRetriableConn(res.err) {
			err = fmt.Errorf("%s: failed to reach %s at %s:%s: %w",
				p.si, nsi.StringEx(), nsi.PubNet.Hostname, nsi.PubNet.Port, res.err)
		} else {
			err = res.errorf("%s: failed to %s %s: %v", p.si, c.apiOp, nsi.StringEx(), res.err)
		}
	} else {
		c.nversStr = res.header.Get(apc.HdrNodeVersion) // peer version (not the admin caller's)
		if err = c.checkJoinVer(c.smap, c.bmd); err != nil {
			c.noteRejectedVer()
			status = http.StatusConflict
		} else {
			c.nversParsed, _ = cos.ParseVersion(c.nversStr) // validated by checkJoinVer
		}
	}
	freeCargs(cargs)
	freeCR(res)
	return status, err
}

func (c *clupost) confirmSnode(osi *meta.Snode) (bool, error) {
	p := c.p
	si, err := p._getSI(osi)
	if err != nil {
		return false, err
	}
	return c.nsi.EqNetID(si), nil
}

func (c *clupost) kalive(osi *meta.Snode) (bool, error) {
	p, nsi := c.p, c.nsi

	if !osi.EqNetID(nsi) {
		confirmed := c.confirm.osi
		same := confirmed == osi
		// double check that !same is indeed !same
		if !same && confirmed != nil && c.confirm.smapVer != c.smap.Version {
			same = confirmed.ID() == osi.ID() && confirmed.Type() == osi.Type() &&
				confirmed.SameIncarnation(osi) && confirmed.NetEq(osi) == nil
		}
		if !same {
			return false, fmt.Errorf("%w: %s registration changed while confirming - retry with the next keepalive",
				errKaliveRejected, nsi.StringEx())
		}
		ok, err := c.confirm.ok, c.confirm.err
		if err != nil {
			return false, fmt.Errorf("%w: failed to obtain node info from %s(%s): %v",
				errKaliveRejected, osi.StringEx(), osi.ControlNet.URL, err)
		}
		if !ok {
			return false, fmt.Errorf("%w: duplicate node ID %q (%s, %s)",
				errKaliveRejected, nsi.ID(), osi.StringEx(), nsi.StringEx())
		}
		// (renewal)
		nlog.Warningln(p.String(), "renewing registration (net-info changed)", nsi.StringEx(), "[", osi.NetEq(nsi), "]")
		return true, nil // NOTE: update cluster map
	}

	debug.Func(func() {
		if _newVerifyingKey(osi.VerifyingKey, nsi.VerifyingKey) {
			// self-join accepted but Smap not updated yet (see dispatchSelfJoin)
			nlog.Warningln(p.String(), "keepalive from", nsi.StringEx(), "- new incarnation, not yet in", c.smap.StringEx())
		}
	})

	p.keepalive.heardFrom(nsi.ID())
	return false, nil
}

func (c *clupost) rejectKalive(err error) error {
	if cos.VersionAtLeast(c.nversStr, cmn.Ver5_2) { // introduced isErrKaliveRejected
		return err
	}
	// [backward compatibility] pre-5.2 nodes do not know this error - log instead
	nlog.Errorln(c.p.String(), err)
	return nil
}

func (c *clupost) rereg(osi *meta.Snode) bool {
	p, nsi := c.p, c.nsi

	switch {
	case !p.NodeStarted():
		// early-start: do not optimize this reg
		return true
	case !cos.CryptoEqual(osi.VerifyingKey, nsi.VerifyingKey):
		// keypairs are ephemeral: a restart must renew the Smap entry even when
		// daemon ID, network identity, and flags are otherwise unchanged
		ofp, _ := cos.NodeVerifyingKeyFingerprint(osi.VerifyingKey)
		nfp, _ := cos.NodeVerifyingKeyFingerprint(nsi.VerifyingKey)
		nlog.Warningf("%s: %s(flags %s, fp %q) => %s(flags %s, fp %q) - restarted with a new verifying key",
			p, osi.StringEx(), osi.Fl2S(), ofp, nsi.StringEx(), nsi.Fl2S(), nfp)
		return true
	case !osi.EqNetID(nsi) || osi.Flags != nsi.Flags: // see apc.HdrNodeFlags handling above
		// also ref0417 (ais/earlystart)
		nlog.Warningf("%s: renewing %s(flags %s) => %s(flags %s)", p, osi.StringEx(), osi.Fl2S(), nsi.StringEx(), nsi.Fl2S())
		return true
	default:
		nlog.Infoln(p.String(), "node", nsi.StringEx(), "is already _in_ - nothing to do")
		return false
	}
}

// executes under p.owner.smap lock
func (c *clupost) joinKalive() (msync, added bool, err error) {
	p := c.p
	c.smap = p.owner.smap.get()
	c.bmd = p.owner.bmd.get()
	osi := c.smap.GetNode(c.nsi.ID())
	if err := c.admit(osi); err != nil {
		return false, false, err
	}
	if !c.config.Rebalance.Enabled {
		c.regReq.Flags = c.regReq.Flags.Clear(rebMarkerFlags)
	}
	if osi != nil && osi.Type() != c.nsi.Type() {
		err := fmt.Errorf("unexpected node type: osi=%s, nsi=%s, %s (%t)",
			osi.StringEx(), c.nsi.StringEx(), c.smap.StringEx(), c.apiOp == apc.Keepalive)
		debug.AssertNoErr(err)
		return false, false, err
	}
	if saved := c.regReq.Smap; c.apiOp == apc.SelfJoin && saved != nil && saved.higherSoftVersion(c.smap) {
		if err := c.restoreSoftVersion(); err != nil {
			return false, false, err
		}
		osi = c.smap.GetNode(c.nsi.ID())
	}
	if osi != nil {
		switch {
		case c.apiOp == apc.Keepalive:
			msync, err = c.kalive(osi)
			if err != nil {
				if err = c.rejectKalive(err); err != nil {
					return false, false, err
				}
			}
		case c.regReq.Flags.IsSet(cos.NodeRestarted):
			// new incarnation; a retried join finds the same key in the reloaded Smap
			if len(osi.VerifyingKey) > 0 && len(c.nsi.VerifyingKey) > 0 {
				msync = c.rereg(osi)
			} else {
				msync = true // keyless: cannot tell a retry from a restart
			}
		default:
			msync = c.rereg(osi)
		}
		if !msync && c.smap.SoftVersion != "" && osi.SoftVersion != c.nversStr {
			msync = true
			if cmn.Rom.V(4, cos.ModAIS) {
				nlog.Infof("%s: updating %s software version %q => %q", p, osi.StringEx(), osi.SoftVersion, c.nversStr)
			}
		}
		if !msync {
			c.noteVersion()
			c.setVerHdr()
			return false, false, nil
		}
	}
	if err := c.smap.validateUUID(p.si, c.regReq.Smap, c.nsi.StringEx(), cieSmapUUIDJoin); err != nil {
		return false, false, err
	}
	if c.apiOp == apc.Keepalive {
		// self-join and admin-join already checked via handshake
		if _, err := c.smap.IsDupNet(c.nsi); err != nil {
			if cos.VersionAtLeast(c.nversStr, cmn.Ver5_2) { // introduced isErrKaliveRejected
				return false, false, fmt.Errorf("%w: %v", errKaliveRejected, err)
			}
			// [backward compatibility] pre-5.2 nodes (ditto)
			return false, false, errors.New(p.String() + ": " + err.Error())
		}
	}
	started, starting := p.ClusterStarted(), p.owner.rmd.starting.Load()
	if !started || starting {
		c.joinStartup(started)
		c.noteVersion()
		return false, true, nil
	}
	return true, false, nil
}

// validate node-join under the Smap lock:
// - reject if this proxy is no longer primary
// - absent keepalive: verify join secret (self-joins checked earlier)
// - admin-join: use the peer version obtained by its handshake; join-secret verification is TODO
// - every request, including no-op re-registration: enforce version boundary and Smap/BMD placement
// - primary startup: defer unweighted targets (see startupWeights)
func (c *clupost) admit(osi *meta.Snode) error {
	p, nsi, smap := c.p, c.nsi, c.smap
	if !smap.isPrimary(p.si) {
		return newErrNotPrimary(p.si, smap, "cannot "+c.apiOp+" "+nsi.StringEx())
	}
	if c.regReq.JoinWeight < 0 || (c.regReq.JoinWeight > 0 && !nsi.IsTarget()) {
		return newErrJoinRejected(c.r, fmt.Errorf("invalid requested placement weight %d for %s", c.regReq.JoinWeight, nsi.StringEx()))
	}

	absent := c.apiOp == apc.Keepalive && osi == nil
	if absent {
		if err := c.verifyJoinSecret(); err != nil {
			return err
		}
	}

	if err := c.checkJoinVer(c.smap, c.bmd); err != nil {
		c.noteRejectedVer()
		return cmn.NewErrHTTP(c.r, err, http.StatusConflict)
	}
	weight, err := c.placementWeight(smap)
	if err != nil {
		return newErrJoinRejected(c.r, err)
	}
	c.joinWeight = weight
	if c.apiOp == apc.SelfJoin || c.apiOp == apc.AdminJoin {
		// warn only: an address may have been reused while another node's registration is stale
		if dup, err := smap.IsDupNet(nsi); err != nil {
			nlog.Warningf("%s: %s: %v (conflicting %s flags: %s) - proceeding with admission (see docs/networking.md)",
				p, c.apiOp, err, dup, dup.Fl2S())
		}
	}
	if absent {
		nlog.Warningln(p.String(), "keepalive", nsi.StringEx(), "- adding back to the", smap.StringEx())
	}
	return nil
}

// resolve and validate admission weight without modifying the Smap or joining node
// - Smap assignment wins; otherwise the requested weight
// - primary startup: no mean and no validation (see startupWeights)
func (c *clupost) placementWeight(smap *smapX) (int64, error) {
	if !c.nsi.IsTarget() {
		return 0, nil
	}
	if old := smap.GetTarget(c.nsi.ID()); old != nil && old.PlacementWeight() > 0 {
		return old.PlacementWeight(), nil // primary assignment wins, even after shutdown or crash
	}
	w := c.regReq.JoinWeight
	if c.p.primary().startingUp && !c.p.ClusterStarted() {
		// startup: defer to startupWeights
		return w, nil
	}
	if !smap.IsWeighted() {
		return 0, nil
	}
	if w == 0 {
		w = smap.MeanPlacementWeight()
	}
	weights := make(map[string]int64, len(smap.Tmap)+1)
	for tid, tsi := range smap.Tmap {
		weights[tid] = tsi.PlacementWeight()
	}
	weights[c.nsi.ID()] = w
	if _, err := meta.CheckPlacementWeights(weights); err != nil {
		return 0, fmt.Errorf("cannot admit %s with placement weight %d: %w (check local placement.weight or omit it to use the cluster mean)",
			c.nsi.StringEx(), w, err)
	}
	return w, nil
}

// config may change even when the admitted Smap and BMD are still current
func (c *clupost) recheckJoin(smap *smapX) error {
	bmd := c.p.owner.bmd.get()
	if err := c.checkJoinVer(smap, bmd); err != nil {
		return cmn.NewErrHTTP(nil, err, http.StatusConflict)
	}
	if smap != c.smap {
		if c.apiOp == apc.Keepalive {
			id := c.nsi.ID()
			wasMember := c.smap.GetNode(id) != nil
			isMember := smap.GetNode(id) != nil
			if wasMember != isMember {
				return fmt.Errorf("%w: %s membership changed since admission", errKaliveRejected, c.nsi)
			}
		}
		weight, err := c.placementWeight(smap)
		if err != nil {
			return newErrJoinRejected(nil, err)
		}
		c.joinWeight = weight
	}
	c.smap, c.bmd = smap, bmd
	return nil
}

// record the version of an existing member that fails checkJoinVer (see checkMembersVer, startupWeights)
func (c *clupost) noteRejectedVer() {
	osi := c.smap.GetNode(c.nsi.ID())
	if osi == nil || !osi.SameIncarnation(c.nsi) {
		return
	}
	if parsed, ok := cos.ParseVersion(c.nversStr); ok && cos.VersionAtLeast(c.nversStr, cmn.MinVerNodeJoin) {
		c.p.noteNodeVersion(c.nsi, c.nversStr, parsed)
	} else if versions := c.p.primary().reg.softVers.Load(); versions != nil {
		versions.Delete(c.nsi.ID())
	}
}

// accepted join or slow keepalive, under the Smap lock
func (c *clupost) noteVersion() {
	if c.nversStr != cmn.VersionAIStore {
		pr := c.p.primary()
		if pr.reg.softVers.Load() == nil {
			pr.reg.softVers.Store(&sync.Map{})
			c.p.regSoftVersionHK()
		}
	}
	c.p.noteNodeVersion(c.nsi, c.nversStr, c.nversParsed)
}

// only the primary assigns the wire field, using the admitted version
func (c *clupost) putNode(clone *smapX) *meta.Snode {
	c.nsi.SoftVersion = ""
	if clone.SoftVersion != "" {
		c.nsi.SoftVersion = c.nversStr
	}
	old := clone.putNode(c.nsi, c.flags)
	if c.joinWeight > 0 {
		c.nsi.SetPlacementWeight(c.joinWeight)
	}
	return old
}

// under Smap lock
func (c *clupost) joinStartup(started bool) {
	p := c.p
	clone := c.smap.clone()
	// TODO [feature]: updated *nsi contents (e.g., different network) may not "survive" earlystart merge
	c.osi = c.putNode(clone)
	c.joined = clone
	p.owner.smap.put(clone)

	// - `started` - metasync is fine and expected
	// - `started == false && startingUp == false` - when still starting up but already reconciled the weights
	if started || !p.primary().startingUp {
		actMsgExt := p.newAmsg(c.msg, nil)
		_ = p.metasyncer.sync(revsPair{clone, actMsgExt})
	}
	c.setVerHdr()
}

func (c *clupost) earlyJoinGFN(ctx *smapModifier) error {
	p := c.p
	smap := p.owner.smap.get()
	if !smap.isPrimary(p.si) {
		return newErrNotPrimary(p.si, smap, "cannot "+ctx.msg.Action+" "+ctx.nsi.StringEx())
	}
	if err := p.canRebalance(smap, false /*cleanup mode*/); err != nil {
		if err == errRebalanceDisabled {
			return nil
		}
		return err
	}
	if err := c.recheckJoin(smap); err != nil {
		return err
	}
	if !mustRebalanceJoin(ctx, smap, c.joinWeight) {
		return nil
	}

	// skip the joining ID: its previous endpoint may be gone
	id := ctx.nsi.ID()
	selected := make(meta.Nodes, 0, smap.CountTargets())
	for sid, tsi := range smap.Tmap {
		if sid != id {
			selected = append(selected, tsi)
		}
	}
	return p.notifyEarlyGFN(ctx, smap, id, selected)
}

// a join changes only one target's active membership and weight
func mustRebalanceJoin(ctx *smapModifier, smap *smapX, weight int64) bool {
	id := ctx.nsi.ID()
	old := smap.GetTarget(id)
	wasActive := old != nil && !old.InMaintOrDecomm()
	active := !ctx.flags.IsAnySet(meta.SnodeMaintDecomm)
	switch {
	case wasActive != active:
		return smap.HasActiveTs(id)
	case ctx.interrupted, ctx.restarted:
		if old != nil && len(old.VerifyingKey) > 0 && old.SameIncarnation(ctx.nsi) {
			return false // retried join: this incarnation is already in the Smap (and its rebalance allocated)
		}
		return active || smap.HasActiveTs(id)
	case !active, old.PlacementWeight() == weight:
		return false
	default:
		// admission preserves a positive weight; assigning one to an unweighted
		// target changes placement only if it has active peers
		return smap.HasActiveTs(id)
	}
}

func (c *clupost) mcastJoined() (string, error) {
	p := c.p
	ctx := &smapModifier{
		pre:         c._joinedPre,
		post:        c._joinedPost,
		final:       c._joinedFinal,
		nsi:         c.nsi,
		nversStr:    c.nversStr,
		msg:         c.msg,
		flags:       c.flags,
		interrupted: c.regReq.Flags.IsSet(cos.RebalanceInterrupted),
		restarted:   c.regReq.Flags.IsSet(cos.NodeRestarted),
	}
	if ctx.nsi.IsTarget() {
		if err := c.earlyJoinGFN(ctx); err != nil {
			return "", err
		}
		defer p.stopEarlyGFN(ctx, ctx.nsi.ID())
	}
	if err := p.owner.smap.modify(ctx); err != nil {
		return "", err
	}
	// with rebalance
	if ctx.rmdCtx != nil && ctx.rmdCtx.cur != nil {
		debug.Assert(ctx.rmdCtx.rebID != "")
		return ctx.rmdCtx.rebID, nil // xid
	}

	// Note re markers and state flags:
	// - a restarted target can retain its on-disk marker when rebalance is disabled
	// - fast rejoin clears the marker explicitly
	// - NodeRestarted alert expires after 10h of uptime
	return "", nil
}

// recheck admission under the Smap lock before adding or replacing the node
func (c *clupost) _joinedPre(ctx *smapModifier, clone *smapX) error {
	p := c.p
	if !clone.isPrimary(p.si) {
		return newErrNotPrimary(p.si, clone, fmt.Sprintf("cannot add %s", ctx.nsi))
	}
	if err := c.recheckJoin(ctx.smap); err != nil {
		return err
	}
	ctx.osi = c.putNode(clone)
	if ctx.nsi.IsProxy() {
		clone.staffIC()
	}
	return nil
}

// after saving the Smap, record the node version and prepare any join-triggered RMD under the same lock
func (c *clupost) _joinedPost(ctx *smapModifier, clone *smapX) {
	c.noteVersion()
	p := c.p
	if ctx.nsi.IsProxy() {
		return
	}
	if err := p.canRebalance(ctx.smap, false /*cleanup mode*/); err != nil {
		return
	}
	if !mustRebalanceJoin(ctx, ctx.smap, c.joinWeight) {
		return
	}
	// new RMD
	rmdCtx := &rmdModifier{
		pre: func(_ *rmdModifier, clone *rebMD) {
			clone.TargetIDs = []string{ctx.nsi.ID()}
			clone.inc()
		},
		smapCtx: ctx,
		p:       p,
		wait:    true,
	}
	if _, err := p.owner.rmd.modify(rmdCtx); err != nil {
		debug.AssertNoErr(err)
		return
	}
	ctx.rmdCtx = rmdCtx // smap modifier to reference the rmd one directly
	_rebPost(ctx, clone)
}

// after a join or rejoin, send cluster metadata to the new member and update its peers
func (c *clupost) _joinedFinal(ctx *smapModifier, clone *smapX) {
	p := c.p
	_logPutNode(ctx.nsi, ctx.osi, clone, true /*silent*/)

	var (
		tokens    = p.authn.revokedTokenList()
		bmd       = p.owner.bmd.get()
		etlMD     = p.owner.etl.get()
		actMsgExt = p.newAmsg(ctx.msg, bmd)
		pairs     = make([]revsPair, 0, 6)
	)
	// when targets join as well (redundant?, minor)
	config, err := p.ensureConfigURLs()
	if config == nil /*not updated*/ && err == nil {
		config, err = p.owner.config.get()
	}
	if err != nil {
		nlog.Errorln(err)
		// proceed anyway
	} else if config != nil {
		pairs = append(pairs, revsPair{config, actMsgExt})
	}

	pairs = append(pairs, revsPair{clone, actMsgExt}, revsPair{bmd, actMsgExt})
	if etlMD != nil && etlMD.version() > 0 {
		pairs = append(pairs, revsPair{etlMD, actMsgExt})
	}

	reb := ctx.rmdCtx != nil && ctx.rmdCtx.rebID != ""
	if reb {
		debug.AssertFunc(func() bool { return ctx.rmdCtx.prev.version() < ctx.rmdCtx.cur.version() })
		actMsgExt.UUID = ctx.rmdCtx.rebID
		pairs = append(pairs, revsPair{ctx.rmdCtx.cur, actMsgExt})
	} else if !c.confirm.fastRejoined {
		// replicate RMD across (existing nodes will drop it upon version comparison)
		rmd := p.owner.rmd.get()
		pairs = append(pairs, revsPair{rmd, actMsgExt})
	}

	if tokens != nil {
		pairs = append(pairs, revsPair{tokens, actMsgExt})
	}
	_ = p.metasyncer.sync(pairs...)
	p.syncNewICOwners(ctx.smap, clone)
}

func _logPutNode(nsi, old *meta.Snode, smap *smapX, silent bool) {
	if nsi.IsProxy() && nsi.Flags.IsSet(meta.SnodeNonElectable) {
		nlog.Warningln(nsi.String(), "won't be electable")
	}
	if old != nil {
		nlog.Warningln("same ID", old.StringEx(), "vs (joining)", nsi.StringEx(), "->", smap.StringEx())
		return
	}
	if nsi.IsTarget() {
		if w := nsi.PlacementWeight(); w > 0 {
			nlog.Infoln("joining", nsi.StringEx(), "placement weight:", w)
		}
	}
	if !silent {
		nlog.Infoln("joined", nsi.String(), "->", smap.StringEx())
	}
}

func _newVerifyingKey(o, n []byte) bool {
	return len(o) != 0 && len(n) != 0 && !cos.CryptoEqual(o, n)
}
