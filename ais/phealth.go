// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
)

type phealth struct {
	p *proxy
	w http.ResponseWriter
	r *http.Request

	op               string // node state (cii), rebalance readiness (prr), or ping (default)
	requirePrimary   bool
	startupReadiness bool // internal startup probe (see startupPoll)
}

// +gen:endpoint GET /v1/health[apc.QparamHealthReadiness=bool,apc.QparamPrimaryReadyReb=bool]
// probe liveness, external readiness, or primary rebalance readiness
func (p *proxy) healthHandler(w http.ResponseWriter, r *http.Request) {
	if !p.NodeStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	p.uptime2hdr(w.Header())

	c := phealth{p: p, w: w, r: r}
	if r.URL.RawQuery == "" {
		c.ping()
		return
	}
	if err := c.parse(); err != nil {
		p.writeErr(w, r, err)
		return
	}
	c.dispatch()
}

func (c *phealth) parse() error {
	var (
		query          = c.r.URL.Query()
		checkRebalance = cos.IsParseBool(query.Get(apc.QparamPrimaryReadyReb))

		// internal: bootstrap, election, and discovery (not public probe options)
		nodeState  = cos.IsParseBool(query.Get(apc.QparamClusterInfo))
		primaryCii = cos.IsParseBool(query.Get(apc.QparamPrimaryCii))
		askPrimary = cos.IsParseBool(query.Get(apc.QparamAskPrimary))
	)
	if primaryCii && (nodeState || askPrimary) {
		return fmt.Errorf("invalid query: %q implies (%q + %q); the explicit form must not be combined",
			apc.QparamPrimaryCii, apc.QparamClusterInfo, apc.QparamAskPrimary)
	}
	if checkRebalance && (nodeState || primaryCii) {
		return fmt.Errorf("invalid query: %q cannot be combined with %q or %q",
			apc.QparamPrimaryReadyReb, apc.QparamClusterInfo, apc.QparamPrimaryCii)
	}

	switch {
	case nodeState || primaryCii:
		c.op = apc.QparamClusterInfo
	case checkRebalance:
		c.op = apc.QparamPrimaryReadyReb
	}
	c.requirePrimary = askPrimary || primaryCii
	c.startupReadiness = c.requirePrimary && cos.IsParseBool(query.Get(apc.QparamHealthReadiness))
	return nil
}

func (c *phealth) dispatch() {
	switch c.op {
	case apc.QparamClusterInfo:
		c.nodeState()
	case apc.QparamPrimaryReadyReb:
		c.rebalance()
	default:
		c.ping()
	}
}

func (c *phealth) ping() {
	p, w, r := c.p, c.w, c.r
	if _reqNet(r) != reqNetCtrl {
		c.external()
		return
	}
	smap := p.owner.smap.get()
	// signal only, before admission: the sender may no longer be in our Smap
	if sname := c.primaryConflict(smap); sname != "" {
		p.writeErr(w, r, newErrPrimaryConflict(r, p.String(), sname))
		return
	}
	if ecode, err := p.checkIntra(r, smap, false /*only primary*/); err != nil {
		if c.requirePrimary {
			p.writeErr(w, r, err, ecode)
			return
		}
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Warningln("[health]", p.String(), "rejected intra-control request:", err)
		}
		w.WriteHeader(http.StatusOK) // liveness only
		return
	}
	c.heardFrom(smap)
	if c.validate(smap) {
		w.WriteHeader(http.StatusOK)
	}
}

// two distinct proxies claim to be primary, regardless of Smap versions; return the other one's name
// TODO: prevent an isolated primary from removing everybody else from its Smap
func (c *phealth) primaryConflict(smap *smapX) string {
	if c.r.URL.RawQuery != "" || !cos.IsParseBool(c.r.Header.Get(apc.HdrSenderIsPrimary)) {
		return ""
	}
	if !c.p.ClusterStarted() || !smap.isPrimary(c.p.si) {
		return ""
	}
	sid, sname, prefix, err := c.p.parseSenderHdrs(c.r.Header)
	if err != nil || prefix != meta.PnamePrefix || sid == c.p.SID() {
		return ""
	}
	return sname
}

func (c *phealth) external() {
	p, w, r := c.p, c.w, c.r
	// the constant includes "=true"
	isReadiness := strings.Contains(r.URL.RawQuery, apc.QparamHealthReady)
	if cmn.Rom.V(5, cos.ModKalive) {
		nlog.Infoln(p.String(), "external health-probe:", r.RemoteAddr, isReadiness, "[", r.URL.RawQuery, "]")
	}
	if isReadiness && !p.isReady() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// bootstrap and discovery may precede admission and a valid Smap
func (c *phealth) nodeState() {
	p := c.p
	if c.requirePrimary && !c.validate(p.owner.smap.get()) {
		return
	}
	nsti := &cos.NodeStateInfo{}
	p.fillNsti(nsti)
	p.writeJSON(c.w, c.r, nsti, "cluster-info")
}

func (c *phealth) rebalance() {
	p, w, r := c.p, c.w, c.r
	smap := p.owner.smap.get()
	if _reqNet(r) == reqNetCtrl {
		if ecode, err := p.checkIntra(r, smap, false /*only primary*/); err != nil {
			p.writeErr(w, r, err, ecode)
			return
		}
		c.heardFrom(smap)
	}
	if !c.validate(smap) {
		return
	}
	if !smap.isPrimary(p.si) {
		if !p.forwardCP(w, r, nil /*msg*/, "health(prr)") {
			p.writeErrMsg(w, r, "failing to forward health(prr) => primary", http.StatusServiceUnavailable)
		}
		return
	}
	if err := p.pready(smap, true); err != nil {
		if cmn.Rom.V(5, cos.ModAIS) {
			p.writeErr(w, r, err, http.StatusServiceUnavailable)
		} else {
			p.writeErr(w, r, err, http.StatusServiceUnavailable, Silent)
		}
		return
	}
	w.WriteHeader(http.StatusOK)
}

// count admitted intra-control request as keepalive (compare with htrun.call):
// - primary tracks all other proxies
// - non-primary tracks only the primary
func (c *phealth) heardFrom(smap *smapX) {
	psi := smap.GetProxy(c.r.Header.Get(apc.HdrSenderID))
	if psi != nil && (smap.isPrimary(c.p.si) || smap.isPrimary(psi)) {
		c.p.keepalive.heardFrom(psi.ID())
	}
}

// validate local Smap and responder role; upon failure, write the response
func (c *phealth) validate(smap *smapX) bool {
	p, w, r := c.p, c.w, c.r
	if err := smap.validate(); err != nil {
		if !p.ClusterStarted() {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			p.writeErr(w, r, err, http.StatusServiceUnavailable)
		}
		return false
	}

	senderID := r.Header.Get(apc.HdrSenderID)
	if !smap.isPrimary(p.si) {
		if !p.ClusterStarted() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return false
		}
		if c.requirePrimary {
			p.writeErrf(w, r, "%s (non-primary): misdirected health-of-primary request from %q, %s",
				p, senderID, smap.StringEx())
			return false
		}
		return true
	}
	if c.startupReadiness && smap.GetNode(senderID) != nil && !p.weightsReady(smap, r.Header.Get(apc.HdrSenderSmapVer)) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return false
	}
	return true
}

// startup readiness when placement weights are involved (otherwise, a no-op):
// - pending: wait for the primary to reconcile weights
// - reconciled: wait for the starting node to hold the reconciled Smap (or newer)
func (p *proxy) weightsReady(smap *smapX, senderSmapVer string) bool {
	wver := p.primary().wver.Load()
	if wver == 0 && !smap.IsWeighted() {
		return true
	}
	if wver <= 0 {
		if !p.ClusterStarted() {
			return false // pending
		}
		// may have been reconciled in the meantime; otherwise, not reconciled by this primary (e.g., elected later)
		if wver = p.primary().wver.Load(); wver <= 0 {
			return true
		}
	}
	v, err := strconv.ParseInt(senderSmapVer, 10, 64)
	return err == nil && v >= wver
}
