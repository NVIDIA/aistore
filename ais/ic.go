// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/xact"

	jsoniter "github.com/json-iterator/go"
)

// Information Center (IC) is a group of proxies that take care of ownership of
// (Job, Task, eXtended action) entities. IC manages their lifecycle and monitors
// status. When a job, task or xaction is created, it gets registered with all IC
// members. Henceforth, IC acts as information source as far as status (running,
// aborted, finished), progress, and statistics.
//
// Non-IC AIS proxies, on the other hand, reverse-proxy all corresponding requests to
// one (anyone) of the IC (proxy) members.

const (
	// Implies equal ownership by all IC members and applies to all async ops
	// that have no associated cache other than start/end timestamps and stats counters
	// (case in point: list/query-objects that MAY be cached, etc.)
	equalIC = "\x00"
)

type (
	regIC struct {
		nl    nl.Listener
		smap  *smapX
		query url.Values
	}

	xactRegMsg struct {
		UUID string   `json:"uuid"`
		Kind string   `json:"kind"`
		Srcs []string `json:"srcs"` // list of daemonIDs
	}

	icBundle struct {
		Smap         *smapX              `json:"smap"`
		OwnershipTbl jsoniter.RawMessage `json:"ownership_table"`
	}

	ic struct {
		p *proxy
	}
)

func (ic *ic) init(p *proxy) {
	ic.p = p
}

// return true if self is an active IC member
func (ic *ic) isMember(smap *smapX) bool {
	return smap.IsIC(ic.p.si) && !smap.InMaintOrDecomm(ic.p.SID())
}

func (ic *ic) reverseToOwner(w http.ResponseWriter, r *http.Request, uuid string, msg any) (reversedOrFailed bool) {
	retry := true
begin:
	var (
		smap          = ic.p.owner.smap.get()
		selfIC        = ic.isMember(smap)
		owner, exists = ic.p.notifs.getOwner(uuid)
		psi           *meta.Snode
	)
	if exists {
		goto outer
	}
	if selfIC {
		if !exists && !retry {
			err := cos.NewErrNotFoundFmt(ic.p.si, "x-[%s]", uuid)
			ic.p.writeErr(w, r, err, http.StatusNotFound, Silent)
			return true
		}
		if retry {
			withRetry(cmn.Rom.CplaneOperation(), func() bool {
				owner, exists = ic.p.notifs.getOwner(uuid)
				return exists
			})
			if !exists {
				retry = false
				_ = ic.syncICBundle() // TODO handle error
				goto begin
			}
		}
	} else {
		hrwOwner, err := smap.HrwIC(uuid)
		if err != nil {
			ic.p.writeErr(w, r, err, http.StatusInternalServerError)
			return true
		}
		owner = hrwOwner.ID()
	}
outer:
	switch owner {
	case "": // not owned
		return false
	case equalIC:
		if selfIC {
			return false
		}
		fallthrough
	default: // cached + owned
		psi = smap.GetProxy(owner)
		if psi == nil || !smap.IsIC(psi) || psi.InMaintOrDecomm() {
			var err error
			if psi, err = smap.HrwIC(uuid); err != nil {
				ic.p.writeErr(w, r, err, http.StatusInternalServerError)
				return true
			}
			owner = psi.ID()
		}
		debug.Func(func() { debug.Assertf(smap.IsIC(psi), "%s, %s", psi, smap.StrIC(ic.p.si)) })
	}
	if owner == ic.p.SID() {
		return false
	}
	// otherwise, hand it over
	if msg != nil {
		body := cos.MustMarshal(msg)
		r.ContentLength = int64(len(body))
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	ic.p.reverseNodeRequest(w, r, smap, psi)
	return true
}

// relay to an IC member; return false if self is one (for relay paths, see ais/prxrev.go)
// - always reverse-proxy: clients drop Authorization when redirected to a different host
// - never relay twice, e.g., when the sender and this proxy have different Smaps
func (ic *ic) reverseToIC(w http.ResponseWriter, r *http.Request, msg *xact.QueryMsg) (reversedOrFailed bool) {
	smap := ic.p.owner.smap.get()
	if ic.isMember(smap) {
		return false
	}
	if !reqIsPub(r) {
		if withRetry(cmn.Rom.CplaneOperation(), func() bool { return ic.isMember(ic.p.owner.smap.get()) }) {
			return false
		}
		ic.p.writeErrStatusf(w, r, http.StatusServiceUnavailable, "%s: not an IC member", ic.p.si)
		return true
	}
	psi, err := smap.HrwIC(ic.p.SID())
	if err != nil {
		ic.p.writeErr(w, r, err, http.StatusServiceUnavailable)
		return true
	}
	setBufferedBody(r, cos.MustMarshal(msg))
	ic.p.reverseNodeRequest(w, r, smap, psi)
	return true
}

func (ic *ic) xstatusAll(w http.ResponseWriter, r *http.Request, query url.Values) {
	if !ic.p.ClusterStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	msg := &xact.QueryMsg{}
	if err := cmn.ReadJSON(w, r, msg); err != nil {
		return
	}
	if kind, _ := xact.GetKindName(msg.Kind); kind != "" {
		msg.Kind = kind
	}
	if ic.reverseToIC(w, r, msg) {
		return
	}
	flt := nlFilter{ID: msg.ID, Kind: msg.Kind, Bck: (*meta.Bck)(&msg.Bck), OnlyRunning: msg.OnlyRunning}

	var (
		vec nl.StatusVec
		nls = ic.p.notifs.findAll(flt)
	)
	if cos.IsParseBool(query.Get(apc.QparamForce)) {
		// (force just-in-time)
		// for each args-selected xaction:
		// check if any of the targets delayed updating the corresponding status,
		// and query those targets directly
		var (
			config   = cmn.GCO.Get()
			interval = config.Periodic.NotifTime.D()
		)
		for _, nl := range nls {
			ic.p.notifs.bcastGetStats(nl, interval)
			status := nl.Status()
			if err := nl.Err(); err != nil {
				status.ErrMsg = err.Error()
			}
			vec = append(vec, *status)
		}
	} else {
		for _, nl := range nls {
			vec = append(vec, *nl.Status())
		}
	}
	b := cos.MustMarshal(vec)
	w.Header().Set(cos.HdrContentLength, strconv.Itoa(len(b)))
	w.Write(b)
}

func (ic *ic) xstatusOne(w http.ResponseWriter, r *http.Request) {
	if !ic.p.ClusterStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	var (
		nl  nl.Listener
		bck *meta.Bck
		msg = &xact.QueryMsg{}
	)
	if err := cmn.ReadJSON(w, r, msg); err != nil {
		return
	}
	msg.Kind, _ = xact.GetKindName(msg.Kind) // display name => kind
	if msg.ID == "" && msg.Kind == "" {
		ic.p.writeErrStatusf(w, r, http.StatusBadRequest, "invalid %s", msg)
		return
	}

	// for queries of the type {Kind: apc.ActRebalance}
	if msg.ID == "" && ic.reverseToIC(w, r, msg) {
		return
	}
	if msg.ID != "" && ic.reverseToOwner(w, r, msg.ID, msg) {
		return
	}

	if msg.Bck.Name != "" {
		bck = meta.CloneBck(&msg.Bck)
		if err := bck.Init(ic.p.owner.bmd); err != nil {
			ic.p.writeErr(w, r, err, http.StatusNotFound, Silent)
			return
		}
	}
	flt := nlFilter{ID: msg.ID, Kind: msg.Kind, Bck: bck, OnlyRunning: msg.OnlyRunning}
	withRetry(cmn.Rom.CplaneOperation(), func() bool {
		nl = ic.p.notifs.find(flt)
		return nl != nil
	})
	if nl == nil {
		smap := ic.p.owner.smap.get()
		s := "nl [" + smap.StrIC(ic.p.si) + ", " + msg.String() + "]"
		err := cos.NewErrNotFound(ic.p, s)
		ic.p.writeErr(w, r, err, http.StatusNotFound, Silent)
		return
	}

	if msg.Kind != "" && nl.Kind() != msg.Kind {
		ic.p.writeErrf(w, r, "kind mismatch: %s, expected kind=%s", msg, nl.Kind())
		return
	}

	// refresh NotifStatus
	var (
		config   = cmn.GCO.Get()
		interval = config.Periodic.NotifTime.D()
	)
	ic.p.notifs.bcastGetStats(nl, interval)

	status := nl.Status()
	if err := nl.Err(); err != nil {
		status.ErrMsg = err.Error()
	}
	b := cos.MustMarshal(status) // TODO: include stats, e.g., progress when ready
	w.Header().Set(cos.HdrContentLength, strconv.Itoa(len(b)))
	w.Write(b)
}

// verb /v1/ic
func (ic *ic) handler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		ic.handleGet(w, r)
	case http.MethodPost:
		ic.handlePost(w, r)
	default:
		debug.Assert(false)
	}
}

// GET /v1/ic
func (ic *ic) handleGet(w http.ResponseWriter, r *http.Request) {
	var (
		smap = ic.p.owner.smap.get()
		what = r.URL.Query().Get(apc.QparamWhat)
	)
	if !smap.IsIC(ic.p.si) {
		ic.p.writeErrf(w, r, "%s: not an IC member", ic.p.si)
		return
	}

	switch what {
	case apc.WhatICBundle:
		bundle := icBundle{Smap: smap, OwnershipTbl: cos.MustMarshal(&ic.p.notifs)}
		ic.p.writeJSON(w, r, bundle, what)
	default:
		ic.p.writeErrf(w, r, fmtUnknownQue, what)
	}
}

// POST /v1/ic
func (ic *ic) handlePost(w http.ResponseWriter, r *http.Request) {
	var (
		smap = ic.p.owner.smap.get()
		msg  = &actMsgExt{}
	)
	if err := cmn.ReadJSON(w, r, msg); err != nil {
		return
	}
	if !smap.IsIC(ic.p.si) {
		if !withRetry(cmn.Rom.CplaneOperation(), func() bool {
			smap = ic.p.owner.smap.get()
			return smap.IsIC(ic.p.si)
		}) {
			ic.p.writeErrf(w, r, "%s: not an IC member", ic.p.si)
			return
		}
	}

	switch msg.Action {
	case apc.ActMergeOwnershipTbl:
		if err := cos.MorphMarshal(msg.Value, &ic.p.notifs); err != nil {
			ic.p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, ic.p.si, msg.Action, msg.Value, err)
			return
		}
	case apc.ActListenToNotif:
		nlMsg := &notifListenMsg{}
		if err := cos.MorphMarshal(msg.Value, nlMsg); err != nil {
			ic.p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, ic.p.si, msg.Action, msg.Value, err)
			return
		}
		if err := ic.p.notifs.add(nlMsg.nl); err != nil {
			ic.p.writeErr(w, r, err)
			return
		}
	case apc.ActRegGlobalXaction:
		var (
			regMsg     = &xactRegMsg{}
			tmap       meta.NodeMap
			senderSver = r.Header.Get(apc.HdrSenderSmapVer)
			err        error
		)
		if err = cos.MorphMarshal(msg.Value, regMsg); err != nil {
			ic.p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, ic.p.si, msg.Action, msg.Value, err)
			return
		}
		debug.Assert(len(regMsg.Srcs) != 0)
		withRetry(cmn.Rom.CplaneOperation(), func() bool {
			smap = ic.p.owner.smap.get()
			tmap, err = smap.NewTmap(regMsg.Srcs)
			return err == nil && senderSver == smap.vstr
		})
		if err != nil {
			ic.p.writeErrStatusf(w, r, http.StatusNotFound, "%s: failed to %q: %v", ic.p, msg.Action, err)
			return
		}
		nl := xact.NewXactNL(regMsg.UUID, regMsg.Kind, &smap.Smap, tmap)
		if err = ic.p.notifs.add(nl); err != nil {
			ic.p.writeErr(w, r, err)
			return
		}
	default:
		ic.p.writeErrAct(w, r, msg.Action)
	}
}

func (ic *ic) registerEqual(a regIC) {
	if a.query != nil {
		a.query.Set(apc.QparamNotifyMe, equalIC)
	}
	if a.smap.IsIC(ic.p.si) {
		err := ic.p.notifs.add(a.nl)
		debug.AssertNoErr(err)
	}
	if a.smap.ICCount() > 1 {
		ic.bcastListenIC(a.nl)
	}
}

func (ic *ic) bcastListenIC(nl nl.Listener) {
	var (
		actMsg = apc.ActMsg{Action: apc.ActListenToNotif, Value: newNLMsg(nl)}
		msg    = ic.p.newAmsg(&actMsg, nil)
	)
	ic.p.bcastAsyncIC(msg)
}

func (ic *ic) sendOwnershipTbl(si *meta.Snode, smap *smapX) error {
	if ic.p.notifs.size() == 0 {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Infof("%s: notifs empty, not sending to %s", ic.p, si)
		}
		return nil
	}
	msg := ic.p.newAmsgActVal(apc.ActMergeOwnershipTbl, &ic.p.notifs)
	cargs := allocCargs()
	{
		cargs.si = si
		cargs.req = cmn.HreqArgs{Method: http.MethodPost, Path: apc.URLPathIC.S, Body: cos.MustMarshal(msg)}
		cargs.timeout = cmn.Rom.CplaneOperation()
	}
	res := ic.p.call(cargs, smap)
	freeCargs(cargs)
	return res.err
}

// sync ownership table; TODO: review control flows and revisit impl.
func (ic *ic) syncICBundle() error {
	smap := ic.p.owner.smap.get()
	si := ic.p.si
	for _, psi := range smap.Pmap {
		if smap.IsIC(psi) && !psi.InMaintOrDecomm() && psi.ID() != si.ID() {
			si = psi
			break
		}
	}

	if si.EqNetID(ic.p.si) {
		return nil
	}
	cargs := allocCargs()
	{
		cargs.si = si
		cargs.req = cmn.HreqArgs{
			Method: http.MethodGet,
			Path:   apc.URLPathIC.S,
			Query:  url.Values{apc.QparamWhat: []string{apc.WhatICBundle}},
		}
		cargs.timeout = cmn.Rom.CplaneOperation()
		cargs.cresv = cresjGeneric[icBundle]{}
	}
	res := ic.p.call(cargs, smap)
	freeCargs(cargs)
	if res.err != nil {
		return res.err
	}

	bundle := res.v.(*icBundle)
	debug.Func(func() {
		debug.Assertf(smap.UUID == bundle.Smap.UUID, "%s vs %s", smap.StringEx(), bundle.Smap.StringEx())
	})

	if err := ic.p.owner.smap.synchronize(ic.p.si, bundle.Smap, nil /*ms payload*/, ic.p.htrun.smapUpdatedCB); err != nil {
		if !isErrDowngrade(err) {
			nlog.Errorln(cmn.NewErrFailedTo(ic.p, "sync", bundle.Smap, err))
		}
	} else {
		smap = ic.p.owner.smap.get()
		nlog.Infof("%s: synch %s", ic.p, smap)
	}

	if !smap.IsIC(ic.p.si) {
		return nil
	}
	if err := cos.JSON.Unmarshal(bundle.OwnershipTbl, &ic.p.notifs); err != nil {
		return fmt.Errorf(cmn.FmtErrUnmarshal, ic.p, "ownership table", cos.BHead(bundle.OwnershipTbl), err)
	}
	return nil
}
