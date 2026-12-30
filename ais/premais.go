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
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
)

// remote AIS clusters (remais):
// - target: records the applied config version even if some remotes were offline (see AISbp.Apply)
// - proxy: checks configured aliases and merges target replies at the same version
//
// TODO:
// * URL change under an existing alias (persistent set-config) skips refresh on every node:
//   - EqualRemAIS compares aliases and ignores their URL lists
//   - once fixed: reverseRemAis (the UUID path) to check cached URL as well
// * removing (via set-config) the ais backend key leaves proxy caches stale:
//   - t.remaisConfig installs an empty backend without recording the config version
// * retry remotes skipped by the target at startup without waiting for a restart or config change

const (
	remaisRetries    = 7 // max number of attempts (see remaisPoll)
	remaisMaxTargets = 3 // max number of targets to query per attempt
)

type (
	remaisCache struct {
		old []*meta.RemAis // to facilitate a2u resolution (and, therefore, offline access)
		meta.RemAisVec
		mu      sync.RWMutex
		in      atomic.Bool
		partial atomic.Bool  // some of the configured remote clusters are missing
		at      atomic.Int64 // last adoption of a newer version or retry of a partial cache
		want    int64        // newest requested backend config version, protected by mu
	}
	// exponential backoff capped at cplane-operation, except for the initial startup delay
	remaisPoll struct {
		sleep    time.Duration // next sleep
		maxsleep time.Duration
		i        int // current attempt, 1-based
	}
)

//
// attach, detach
//

func (p *proxy) actRemAis(w http.ResponseWriter, r *http.Request, action string, query url.Values) {
	what := query.Get(apc.QparamWhat)
	if what != apc.WhatRemoteAIS {
		p.writeErr(w, r, fmt.Errorf(fmtUnknownQue, what))
		return
	}
	if !p.ClusterStarted() {
		const fmerr = "(config-backends modifying) remote cluster: (%t, %s)"
		var timeout time.Duration
		for {
			time.Sleep(cmn.Rom.MaxKeepalive())
			timeout += cmn.Rom.MaxKeepalive()
			config := cmn.GCO.Get()
			if p.ClusterStarted() {
				break
			}
			if timeout > config.Timeout.Startup.D()/2 {
				p.writeErr(w, r, fmt.Errorf("%s: failed to attach "+fmerr, p, p.ClusterStarted(), config))
				return
			}
			nlog.Errorf("%s: waiting to attach "+fmerr, p, p.ClusterStarted(), config)
		}
	}
	ctx := &configModifier{
		pre:   p._remaisConf,
		final: p._syncConfFinal,
		msg:   &apc.ActMsg{Action: action},
		query: query,
		hdr:   r.Header,
		wait:  true,
	}
	if _, err := p.modifyConfig(ctx); err != nil {
		p.writeErr(w, r, err)
	}
}

// on attach/detach, add or remove the remote alias in the AIS backend config
func (p *proxy) _remaisConf(ctx *configModifier, config *globalConfig) (bool, error) {
	var (
		aisConf cmn.BackendConfAIS
		action  = ctx.msg.Action
		v       = config.Backend.Get(apc.AIS)
	)
	if v == nil {
		if action == apc.ActDetachRemAis {
			return false, fmt.Errorf("%s: remote cluster config is empty", p.si)
		}
		aisConf = make(cmn.BackendConfAIS)
	} else {
		aisConf = cmn.BackendConfAIS{}
		cos.MustMorphMarshal(v, &aisConf)
	}

	alias := ctx.hdr.Get(apc.HdrRemAisAlias)
	if action == apc.ActDetachRemAis {
		if _, ok := aisConf[alias]; !ok {
			return false,
				cmn.NewErrFailedTo(p, action, "remote cluster", errors.New("not found"), http.StatusNotFound)
		}
		delete(aisConf, alias)
		if len(aisConf) == 0 {
			aisConf = nil // unconfigure
		}
	} else {
		debug.Assert(action == apc.ActAttachRemAis)
		u := ctx.hdr.Get(apc.HdrRemAisURL)
		detail := fmt.Sprintf("remote cluster [alias %s => %v]", alias, u)

		// validation rules:
		// rule #1: no two remote ais clusters can share the same alias (TODO: allow configuring multiple URLs per)
		for a, urls := range aisConf {
			if a != alias {
				continue
			}
			errmsg := fmt.Sprintf("%s: %s is already attached", p.si, detail)
			if !slices.Contains(urls, u) {
				return false, errors.New(errmsg)
			}
			nlog.Warningln(errmsg + " - proceeding anyway")
		}
		// rule #2: aliases and UUIDs are two distinct non-overlapping sets
		p.remais.mu.RLock()
		for _, remais := range p.remais.A {
			if alias == remais.UUID {
				p.remais.mu.RUnlock()
				return false, fmt.Errorf("%s: alias %q cannot be equal UUID of an already attached cluster [%s => %s]",
					p.si, alias, remais.Alias, remais.UUID)
			}
		}
		p.remais.mu.RUnlock()

		parsed, err := url.ParseRequestURI(u)
		if err != nil {
			return false, cmn.NewErrFailedTo(p, action, detail, err)
		}
		if parsed.Scheme != "http" && parsed.Scheme != "https" {
			return false, cmn.NewErrFailedTo(p, action, detail, errors.New("invalid URL scheme"))
		}
		nlog.Infof("%s: %s %s", p, action, detail)
		aisConf[alias] = []string{u}
	}
	config.Backend.Set(apc.AIS, aisConf)

	return true, nil
}

//
// resolve
//

func (p *proxy) a2u(aliasOrUUID string) string {
	p.remais.mu.RLock()
	for _, remais := range p.remais.A {
		if aliasOrUUID == remais.Alias || aliasOrUUID == remais.UUID {
			p.remais.mu.RUnlock()
			return remais.UUID
		}
	}
	l := len(p.remais.old)
	for i := l - 1; i >= 0; i-- {
		remais := p.remais.old[i]
		if aliasOrUUID == remais.Alias || aliasOrUUID == remais.UUID {
			p.remais.mu.RUnlock()
			return remais.UUID
		}
	}
	p.remais.mu.RUnlock()
	return aliasOrUUID
}

// a restarted proxy may see its first remote bucket long after startup
// (cached listings cannot fall back to a remote HEAD)
func (p *proxy) remaisVersionFixup() bool {
	if p.remais.partial.Load() {
		p._remaisComplete()
		return true
	}
	// TODO: synchronize the unlocked reads of remais.Ver here and in reverseRemAis
	if p.remais.Ver != 0 {
		return true
	}
	var ver int64
	p.remais.mu.RLock()
	ver = p.remais.Ver
	p.remais.mu.RUnlock()
	if ver != 0 {
		return true
	}

	config := cmn.GCO.Get()
	if !p.ClusterStarted() {
		return false
	}
	conf := config.Backend.Get(apc.AIS)
	if conf == nil {
		return false
	}
	aisConf, ok := conf.(cmn.BackendConfAIS)
	debug.Assertf(ok, "aisConf %T", conf)
	if !ok || len(aisConf) == 0 {
		return false
	}

	nlog.Infoln(p.String(), "remais fixup after restart")
	p.remaisRefreshOnce(&config.ClusterConfig)
	// allow for one _remaisQuery (a background refresh may still be in backoff)
	p._remaisWait(2 * config.Timeout.MaxKeepalive.D())
	return true
}

// retry partial cache at most once per max-keepalive
func (p *proxy) _remaisComplete() {
	at, now := p.remais.at.Load(), mono.NanoTime()
	if time.Duration(now-at) < cmn.Rom.MaxKeepalive() || !p.remais.at.CAS(at, now) {
		return
	}
	p.remaisRefreshOnce(&cmn.GCO.Get().ClusterConfig)
}

// wait for a concurrent refresh, if any, to populate the cache
func (p *proxy) _remaisWait(timeout time.Duration) {
	for total := time.Duration(0); total < timeout && p.remais.in.Load(); total += cos.PollSleepShort {
		p.remais.mu.RLock()
		ver := p.remais.Ver
		p.remais.mu.RUnlock()
		if ver != 0 {
			return
		}
		time.Sleep(cos.PollSleepShort)
	}
}

//
// query
//

func (p *proxy) getRemAisVec(refresh bool) (*meta.RemAisVec, error) {
	smap := p.owner.smap.get()
	si, err := smap.GetRandTarget()
	if err != nil {
		return nil, err
	}
	return p._getRemAisVec(si, smap, refresh)
}

func (p *proxy) _getRemAisVec(si *meta.Snode, smap *smapX, refresh bool) (*meta.RemAisVec, error) {
	q := url.Values{apc.QparamWhat: []string{apc.WhatRemoteAIS}}
	if refresh {
		q[apc.QparamClusterInfo] = []string{"true"} // handshake to check connectivity and get remote Smap
	}
	cargs := allocCargs()
	{
		cargs.si = si
		cargs.req = cmn.HreqArgs{
			Method: http.MethodGet,
			Path:   apc.URLPathDae.S,
			Query:  q,
		}
		cargs.timeout = cmn.Rom.MaxKeepalive()
		cargs.cresv = cresjGeneric[meta.RemAisVec]{}
	}
	var (
		v   *meta.RemAisVec
		res = p.call(cargs, smap)
		err = res.toErr()
	)
	if err == nil {
		v = res.v.(*meta.RemAisVec)
	}
	freeCargs(cargs)
	freeCR(res)
	return v, err
}

// query active targets one at a time
// - take the first complete reply at or above minVer
// - otherwise, keep the newest partial reply and merge only at the same version
// - start no new call after max-keepalive (each call can take another max-keepalive)
func (p *proxy) _remaisQuery(minVer int64) (best *meta.RemAisVec, partial bool, err error) {
	var (
		cnt     int
		smap    = p.owner.smap.get()
		started = mono.NanoTime()
	)
	for _, si := range smap.Tmap {
		if si.InMaintOrDecomm() {
			continue
		}
		all, e := p._getRemAisVec(si, smap, false /*refresh*/)
		switch {
		case e != nil:
			err = e
		case all.Ver >= minVer && hasAllRemais(all):
			return all, false, nil
		case best == nil || all.Ver > best.Ver:
			best = all
		case all.Ver == best.Ver:
			mergeRemais(best, all)
			if best.Ver >= minVer && hasAllRemais(best) {
				return best, false, nil
			}
		}
		cnt++
		if cnt >= remaisMaxTargets || mono.Since(started) > cmn.Rom.MaxKeepalive() {
			break
		}
	}
	if best != nil {
		return best, true, nil
	}
	if cnt == 0 {
		err = cmn.NewErrNoNodes(apc.Target, len(smap.Tmap))
	}
	return nil, false, err
}

// add missing (UUID, alias) pairs; the versions must be the same
func mergeRemais(to, from *meta.RemAisVec) {
	debug.Assert(to.Ver == from.Ver, to.Ver, " vs ", from.Ver)
	for _, a := range from.A {
		if !slices.ContainsFunc(to.A, func(b *meta.RemAis) bool { return a.UUID == b.UUID && a.Alias == b.Alias }) {
			to.A = append(to.A, a)
		}
	}
}

// check for all configured remote clusters
// (a target that could not reach one of them at startup does not have it)
func hasAllRemais(all *meta.RemAisVec) bool {
	aisConf, ok := cmn.GCO.Get().Backend.Get(apc.AIS).(cmn.BackendConfAIS)
	if !ok {
		return true
	}
	for alias := range aisConf {
		if !slices.ContainsFunc(all.A, func(a *meta.RemAis) bool { return a.Alias == alias || a.UUID == alias }) {
			return false
		}
	}
	return true
}

// broadcast to get remote clusters as currently seen by each node, self included
func (p *proxy) qcluRemais(w http.ResponseWriter, r *http.Request, what string) {
	smap := p.owner.smap.get()
	args := allocBcArgs()
	args.req = cmn.HreqArgs{
		Method: http.MethodGet,
		Path:   apc.URLPathDae.S,
		Query:  url.Values{apc.QparamWhat: []string{apc.WhatRemoteAIS}},
	}
	args.smap = smap
	args.timeout = cmn.Rom.CplaneOperation()
	args.to = core.AllNodes
	args.cresv = cresjGeneric[meta.RemAisVec]{}
	results := p.bcastGroup(args)
	freeBcArgs(args)

	out := &meta.RemAisNodes{
		Proxy:  make(map[string]*meta.RemAisVec, smap.CountProxies()),
		Target: make(map[string]*meta.RemAisVec, smap.CountTargets()),
	}
	for _, res := range results {
		if res.err != nil {
			err := res.toErr()
			freeBcastRes(results)
			p.writeErr(w, r, err)
			return
		}
		all := res.v.(*meta.RemAisVec)
		if res.si.IsProxy() {
			out.Proxy[res.si.ID()] = all
		} else {
			out.Target[res.si.ID()] = all
		}
	}
	freeBcastRes(results)
	out.Proxy[p.SID()] = p._remaisCopy()
	p.writeJSON(w, r, out, what)
}

//
// refresh
//

// on config change, record the requested version and retry in the background (see remaisPoll)
func (p *proxy) remaisRefresh(newConfig *cmn.ClusterConfig) {
	p.remais.mu.Lock()
	p.remais.want = max(p.remais.want, newConfig.Version)
	p.remais.mu.Unlock()
	p._remaisRetry(newConfig)
}

func (poll *remaisPoll) init(p *proxy, config *cmn.ClusterConfig) {
	poll.maxsleep = config.Timeout.CplaneOperation.D()
	poll.sleep = min(cos.PollSleepMedium, poll.maxsleep)
	// starting up
	if maxkalive := config.Timeout.MaxKeepalive.D(); p.keepalive.cluUptime(mono.NanoTime()) < maxkalive {
		poll.sleep = 2 * maxkalive
	}
}

// sleep and back off; return false when out of attempts
func (poll *remaisPoll) next() bool {
	if poll.i >= remaisRetries {
		return false
	}
	poll.i++
	time.Sleep(poll.sleep)
	poll.sleep = min(2*poll.sleep, poll.maxsleep)
	return true
}

func (poll *remaisPoll) left() int       { return remaisRetries - poll.i }
func (poll *remaisPoll) backedOff() bool { return poll.sleep == poll.maxsleep }

func (p *proxy) _remaisRetry(config *cmn.ClusterConfig) {
	if !p.remais.in.CAS(false, true) {
		return
	}
	p.remais.mu.RLock()
	over, requested := p.remais.Ver, p.remais.want
	p.remais.mu.RUnlock()

	var (
		warn string
		poll remaisPoll
	)
	poll.init(p, config)
	for poll.next() {
		all, partial, err := p._remaisQuery(max(over, requested))
		if err != nil {
			if poll.i > 1 {
				nlog.Errorf("%s: failed to get remais (%d attempts)", p, poll.left())
			}
			continue
		}
		p.remais.mu.Lock()
		if want := p.remais.want; all.Ver < want {
			p.remais.mu.Unlock()
			// expected early on: targets may still be applying
			if poll.backedOff() {
				nlog.Warningf("%s: remais v%d, waiting for v%d (%d attempts)", p, all.Ver, want, poll.left())
			}
			continue
		}
		warn = p._remaisAdopt(all, partial)
		p.remais.mu.Unlock()
		break
	}

	ver, want := p._remaisDone()
	if warn != "" {
		nlog.Warningln(warn)
	}
	nlog.Infof("%s: remais v%d => v%d", p, over, ver)

	// a newer request that arrived in the meantime
	if ver < want && want > requested {
		go p._remaisRetry(config)
	}
}

// on a miss or partial cache, try once to advance or complete the cache
// (the requested config version may still be pending)
func (p *proxy) remaisRefreshOnce(config *cmn.ClusterConfig) {
	if !p.remais.in.CAS(false, true) {
		return
	}
	var (
		warn string
		over int64
		was  = p.remais.partial.Load()
	)
	p.remais.mu.RLock()
	over = p.remais.Ver
	p.remais.mu.RUnlock()
	all, partial, err := p._remaisQuery(over)
	if err == nil {
		p.remais.mu.Lock()
		warn = p._remaisAdopt(all, partial)
		p.remais.mu.Unlock()
	}

	ver, want := p._remaisDone()
	if err != nil {
		nlog.Errorf("%s: failed to get remais: %v", p, err)
	} else {
		if warn != "" {
			nlog.Warningln(warn)
		}
		if over != ver || was != p.remais.partial.Load() {
			nlog.Infof("%s: remais v%d => v%d", p, over, ver)
		}
	}

	// catch up in the background
	if ver < want {
		go p._remaisRetry(config)
	}
}

// under lock, replace with a newer version or fill gaps at the same version
// keep detached clusters for offline alias resolution (see p.a2u)
func (p *proxy) _remaisAdopt(all *meta.RemAisVec, partial bool) (warn string) {
	switch {
	case p.remais.Ver == 0 && partial && len(all.A) == 0:
		// throttle retries without pinning an empty cache to the target's config version
		p.remais.at.Store(mono.NanoTime())
		p.remais.partial.Store(true)
		return ""
	case p.remais.Ver > all.Ver:
		return ""
	case p.remais.Ver == all.Ver:
		if p.remais.partial.Load() {
			mergeRemais(&p.remais.RemAisVec, all)
			p.remais.partial.Store(!hasAllRemais(&p.remais.RemAisVec))
		}
		return ""
	}
	for _, a := range p.remais.RemAisVec.A {
		var found bool
		for _, b := range p.remais.old {
			if b.UUID == a.UUID {
				*b = *a
				found = true
				break
			}
			if b.Alias == a.Alias {
				warn = fmt.Sprintf("duplicated remais alias: (%q, %q) vs (%q, %q)", a.UUID, a.Alias, b.UUID, b.Alias)
			}
		}
		if !found {
			p.remais.old = append(p.remais.old, a)
		}
	}
	p.remais.RemAisVec = *all
	p.remais.at.Store(mono.NanoTime())
	p.remais.partial.Store(partial)
	if partial && warn == "" {
		warn = fmt.Sprintf("%s: remais v%d is missing configured remote cluster(s)", p, all.Ver)
	}
	return warn
}

func (p *proxy) _remaisCopy() *meta.RemAisVec {
	p.remais.mu.RLock()
	all := &meta.RemAisVec{Ver: p.remais.Ver, A: make([]*meta.RemAis, len(p.remais.A))}
	for i, rem := range p.remais.A {
		entry := *rem
		all.A[i] = &entry
	}
	p.remais.mu.RUnlock()
	return all
}

// release, and only then return the cached and the requested versions
// (the order makes sure that a concurrent request is not lost)
func (p *proxy) _remaisDone() (ver, want int64) {
	p.remais.in.Store(false)
	p.remais.mu.RLock()
	ver, want = p.remais.Ver, p.remais.want
	p.remais.mu.RUnlock()
	return ver, want
}
