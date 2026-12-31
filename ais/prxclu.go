// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/xact"

	jsoniter "github.com/json-iterator/go"
)

//
// v1/cluster handlers
//

func (p *proxy) cluCtrlHandler(w http.ResponseWriter, r *http.Request) {
	// POST: a joining node may not be in the Smap yet (see pclupost)
	if r.Method != http.MethodPost && !p.ensureIntraControl(w, r, p.owner.smap.get(), false /*onlyPrimary*/) {
		return
	}
	p._clu(w, r, false /*isPub*/)
}

func (p *proxy) cluPubHandler(w http.ResponseWriter, r *http.Request) {
	p._clu(w, r, true /*isPub*/)
}

// access control is per-method - delegated to each httpclu*
func (p *proxy) _clu(w http.ResponseWriter, r *http.Request, isPub bool) {
	switch r.Method {
	case http.MethodGet:
		p.httpcluget(w, r, isPub)
	case http.MethodPost:
		p.httpclupost(w, r, isPub)
	case http.MethodPut:
		if !p.ClusterStarted() {
			// TODO: may require preventive return from assorted paths (see e.g. xstatusOne)
			nlog.Warningln("cluster not started:", r.Method, r.URL.Path)
		}
		p.httpcluput(w, r, isPub)
	case http.MethodDelete:
		if !p.ClusterStarted() {
			// TODO: ditto
			nlog.Warningln("cluster not started:", r.Method, r.URL.Path)
		}
		p.httpcludel(w, r, isPub)
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodPost, http.MethodPut)
	}
}

// +gen:endpoint GET /v1/cluster[apc.QparamWhat=string]
// Query cluster states, statistics, and information.
// Supports various query types: node stats, system info, backends, remote AIS, mountpaths, etc.
func (p *proxy) httpcluget(w http.ResponseWriter, r *http.Request, isPub bool) {
	var (
		query = r.URL.Query()
		what  = query.Get(apc.QparamWhat)
	)
	debug.AssertFunc(func() bool { return reqIsPub(r) == isPub })
	if isPub {
		if err := p.checkAccess(w, r, nil, apc.AceShowCluster); err != nil {
			return
		}
	}
	// execute via IC; public callers still need the same cluster visibility permission
	if what == apc.WhatOneXactStatus {
		p.ic.xstatusOne(w, r)
		return
	}

	switch what {
	case apc.WhatAllXactStatus:
		p.ic.xstatusAll(w, r, query)
	case apc.WhatQueryXactStats:
		p.xquery(w, r, what, query)
	case apc.WhatAllRunningXacts:
		p.xgetRunning(w, r, what, query)
	case apc.WhatSoftVersion:
		if p.forwardCP(w, r, nil, what) {
			return
		}
		smap := p.owner.smap.get()
		if !smap.isPrimary(p.si) {
			p.writeErr(w, r, newErrNotPrimary(p.si, smap, what))
			return
		}
		p.writeJSON(w, r, p.softVersions(smap), what)
	case apc.WhatNodeStats:
		p.qcluStats(w, r, what, query)
	case apc.WhatSysInfo:
		p.qcluSysinfo(w, r, what, query)
	case apc.WhatMountpaths:
		p.qcluMountpaths(w, r, what, query)
	case apc.WhatBackends:
		config := cmn.GCO.Get()
		out := make([]string, 0, len(config.Backend.Providers))
		for b := range config.Backend.Providers {
			out = append(out, b)
		}
		p.writeJSON(w, r, out, what)
	case apc.WhatRemoteAIS:
		all, err := p.getRemAisVec(true /*refresh*/)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		p.writeJSON(w, r, all, what)
	case apc.WhatRemaisNodes:
		p.qcluRemais(w, r, what)
	case apc.WhatTargetIPs:
		// Return comma-separated IPs of the targets.
		// It can be used to easily fill the `--noproxy` parameter in cURL.
		var (
			smap = p.owner.smap.Get()
			buf  = bytes.NewBuffer(nil)
		)
		for _, si := range smap.Tmap {
			if buf.Len() > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(si.PubNet.Hostname)
			buf.WriteByte(',')
			buf.WriteString(si.ControlNet.Hostname)
			buf.WriteByte(',')
			buf.WriteString(si.DataNet.Hostname)
		}
		w.Header().Set(cos.HdrContentLength, strconv.Itoa(buf.Len()))
		w.Write(buf.Bytes())

	case apc.WhatClusterConfig:
		config := cmn.GCO.Get()
		// hide secret
		c := config.ClusterConfig
		c.Auth = config.Auth.PublicClone()
		p.writeJSON(w, r, &c, what)
	case apc.WhatBMD, apc.WhatSmapVote, apc.WhatSnode, apc.WhatSmap:
		p.htrun.httpdaeget(w, r, query, nil /*htext*/)
	default:
		p.writeErrf(w, r, fmtUnknownQue, what)
	}
}

// apc.WhatQueryXactStats (NOTE: may poll for quiescence)
func (p *proxy) xquery(w http.ResponseWriter, r *http.Request, what string, query url.Values) {
	if !p.ClusterStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	var xactMsg xact.QueryMsg
	if err := p.readCtrlJSON(w, r, &xactMsg, cmn.MaxCtrlBodySize); err != nil {
		return
	}
	xactMsg.Kind, _ = xact.GetKindName(xactMsg.Kind) // convert display name => kind
	if xactMsg.Bck.IsRemoteAIS() && p.remaisVersionFixup() {
		xactMsg.Bck.Ns.UUID = p.a2u(xactMsg.Bck.Ns.UUID)
	}
	body := cos.MustMarshal(xactMsg)

	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodGet, Path: apc.URLPathXactions.S, Body: body, Query: query}
	if xactMsg.DaemonID == "" {
		args.to = core.Targets
	} else {
		args.smap = p.owner.smap.get()
		tsi := args.smap.GetTarget(xactMsg.DaemonID)
		if tsi == nil {
			err := &errNodeNotFound{si: p.si, smap: args.smap, msg: "cannot query " + xactMsg.String(), id: xactMsg.DaemonID}
			freeBcArgs(args)
			p.writeErr(w, r, err)
			return
		}
		args._selected(tsi)
	}

	var (
		config      = cmn.GCO.Get()
		onlyRunning = xactMsg.OnlyRunning != nil && *xactMsg.OnlyRunning
	)
	args.timeout = config.Client.Timeout.D() // quiescence
	if !onlyRunning {
		args.timeout = config.Client.TimeoutLong.D()
	}

	results := p.bcastGroup(args)
	freeBcArgs(args)
	resRaw, erred := p._rawResults(w, r, results)
	if erred {
		return
	}
	if len(resRaw) == 0 {
		smap := p.owner.smap.get()
		if smap.CountActiveTs() > 0 {
			p.writeErrStatusf(w, r, http.StatusNotFound, "%q not found", xactMsg.String())
			return
		}
		err := cmn.NewErrNoNodes(apc.Target, smap.CountTargets())
		nlog.Warningf("%s: %v, %s", p, err, smap)
	}

	// TODO: if voteInProgress snap and append xele, or else

	p.writeJSON(w, r, resRaw, what)
}

// apc.WhatAllRunningXacts
func (p *proxy) xgetRunning(w http.ResponseWriter, r *http.Request, what string, query url.Values) {
	var xactMsg xact.QueryMsg
	if err := p.readCtrlJSON(w, r, &xactMsg, cmn.MaxCtrlBodySize); err != nil {
		return
	}
	xactMsg.Kind, _ = xact.GetKindName(xactMsg.Kind) // convert display name => kind
	body := cos.MustMarshal(xactMsg)

	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodGet, Path: apc.URLPathXactions.S, Body: body, Query: query}
	args.to = core.Targets
	results := p.bcastGroup(args)
	freeBcArgs(args)

	uniqueKindIDs := cos.StrSet{}
	for _, res := range results {
		if res.err != nil {
			p.writeErr(w, r, res.toErr())
			freeBcastRes(results)
			return
		}
		if len(res.bytes) == 0 {
			continue
		}
		var (
			kindIDs []string
			err     = jsoniter.Unmarshal(res.bytes, &kindIDs)
		)
		debug.AssertNoErr(err)
		for _, ki := range kindIDs {
			uniqueKindIDs.Set(ki)
		}
	}
	freeBcastRes(results)
	p.writeJSON(w, r, uniqueKindIDs.ToSlice(), what)
}

func (p *proxy) qcluSysinfo(w http.ResponseWriter, r *http.Request, what string, query url.Values) {
	var (
		config  = cmn.GCO.Get()
		timeout = config.Client.Timeout.D()
	)
	proxyResults, err := p._sysinfo(r, timeout, core.Proxies, query)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	out := &apc.ClusterSysInfoRaw{}
	out.Proxy = proxyResults

	targetResults, err := p._sysinfo(r, timeout, core.Targets, query)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	out.Target = targetResults
	p.writeJSON(w, r, out, what)
}

func (p *proxy) _sysinfo(r *http.Request, timeout time.Duration, to int, query url.Values) (cos.JSONRawMsgs, error) {
	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: r.Method, Path: apc.URLPathDae.S, Query: query}
	args.timeout = timeout
	args.to = to
	results := p.bcastGroup(args)
	freeBcArgs(args)
	sysInfoMap := make(cos.JSONRawMsgs, len(results))
	for _, res := range results {
		if res.err != nil {
			err := res.toErr()
			freeBcastRes(results)
			return nil, err
		}
		sysInfoMap[res.si.ID()] = res.bytes
	}
	freeBcastRes(results)
	return sysInfoMap, nil
}

func (p *proxy) qcluStats(w http.ResponseWriter, r *http.Request, what string, query url.Values) {
	targetStats, erred := p._queryTs(w, r, query)
	if targetStats == nil || erred {
		return
	}
	out := &stats.ClusterRaw{}
	out.Target = targetStats
	out.Proxy = p.statsT.GetStats()
	out.Proxy.Snode = p.siWithFlags(p.owner.smap.get())
	p.writeJSON(w, r, out, what)
}

func (p *proxy) qcluMountpaths(w http.ResponseWriter, r *http.Request, what string, query url.Values) {
	type clusterMountpathsRaw struct {
		Targets cos.JSONRawMsgs `json:"targets"`
	}

	targetMountpaths, erred := p._queryTs(w, r, query)
	if targetMountpaths == nil || erred {
		return
	}
	out := &clusterMountpathsRaw{}
	out.Targets = targetMountpaths
	p.writeJSON(w, r, out, what)
}

// helper methods for querying targets

func (p *proxy) _queryTs(w http.ResponseWriter, r *http.Request, query url.Values) (cos.JSONRawMsgs, bool) {
	var (
		err  error
		body []byte
	)
	if r.Body != nil {
		body, err = p.readCtrlBody(w, r, cmn.MaxCtrlBodySize)
		if err != nil {
			return nil, true
		}
	}

	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: r.Method, Path: apc.URLPathDae.S, Query: query, Body: body}
	args.timeout = cmn.Rom.MaxKeepalive()

	results := p.bcastGroup(args)
	rawResults, terr, timedOut := _rawResWithTimeout(results)
	if terr == nil {
		freeBcArgs(args)
		return rawResults, false
	}

	// on client timeout: retry just once with >= 2x timeout
	if timedOut {
		config := cmn.GCO.Get()
		args.timeout = max(args.timeout*2, config.Client.Timeout.D())
		nlog.Warningln(p.String(), "retrying control-plane timeout (query=", query.Encode(), "):", terr)

		results = p.bcastGroup(args)
		rawResults, terr, _ = _rawResWithTimeout(results)
		if terr == nil {
			freeBcArgs(args)
			return rawResults, false
		}
	}

	freeBcArgs(args)
	p.writeErr(w, r, terr)
	return nil, true
}

//
// TODO: refactor and consolidate: _rawResults() vs _rawResWithTimeout()
//

func (p *proxy) _rawResults(w http.ResponseWriter, r *http.Request, results sliceResults) (cos.JSONRawMsgs, bool) {
	rawResults := make(cos.JSONRawMsgs, len(results))
	for _, res := range results {
		if res.status == http.StatusNotFound {
			continue
		}
		if res.err != nil {
			if cos.IsErrClientTimeout(res.err) {
				nlog.Warningln(p.String(), "control-plane timeout calling", res.si.StringEx())
			}
			p.writeErr(w, r, res.toErr())
			freeBcastRes(results)
			return nil, true
		}
		rawResults[res.si.ID()] = res.bytes
	}
	freeBcastRes(results)
	return rawResults, false
}

func _rawResWithTimeout(results sliceResults) (cos.JSONRawMsgs, error, bool /*timed out*/) {
	rawResults := make(cos.JSONRawMsgs, len(results))
	for _, res := range results {
		if res.status == http.StatusNotFound {
			continue
		}
		if res.err != nil {
			freeBcastRes(results)
			return nil, res.toErr(), cos.IsErrClientTimeout(res.err)
		}
		rawResults[res.si.ID()] = res.bytes
	}
	freeBcastRes(results)
	return rawResults, nil, false
}

/////////////////////
// PUT /v1/cluster //
/////////////////////

// - cluster membership, including maintenance and decommission
// - rebalance
// - set-primary
// +gen:endpoint PUT /v1/cluster[apc.QparamTransient=bool] \
// action=[apc.ActSetPlacementWeights=apc.ActValPlacementWeights|\
// apc.ActSetSoftVersion=apc.ActMsg|\
// apc.ActSetConfig=cmn.ConfigToSet|\
// apc.ActResetConfig=apc.ActMsg|\
// apc.ActRotateLogs=apc.ActMsg|\
// apc.ActShutdownCluster=apc.ActMsg|\
// apc.ActDecommissionCluster=apc.ActValRmNode|\
// apc.ActStartMaintenance=apc.ActValRmNode|\
// apc.ActDecommissionNode=apc.ActValRmNode|\
// apc.ActShutdownNode=apc.ActValRmNode|\
// apc.ActRmNodeUnsafe=apc.ActValRmNode|\
// apc.ActStopMaintenance=apc.ActValRmNode|\
// apc.ActResetStats=apc.ActMsg|\
// apc.ActClearLcache=apc.ActMsg|\
// apc.ActXactStart=apc.ActMsg|\
// apc.ActXactStop=apc.ActMsg|\
// apc.ActReloadBackendCreds=apc.ActMsg|\
// apc.ActBumpMetasync=apc.ActMsg]
// +gen:payload apc.ActDecommissionCluster={"action": "decommission", "value": {"sid": "target_id", \
// "skip_rebalance": false, "rm_user_data": true}}
// +gen:payload apc.ActResetStats={"action": "reset-stats", "value": false}
// Administrative cluster operations: configuration changes, node management, log rotation, shutdown/decommission operations.
func (p *proxy) httpcluput(w http.ResponseWriter, r *http.Request, isPub bool) {
	apiItems, err := p.parseURL(w, r, apc.URLPathClu.L, 0, true)
	if err != nil {
		return
	}

	// admin access via pub net - all actions
	debug.AssertFunc(func() bool { return reqIsPub(r) == isPub })
	if isPub {
		if err := p.checkAccess(w, r, nil, apc.AceAdmin); err != nil {
			return
		}
	}

	if nlog.Stopping() {
		p.writeErr(w, r, p.errStopping(), http.StatusServiceUnavailable)
		return
	}
	if !p.NodeStarted() {
		p.writeErrStatusf(w, r, http.StatusServiceUnavailable, "%s is not ready yet (starting up)", p)
		return
	}
	if len(apiItems) == 0 {
		p.cluputMsg(w, r)
	} else {
		p.cluputItems(w, r, apiItems)
	}
}

func (p *proxy) cluputMsg(w http.ResponseWriter, r *http.Request) {
	body, err := p.readCtrlBody(w, r, cmn.MaxCtrlBodySize)
	if err != nil {
		return
	}
	// decoder errors may include fragments of a set-config request
	msg := &apc.ActMsg{}
	if err := jsoniter.Unmarshal(body, msg); err != nil {
		p.writeErrMsg(w, r, "invalid cluster action JSON")
		return
	}
	// must be primary to execute all the rest actions
	if p.forwardCP(w, r, msg, "") {
		return
	}

	// not just 'cluster-started' - must be ready to rebalance as well
	// with two distinct exceptions
	withRR := (msg.Action != apc.ActShutdownCluster && msg.Action != apc.ActXactStop)
	if err := p.pready(nil, withRR); err != nil {
		p.writeErr(w, r, err, http.StatusServiceUnavailable)
		return
	}

	switch msg.Action {
	case apc.ActSetSoftVersion:
		if msg.Name != "" || msg.Value != nil {
			p.writeErrf(w, r, "%s takes no arguments", msg.Action)
			return
		}
		p.forceSoftVersion(w, r)
	case apc.ActSetPlacementWeights:
		p.setPlacementWeights(w, r, msg)
	case apc.ActSetConfig:
		toUpdate := &cmn.ConfigToSet{}
		if err := cos.MorphMarshal(msg.Value, toUpdate); err != nil {
			p.writeErrf(w, r, "invalid %s value", msg.Action)
			return
		}
		query := r.URL.Query()
		if transient := cos.IsParseBool(query.Get(apc.QparamTransient)); transient {
			p.setCluCfgTransient(w, r, toUpdate, msg)
		} else {
			p.setCluCfgPersistent(w, r, toUpdate, msg)
		}
	case apc.ActResetConfig:
		p.resetCluCfgPersistent(w, r, msg)
	case apc.ActRotateLogs:
		p.rotateLogs(w, r, msg)

	case apc.ActShutdownCluster:
		args := allocBcArgs()
		args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: cos.MustMarshal(msg)}
		args.to = core.AllNodes
		_ = p.bcastGroup(args)
		freeBcArgs(args)

		// self
		p.termKalive(msg.Action)
		go func() {
			time.Sleep(cmn.Rom.CplaneOperation())
			p.shutdown(msg.Action)
		}()
	case apc.ActDecommissionCluster:
		var (
			opts apc.ActValRmNode
			args = allocBcArgs()
		)
		if err := cos.MorphMarshal(msg.Value, &opts); err != nil {
			p.writeErr(w, r, err)
			return
		}
		args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: cos.MustMarshal(msg)}
		args.to = core.AllNodes
		_ = p.bcastGroup(args)
		freeBcArgs(args)

		// self
		p.termKalive(msg.Action)
		go func() {
			time.Sleep(cmn.Rom.CplaneOperation())
			p.decommission(msg.Action, &opts)
		}()
	case apc.ActStartMaintenance, apc.ActDecommissionNode, apc.ActShutdownNode, apc.ActRmNodeUnsafe:
		p.rmNode(w, r, msg)
	case apc.ActStopMaintenance:
		p.stopMaintenance(w, r, msg)

	case apc.ActResetStats:
		errorsOnly := msg.Value.(bool)
		p.statsT.ResetStats(errorsOnly)
		args := allocBcArgs()
		args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: cos.MustMarshal(msg)}
		args.to = core.AllNodes
		p.bcastAndRespond(w, r, args)
		freeBcArgs(args)

	case apc.ActClearLcache:
		if tid := msg.Name; tid != "" {
			err := cmn.NewErrNotImpl("drop in-memory metadata cache for a single node", tid) // TODO but can wait
			p.writeErr(w, r, err, http.StatusNotImplemented)
			return
		}
		args := allocBcArgs()
		args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: cos.MustMarshal(msg)}
		args.to = core.Targets
		p.bcastAndRespond(w, r, args)
		freeBcArgs(args)

	case apc.ActXactStart:
		p.xstart(w, r, msg)
	case apc.ActXactStop:
		p.xstop(w, r, msg)

	case apc.ActReloadBackendCreds:
		if msg.Name != "" {
			normp := apc.NormalizeProvider(msg.Name)
			if !apc.IsCloudProvider(normp) {
				p.writeErrf(w, r, "cannot reload %q creds: not a Cloud provider", msg.Name)
				return
			}
			config := cmn.GCO.Get()
			if config.Backend.Get(normp) == nil {
				p.writeErr(w, r, &cmn.ErrMissingBackend{Provider: msg.Name})
				return
			}
			msg.Name = normp
		}
		p.reloadCreds(w, r, msg)

	// internal
	case apc.ActBumpMetasync:
		p.msyncForceAll(w, r, msg)

	// fail
	default:
		p.writeErrAct(w, r, msg.Action)
	}
}

// +gen:payload apc.ActSetConfig={"action": "set-config", "value": {"timeout": {"send_file_time": "10m"}}}
func (p *proxy) setCluCfgPersistent(w http.ResponseWriter, r *http.Request, toUpdate *cmn.ConfigToSet, msg *apc.ActMsg) {
	on := rlBackendOnDemandUpdate(toUpdate)
	ctx := &configModifier{
		pre:      p._setConfPre,
		final:    p._syncConfFinal,
		msg:      msg,
		toUpdate: toUpdate,
		wait:     true,
		lockSmap: on != nil && *on,
	}
	config := cmn.GCO.Get()

	//
	// assorted validations: 1 through 4
	//

	// 1. critical cluster-wide config updates require cluster restart
	if toUpdate.Net != nil && toUpdate.Net.HTTP != nil {
		from, _ := jsoniter.Marshal(config.Net.HTTP)
		to, _ := jsoniter.Marshal(toUpdate.Net.HTTP)
		_warnUpd("net.http", string(from), string(to))

		// complementary
		if toUpdate.Net.HTTP.UseHTTPS != nil {
			use := *toUpdate.Net.HTTP.UseHTTPS
			if config.Net.HTTP.UseHTTPS != use {
				if toUpdate.Proxy == nil {
					toUpdate.Proxy = &cmn.ProxyConfToSet{}
				}
				switchHTTPS(toUpdate.Proxy, &config.Proxy, use)
			}
		}
	}
	// 2. AuthN
	if toUpdate.Auth != nil && toUpdate.Auth.ClientAuthRequired != nil {
		clientAuthRequired := *toUpdate.Auth.ClientAuthRequired

		if !config.Auth.ClientAuthRequired && clientAuthRequired {
			// requiring client authentication - always validate
			clone := new(cmn.AuthConf)
			cos.CopyStruct(clone, &config.Auth)
			config.Auth.CopyTo(clone)

			if ecode, err := p.validateRequireClientAuth(r, clone, toUpdate.Auth); err != nil {
				p.writeErr(w, r, err, ecode)
				return
			}
		}
		if config.Auth.ClientAuthRequired != clientAuthRequired {
			_warnUpd("auth.client_auth_required", strconv.FormatBool(config.Auth.ClientAuthRequired), strconv.FormatBool(clientAuthRequired))
		}
	}
	if toUpdate.Auth != nil && toUpdate.Auth.IntraCluster != nil {
		if upd := toUpdate.Auth.IntraCluster.RequestAuth; upd != nil {
			_warnIntraUpd("auth.intra_cluster.request_auth", config.Auth.IntraRequestAuthConfigured(), *upd)
		}
		if upd := toUpdate.Auth.IntraCluster.NodeJoinSecretPath; upd != nil {
			_warnIntraUpdVal("auth.intra_cluster.node_join_secret_path", config.Auth.NodeJoinSecretPath(), *upd)
		}
	}
	// 3. Tracing
	if toUpdate.Tracing != nil {
		from, _ := jsoniter.Marshal(config.Tracing)
		to, _ := jsoniter.Marshal(toUpdate.Tracing)
		_warnUpd("tracing", string(from), string(to))
	}
	// 4. config.Timeout section
	if toUpdate.Timeout != nil {
		if toUpdate.Timeout.CplaneOperation != nil &&
			*toUpdate.Timeout.CplaneOperation != config.Timeout.CplaneOperation {
			_warnUpd("timeout.cplane_operation", config.Timeout.CplaneOperation.String(), toUpdate.Timeout.CplaneOperation.String())
		}
		if toUpdate.Timeout.MaxKeepalive != nil &&
			*toUpdate.Timeout.MaxKeepalive != config.Timeout.MaxKeepalive {
			_warnUpd("timeout.max_keepalive", config.Timeout.MaxKeepalive.String(), toUpdate.Timeout.MaxKeepalive.String())
		}
	}
	// 5. feature flags: the restart-required subset
	if toUpdate.Features != nil {
		if changed := (config.Features ^ *toUpdate.Features) & feat.RestartRequired; changed != 0 {
			_warnUpdFeat(config.Features, *toUpdate.Features, changed)
		}
	}

	// 6. cross-section: keepalivetracker.*.interval vs timeout.max_keepalive
	if toUpdate.Keepalive != nil || (toUpdate.Timeout != nil && toUpdate.Timeout.MaxKeepalive != nil) {
		if err := _checkKalive(config, toUpdate); err != nil {
			p.writeErr(w, r, err, http.StatusBadRequest)
			return
		}
	}

	// do
	if _, err := p.modifyConfig(ctx); err != nil {
		p.writeErr(w, r, err)
	}
}

// apply the (keepalivetracker.*.interval >= timeout.max_keepalive)
// rule to the effective post-merge values
func _checkKalive(config *cmn.Config, toUpdate *cmn.ConfigToSet) error {
	kalive := *config.Keepalive
	maxKeepalive := config.Timeout.MaxKeepalive

	if toUpdate.Timeout != nil && toUpdate.Timeout.MaxKeepalive != nil {
		maxKeepalive = *toUpdate.Timeout.MaxKeepalive
	}
	if ka := toUpdate.Keepalive; ka != nil {
		if ka.Proxy != nil && ka.Proxy.Interval != nil {
			kalive.Proxy.Interval = *ka.Proxy.Interval
		}
		if ka.Target != nil && ka.Target.Interval != nil {
			kalive.Target.Interval = *ka.Target.Interval
		}
		if err := kalive.Validate(); err != nil {
			return err
		}
	}
	if kalive.Proxy.Interval < maxKeepalive {
		return fmt.Errorf("keepalivetracker.proxy.interval=%s should be >= timeout.max_keepalive=%s",
			kalive.Proxy.Interval, maxKeepalive)
	}
	if kalive.Target.Interval < maxKeepalive {
		return fmt.Errorf("keepalivetracker.target.interval=%s should be >= timeout.max_keepalive=%s",
			kalive.Target.Interval, maxKeepalive)
	}
	return nil
}

// switch http => https, or vice versa
func switchHTTPS(toCfg *cmn.ProxyConfToSet, fromCfg *cmn.ProxyConf, use bool) {
	toScheme, fromScheme := "http", "https"
	if use {
		toScheme, fromScheme = "https", "http"
	}
	f := func(to *string, from string) *string {
		if to == nil && strings.HasPrefix(from, fromScheme) {
			s := strings.Replace(from, fromScheme, toScheme, 1)
			to = apc.Ptr(s)
		}
		return to
	}
	toCfg.PrimaryURL = f(toCfg.PrimaryURL, fromCfg.PrimaryURL)
	toCfg.OriginalURL = f(toCfg.OriginalURL, fromCfg.OriginalURL)
	toCfg.DiscoveryURL = f(toCfg.DiscoveryURL, fromCfg.DiscoveryURL)

	nlog.Errorln("Warning: _prior_ to restart make sure to remove all copies of cluster maps")
}

func _warnIntraUpd(knob string, cur, upd bool) {
	_warnIntra(knob, strconv.FormatBool(cur), strconv.FormatBool(upd))
}

func _warnIntraUpdVal(knob, cur, upd string) {
	_warnIntra(knob, "'"+cur+"'", "'"+upd+"'")
}

func _warnIntra(knob, cur, upd string) {
	if cur == upd {
		return
	}
	_warnUpd(knob, cur, upd)
}

func _warnUpd(what, from, to string) {
	nlog.Warningf("Updating cluster %s configuration: setting %s", what, to)
	nlog.Warningf("Prior-to-update %s values: %s", what, from)
	nlog.Errorln("Warning: this update MAY require cluster restart")
}

func _warnUpdFeat(from, to, changed feat.Flags) {
	nlog.Warningf("Updating cluster features: setting %v", to.Names())
	nlog.Warningf("Prior-to-update features: %v", from.Names())
	nlog.Errorf("Warning: restart required for %v to take effect", changed.Names())
}

func (p *proxy) resetCluCfgPersistent(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg) {
	if err := p.owner.config.resetDaemonConfig(); err != nil {
		p.writeErr(w, r, err)
		return
	}
	body := cos.MustMarshal(msg)

	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: body}
	args.to = core.AllNodes
	p.bcastAndRespond(w, r, args)
	freeBcArgs(args)
}

func (p *proxy) rotateLogs(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg) {
	nlog.Flush(nlog.ActRotate)
	body := cos.MustMarshal(msg)
	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: body}
	args.to = core.AllNodes
	p.bcastAndRespond(w, r, args)
	freeBcArgs(args)
}

func (p *proxy) setCluCfgTransient(w http.ResponseWriter, r *http.Request, toUpdate *cmn.ConfigToSet, msg *apc.ActMsg) {
	if err := _checkTransient(toUpdate); err != nil {
		p.writeErr(w, r, err) // cmn.ErrUnsupp => 501
		return
	}
	msg.Value = toUpdate
	args := allocBcArgs()
	defer freeBcArgs(args)
	args.req = cmn.HreqArgs{
		Method: http.MethodPut,
		Path:   apc.URLPathDae.S,
		Body:   cos.MustMarshal(msg),
		Query:  url.Values{apc.QparamTransient: []string{"true"}},
	}
	co := p.owner.config
	co.Lock()
	err := setConfig(toUpdate, true /* transient */)
	co.Unlock()
	if err != nil {
		p.writeErr(w, r, err)
		return
	}

	args.to = core.AllNodes
	p.bcastAndRespond(w, r, args)
}

// Transient (in-memory, not persisted) updates do not go through setCluCfgPersistent
// and therefore bypass its pre-flight validations. Hence, the limitations that entail:
// - everything in cmn.ConfigRestartRequired (transient updates to restart-required knobs are meaningless)
// - `auth` (requires validation when enabled)
// - `keepalivetracker` (cross-section rule vs timeout.max_keepalive)
// - `rate_limit.backend.on_demand` (requires a persistent update)
func _checkTransient(toUpdate *cmn.ConfigToSet) error {
	const action = "transiently update"
	switch {
	case toUpdate.Auth != nil:
		return cmn.NewErrUnsupp(action, "config.auth")
	case toUpdate.Net != nil:
		return cmn.NewErrUnsupp(action, "config.net")
	case toUpdate.Tracing != nil:
		return cmn.NewErrUnsupp(action, "config.tracing")
	case toUpdate.Memsys != nil:
		return cmn.NewErrUnsupp(action, "config.memsys")
	case toUpdate.Keepalive != nil:
		return cmn.NewErrUnsupp(action, "config.keepalivetracker")
	case toUpdate.Timeout != nil && toUpdate.Timeout.MaxKeepalive != nil:
		return cmn.NewErrUnsupp(action, "timeout.max_keepalive")
	case toUpdate.Timeout != nil && toUpdate.Timeout.CplaneOperation != nil:
		return cmn.NewErrUnsupp(action, "timeout.cplane_operation")
	case toUpdate.Features != nil:
		return cmn.NewErrUnsupp(action, "config.features")
	case rlBackendOnDemandUpdate(toUpdate) != nil:
		return cmn.NewErrUnsupp(action, "config.rate_limit.backend.on_demand")
	case toUpdate.FSP != nil:
		return cmn.NewErrUnsupp(action, "fspaths")
	}
	return nil
}

// +gen:payload apc.ActSetPlacementWeights={"action": "set-placement-weights", "value": {"weights": {"t1": "1", \
// "t2": "3", "t3": "6"}, "uuid": "cluster-uuid", "version": "42"}}
// set all target weights at once (all zero clears them)
// - same weights: no-op
// - proportional weights: new Smap, no rebalance
// - otherwise: new Smap and global rebalance
func (p *proxy) setPlacementWeights(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg) {
	var value apc.ActValPlacementWeights
	if err := cos.MorphMarshal(msg.Value, &value); err != nil {
		p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
		return
	}
	ratio, err := meta.CheckPlacementWeights(value.Weights)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	if ratio >= meta.PlacementWeightWarnRatio {
		nlog.Warningln(p.String(), msg.Action, "- max/min placement weight ratio", ratio, ">=", meta.PlacementWeightWarnRatio)
	}
	if err := p.beginMembership(msg.Action); err != nil {
		p.writeErr(w, r, err)
		return
	}
	defer p.endMembership()

	msg.Value = &value
	ctx := &smapModifier{
		pre:      p._placementWeightsRMDPre,
		post:     _rebPost,
		final:    p._syncFinal,
		msg:      msg,
		waitTout: metasyncWaitForever,
	}

	// preflight (repeated under lock)
	ctx.smap = p.owner.smap.get()
	preview := ctx.smap.clone()
	if err := p._placementWeightsPre(ctx, preview); err != nil {
		if !errors.Is(err, errSmapNoChange) {
			p.writeErr(w, r, err, ctx.status)
		}
		return
	}
	if preview.IsWeighted() && preview.CountActiveTs() < 2 && cmn.Rom.V(4, cos.ModAIS) {
		nlog.Warningln(p.String(), msg.Action, "with fewer than 2 active targets:", preview.StrPlacementWeights())
	}
	if !ctx.skipReb {
		if err := p.notifyEarlyGFN(ctx, ctx.smap, "", nil); err != nil {
			p.writeErr(w, r, err)
			return
		}
		defer p.stopEarlyGFN(ctx, "")
	}

	if err := p.owner.smap.modify(ctx); err != nil {
		if !errors.Is(err, errSmapNoChange) {
			if ctx.status == 0 {
				ctx.status = http.StatusInternalServerError
			}
			p.writeErr(w, r, err, ctx.status)
		}
		return
	}
	nlog.Infoln(p.String(), msg.Action, preview.StringEx(), "placement weights:", preview.StrPlacementWeights())
	if ctx.rmdCtx != nil {
		writeXid(w, ctx.rmdCtx.rebID)
	}
}

// validate again under the Smap lock, then persist RMD before committing the Smap
// - RMD failure leaves weights unchanged; Smap persistence may still fail after RMD advances
func (p *proxy) _placementWeightsRMDPre(ctx *smapModifier, clone *smapX) error {
	if err := p._placementWeightsPre(ctx, clone); err != nil {
		return err
	}
	if ctx.skipReb {
		return nil
	}
	rmdCtx := &rmdModifier{pre: rmdInc, smapCtx: ctx, p: p, wait: true}
	if _, err := p.owner.rmd.modify(rmdCtx); err != nil {
		return fmt.Errorf("failed to persist rebalance metadata (placement weights unchanged): %w", err)
	}
	ctx.rmdCtx = rmdCtx
	return nil
}

// validate and apply weights to a private clone (preflight and locked commit)
func (p *proxy) _placementWeightsPre(ctx *smapModifier, clone *smapX) error {
	ctx.status = 0
	if !p.ClusterStarted() || p.owner.rmd.starting.Load() {
		ctx.status = http.StatusServiceUnavailable
		return fmt.Errorf("%s: cannot update placement weights during cluster startup - retry when the cluster is ready", p)
	}
	if !clone.isPrimary(p.si) {
		ctx.status = http.StatusBadRequest
		return newErrNotPrimary(p.si, clone, "cannot set placement weights")
	}

	value := ctx.msg.Value.(*apc.ActValPlacementWeights)
	if value.UUID != clone.UUID || value.Version != clone.Version {
		ctx.status = http.StatusConflict
		return fmt.Errorf("stale placement weight snapshot (%s v%d); fetch %s and retry", value.UUID, value.Version, clone)
	}
	if len(value.Weights) == 0 || len(value.Weights) != len(clone.Tmap) {
		ctx.status = http.StatusBadRequest
		return fmt.Errorf("placement weights must include all %d targets", len(clone.Tmap))
	}

	var changed bool
	for id, weight := range value.Weights {
		si := clone.GetTarget(id)
		if si == nil {
			ctx.status = http.StatusBadRequest
			return fmt.Errorf("placement weight target %q is not in %s", id, clone)
		}
		if si.PlacementWeight() != weight {
			si.SetPlacementWeight(weight)
			changed = true
		}
	}
	if !changed {
		return errSmapNoChange
	}

	// repeat under lock: version records can change without Smap changes
	if clone.IsWeighted() {
		if len(clone.Tmap) < 2 {
			ctx.status = http.StatusBadRequest
			return fmt.Errorf("cannot set placement weights: %s has a single target", clone)
		}
		if err := p.checkMembersVer(ctx.smap, apc.ActSetPlacementWeights, "" /*same*/, meta.SnodeMaintDecomm); err != nil {
			ctx.status = http.StatusConflict
			return err
		}
	} else {
		bmd := p.owner.bmd.get()
		if bck := bmd.GetBucketWithPlacement(); bck != nil {
			ctx.status = http.StatusConflict
			return fmt.Errorf("cannot clear placement weights: bucket %s has %s=%q - reset it first",
				bck.Cname(""), cmn.PropPlacementWeighting, bck.Props.Placement.Weighting)
		}
	}

	ctx.skipReb = clone.SamePlacementWeights(&ctx.smap.Smap) || clone.CountActiveTs() < 2
	if !ctx.skipReb {
		if err := p.canRebalance(ctx.smap, false /*cleanup*/); err != nil {
			ctx.status = http.StatusServiceUnavailable
			return err
		}
		var ecErr error
		p.owner.bmd.get().Range(nil, nil, func(bck *meta.Bck) bool {
			if !_uniformPlacement(bck.Props) {
				ecErr = checkECPlacement(bck, bck.Props, clone)
			}
			return ecErr != nil
		})
		if ecErr != nil {
			ctx.status = http.StatusBadRequest
			return ecErr
		}
	}

	clone.Version++
	return nil
}

// persistent set-config checks all members when enabling on-demand rate limiting
// compare with the saved config since a daemon override may hide the setting
func (p *proxy) _setConfPre(ctx *configModifier, clone *globalConfig) (bool, error) {
	wasRLOnDemand := rlBackendOnDemand(clone.RateLimit)
	if err := cmn.CopyProps(ctx.toUpdate, clone, apc.Cluster); err != nil {
		return false, err
	}
	if !wasRLOnDemand && rlBackendOnDemand(clone.RateLimit) {
		if err := p.checkRLOnDemandVer(p.owner.smap.get(), ctx.msg.Action); err != nil {
			return false, err
		}
	}
	return true, nil
}

// after set-config or remote AIS attach/detach, metasync and refresh remote AIS info as needed
func (p *proxy) _syncConfFinal(ctx *configModifier, clone *globalConfig) {
	msg := p.newAmsg(ctx.msg, nil)
	wg := p.metasyncer.sync(revsPair{clone, msg})
	if ctx.wait {
		wg.Wait()
	}
	if ctx.msg.Action == apc.ActAttachRemAis || ctx.msg.Action == apc.ActDetachRemAis ||
		!clone.Backend.EqualRemAIS(&ctx.oldConfig.Backend, p.String()) {
		go p.remaisRefresh(&clone.ClusterConfig)
	}
}

// xstart: rebalance, resilver, other "startables" (see xaction/api.go)
// +gen:payload apc.ActXactStart={"action": "start-xaction", "name": "rebalance"}
func (p *proxy) xstart(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg) {
	var (
		xargs        xact.ArgsMsg
		singleTarget *meta.Snode
	)
	if msg.Value != nil {
		if err := cos.MorphMarshal(msg.Value, &xargs); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
	}
	xargs.Kind, _ = xact.GetKindName(xargs.Kind) // display name => kind
	if xargs.Kind == apc.ActPrefetchObjects {
		bck := meta.CloneBck(&xargs.Bck)
		if err := bck.Init(p.owner.bmd); err != nil {
			p.writeErr(w, r, err)
			return
		}
		msg := &apc.ActMsg{Action: apc.ActPrefetchObjects, Value: &apc.PrefetchMsg{}}
		xid, err := p.prefetch(bck.Name, msg, bck.NewQuery())
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		writeXid(w, xid)
		return
	}

	// rebalance
	if xargs.Kind == apc.ActRebalance {
		if !xargs.Bck.IsEmpty() {
			// NOTE: limiting the scope of rebalance to a given bucket[/prefix] (advanced usage)
			b := (*meta.Bck)(&xargs.Bck)
			if _, present := p.owner.bmd.get().Get(b); !present {
				p.writeErr(w, r, cmn.NewErrBckNotFound(&xargs.Bck))
				return
			}
		} else if msg.Name != "" {
			p.writeErrf(w, r, "invalid limited-scope %q: (n/a bucket, %q prefix)", apc.ActRebalance, msg.Name)
			return
		}

		var cleanup bool
		if xargs.Flags&xact.FlagRemoveMisplaced != 0 {
			// special cleanup mode:
			// piggy-back on the rebalance lifecycle (xreg, abort, status, rebID) to walk
			// mountpaths and remove local copies of objects upon checking their respective
			// expected locations
			cleanup = true
		}
		p.rebalanceCluster(w, r, msg, cleanup, !xargs.Bck.IsEmpty())
		return
	}

	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathXactions.S}

	switch xargs.Kind {
	case apc.ActBlobDl:
		// validate; select one target
		args.smap = p.owner.smap.get()
		tsi, err := p.blobdl(args.smap, &xargs, msg)
		if err != nil {
			freeBcArgs(args)
			p.writeErr(w, r, err)
			return
		}
		args._selected(tsi)
		args.req.Body = cos.MustMarshal(apc.ActMsg{Action: msg.Action, Value: xargs, Name: msg.Name})
	case apc.ActResilver:
		if xargs.DaemonID == "" {
			freeBcArgs(args)
			err := cmn.NewErrUnsupp("run resilver", "on all targets in the cluster")
			p.writeErr(w, r, err, http.StatusNotImplemented)
			return
		}
		args.smap = p.owner.smap.get()
		tsi := args.smap.GetTarget(xargs.DaemonID)
		if tsi == nil {
			freeBcArgs(args)
			err := &errNodeNotFound{si: p.si, smap: args.smap, msg: "cannot resilver", id: xargs.DaemonID}
			p.writeErr(w, r, err)
			return
		}
		singleTarget = tsi
		xargs.ID = cos.GenUUID() // assign UUID
		args._selected(tsi)
		args.req.Body = cos.MustMarshal(apc.ActMsg{Action: msg.Action, Value: xargs})
	default:
		// all targets, one common UUID for all
		args.to = core.Targets
		xargs.ID = cos.GenUUID()
		args.req.Body = cos.MustMarshal(apc.ActMsg{Action: msg.Action, Value: xargs})
	}

	results := p.bcastGroup(args)
	freeBcArgs(args)

	for _, res := range results {
		if res.err != nil {
			p.writeErr(w, r, res.toErr())
			freeBcastRes(results)
			return
		}
		debug.Func(func() {
			if xargs.Kind != apc.ActResilver {
				return
			}
			xid := string(res.bytes)
			debug.Assertf(xargs.ID == xid, "expecting proxy-assigned UUID %q, got %q", xargs.ID, xid)
		})
	}
	freeBcastRes(results)

	// IC to listen on
	if xargs.ID != "" {
		smap := p.owner.smap.get()
		var srcs meta.NodeMap
		if singleTarget != nil {
			srcs = meta.NodeMap{singleTarget.ID(): singleTarget}
		}
		nl := xact.NewXactNL(xargs.ID, xargs.Kind, &smap.Smap, srcs)
		p.ic.registerEqual(regIC{smap: smap, nl: nl})
		writeXid(w, xargs.ID)
	}
}

func (a *bcastArgs) _selected(tsi *meta.Snode) {
	nmap := make(meta.NodeMap, 1)
	nmap[tsi.ID()] = tsi
	a.nodes = []meta.NodeMap{nmap}
	a.to = core.SelectedNodes
}

func (p *proxy) blobdl(smap *smapX, xargs *xact.ArgsMsg, msg *apc.ActMsg) (tsi *meta.Snode, err error) {
	bck := meta.CloneBck(&xargs.Bck)
	if err := bck.Init(p.owner.bmd); err != nil {
		return nil, err
	}
	if err := cmn.ValidateRemoteBck(apc.ActBlobDl, &xargs.Bck); err != nil {
		return nil, err
	}
	objName := msg.Name
	tsi, _, err = smap.HrwObjMultiHome(bck, objName)
	return tsi, err
}

// +gen:payload apc.ActXactStop={"action": "stop-xaction", "name": "rebalance"}
func (p *proxy) xstop(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg) {
	var xargs xact.ArgsMsg
	if err := cos.MorphMarshal(msg.Value, &xargs); err != nil {
		p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
		return
	}

	xargs.Kind, _ = xact.GetKindName(xargs.Kind) // display name => kind

	if !xargs.Bck.IsEmpty() {
		np, err := cmn.NormalizeProvider(xargs.Bck.Provider)
		if err != nil {
			p.writeErrf(w, r, "%v: %s", err, xargs.String())
			return
		}
		xargs.Bck.Provider = np
		if xargs.Bck.IsRemoteAIS() && p.remaisVersionFixup() {
			xargs.Bck.Ns.UUID = p.a2u(xargs.Bck.Ns.UUID)
		}
	}

	// note: of all xaction kinds only rebalance can have a "valid rebalance ID" (see `cos.GenUUID`)
	// make an exception for rebalance: assign its kind to reinforce maintenance check below
	if xargs.Kind == "" && xact.IsValidRebID(xargs.ID) {
		xargs.Kind = apc.ActRebalance
	}

	// (lso + tco) special
	p.lstcoReg.abort(&xargs)

	if xargs.Kind == apc.ActRebalance {
		// unless forced:
		// disallow aborting rebalance during
		// critical (meta.SnodeMaint => meta.SnodeMaintPostReb) and (meta.SnodeDecomm => removed) transitions
		if err := p._checkMaint(&xargs); err != nil {
			p.writeErr(w, r, err)
			return
		}
	}

	body := cos.MustMarshal(apc.ActMsg{Action: msg.Action, Value: xargs})

	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathXactions.S, Body: body}
	args.to = core.Targets
	results := p.bcastGroup(args)
	freeBcArgs(args)

	var err error
	for _, res := range results {
		if res.err != nil {
			err = res.toErr()
			break
		}
	}
	freeBcastRes(results)

	if pgcStops(&xargs) {
		if errP := p.pgcStop(&xargs, body); err == nil {
			err = errP
		}
	}
	if err != nil {
		p.writeErr(w, r, err)
	}
}

func (p *proxy) pgcStop(xargs *xact.ArgsMsg, body []byte) (err error) {
	var (
		owner string
		smap  = p.owner.smap.get()
	)
	p.pagecache.abort(xargs)
	if xargs.ID != "" {
		psi, errV := smap.HrwProxyTask(xargs.ID)
		if errV != nil {
			return errV
		}
		owner = psi.ID()
	}

	results := p.pgcBcast(smap, body)
	for _, res := range results {
		if res.err == nil {
			continue
		}
		if xargs.ID == "" || res.si.ID() == owner {
			if err == nil {
				err = res.toErr()
			}
		} else {
			nlog.Warningln(p.String(), "failed to stop", xargs.String(), "on", res.si.StringEx()+":", res.err)
		}
	}
	freeBcastRes(results)
	return err
}

// terminate the cached listings of an inventory on all proxies
func (p *proxy) pgcInvalidate(action string, bck *meta.Bck, invName string) (err error) {
	p.pagecache.invalidate(action, bck.Bucket(), invName)

	body := cos.MustMarshal(apc.ActMsg{Action: action, Name: invName, Value: bck.Bucket()})
	results := p.pgcBcast(p.owner.smap.get(), body)
	for _, res := range results {
		if res.err != nil && err == nil {
			err = res.toErr()
		}
	}
	freeBcastRes(results)
	return err
}

func (p *proxy) pgcBcast(smap *smapX, body []byte) sliceResults {
	pr := p.primary()
	var peers meta.Nodes
	for id, si := range smap.Pmap {
		if id == p.SID() || si.InMaintOrDecomm() {
			continue
		}
		// [backward compatibility] pre-5.3 nodes have no page cache
		if ver := pr.nodeVer(si); ver != "" && !cos.VersionAtLeast(ver, cmn.Ver5_3) {
			continue
		}
		peers = append(peers, si)
	}
	if len(peers) == 0 {
		return nil
	}
	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: body}
	args.network = cmn.NetIntraControl
	args.smap, args.selected, args.nodeCount = smap, peers, len(peers)
	results := p.bcastSelected(args)
	freeBcArgs(args)
	return results
}

func (p *proxy) _checkMaint(xargs *xact.ArgsMsg) error {
	smap := p.owner.smap.get()
	for _, tsi := range smap.Tmap {
		switch {
		case tsi.Flags == 0:
			// do nothing
		case tsi.Flags.IsAnySet(meta.SnodeMaint) && !tsi.Flags.IsAnySet(meta.SnodeMaintPostReb):
			warn := "cluster is currently rebalancing while " + tsi.StringEx() + " transitions to maintenance mode"
			if !xargs.Force {
				return fmt.Errorf("cannot abort %s: %s", xargs.String(), warn)
			}
			nlog.Errorln("Warning:", warn, "- proceeding anyway")
		case tsi.Flags.IsAnySet(meta.SnodeDecomm):
			warn := "cluster is currently rebalancing while " + tsi.StringEx() + " is being decommissioned"
			if !xargs.Force {
				return fmt.Errorf("cannot abort %s: %s", xargs.String(), warn)
			}
			nlog.Errorln("Warning:", warn, "- proceeding anyway")
		}
	}
	return nil
}

// +gen:payload apc.ActReloadBackendCreds={"action": "reload-backend-creds", "name": "aws"}
func (p *proxy) reloadCreds(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg) {
	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathDae.S, Body: cos.MustMarshal(msg)}
	args.to = core.Targets
	results := p.bcastGroup(args)
	freeBcArgs(args)

	tag := "backend creds"
	if msg.Name != "" {
		tag = msg.Name + " " + tag
	}
	for _, res := range results {
		if res.err == nil {
			continue
		}
		err := res.errorf("node %s failed to reload %s (%q)", res.si, tag, msg)
		p.writeErr(w, r, err)
		freeBcastRes(results)
		return
	}
	freeBcastRes(results)
	nlog.Infoln("reloaded", tag)
}

// admin call
func (p *proxy) rebalanceCluster(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg, cleanup, scoped bool) {
	// disallow admin-initiated rebalance when membership change is in progress, and vice versa
	action := apc.ActRebalance
	if cleanup {
		action += " --cleanup"
	}
	if err := p.beginMembership(action); err != nil {
		p.writeErr(w, r, err)
		return
	}
	defer p.endMembership()

	smap := p.owner.smap.get()
	if err := p.canRebalance(smap, cleanup); err != nil {
		p.writeErr(w, r, err)
		return
	}

	// cleanup never preempts a running rebalance (targets refuse it) - refuse before writing xid
	if cleanup {
		if err := p.notifs.errRebRunning(action); err != nil {
			p.writeErr(w, r, err)
			return
		}
	}
	if smap.CountTargets() < 2 {
		p.writeErr(w, r, &errNotEnoughTargets{p.si, smap, 2})
		return
	}
	if nat := smap.CountActiveTs(); nat < 2 {
		if cleanup {
			p.writeErrf(w, r, "not enough active targets (%d, %s) - cannot run rebalance in cleanup mode", nat, smap.StringEx())
			return
		}
		nlog.Warningf("%s: not enough active targets (%d) - proceeding to rebalance cluster anyway", p, nat)
	}

	rmdCtx := &rmdModifier{
		pre:     rmdInc,
		final:   rmdSync,
		p:       p,
		smapCtx: &smapModifier{smap: smap, msg: msg},
		limited: cleanup || scoped,
	}
	if _, err := p.owner.rmd.modify(rmdCtx); err != nil {
		p.writeErr(w, r, err)
		return
	}
	writeXid(w, rmdCtx.rebID)
}

func (p *proxy) cluputItems(w http.ResponseWriter, r *http.Request, items []string) {
	action := items[0]
	if p.forwardCP(w, r, &apc.ActMsg{Action: action}, "") {
		return
	}
	switch action {
	case apc.Proxy:
		if err := p.pready(nil, true); err != nil {
			p.writeErr(w, r, err, http.StatusServiceUnavailable)
			return
		}
		// cluster-wide: designate a new primary proxy administratively
		p.cluSetPrimary(w, r)
	case apc.ActSetConfig: // set-config via query parameters and "?n1=v1&n2=v2..."
		if err := p.pready(nil, true); err != nil {
			p.writeErr(w, r, err, http.StatusServiceUnavailable)
			return
		}
		var (
			query    = r.URL.Query()
			toUpdate = &cmn.ConfigToSet{}
			msg      = &apc.ActMsg{Action: action}
		)
		if err := toUpdate.FillFromQuery(query); err != nil {
			p.writeErr(w, r, err)
			return
		}
		if transient := cos.IsParseBool(query.Get(apc.QparamTransient)); transient {
			p.setCluCfgTransient(w, r, toUpdate, msg)
		} else {
			p.setCluCfgPersistent(w, r, toUpdate, msg)
		}
	case apc.ActAttachRemAis, apc.ActDetachRemAis:
		p.actRemAis(w, r, action, r.URL.Query())
	case apc.ActEnableBackend:
		p.actBackend(w, r, "enable", apc.URLPathDaeBendEnable, items)
	case apc.ActDisableBackend:
		p.actBackend(w, r, "disable", apc.URLPathDaeBendDisable, items)
	case apc.LoadX509:
		config := cmn.GCO.Get()
		if !config.Net.HTTP.UseHTTPS {
			p.writeErrMsg(w, r, "invalid request to reload X509 certs (running plain HTTP)")
			return
		}
		if len(items) < 2 {
			p.cluLoadX509(w, r)
		} else if sid := items[1]; sid == p.SID() {
			p.daeLoadX509(w, r)
		} else {
			smap := p.owner.smap.get()
			node := smap.GetNode(sid)
			if node == nil {
				err := &errNodeNotFound{si: p.si, smap: smap, msg: "X.509 load failure:", id: sid}
				p.writeErr(w, r, err, http.StatusNotFound)
				return
			}
			p.callLoadX509(w, r, node, smap)
		}
	}
}

func (p *proxy) actBackend(w http.ResponseWriter, r *http.Request, tag string, upath apc.URLPath, items []string) {
	if len(items) < 2 {
		p.writeErrf(w, r, "invalid URL '%s': missing cloud backend", r.URL.Path)
		return
	}
	var (
		provider = items[1]
		np       = apc.NormalizeProvider(provider)
	)
	if !apc.IsCloudProvider(np) {
		p.writeErrf(w, r, "can only %s cloud backend (have %q)", tag, provider)
		return
	}
	// (two-phase commit)
	for _, phase := range []string{apc.Begin2PC, apc.Commit2PC} {
		var (
			path string
			args = allocBcArgs()
		)
		// bcast
		path = cos.JoinWP(upath.S, np, phase)
		args.req = cmn.HreqArgs{Method: http.MethodPut, Path: path}
		args.to = core.Targets
		results := p.bcastGroup(args)
		freeBcArgs(args)

		nlog.Infoln(phase+":", tag, provider)
		for _, res := range results {
			if res.err == nil {
				continue
			}
			err := res.errorf("node %s failed to %s %q backend (phase %s)", res.si, tag, provider, phase)
			p.writeErr(w, r, err)
			freeBcastRes(results)
			return
		}
		freeBcastRes(results)
	}

	nlog.Infoln("done:", tag, provider)
}

// under the Smap lock, before each startup metasync; leave unknowns for re-registration
func (p *proxy) recheckStartup(smap *smapX) (clone *smapX, msgs []string) {
	clone = smap
	minVer, what := p.joinReq(smap, p.owner.bmd.get())
	if minVer == cmn.MinVerNodeJoin {
		// [backward compatibility] pre-5.2 nodes cannot join a weighted cluster
		// an unpublished Smap may not have its weighted flag yet
		if !smap.IsWeighted() {
			return clone, nil
		}
		minVer, what = cmn.Ver5_2, "placement weights"
	}
	primary := p.primary()
	for _, nodes := range []meta.NodeMap{smap.Tmap, smap.Pmap} {
		for sid, si := range nodes {
			ver := primary.nodeVer(si)
			if ver == "" || sid == p.SID() || cos.VersionAtLeast(ver, minVer) {
				continue
			}
			if clone == smap {
				clone = smap.clone()
			}
			msgs = append(msgs, fmt.Sprintf("%s removing %s version %s from %s - %s requires %s or later",
				p, si.StringEx(), ver, smap.StringEx(), what, minVer))
			if si.IsTarget() {
				clone.delTarget(sid)
			} else {
				clone.delProxy(sid)
			}
		}
	}
	return clone, msgs
}
