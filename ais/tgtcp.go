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
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/ais/backend"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/ext/etl"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/reb"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
)

const (
	bmdFixup = "fixup"
	bmdRecv  = "receive"
	bmdReg   = "register"
)

const hdbPerItem = 10 * time.Millisecond // head-batch: timeout budget per requested object

func (t *target) joinCluster(action string, primaryURLs ...string) (status int, err error) {
	var cm *cluMeta
	cm, status, err = t.htrun.joinCluster(t /*htext*/, primaryURLs)

	if err == nil && cm != nil {
		err = t.recvCluMeta(cm, action, "")
	}
	return
}

// do not receive RMD: `receiveRMD` runs extra jobs and checks specific for metasync
// (fast rejoin: adopt the completed RMD - no rebalance)
func (t *target) recvCluMeta(cm *cluMeta, action, sender string) error {
	var (
		errs []error
		self = t.String() + ":"
	)
	if cm.PrimeTime == 0 {
		err := errors.New(self + " zero prime_time (non-primary responded to an attempt to join?")
		nlog.Errorln(err)
		return err
	}

	xreg.PrimeTime.Store(cm.PrimeTime)
	xreg.MyTime.Store(time.Now().UnixNano())

	msg := t.newAmsgStr(action, cm.BMD)

	// Config
	if cm.Config == nil {
		err := fmt.Errorf(self+" invalid %T (nil config): %+v", cm, cm)
		nlog.Errorln(err)
		return err
	}
	if err := t.receiveConfig(cm.Config, msg, nil, sender); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(err)
		}
	} else {
		nlog.Infoln(self, tagCM, action, cm.Config.String())
	}

	// There's a window of time between:
	// a) target joining existing cluster and b) cluster starting to rebalance itself
	// The latter is driven by regMetasync (see regMetasync.go) distributing updated cluster map.
	// To handle incoming GETs within this window (which would typically take a few seconds or less)
	// we need to have the current cluster-wide regMetadata and the temporary gfn state:
	reb.OnTimedGFN()

	// BMD
	if err := t.receiveBMD(cm.BMD, msg, nil /*ms payload */, bmdReg, sender, true /*silent*/); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(err)
		}
	} else {
		nlog.Infoln(self, tagCM, action, cm.BMD.String())
	}
	// Smap
	if err := t.receiveSmap(cm.Smap, msg, nil /*ms payload*/, sender, t.htrun.smapUpdatedCB); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(cmn.NewErrFailedTo(t, "sync", cm.Smap, err))
		}
	} else if cm.Smap != nil {
		nlog.Infoln(self, tagCM, action, cm.Smap)
	}
	switch {
	case errs == nil:
		if cm.Flags.IsSet(cos.FastRejoin) && action == apc.ActSelfJoinTarget && !t.NodeStarted() {
			t.fastRejoin(cm)
		}
		return nil
	case len(errs) == 1:
		return errs[0]
	default:
		return cmn.NewErrFailedTo(t, action, "clumeta", errors.Join(errs...))
	}
}

// best-effort: when invalid, ignore and keep "restarted" state (marker, flag)
// - metasync PUT is rejected until node-started
func (t *target) fastRejoin(cm *cluMeta) {
	if cm.RMD == nil || cm.Smap == nil || cm.RMD.CluID != cm.Smap.UUID || cm.RMD.Version <= 0 {
		nlog.Warningln(t.String(), "ignoring invalid fast-rejoin response:", cm.RMD, cm.Smap)
		return
	}
	t.owner.rmd.put(cm.RMD)
	fs.RemoveMarker(fname.NodeRestartedPrev, t.statsT, false /*stopping*/)
	nlog.Infoln(t.String(), "fast rejoin:", cm.RMD.String(), cm.Smap.StringEx())
}

//
// [METHOD] /v1/daemon
//

func (t *target) daeCtrlHandler(w http.ResponseWriter, r *http.Request) {
	t._dae(w, r, false /*isPub*/)
}

func (t *target) daePubHandler(w http.ResponseWriter, r *http.Request) {
	t._dae(w, r, true /*isPub*/)
}

func (t *target) _dae(w http.ResponseWriter, r *http.Request, isPub bool) {
	debug.AssertFunc(func() bool { return reqIsPub(r) == isPub })

	var smap *smapX // intra-control only; nil on the public (GET-only) path
	if isPub {
		if r.Method != http.MethodGet {
			t.writeErrStatusf(w, r, http.StatusForbidden, "%s: %s %s is read-only on %s", t, r.Method, r.URL.Path, cmn.NetPublic)
			return
		}
		if cmn.Rom.RequiresProxyMediation() {
			t.writeErr(w, r, errDirectTargetAccess, http.StatusForbidden)
			return
		}
	} else {
		smap = t.owner.smap.get()
		if !t.ensureIntraControl(w, r, smap, false /* from primary */) {
			return
		}
	}

	switch r.Method {
	case http.MethodGet:
		t.httpdaeget(w, r)
	case http.MethodPut:
		debug.Assert(!isPub && smap != nil) // (isPub is GET-only - above)
		t.httpdaeput(w, r, smap)
	case http.MethodPost:
		t.httpdaepost(w, r)
	case http.MethodDelete:
		t.httpdaedelete(w, r)
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodPost, http.MethodPut)
	}
}

func (t *target) httpdaeput(w http.ResponseWriter, r *http.Request, smap *smapX) {
	apiItems, err := t.parseURL(w, r, apc.URLPathDae.L, 0, true)
	if err != nil {
		return
	}
	if len(apiItems) == 0 {
		t.daeputMsg(w, r, smap)
	} else {
		t.daeputItems(w, r, apiItems)
	}
}

func (t *target) daeputMsg(w http.ResponseWriter, r *http.Request, smap *smapX) {
	msg, err := t.readActionMsg(w, r)
	if err != nil {
		return
	}
	switch msg.Action {
	case apc.ActSetConfig: // set-config #2 - via action message
		t.setDaemonConfigMsg(w, r, msg, r.URL.Query())
	case apc.ActResetConfig:
		if err := t.owner.config.resetDaemonConfig(); err != nil {
			t.writeErr(w, r, err)
		}
	case apc.ActRotateLogs:
		nlog.Flush(nlog.ActRotate)
	case apc.ActResetStats:
		errorsOnly := msg.Value.(bool)
		t.statsT.ResetStats(errorsOnly)
	case apc.ActClearLcache:
		core.LcacheClear()

	case apc.ActReloadBackendCreds:
		provider := msg.Name

		// all
		if provider == "" {
			if err := t.initBuiltTagged(cmn.GCO.Get(), false); err != nil {
				t.writeErr(w, r, err)
			}
			// rate-limited wrappers, respectively
			for provider, bp := range t.bps {
				t.rlbps[provider] = &rlbackend{Backend: bp, t: t}
			}
			return
		}
		// one
		var bp core.Backend
		switch provider {
		case apc.AWS:
			bp, err = backend.NewAWS(t, t.statsT, false /*starting up*/)
		case apc.GCP:
			bp, err = backend.NewGCP(t, t.statsT, false)
		case apc.Azure:
			bp, err = backend.NewAzure(t, t.statsT, false)
		case apc.OCI:
			bp, err = backend.NewOCI(t, t.statsT, false)
		}
		if err != nil {
			t.writeErr(w, r, err)
			return
		}
		debug.Assert(bp != nil)
		t.bps[provider] = bp
		t.rlbps[provider] = &rlbackend{Backend: bp, t: t}
	case apc.ActStartMaintenance:
		if !t.ensureIntraControl(w, r, smap, true /* from primary */) {
			return
		}
		t.statsT.SetFlag(cos.NodeAlerts, cos.MaintenanceMode)
		t.termKaliveX(msg.Action, true)
	case apc.ActShutdownCluster, apc.ActShutdownNode:
		if !t.ensureIntraControl(w, r, smap, true /* from primary */) {
			return
		}
		t.statsT.SetFlag(cos.NodeAlerts, cos.MaintenanceMode)
		t.termKaliveX(msg.Action, false)
		t.shutdown(msg.Action)
	case apc.ActRmNodeUnsafe:
		if !t.ensureIntraControl(w, r, smap, true /* from primary */) {
			return
		}
		t.termKaliveX(msg.Action, true)
	case apc.ActDecommissionCluster, apc.ActDecommissionNode:
		if !t.ensureIntraControl(w, r, smap, true /* from primary */) {
			return
		}
		var opts apc.ActValRmNode
		if err := cos.MorphMarshal(msg.Value, &opts); err != nil {
			t.writeErr(w, r, err)
			return
		}
		t.termKaliveX(msg.Action, opts.NoShutdown)
		t.decommission(msg.Action, &opts)
	default:
		t.writeErrAct(w, r, msg.Action)
	}
}

func (t *target) daeputItems(w http.ResponseWriter, r *http.Request, apiItems []string) {
	switch act := apiItems[0]; act {
	case apc.Proxy:
		// PUT /v1/daemon/proxy/newprimaryproxyid
		t.daeSetPrimary(w, r, apiItems)
	case apc.Mountpaths:
		t.handleMpathReq(w, r)
	case apc.ActSetConfig: // set-config #1 - via query parameters and "?n1=v1&n2=v2..."
		t.setDaemonConfigQuery(w, r)
	case apc.ActEnableBackend, apc.ActDisableBackend:
		t.regstate.mu.Lock()
		defer t.regstate.mu.Unlock()
		if len(apiItems) < 3 { // act, provider, phase
			t.writeErrURL(w, r)
			return
		}
		var (
			provider = apiItems[1]
			phase    = apiItems[2]
		)
		if !apc.IsCloudProvider(provider) {
			t.writeErrf(w, r, "expecting cloud storage provider (have %q)", provider)
			return
		}
		if phase != apc.Begin2PC && phase != apc.Commit2PC {
			t.writeErrf(w, r, "expecting 'begin' or 'commit' phase (have %q)", phase)
			return
		}
		if act == apc.ActEnableBackend {
			t.enableBackend(w, r, provider, phase)
		} else {
			t.disableBackend(w, r, provider, phase)
		}
	case apc.LoadX509:
		t.daeLoadX509(w, r)
	}
}

func (t *target) enableBackend(w http.ResponseWriter, r *http.Request, provider, phase string) {
	var (
		config = cmn.GCO.Get()
	)
	_, ok := config.Backend.Providers[provider]
	if !ok {
		t.writeErrf(w, r, "backend %q is not configured, cannot enable", provider)
		return
	}
	bp, k := t.bps[provider]
	debug.Assert(k, provider)

	switch {
	case bp != nil:
		t.writeErrf(w, r, "backend %q is already enabled, nothing to do", provider)
	case phase == apc.Begin2PC:
		nlog.Infof("ready to enable backend %q", provider)
	default:
		var err error
		switch provider {
		case apc.AWS:
			bp, err = backend.NewAWS(t, t.statsT, false /*starting up*/)
		case apc.GCP:
			bp, err = backend.NewGCP(t, t.statsT, false /*starting up*/)
		case apc.Azure:
			bp, err = backend.NewAzure(t, t.statsT, false /*starting up*/)
		case apc.OCI:
			bp, err = backend.NewOCI(t, t.statsT, false /*starting up*/)
		}
		if err != nil {
			t.writeErr(w, r, err)
			return
		}

		debug.Assert(bp != nil)
		t.bps[provider] = bp
		t.rlbps[provider] = &rlbackend{Backend: bp, t: t}

		nlog.Infof("enabled backend %q", provider)
	}
}

func (t *target) disableBackend(w http.ResponseWriter, r *http.Request, provider, phase string) {
	var (
		config = cmn.GCO.Get()
	)
	_, ok := config.Backend.Providers[provider]
	if !ok {
		t.writeErrf(w, r, "backend %q is not configured, nothing to do", provider)
		return
	}
	bp, k := t.bps[provider]
	debug.Assert(k, provider)

	switch {
	case bp == nil:
		t.writeErrf(w, r, "backend %q is already disabled, nothing to do", provider)
	case phase == apc.Begin2PC:
		nlog.Infof("ready to disable backend %q", provider)
	default:
		// NOTE: not locking bp := t.Backend()
		t.bps[provider] = nil
		nlog.Infof("disabled backend %q", provider)
	}
}

func (t *target) daeSetPrimary(w http.ResponseWriter, r *http.Request, apiItems []string) {
	var (
		err     error
		prepare bool
	)
	if len(apiItems) != 2 {
		t.writeErrf(w, r, "Incorrect number of API items: %d, should be: %d", len(apiItems), 2)
		return
	}

	proxyID := apiItems[1]
	query := r.URL.Query()
	preparestr := query.Get(apc.QparamPrepare)
	if prepare, err = cos.ParseBool(preparestr); err != nil {
		t.writeErrf(w, r, "Failed to parse %s URL Parameter: %v", apc.QparamPrepare, err)
		return
	}

	if prepare {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Infoln("Preparation step: do nothing")
		}
		return
	}
	ctx := &smapModifier{pre: t._setPrim, sid: proxyID}
	err = t.owner.smap.modify(ctx)
	if err != nil {
		t.writeErr(w, r, err)
	}
}

// on set-primary commit, record the new primary in the target's local Smap
func (t *target) _setPrim(ctx *smapModifier, clone *smapX) (err error) {
	if clone.Primary.ID() == ctx.sid {
		return
	}
	psi := clone.GetProxy(ctx.sid)
	if psi == nil {
		return &errNodeNotFound{si: t.si, smap: clone, msg: "cannot set new primary", id: ctx.sid}
	}
	clone.Primary = psi
	return
}

func (t *target) httpdaeget(w http.ResponseWriter, r *http.Request) {
	var (
		query       = r.URL.Query()
		what        = query.Get(apc.QparamWhat)
		httpdaeWhat = "httpdaeget-" + what
	)
	switch what {
	case apc.WhatNodeConfig, apc.WhatSmap, apc.WhatBMD, apc.WhatSmapVote,
		apc.WhatSnode, apc.WhatLog, apc.WhatNodeStats, apc.WhatMetricNames:
		t.htrun.httpdaeget(w, r, query, t /*htext*/)
	case apc.WhatSysInfo:
		tsysinfo := apc.TSysInfo{MemCPUInfo: apc.GetMemCPU(), CapacityInfo: fs.CapStatusGetWhat()}
		t.writeJSON(w, r, tsysinfo, httpdaeWhat)
	case apc.WhatNodeStatsAndStatus:
		ds := t.statsAndStatus()
		ds.RebSnap = _rebSnap()
		daeStats := t.statsT.GetStats()
		ds.Tracker = daeStats.Tracker
		ds.Tcdf = daeStats.Tcdf
		t.fillNsti(&ds.Cluster)
		if cos.AcceptsMsgPack(r.Header) {
			t.writeMsgPack(w, ds, httpdaeWhat)
		} else {
			t.writeJSON(w, r, ds, httpdaeWhat)
		}

	case apc.WhatMountpaths:
		var (
			num    = fs.NumAvail()
			dstats = make(cos.AllDiskStats, num)
			config = cmn.GCO.Get()
		)
		if num == 0 {
			nlog.Warningln(t.String(), cmn.ErrNoMountpaths)
		}
		fs.DiskStats(dstats, nil, config, true /*refresh cap*/)
		mpl := fs.ToMPL()
		t.writeJSON(w, r, mpl, httpdaeWhat)
	case apc.WhatDiskRWUtilCap:
		var (
			tcdfExt fs.TcdfExt
			num     = fs.NumAvail()
			config  = cmn.GCO.Get()
		)
		tcdfExt.AllDiskStats = make(cos.AllDiskStats, num)
		tcdfExt.Mountpaths = make(map[string]*fs.CDF, num)
		if num == 0 {
			nlog.Warningln(t.String(), cmn.ErrNoMountpaths)
		}
		fs.DiskStats(tcdfExt.AllDiskStats, &tcdfExt.Tcdf, config, true)

		if cos.AcceptsMsgPack(r.Header) {
			t.writeMsgPack(w, &tcdfExt, httpdaeWhat)
		} else {
			t.writeJSON(w, r, &tcdfExt, httpdaeWhat)
		}

	case apc.WhatRemoteAIS:
		refresh := cos.IsParseBool(query.Get(apc.QparamClusterInfo))
		t.writeJSON(w, r, t.remaisInfo(refresh), httpdaeWhat)
	default:
		t.htrun.httpdaeget(w, r, query, t /*htext*/)
	}
}

func _rebSnap() (rebSnap *core.Snap) {
	flt := xreg.Flt{Kind: apc.ActRebalance}
	if entry := xreg.GetLatest(&flt); entry != nil {
		if xctn := entry.Get(); xctn != nil {
			rebSnap = xctn.Snap()
		}
	}
	return rebSnap
}

// admin-join target | force-join | enable/disable mountpath
func (t *target) httpdaepost(w http.ResponseWriter, r *http.Request) {
	apiItems, err := t.parseURL(w, r, apc.URLPathDae.L, 0, true)
	if err != nil {
		return
	}
	if len(apiItems) == 0 {
		t.writeErrURL(w, r)
		return
	}
	act := apiItems[0]
	switch act {
	case apc.Mountpaths:
		t.handleMpathReq(w, r)
	case apc.ActPrimaryForce:
		t.daeForceJoin(w, r)
	case apc.AdminJoin:
		t.adminJoin(w, r)
	default:
		t.writeErrURL(w, r)
	}
}

func (t *target) adminJoin(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(apc.HdrNodeVersion, cmn.VersionAIStore)

	// user request to join cluster (compare with `apc.SelfJoin`)
	if !t.regstate.disabled.Load() {
		if t.keepalive.paused() {
			t.keepalive.ctrl(kaResumeMsg)
		} else {
			// TODO: return http.StatusNoContent
			nlog.Warningf("%s already joined (\"enabled\")- nothing to do", t)
		}
		return
	}
	if daemon.cli.target.standby {
		nlog.Infof("%s: transitioning standby => join", t)
	}
	t.keepalive.ctrl(kaResumeMsg)
	body, err := cmn.ReadBytesIntra(r) // (cluster metadata; intra-control only)
	if err != nil {
		t.writeErr(w, r, err)
		return
	}

	cm, err := t.htrun.recvCluMeta(body)
	if err != nil {
		t.writeErr(w, r, err)
		return
	}
	sender := r.Header.Get(apc.HdrSenderName)
	if err := t.recvCluMeta(cm, apc.ActAdminJoinTarget, sender); err != nil {
		t.writeErr(w, r, err)
		return
	}
	if daemon.cli.target.standby {
		if err := t.endStartupStandby(); err != nil {
			nlog.Warningf("%s: err %v ending standby...", t, err)
		}
	}
}

func (t *target) httpdaedelete(w http.ResponseWriter, r *http.Request) {
	apiItems, err := t.parseURL(w, r, apc.URLPathDae.L, 1, false)
	if err != nil {
		return
	}
	switch apiItems[0] {
	case apc.Mountpaths:
		t.handleMpathReq(w, r)
	default:
		t.writeErrURL(w, r)
	}
}

func (t *target) handleMpathReq(w http.ResponseWriter, r *http.Request) {
	msg, err := t.readActionMsg(w, r)
	if err != nil {
		return
	}
	mpath, ok := msg.Value.(string)
	if !ok {
		t.writeErrMsg(w, r, "invalid mountpath value in request")
		return
	}
	if mpath == "" {
		t.writeErrMsg(w, r, "mountpath is not defined")
		return
	}
	switch msg.Action {
	case apc.ActMountpathEnable:
		t.enableMpath(w, r, mpath)
	case apc.ActMountpathAttach:
		t.attachMpath(w, r, mpath)
	case apc.ActMountpathDisable:
		t.disableMpath(w, r, mpath)
	case apc.ActMountpathDetach:
		t.detachMpath(w, r, mpath)
	case apc.ActMountpathRescan:
		t.rescanMpath(w, r, mpath)
	case apc.ActMountpathFSHC:
		t.fshcMpath(w, r, mpath)
	default:
		t.writeErrAct(w, r, msg.Action)
		return
	}

	if err := fs.SetVolSizeMedia(); err != nil {
		nlog.Errorln(err)
	}
}

func (t *target) enableMpath(w http.ResponseWriter, r *http.Request, mpath string) {
	enabledMi, err := t.fsprg.enableMpath(mpath)
	if err != nil {
		if cmn.IsErrMpathNotFound(err) {
			t.writeErr(w, r, err, http.StatusNotFound)
		} else {
			// cmn.ErrInvalidMountpath
			t.writeErr(w, r, err)
		}
		return
	}
	if enabledMi == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// create missing buckets dirs
	bmd := t.owner.bmd.get()
	bmd.Range(nil, nil, func(bck *meta.Bck) bool {
		err = enabledMi.CreateMissingBckDirs(bck.Bucket())
		return err != nil // break on error
	})
	if err != nil {
		t.writeErr(w, r, err)
		return
	}
}

func (t *target) attachMpath(w http.ResponseWriter, r *http.Request, mpath string) {
	q := r.URL.Query()
	label := cos.MountpathLabel(q.Get(apc.QparamMpathLabel))
	addedMi, err := t.fsprg.attachMpath(mpath, label)
	if err != nil {
		t.writeErr(w, r, err)
		return
	}
	if addedMi == nil {
		return
	}
	// create missing buckets dirs, if any
	bmd := t.owner.bmd.get()
	bmd.Range(nil, nil, func(bck *meta.Bck) bool {
		err = addedMi.CreateMissingBckDirs(bck.Bucket())
		return err != nil // break on error
	})
	if err != nil {
		t.writeErr(w, r, err)
		return
	}
}

func (t *target) _dontResilver(w http.ResponseWriter, r *http.Request) (dontResilver, ok bool) {
	q := r.URL.Query()
	dontResilver = cos.IsParseBool(q.Get(apc.QparamDontResilver))
	active := t.res.IsActive(0)

	if dontResilver && active {
		t.writeErrMsg(w, r, "cannot use --no-resilver (or the respective query parameter) while resilver is in progress")
		return false, false
	}
	config := cmn.GCO.Get()
	confDisabled := !config.Resilver.Enabled
	if confDisabled && active {
		// may lead to loss of user data
		// TODO see also ResilverSkippedMarker and comments
		nlog.Errorln("Warning: resilvering is disabled via cluster or target's config while previous/current resilvering is still active")
	}

	return dontResilver, true
}

func (t *target) disableMpath(w http.ResponseWriter, r *http.Request, mpath string) {
	dontResilver, ok := t._dontResilver(w, r)
	if !ok {
		return
	}
	disabledMi, err := t.fsprg.disableMpath(mpath, dontResilver)
	if err != nil {
		if cmn.IsErrMpathNotFound(err) {
			t.writeErr(w, r, err, http.StatusNotFound)
		} else {
			// cmn.ErrInvalidMountpath
			t.writeErr(w, r, err)
		}
		return
	}
	if disabledMi == nil {
		w.WriteHeader(http.StatusNoContent)
	}
}

func (t *target) rescanMpath(w http.ResponseWriter, r *http.Request, mpath string) {
	dontResilver, ok := t._dontResilver(w, r)
	if !ok {
		return
	}
	err := t.fsprg.rescanMpath(mpath, dontResilver)
	if err == nil {
		return
	}
	if cmn.IsErrMpathNotFound(err) {
		t.writeErr(w, r, err, http.StatusNotFound)
	} else {
		// cmn.ErrInvalidMountpath
		t.writeErr(w, r, err)
	}
}

func (t *target) fshcMpath(w http.ResponseWriter, r *http.Request, mpath string) {
	avail, disabled := fs.Get()
	mi, ok := avail[mpath]
	if !ok {
		what := mpath
		if mi, ok = disabled[mpath]; ok {
			what = mi.String()
		}
		t.writeErrf(w, r, "%s: not starting FSHC: %s is not available", t, what)
		return
	}

	nlog.Warningf("%s: manually starting FSHC to check %s", t, mi)
	t.fshc.OnErr(mi, "")
}

func (t *target) detachMpath(w http.ResponseWriter, r *http.Request, mpath string) {
	dontResilver, ok := t._dontResilver(w, r)
	if !ok {
		return
	}
	if _, err := t.fsprg.detachMpath(mpath, dontResilver); err != nil {
		t.writeErr(w, r, err)
	}
}

func (t *target) receiveBMD(newBMD *bucketMD, msg *actMsgExt, payload msPayload, tag, sender string, silent bool) error {
	if msg.UUID == "" {
		oldVer, err := t.applyBMD(newBMD, msg, payload, tag)
		if err == nil && newBMD.Version > oldVer {
			logmsync(oldVer, newBMD, msg, sender, newBMD.StringEx())
		}
		return err
	}

	// txn [before -- do -- after]
	if errDone := t.txns.commitBefore(sender, msg); errDone != nil {
		err := fmt.Errorf("%s commit-before %s, errDone: %v", t, newBMD, errDone)
		if !silent {
			nlog.Errorln(err)
		}
		return err
	}

	oldVer, err := t.applyBMD(newBMD, msg, payload, tag)

	// log
	switch {
	case err != nil:
		nlog.Errorf("%s: %v (receive %s from %q, action %q, uuid %q)", t, err, newBMD.StringEx(), sender, msg.Action, msg.UUID)
	case newBMD.Version > oldVer:
		logmsync(oldVer, newBMD, msg, sender, newBMD.StringEx())
	case newBMD.Version == oldVer:
		nlog.Warningf("%s (same version w/ txn commit): receive %s from %q (action %q, uuid %q)",
			t, newBMD.StringEx(), sender, msg.Action, msg.UUID)
	}

	// --after]
	if errDone := t.txns.commitAfter(sender, msg, err, newBMD); errDone != nil {
		err = fmt.Errorf("%s commit-after %s, err: %v, errDone: %v", t, newBMD, err, errDone)
		if !silent {
			nlog.Errorln(err)
		}
	}
	return err
}

func (t *target) applyBMD(newBMD *bucketMD, msg *actMsgExt, payload msPayload, tag string) (int64, error) {
	var (
		smap = t.owner.smap.get()
		psi  *meta.Snode
	)
	if smap.validate() == nil {
		psi = smap.Primary // (caller?)
	}

	t.owner.bmd.Lock()
	rmbcks, oldVer, emsg, err := t._syncBMD(newBMD, msg, payload, psi)
	t.owner.bmd.Unlock()

	if err != nil {
		nlog.Errorln(err)
	} else if oldVer < newBMD.Version {
		t.boot.prevBMD.Store(false)
		t._postBMD(newBMD, tag, rmbcks)
	}
	if emsg != "" {
		nlog.Errorln(emsg)
	}
	return oldVer, err
}

// executes under lock
// returns: removed buckets, old (ie., prev) version, errmsg(remove buckets), error
// NOTE: keep in sync with _commitForceJoin -> _forceCreateBdirs
func (t *target) _syncBMD(newBMD *bucketMD, msg *actMsgExt, payload msPayload, psi *meta.Snode) ([]*meta.Bck, int64, string, error) {
	var (
		bmd    = t.owner.bmd.get()
		oldVer int64
	)
	// special
	if msg.Action == apc.ActPrimaryForce {
		nlog.Warningln(t.String(), "sync BMD with force [", bmd.String(), bmd.UUID, "] <- [", newBMD.String(), newBMD.UUID, "]")
		goto skip
	}

	// validate; check downgrade
	if err := bmd.validateUUID(newBMD, t.si, psi, ""); err != nil {
		nlog.Errorln(msg.String(), "-> cluster integrity error")
		cos.ExitLog(err) // FATAL: cluster integrity error (cie)
		return nil, 0, "", err
	}
	if oldVer = bmd.version(); newBMD.version() <= oldVer {
		if newBMD.version() < oldVer {
			return nil, oldVer, "", newErrDowngrade(t.si, bmd.StringEx(), newBMD.StringEx())
		}
		return nil, oldVer, "", nil
	}

skip:
	// 1. create
	var (
		createErrs []error
		nilbmd     = bmd.version() == 0 || t.boot.prevBMD.Load()
	)
	newBMD.RangeProps(func(name, provider string, ns cmn.Ns, props *cmn.Bprops) bool {
		if _, present := bmd.Providers[provider][ns.Uname()][name]; present {
			return false
		}
		bck := meta.NewBck(name, provider, ns, props)
		errs := fs.CreateBucket(bck.Bucket(), nilbmd)
		if len(errs) > 0 {
			createErrs = append(createErrs, errs...)
		}
		return false
	})
	if len(createErrs) > 0 {
		err := fmt.Errorf("%s: failed to add new buckets: %s, old/cur %s(%t): %v",
			t, newBMD, bmd, nilbmd, errors.Join(createErrs...))
		return nil, oldVer, "", err
	}

	// 2. persist
	if err := t.owner.bmd.putPersist(newBMD, payload); err != nil {
		cos.ExitLog(err)
		return nil, oldVer, "", err
	}

	// 3. delete, ignore errors
	var (
		destroyErrs []error
		rmbcks      []*meta.Bck
		emsg        string
	)
	bmd.RangeProps(func(name, provider string, ns cmn.Ns, oprops *cmn.Bprops) bool {
		if nprops, present := newBMD.Providers[provider][ns.Uname()][name]; present {
			_abortObsolete(name, provider, ns, oprops, nprops)
			return false
		}
		obck := meta.NewBck(name, provider, ns, oprops)
		rmbcks = append(rmbcks, obck)
		if errD := fs.DestroyBucket("recv-bmd-"+msg.Action, obck.Bucket(), obck.Props.BID); errD != nil {
			destroyErrs = append(destroyErrs, errD)
		}
		return false
	})
	if len(destroyErrs) > 0 {
		emsg = fmt.Sprintf("%s: failed to cleanup destroyed buckets: %s, old/cur %s(%t): %v",
			t, newBMD, bmd, nilbmd, errors.Join(destroyErrs...))
	}
	return rmbcks, oldVer, emsg, nil
}

// abort affected xactions after publishing updated bucket properties
func _abortObsolete(name, provider string, ns cmn.Ns, oprops, nprops *cmn.Bprops) {
	if oprops.Mirror.Enabled && !nprops.Mirror.Enabled {
		nbck := meta.NewBck(name, provider, ns, nprops)
		flt := xreg.Flt{Kind: apc.ActPutCopies, Bck: nbck}
		xreg.DoAbort(&flt, errors.New("apply-bmd"))
		// NOTE: apc.ActMakeNCopies takes care of itself
	}
	if oprops.EC.Enabled && !nprops.EC.Enabled {
		nbck := meta.NewBck(name, provider, ns, nprops)
		flt := xreg.Flt{Kind: apc.ActECEncode, Bck: nbck}
		xreg.DoAbort(&flt, errors.New("apply-bmd"))
	}
	// raised chunking threshold: abort rechunk started with a lower one (compare w/ EC and mirror disabled above);
	// - lowered threshold: new rechunk replaces the running one (see WhenPrevIsRunning)
	// - chunk size alone: encoding parameter for subsequent writes - running rechunk continues
	if threshold := nprops.Chunks.ChunkedFrom(); threshold > oprops.Chunks.ChunkedFrom() {
		obck := meta.NewBck(name, provider, ns, oprops)
		flt := xreg.Flt{Kind: apc.ActRechunk, Bck: obck}
		if entry := xreg.GetRunning(&flt); entry != nil {
			if xctn := entry.Get(); threshold > xctn.Bck().Props.Chunks.ChunkedFrom() {
				xctn.SetClusterAbort()
				xctn.Abort(errors.New("apply-bmd: chunking threshold raised"))
			}
		}
	}
}

func (t *target) _postBMD(newBMD *bucketMD, tag string, rmbcks []*meta.Bck) {
	// evict LOM cache
	if len(rmbcks) > 0 {
		wg := &sync.WaitGroup{}
		bcks := rmbcks
		if slices.ContainsFunc(rmbcks, (*meta.Bck).IsRemote) {
			bcks = append(slices.Clip(rmbcks), meta.SysBckNBI()) // inventories (see _gcNBI)
		}
		core.LcacheClearBcks(wg, bcks...)

		errV := fmt.Errorf("[post-bmd] %s %s: remove bucket%s", tag, newBMD, cos.Plural(len(rmbcks)))
		xreg.AbortAllBuckets(errV, rmbcks...)

		// remove bucket inventories
		_gcNBI(tag, rmbcks)

		defer wg.Wait()
	}
	// EC
	if tag != bmdReg {
		if err := ec.ECM.BMDChanged(); err != nil {
			nlog.Errorln("failed to initialize EC upon BMD change:", err)
		}
	}
	// capacity (since some buckets may have been destroyed)
	cs := fs.Cap()
	if cs.Err() != nil {
		_ = t.oos(cmn.GCO.Get())
	}
}

// TODO: remove is-remote filter when (and if) supporting NBI for in-cluster buckets
func _gcNBI(tag string, rmbcks []*meta.Bck) {
	for _, bck := range rmbcks {
		if bck.IsRemote() {
			if err := fs.DestroyNBI("post-bmd-"+tag, bck.Bucket(), "" /*invName*/); err != nil {
				nlog.Warningln(err)
			}
		}
	}
}

// is called under lock
func (t *target) receiveRMD(newRMD *rebMD, msg *actMsgExt) error {
	if msg.Action == apc.ActPrimaryForce {
		return t.owner.rmd.synch(newRMD, true)
	}

	rmd := t.owner.rmd.get()
	if newRMD.Version <= rmd.Version {
		if newRMD.Version < rmd.Version {
			return newErrDowngrade(t.si, rmd.String(), newRMD.String())
		}
		return nil
	}
	// A bucket placement policy rebalance must use the BMD containing the new policy.
	// Keep this dependency with RMD: metasync may replace RMD but retain an older msg.
	if required := newRMD.PlacementBMDVersion; required != 0 {
		if have := t.owner.bmd.get().version(); have < required {
			return fmt.Errorf("%s: placement rebalance requires BMD v%d, have v%d", t, required, have)
		}
	}

	smap := t.owner.smap.get()
	if err := smap.validate(); err != nil {
		return err
	}
	self := smap.GetTarget(t.SID())
	if self == nil {
		return fmt.Errorf(fmtSelfNotPresent, t, smap.StringEx())
	}
	for _, tsi := range rmd.TargetIDs {
		if smap.GetNode(tsi) == nil {
			nlog.Warningf("%s: %s (target_id) not present in %s (old %s, new %s)",
				t.si, tsi, smap.StringEx(), rmd, newRMD)
		}
	}
	if !t.regstate.disabled.Load() {
		// already committed cluster-wide (primary persists before metasync)
		t.owner.rmd.put(newRMD)
		if self.InMaintPostReb() {
			// already evacuated; record the generation without starting it
			return nil
		}
		t._runRe(newRMD, msg, smap)
		return nil
	}

	// standby => join
	if msg.Action == apc.ActAdminJoinTarget && daemon.cli.target.standby && msg.Name == t.SID() {
		nlog.Warningln(t.String(), "standby => join:", msg.String())
		_, err := t.joinCluster(msg.Action)
		if err == nil {
			err = t.endStartupStandby()
		}
		t.owner.rmd.put(newRMD)
		return err
	}

	return nil
}

// start rebalance via one of the supported flows; launch only: must NOT fail or block
// (rmd.put done; metasync won't retry an already recorded RMD)
func (t *target) _runRe(newRMD *rebMD, msg *actMsgExt, smap *smapX) {
	var (
		nxid    = xact.RebID2S(newRMD.Version)
		xname   = "rebalance[" + nxid + "]"
		extArgs = &reb.ExtArgs{
			Notif: &xact.NotifXact{
				Base: nl.Base{When: core.UponTerm, Dsts: []string{equalIC}, F: t.notifyTerm},
			},
			Tstats: t.statsT,
			NID:    newRMD.Version,
		}
	)
	if msg.UUID != nxid && msg.UUID != "" {
		nlog.Warningln(t.String(), xname, "vs", msg.UUID)
	}

	switch msg.Action {
	// 1. by user aka admin
	case apc.ActRebalance:
		t._runReUser(msg, nxid, xname, smap, extArgs)

	// 2. membership action => metasync(newRMD)
	case apc.ActStartMaintenance, apc.ActDecommissionNode, apc.ActShutdownNode, apc.ActRmNodeUnsafe:
		var (
			opts apc.ActValRmNode
			s    string
		)
		err := cos.MorphMarshal(msg.Value, &opts)
		debug.AssertNoErr(err) // unlikely
		if sids, errV := opts.GetIDs(); errV == nil && slices.Contains(sids, t.SID()) {
			s = " (to subsequently deactivate or remove _this_ target)"
		}
		nlog.Infoln(t.String(), "starting", msg.String(), "-triggered", xname, s, opts)
		// (##b)
		go t.reb.Run(&smap.Smap, extArgs)

	// 3. "pure" metasync(newRMD) w/ no action
	default:
		t._runReRMD(xname, smap, extArgs)
	}
}

// user-requested rebalance or cleanup
func (t *target) _runReUser(msg *actMsgExt, nxid, xname string, smap *smapX, extArgs *reb.ExtArgs) {
	xargs, prefix := msg.rebalanceArgs(nxid)
	extArgs.Bck = (*meta.Bck)(&xargs.Bck)
	extArgs.Prefix, extArgs.Flags = prefix, xargs.Flags

	// fork: cleanup mode piggy-backs on rebalance lifecycle but is not a migration
	if extArgs.Flags&xact.FlagRemoveMisplaced != 0 {
		nlog.Infoln(t.String(), "starting user-requested cleanup", xname)
		go t.reb.RunCleanup(&smap.Smap, extArgs, xargs.Force)
	} else {
		nlog.Infoln(t.String(), "starting user-requested", xname)
		// (##a)
		go t.reb.Run(&smap.Smap, extArgs)
	}
}

// RMD with no action - double-check with cluster config
func (t *target) _runReRMD(xname string, smap *smapX, extArgs *reb.ExtArgs) {
	config := cmn.GCO.Get()
	debug.Func(func() {
		debug.Assert(config.Version > 0 && config.UUID == smap.UUID, config.String(), " vs ", smap.StringEx())
	})

	if config.Rebalance.Enabled {
		nlog.Infoln(t.String(), "starting", xname)
		// (##c)
		go t.reb.Run(&smap.Smap, extArgs)
		return
	}

	runtime.Gosched()
	go func() {
		smap := t.owner.smap.get()
		if smap.GetNode(t.SID()) == nil {
			nlog.Errorf(fmtSelfNotPresent, t, smap.StringEx())
			return
		}
		config := cmn.GCO.Get()
		if !config.Rebalance.Enabled {
			//
			// NOTE: trusting local copy of the config, _not_ checking with primary via reqHealth()
			//
			nlog.Warningln(t.String(), "not starting", xname, "- disabled in the", config.String())
			return
		}

		// (##d)
		nlog.Infoln(t.String(), "starting", xname)
		t.reb.Run(&smap.Smap, extArgs)
	}()
}

func (msg *actMsgExt) rebalanceArgs(xid string) (args xact.ArgsMsg, prefix string) {
	if msg.UUID == xid && msg.Value != nil {
		if err := cos.MorphMarshal(msg.Value, &args); err == nil {
			return args, msg.Name
		}
	}
	return xact.ArgsMsg{}, ""
}

func (t *target) ensureLatestBMD(msg *actMsgExt, r *http.Request) {
	bmd, bmdVersion := t.owner.bmd.Get(), msg.BMDVersion
	if bmd.Version < bmdVersion {
		nlog.Errorf("%s: local %s < v%d %s - running fixup...", t, bmd, bmdVersion, msg)
		t.BMDVersionFixup(r)
	} else if bmd.Version > bmdVersion {
		// If metasync outraces the request, we end up here, just log it and continue.
		nlog.Warningf("%s: local %s > v%d %s", t, bmd, bmdVersion, msg)
	}
}

func (t *target) getPrimaryBMD(renamed string) (*bucketMD, error) {
	smap := t.owner.smap.get()
	if err := smap.validate(); err != nil {
		return nil, cmn.NewErrFailedTo(t, "get-primary-bmd", smap, err)
	}
	var (
		what    = apc.WhatBMD
		q       = url.Values{apc.QparamWhat: []string{what}}
		psi     = smap.Primary
		path    = apc.URLPathDae.S
		url     = psi.URL(cmn.NetIntraControl)
		timeout = cmn.Rom.CplaneOperation()
	)
	if renamed != "" {
		q.Set(whatRenamedLB, renamed)
	}
	cargs := allocCargs()
	{
		cargs.si = psi
		cargs.req = cmn.HreqArgs{Method: http.MethodGet, Base: url, Path: path, Query: q}
		cargs.timeout = timeout
		cargs.cresv = cresjGeneric[bucketMD]{}
	}
	res := t.call(cargs, smap)
	if res.err != nil {
		freeCR(res)
		time.Sleep(timeout / 2)
		// retry with (possibly) updated Smap and primary - same query
		smap = t.owner.smap.get()
		if err := smap.validate(); err != nil {
			freeCargs(cargs)
			return nil, cmn.NewErrFailedTo(t, "get-primary-bmd", smap, err)
		}
		psi = smap.Primary
		cargs.si = psi
		cargs.req.Base = psi.URL(cmn.NetIntraControl)
		res = t.call(cargs, smap)
	}

	bmd, err := _getbmd(res, t.String(), what)
	freeCargs(cargs)
	freeCR(res)
	return bmd, err
}

func _getbmd(res *callResult, tname, what string) (bmd *bucketMD, err error) {
	if res.err != nil {
		err = res.errorf("%s: failed to GET(%q)", tname, what)
	} else {
		bmd = res.v.(*bucketMD)
	}
	return bmd, err
}

func (t *target) BMDVersionFixup(r *http.Request, bcks ...cmn.Bck) {
	var (
		sender  string
		renamed string
	)
	if len(bcks) > 0 {
		renamed = string(bcks[0].MakeUname("")) // (renamed bucket; see whatRenamedLB)
	}
	time.Sleep(cos.PollSleepMedium)
	newBucketMD, err := t.getPrimaryBMD(renamed)
	if err != nil {
		nlog.Errorln(err)
		return
	}
	msg := t.newAmsgStr("get-what="+apc.WhatBMD, newBucketMD)
	if r != nil {
		sender = r.Header.Get(apc.HdrSenderName)
	}
	t.regstate.mu.Lock()
	if nlog.Stopping() {
		t.regstate.mu.Unlock()
		return
	}
	err = t.receiveBMD(newBucketMD, msg, nil, bmdFixup, sender, true /*silent*/)
	t.regstate.mu.Unlock()
	if err != nil && !isErrDowngrade(err) {
		nlog.Errorln(err)
	}
}

// [METHOD] /v1/metasync
func (t *target) metasyncHandler(w http.ResponseWriter, r *http.Request) {
	if nlog.Stopping() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	smap := t.owner.smap.get()
	if !t.ensureIntraControl(w, r, smap, true /* from primary */) {
		return
	}
	switch r.Method {
	case http.MethodPut:
		t.regstate.mu.Lock()
		if nlog.Stopping() || !t.NodeStarted() {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			t.metasyncPut(w, r)
		}
		t.regstate.mu.Unlock()
	case http.MethodPost:
		t.metasyncPost(w, r)
	default:
		cmn.WriteErr405(w, r, http.MethodPost, http.MethodPut)
	}
}

// PUT /v1/metasync
// compare w/ p.metasyncHandler (NOTE: executes under regstate lock)
func (t *target) metasyncPut(w http.ResponseWriter, r *http.Request) {
	var (
		err  = &errMsync{}
		nsti = &err.Cii
	)
	if r.Method != http.MethodPut {
		cmn.WriteErr405(w, r, http.MethodPut)
		return
	}
	payload := make(msPayload)
	if errP := payload.unmarshal(r.Body, "metasync put"); errP != nil {
		cmn.WriteErr(w, r, errP)
		return
	}

	t.warnMsync(r, t.owner.smap.get()) // (the latest: executes under regstate lock)

	// 1. extract
	var (
		sender                       = r.Header.Get(apc.HdrSenderName)
		newConf, msgConf, errConf    = t.extractConfig(payload, sender)
		newSmap, msgSmap, errSmap    = t.extractSmap(payload, sender, false /*skip validation*/)
		newBMD, msgBMD, errBMD       = t.extractBMD(payload, sender)
		newRMD, msgRMD, errRMD       = t.extractRMD(payload, sender)
		newEtlMD, msgEtlMD, errEtlMD = t.extractEtlMD(payload, sender)
	)

	// 2. apply
	if errConf == nil && newConf != nil {
		errConf = t.receiveConfig(newConf, msgConf, payload, sender)
	}
	if errSmap == nil && newSmap != nil {
		errSmap = t.receiveSmap(newSmap, msgSmap, payload, sender, t.htrun.smapUpdatedCB)
	}
	if errBMD == nil && newBMD != nil {
		errBMD = t.receiveBMD(newBMD, msgBMD, payload, bmdRecv, sender, false /*silent*/)
	}
	// skip RMD when Smap from the same payload failed to apply (metasync will retry both)
	if errRMD == nil && newRMD != nil && (errSmap == nil || isErrDowngrade(errSmap)) {
		t.owner.rmd.Lock()
		errRMD = t.receiveRMD(newRMD, msgRMD)
		t.owner.rmd.Unlock()
	}
	if errEtlMD == nil && newEtlMD != nil {
		errEtlMD = t.receiveEtlMD(newEtlMD, msgEtlMD, payload, sender, _stopETLs)
	}

	// 3. respond
	if errConf == nil && errSmap == nil && errBMD == nil && errRMD == nil && errEtlMD == nil {
		return
	}
	t.fillNsti(nsti)
	retErr := err.message(errConf, errSmap, errBMD, errRMD, errEtlMD)
	t.writeErr(w, r, retErr, http.StatusConflict)
}

func _stopETLs(newEtlMD, oldEtlMD *etlMD) {
	for id := range oldEtlMD.ETLs {
		if _, ok := newEtlMD.ETLs[id]; ok {
			continue
		}
		// TODO: stop only when running
		nlog.Infof("stopping (removed from md) etl[%s] (old md v%d, new v%d)", id, oldEtlMD.Version, newEtlMD.Version)
		etl.Stop(id, nil)
	}
}

// compare w/ p.receiveConfig
func (t *target) receiveConfig(newConfig *globalConfig, msg *actMsgExt, payload msPayload, caller string) error {
	oldConfig := cmn.GCO.Get()
	logmsync(oldConfig.Version, newConfig, msg, caller, newConfig.String(), oldConfig.UUID)

	t.owner.config.Lock()
	err := t._recvCfg(newConfig, msg, payload)
	t.owner.config.Unlock()
	if err != nil {
		return err
	}

	if !t.NodeStarted() {
		if msg.Action == apc.ActAttachRemAis || msg.Action == apc.ActDetachRemAis {
			nlog.Errorf("%s: cannot handle %s (%s => %s) - starting up...", t, msg, oldConfig, newConfig)
		}
		return nil
	}

	if *oldConfig.Space != *newConfig.Space ||
		oldConfig.LRU.CapacityUpdTime != newConfig.LRU.CapacityUpdTime ||
		oldConfig.Periodic.StatsTime != newConfig.Periodic.StatsTime ||
		oldConfig.Disk.IostatTimeShort != newConfig.Disk.IostatTimeShort {
		fs.ExpireCapCache()
	}

	return t.remaisConfig(oldConfig, newConfig, msg)
}

// apply remais-related config changes, if any
func (t *target) remaisConfig(oldConfig *cmn.Config, newConfig *globalConfig, msg *actMsgExt) error {
	if msg.Action == apc.ActAttachRemAis || msg.Action == apc.ActDetachRemAis {
		return t.attachDetachRemAis(newConfig, msg)
	}

	if newConfig.Backend.EqualRemAIS(&oldConfig.Backend, t.String()) {
		return nil
	}
	if aisConf := newConfig.Backend.Get(apc.AIS); aisConf != nil {
		return t.attachDetachRemAis(newConfig, msg)
	}
	aisbp := backend.NewAIS(t, t.statsT, false)
	t.bps[apc.AIS] = aisbp
	t.rlbps[apc.AIS] = &rlbackend{Backend: aisbp, t: t}

	return nil
}

// NOTE: apply the entire config: add new and update existing entries (remote clusters)
func (t *target) attachDetachRemAis(newConfig *globalConfig, msg *actMsgExt) (err error) {
	var (
		aisbp   *backend.AISbp
		aisConf = newConfig.Backend.Get(apc.AIS)
	)
	debug.Assert(aisConf != nil)
	aisbp = t.aisbp()
	return aisbp.Apply(aisConf, msg.Action, &newConfig.ClusterConfig)
}

// return in-memory info; when `refresh`, also check connectivity and get remote Smap(s)
func (t *target) remaisInfo(refresh bool) meta.RemAisVec {
	aisbp := t.aisbp()
	if !refresh {
		return aisbp.GetInfoInternal()
	}
	anyConf := cmn.GCO.Get().Backend.Get(apc.AIS)
	if anyConf == nil {
		return meta.RemAisVec{}
	}
	aisConf, ok := anyConf.(cmn.BackendConfAIS)
	debug.Assert(ok)

	return aisbp.GetInfo(aisConf)
}

// POST /v1/metasync
func (t *target) metasyncPost(w http.ResponseWriter, r *http.Request) {
	payload := make(msPayload)
	if err := payload.unmarshal(r.Body, "metasync post"); err != nil {
		cmn.WriteErr(w, r, err)
		return
	}
	sender := r.Header.Get(apc.HdrSenderName)
	newSmap, msg, err := t.extractSmap(payload, sender, true /*skip validation*/)
	if err != nil {
		t.writeErr(w, r, err)
		return
	}
	// joining (or reactivated) target, if any
	var detail string
	if ntid := msg.UUID; ntid != "" {
		detail = "join " + meta.Tname(ntid) + " "
	}
	detail += newSmap.String()
	if cmn.Rom.V(4, cos.ModAIS) {
		nlog.Infoln(t.String(), msg.String(), detail) // "start-gfn" | "stop-gfn"
	}
	switch msg.Action {
	case apc.ActStartGFN:
		reb.OnTimedGFN()
	case apc.ActStopGFN:
		reb.OffTimedGFN(detail)
	default:
		debug.Func(func() { debug.Assert(false, msg.String()) })
		t.writeErrAct(w, r, msg.Action)
	}
}

//
// GET /v1/health (apc.Health)
//

// pub-net: external watchdog and bootstrap cluster-info
func (t *target) healthPubHandler(w http.ResponseWriter, r *http.Request) {
	if t.regstate.disabled.Load() && daemon.cli.target.standby {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Warningln("[health]", t.String(), "standing by...")
		}
	} else if !t.NodeStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	// Bootstrap/join callers may have no verifiable identity.
	if r.URL.RawQuery != "" && cos.IsParseBool(r.URL.Query().Get(apc.QparamClusterInfo)) {
		t.uptime2hdr(w.Header())

		nsti := &cos.NodeStateInfo{}
		t.fillNsti(nsti)
		t.writeJSON(w, r, nsti, "cluster-info")
		return
	}

	// External watchdog:
	// - liveness: process is alive
	// - readiness: node and cluster started and not in maintenance/decommission
	isReadiness := strings.Contains(r.URL.RawQuery, apc.QparamHealthReady)
	if cmn.Rom.V(5, cos.ModKalive) {
		nlog.Infoln(t.String(), "external health-probe:", r.RemoteAddr,
			isReadiness, "[", r.URL.RawQuery, "]")
	}

	if isReadiness && !t.isReady() {
		w.WriteHeader(http.StatusServiceUnavailable)
	} else {
		w.WriteHeader(http.StatusOK)
	}
}

// intra-control: admission failure still reports target liveness;
// only admitted peers may:
// retrieve rebalance status, update heard-from, or trigger rebalance abort.
//
// note: periodic node-to-primary slow keepalive uses regTo => httpclupost
// (not this endpoint)
func (t *target) healthCtrlHandler(w http.ResponseWriter, r *http.Request) {
	if t.regstate.disabled.Load() && daemon.cli.target.standby {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Warningln("[health]", t.String(), "standing by...")
		}
	} else if !t.NodeStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	t.uptime2hdr(w.Header())

	var getCii, getRebStatus bool
	if r.URL.RawQuery != "" {
		query := r.URL.Query()
		getCii = cos.IsParseBool(query.Get(apc.QparamClusterInfo))
		getRebStatus = cos.IsParseBool(query.Get(apc.QparamRebStatus))
	}

	// Bootstrap/join callers may have no verifiable identity.
	if getCii {
		nsti := &cos.NodeStateInfo{}
		t.fillNsti(nsti)
		t.writeJSON(w, r, nsti, "cluster-info")
		return
	}

	smap := t.owner.smap.get()
	if !smap.isValid() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	if _, err := t.checkIntra(r, smap, false /*only primary*/); err != nil {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Warningln("[health]", t.String(),
				"rejected intra-control request:", err)
		}
		w.WriteHeader(http.StatusOK) // liveness only
		return
	}

	var (
		err              error
		senderID         = r.Header.Get(apc.HdrSenderID)
		senderName       = r.Header.Get(apc.HdrSenderName)
		senderSmapVer, _ = strconv.ParseInt(
			r.Header.Get(apc.HdrSenderSmapVer), 10, 64,
		)
	)

	if smap.version() != senderSmapVer {
		s := "older"
		if smap.version() < senderSmapVer {
			s = "newer"
		}
		err = fmt.Errorf("health-ping from (%s, %s) with %s Smap v%d",
			senderID, senderName, s, senderSmapVer)
		nlog.Warningf("%s[%s]: %v", t, smap.StringEx(), err)
	}

	if getRebStatus {
		status := &reb.Status{}
		t.reb.RebStatus(status)
		if !t.writeJS(w, r, status, "rebalance-status") {
			return
		}
		if smap.version() < senderSmapVer && status.Running {
			t.reb.AbortLocal(smap.version(), err)
		}
	}

	if senderID == smap.Primary.ID() {
		t.keepalive.heardFrom(senderID)
	}
}

// perform intra-cluster HEAD(object) against the given target:
// - if reqProps is empty, we only probe presence and return nil props.
// - otherwise, request and parse the specified ObjectPropsV2 fields
func (t *target) headt2t(lom *core.LOM, tsi *meta.Snode, smap *smapX, reqProps []string) (op *cmn.ObjectPropsV2, err error) {
	q := lom.Bck().NewQuery()
	q.Set(apc.QparamSilent, "true")
	q.Set(apc.QparamFltPresence, strconv.Itoa(apc.FltPresent))

	var parseProps string
	if len(reqProps) > 0 {
		parseProps = apc.JoinProps(reqProps...)
		q.Set(apc.QparamProps, parseProps)
	}

	cargs := allocCargs()
	{
		cargs.si = tsi
		cargs.req = cmn.HreqArgs{
			Method: http.MethodHead,
			Base:   tsi.URL(cmn.NetIntraControl),
			Path:   apc.URLPathObjects.Join(lom.Bck().Name, cmn.EscapeObjName(lom.ObjName)),
			Query:  q,
		}
		cargs.timeout = cmn.Rom.CplaneOperation()
	}
	res := t.call(cargs, smap) // note canonical h.call => setIntraHdrs path
	freeCargs(cargs)

	if err = res.err; err == nil && parseProps != "" {
		op = &cmn.ObjectPropsV2{}
		err = op.FromHeaders(res.header, parseProps)
		debug.AssertNoErr(err) // (unlikely)
	}
	freeCR(res)

	return op, err
}

// intra-cluster batch HEAD(object) against the given target (see cmn/headbatch)
func (t *target) headBatcht2t(req *cmn.HdbReq, tsi *meta.Snode, smap *smapX) (*apc.HdbResp, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	q := url.Values{apc.QparamSilent: []string{"true"}}
	body, bodyR := hdbPack(t.gmm, req)

	cargs := allocCargs()
	{
		cargs.si = tsi
		cargs.req = cmn.HreqArgs{
			Method: http.MethodPost,
			Base:   tsi.URL(cmn.NetIntraControl),
			Path:   apc.URLPathObjects.S, // no bucket in the URL
			Query:  q,
			Header: http.Header{cos.HdrContentType: []string{cos.ContentBinary}},
			Body:   body,
		}
		if bodyR != nil {
			cargs.req.BodyR = bodyR
		}
		cargs.timeout = hdbTimeout(len(req.In))
	}
	res := t.call(cargs, smap)
	freeCargs(cargs)

	err, status := res.err, res.status
	resp := &apc.HdbResp{}
	if err == nil {
		err = resp.Unpack(cos.NewUnpacker(res.bytes))
	}
	freeCR(res)

	if err != nil {
		return nil, _hdbErr(err, status, tsi)
	}
	if err := resp.Validate(len(req.In)); err != nil {
		return nil, fmt.Errorf("%s: %s: %w", t, tsi.StringEx(), err)
	}
	return resp, nil
}

// pack the request into a buffer from the allocator
func hdbPack(mm *memsys.MMSA, req *cmn.HdbReq) (body []byte, bodyR io.ReadCloser) {
	size := req.PackedSize()
	if size > memsys.MaxPageSlabSize {
		return req.NewPack(), nil
	}
	buf, slab := mm.AllocSize(int64(size))
	body = buf[:size]
	req.PackTo(body)

	b := &hdbBody{buf: body, slab: slab}
	b.r.Reset(body)
	return body, b
}

// TODO: consolidate into a reusable slab-backed reader in memsys
// (compare GuardReader for SGL)
type hdbBody struct {
	mu   sync.Mutex
	r    bytes.Reader
	buf  []byte // nil after Close
	slab *memsys.Slab
}

func (b *hdbBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf == nil {
		return 0, io.ErrClosedPipe
	}
	return b.r.Read(p)
}

func (b *hdbBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf != nil {
		b.slab.Free(b.buf)
		b.buf = nil
	}
	return nil
}

// NOTE:
// - [backward compatibility] pre-5.2 peer will return 400 => fall back to per-object HEADs
// - peer under critical load will return 429 (see objHeadBatch) => no fallback, count peer-busy
// - generally, intra-cluster protocols across nodes running incompatible software versions -
//   and the respective deployments - are not supported

func _hdbErr(err error, status int, tsi *meta.Snode) error {
	switch status {
	case http.StatusBadRequest:
		return fmt.Errorf("%s: %w (%v)", tsi.StringEx(), cmn.ErrHdbUnsupported, err)
	case http.StatusTooManyRequests:
		return fmt.Errorf("%s: %w", tsi.StringEx(), cmn.NewErrTooManyRequests(err, status))
	}
	return fmt.Errorf("%s: %w", tsi.StringEx(), err)
}

func hdbTimeout(num int) time.Duration {
	tout := cmn.Rom.MaxKeepalive()
	if scaled := time.Duration(num) * hdbPerItem; scaled > tout {
		return scaled
	}
	return tout
}

// headObjBcast broadcasts to all targets to find out if anyone has the specified object.
// NOTE: 1) apc.QparamCheckExistsAny to make an extra effort, 2) `ignoreMaintenance`
func (t *target) headObjBcast(lom *core.LOM, smap *smapX) *meta.Snode {
	q := lom.Bck().NewQuery()
	q.Set(apc.QparamSilent, "true")
	// lookup across all mountpaths and copy (ie., restore) if misplaced
	q.Set(apc.QparamFltPresence, strconv.Itoa(apc.FltPresentCluster))
	args := allocBcArgs()
	args.req = cmn.HreqArgs{
		Method: http.MethodHead,
		Path:   apc.URLPathObjects.Join(lom.Bck().Name, cmn.EscapeObjName(lom.ObjName)),
		Query:  q,
	}
	args.ignoreMaintenance = true
	args.smap = smap
	results := t.bcastGroup(args)
	freeBcArgs(args)
	for _, res := range results {
		if res.err == nil {
			si := res.si
			freeBcastRes(results)
			return si
		}
	}
	freeBcastRes(results)
	return nil
}

//
// termination(s)
//

func (t *target) termKaliveX(action string, abort bool) {
	t.keepalive.ctrl(kaSuspendMsg)

	if abort {
		err := fmt.Errorf("%s: term-kalive by %q", t, action)
		xreg.AbortAll(err) // all xactions
	}
}

func (t *target) shutdown(action string) {
	t.regstate.mu.Lock()
	nlog.SetStopping()
	t.regstate.mu.Unlock()

	t.Stop(&errNoUnregister{action})
}

func (t *target) decommission(action string, opts *apc.ActValRmNode) {
	t.regstate.mu.Lock()
	nlog.SetStopping()
	t.regstate.mu.Unlock()

	nlog.Infof("%s: %s %v", t, action, opts)
	fs.Decommission(!opts.RmUserData /*ais metadata only*/)
	cleanupConfigDir(t.Name(), opts.KeepInitialConfig)

	fpath := filepath.Join(cmn.GCO.Get().ConfigDir, dbName)
	if err := cos.RemoveFile(fpath); err != nil { // delete kvdb
		nlog.Errorf("failed to delete kvdb: %v", err)
	}
	if !opts.NoShutdown {
		t.Stop(&errNoUnregister{action})
	}
}

// disable and remove self from cluster map
func (t *target) disable() {
	t.regstate.mu.Lock()

	if t.regstate.disabled.Load() || nlog.Stopping() {
		t.regstate.mu.Unlock()
		return // nothing to do
	}
	smap := t.owner.smap.get()
	startedUp := t.statsT.StartedUp()
	suspend := startedUp && !t.keepalive.paused() // termKaliveX may have paused it
	if suspend {
		t.keepalive.ctrl(kaSuspendMsg)
	}
	if err := t.rmSelf(smap, false); err != nil {
		if suspend {
			t.keepalive.ctrl(kaResumeMsg)
		}
		t.regstate.mu.Unlock()
		return
	}
	t.regstate.disabled.Store(true)
	t.regstate.mu.Unlock()
	nlog.Warningln(t.String(), "disabled and removed self from", smap.String(), "action:", apc.ActSelfRemove)
}

// registers the target again if it was disabled by and internal event
func (t *target) enable() error {
	t.regstate.mu.Lock()

	if !t.regstate.disabled.Load() || nlog.Stopping() {
		t.regstate.mu.Unlock()
		return nil
	}
	if _, err := t.joinCluster(apc.ActSelfJoinTarget); err != nil {
		t.regstate.mu.Unlock()
		nlog.Infoln(t.String(), "failed to re-join:", err)
		return err
	}
	t.regstate.disabled.Store(false)
	startedUp := t.statsT.StartedUp()
	if startedUp {
		t.keepalive.ctrl(kaResumeMsg)
	}
	t.regstate.mu.Unlock()
	nlog.Infoln(t.String(), "is now active")
	return nil
}

// stop gracefully, return from rungroup.run
func (t *target) Stop(err error) {
	if !nlog.Stopping() {
		// vs metasync
		t.regstate.mu.Lock()
		nlog.SetStopping()
		t.regstate.mu.Unlock()
	}
	if err == nil {
		nlog.Infoln("Stopping", t.String())
	} else {
		nlog.Warningln("Stopping", t.String()+":", err)
	}

	wg := &sync.WaitGroup{}
	wg.Go(core.Term)

	xreg.AbortAll(err)

	t.htrun.stop(wg, g.netServ.pub.s != nil && !isErrNoUnregister(err) /*rm from Smap*/)
}
