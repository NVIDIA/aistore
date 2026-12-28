// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/certloader"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/cmn/k8s"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/tracing"
	"github.com/NVIDIA/aistore/xact/xreg"

	jsoniter "github.com/json-iterator/go"
	"github.com/tinylib/msgp/msgp"
)

const (
	dfltDetail = "[control-plane]"
	tagCM      = "recv-clumeta"
)

// extra or extended state - currently, target only
type htext interface {
	interruptedRestarted() (bool, bool)
	canFastRejoin() bool
}

type ratelim struct {
	sync.Map
}

type htrun struct {
	owner struct {
		smap   *smapOwner
		bmd    bmdOwner // interface with proxy and target impl-s
		rmd    *rmdOwner
		config *configOwner
		etl    etlOwner
	}

	// sign/verify
	nodeKeyPair *cos.NodeKeyPair
	svs         svState
	joinSecret  []byte // node-join shared secret; loaded once by initPhase2; TODO: support explicit runtime reload

	keepalive keepaliver
	statsT    stats.Tracker
	si        *meta.Snode  // immutable after init; membership flags live in the Smap
	gmm       *memsys.MMSA // system pagesize-based memory manager and slab allocator
	smm       *memsys.MMSA // small-size allocator (up to 4K)
	ratelim   ratelim
	startup   struct {
		cluster atomic.Int64 // mono.NanoTime() since cluster startup, zero prior to that
		node    atomic.Int64 // ditto - for this node
		joined  atomic.Bool  // self-joined via Smap.Primary (and not via another, possibly provisional, primary)
	}
}

///////////
// htrun //
///////////

// interface guard
var _ core.Node = (*htrun)(nil)

func (h *htrun) Snode() *meta.Snode { return h.si }
func (h *htrun) SID() string        { return h.si.ID() }
func (h *htrun) String() string     { return h.si.String() }

func (h *htrun) Bowner() meta.Bowner { return h.owner.bmd }
func (h *htrun) Sowner() meta.Sowner { return h.owner.smap }

func (h *htrun) StatsUpdater() cos.StatsUpdater { return h.statsT }

func (h *htrun) PageMM() *memsys.MMSA { return h.gmm }
func (h *htrun) ByteMM() *memsys.MMSA { return h.smm }

func (h *htrun) errStopping() error {
	return errors.New(h.si.Name() + " is stopping")
}

func (h *htrun) smapUpdatedCB(newSmap, oldSmap *smapX) {
	if oldSmap == nil {
		return
	}
	prev, self := oldSmap.GetNode(h.SID()), newSmap.GetNode(h.SID())
	if self == nil {
		return
	}
	if prev != nil {
		if prev.Flags == self.Flags {
			return
		}
		nlog.Infoln(h.si.String(), "flags: from", prev.Fl2S(), "to", self.Fl2S())
		if !prev.InMaintOrDecomm() {
			return
		}
	} else if !cos.NodeStateFlags(h.statsT.Get(cos.NodeAlerts)).IsSet(cos.MaintenanceMode) {
		// force-join: the destination Smap may initially omit self
		return
	}
	if !self.InMaintOrDecomm() {
		h.statsT.ClrFlag(cos.NodeAlerts, cos.MaintenanceMode)
		h.keepalive.ctrl(kaResumeMsg)
	}
}

func (h *htrun) parseReq(w http.ResponseWriter, r *http.Request, apireq *apiRequest) (err error) {
	debug.Assert(len(apireq.prefix) != 0)
	apireq.items, err = h.parseURL(w, r, apireq.prefix, apireq.after, false)
	if err != nil {
		return err
	}
	debug.Assert(len(apireq.items) > apireq.bckIdx)
	bckName := apireq.items[apireq.bckIdx]

	if apireq.dpq != nil {
		if err = apireq.dpq.parse(r.URL.RawQuery); err != nil {
			h.writeErr(w, r, err)
			return err
		}
	} else {
		apireq.query = r.URL.Query()
	}

	if apireq.bck, err = newBckFromQ(bckName, apireq.query, apireq.dpq); err != nil {
		h.writeErr(w, r, err)
	}
	return err
}

// same as parseReq, with the query already parsed (e.g., to verify the caller before reading the body)
func (h *htrun) parseReqNoQuery(w http.ResponseWriter, r *http.Request, apireq *apiRequest) (err error) {
	debug.Assert(apireq.dpq != nil)
	apireq.items, err = h.parseURL(w, r, apireq.prefix, apireq.after, false)
	if err != nil {
		return err
	}
	bckName := apireq.items[apireq.bckIdx]
	if apireq.bck, err = newBckFromQ(bckName, nil, apireq.dpq); err != nil {
		h.writeErr(w, r, err)
	}
	return err
}

// nil-safe
func (h *htrun) siWithFlags(smap *smapX) *meta.Snode {
	if smap == nil || !h.ClusterStarted() {
		return h.si
	}
	return smap.WithFlags(h.si)
}

func (h *htrun) cluMeta(opts cmetaFillOpt) (*cluMeta, error) {
	cm := &cluMeta{}
	if voteInProgress() != nil {
		cm.Flags = cm.Flags.Set(cos.VoteInProgress)
	}
	if h.ClusterStarted() {
		cm.Flags = cm.Flags.Set(cos.ClusterStarted)
	}
	if !opts.skipConfig {
		var err error
		cm.Config, err = h.owner.config.get()
		if err != nil {
			return nil, err
		}
	}
	smap := h.owner.smap.get()
	cm.SI = h.siWithFlags(smap)
	// don't send Smap when it is undergoing changes (and is about to get metasync-ed)
	if !opts.skipSmap {
		cm.Smap = smap
	}
	if !opts.skipBMD {
		cm.BMD = h.owner.bmd.get()
	}
	if !opts.skipRMD {
		cm.RMD = h.owner.rmd.get()
	}
	if !opts.skipEtlMD {
		cm.EtlMD = h.owner.etl.get()
	}

	if h.si.IsTarget() && opts.fillRebMarker {
		rebInterrupted, restarted := opts.htext.interruptedRestarted()
		if rebInterrupted {
			cm.Flags = cm.Flags.Set(cos.RebalanceInterrupted)
		}
		if restarted {
			cm.Flags = cm.Flags.Set(cos.NodeRestarted)
			if !rebInterrupted && opts.htext.canFastRejoin() {
				cm.Flags = cm.Flags.Set(cos.FastRejoin)
			}
		}
	}
	if !opts.skipPrimeTime && smap.IsPrimary(h.si) {
		cm.PrimeTime = time.Now().UnixNano()
	}
	return cm, nil
}

func (h *htrun) recvCluMeta(body []byte) (*cluMeta, error) {
	var cm cluMeta
	if err := jsoniter.Unmarshal(body, &cm); err != nil {
		return nil, fmt.Errorf(cmn.FmtErrUnmarshal, h, tagCM, cos.BHead(body), err)
	}
	return &cm, nil
}

// usage: [API call => handler => ClusterStartedWithRetry ]
func (h *htrun) cluStartedWithRetry() bool {
	if clutime := h.startup.cluster.Load(); clutime > 0 {
		return true
	}
	if !h.NodeStarted() {
		return false
	}
	time.Sleep(time.Second)
	clutime := h.startup.cluster.Load()
	if clutime == 0 {
		nlog.ErrorDepth(1, fmt.Sprintf("%s: cluster is starting up", h))
	}
	return clutime > 0
}

func (h *htrun) ClusterStarted() bool { return h.startup.cluster.Load() > 0 } // see also: p.ready()

func (h *htrun) markClusterStarted() {
	h.startup.cluster.Store(mono.NanoTime())
	h.statsT.SetFlag(cos.NodeAlerts, cos.ClusterStarted)

	// set sign/verify
	h.svs.set(cmn.Rom.SignVerifyEnabled())
}

func (h *htrun) NodeStarted() bool { return h.startup.node.Load() > 0 }

func (h *htrun) markNodeStarted() {
	h.startup.node.Store(mono.NanoTime())
	h.statsT.SetFlag(cos.NodeAlerts, cos.NodeStarted)
}

func (h *htrun) regNetHandlers(networkHandlers []networkHandler) {
	var (
		path   string
		config = cmn.GCO.Get()
	)

	// debug (n/a in production)
	for r, nh := range debug.Handlers() {
		handlePub(r, nh)
	}

	debug.Assert(config.HostNet.UseIntraControl, "see LocalConfig.Validate()")
	for _, nh := range networkHandlers {
		var (
			reg     bool
			hasCtrl = nh.net.isSet(accessNetIntraControl)
			hasData = nh.net.isSet(accessNetIntraData)
		)

		if nh.r[0] == '/' { // absolute path
			path = nh.r
		} else {
			path = cos.JoinW0(apc.Version, nh.r)
		}

		debug.Assert(nh.net != 0)

		if nh.net.isSet(accessNetPublic) {
			handlePub(path, nh.h)
			reg = true
		}

		if hasCtrl {
			handleControl(path, nh.h)
			reg = true
		}

		if hasData {
			if config.HostNet.UseIntraData {
				handleData(path, nh.h)
				reg = true
			} else if !hasCtrl {
				// Intra-data collapses to intra-control when a separate
				// intra-data listener is not configured.
				handleControl(path, nh.h)
				reg = true
			}
		}

		debug.Assert(reg, nh.r, nh.net)
	}

	// common Prometheus
	if handler := h.statsT.PromHandler(); handler != nil {
		nh := networkHandler{r: "/" + apc.Metrics, h: handler.ServeHTTP}
		path := nh.r // absolute
		handlePub(path, nh.h)
	}
}

// resolve node networking and initialize Snode (steps 1 thru 4); in particular:
// - pick addresses
// - decide effective IP family
// - initialize effective networking state (do not mutate config)
// - init net servers/muxers
// see also: docs/networking.md
func (h *htrun) initPhase1(config *cmn.Config) {
	var (
		pubAddr  meta.NetInfo
		pubExtra []meta.NetInfo
		ctrlAddr meta.NetInfo
		dataAddr meta.NetInfo
		port     = strconv.Itoa(config.HostNet.Port)
		proto    = config.Net.HTTP.Proto
		useIPv6  = config.Net.UseIPv6
	)
	addrList, err := getLocalIPs(useIPv6)
	if err != nil {
		if !useIPv6 {
			cos.ExitLogf("failed to get local IPv4 addr list: %v", err)
		}
		// v6 was explicitly requested (and failed) - try fallback to IPv4
		var nested error

		useIPv6 = false
		addrList, nested = getLocalIPs(false /*useIPv6*/)
		if nested != nil {
			cos.ExitLogf("failed to get local IP addr list: %v (nested: %v)", err, nested)
		}
		nlog.Warningf("no usable IPv6 addresses found (%v) - falling back to IPv4 ...", err)
	}

	if l := len(addrList); l > 1 {
		if config.HostNet.Hostname == "" || cmn.Rom.V(4, cos.ModAIS) {
			nlog.Infoln(l, "local unicast IPs:")
			for _, addr := range addrList {
				nlog.Infoln("\t", addr.String())
			}
		}
	}

	// 1. pub net

	// the "hostname" field can be a single IP address or DNS hostname;
	// it can also be a comma-separated list of IP addresses (or DNS hostnames), in which case the function
	// returns pub = list[0] and extra = list[1:]
	pub, extra := multihome(config.HostNet.Hostname)

	if k8s.IsK8s() && config.HostNet.Hostname != "" {
		// K8s: skip IP addr validation
		// public hostname could be a load balancer's external IP or a service DNS
		nlog.Infoln("K8s deployment: skipping hostname validation for", config.HostNet.Hostname)
		pubAddr.Init(proto, pub, port)
	} else if err = initNetInfo(&pubAddr, addrList, proto, config.HostNet.Hostname, port, useIPv6); err != nil {
		cos.ExitLogf("failed to select %s IP/hostname: %v", cmn.NetPublic, err)
	}

	// multi-home (when config.HostNet.Hostname is a comma-separated list)
	// using the same pub port
	if l := len(extra); l > 0 {
		pubExtra = make([]meta.NetInfo, l)
		for i, addr := range extra {
			pubExtra[i].Init(proto, addr, port)
		}
		// already logged (pub, extra)
	} else {
		var s string
		if config.HostNet.Hostname != "" {
			s = " (config: " + config.HostNet.Hostname + ")"
		}
		nlog.Infof("%s (user) access: %v%s", cmn.NetPublic, pubAddr, s)
	}

	// 2. intra-cluster (5.0 update: intra-net is always different from pub)
	debug.Assert(config.HostNet.UseIntraControl)

	icport := strconv.Itoa(config.HostNet.PortIntraControl)
	err = initNetInfo(&ctrlAddr, addrList, proto, config.HostNet.HostnameIntraControl, icport, useIPv6)
	if err != nil {
		cos.ExitLogf("failed to select %s IP/hostname: %v", cmn.NetIntraControl, err)
	}
	var s string
	if config.HostNet.HostnameIntraControl != "" {
		s = " (config: " + config.HostNet.HostnameIntraControl + ")"
	}
	nlog.Infof("%s access: %v%s", cmn.NetIntraControl, ctrlAddr, s)

	dataAddr = ctrlAddr
	if config.HostNet.UseIntraData {
		idport := strconv.Itoa(config.HostNet.PortIntraData)
		err = initNetInfo(&dataAddr, addrList, proto, config.HostNet.HostnameIntraData, idport, useIPv6)
		if err != nil {
			cos.ExitLogf("failed to select %s IP/hostname: %v", cmn.NetIntraData, err)
		}
		var s string
		if config.HostNet.HostnameIntraData != "" {
			s = " (config: " + config.HostNet.HostnameIntraData + ")"
		}
		nlog.Infof("%s access: %v%s", cmn.NetIntraData, dataAddr, s)
	}

	// 3. validate
	mustDiffer(pubAddr,
		config.HostNet.Port,
		true,
		ctrlAddr,
		config.HostNet.PortIntraControl,
		config.HostNet.UseIntraControl,
		"pub/ctl",
	)
	mustDiffer(pubAddr,
		config.HostNet.Port,
		true,
		dataAddr,
		config.HostNet.PortIntraData,
		config.HostNet.UseIntraData,
		"pub/data",
	)

	// 4. new Snode
	h.si = &meta.Snode{
		PubNet:     pubAddr,
		ControlNet: ctrlAddr,
		DataNet:    dataAddr,
	}
	if l := len(pubExtra); l > 0 {
		h.si.PubExtra = make([]meta.NetInfo, l)
		copy(h.si.PubExtra, pubExtra)
		nlog.Infof("%s (multihome) access: %v and %v", cmn.NetPublic, pubAddr, h.si.PubExtra)
	}

	var ctlbuf, tcpbuf int
	if !h.si.IsProxy() { // proxies retain OS defaults, regardless of L4 config
		tcpbuf = config.Net.L4.BufSize()
		if !config.HostNet.UseIntraData {
			// collapsed mode: apply target data socket buffer sizing to the shared listener
			ctlbuf = tcpbuf
		}
	}

	// pub-net
	muxers := newMuxers(tracing.IsEnabled())
	g.netServ.pub = &netServer{muxers: muxers, sndRcvBufSize: tcpbuf, useIPv6: useIPv6, reqNet: reqNetPub}

	// intra-control
	debug.Assert(config.HostNet.UseIntraControl, "see LocalNetConfig.Validate")
	muxers = newMuxers(false /*enableTracing*/)
	g.netServ.control = &netServer{muxers: muxers, sndRcvBufSize: ctlbuf, lowLatencyToS: true, useIPv6: useIPv6, reqNet: reqNetCtrl}

	// intra-data
	g.netServ.data = g.netServ.control
	if config.HostNet.UseIntraData {
		// is separately configured
		muxers = newMuxers(false /*enableTracing*/)
		g.netServ.data = &netServer{muxers: muxers, sndRcvBufSize: tcpbuf, useIPv6: useIPv6, reqNet: reqNetData}
	}

	// since v5.0
	debug.Assert(g.netServ.pub != g.netServ.control && g.netServ.pub != g.netServ.data)
}

func mustDiffer(ip1 meta.NetInfo, port1 int, use1 bool, ip2 meta.NetInfo, port2 int, use2 bool, tag string) {
	if !use1 || !use2 {
		return
	}
	if ip1.Hostname == ip2.Hostname && port1 == port2 {
		cos.ExitLogf("%s: cannot use the same IP:port (%s) for two networks", tag, ip1)
	}
}

// phase2 init (part of the Run()):
// - TLS/clients
// - metadata owners (singletons)
// - cluster key
// - housekeep: memsys; rate-limit-prune
func (h *htrun) initPhase2(config *cmn.Config) {
	debug.Assert(g.netServ.control != nil && g.netServ.data != nil && g.netServ.pub != nil) // (phase1 above)
	if secretPath := config.Auth.NodeJoinSecretPath(); secretPath != "" {
		var err error
		if h.joinSecret, err = loadNodeJoinSecret(secretPath); err != nil {
			cos.ExitLog(err)
		}
	}

	// before newTLS() below & before intra-cluster clients
	if config.Net.HTTP.UseHTTPS {
		if err := certloader.Init(h.statsT, config.Net.HTTP.Certificate, config.Net.HTTP.CertKey); err != nil {
			cos.ExitLog(err)
		}
		if config.Net.HTTP.Pub != nil && config.Net.HTTP.Pub.Enabled() {
			if err := certloader.Pub.Init(config.Net.HTTP.Pub.Certificate, config.Net.HTTP.Pub.CertKey); err != nil {
				cos.ExitLog(err)
			}
		}
	}

	initCtrlClient(config, g.netServ.control.useIPv6)
	initDataClient(config, g.netServ.data.useIPv6)

	h.owner.smap = newSmapOwner(config, h.si.IsTarget())
	h.owner.rmd = newRMDOwner(config)
	h.owner.rmd.load()

	h.svs.init()

	h.gmm = memsys.PageMM()
	h.gmm.RegWithHK()
	h.smm = memsys.ByteMM()
	h.smm.RegWithHK()

	hk.Reg("rate-limit"+hk.NameSuffix, h.ratelim.housekeep, hk.PruneRateLimiters)
}

// Node signing keypairs are ephemeral and regenerated on every `aisnode` restart.
// Therefore, every restarted node must self-join and replace its Smap entry,
// even when its daemon ID, network endpoints, and flags remain unchanged.
//
// A quick crash-restart sequence creates a narrow propagation window:
//
// 1. a node terminates without removing itself from Smap;
// 2. it restarts with the same identity and endpoints but a new keypair;
// 3. the primary accepts its self-join and updates the node's Smap entry;
// 4. until that Smap version reaches all peers, they still verify the node
//     using its previous key.
//
// During this window, the restarted node must not originate signed
// intra-cluster requests to peers that may still hold the previous Smap.

// always generate upon restart and keep in memory only (see extended comment above)
func (h *htrun) newKeyPair(sid, daeType string) *cos.NodeKeyPair {
	err := cos.ValidateDaemonID(sid)
	cos.AssertNoErr(err) // FATAL

	pub, priv, err := cos.GenerateNodeKeyPair()
	if err != nil {
		sname := meta.Tname(sid)
		if daeType == apc.Proxy {
			sname = meta.Pname(sid)
		}
		cos.ExitLogf("failed to generate node key pair for %s: %v", sname, err)
	}
	h.nodeKeyPair = cos.NewNodeKeyPair(priv, pub)
	return h.nodeKeyPair
}

// at startup, check this Snode vs locally stored Smap replica (NOTE: some errors are FATAL)
func (h *htrun) loadSmap() (smap *smapX, reliable bool) {
	smap = newSmap()
	fromPath, err := h.owner.smap.load(smap)
	if err != nil {
		nlog.Errorln(h.String(), "failed to load Smap:", err, "- reinitializing")
		return nil, false
	}
	if fromPath == "" {
		return nil, false // no local replica of a cluster map - bootstrapping (joining from scratch)
	}

	if err := smap.checkSoftVersion(); err != nil {
		cos.ExitLog(err)
	}
	// preserve the same HRW inputs on every copy of this Smap (see meta.HrwProxy)
	node := smap.GetNode(h.SID())
	if node == nil {
		var (
			config = cmn.GCO.Get()
			s      string
		)
		if h.si.IsTarget() {
			s = " and target mountpaths"
		}
		cos.ExitLogf("%s: %s (self) is not present in loaded %s at %s; check config dir %s%s; remove stale Smap copies before restarting",
			cmn.BadSmapPrefix, h.si.String(), smap.StringEx(), fromPath, config.ConfigDir, s)
	}
	if node.Type() != h.si.Type() {
		cos.ExitLogf("%s: %s is %q while the node in the loaded %s is %q", cmn.BadSmapPrefix,
			h.si, h.si.Type(), smap.StringEx(), node.Type())
		return nil, false
	}

	// endpoints may change on restart (e.g., in K8s)
	if _, err := smap.IsDupNet(h.si); err != nil {
		nlog.Warningln(err, "- proceeding with the loaded", smap.String(), "anyway...")
	}
	return smap, true
}

func (h *htrun) setDaemonConfigMsg(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg, query url.Values) {
	var (
		transient = cos.IsParseBool(query.Get(apc.QparamTransient))
		toUpdate  = &cmn.ConfigToSet{}
	)
	if err := cos.MorphMarshal(msg.Value, toUpdate); err != nil {
		h.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, h, msg.Action, msg.Value, err)
		return
	}

	co := h.owner.config
	co.Lock()
	err := setConfig(toUpdate, transient)
	co.Unlock()
	if err != nil {
		h.writeErr(w, r, err)
	}
}

func (h *htrun) setDaemonConfigQuery(w http.ResponseWriter, r *http.Request) {
	var (
		query     = r.URL.Query()
		transient = cos.IsParseBool(query.Get(apc.QparamTransient))
		toUpdate  = &cmn.ConfigToSet{}
	)
	if err := toUpdate.FillFromQuery(query); err != nil {
		h.writeErr(w, r, err)
		return
	}

	co := h.owner.config
	co.Lock()
	err := setConfig(toUpdate, transient)
	co.Unlock()
	if err != nil {
		h.writeErr(w, r, err)
	}
}

func (h *htrun) run(config *cmn.Config) error {
	var (
		tlsDflt, tlsPub *tls.Config
		logger          = log.New(&nlogWriter{}, "net/http err: ", 0) // a wrapper to log http.Server errors
	)
	if config.Net.HTTP.UseHTTPS {
		c, err := newTLS(&config.Net.HTTP.TLSConf, certloader.Default)
		if err != nil {
			cos.ExitLog(err)
		}
		tlsDflt, tlsPub = c, c
		if config.Net.HTTP.Pub != nil && config.Net.HTTP.Pub.Enabled() {
			c2, err2 := newTLS(config.Net.HTTP.Pub, certloader.Pub)
			if err2 != nil {
				cos.ExitLog(err2)
			}
			tlsPub = c2
		}
	}

	debug.Assert(config.HostNet.UseIntraControl, "see LocalConfig.Validate()")
	go func() {
		_ = g.netServ.control.listen(h.si.ControlNet.TCPEndpoint(), logger, tlsDflt, config)
	}()

	if config.HostNet.UseIntraData {
		go func() {
			_ = g.netServ.data.listen(h.si.DataNet.TCPEndpoint(), logger, tlsDflt, config)
		}()
	}

	ep := h._pubListenEP(config)
	if !h.pubAddrAny(config) {
		// multihome: listen on additional configured pub addr-s
		for _, pubExtra := range h.si.PubExtra {
			h._listen(pubExtra, logger, tlsPub, config, g.netServ.pub.useIPv6)
		}
	}

	return g.netServ.pub.listen(ep, logger, tlsPub, config) // stay here
}

// public endpoint to listen on
func (h *htrun) _pubListenEP(config *cmn.Config) string {
	if h.pubAddrAny(config) {
		return ":" + h.si.PubNet.Port
	}
	return h.si.PubNet.TCPEndpoint()
}

// TODO: consider using `flock` (bind-and-close iterations do not prevent a race)
//
// the risk of "overlapping" aisnode run - (which'll fail shortly with "bind: address already in use"
// but not before triggering (`NodeRestartedPrev` => GFN) sequence)
// - this risk exists;
// that's why we go extra length:
// - bind (and close) the same local endpoints this node is about to listen on;
// - do not dial - the advertised address may be a proxying LB or K8s gateway
// (that accepts connections whether or not any node is behind it)
func (h *htrun) epsInUse(config *cmn.Config) string {
	var (
		lc      net.ListenConfig
		timeout = config.Timeout.MaxKeepalive.D()
		sleep   = cos.ProbingFrequency(timeout)
		eps     = h._allListenEPs(config)
	)
	for _, ep := range eps {
		for elapsed := time.Duration(0); ; elapsed += sleep {
			ln, err := lc.Listen(context.Background(), "tcp", ep)
			if err == nil {
				ln.Close()
				break
			}
			if !errors.Is(err, syscall.EADDRINUSE) {
				nlog.Warningln("failed to probe", ep, "[", err, "]") // (listen will fail with the same)
				break
			}
			if elapsed >= timeout {
				return ep
			}
			time.Sleep(sleep)
		}
	}
	return ""
}

// all local endpoints this node listens on
func (h *htrun) _allListenEPs(config *cmn.Config) []string {
	eps := []string{h.si.ControlNet.TCPEndpoint()}
	if config.HostNet.UseIntraData {
		eps = append(eps, h.si.DataNet.TCPEndpoint())
	}
	eps = append(eps, h._pubListenEP(config))
	if !h.pubAddrAny(config) {
		for _, pubExtra := range h.si.PubExtra {
			eps = append(eps, pubExtra.TCPEndpoint())
		}
	}
	return eps
}

func (h *htrun) _listen(pubExtra meta.NetInfo, logger *log.Logger, tlsConf *tls.Config, config *cmn.Config, useIPv6 bool) {
	debug.Assert(pubExtra.Port == h.si.PubNet.Port, "expecting the same TCP port for all multi-home interfaces")
	debug.Assert(g.netServ.pub.reqNet == reqNetPub)
	server := &netServer{
		muxers:        g.netServ.pub.muxers,
		sndRcvBufSize: g.netServ.pub.sndRcvBufSize,
		useIPv6:       useIPv6, // in fact, expecting the same TCP port _and_ the same IP family as PubNet
		reqNet:        reqNetPub,
		ktlsTx:        g.netServ.pub.ktlsTx,
	}
	ep := pubExtra.TCPEndpoint()
	go func() {
		_ = server.listen(ep, logger, tlsConf, config)
	}()
	g.netServ.pubExtra = append(g.netServ.pubExtra, server)
}

// return true to start listening on `INADDR_ANY:PubNet.Port`
func (h *htrun) pubAddrAny(config *cmn.Config) bool {
	switch {
	case h.si.ControlNet.Port == h.si.PubNet.Port:
		return false
	case config.HostNet.UseIntraData && h.si.DataNet.Port == h.si.PubNet.Port:
		return false
	default:
		return true
	}
}

// remove self from Smap (if required), terminate http, and wait (w/ timeout)
// for running xactions to abort
func (h *htrun) stop(wg *sync.WaitGroup, rmFromSmap bool) {
	const sleep = time.Second >> 1

	if rmFromSmap {
		smap := h.owner.smap.get()
		if err := h.rmSelf(smap, true); err != nil && !cos.IsErrRetriableConn(err) {
			nlog.Warningln(err)
		}
	}
	nlog.Infoln("Shutting down HTTP")

	wg.Go(func() {
		time.Sleep(sleep)
		shuthttp()
	})

	var flt xreg.Flt
	entry := xreg.GetRunning(&flt)
	if entry != nil {
		time.Sleep(sleep)
		entry = xreg.GetRunning(&flt)
		if entry != nil {
			nlog.Warningln("Timed out waiting for", entry.Kind(), "... to stop")
		}
	}

	if h.si.IsTarget() {
		wg.Wait()
	}
}

//
// intra-cluster IPC, control plane
// call another target or a proxy; optionally, include a json-encoded body
//

func (h *htrun) _call(si *meta.Snode, bargs *bcastArgs, results *bcastResults) {
	cargs := allocCargs()
	{
		cargs.si = si
		cargs.req = bargs.req
		cargs.timeout = bargs.timeout
	}
	cargs.req.Base = si.URL(bargs.network)
	if bargs.req.BodyR != nil {
		cargs.req.BodyR, _ = bargs.req.BodyR.(cos.ReadOpenCloser).Open()
	}
	cargs.cresv = bargs.cresv
	res := h.call(cargs, bargs.smap)
	if bargs.noResults {
		freeCR(res) // discard right away
	} else {
		results.mu.Lock()
		results.s = append(results.s, res)
		results.mu.Unlock()
	}
	freeCargs(cargs)
}

// Intra-cluster Timeout Handling
// * well-known assorted timeouts map to statically-configured http.Clients:
//   - 0 or "timeout.cplane_operation"  => g.client.cplane  (keepalive probes, implicit default)
//   - "timeout.max_keepalive"          => g.client.maxkalive (bcastGroup default; broadcast fanout)
//   - apc.DefaultTimeout               => g.client.control (config "client_timeout")
//   - apc.LongTimeout                  => g.client.data    (config "client_long_timeout")
//   - explicit timeouts use per-call context.WithTimeout via ReqWith;
//     routed to control or data client based on duration
//   - with alt_tls_dns_name: long calls to a known node's public URL use controlLong (see below)
//
// * an actual timeout error will look like url.Error with Timeout() == true
func (args *callArgs) client() (*http.Client, bool) {
	switch args.timeout {
	case 0, g.client.cplane.Timeout:
		return g.client.cplane, false
	case g.client.maxkalive.Timeout:
		return g.client.maxkalive, false
	case apc.DefaultTimeout:
		return g.client.control, false
	case apc.LongTimeout:
		return g.client.data, false
	default:
		if args.timeout > g.client.control.Timeout {
			return g.client.data, true
		}
		return g.client.control, true
	}
}

func (h *htrun) call(args *callArgs, smap *smapX) (res *callResult) {
	var (
		req  *http.Request
		resp *http.Response
		sid  = unknownDaemonID
	)
	res = allocCR()
	if args.si != nil {
		sid = args.si.ID()
		res.si = args.si
	}

	debug.Assert(args.si != nil || args.req.Base != "") // either destination `si` or base

	// intra-cluster routing:
	// - si == nil: raw/base-URL call with no trusted destination peer, e.g.:
	//   bootstrap-phase join, health probe, force-join across clusters) =>
	//   do not stamp sender headers
	// - si != nil with explicit Base: stamp only if Base matches the peer's
	//   control- or data-net URL
	var isIntra bool
	if args.si != nil {
		if args.req.Base == "" {
			args.req.Base = args.si.ControlNet.URL
			isIntra = true
		} else {
			isIntra = args.req.Base == args.si.ControlNet.URL || args.req.Base == args.si.DataNet.URL
		}
	}

	client, withCancel := args.client()

	// switch long calls to a node's public URL to controlLong (accepts alt_tls_dns_name);
	// data client also serves external destinations and must not
	if g.client.controlLong != nil && client == g.client.data && args.si != nil && args.req.Base == args.si.PubNet.URL {
		client = g.client.controlLong
	}

	if withCancel {
		var cancel context.CancelFunc
		req, _, cancel, res.err = args.req.ReqWith(args.timeout)
		if res.err == nil {
			if (req.Method == http.MethodPost || req.Method == http.MethodPut) &&
				// caller controls content-type:
				// - non-JSON content can be set into args.req.Header, with subsequent
				// - req.Req() => cmn.CopyHeaders() to the resulting `req` here
				req.Header.Get(cos.HdrContentType) == "" {
				req.Header.Set(cos.HdrContentType, cos.ContentJSON)
			}
			defer cancel()
		}
	} else {
		req, res.err = args.req.Req()
	}
	if res.err != nil {
		if args.req.BodyR != nil {
			cos.Close(args.req.BodyR)
		}
		return res
	}

	// stamp intra-cluster sender identity only on intra-control calls
	if isIntra {
		h.setIntraHdrs(req, smap, args.si != nil)
	}
	req.Header.Set(cos.HdrUserAgent, apc.HdrUA)

	resp, res.err = client.Do(req)
	if res.err != nil {
		res.details = dfltDetail // tcp level, e.g.: connection refused
		cmn.HreqFree(req)
		return res
	}

	_doResp(args, req, resp, res, isIntra)
	resp.Body.Close()
	cmn.HreqFree(req)

	// keep-alive operates strictly between the primary and all other nodes:
	// the primary tracks every peer (to short-circuit explicit heartbeats),
	// and every non-primary tracks the primary. Skip the rest - target<->target,
	// non-primary<->non-primary, etc. - where the recorded timestamp has no reader
	if sid != unknownDaemonID && smap.Primary != nil {
		if h.si.ID() == smap.Primary.ID() || sid == smap.Primary.ID() {
			h.keepalive.heardFrom(sid)
		}
	}
	return res
}

// clear intra-cluster headers
// - this caller's identity must fully replace the orig. sender's, if any
// - case in point: relay via forwardLSO (+ general protection)
// stamp intra-cluster sender headers
// - caller must ensure the destination is on intra-net
// - see also namesake t.setIntraHdrs - a helper for external packages to call their own in another target
// callers must call setIntraHdrs after:
// - r.URL.Path is done and won't change
// - ditto, r.Body and ContentLength
func (h *htrun) setIntraHdrs(req *http.Request, smap *smapX, peerPresent bool) {
	if len(req.Header) > 0 {
		// skip stdlib textproto.CanonicalMIMEHeaderKey overhead
		delete(req.Header, apc.HdrSenderNonce)
		delete(req.Header, apc.HdrSenderSig)

		if smap.vstr == "" {
			delete(req.Header, apc.HdrSenderIsPrimary)
			delete(req.Header, apc.HdrSenderSmapVer)
		} else if !smap.IsPrimary(h.si) {
			delete(req.Header, apc.HdrSenderIsPrimary)
		}
	}

	// apc.HdrSenderID and apc.HdrSenderName are always set (below)
	if smap.vstr != "" {
		if smap.IsPrimary(h.si) {
			req.Header.Set(apc.HdrSenderIsPrimary, "true")
		}
		req.Header.Set(apc.HdrSenderSmapVer, smap.vstr)
	}
	req.Header.Set(apc.HdrSenderID, h.SID())
	req.Header.Set(apc.HdrSenderName, h.si.Name())

	if peerPresent && h.svs.sign() {
		h.signIntra(req, smap)
	}
}

// strip the forwarding hop before public dispatch
func delIntraHdrs(hdr http.Header) {
	delete(hdr, apc.HdrSenderID)
	delete(hdr, apc.HdrSenderName)
	delete(hdr, apc.HdrSenderIsPrimary)
	delete(hdr, apc.HdrSenderSmapVer)
	delete(hdr, apc.HdrSenderNonce)
	delete(hdr, apc.HdrSenderSig)
}

// sign an intra-cluster control-plane request with this node's signing key
func (h *htrun) signIntra(req *http.Request, smap *smapX) {
	sb := sbAlloc()
	sv := newSigner(req, h, sb, smap.version())
	sv.sign(h.SID()) // sv.sig points into sb (recycled below)

	// transmit everything the receiver can't derive from the request itself:
	// - smap-ver and nonce are both in the signed payload (see svPayload)
	// - smap-ver is already set above (by setIntraHdrs)
	req.Header.Set(apc.HdrSenderNonce, strconv.FormatUint(sv.nonce, 10))
	req.Header.Set(apc.HdrSenderSig, string(sv.sig)) // string() copies before sbFree

	sbFree(sb)
}

// when enabled, verify the control request using the sender's key from the Smap
func (h *htrun) verifyIntra(r *http.Request, snode *meta.Snode, sid, sname string, smap *smapX) (int, error) {
	if !cmn.Rom.SignVerifyEnabled() {
		return 0, nil
	}
	debug.Assert(len(h.si.VerifyingKey) == cos.NodeSigningPublicKeySize)

	// - a present signature is always verified
	// - a missing one is rejected only when _strict_ (ie., out of grace window)
	svgrp, err := svgrpFromHdr(r.Header)
	if err != nil {
		return 0, err
	}
	if svgrp == nil {
		// with two specific exceptions for 'not-signed'
		if _isPlainHealth(r) || !h.svs.strict() {
			return 0, nil
		}
		var (
			now    = mono.NanoTime()
			config = cmn.GCO.Get()
		)
		if h.cluUptime(now) < config.Timeout.Startup.D() {
			return 0, nil
		}
		return http.StatusUnauthorized,
			fmt.Errorf("%s: unsigned intra-cluster request from %s", h, sname)
	}
	sv := newVerifier(r, h, svgrp)
	if ecode, err := sv.verify(sid, snode, smap); err != nil {
		return ecode, fmt.Errorf("%s: invalid signature for intra-cluster request from %s: %w", h, sname, err)
	}

	return 0, nil
}

// NOTE:
// even in the strict-verify mode, making an exception for pre-join/startup control plane -
// namely, health ping
func _isPlainHealth(r *http.Request) bool {
	return r.Method == http.MethodGet && r.URL.Path == apc.URLPathHealth.S
}

func _doResp(args *callArgs, req *http.Request, resp *http.Response, res *callResult, isIntra bool) {
	res.status = resp.StatusCode
	res.header = resp.Header

	// err == nil && bad status: resp.Body contains the error message
	if res.status >= http.StatusBadRequest {
		if args.req.Method == http.MethodHead {
			msg := resp.Header.Get(apc.HdrError)
			res.err = res.herr(req, msg)
		} else {
			b := cmn.NewBuffer()
			b.ReadFrom(resp.Body)
			res.err = res.herr(req, b.String())
			cmn.FreeBuffer(b)
		}
		res.details = res.err.Error()
		return
	}

	// read and decode via call-result-value (`cresv`), if provided;
	// otherwise, read and return bytes for the caller to unmarshal
	if args.cresv != nil {
		res.v = args.cresv.newV()
		args.cresv.read(res, resp.Body)
	} else if args.req.Method != http.MethodHead { // ref: "response to a HEAD method should not have a body"
		res.read(resp.Body, resp.ContentLength, isIntra)
	}
}

//
// intra-cluster IPC, control plane: notify another node
//

func (h *htrun) notifyTerm(n core.Notif, err error, aborted bool) {
	h._nfy(n, err, apc.Finished, aborted)
}
func (h *htrun) notifyProgress(n core.Notif) { h._nfy(n, nil, apc.Progress, false) }

func (h *htrun) _nfy(n core.Notif, err error, upon string, aborted bool) {
	var (
		smap  = h.owner.smap.get()
		dsts  = n.Subscribers()
		msg   = n.ToNotifMsg(aborted)
		args  = allocBcArgs()
		nodes = args.selected
	)
	debug.Assert(upon == apc.Progress || upon == apc.Finished)
	if len(dsts) == 1 && dsts[0] == equalIC {
		for pid, psi := range smap.Pmap {
			if smap.IsIC(psi) && pid != h.si.ID() && !psi.InMaintOrDecomm() {
				nodes = append(nodes, psi)
			}
		}
	} else {
		for _, dst := range dsts {
			debug.Assert(dst != equalIC)
			if si := smap.GetActiveNode(dst); si != nil {
				nodes = append(nodes, si)
			} else {
				nlog.Errorln(&errNodeNotFound{si: h.si, smap: smap, msg: "failed to notify", id: dst})
			}
		}
	}
	if err != nil {
		msg.ErrMsg = err.Error()
		msg.AbortedX = aborted
	}
	msg.NodeID = h.si.ID()
	if len(nodes) == 0 {
		nlog.Errorf("%s: have no nodes to send [%s] notification", h, &msg)
		return
	}
	path := apc.URLPathNotifs.Join(upon)
	args.req = cmn.HreqArgs{Method: http.MethodPost, Path: path, Body: cos.MustMarshal(&msg)}
	args.network = cmn.NetIntraControl
	args.timeout = cmn.Rom.MaxKeepalive()
	args.selected = nodes
	args.nodeCount = len(nodes)
	args.smap = smap
	args.noResults = true
	_ = h.bcastSelected(args)
	freeBcArgs(args)
}

//
// intra-cluster comm
//

// bcastGroup broadcasts a message to a specific group of nodes: targets, proxies, all.
func (h *htrun) bcastGroup(args *bcastArgs) sliceResults {
	if args.smap == nil {
		args.smap = h.owner.smap.get()
	}
	present := args.smap.isPresent(h.si)
	if args.network == "" {
		args.network = cmn.NetIntraControl
	}
	debug.AssertFunc(func() bool { return cmn.NetworkIsKnown(args.network) })
	if args.timeout == 0 {
		args.timeout = cmn.Rom.MaxKeepalive()
	}

	switch args.to {
	case core.Targets:
		args.nodes = []meta.NodeMap{args.smap.Tmap}
		args.nodeCount = len(args.smap.Tmap)
		if present && h.si.IsTarget() {
			args.nodeCount--
		}
	case core.Proxies:
		args.nodes = []meta.NodeMap{args.smap.Pmap}
		args.nodeCount = len(args.smap.Pmap)
		if present && h.si.IsProxy() {
			args.nodeCount--
		}
	case core.AllNodes:
		args.nodes = []meta.NodeMap{args.smap.Pmap, args.smap.Tmap}
		args.nodeCount = len(args.smap.Pmap) + len(args.smap.Tmap)
		if present {
			args.nodeCount--
		}
	case core.SelectedNodes:
		args.nodeCount = len(args.nodes)
		debug.Assert(args.nodeCount > 0)
	default:
		debug.Assert(false, args.to)
	}
	return h.bcastNodes(args)
}

// broadcast to the specified destinations (`bargs.nodes`)
// (if specified, `bargs.req.BodyR` must implement `cos.ReadOpenCloser`)
func (h *htrun) bcastNodes(bargs *bcastArgs) sliceResults {
	var (
		results bcastResults
		wg      cos.WG
	)
	if bargs.allAtOnce {
		wg = &sync.WaitGroup{}
	} else {
		wg = cos.NewClusterWaitGroup(sys.NumCPU(), bargs.nodeCount)
	}
	f := func(si *meta.Snode) { h._call(si, bargs, &results); wg.Done() }
	debug.Assert(len(bargs.selected) == 0)
	if !bargs.noResults {
		results.s = allocBcastRes(bargs.nodeCount)
	}
	for _, nodeMap := range bargs.nodes {
		for _, si := range nodeMap {
			if si.ID() == h.si.ID() {
				continue
			}
			if !bargs.ignoreMaintenance && si.InMaintOrDecomm() {
				continue
			}
			wg.Add(1)
			go f(si)
		}
	}
	wg.Wait()
	return results.s
}

func (h *htrun) bcastSelected(bargs *bcastArgs) sliceResults {
	var (
		results bcastResults
		wg      = cos.NewClusterWaitGroup(sys.NumCPU(), bargs.nodeCount)
		f       = func(si *meta.Snode) { h._call(si, bargs, &results); wg.Done() }
	)
	debug.Assert(len(bargs.selected) > 0)
	if !bargs.noResults {
		results.s = allocBcastRes(len(bargs.selected))
		if bargs.timeout == 0 {
			bargs.timeout = cmn.Rom.MaxKeepalive()
		}
	}
	for _, si := range bargs.selected {
		debug.AssertFunc(func() bool { return si.ID() != h.si.ID() })
		wg.Add(1)
		go f(si)
	}
	wg.Wait()
	return results.s
}

// call all active targets except `except`
func (h *htrun) bcastExcept(bargs *bcastArgs, except *meta.Snode) sliceResults {
	var results bcastResults

	bargs.nodeCount = bargs.smap.CountTargets() - 1 /*except*/
	wg := cos.NewClusterWaitGroup(sys.NumCPU(), bargs.nodeCount)

	f := func(si *meta.Snode) {
		h._call(si, bargs, &results)
		wg.Done()
	}
	if !bargs.noResults {
		results.s = allocBcastRes(bargs.nodeCount)
		if bargs.timeout == 0 {
			bargs.timeout = cmn.Rom.MaxKeepalive()
		}
	}

	var n int
	for _, si := range bargs.smap.Tmap {
		if si.ID() == h.si.ID() || si.ID() == except.ID() || si.InMaintOrDecomm() {
			continue
		}
		n++
		wg.Add(1)
		go f(si)
	}
	debug.Assert(n > 0)
	wg.Wait()

	return results.s
}

func (h *htrun) bcastAsyncIC(msg *actMsgExt) {
	var (
		wg   = &sync.WaitGroup{}
		smap = h.owner.smap.get()
		args = allocBcArgs()
	)
	args.req = cmn.HreqArgs{Method: http.MethodPost, Path: apc.URLPathIC.S, Body: cos.MustMarshal(msg)}
	args.network = cmn.NetIntraControl
	args.timeout = cmn.Rom.MaxKeepalive()
	for pid, psi := range smap.Pmap {
		if pid == h.si.ID() || !smap.IsIC(psi) || smap.GetActiveNode(pid) == nil {
			continue
		}
		wg.Add(1)
		go func(si *meta.Snode) {
			cargs := allocCargs()
			{
				cargs.si = si
				cargs.req = args.req
				cargs.timeout = args.timeout
			}
			res := h.call(cargs, smap)
			freeCargs(cargs)
			freeCR(res) // discard right away
			wg.Done()
		}(psi)
	}
	wg.Wait()
	freeBcArgs(args)
}

func (h *htrun) bcastAndRespond(w http.ResponseWriter, r *http.Request, args *bcastArgs) {
	results := h.bcastGroup(args)
	for _, res := range results {
		if res.err != nil {
			h.writeErr(w, r, res.toErr())
			break
		}
	}
	freeBcastRes(results)
}

//
// parsing helpers
//

// remove validated fields and return the resulting slice
func (h *htrun) parseURL(w http.ResponseWriter, r *http.Request, itemsPresent []string, itemsAfter int, splitAfter bool) ([]string, error) {
	items, err := cmn.ParseURL(r.URL.Path, itemsPresent, itemsAfter, splitAfter)
	if err != nil {
		h.writeErr(w, r, err)
	}
	return items, err
}

func (h *htrun) writeMsgPack(w http.ResponseWriter, v msgp.Encodable, tag string) (ok bool) {
	var (
		err       error
		buf, slab = h.gmm.AllocSize(cmn.MsgpLsoBufSize) // max size
		mw        = msgp.NewWriterBuf(w, buf)
	)
	w.Header().Set(cos.HdrContentType, cos.ContentMsgPack)
	if err = v.EncodeMsg(mw); err == nil {
		err = mw.Flush()
	}
	slab.Free(buf)
	if err == nil {
		return true
	}
	h.logerr(tag, v, err)
	return false
}

func (h *htrun) writeJSON(w http.ResponseWriter, r *http.Request, v any, tag string) {
	if err := _writejs(w, r, v); err != nil {
		h.logerr(tag, v, err)
	}
}

func (h *htrun) writeJoinJSON(w http.ResponseWriter, r *http.Request, v any, tag, domain string) {
	if len(h.joinSecret) == 0 {
		h.writeJSON(w, r, v, tag)
		return
	}
	body, err := jsoniter.Marshal(v)
	if err == nil {
		hdr := w.Header()
		hdr.Set(cos.HdrContentType, cos.ContentJSONCharsetUTF)
		hdr.Set(cos.HdrContentLength, strconv.Itoa(len(body)))
		signNodeJoin(domain, h.joinSecret, body, hdr)
		_, err = w.Write(body)
	}
	if err != nil {
		h.logerr(tag, v, err)
	}
}

// same as above with boolean return to facilitate early termination
func (h *htrun) writeJS(w http.ResponseWriter, r *http.Request, v any, tag string) bool {
	if err := _writejs(w, r, v); err != nil {
		h.logerr(tag, v, err)
		return false
	}
	return true
}

func _writejs(w http.ResponseWriter, r *http.Request, v any) (err error) {
	hdr := w.Header()
	hdr.Set(cos.HdrContentType, cos.ContentJSONCharsetUTF)
	if isBrowser(r.Header.Get(cos.HdrUserAgent)) {
		var out []byte
		if out, err = jsoniter.MarshalIndent(v, "", "    "); err == nil {
			hdr.Set(cos.HdrContentLength, strconv.Itoa(len(out)))
			// NOTE: Strict-Transport-Security
			hdr.Set(cos.HdrHSTS, "max-age=31536000; includeSubDomains")
			_, err = w.Write(out)
		}
	} else { // previously: new-encoder(w).encode(v) (non-browser client)
		j := cos.JSON.BorrowStream(nil)
		j.WriteVal(v)
		j.WriteRaw("\n")
		if err = j.Error; err == nil {
			b := j.Buffer()
			hdr.Set(cos.HdrContentLength, strconv.Itoa(len(b)))
			_, err = w.Write(b)

			// NOTE: consider http.NewResponseController(w).Flush()
		}
		cos.JSON.ReturnStream(j)
	}
	return
}

// See https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/User-Agent
// and https://developer.mozilla.org/en-US/docs/Web/HTTP/Browser_detection_using_the_user_agent
func isBrowser(userAgent string) bool {
	return strings.HasPrefix(userAgent, "Mozilla/5.0")
}

// json/msgpack response write failure
func (h *htrun) logerr(tag string, v any, err error) {
	const maxl = 48
	var efmt string
	if nlog.Stopping() {
		return
	}

	if v != nil {
		efmt = fmt.Sprintf("message: {%+v", v)
		if len(efmt) > maxl {
			efmt = efmt[:maxl] + "...}"
		} else {
			efmt += "}"
		}
	}
	efmt = tag + " response error: %v, " + efmt + " at "

	// build msg
	var (
		sb cos.SB
	)
	sb.Init(cos.KiB)
	sb.WriteString(fmt.Sprintf(efmt, err))

	for i := 1; i < 4; i++ {
		_, file, line, ok := runtime.Caller(i)
		if !ok {
			break
		}
		if i > 1 {
			sb.WriteString(" <- ")
		}
		f := filepath.Base(file)
		sb.WriteString(f)
		sb.WriteUint8(':')
		sb.WriteInt(line)
	}
	msg := sb.String()

	if cos.IsClientGone(err) {
		nlog.Infoln("Warning: [client gone]", msg)
	} else {
		nlog.Errorln(msg)
	}
	h.statsT.Inc(stats.ErrHTTPWriteCount)
}

func _parseNCopies(value any) (copies int64, err error) {
	switch v := value.(type) {
	case string:
		copies, err = strconv.ParseInt(v, 10, 16)
	case float64:
		copies = int64(v)
	default:
		err = fmt.Errorf("failed to parse 'copies' (%v, %T) - unexpected type", value, value)
	}
	return
}

func _checkAction(msg *apc.ActMsg, expectedActions ...string) (err error) {
	found := false
	for _, action := range expectedActions {
		found = found || msg.Action == action
	}
	if !found {
		err = fmt.Errorf(fmtErrInvaldAction, msg.Action, expectedActions)
	}
	return
}

//
// common cplane cont-d
//

// see related "GET(what)" set of APIs: api/cluster and api/daemon
// the enum itself in api/apc/query
func (h *htrun) httpdaeget(w http.ResponseWriter, r *http.Request, query url.Values, htext htext) {
	var (
		body any
		what = query.Get(apc.QparamWhat)
	)
	switch what {
	case apc.WhatNodeConfig:
		var (
			out    cmn.Config
			config = cmn.GCO.Get()
		)
		// hide secret
		out = *config
		out.Auth = config.Auth.PublicClone()
		body = &out
	case apc.WhatSmap:
		body = h.owner.smap.get()
	case apc.WhatBMD:
		body = h.owner.bmd.get()
	case apc.WhatSmapVote:
		// intra-control only (primary startup, force-join): carries the full cluster config
		if net := _reqNet(r); net != reqNetCtrl {
			h.writeErr(w, r, errReqNet(h, reqNetCtrl, net), http.StatusForbidden)
			return
		}
		var err error
		body, err = h.cluMeta(cmetaFillOpt{htext: htext, skipPrimeTime: true})
		if err != nil {
			nlog.Errorln("clu-meta failure:", err)
		} else {
			w.Header().Set(apc.HdrNodeVersion, cmn.VersionAIStore)
		}
	case apc.WhatSnode:
		body = h.siWithFlags(h.owner.smap.get())
	case apc.WhatLog:
		if cos.IsParseBool(query.Get(apc.QparamAllLogs)) {
			tempdir := h.sendAllLogs(w, r, query)
			if tempdir != "" {
				err := os.RemoveAll(tempdir)
				debug.AssertNoErr(err)
			}
		} else {
			h.sendOneLog(w, r, query)
		}
		return
	case apc.WhatNodeStats:
		statsNode := h.statsT.GetStats()
		statsNode.Snode = h.siWithFlags(h.owner.smap.get())
		if cos.AcceptsMsgPack(r.Header) {
			h.writeMsgPack(w, statsNode, "httpdaeget-"+what)
			return
		}
		body = statsNode
	case apc.WhatMetricNames:
		body = h.statsT.GetMetricNames()
	case apc.WhatSoftwareVersion:
		writeXid(w, daemon.version)
		return
	case apc.WhatCertificate: // (see also: daeLoadX509, cluLoadX509)
		props := certloader.Mgr.Props()
		if len(props) == 0 {
			h.writeErr(w, r, certloader.ErrNoCerts, http.StatusNotFound)
			return
		}
		body = props
	default:
		h.writeErrf(w, r, "invalid '%s' request: unrecognized 'what=%s' query", r.URL.Path, what)
		return
	}
	h.writeJSON(w, r, body, "httpdaeget-"+what)
}

func (h *htrun) statsAndStatus() (ds *stats.NodeStatus) {
	smap := h.owner.smap.get()
	ds = &stats.NodeStatus{
		Node: stats.Node{
			Snode: h.siWithFlags(smap),
		},
		Cluster: cos.NodeStateInfo{
			Flags: cos.NodeStateFlags(h.statsT.Get(cos.NodeAlerts)),
		},
		SmapVersion:    smap.Version,
		MemCPUInfo:     apc.GetMemCPU(),
		DeploymentType: deploymentType(),
		Version:        daemon.version,
		BuildTime:      daemon.buildTime,
		K8sPodName:     os.Getenv(env.AisK8sPod),
	}
	switch {
	case ds.Snode.InMaint():
		ds.Status = apc.NodeMaintenance
	case ds.Snode.Flags.IsSet(meta.SnodeDecomm):
		ds.Status = apc.NodeDecommission
	}
	return ds
}

func (h *htrun) sendAllLogs(w http.ResponseWriter, r *http.Request, query url.Values) string {
	sev := query.Get(apc.QparamLogSev)
	tempdir, archname, err := h.targzLogs(sev)
	if err != nil {
		h.writeErr(w, r, err)
		return tempdir
	}
	fh, err := os.Open(archname)
	if err != nil {
		h.writeErr(w, r, err)
		return tempdir
	}
	buf, slab := h.gmm.Alloc()
	if written, err := io.CopyBuffer(w, fh, buf); err != nil {
		nlog.Errorf("failed to read %s: %v (written=%d)", archname, err, written)
	}
	cos.Close(fh)
	slab.Free(buf)
	return tempdir
}

func (h *htrun) sendOneLog(w http.ResponseWriter, r *http.Request, query url.Values) {
	sev := query.Get(apc.QparamLogSev)
	log, err := sev2Logname(sev)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	fh, err := os.Open(log)
	if err != nil {
		ecode := cos.Ternary(cos.IsNotExist(err), http.StatusNotFound, http.StatusInternalServerError)
		h.writeErr(w, r, err, ecode)
		return
	}
	soff := query.Get(apc.QparamLogOff)
	if soff != "" {
		var (
			off   int64
			err   error
			finfo os.FileInfo
		)
		off, err = strconv.ParseInt(soff, 10, 64)
		if err == nil {
			finfo, err = os.Stat(log)
			if err == nil {
				if siz := finfo.Size(); off > siz {
					err = fmt.Errorf("log likely rotated (offset %d, size %d)", off, siz)
				}
			}
		}
		if err == nil {
			_, err = fh.Seek(off, io.SeekStart)
		}
		if err != nil {
			cos.Close(fh)
			h.writeErr(w, r, err)
			return
		}
	}
	buf, slab := h.gmm.Alloc()
	if written, err := io.CopyBuffer(w, fh, buf); err != nil {
		// at this point, http err must be already on its way
		nlog.Errorf("failed to read %s: %v (written=%d)", log, err, written)
	}
	cos.Close(fh)
	slab.Free(buf)
}

// see also: cli 'log get --all'
func (h *htrun) targzLogs(severity string) (tempdir, archname string, _ error) {
	logdir := cmn.GCO.Get().LogDir
	dentries, err := os.ReadDir(logdir)
	if err != nil {
		return "", "", fmt.Errorf("read-logdir %s: %w", logdir, err)
	}

	tempdir = filepath.Join(os.TempDir(), "aislogs-"+h.SID())
	if err := cos.CreateDir(tempdir); err != nil {
		return "", "", fmt.Errorf("create-tempdir %s: %w", tempdir, err)
	}

	wfh, erw := os.CreateTemp(tempdir, "")
	if erw != nil {
		return "", "", fmt.Errorf("create-archive %s/<...>: %w", tempdir, erw)
	}

	archname = wfh.Name()
	aw := archive.NewWriter(archive.ExtTarGz, wfh, nil /*checksum*/, nil /*opts*/)

	e := _targzLogs(aw, logdir, severity, dentries)
	if err := aw.Fini(); err != nil && e == nil {
		e = err
	}
	wfh.Close()

	return tempdir, archname, e
}

func _targzLogs(aw archive.Writer, logdir, severity string, dentries []os.DirEntry) error {
	for _, dent := range dentries {
		if !dent.Type().IsRegular() {
			continue
		}
		finfo, errV := dent.Info()
		if errV != nil {
			continue
		}
		fullPath := filepath.Join(logdir, finfo.Name())
		if !logname2Sev(fullPath, severity) {
			continue
		}

		rfh, errO := os.Open(fullPath)
		if errO != nil {
			if cos.IsNotExist(errO) {
				continue
			}
			return fmt.Errorf("open-log %s: %w", fullPath, errO)
		}

		oah := cos.SimpleOAH{Size: finfo.Size(), Atime: finfo.ModTime().UnixNano()}
		err := aw.Write(finfo.Name(), oah, rfh)
		rfh.Close()
		if err != nil {
			return fmt.Errorf("write-arch-log %s: %w", fullPath, err)
		}
	}

	return nil
}

func sev2Logname(severity string) (log string, err error) {
	var (
		dir = cmn.GCO.Get().LogDir
		sev = apc.LogInfo[0] // default
	)
	if severity != "" {
		sev = strings.ToLower(severity)[0]
	}
	switch sev {
	case apc.LogInfo[0]:
		log = filepath.Join(dir, nlog.InfoLogName())
	case apc.LogWarn[0], apc.LogErr[0]:
		log = filepath.Join(dir, nlog.ErrLogName())
	default:
		err = fmt.Errorf("unknown log severity %q", severity)
	}
	return
}

func logname2Sev(fname, severity string) bool {
	log, err := sev2Logname(severity)
	if err != nil {
		nlog.Warningln(err)
		return false
	}
	i := strings.LastIndexByte(log, '.')
	if i < 0 {
		nlog.Warningf("%q: unexpected log name format", log)
		return false
	}
	return strings.Contains(fname, log[i:])
}

//
// HTTP err + spec message + code + stats
//

const Silent = 1

func (*htrun) writeErr(w http.ResponseWriter, r *http.Request, err error, ecode ...int) {
	cmn.WriteErr(w, r, err, ecode...) // [ecode[, silent]]
}

func (*htrun) writeErrMsg(w http.ResponseWriter, r *http.Request, msg string, ecode ...int) {
	cmn.WriteErrMsg(w, r, msg, ecode...) // [ecode[, silent]]
}

func (h *htrun) writeErrSilentf(w http.ResponseWriter, r *http.Request, ecode int, format string, a ...any) {
	err := fmt.Errorf(format, a...)
	h.writeErr(w, r, err, ecode, Silent)
}

func (h *htrun) writeErrStatusf(w http.ResponseWriter, r *http.Request, ecode int, format string, a ...any) {
	err := fmt.Errorf(format, a...)
	h.writeErrMsg(w, r, err.Error(), ecode)
}

func (h *htrun) writeErrf(w http.ResponseWriter, r *http.Request, format string, a ...any) {
	err := fmt.Errorf(format, a...)
	if cos.IsNotExist(err) {
		h.writeErrMsg(w, r, err.Error(), http.StatusNotFound)
	} else {
		h.writeErrMsg(w, r, err.Error())
	}
}

func (h *htrun) writeErrURL(w http.ResponseWriter, r *http.Request) {
	if r.URL.Scheme != "" {
		h.writeErrf(w, r, "request '%s %s://%s' from %s: invalid URL path", r.Method, r.URL.Scheme, r.URL.Path, r.RemoteAddr)
		return
	}
	// ignore GET /favicon.ico by Browsers
	if r.URL.Path == "/favicon.ico" || r.URL.Path == "favicon.ico" {
		return
	}
	h.writeErrf(w, r, "invalid request URI: '%s %s' from %s", r.Method, r.RequestURI, r.RemoteAddr)
}

func (h *htrun) writeErrAct(w http.ResponseWriter, r *http.Request, action string) {
	err := cmn.InitErrHTTP(r, fmt.Errorf("invalid action %q", action), 0)
	h.writeErr(w, r, err)
	cmn.FreeHterr(err)
}

// health client: perform intra-cluster call on the public handler p/t.healthHandler
func (h *htrun) reqHealth(si *meta.Snode, tout time.Duration, q url.Values, smap *smapX, retry bool) ([]byte, int, error) {
	var (
		path  = apc.URLPathHealth.S
		url   = si.URL(cmn.NetIntraControl)
		cargs = allocCargs()
	)
	{
		cargs.si = si
		cargs.req = cmn.HreqArgs{Method: http.MethodGet, Base: url, Path: path, Query: q}
		cargs.timeout = tout
	}
	res := h.call(cargs, smap) // note canonical h.call => setIntraHdrs path
	b, status, err := res.bytes, res.status, res.err
	freeCR(res)

	// a successful public probe would mask the primary conflict
	if err == nil || isErrPrimaryConflict(err) {
		freeCargs(cargs)
		return b, status, err
	}

	ni, no := h.si.String(), si.StringEx()
	if cmn.Rom.V(5, cos.ModKalive) {
		nlog.Warningln(ni, "failed req-health:", no, "tout", tout, "err: [", err, status, "]")
	}

	// retry via public URL is a reachability fallback only - intentionally not including
	// intra-cluster headers (and optionally - signature); scenarios:
	// - retrying when about to remove node 'si' from the cluster map, or
	// - about to elect a new primary;
	// - not checking `IsErrDNSLookup` and similar
	// - ie., not trying to narrow down (compare w/ slow-keepalive)
	if retry && si.PubNet.Hostname != si.ControlNet.Hostname {
		u := si.URL(cmn.NetPublic)
		cargs.req.Base = u
		res = h.call(cargs, smap)
		b, status, err = res.bytes, res.status, res.err
		freeCR(res)
		if err != nil {
			nlog.Warningln(ni, "failed req-health retry:", no, "via pub", u, "tout", tout, "err: [", err, status, "]")
		}
	}

	freeCargs(cargs)
	return b, status, err
}

// - utilizes reqHealth (above) to discover a _better_ Smap, if exists
// - via getMaxCii.do()
// - checkAll: query all nodes
// - consider adding max-ver BMD bit here as well (TODO)
func (h *htrun) bcastHealth(smap *smapX, checkAll bool) (*cos.NodeStateInfo, int /*num confirmations*/) {
	if !smap.isValid() {
		nlog.Errorf("%s: cannot execute with invalid %s", h, smap)
		return nil, 0
	}
	c := h.bcastCii(smap, checkAll)

	// log
	b, err := jsoniter.MarshalIndent(c.maxNsti.Smap, "", "    ")
	debug.AssertNoErr(err)
	nlog.Infoln(string(b))
	nlog.Infoln("flags:", c.maxNsti.Flags.String())

	return c.maxNsti, c.cnt
}

func (h *htrun) bcastCii(smap *smapX, checkAll bool) *getMaxCii {
	c := &getMaxCii{
		h:        h,
		maxNsti:  &cos.NodeStateInfo{},
		query:    url.Values{apc.QparamClusterInfo: []string{"true"}},
		timeout:  cmn.Rom.CplaneOperation(),
		checkAll: checkAll,
	}
	smap.fill(c.maxNsti)

	h._bch(c, smap, apc.Proxy)
	if checkAll || (c.cnt < maxVerConfirmations && smap.CountActiveTs() > 0) {
		h._bch(c, smap, apc.Target)
	}

	return c
}

func (h *htrun) _bch(c *getMaxCii, smap *smapX, nodeTy string) {
	var (
		wg       cos.WG
		i, count int
		nodemap  = smap.Pmap
	)
	if nodeTy == apc.Target {
		nodemap = smap.Tmap
	}
	if c.checkAll {
		wg = cos.NewClusterWaitGroup(sys.NumCPU(), len(nodemap))
	} else {
		// quorum-bounded: this path does not broadcast to all nodes;
		// keep it locally bounded at ~2x maxVerConfirmations
		count = min(sys.MaxParallelism(), maxVerConfirmations<<1)
		wg = cos.NewLimitedWaitGroup(count, len(nodemap) /*have*/)
	}
	for sid, si := range nodemap {
		if sid == h.si.ID() {
			continue
		}
		if si.InMaintOrDecomm() {
			continue
		}
		if count > 0 && count < len(nodemap) && i > count {
			if c.haveEnough() {
				break
			}
		}
		wg.Add(1)
		i++
		go c.do(si, wg, smap)
	}
	wg.Wait()
}

//
// metasync Rx
//

// TODO: reinforce - make it another `ensure*` method
func (h *htrun) warnMsync(r *http.Request, smap *smapX) {
	const (
		tag = "metasync-recv"
	)
	if !smap.isValid() {
		return
	}
	pid := r.Header.Get(apc.HdrSenderID)
	psi := smap.GetNode(pid)
	if psi == nil {
		err := &errNodeNotFound{si: h.si, smap: smap, msg: tag + " warning:", id: pid}
		nlog.Warningln(err)
	} else if !smap.isPrimary(psi) {
		nlog.Warningln(h.String(), tag, "expecting primary, got", psi.StringEx(), smap.StringEx())
	}
}

func logmsync(lver int64, revs revs, msg *actMsgExt, sender string, opts ...string) { // sender [, what, luuid]
	const tag = "msync Rx:"
	var (
		what  string
		uuid  = revs.uuid()
		lv    = "v" + strconv.FormatInt(lver, 10)
		luuid string
	)
	switch len(opts) {
	case 0:
		what = revs.String()
		if uuid != "" {
			what += "[" + uuid + "]"
		}
	case 1:
		what = opts[0]
		if strings.IndexByte(what, '[') < 0 {
			if uuid != "" {
				what += "[" + uuid + "]"
			}
		}
	default:
		what = opts[0]
		luuid = opts[1]
		lv += "[" + luuid + "]"
	}
	// different uuids (clusters) - versions cannot be compared
	if luuid != "" && uuid != "" && uuid != luuid {
		nlog.InfoDepth(1, "Warning", tag, what, "( different cluster", lv, msg.String(), "<--", sender, msg.String(), ")")
		return
	}

	// compare l(ocal) and newly received
	switch {
	case lver == revs.version():
		s := "( same"
		if lver == 0 {
			s = "( initial"
		}
		nlog.InfoDepth(1, tag, what, s, lv, msg.String(), "<--", sender, ")")
	case lver > revs.version():
		nlog.InfoDepth(1, "Warning", tag, what, "( down from", lv, msg.String(), "<--", sender, msg.String(), ")")
	default:
		nlog.InfoDepth(1, tag, "new", what, "( have", lv, msg.String(), "<--", sender, ")")
	}
}

// return extracted (new) config with associated action message; otherwise error
func (h *htrun) extractConfig(payload msPayload, sender string) (*globalConfig, *actMsgExt, error) {
	confValue, ok := payload[revsConfTag]
	if !ok {
		return nil, nil, nil
	}

	var (
		newConfig = &globalConfig{}
		msg       = &actMsgExt{}
		reader    = bytes.NewBuffer(confValue)
	)
	if err1 := newConfig._decode(reader, "extractConfig"); err1 != nil {
		err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "new Config", cos.BHead(confValue), err1)
		return nil, nil, err
	}
	if msgValue, ok := payload[revsConfTag+revsActionTag]; ok {
		if err1 := jsoniter.Unmarshal(msgValue, msg); err1 != nil {
			err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "action message", cos.BHead(msgValue), err1)
			return newConfig, nil, err
		}
	}
	config := cmn.GCO.Get()
	if cmn.Rom.V(4, cos.ModAIS) {
		logmsync(config.Version, newConfig, msg, sender, newConfig.String(), config.UUID)
	}
	if newConfig.version() <= config.Version && msg.Action != apc.ActPrimaryForce {
		if newConfig.version() < config.Version {
			return newConfig, msg, newErrDowngrade(h.si, config.String(), newConfig.String())
		}
		newConfig = nil
	}

	return newConfig, msg, nil
}

// return extracted (new) etl metadata with associated action message; otherwise error
func (h *htrun) extractEtlMD(payload msPayload, sender string) (*etlMD, *actMsgExt, error) {
	etlMDValue, ok := payload[revsEtlMDTag]
	if !ok {
		return nil, nil, nil
	}
	var (
		newMD  = newEtlMD()
		msg    = &actMsgExt{}
		reader = bytes.NewBuffer(etlMDValue)
	)
	if _, err1 := jsp.Decode(reader, newMD, newMD.JspOpts(), "extractEtlMD"); err1 != nil {
		err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "new EtlMD", cos.BHead(etlMDValue), err1)
		return nil, nil, err
	}
	if msgValue, ok := payload[revsEtlMDTag+revsActionTag]; ok {
		if err1 := jsoniter.Unmarshal(msgValue, msg); err1 != nil {
			err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "action message", cos.BHead(msgValue), err1)
			return newMD, nil, err
		}
	}

	etlMD := h.owner.etl.get()
	if cmn.Rom.V(4, cos.ModAIS) {
		logmsync(etlMD.Version, newMD, msg, sender)
	}
	if newMD.version() <= etlMD.version() && msg.Action != apc.ActPrimaryForce {
		if newMD.version() < etlMD.version() {
			return newMD, msg, newErrDowngrade(h.si, etlMD.String(), newMD.String())
		}
		newMD = nil
	}

	return newMD, msg, nil
}

// return extracted (new) Smap with associated action message; otherwise error
func (h *htrun) extractSmap(payload msPayload, sender string, skipValidation bool) (*smapX, *actMsgExt, error) {
	const (
		act = "extract-smap"
	)
	smapValue, ok := payload[revsSmapTag]
	if !ok {
		return nil, nil, nil
	}

	var (
		newSmap = &smapX{}
		msg     = &actMsgExt{}
		reader  = bytes.NewBuffer(smapValue)
	)
	if _, err1 := jsp.Decode(reader, newSmap, newSmap.JspOpts(), act); err1 != nil {
		return nil, nil, fmt.Errorf(cmn.FmtErrUnmarshal, h, "new Smap", cos.BHead(smapValue), err1)
	}
	if err := newSmap.checkSoftVersion(); err != nil {
		return nil, nil, err
	}
	if msgValue, ok := payload[revsSmapTag+revsActionTag]; ok {
		if err1 := jsoniter.Unmarshal(msgValue, msg); err1 != nil {
			err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "action message", cos.BHead(msgValue), err1)
			return newSmap, nil, err
		}
	}
	if skipValidation || (msg.Action == apc.ActPrimaryForce && newSmap.isValid()) {
		return newSmap, msg, nil
	}

	var (
		smap        = h.owner.smap.get()
		curVer      = smap.version()
		isManualReb = msg.Action == apc.ActRebalance && msg.Value != nil
	)
	if newSmap.version() == curVer && !isManualReb && smap.SoftVersion == newSmap.SoftVersion {
		return nil, nil, nil
	}
	if !newSmap.isValid() {
		return newSmap, msg, cmn.NewErrFailedTo(h, "extract", newSmap, newSmap.validate())
	}

	if !newSmap.isPresent(h.si) {
		err := &errSelfNotFound{act: act, si: h.si, smap: newSmap}
		if msg.Action != apc.ActPrimaryForce {
			return newSmap, msg, err
		}

		nlog.Warningln(err, "- proceeding with force")
		return newSmap, msg, nil
	}

	if err := smap.validateUUID(h.si, newSmap, sender, cieSmapUUIDRecv); err != nil {
		return newSmap, msg, err // FATAL: cluster integrity error
	}

	if cmn.Rom.V(4, cos.ModAIS) {
		logmsync(smap.Version, newSmap, msg, sender, newSmap.String(), smap.UUID)
	}
	_, sameOrigin, _, eq := smap.Compare(&newSmap.Smap)
	debug.Assert(sameOrigin)
	if newSmap.version() < curVer && !newSmap.higherSoftVersion(smap) {
		if !eq {
			err := newErrDowngrade(h.si, smap.StringEx(), newSmap.StringEx())
			return newSmap, msg, err
		}
		nlog.Warningf("%s: %s and %s are otherwise identical", h.si, newSmap.StringEx(), smap.StringEx())
		newSmap = nil
	}

	return newSmap, msg, nil
}

// return extracted (new) RMD with associated action message; otherwise error
func (h *htrun) extractRMD(payload msPayload, sender string) (*rebMD, *actMsgExt, error) {
	rmdValue, ok := payload[revsRMDTag]
	if !ok {
		return nil, nil, nil
	}

	var (
		newRMD = &rebMD{}
		msg    = &actMsgExt{}
	)
	if err1 := jsoniter.Unmarshal(rmdValue, newRMD); err1 != nil {
		err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "new RMD", cos.BHead(rmdValue), err1)
		return nil, nil, err
	}
	if msgValue, ok := payload[revsRMDTag+revsActionTag]; ok {
		if err1 := jsoniter.Unmarshal(msgValue, msg); err1 != nil {
			err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "action message", cos.BHead(msgValue), err1)
			return newRMD, nil, err
		}
	}

	rmd := h.owner.rmd.get()
	logmsync(rmd.Version, newRMD, msg, sender, newRMD.String(), rmd.CluID)

	if msg.Action == apc.ActPrimaryForce {
		return newRMD, msg, nil
	}

	if newRMD.CluID != "" && newRMD.CluID != rmd.CluID && rmd.CluID != "" {
		err := h.owner.rmd.newClusterIntegrityErr(h.String(), newRMD.CluID, rmd.CluID, rmd.Version)
		cos.ExitLog(err) // FATAL
		return newRMD, msg, err
	}

	if newRMD.version() <= rmd.version() && msg.Action != apc.ActPrimaryForce {
		if newRMD.version() < rmd.version() {
			return newRMD, msg, newErrDowngrade(h.si, rmd.String(), newRMD.String())
		}
		newRMD = nil
	}

	return newRMD, msg, nil
}

// return extracted (new) BMD with associated action message; otherwise error
func (h *htrun) extractBMD(payload msPayload, sender string) (*bucketMD, *actMsgExt, error) {
	bmdValue, ok := payload[revsBMDTag]
	if !ok {
		return nil, nil, nil
	}

	var (
		newBMD = &bucketMD{}
		msg    = &actMsgExt{}
		reader = bytes.NewBuffer(bmdValue)
	)
	if _, err1 := jsp.Decode(reader, newBMD, newBMD.JspOpts(), "extractBMD"); err1 != nil {
		err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "new BMD", cos.BHead(bmdValue), err1)
		return nil, nil, err
	}
	if msgValue, ok := payload[revsBMDTag+revsActionTag]; ok {
		if err1 := jsoniter.Unmarshal(msgValue, msg); err1 != nil {
			err := fmt.Errorf(cmn.FmtErrUnmarshal, h, "action message", cos.BHead(msgValue), err1)
			return newBMD, nil, err
		}
	}

	bmd := h.owner.bmd.get()
	if cmn.Rom.V(4, cos.ModAIS) {
		logmsync(bmd.Version, newBMD, msg, sender, newBMD.String(), bmd.UUID)
	}
	// skip older iff not transactional - see t.receiveBMD()
	if h.si.IsTarget() && msg.UUID != "" {
		return newBMD, msg, nil
	}
	if newBMD.version() <= bmd.version() && msg.Action != apc.ActPrimaryForce {
		if newBMD.version() < bmd.version() {
			return newBMD, msg, newErrDowngrade(h.si, bmd.StringEx(), newBMD.StringEx())
		}
		newBMD = nil
	}

	return newBMD, msg, nil
}

func (h *htrun) receiveSmap(newSmap *smapX, msg *actMsgExt, payload msPayload, sender string, cb smapUpdatedCB) error {
	if newSmap == nil {
		return nil
	}
	smap := h.owner.smap.get()
	logmsync(smap.Version, newSmap, msg, sender, newSmap.StringEx(), smap.UUID)

	if !newSmap.isPresent(h.si) {
		return &errSelfNotFound{act: "receive-smap", si: h.si, smap: newSmap}
	}
	return h.owner.smap.synchronize(h.si, newSmap, payload, cb)
}

func (h *htrun) receiveEtlMD(newEtlMD *etlMD, msg *actMsgExt, payload msPayload, sender string, cb func(ne, oe *etlMD)) (err error) {
	if newEtlMD == nil {
		return
	}
	etlMD := h.owner.etl.get()
	logmsync(etlMD.Version, newEtlMD, msg, sender)

	h.owner.etl.Lock()
	etlMD = h.owner.etl.get()
	if newEtlMD.version() <= etlMD.version() && msg.Action != apc.ActPrimaryForce {
		h.owner.etl.Unlock()
		if newEtlMD.version() < etlMD.version() {
			err = newErrDowngrade(h.si, etlMD.String(), newEtlMD.String())
		}
		return
	}
	err = h.owner.etl.putPersist(newEtlMD, payload)
	h.owner.etl.Unlock()
	debug.AssertNoErr(err)

	if cb != nil {
		cb(newEtlMD, etlMD)
	}
	return
}

// under lock
func (h *htrun) _recvCfg(newConfig *globalConfig, msg *actMsgExt, payload msPayload) (err error) {
	config := cmn.GCO.Get()
	if newConfig.version() <= config.Version && msg.Action != apc.ActPrimaryForce {
		if newConfig.version() == config.Version {
			return
		}
		return newErrDowngrade(h.si, config.String(), newConfig.String())
	}
	if config.UUID != "" && config.UUID != newConfig.UUID {
		err = fmt.Errorf("%s: cluster configs have different UUIDs: (curr %q vs new %q)", ciError(cieConfigUUID), config.UUID, newConfig.UUID)
		if msg.Action != apc.ActPrimaryForce {
			return err
		}
		nlog.Warningln(err, "- proceeding with force")
	}

	// the primary has already validated - staying in-sync memory-wise
	if err := cmn.GCO.Update(&newConfig.ClusterConfig); err != nil {
		debug.AssertNoErr(err)
		return err
	}
	return h.owner.config.persist(newConfig, payload)
}

func (h *htrun) extractRevokedTokenList(payload msPayload, sender string) (*tokenList, *actMsgExt, error) {
	var (
		msg       = &actMsgExt{}
		bytes, ok = payload[revsTokenTag]
	)
	if !ok {
		return nil, nil, nil
	}
	if msgValue, ok := payload[revsTokenTag+revsActionTag]; ok {
		if err := jsoniter.Unmarshal(msgValue, msg); err != nil {
			err = fmt.Errorf(cmn.FmtErrUnmarshal, h, "action message", cos.BHead(msgValue), err)
			return nil, nil, err
		}
	}
	tokenList := &tokenList{}
	if err := jsoniter.Unmarshal(bytes, tokenList); err != nil {
		err = fmt.Errorf(cmn.FmtErrUnmarshal, h, "blocked token list", cos.BHead(bytes), err)
		return nil, nil, err
	}
	nlog.Infof("extract token list from %q (count: %d, action: %q, uuid: %q)", sender,
		len(tokenList.Tokens), msg.Action, msg.UUID)
	return tokenList, msg, nil
}

// ================================== Background =========================================
//
// Generally, AIStore clusters can be deployed with an arbitrary numbers of proxies.
// Each proxy/gateway provides full access to the clustered objects and collaborates with
// all other proxies to perform majority-voted HA failovers.
//
// Not all proxies are equal though.
//
// Two out of all proxies can be designated via configuration as "original" and
// "discovery." The "original" (located at the configurable "original_url") is expected
// to be the primary at cluster (initial) deployment time.
//
// Later on, when and if some HA event triggers an automated failover, the role of the
// primary may be (automatically) assumed by a different proxy/gateway, with the
// corresponding update getting synchronized across all running nodes.
// A new node, however, could potentially experience a problem when trying to join the
// cluster simply because its configuration would still be referring to the old primary.
// The added "discovery_url" is precisely intended to address this scenario.
//
// Here's how a node joins a AIStore cluster:
//   - first, there's the primary proxy/gateway referenced by the current cluster map
//     or - during the cluster deployment time - by the configured "primary_url"
//     (see /deploy/dev/local/aisnode_config.sh)
//   - if that one fails, the new node goes ahead and tries the alternatives:
//   - config.Proxy.PrimaryURL   ("primary_url")
//   - config.Proxy.DiscoveryURL ("discovery_url")
//   - config.Proxy.OriginalURL  ("original_url")
//   - candidates provided by the caller, if any, are tried before all of the above
//
// ================================== Background =========================================

func (h *htrun) joinCluster(htext htext, primaryURLs []string) (*cluMeta, int, error) {
	res, err := h.join(htext, primaryURLs)
	if err != nil {
		return nil, 0, err
	}
	defer freeCR(res)
	if res.err != nil {
		return nil, res.status, res.err
	}
	if err := checkPrimVer(h.String(), res.header); err != nil {
		return nil, 0, err
	}

	// startup admission and no-op retries can return an empty body
	if len(res.bytes) == 0 {
		return nil, 0, nil
	}
	cm, err := h.recvCluMeta(res.bytes)
	if err != nil {
		return nil, 0, err
	}
	// check cluster identity before the caller applies any reply metadata
	var sender string
	if cm.SI != nil {
		sender = cm.SI.StringEx() // (responding primary)
	}
	if err := h.owner.smap.get().validateUUID(h.si, cm.Smap, sender, cieSmapUUIDRecv); err != nil {
		return nil, 0, err
	}
	return cm, 0, nil
}

func (h *htrun) join(htext htext, contactURLs []string) (*callResult, error) {
	var (
		config             = cmn.GCO.Get()
		_, primaryURL, psi = h._primus(nil, config)
	)
	if psi != nil && psi.ID() == h.SID() {
		debug.AssertFunc(func() bool { return h.si.IsProxy() })
		return nil, fmt.Errorf("%s (self) - not joining, am primary [%q]", h, primaryURL) // (unlikely)
	}

	candidates := h.primaryCandidates(config, primaryURL, psi, contactURLs)

	// only the startup join waits for an unresolved hostname; later (re)joins may hold locks
	var (
		sleep   = max(2*time.Second, cmn.Rom.MaxKeepalive())
		timeout time.Duration
	)
	if !h.NodeStarted() {
		timeout = config.Timeout.JoinTimeout()
	}
	attempt := &joinAttempt{h: h, primaryURL: primaryURL, psi: psi, htext: htext, config: config}
	res := retryJoin(candidates, daemon.runAt, timeout, sleep, attempt.try)
	switch {
	case res != nil && res.err == nil:
		return res, nil // ok
	case res != nil && isErrJoinRejected(res.err):
		return res, res.err // rejected (e.g., invalid placement weight): retrying won't help
	case nlog.Stopping():
		return res, h.errStopping()
	}
	var lastErr error // the primary's (or candidate's) most recent rejection
	if res != nil {
		lastErr = res.err
		freeCR(res)
	}

	smap := h.owner.smap.get()
	if err := smap.validate(); err != nil {
		if lastErr != nil {
			return nil, fmt.Errorf("%s: failed to join: %w", h.si, lastErr)
		}
		return nil, fmt.Errorf("%s: %v", h.si, err)
	}

	// Failed to join cluster using config, try getting primary URL using existing smap.
	nsti, _ := h.bcastHealth(smap, false /*checkAll*/)
	if nsti == nil {
		return nil, fmt.Errorf("%s: failed to discover new Smap", h)
	}
	if nsti.Smap.Version < smap.version() {
		return nil, fmt.Errorf("%s: current %s version is newer than %d from the primary (%s)",
			h, smap, nsti.Smap.Version, nsti.Smap.Primary.ID)
	}
	primaryURL = nsti.Smap.Primary.PubURL

	// Daemon is stopping skip register
	if nlog.Stopping() {
		return nil, h.errStopping()
	}

	res = h.regTo(primaryURL, nil, apc.DefaultTimeout, htext, false /*keepalive*/)
	h.verifyJoinResponse(res, config)
	if res.err == nil {
		nlog.Infoln(h.String()+": joined cluster via", primaryURL)
		return res, nil
	}

	err := res.err
	freeCR(res)
	return res, err
}

// Find an existing cluster via the given URLs and confirm its primary directly.
// - return the primary's node state and the number of URLs that reported the cluster; nil if inconclusive
func (h *htrun) confirmPrimary(urls []string, config *cmn.Config) (out *cos.NodeStateInfo, confirmed int) {
	if len(urls) == 0 {
		return nil, 0
	}
	timeout := config.Timeout.CplaneOperation.D()

	// (I) discover
	for _, u := range urls {
		query := url.Values{apc.QparamClusterInfo: []string{"true"}}
		nsti := h._tryReqHealth(u, timeout, config, query)
		if nsti == nil {
			continue
		}
		// peer reports self as primary: stale Smap on their side - inconclusive,
		// do not count as a confirmation
		if nsti.Smap.Primary.ID == h.SID() {
			nlog.Warningf("%s: node at %q reports stale Smap with self as primary - skipping", h, u)
			continue
		}

		confirmed++
		if out == nil {
			out = nsti
			continue
		}
		if out.Smap.UUID != nsti.Smap.UUID {
			nlog.Errorf("%s: encountered two different clusters %+v vs %+v - aborting all further attempts", h, out, nsti)
			return nil, 0
		}
		if out.Smap.Version < nsti.Smap.Version {
			out = nsti // more recent
		}
	}

	if out == nil || confirmed == 0 {
		nlog.Infoln(h.String(), "no existing cluster confirmed")
		return nil, 0
	}

	// (II) confirm directly
	var (
		primaryURL = out.Smap.Primary.PubURL
		query      = url.Values{apc.QparamPrimaryCii: []string{"true"}} // with query that combines the two
	)

	direct := h._tryReqHealth(primaryURL, timeout, config, query)
	switch {
	case direct == nil:
		nlog.Warningf("%s: alleged primary %s at %q did not respond - inconclusive",
			h, out.Smap.Primary.ID, primaryURL)
		return nil, 0
	case direct.Smap.UUID != out.Smap.UUID:
		nlog.Warningf("%s: UUID mismatch on direct confirmation [%s != %s] - inconclusive",
			h, direct.Smap.UUID, out.Smap.UUID)
		return nil, 0
	case direct.Smap.Primary.ID == h.SID():
		// alleged primary believes we are primary - cluster never re-elected;
		// inconclusive for "join as secondary", let primary startup handle it
		nlog.Warningln(h.String(), "alleged primary at", primaryURL, "self-reports self-as-primary == us - inconclusive")
		return nil, 0
	case direct.Smap.Primary.ID != out.Smap.Primary.ID:
		nlog.Warningf("%s: alleged primary %s self-reports different primary %s - inconclusive",
			h, out.Smap.Primary.ID, direct.Smap.Primary.ID)
		return nil, 0
	case direct.Smap.Version < out.Smap.Version:
		nlog.Warningf("%s: alleged primary %s reports older Smap v%d than indirect v%d - inconclusive",
			h, out.Smap.Primary.ID, direct.Smap.Version, out.Smap.Version)
		return nil, 0
	}

	out = direct

	debug.Func(func() {
		_, ok := cos.ParseURL(out.Smap.Primary.PubURL)
		debug.Assert(ok, "invalid PubURL after direct confirmation: ", out.Smap.Primary.PubURL)
	})
	return out, confirmed
}

// anonymous GET /v1/health (compare with htrun.reqHealth)
func (h *htrun) _tryReqHealth(u string, timeout time.Duration, config *cmn.Config, q url.Values) *cos.NodeStateInfo {
	_, valid := cos.ParseURL(u)
	if !valid {
		nlog.Warningf("%s: invalid URL %q", h, u)
		return nil
	}

	var (
		empty smapX
		cargs = allocCargs()
	)
	cargs.si = nil
	cargs.req = cmn.HreqArgs{
		Method: http.MethodGet,
		Base:   u,
		Path:   apc.URLPathHealth.S,
		Query:  q,
	}
	cargs.timeout = timeout

	res := h.call(cargs, &empty)
	body, status, err := res.bytes, res.status, res.err
	freeCR(res)
	freeCargs(cargs)

	if err != nil {
		if cos.IsErrRetriableConn(err) {
			nlog.Warningf("%s: node at %q is likely starting up", h, u)
		} else {
			nlog.Warningf("%s: node at %q failed health-check: %v(%d)", h, u, err, status)
		}
		return nil
	}

	nsti := &cos.NodeStateInfo{}
	if e := jsoniter.Unmarshal(body, nsti); e != nil {
		if len(body) == 0 {
			nlog.Warningf("%s: empty node-state-info from %s", h, u)
		} else {
			ee := fmt.Errorf(cmn.FmtErrUnmarshal+" from %s", h, "node-state-info", cos.BHead(body), e, u)
			nlog.Warningln(ee)
		}
		return nil
	}

	// structural validation
	rsmap := &nsti.Smap
	if !cos.IsValidUUID(rsmap.UUID) || cos.ValidateDaemonID(rsmap.Primary.ID) != nil || rsmap.Version == 0 {
		nlog.Warningf("%s: node at %q fails validity checks: [uuid %q, pid %q, v%d]",
			h, u, rsmap.UUID, rsmap.Primary.ID, rsmap.Version)
		return nil
	}
	if cos.IsValidUUID(config.UUID) && rsmap.UUID != config.UUID {
		nlog.Warningf("%s: skipping node at %q - it's a different cluster: [%q != %q]",
			h, u, config.UUID, rsmap.UUID)
		return nil
	}
	if rver := nsti.Config.Version; config.Version > rver {
		nlog.Warningf("%s: skipping node at %q - cannot trust its config [%d > %d]",
			h, u, config.Version, rver)
		return nil
	}

	return nsti
}

// URLs at which the primary may be reached, in the order of preference
func (h *htrun) primaryCandidates(config *cmn.Config, primaryURL string, psi *meta.Snode, contactURLs []string) []string {
	var (
		candidates               = make([]string, 0, 4+len(contactURLs))
		selfPublicURL, pubValid  = cos.ParseURL(h.si.URL(cmn.NetPublic))
		selfIntraURL, intraValid = cos.ParseURL(h.si.URL(cmn.NetIntraControl))
	)
	debug.Assertf(pubValid && intraValid, "%q (%t), %q (%t)", selfPublicURL, pubValid, selfIntraURL, intraValid)

	// discovered by the caller, if any; env second
	for _, u := range contactURLs {
		candidates = _addCan(u, selfPublicURL.Host, selfIntraURL.Host, candidates)
	}
	if daemon.EP != "" {
		candidates = _addCan(daemon.EP, selfPublicURL.Host, selfIntraURL.Host, candidates)
	}

	candidates = _addCan(primaryURL, selfPublicURL.Host, selfIntraURL.Host, candidates)
	if psi != nil {
		candidates = _addCan(psi.URL(cmn.NetPublic), selfPublicURL.Host, selfIntraURL.Host, candidates)
	}
	candidates = _addCan(config.Proxy.PrimaryURL, selfPublicURL.Host, selfIntraURL.Host, candidates)
	candidates = _addCan(config.Proxy.DiscoveryURL, selfPublicURL.Host, selfIntraURL.Host, candidates)
	candidates = _addCan(config.Proxy.OriginalURL, selfPublicURL.Host, selfIntraURL.Host, candidates)
	return candidates
}

// joinAttempt carries the fixed inputs of one join
type joinAttempt struct {
	h          *htrun
	primaryURL string
	psi        *meta.Snode
	htext      htext
	config     *cmn.Config
}

func (a *joinAttempt) try(candidateURL string) *callResult {
	h := a.h
	res := h.regTo(candidateURL, nil, apc.DefaultTimeout, a.htext, false /*keepalive*/)
	h.verifyJoinResponse(res, a.config)
	if res.err == nil {
		viaPrimary := candidateURL == a.primaryURL || (a.psi != nil && candidateURL == a.psi.URL(cmn.NetPublic))
		h.startup.joined.Store(viaPrimary)
		if viaPrimary {
			nlog.Infoln(h.String()+": primary responded Ok via", candidateURL)
		} else {
			nlog.Infoln(h.String()+": join accepted via", candidateURL)
		}
	}
	return res
}

const joinRounds = 4

// retryJoin attempts to join via the candidates and returns the last attempt's result
// (nil when none was made); the caller frees it.
func retryJoin(candidates []string, started int64, timeout, sleep time.Duration,
	try func(candidateURL string) *callResult) (res *callResult) {
	var unresolved bool
	for i := 0; i < joinRounds || (unresolved && mono.Since(started) < timeout); i++ {
		if i > 0 {
			time.Sleep(sleep)
		}
		unresolved = false
		for _, candidateURL := range candidates {
			if nlog.Stopping() {
				return res
			}
			if i >= joinRounds && mono.Since(started) >= timeout {
				break
			}
			if res != nil {
				freeCR(res)
			}
			res = try(candidateURL)
			if res.err == nil || isErrJoinRejected(res.err) {
				return res
			}
			unresolved = unresolved || isErrJoinUnresolved(res.err)
		}
	}
	return res
}

func _addCan(url, selfPub, selfCtrl string, candidates []string) []string {
	u, valid := cos.ParseURL(url)
	if !valid || _sameSelfHost(u.Host, selfPub) || _sameSelfHost(u.Host, selfCtrl) {
		return candidates
	}
	if slices.Contains(candidates, url) {
		return candidates
	}
	return append(candidates, url)
}

// filter loopback aliases; no DNS/canonicalization
func _sameSelfHost(a, b string) bool {
	if a == b {
		return true
	}
	ah, ap, ea := net.SplitHostPort(a)
	bh, bp, eb := net.SplitHostPort(b)
	if ea != nil || eb != nil || ap != bp {
		return false
	}
	return _isLocalhost(ah) && _isLocalhost(bh)
}

func _isLocalhost(h string) bool {
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// authenticate the responding node (primary or candidate) before accepting its cluster metadata;
// no-op when the node-join secret is not configured
func (h *htrun) verifyJoinResponse(res *callResult, config *cmn.Config) {
	if res.err != nil || len(h.joinSecret) == 0 {
		return
	}
	maxSkew := config.Auth.NonceWindow()
	res.err = verifyNodeJoin(nodeJoinResponseHMACDomain, h.joinSecret, res.bytes, res.header, maxSkew)
}

func (h *htrun) regTo(url string, psi *meta.Snode, tout time.Duration, htext htext, keepalive bool) *callResult {
	var (
		path          string
		skipPrxKalive = h.si.IsProxy() || keepalive
		opts          = cmetaFillOpt{
			htext:      htext,
			skipSmap:   keepalive,     // when nodes self- or admin-join (see rejoinSmap)
			skipBMD:    skipPrxKalive, // when targets self- or admin-join
			skipRMD:    true,          // NOTE: not used yet
			skipConfig: true,          // ditto
			skipEtlMD:  true,          // ditto

			fillRebMarker: !keepalive && htext != nil,
			skipPrimeTime: true,
		}
	)
	cm, err := h.cluMeta(opts)
	if err != nil {
		res := allocCR()
		res.err = err
		return res
	}
	// send valid Smap only (e.g., not the startup Smap w/ zeroed-out primary - see secondaryStartup)
	if cm.Smap != nil && cm.Smap.validate() != nil {
		cm.Smap = nil
	}
	if h.si.IsTarget() {
		if placement := cmn.GCO.Get().Placement; placement != nil {
			cm.JoinWeight = placement.Weight
		}
	}

	if keepalive {
		path = apc.URLPathCluKalive.S
	} else {
		path = apc.URLPathCluAutoReg.S
	}
	body := cos.MustMarshal(cm)
	header := http.Header{apc.HdrNodeVersion: []string{cmn.VersionAIStore}} // primary may want to enforce min-version or same-version

	// Self-join, force-join registration, and slow keepalive require request authentication when configured.
	if len(h.joinSecret) > 0 {
		signNodeJoin(nodeJoinRequestHMACDomain, h.joinSecret, body, header)
	}

	cargs := allocCargs()
	{
		cargs.si = psi
		cargs.req = cmn.HreqArgs{
			Method: http.MethodPost,
			Base:   url,
			Path:   path,
			Body:   body,
			Header: header,
		}
		cargs.timeout = tout
	}
	smap := cm.Smap
	if smap == nil {
		smap = h.owner.smap.get()
	}
	res := h.call(cargs, smap)
	freeCargs(cargs)
	return res
}

// (fast path: nodes => primary)
func (h *htrun) fastKalive(smap *smapX, timeout time.Duration, ecActive bool) (string /*pid*/, http.Header, error) {
	if nlog.Stopping() {
		return "", http.Header{}, h.errStopping()
	}
	debug.AssertFunc(func() bool { return h.ClusterStarted() })

	pid, primaryURL, psi := h._primus(smap, nil)

	cargs := allocCargs()
	{
		cargs.si = psi
		cargs.req = cmn.HreqArgs{Method: http.MethodPost, Base: primaryURL, Path: apc.URLPathCluKalive.Join(h.SID()),
			Header: http.Header{apc.HdrNodeVersion: []string{cmn.VersionAIStore}}}
		cargs.timeout = timeout
	}
	if ecActive {
		// (target => primary)
		hdr := cargs.req.Header
		if ecActive {
			hdr.Set(apc.HdrActiveEC, "true")
		}
		cargs.req.Header = hdr
	}

	res := h.call(cargs, smap)
	freeCargs(cargs)
	err, hdr := res.err, res.header

	freeCR(res)
	return pid, hdr, err
}

// (slow path: nodes => primary)
func (h *htrun) slowKalive(smap *smapX, htext htext, timeout time.Duration) (string /*pid*/, int, error) {
	if nlog.Stopping() {
		return "", 0, h.errStopping()
	}
	pid, primaryURL, psi := h._primus(smap, nil)

	res := h.regTo(primaryURL, psi, timeout, htext, true /*keepalive*/)
	// Note: slow keepalive does not consume response metadata; no response authentication is required
	if res.err == nil {
		freeCR(res)
		return pid, 0, nil
	}

	if isErrKaliveRejected(res.err) || psi == nil || pid == "" || psi.PubNet.Hostname == psi.ControlNet.Hostname {
		status, err := res.status, res.err
		freeCR(res)
		return pid, status, err
	}

	// intermittent DNS failure? (compare with h.reqHealth)
	if psi.PubNet.Hostname != psi.ControlNet.Hostname {
		primaryURL = psi.URL(cmn.NetPublic)
		nlog.Warningln("retrying via pub addr", primaryURL, "[", res.err, pid, "]")

		freeCR(res)
		res = h.regTo(primaryURL, psi, timeout, htext, true /*keepalive*/)
		// Note: slow keepalive does not consume response metadata; no response authentication is required
	}

	status, err := res.status, res.err
	freeCR(res)
	return pid, status, err
}

func (h *htrun) _primus(smap *smapX, config *cmn.Config) (string /*pid*/, string /*url*/, *meta.Snode) {
	if smap == nil {
		smap = h.owner.smap.get()
	}
	if smap.validate() != nil {
		if config == nil {
			config = cmn.GCO.Get()
		}
		return "", config.Proxy.PrimaryURL, nil
	}
	return smap.Primary.ID(), smap.Primary.URL(cmn.NetIntraControl), smap.Primary
}

func (h *htrun) rmSelf(smap *smapX, ignoreErr bool) error {
	if smap == nil || smap.validate() != nil {
		nlog.Warningln("cannot remove", h.String(), "(self): local copy of Smap is invalid")
		return nil
	}
	cargs := allocCargs()
	{
		cargs.si = smap.Primary
		cargs.req = cmn.HreqArgs{Method: http.MethodDelete, Path: apc.URLPathCluDaemon.Join(h.si.ID())}
		cargs.timeout = apc.DefaultTimeout
	}
	res := h.call(cargs, smap)
	status, err := res.status, res.err
	if err != nil {
		f := cos.Ternary(ignoreErr, nlog.Infof, nlog.Errorf)
		f("%s: failed to remove %s (self) from %s: %v(%d)", apc.ActSelfRemove, h.si, smap, err, status)
	} else {
		nlog.Infoln(apc.ActSelfRemove, h.String(), "(self) from", smap.StringEx())
	}
	freeCargs(cargs)
	freeCR(res)
	return err
}

// ready when node started, not in maint/decomm, and cluster started
// primary is ready even if cluster has not yet started (targets not yet registered or reachable)
func (h *htrun) isReady() bool {
	if !h.NodeStarted() {
		return false
	}
	smap := h.owner.smap.get()
	if smap != nil && smap.InMaintOrDecomm(h.SID()) {
		return false
	}
	return h.ClusterStarted() || (h.si.IsProxy() && smap.isPrimary(h.si))
}

//
// intra-cluster request validations and helpers
//

func (h *htrun) ensureSameSmap(hdr http.Header, smap *smapX) (int, error) {
	var (
		senderID   = hdr.Get(apc.HdrSenderID)
		senderName = hdr.Get(apc.HdrSenderName)
		senderSver = hdr.Get(apc.HdrSenderSmapVer)
	)
	if !h.ClusterStarted() {
		return http.StatusServiceUnavailable, errors.New("not ready yet")
	}
	if ok := senderID != "" && senderName != ""; !ok {
		return 0, errNotIntraControl
	}
	if err := smap.validate(); err != nil {
		return 0, err
	}
	sender := smap.GetNode(senderID)
	if sender == nil {
		return http.StatusConflict, fmt.Errorf("%s: sender %s (%s) not present in the local %s", h, senderID, senderName, smap.StringEx())
	}
	if senderSver != smap.vstr {
		return http.StatusConflict, fmt.Errorf("%s: different Smap version from %s(%s): %q vs local %s",
			h, senderID, senderName, senderSver, smap.StringEx())
	}
	return 0, nil
}

// convenience helper to additionally write error => response writer
func (h *htrun) ensureIntraControl(w http.ResponseWriter, r *http.Request, smap *smapX, onlyPrimary bool) bool {
	ecode, err := h.checkIntra(r, smap, onlyPrimary)
	if err != nil {
		h.writeErr(w, r, err, ecode)
		return false
	}
	return true
}

func _netEq(got, exp reqNet) bool {
	if got == exp {
		return true
	}
	config := cmn.GCO.Get()
	// intra nets may collapse: data-expected verbs legitimately arrive on ctrl when
	// intra-data is not separately configured
	if exp == reqNetData && got == reqNetCtrl && !config.HostNet.UseIntraData {
		return true
	}
	return false
}

// `smap` is optional: when nil, get it from the owner
func (h *htrun) checkIntra(r *http.Request, smap *smapX, onlyPrimary bool, nets ...reqNet) (int, error) {
	expNet := reqNetCtrl
	if len(nets) > 0 {
		expNet = nets[0]
	}
	net := _reqNet(r)
	if !_netEq(net, expNet) {
		err := errReqNet(h, expNet, net)
		debug.AssertNoErr(err)
		return http.StatusForbidden, err
	}

	sid, sname, before, err := h.parseSenderHdrs(r.Header)
	if err != nil {
		return 0, err
	}

	// lookup sender
	if smap == nil {
		smap = h.owner.smap.get()
	}
	if !smap.isValid() {
		if h.ClusterStarted() {
			return http.StatusServiceUnavailable, fmt.Errorf("%s: invalid %s post cluster startup", h, smap.StringEx())
		}
		return 0, nil // smap not yet valid — inconclusive during startup
	}

	snode := smap.GetNode(sid)

	// verify signature
	if ecode, err := h.verifyIntra(r, snode, sid, sname, smap); err != nil {
		return ecode, err
	}

	// unknown sender
	if snode == nil {
		// NOTE:
		// - when intra-cluster signing is enforced, verifyIntra above rejects
		//   unknown senders: not present in Smap => no verifying key;
		// - during startup or grace/compat windows, this may still
		//   be a transient Smap race.
		// TODO: narrow this allowance to:
		//   !h.ClusterStarted() || sender's Smap version > local Smap version
		if !onlyPrimary {
			return 0, nil
		}
		e := fmt.Errorf(fmtNodeNotPresent, sname, smap)
		return 0, fmt.Errorf("%s via %s: %v", h, reqNetName(net), e)
	}

	// sname prefix must match the role (completing check #2 above)
	wantPrefix := meta.PnamePrefix
	if snode.IsTarget() {
		wantPrefix = meta.TnamePrefix
	}
	if before != wantPrefix {
		return 0, &errInvIntraControl{si: h.si, sname: sname, sid: sid}
	}

	// 7. a known cluster member (the fact that it's known is enough)
	if !onlyPrimary {
		return 0, nil
	}

	// 8. primary-only call: accept current primary immediately
	if smap.isPrimary(snode) {
		return 0, nil
	}

	// 9. primary's calling but my local Smap disagrees: still trust the caller if its Smap is strictly newer
	sver := r.Header.Get(apc.HdrSenderSmapVer)
	if sver != "" && sver != smap.vstr {
		ver, err := strconv.ParseInt(sver, 10, 64)
		if err != nil || ver < 0 {
			return 0, fmt.Errorf("%s: invalid sender's Smap ver [%s, %q, %v], %s", h, sname, sver, err, smap)
		}
		if ver > smap.version() {
			if h.ClusterStarted() {
				warn := h.String() + ": local " + smap.String() + " is older than (sender's) " + sname + " Smap v" + sver
				nlog.ErrorDepth(1, warn, "- proceeding anyway...")
			}
			runtime.Gosched()
			return 0, nil
		}
	}

	return 0, fmt.Errorf("%s: expected %s from primary (and not %s), %s", h, cmn.NetIntraControl, snode, smap)
}

// validate intra-cluster sender headers: presence and consistency of name formatting
// - errNotIntraControl: when neither header is present (not an intra-cluster call)
// - errInvIntraControl: when exactly one is present, or the name is malformed
func (h *htrun) parseSenderHdrs(hdr http.Header) (sid, sname, before string, err error) {
	sid = hdr.Get(apc.HdrSenderID)
	sname = hdr.Get(apc.HdrSenderName)

	if sid == "" && sname == "" {
		return "", "", "", errNotIntraControl
	}
	if sid == "" || sname == "" {
		return sid, sname, "", &errInvIntraControl{si: h.si, sname: sname, sid: sid}
	}

	var after string
	var ok bool
	if before, after, ok = strings.Cut(sname, sid); !ok || after != meta.SnameSuffix {
		return sid, sname, "", &errInvIntraControl{si: h.si, sname: sname, sid: sid}
	}
	if before != meta.PnamePrefix && before != meta.TnamePrefix {
		return sid, sname, "", &errInvIntraControl{si: h.si, sname: sname, sid: sid}
	}
	return sid, sname, before, nil
}

func (h *htrun) uptime2hdr(hdr http.Header) {
	now := mono.NanoTime()
	hdr.Set(apc.HdrNodeUptime, strconv.FormatInt(now-h.startup.node.Load(), 10))
	hdr.Set(apc.HdrClusterUptime, strconv.FormatInt(now-h.startup.cluster.Load(), 10))
}

func (h *htrun) cluUptime(now int64) (elapsed time.Duration) {
	if at := h.startup.cluster.Load(); at > 0 {
		elapsed = time.Duration(now - at)
	}
	return
}

// Tx:
// - populate redirect-specific query parameters (PID, timestamp, Smap version)
// - return encoded (raw) query string
func (h *htrun) qencode(q url.Values, now int64, sv *svReq) string {
	q.Set(apc.QparamPID, h.SID())
	q.Set(apc.QparamUnixTime, unixNano2S(now))

	if sv != nil {
		q.Set(apc.QparamSmapVer, strconv.FormatInt(sv.smapVer, svNumBase))
		q.Set(apc.QparamNonce, strconv.FormatUint(sv.nonce, svNumBase))
		q.Set(apc.QparamSig, string(sv.sig))
	}
	return q.Encode()
}

// Rx:
// - check query params that indicate redirect
// - see qencode Tx above
func hasRedirectMarker(dpq *dpq) bool {
	if dpq.sys.pid == "" {
		return false
	}
	return dpq.sys.ptime != ""
}

func ptLatency(tts int64, ptime, isPrimary string) (dur int64) {
	pts, err := s2UnixNano(ptime)
	if err != nil {
		debug.AssertNoErr(err)
		return
	}
	if ok, _ := cos.ParseBool(isPrimary); ok {
		xreg.PrimeTime.Store(pts)
		xreg.MyTime.Store(tts)
	}
	dur = tts - pts
	if dur < 0 && -dur < int64(clusterClockDrift) {
		dur = 0
	}
	return
}

//
// actMsgExt reader & constructors
//

func (*htrun) readAisMsg(w http.ResponseWriter, r *http.Request) (msg *actMsgExt, err error) {
	msg = &actMsgExt{}
	err = cmn.ReadJSON(w, r, msg)
	return
}

func (msg *actMsgExt) String() string {
	s := "aism[" + msg.Action
	if msg.UUID != "" {
		s += "[" + msg.UUID + "]"
	}
	if msg.Name != "" {
		s += ", name=" + msg.Name
	}
	return s + "]"
}

func (msg *actMsgExt) StringEx() (s string) {
	s = msg.String()
	vs, err := jsoniter.Marshal(msg.Value)
	debug.AssertNoErr(err)
	s += ",(" + strings.ReplaceAll(string(vs), ",", ", ") + ")"
	return
}

func (h *htrun) newAmsgStr(msgStr string, bmd *bucketMD) *actMsgExt {
	return h.newAmsg(&apc.ActMsg{Value: msgStr}, bmd)
}

func (h *htrun) newAmsgActVal(act string, val any) *actMsgExt {
	return h.newAmsg(&apc.ActMsg{Action: act, Value: val}, nil)
}

func (h *htrun) newAmsg(amsg *apc.ActMsg, bmd *bucketMD, uuid ...string) *actMsgExt {
	msg := &actMsgExt{ActMsg: *amsg}
	if bmd != nil {
		msg.BMDVersion = bmd.Version
	} else {
		msg.BMDVersion = h.owner.bmd.Get().Version
	}
	if len(uuid) > 0 {
		msg.UUID = uuid[0]
	}
	return msg
}

// apc.ActMsg c-tor and reader
// (compare w/ proxy readCtrlMsg and readCtrlMsgRaw)
func (*htrun) readActionMsg(w http.ResponseWriter, r *http.Request) (msg *apc.ActMsg, err error) {
	msg = &apc.ActMsg{}
	err = cmn.ReadJSON(w, r, msg)
	return
}

// cmn.ReadJSON with the only difference: EOF is ok
func readJSON(w http.ResponseWriter, r *http.Request, out any) (err error) {
	err = jsoniter.NewDecoder(r.Body).Decode(out)
	cos.Close(r.Body)
	if err == nil || err == io.EOF {
		return nil
	}
	if ebody := cmn.CtrlBodyExceeded(r); ebody != nil {
		cmn.WriteErr(w, r, ebody)
		return ebody
	}
	return cmn.WriteErrJSON(w, r, out, err)
}

//
// common housekeeping for rate limiters ---------------------------------------
//

func (rl *ratelim) housekeep(now int64) time.Duration {
	rl.Range(func(k, v any) bool {
		if r := v.(cos.Rater); time.Duration(now-r.LastUsed()) >= hk.PruneRateLimiters>>1 {
			rl.CompareAndDelete(k, v)
		}
		return true // keep going
	})
	return hk.PruneRateLimiters
}

//
// node startup: wait for the cluster to start ----------------------------------
//

type (
	// proxy or target
	joiner interface {
		joinCluster(action string, primaryURLs ...string) (status int, err error)
	}
	startupPoll struct {
		h        *htrun
		node     joiner
		config   *cmn.Config
		total    time.Duration // time spent polling
		nextJoin time.Duration // when to retry self-join (compare with total)
		nextDisc time.Duration // when to look for a new primary (ditto)
	}
)

func newStartupPoll(h *htrun, node joiner, config *cmn.Config) *startupPoll {
	startup := config.Timeout.Startup.D()
	return &startupPoll{h: h, node: node, config: config, nextJoin: startup, nextDisc: startup / 2}
}

func (c *startupPoll) run() {
	var (
		h     = c.h
		sleep time.Duration
	)
	for {
		sleep = min(cmn.Rom.MaxKeepalive(), sleep+time.Second)
		time.Sleep(sleep)
		c.total += sleep
		if nlog.Stopping() {
			return
		}
		smap := h.owner.smap.get()
		if smap.validate() != nil {
			// provisional primary may have yielded without metasync (change-of-mind #1, #3)
			if c.total >= c.nextJoin {
				nlog.Warningf("%s: still waiting for a valid Smap after %v - retrying self-join", h, c.total)
				c.rejoin()
			}
			continue
		}
		if h.si.IsProxy() && smap.isPrimary(h.si) { // TODO: unlikely - see httpRequestNewPrimary
			nlog.Warningln(h.String(), "started as a non-primary and got _elected_ during startup")
			return
		}
		if c.primaryOk(smap) {
			if c.ready(smap) {
				c.started(smap)
				return
			}
			continue
		}
		if nsti := c.primaryChanged(smap); nsti != nil {
			// self-join may return before metasync: recheck readiness on the next poll
			c.rejoin(nsti.Smap.Primary.CtrlURL, nsti.Smap.Primary.PubURL)
			continue
		}
		if c.total > c.config.Timeout.Startup.D() {
			nlog.Errorln(h.String() + ": " + cmn.StartupMayTimeout)
		}
	}
}

// apr+readiness is an internal startup probe; readiness alone is the external watchdog probe
func (c *startupPoll) primaryOk(smap *smapX) bool {
	query := url.Values{apc.QparamAskPrimary: []string{"true"}, apc.QparamHealthReadiness: []string{"true"}}
	_, _, err := c.h.reqHealth(smap.Primary, c.config.Timeout.CplaneOperation.D(), query, smap, false /*retry pub-addr*/)
	return err == nil
}

// primary has responded; check whether this node must rejoin and, if not, can declare readiness
func (c *startupPoll) ready(smap *smapX) bool {
	var (
		h       = c.h
		self    = smap.GetNode(h.SID())
		current = self != nil && self.SameIncarnation(h.si)
	)
	// 1. must rejoin?
	// - admitted by another (provisional) primary: join the one that has just responded
	// - admitted but still not in the Smap after `startup_time`: retry (no-op if already admitted)
	if !current && (!h.startup.joined.Load() || c.total >= c.nextJoin) {
		nlog.Warningln(h.String(), "(self) is not current in", smap.StringEx(), "- joining", smap.Primary.StringEx())
		c.rejoin(smap.Primary.URL(cmn.NetIntraControl), smap.Primary.URL(cmn.NetPublic))
		return false
	}
	// 2. can declare readiness?
	// - weighted target: Smap must have this incarnation, with a weight
	// - primary may accept self-join before updating Smap (see dispatchSelfJoin)
	if h.si.IsTarget() && smap.IsWeighted() {
		return current && self.PlacementWeight() > 0
	}
	return true
}

func (c *startupPoll) rejoin(primaryURLs ...string) {
	action := cos.Ternary(c.h.si.IsTarget(), apc.ActSelfJoinTarget, apc.ActSelfJoinProxy)
	if status, err := c.node.joinCluster(action, primaryURLs...); err != nil {
		nlog.Errorf(fmtFailedRejoin, c.h, err, status)
	}
	c.nextJoin = c.total + c.config.Timeout.Startup.D()
}

// primary is not responding; periodically, ask other nodes
func (c *startupPoll) primaryChanged(smap *smapX) *cos.NodeStateInfo {
	if c.total < c.nextDisc {
		return nil
	}
	c.nextDisc = c.total + c.config.Timeout.Startup.D()/2

	nsti, cnt := c.h.bcastHealth(smap, true /*checkAll*/)
	if nsti == nil || nsti.Smap.Version <= smap.version() || cnt < maxVerConfirmations {
		return nil
	}
	pid := smap.Primary.ID()
	if nsti.Smap.Primary.ID == pid {
		return nil
	}
	nlog.Warningf("%s: change of primary %s => %s - must rejoin", c.h.si, pid, nsti.Smap.Primary.ID)
	return nsti
}

// check cluster ID (FATAL if different), and log
func (c *startupPoll) started(smap *smapX) {
	h := c.h
	s := fmt.Sprintf("%s via primary health: cluster startup Ok, %s", h.si, smap.StringEx())
	self := smap.GetNode(h.SID())
	if self == nil {
		nlog.Warningln(s, "\nNOTE:", fmt.Errorf(fmtSelfNotPresent, h, smap.StringEx()))
		return
	}
	if self.Flags.IsSet(meta.SnodeMaint) {
		nlog.Warningln(s + "; NOTE: starting in maintenance mode")
		return
	}
	rmd := h.owner.rmd.get()
	switch {
	case rmd == nil || rmd.version() == 0:
		nlog.Infoln(s)
	case smap.UUID == rmd.CluID:
		nlog.Infoln(s+",", rmd.String())
	case rmd.CluID != "":
		cos.ExitLog(h.owner.rmd.newClusterIntegrityErr(h.String(), smap.UUID, rmd.CluID, rmd.version())) // FATAL
	default:
		nlog.Warningf("local copy of RMD v%d does not have cluster ID (expecting %q)", rmd.version(), smap.UUID)
		nlog.Infoln(s)
	}
}
