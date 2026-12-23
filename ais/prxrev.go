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
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
)

// This source implements reverse proxying: this proxy relays requests that it
// does not execute locally. There are the following distinct relay:
//
//  1. reverseNodeRequest: authorized request => designated cluster node over
//     intra-control. The relay is stamped/signed via setIntraHdrs: the proxy
//     vouches for the forwarding hop after caller access has been checked.
//     Public /v1/reverse requests are limited to the node-level revPub* lists:
//     everything else would arrive at the node as an intra-cluster request.
//  2. See also ais/ic.go for: reverseToOwner and reverseToIC - select IC member
//     and relay xaction status queries, respectively.
//  3. forwardCP: client control-plane request => current primary over pub-net.
//     The forwarded request remains indistinguishable from a direct client call.
//  4. reverseRemAis: client request => remote AIS cluster. Public/remote relay,
//     unstamped: different cluster, no shared node identity or signing keys.
//  5. relayAction, relayObj: validated object control request => its target via
//     intra-control call (htrun.call). Unlike (1), not streamed: the proxy sends
//     the size-limited body and returns the target's response. See relay helpers
//     at the bottom of this source.

// TODO (forwardCP => intra-control):
//  - in production, pub-net routing may often entail going out of the server rack
//    through an external switch, and then back again
//  - intra-control requests are also forwarded via pub-net, and then rejected by
//    the primary (e.g., self-remove: 403) or require client token (401)

type (
	reverseProxy struct {
		cloud   *httputil.ReverseProxy // unmodified GET requests => storage.googleapis.com
		nodes   sync.Map               // map [SID => reverse proxy instance]
		removed struct {
			m  meta.NodeMap // map [SID => self-disabled node]
			mu sync.Mutex
		}
		primary struct {
			rp  *httputil.ReverseProxy
			url string
			mu  sync.Mutex
		}
	}
	singleRProxy struct {
		rp *httputil.ReverseProxy
		u  string
	}
)

// [METHOD] /v1/reverse
func (p *proxy) revCtrlHandler(w http.ResponseWriter, r *http.Request) {
	p._reverse(w, r, false /*isPub*/)
}

func (p *proxy) revPubHandler(w http.ResponseWriter, r *http.Request) {
	p._reverse(w, r, true /*isPub*/)
}

func (p *proxy) _reverse(w http.ResponseWriter, r *http.Request, isPub bool) {
	debug.AssertFunc(func() bool { return reqIsPub(r) == isPub })
	apiItems, err := p.parseURL(w, r, apc.URLPathReverse.L, 1, false)
	if err != nil {
		return
	}

	// 1. validate targeted endpoint (e.g., daemon/mountpaths)
	apiEndpoint := apiItems[0]
	if !strings.HasPrefix(apiEndpoint, apc.Daemon) {
		p.writeErrURL(w, r)
		return
	}
	debug.AssertFunc(func() bool { return len(apiEndpoint) == len(apc.Daemon) || apiEndpoint[len(apc.Daemon)] == '/' }, apiEndpoint)

	// 2. update URL path: remove `apc.Reverse`
	r.URL.Path = cos.JoinW0(apc.Version, apiEndpoint)

	nodeID := r.Header.Get(apc.HdrNodeID)
	if nodeID == "" {
		p.writeErrMsg(w, r, "missing node ID")
		return
	}

	// 3. access control
	var ace apc.AccessAttrs

	switch r.Method {
	case http.MethodGet:
		// must be consistent with httpdaeget, httpcluget
		ace = apc.AceShowCluster
	case http.MethodPost:
		// (ditto) httpdaepost, httpclupost
		ace = apc.AceAdmin
	case http.MethodPut, http.MethodDelete:
		// (ditto) httpdaeput/delete and httpcluput/delete
		ace = apc.AceAdmin
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodPost, http.MethodPut)
		return
	}
	if isPub {
		if err := p.checkAccess(w, r, nil, ace); err != nil {
			return
		}
		if p.limitRelayBody(w, r) != nil {
			return
		}
		if ecode, err := p.revPubAllowed(r, apiEndpoint); err != nil {
			p.writeErr(w, r, err, ecode)
			return
		}
	}

	// 4. when destination is in maintenance or worse
	smap := p.owner.smap.get()
	si := smap.GetNode(nodeID)
	if si != nil && si.InMaintOrDecomm() {
		daeStatus := "inactive"
		switch {
		case si.Flags.IsSet(meta.SnodeMaint):
			daeStatus = apc.NodeMaintenance
		case si.Flags.IsSet(meta.SnodeDecomm):
			daeStatus = apc.NodeDecommission
		}
		if r.Method == http.MethodGet {
			what := r.URL.Query().Get(apc.QparamWhat)
			if what == apc.WhatNodeStatsAndStatus {
				// skip reversing, return status as per Smap
				ds := &stats.NodeStatus{
					Node:   stats.Node{Snode: si},
					Status: daeStatus,
				}
				if cos.AcceptsMsgPack(r.Header) {
					p.writeMsgPack(w, ds, what)
				} else {
					p.writeJSON(w, r, ds, what)
				}
				return
			}
		}
		// otherwise, warn and go ahead
		// (e.g. scenario: shutdown when transitioning through states)
		nlog.Warningln(p.String(), si.StringEx(), "status is:", daeStatus)
	}

	// 5. when destination is no more
	if si == nil {
		v := &p.rproxy.removed
		v.mu.Lock()
		si = v.m[nodeID]
		v.mu.Unlock()

		if si == nil {
			// when failing to find in Smap and (self)removed, both
			var s string
			if !smap.IsPrimary(p.si) {
				s = "non-primary, "
			}
			err = &errNodeNotFound{si: p.si, smap: smap, msg: s + "cannot forward request to node", id: nodeID}
			p.writeErr(w, r, err, http.StatusNotFound)
			return
		}

		// cleanup in place
		go p._clremoved(nodeID)
	}

	// 6. do
	if si.ID() == p.SID() {
		// forward to self: access control already enforced above
		if isPub {
			p.daePubHandler(w, r)
		} else {
			p.daeCtrlHandler(w, r)
		}
		return
	}
	p.reverseNodeRequest(w, r, smap, si)
}

// public requests that may be reversed onto intra-control (default = deny)
// - must include all node-level requests via api.*: apc.URLPathReverseDae
// - must exclude all intra-cluster `what`s, actions, and URL path items
var (
	revPubWhat = [...]string{ // GET /v1/daemon?what=
		apc.WhatNodeConfig, apc.WhatSmap, apc.WhatBMD, apc.WhatSnode, apc.WhatLog,
		apc.WhatNodeStats, apc.WhatNodeStatsAndStatus, apc.WhatMetricNames, apc.WhatSysInfo,
		apc.WhatMountpaths, apc.WhatDiskRWUtilCap, apc.WhatRemoteAIS,
		apc.WhatSoftwareVersion, apc.WhatCertificate,
	}
	revPubAction = [...]string{ // PUT /v1/daemon + apc.ActMsg
		apc.ActResetConfig, apc.ActRotateLogs, apc.ActResetStats,
	}
	revPubItem = [...]string{ // PUT|POST|DELETE /v1/daemon/<item>
		apc.ActSetConfig, apc.Mountpaths,
	}
)

// check public request against the revPub* lists above
// - endpoint: "daemon" or "daemon/<item>[/...]"
// - PUT action message: read the body and restore it for relaying
func (p *proxy) revPubAllowed(r *http.Request, endpoint string) (int, error) {
	var item, word string
	if len(endpoint) > len(apc.Daemon)+1 {
		item = endpoint[len(apc.Daemon)+1:]
		if i := strings.IndexByte(item, '/'); i >= 0 {
			item = item[:i]
		}
	}
	switch {
	case r.Method == http.MethodGet:
		word = r.URL.Query().Get(apc.QparamWhat)
		if item == "" && slices.Contains(revPubWhat[:], word) {
			return 0, nil
		}
	case item != "":
		word = item
		if slices.Contains(revPubItem[:], item) {
			return 0, nil
		}
	case r.Method == http.MethodPut:
		body, err := cmn.ReadBytes(r)
		if err != nil {
			return http.StatusBadRequest, err
		}
		word, err = parseActionOnly(body)
		if err != nil {
			return http.StatusBadRequest, fmt.Errorf(cmn.FmtErrUnmarshal, p, "action message", cos.BHead(body), err)
		}
		setBufferedBody(r, body)
		if slices.Contains(revPubAction[:], word) {
			return 0, nil
		}
	}
	return http.StatusForbidden, fmt.Errorf("%w (%q)", errReqNet(p, reqNetCtrl, reqNetPub), word)
}

func (p *proxy) _clremoved(sid string) {
	time.Sleep(cmn.Rom.MaxKeepalive())
	smap := p.owner.smap.get()
	if smap.GetNode(sid) == nil {
		return
	}
	v := &p.rproxy.removed
	v.mu.Lock()
	delete(v.m, sid)
	v.mu.Unlock()
}

// forward control plane request to the current primary proxy
// returns:
// - true when forwarded or failed
// - false otherwise (ie., when self is primary and can go ahead to execute)
func (p *proxy) forwardCP(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg, s string, origBody ...[]byte) bool {
	var (
		body []byte
		smap = p.owner.smap.get()
	)
	if !smap.isValid() {
		errmsg := fmt.Sprintf("%s must be starting up: cannot execute", p.si)
		if msg != nil {
			p.writeErrStatusf(w, r, http.StatusServiceUnavailable, "%s %s: %s", errmsg, msg.Action, s)
		} else {
			p.writeErrStatusf(w, r, http.StatusServiceUnavailable, "%s %q", errmsg, s)
		}
		return true // fail
	}
	if p.settingNewPrimary.Load() {
		p.writeErrStatusf(w, r, http.StatusServiceUnavailable, "%s is in transition, cannot process the request", p.si)
		return true // fail
	}
	if smap.isPrimary(p.si) {
		return false // ok, can execute
	}
	// We must **not** send any request body when doing HEAD request.
	// Otherwise, the request can be rejected and terminated.
	if r.Method != http.MethodHead {
		if len(origBody) > 0 && len(origBody[0]) > 0 {
			body = origBody[0]
		} else if msg != nil {
			body = cos.MustMarshal(msg)
		}
	}
	rprimary := &p.rproxy.primary

	// TODO:
	// Three S3 endpoints forward here - putBckS3, delBckS3, and putBckVersioningS3.
	// Select the S3 error handler for those requests so that an _unreachable_ primary
	// produces an XML error response instead of a bare 502 (can wait; unlikely; benign).

	rprimary.mu.Lock()
	if rprimary.url != smap.Primary.PubNet.URL {
		rprimary.url = smap.Primary.PubNet.URL
		uparsed, err := url.Parse(smap.Primary.PubNet.URL)
		cos.AssertNoErr(err)
		config := cmn.GCO.Get()
		rprimary.rp = httputil.NewSingleHostReverseProxy(uparsed)
		rprimary.rp.Transport = rpTransportIntra(config)
		rprimary.rp.ErrorHandler = p.rpErrHandler
	}
	rp := rprimary.rp
	rprimary.mu.Unlock()

	if len(body) > 0 {
		debug.AssertFunc(func() bool {
			l, _ := io.Copy(io.Discard, r.Body)
			return l == 0
		})

		r.Body = io.NopCloser(bytes.NewBuffer(body))
		r.ContentLength = int64(len(body)) // Directly setting `Content-Length` header.
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		pname := smap.Primary.StringEx()
		if msg != nil {
			nlog.Infoln(p.String(), "forwarding [", msg.Action, s, "] to the primary", pname)
		} else {
			nlog.Infoln(p.String(), "forwarding [", s, "] to the primary", pname)
		}
	}
	rp.ServeHTTP(w, r)
	return true // forwarded
}

// destination: a node in this cluster, including its public URL
func rpTransportIntra(config *cmn.Config) *http.Transport {
	return _rpTransport(config, config.Net.HTTP.ToTLSAlt())
}

// destination: remote AIS cluster or cloud (alt_tls_dns_name does not apply)
func rpTransportExt(config *cmn.Config) *http.Transport {
	return _rpTransport(config, config.Net.HTTP.ToTLS())
}

func _rpTransport(config *cmn.Config, sargs cmn.TLSArgs) *http.Transport {
	transport := cmn.NewTransport(cmn.TransportArgs{
		ClientTimeout:    config.Client.Timeout.D(),
		IdleConnTimeout:  config.Net.HTTP.IdleConnTimeout.D(),
		IdleConnsPerHost: config.Net.HTTP.MaxIdleConnsPerHost,
		MaxIdleConns:     config.Net.HTTP.MaxIdleConns,
		PreferIPv6:       g.netServ.control.useIPv6,
	})
	if config.Net.HTTP.UseHTTPS {
		if err := cmn.SetTLS(transport, sargs, true /*intra-cluster*/); err != nil {
			cos.ExitLog(err)
		}
	}
	return transport
}

type (
	stdlibErrHdlr func(http.ResponseWriter, *http.Request, error)
)

// ref: stdlib httputil/reverseproxy.go
// - type: stdlibErrHdlr
// - impl: similar to defaultErrorHandler
func (p *proxy) rpErrHandler(w http.ResponseWriter, r *http.Request, err error) {
	p._rpErrLog(r, err)
	w.WriteHeader(http.StatusBadGateway)
}

// (ditto) when client speaks S3: return an XML error response
// instead of leaving the SDK to synthesize one from a bare status
func (p *proxy) rpErrHandlerS3(w http.ResponseWriter, r *http.Request, err error) {
	p._rpErrLog(r, err)
	s3.WriteErr(w, r, s3.ErrInfo{Err: err, Status: http.StatusBadGateway})
}

func (p *proxy) _rpErrLog(r *http.Request, err error) {
	var (
		smap = p.owner.smap.get()
		si   = smap.PubNet2Node(r.URL.Host) // assuming pub
		dst  = r.URL.Host
	)
	if si != nil {
		dst = "node " + si.StringEx()
	}
	if cos.IsErrRetriableConn(err) {
		nlog.Warningf("%s: %s temporarily unreachable (%s %s): %v", p, dst, r.Method, r.URL.Path, err)
	} else {
		nlog.Errorf("%s rproxy to %s (%s %s): %v", p, dst, r.Method, r.URL.Path, err)
	}
}

func (p *proxy) reverseNodeRequest(w http.ResponseWriter, r *http.Request, smap *smapX, si *meta.Snode) {
	debug.AssertFunc(func() bool { return si.ID() != p.SID() }, "reversing to self")

	// stamp/sign over intra-control net
	debug.AssertFunc(func() bool { return smap.isValid() })

	// caution: svReq.payload() currently does not include query, host, and scheme; if it ever changes
	// the following will have to change as well
	p.setIntraHdrs(r, smap, si != nil)
	p.reverseRequest(w, r, si.ID(), si.URL(cmn.NetIntraControl))
}

// Relay to a cluster node. An optional error handler applies only
// to this request; nil retains the cached handler.
func (p *proxy) reverseRequest(w http.ResponseWriter, r *http.Request, nodeID, rawURL string, errHdlr ...stdlibErrHdlr) {
	rproxy := p.rproxy.loadOrStore(nodeID, rawURL, rpTransportIntra, p.rpErrHandler)
	if len(errHdlr) > 0 && errHdlr[0] != nil {
		// Keep the cached instance and its shared connection pool intact.
		copyRP := *rproxy
		copyRP.ErrorHandler = errHdlr[0]
		rproxy = &copyRP
	}
	rproxy.ServeHTTP(w, r)
}

func (p *proxy) reverseRemAis(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg, bck *cmn.Bck, query url.Values) {
	var (
		backend     = cmn.BackendConfAIS{}
		aliasOrUUID = bck.Ns.UUID
		config      = cmn.GCO.Get()
		v           = config.Backend.Get(apc.AIS)
	)
	if v == nil {
		p.writeErrMsg(w, r, "no remote ais clusters attached")
		return
	}

	cos.MustMorphMarshal(v, &backend)
	urls, exists := backend[aliasOrUUID]
	if !exists {
		var refreshed bool
		if p.remais.Ver == 0 {
			p.remaisRefreshOnce(&config.ClusterConfig)
			refreshed = true
		}
	ml:
		p.remais.mu.RLock()
		for _, remais := range p.remais.A {
			if remais.Alias == aliasOrUUID || remais.UUID == aliasOrUUID {
				urls = []string{remais.URL}
				exists = true
				break
			}
		}
		p.remais.mu.RUnlock()
		if !exists && !refreshed {
			p.remaisRefreshOnce(&config.ClusterConfig)
			refreshed = true
			goto ml
		}
	}
	if !exists {
		err := cos.NewErrNotFound(p, "remote UUID/alias "+aliasOrUUID)
		p.writeErr(w, r, err)
		return
	}

	debug.Assert(len(urls) > 0)
	if _, err := url.Parse(urls[0]); err != nil {
		p.writeErr(w, r, err)
		return
	}
	if msg != nil {
		body := cos.MustMarshal(msg)
		r.ContentLength = int64(len(body))
		r.Body = io.NopCloser(bytes.NewReader(body))
	}

	bck.Ns.UUID = ""
	query = cmn.DelBckFromQuery(query)
	query = bck.AddToQuery(query)
	r.URL.RawQuery = query.Encode()
	p.rproxy.loadOrStore(aliasOrUUID, urls[0], rpTransportExt, p.rpErrHandler).ServeHTTP(w, r)
}

//////////////////
// reverseProxy //
//////////////////

func (rp *reverseProxy) init() {
	rp.cloud = &httputil.ReverseProxy{
		Director:  func(_ *http.Request) {},
		Transport: rpTransportExt(cmn.GCO.Get()),
	}
}

func (rp *reverseProxy) loadOrStore(uuid, rawURL string, newTr func(*cmn.Config) *http.Transport, errHdlr stdlibErrHdlr) *httputil.ReverseProxy {
	revProxyIf, exists := rp.nodes.Load(uuid)
	if exists {
		shrp := revProxyIf.(*singleRProxy)
		if shrp.u == rawURL { // compare URL strings as is
			return shrp.rp
		}
	}
	u, err := url.Parse(rawURL)
	debug.AssertNoErr(err)

	rproxy := httputil.NewSingleHostReverseProxy(u)
	rproxy.Transport = newTr(cmn.GCO.Get())
	rproxy.ErrorHandler = errHdlr

	// NOTE: concurrent callers may race on first use or URL change.
	// The last store wins, but correctness is unaffected: every entry is valid for its `uuid` and URL
	rp.nodes.Store(uuid, &singleRProxy{rproxy, rawURL})
	return rproxy
}

//
// relay helpers (below):
// - relayAction, relayObj: path 4 (see above)
// - limitRelayBody, setBufferedBody: public control bodies relayed via path 1
//

// relay an object action; its body was already validated at the proxy
func (p *proxy) relayAction(w http.ResponseWriter, r *http.Request, bck *meta.Bck, objName string, msg *apc.ActMsg) {
	smap := p.owner.smap.get()
	si, err := smap.HrwObjName2T(bck, objName)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(msg.Action, bck.Cname(objName), "=>", si.StringEx())
	}

	var (
		hdr     http.Header
		timeout = apc.LongTimeout // (may involve remote backend)
	)
	switch msg.Action {
	case apc.ActRenameObject, apc.ActCheckLock:
		timeout = apc.DefaultTimeout
	case apc.ActMptUpload:
		// native user metadata (see api.MptArgs and target CustomMDFromHeader)
		if vs, ok := r.Header[apc.HdrObjCustomMD]; ok {
			hdr = http.Header{apc.HdrObjCustomMD: vs}
		}
	}
	p.relayObj(w, r, smap, si, cos.MustMarshal(msg), hdr, timeout)
}

// relay validated object request to its target via intra-control call
// - body: validated (and size-limited) action message
// - hdr: client headers to forward, if any
func (p *proxy) relayObj(w http.ResponseWriter, r *http.Request, smap *smapX, tsi *meta.Snode, body []byte, hdr http.Header, timeout time.Duration) {
	// keep object name intact (see also redurl)
	path := r.URL.Path
	if cmn.HasSpecialSymbols(path) {
		path = r.URL.EscapedPath()
	}
	cargs := allocCargs()
	{
		cargs.si = tsi
		cargs.req = cmn.HreqArgs{Method: r.Method, Path: path, RawQuery: r.URL.RawQuery, Header: hdr, Body: body}
		cargs.timeout = timeout
	}
	res := p.call(cargs, smap)
	freeCargs(cargs)

	switch {
	case res.err == nil:
		if l := len(res.bytes); l > 0 {
			w.Header().Set(cos.HdrContentLength, strconv.Itoa(l))
			w.WriteHeader(res.status)
			w.Write(res.bytes)
		} else {
			w.WriteHeader(res.status)
		}
	case res.status == http.StatusLocked:
		// check-lock: write-locked (see api.CheckObjectLock)
		w.WriteHeader(res.status)
	default:
		// no target status (e.g., connection refused) or failed to read successful response
		ecode := res.status
		if ecode < http.StatusBadRequest {
			ecode = http.StatusBadGateway
		}
		p.writeErr(w, r, res.toErr(), ecode)
	}
	freeCR(res)
}

// bound public control bodies before relaying; buffer only unknown sizes
// (signed relay carries the exact length - see setIntraHdrs)
func (p *proxy) limitRelayBody(w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength >= 0 {
		return p.limitPubBody(w, r, cmn.MaxCtrlBodySize)
	}
	body, err := p.readCtrlBody(w, r, cmn.MaxCtrlBodySize)
	if err != nil {
		return err
	}
	setBufferedBody(r, body)
	return nil
}

// install a buffered body with its exact length (no chunked transfer encoding)
func setBufferedBody(r *http.Request, body []byte) {
	r.Body = http.NoBody
	if len(body) != 0 {
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	r.ContentLength = int64(len(body))
	r.TransferEncoding = nil
}
