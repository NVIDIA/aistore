// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
)

var (
	qPool = sync.Pool{
		New: func() any { v := make(url.Values, 5); return v },
	}
)

func qAlloc() url.Values { return qPool.Get().(url.Values) }
func qFree(v url.Values) { clear(v); qPool.Put(v) }

// - xcopy: copy redirect binding - S3 source bucket or native destination (optional; see newSignerExt)
func (p *proxy) redurl(r *http.Request, si *meta.Snode, smapVer int64, netIntra, netPub string, xcopy ...string) (out string) {
	var (
		nodeURL string // dst node
	)
	netPub = cos.Left(netPub, cmn.NetPublic)
	if p.si.LocalNet == nil {
		nodeURL = si.URL(netPub)
	} else {
		var (
			remote = r.RemoteAddr
			local  bool
		)
		if host, _, err := net.SplitHostPort(remote); err == nil {
			remote = host
		}
		if ip := net.ParseIP(remote); ip != nil {
			local = p.si.LocalNet.Contains(ip)
		}
		if local {
			nodeURL = si.URL(netIntra)
		} else {
			nodeURL = si.URL(netPub)
		}
	}

	var (
		sv      *svReq
		sign    = p.svs.sign()
		special = cmn.HasSpecialSymbols(r.URL.Path)
		started = time.Now().UnixNano()
	)
	switch {
	case sign:
		// sign the redirect

		sb := sbAlloc()
		defer sbFree(sb) // computed sv.sig points into sb (to be recycled) but buildURL (below) clones it

		size := len(nodeURL) + len(r.URL.Path) + len(r.URL.RawQuery) + svOverheadURL // !special size; not optimizing
		sb.Reset(size, true)
		if len(xcopy) > 0 && xcopy[0] != "" {
			sv = newSignerExt(r, &p.htrun, sb, smapVer, xcopy[0])
		} else {
			sv = newSigner(r, &p.htrun, sb, smapVer)
		}
		sv.sign(p.SID())

		if !special {
			// fast signing path
			out = sv.buildURL(nodeURL, started)
			break
		}
		fallthrough
	case !sign && special:
		scheme, host, q := _preparse(nodeURL, r)
		raw := p.qencode(q, started, sv)
		u := url.URL{
			Scheme:   scheme,
			Host:     host,
			Path:     r.URL.Path,
			RawQuery: raw,
		}
		out = u.String()
	default:
		// fast path
		q := qAlloc()
		raw := p.qencode(q, started, nil)
		qFree(q)
		if r.URL.RawQuery != "" {
			return nodeURL + r.URL.Path + "?" + r.URL.RawQuery + "&" + raw
		}
		out = nodeURL + r.URL.Path + "?" + raw
	}

	// in the future, we may need to parse nodeURL and use both scheme and host
	return out
}

func _preparse(nodeURL string, r *http.Request) (scheme, host string, q url.Values) {
	scheme = "http"
	if strings.HasPrefix(nodeURL, "https://") {
		scheme = "https"
		host = strings.TrimPrefix(nodeURL, "https://")
	} else {
		host = strings.TrimPrefix(nodeURL, "http://")
	}
	return scheme, host, r.URL.Query()
}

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
