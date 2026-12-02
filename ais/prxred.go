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
			sv = newSignerExt(r, &p.htrun, sb, &p.svs, smapVer, xcopy[0])
		} else {
			sv = newSigner(r, &p.htrun, sb, &p.svs, smapVer)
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

// http-redirect(with-json-message)
func (p *proxy) redirectAction(w http.ResponseWriter, r *http.Request, bck *meta.Bck, objName string, msg *apc.ActMsg) {
	smap := p.owner.smap.get()
	si, err := smap.HrwObjName2T(bck, objName)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(msg.Action, bck.Cname(objName), "=>", si.StringEx())
	}

	redurl := p.redurl(r, si, smap.Version, cmn.NetIntraControl, "")
	http.Redirect(w, r, redurl, http.StatusTemporaryRedirect)
}
