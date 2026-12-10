// Package api provides native Go-based API/SDK over HTTP(S).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package api

import (
	"net/http"
	"net/url"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/stats"

	jsoniter "github.com/json-iterator/go"
)

// How to compute throughputs:
//
// - AIS supports several enumerated "kinds" of metrics (for complete enum, see stats/api.go).
// - By convention, metrics that have `KindThroughput` kind are named with ".bps" ("bytes per second") suffix.
// - ".bps" metrics reported by api.GetClusterStats and api.GetDaemonStats are, in fact, cumulative byte numbers.
// - It is the client's responsibility to compute the actual throughputs as only the client knows _when_ exactly
//   the same ".bps" metric was queried the previous time.
//
// See also:
// - api.GetClusterStats
// - api.GetDaemonStats
// - api.GetStatsAndStatus
// - stats/api.go

//
// cluster ----------------------
//

func GetClusterStats(bp BaseParams) (res stats.Cluster, err error) {
	bp.Method = http.MethodGet
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathClu.S
		reqParams.Query = url.Values{apc.QparamWhat: []string{apc.WhatNodeStats}}
	}

	var rawStats stats.ClusterRaw
	_, err = reqParams.DoReqAny(&rawStats)
	FreeRp(reqParams)
	if err != nil {
		return
	}

	res.Proxy = rawStats.Proxy
	res.Target = make(map[string]*stats.Node, len(rawStats.Target))
	for tid := range rawStats.Target {
		var ts stats.Node
		if err := jsoniter.Unmarshal(rawStats.Target[tid], &ts); err == nil {
			res.Target[tid] = &ts
		}
	}
	return
}

//
// node ----------------------
//

func _nodeStats(bp BaseParams, sid, what string, out any) (err error) {
	bp.Method = http.MethodGet
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathReverseDae.S // NOTE: reverse, via p.reverseHandler
		reqParams.Query = url.Values{apc.QparamWhat: []string{what}}
		reqParams.Header = http.Header{apc.HdrNodeID: []string{sid}}
	}

	// always msgpack stats.NodeStatus and stats.Node
	reqParams.Header.Set(cos.HdrAccept, cos.ContentMsgPack)
	reqParams.buf = allocMbuf()

	_, err = reqParams.DoReqAny(out)

	freeMbuf(reqParams.buf)
	FreeRp(reqParams)
	return err
}

// NOTE: direct call used only in tests (remove?)
func GetDaemonStats(bp BaseParams, node *meta.Snode) (ds *stats.Node, err error) {
	ds = &stats.Node{}
	err = _nodeStats(bp, node.ID(), apc.WhatNodeStats, ds)
	return ds, err
}

// returns both node's stats (as above) and extended status
func GetStatsAndStatus(bp BaseParams, node *meta.Snode) (ds *stats.NodeStatus, err error) {
	ds = &stats.NodeStatus{}
	err = _nodeStats(bp, node.ID(), apc.WhatNodeStatsAndStatus, ds)
	return ds, err
}

// GetSoftwareVersion returns the software version reported by a specific node.
func GetSoftwareVersion(bp BaseParams, node *meta.Snode) (version string, err error) {
	err = getNodeReverseStr(bp, node, apc.WhatSoftwareVersion, &version)
	return
}

func GetDiskRWUtilCap(bp BaseParams, tid string) (out *fs.TcdfExt, err error) {
	out = &fs.TcdfExt{}
	err = _nodeStats(bp, tid, apc.WhatDiskRWUtilCap, out)
	return out, err
}

func GetAnyStats(bp BaseParams, sid, what string) (out []byte, err error) {
	bp.Method = http.MethodGet
	reqParams := AllocRp()
	{
		reqParams.BaseParams = bp
		reqParams.Path = apc.URLPathReverseDae.S // NOTE: reverse, via p.reverseHandler
		reqParams.Query = url.Values{apc.QparamWhat: []string{what}}
		reqParams.Header = http.Header{apc.HdrNodeID: []string{sid}}
	}
	resp, err := reqParams.do()
	if err != nil {
		return nil, err
	}
	out, err = cmn.ReadAllN(resp.Body, resp.ContentLength)
	cos.DrainReader(resp.Body)
	resp.Body.Close()
	FreeRp(reqParams)
	return out, err
}

//
// reset (cluster | node) stats _or_ only error counters ------------
//

func ResetClusterStats(bp BaseParams, errorsOnly bool) (err error) {
	return _putCluster(bp, apc.ActMsg{Action: apc.ActResetStats, Value: errorsOnly})
}

func ResetDaemonStats(bp BaseParams, node *meta.Snode, errorsOnly bool) error {
	return _putDaemon(bp, node.ID(), apc.ActMsg{Action: apc.ActResetStats, Value: errorsOnly})
}
