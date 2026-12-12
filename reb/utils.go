// Package reb provides global cluster-wide rebalance upon adding/removing storage nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package reb

import (
	"fmt"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/transport"
)

func (reb *Reb) rebID() int64           { return reb.id.Load() }
func (reb *Reb) FilterAdd(uname []byte) { reb.filterGFN.Insert(uname) }

// (limited usage; compare with `abortAll` below)
func (reb *Reb) AbortLocal(olderSmapV int64, err error) {
	rargs := reb.cur.Load()
	if rargs == nil {
		return
	}
	if rargs.smap.Version == olderSmapV {
		if rargs.xreb.Abort(err) {
			nlog.Warningf("%v - aborted", err)
		}
	}
}

func logHdr(rebID int64, smap *meta.Smap, stage ...uint32) string {
	var (
		sb cos.SB
		l  = 64
	)
	sb.Init(l)

	sb.WriteString(core.T.String())
	sb.WriteString("[g")
	sb.WriteInt64(rebID) // (compare with `xact.RebID2S`)
	sb.WriteUint8(',')
	if smap != nil {
		sb.WriteUint8('v')
		sb.WriteInt64(smap.Version)
	} else {
		sb.WriteString("v<???>")
	}
	if len(stage) == 0 {
		sb.WriteUint8(']')
		return sb.String() // "%s[g%d,%s]"
	}
	sb.WriteUint8(',')
	sb.WriteString(stages[stage[0]])
	sb.WriteUint8(']')

	return sb.String() // "%s[g%d,%s,%s]"
}

func warnID(id, remoteID int64, tid string) (s string) {
	const warn = "t[%s] runs %s g[%d] (local g[%d])"
	if id < remoteID {
		s = fmt.Sprintf(warn, tid, "newer", remoteID, id)
	} else {
		s = fmt.Sprintf(warn, tid, "older", remoteID, id)
	}
	return s
}

// update internal stage and (best-effort) notify other targets:
// - bcast (my rebID, my stage) with two possible "aborting" causes:
//   - a) local rebID < my rebID
//   - b) my stage == rebStageAbort
func (rargs *rargs) changeStage(newStage uint32) {
	rargs.stats.stage(newStage)

	// set our own stage
	rargs.stages.stage.Store(newStage)

	dm := rargs.dm
	if dm == nil {
		return
	}

	// notify all
	var (
		ntfn = &stageNtfn{daemonID: core.T.SID(), stage: newStage, rebID: rargs.id}
		hdr  = transport.ObjHdr{}
	)
	hdr.Opaque = ntfn.NewPack(rebMsgNtfn)

	if err := dm.Notif(&hdr); err != nil {
		nlog.Warningln("failed to bcast new-stage notif: [", ntfn.rebID, stages[newStage], err, "]")
	}
}

// Aborts global rebalance and notifies all other targets.
func (rargs *rargs) abortAll(err error) {
	xreb := rargs.xreb
	if xreb == nil || !xreb.Abort(err) {
		return
	}
	dm := rargs.dm
	if dm == nil {
		return
	}

	nlog.InfoDepth(1, xreb.Name(), "abort-and-bcast", err)
	var (
		ntfn = &stageNtfn{daemonID: core.T.SID(), rebID: xreb.RebID(), stage: rebStageAbort}
		hdr  = transport.ObjHdr{}
	)
	hdr.Opaque = ntfn.NewPack(rebMsgNtfn)

	if err := dm.Notif(&hdr); err != nil {
		nlog.Errorln("failed to bcast abort notif: [", ntfn.rebID, err, "]")
	}
}
