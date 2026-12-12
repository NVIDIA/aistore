// Package reb provides global cluster-wide rebalance upon adding/removing storage nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package reb

import (
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/fs"
)

// report the installed generation and its stage to polling peers
func (reb *Reb) RebStatus(status *Status) {
	*status = Status{SmapVersion: core.T.Sowner().Get().Version, RebID: reb.rebID()}
	rargs := reb.cur.Load()
	if rargs == nil {
		if status.RebID != 0 {
			status.Stage = rebStageDone
		}
		// read the marker directly: a registered (pending) next generation must not hide it
		status.Aborted = fs.MarkerExists(fname.RebalanceMarker)
		return
	}
	status.RebID = rargs.id
	status.RebVersion = rargs.smap.Version
	status.Stage = rargs.stages.stage.Load()
	status.Running = rargs.xreb.IsRunning()
	status.Aborted = rargs.xreb.IsAborted()
	rargs.xreb.ToStats(&status.Stats)

	if status.Stage == rebStagePostTraverse && status.SmapVersion != status.RebVersion {
		nlog.Warningf("%s: Smap v%d != %d", core.T, status.SmapVersion, status.RebVersion)
	}
}
