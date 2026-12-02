// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"fmt"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/stats"
)

func (t *target) SoftFSHC() {
	avail := fs.GetAvail()
	for _, mi := range avail {
		t.fshc.OnErr(mi, "")
	}
}

func (t *target) FSHC(err error, mi *fs.Mountpath, fqn string) {
	debug.Assert(mi != nil)

	config := cmn.GCO.Get()
	if cmn.IsErrCapExceeded(err) {
		cs := t.oos(config)
		nlog.Errorf("%s: OOS (%s) via FSHC, %s", t, cs.String(), mi)
		return
	}

	if !config.FSHC.Enabled {
		return
	}

	// NOTE: filter-out non-IO errors
	if !t.fshc.IsErr(err) {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Warningln(err, "is not one of the error types to trigger FSHC, ignoring...")
		}
		return
	}

	// fqn takes priority iff: provided and resolves => mountpath
	if fqn != "" {
		if fqnmi, _, err := fs.FQN2Mpath(fqn); err == nil {
			mi = fqnmi
		}
	}

	if !mi.IsAvail() {
		nlog.Warningln(mi.String(), "is not available (possibly disabled or detached), skipping FSHC")
		return
	}

	warn := fmt.Sprintf("%s: waking up FSHC to check %s, err: %v", t, mi, err)
	nlog.ErrorDepth(1, warn)

	// counting I/O errors per mountpath
	vlabs := map[string]string{stats.VlabMountpath: mi.String()}
	t.statsT.AddWith(cos.NamedVal64{
		Name:    stats.ErrFSHCCount,
		Value:   1,
		VarLabs: vlabs},
	)
	t.fshc.OnErr(mi, fqn)
}

// implements health.disabler interface
func (t *target) DisableMpath(mi *fs.Mountpath) (err error) {
	_, err = t.fsprg.disableMpath(mi.Path, true /*dont-resilver*/)

	t.statsT.SetFlag(cos.NodeAlerts, cos.DiskFault)
	return err
}
