// Package memsys provides memory management and slab/SGL allocation with io.Reader and io.Writer interfaces
// on top of scatter-gather lists of reusable buffers.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package memsys

import (
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/cmn/oom"
	"github.com/NVIDIA/aistore/sys"
)

func (r *MMSA) freeMemToOS(mingc int64, p int, forces ...bool) {
	var force bool
	if len(forces) > 0 {
		force = forces[0]
	}
	if p >= PressureExtreme {
		force = true
	}
	if !force && p <= PressureLow {
		if togc := r.toGC.Load(); togc < mingc {
			return // too little to bother
		}
	}

	var (
		load, isExtreme = sys.CPU(false /*periodic*/)
		highLoad        = sys.HighLoadWM()
	)
	if !force {
		// too busy and not too "pressured"
		switch {
		case isExtreme && p <= PressureExtreme:
			return
		case load >= highLoad && p <= PressureHigh:
			return
		case load >= max(highLoad>>1, 1) && p <= PressureModerate:
			return
		}
	}

	//
	// NOTE: calling an expensive serialized goroutine
	//
	if started := oom.FreeToOS(force); !started {
		return
	}
	togc := r.toGC.Swap(0)
	nlog.Warningln(r.String(), "free mem to OS(pressure,force,togc,load) [", p, force, cos.IEC(togc, 1), load, "]")
}
