// Package sys provides helpers to read system info (CPU, memory, loadavg, processes)
// with support for cgroup v2 and a moving-average CPU estimator.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package sys

import (
	"os"
	"runtime"

	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
)

var (
	gcpu cpu

	cgroupVer    int  // 0 = none/bare-metal, 1 = v1, 2 = v2
	contForced   bool // <-- feat.ForceContainerCPUMem at startup
	contDetected bool
)

// resolved cgroup-v2 paths (Linux only)
// (may be nested: K8s, CRI-O, systemd-nspawn, cgroupns=private, etc.)
// - e.g. plain Docker: "/sys/fs/cgroup/"
// - K8s:               "/sys/fs/cgroup/kubepods.slice/.../crio-<hash>.scope/"
var (
	contCPUV2Stat string // contCgroupV2Base + "cpu.stat" (usage_usec, throttled_usec)
	contCPUV2Max  string // contCgroupV2Base + "cpu.max"

	contMemV2Max     string // contCgroupV2Base + "memory.max"     (limit in bytes or "max" (no limit))
	contMemV2Current string // contCgroupV2Base + "memory.current" (current usage (bytes))
	contMemV2Stat    string // contCgroupV2Base + "memory.stat"
)

// num CPUs may get adjusted by Init() below
func init() {
	gcpu.num = runtime.NumCPU()
	gcpu.last.Store(mono.NanoTime() - int64(maxIval)) // non-zero and already expired
}

func isContainerized() bool { return contDetected || contForced }

// container-aware CPU count; GOMAXPROCS
// - AIS node (`aisnode`) calls Init() once upon startup
// - external modules that skip it still get a sane NumCPU() - see above
// - return ("cgroup-v2", etc.) enumerated tags
func Init(forceCont bool) string {
	debug.Assert(gcpu.num > 0)

	contForced = forceCont
	if contDetected = detect(); contDetected || forceCont {
		initCgroupV2Paths() // resolve v2 base (noop on v1/bare-metal)
		if err := gcpu.setNumCgroup(); err != nil {
			nlog.Warningln(err)
		}
	}

	// - warn GOMEMLIMIT
	// - possibly reduce GOMAXPROCS to container's num CPUs
	if val, exists := os.LookupEnv("GOMEMLIMIT"); exists {
		nlog.Warningln("Go environment: GOMEMLIMIT =", val) // soft memory limit for the runtime (IEC units or raw bytes)
	}
	if val, exists := os.LookupEnv("GOMAXPROCS"); exists {
		nlog.Warningln("Go environment: GOMAXPROCS =", val)
		return _tag()
	}

	maxprocs := runtime.GOMAXPROCS(0)
	ncpu := NumCPU() // gcpu.num
	if maxprocs > ncpu {
		nlog.Warningf("Reducing GOMAXPROCS (prev = %d) to %d", maxprocs, ncpu)
		runtime.GOMAXPROCS(ncpu)
	}
	return _tag()
}

func _tag() string {
	switch cgroupVer {
	case 1:
		return "cgroup-v1"
	case 2:
		return "cgroup-v2"
	default:
		debug.Assert(cgroupVer == 0, cgroupVer)
		switch {
		case contDetected:
			return "detected-no-cgroup"
		case contForced:
			return "forced-no-cgroup"
		default:
			return "" // bare-metal
		}
	}
}
