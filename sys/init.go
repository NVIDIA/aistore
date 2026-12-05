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

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
)

var (
	gcpu cpu

	cgroupVer    int    // 0 = none/bare-metal, 1 = v1, 2 = v2
	contForced   bool   // <-- feat.ForceContainerCPUMem at startup
	contDetected bool   // contReason != ""
	contReason   string // why detected (marker file, /proc/1/cgroup token, private cgroup namespace)
)

// resolved cgroup-v2 paths (Linux only)
// (may be nested: K8s, CRI-O, systemd-nspawn, cgroupns=private, etc.)
// - e.g. plain Docker: "/sys/fs/cgroup/"
// - K8s:               "/sys/fs/cgroup/kubepods.slice/.../crio-<hash>.scope/"
var (
	contCgroupV2Base string // resolved v2 cgroup directory (trailing slash)

	contCPUV2Stat string // contCgroupV2Base + "cpu.stat" (usage_usec, throttled_usec)
	contCPUV2Max  string // contCgroupV2Base + "cpu.max"

	// empty when memory controller is not enabled (use host memory)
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
	contReason = detect()
	contDetected = contReason != ""
	if contDetected || forceCont {
		initCgroupV2Paths() // resolve v2 base (noop on v1/bare-metal)
		if err := gcpu.setNumCgroup(); err != nil {
			nlog.Warningln(err)
		}
	}
	logAcct()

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

// log accounting mode and why it was selected
func logAcct() {
	var why string
	switch {
	case contDetected && contForced:
		why = "container (" + contReason + ", ForceContainerCPUMem)"
	case contDetected:
		why = "container (" + contReason + ")"
	case contForced:
		why = "container (ForceContainerCPUMem)"
	default:
		nlog.Infoln("resource accounting: host (no container detected)")
		return
	}
	switch cgroupVer {
	case 2:
		mem := cos.Ternary(contMemV2Max == "", "host memory (no memory.max)", "memory.max")
		nlog.Infoln("resource accounting: cgroup v2,", why+", dir", contCgroupV2Base+",", mem)
	case 1:
		nlog.Infoln("resource accounting: cgroup v1,", why)
	default:
		nlog.Warningln("resource accounting: host,", why, "- no usable cgroup files")
	}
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
