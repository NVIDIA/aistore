// Package sys provides helpers to read system info (CPU, memory, loadavg, processes)
// with support for cgroup v2 and a moving-average CPU estimator.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package sys

import (
	"io"
	"os"
	"strings"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
)

const (
	// /proc/self/cgroup — this process's cgroup membership (not PID 1's).
	// Using "self" is correct: in K8s with sidecar containers or cgroup
	// namespaces, PID 1 may be in a different cgroup than the AIS process.
	selfCgroup = proc + "self/cgroup"
)

// unified v2 system: /proc/self/cgroup contains a single line: "0::/<relative-path>";
// hybrid v1+v2:      multiple lines; look for the "0::" entry;
// pure v1 system:    "0::" line is absent - return empty string.
func cgroupV2Rel() (rel string, err error) {
	err = cos.ReadLines(selfCgroup, func(line string) error {
		if after, ok := strings.CutPrefix(line, "0::"); ok {
			rel = after
			return io.EOF // stop
		}
		return nil
	})
	return rel, err
}

// private cgroup namespace (v2 default: Docker, Podman, containerd, CRI-O)
// - the kernel shows the namespace root as "0::/" in /proc/self/cgroup
// - the root of the actual hierarchy has neither cpu.max nor memory.max
// - hence "0::/" with either file present means a namespaced, non-root cgroup
// - bare-metal processes, including systemd services with limits, never match
func privateCgroupNS() bool {
	rel, err := cgroupV2Rel()
	if err != nil || rel != "/" {
		return false
	}
	for _, knob := range [...]string{cgV2CPUMax, cgV2MemMax} {
		if _, err := os.Stat(contBase + "/" + knob); err == nil {
			return true
		}
	}
	return false
}

func initCgroupV2Paths() bool {
	rel, err := cgroupV2Rel()
	if err != nil {
		nlog.Warningln("cgroup v2:", err)
		return false
	}
	if rel == "" {
		return false
	}

	base := contBase + rel
	if !strings.HasSuffix(base, "/") {
		base += "/"
	}

	if _, err := os.Stat(base + cgV2CPUStat); err != nil {
		nlog.Warningf("cgroup v2: found %s entry %q but %s%s does not exist: %v",
			selfCgroup, rel, base, cgV2CPUStat, err)
		return false
	}

	// standard v2 knobs in the same cgroup directory
	contCgroupV2Base = base
	contCPUV2Stat = base + cgV2CPUStat
	contCPUV2Max = base + cgV2CPUMax

	// memory controller may not be enabled for this cgroup - use host memory
	if _, err := os.Stat(base + cgV2MemMax); !cos.IsNotExist(err) {
		contMemV2Max = base + cgV2MemMax
		contMemV2Current = base + cgV2MemCur
		contMemV2Stat = base + cgV2MemStat
	}
	return true
}
