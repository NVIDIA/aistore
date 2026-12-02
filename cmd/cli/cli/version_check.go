// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
// This file contains utility functions and types.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"fmt"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"

	"github.com/urfave/cli"
)

// The CLI determines compatibility as follows:
//
// * different Major-version always means: incompatible
//
// * Minor-version distance:
//   - gap == 0 => fully compatible
//   - gap == 1 => warn: "may not be fully compatible"
//   - gap >= 2 => incompatible

func parseAisnodeVersionOrWarn(c *cli.Context, s string) (v cos.Version, ok bool) {
	v, ok = cos.ParseVersion(s)
	if ok {
		return v, true
	}
	warn := fmt.Sprintf("unexpected aistore version format: %q", s)
	fmt.Fprintln(c.App.ErrWriter, fred("Error: ")+warn)
	debug.Assert(false)
	return v, false
}

func supportsAllAtLeast(statusMap teb.NodeStatusMap, version string) bool {
	for _, ds := range statusMap {
		if ds.Node.Snode.InMaintOrDecomm() {
			continue
		}
		if !cos.VersionAtLeast(ds.Version, version) {
			return false
		}
	}
	return true // default
}

func clusterSupportsAtLeast(c *cli.Context, version string) bool {
	smap, err := getClusterMap(c)
	if err != nil {
		return false
	}
	for _, nodeMap := range []meta.NodeMap{smap.Tmap, smap.Pmap} {
		for _, node := range nodeMap {
			if node.InMaintOrDecomm() {
				continue
			}
			actual, err := api.GetSoftwareVersion(apiBP, node)
			if err != nil || !cos.VersionAtLeast(actual, version) {
				return false
			}
		}
	}
	return true
}

// return true when an active proxy is known to run an older version (unknown versions don't count)
func proxiesOlderThan(c *cli.Context, version string) bool {
	smap, err := getClusterMap(c)
	if err != nil {
		return false
	}
	for _, node := range smap.Pmap {
		if node.InMaintOrDecomm() {
			continue
		}
		actual, err := api.GetSoftwareVersion(apiBP, node)
		if err == nil && actual != "" && !cos.VersionAtLeast(actual, version) {
			return true
		}
	}
	return false
}

func checkVersionWarn(c *cli.Context, role string, stmap teb.NodeStatusMap) bool {
	// TODO: remove "(in maintenance mode?)" hint - see related `bab474d19ccc`
	const fmtEmptyVer = "empty version from %s (in maintenance mode?)"

	longParams := getLongRunParams(c)
	if longParams != nil && longParams.iters > 0 {
		return false // already warned once, nothing to do
	}

	expectedVer, ok := parseAisnodeVersionOrWarn(c, cmn.VersionAIStore)
	if !ok {
		return false
	}
	expected := expectedVer.String()

	for _, ds := range stmap {
		if ds.Version == "" {
			if ds.Status != teb.NodeOnline || ds.Node.Snode.InMaintOrDecomm() {
				continue
			}
			actionWarnf(c, fmtEmptyVer, ds.Node.Snode.StringEx())
			continue
		}

		actualVer, ok := cos.ParseVersion(ds.Version)
		if !ok {
			warn := fmt.Sprintf("%s: unexpected version format: %q", ds.Node.Snode.StringEx(), ds.Version)
			fmt.Fprintln(c.App.ErrWriter, fred("Error: ")+warn)
			debug.Assert(false)
			continue
		}

		gap, incompat := cos.VersionGap(expectedVer, actualVer)
		if gap == 0 {
			continue
		}

		cnt := countMismatch(stmap, ds, func(v cos.Version) bool {
			gap2, _ := cos.VersionGap(expectedVer, v)
			return gap2 == gap
		})
		verWarn(c, ds.Node.Snode, role, ds.Version, expected, cnt, incompat)
		return false
	}
	return true
}

// countMismatch counts nodes (excluding ds itself) that match the mismatch condition.
func countMismatch(stmap teb.NodeStatusMap, ds *stats.NodeStatus, matchFunc func(cos.Version) bool) int {
	var cnt int
	for _, ds2 := range stmap {
		if ds2.Node.Snode.InMaintOrDecomm() {
			continue
		}
		if ds.Node.Snode.ID() == ds2.Node.Snode.ID() {
			continue
		}
		if ds2.Version == "" {
			continue // empty versions already warned about in main loop
		}
		v, ok := cos.ParseVersion(ds2.Version)
		if !ok {
			continue
		}
		if matchFunc(v) {
			cnt++
		}
	}
	return cnt
}

func verWarn(c *cli.Context, snode *meta.Snode, role, version, expected string, cnt int, incompat bool) {
	var (
		sname, format, s1, s2 string
	)
	if role == apc.Proxy {
		sname = meta.Pname(snode.ID())
	} else {
		sname = meta.Tname(snode.ID())
	}
	s2 = "s"
	if cnt > 0 {
		s2 = ""
		s1 = fmt.Sprintf(" and %d other %s node%s", cnt, role, cos.Plural(cnt))
	}
	if incompat {
		format = "node %s%s run%s aistore software version %s, which is not compatible with the CLI (expecting v%s)"
	} else {
		if flagIsSet(c, nonverboseFlag) {
			return
		}
		format = "node %s%s run%s aistore software version %s, which may not be fully compatible with the CLI (expecting v%s)"
	}

	actionWarnf(c, format+"\n", sname, s1, s2, version, expected)
}
