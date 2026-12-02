// Package aisloader
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package aisloader

import (
	"testing"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/tools/tassert"

	jsoniter "github.com/json-iterator/go"
)

func TestDryRunConfigOverrides(t *testing.T) {
	f, p := newConfigFlags(t)
	path := writeTestConfig(t, "numworkers: 3\nsubdir: run-1/\ntotalputsize: 1MiB\n")
	tassert.CheckFatal(t, f.Parse([]string{
		"-config=" + path,
		"-numworkers=4",
		"-dry-run",
		"-pctput=100",
		"-maxsize=4KiB",
		`-bprops="mirror":{"enabled":true},`,
	}))
	tassert.CheckFatal(t, loadConfig(f, p.configPath))
	tassert.CheckFatal(t, p.initRunParams())

	config, err := marshalResolvedConfig(f, p, dryRunRuntime{})
	tassert.CheckFatal(t, err)

	var got struct {
		NumWorkers   int        `json:"numworkers"`
		Subdir       string     `json:"subdir"`
		TotalPutSize int64      `json:"totalputsize"`
		PctPut       int        `json:"pctput"`
		MaxSize      int64      `json:"maxsize"`
		Bprops       cmn.Bprops `json:"bprops"`
	}
	tassert.CheckFatal(t, jsoniter.Unmarshal(config, &got))
	tassert.Errorf(t, got.NumWorkers == 4, "numworkers = %d, want 4", got.NumWorkers)
	tassert.Errorf(t, got.Subdir == "run-1", "subdir = %q, want run-1", got.Subdir)
	tassert.Errorf(t, got.TotalPutSize == cos.MiB, "totalputsize = %d, want 1MiB", got.TotalPutSize)
	tassert.Errorf(t, got.PctPut == 100, "pctput = %d, want 100", got.PctPut)
	tassert.Errorf(t, got.MaxSize == 4*cos.KiB, "maxsize = %d, want 4KiB", got.MaxSize)
	tassert.Errorf(t, got.Bprops.Mirror.Enabled, "expected mirroring enabled in bprops")
}
