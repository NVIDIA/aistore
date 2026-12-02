// Package sys provides helpers to read system info (CPU, memory, loadavg, processes)
// with support for cgroup v2 and a moving-average CPU estimator.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package sys

type (
	LoadAvg struct {
		One     float64 `msg:"o"`
		Five    float64 `msg:"f"`
		Fifteen float64 `msg:"t"`
	}
	//msgp:ignore errLoadAvg
	errLoadAvg struct {
		err error
	}
)
