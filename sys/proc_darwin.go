// Package sys provides helpers to read system info (CPU, memory, loadavg, processes)
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package sys

// TODO: implement

func procMem(_ int) (ProcMemStats, error) {
	return ProcMemStats{}, nil
}

func procCPU(_ int) (ProcCPUStats, error) {
	return ProcCPUStats{}, nil
}

func getFDSize() (int, error) {
	return 0, nil
}
