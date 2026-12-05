// Package sys provides helpers to read system info (CPU, memory, loadavg, processes)
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package sys

func initCgroupV2Paths() bool { return false }

func readMemCgroupV2() (MemStat, error) { return MemStat{}, errDarwin }
func readMemCgroupV1() (MemStat, error) { return MemStat{}, errDarwin }
