// Package sys provides helpers to read system info (CPU, memory, loadavg, processes)
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package sys

// best-effort auto-detect running in container
func detect() bool { return false }
