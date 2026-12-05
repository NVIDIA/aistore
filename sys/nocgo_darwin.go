//go:build darwin && !cgo

// Package sys provides helpers to read system info (CPU, memory, loadavg, processes)
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package sys

import "errors"

// NOTE: stub out cgo-only readers (mem_darwin.go, loadavg_darwin.go) for CGO_ENABLED=0 builds
var errDarwinCgo = errors.New("darwin: memory statistics and load averages require cgo")

func readMemHost() (MemStat, error) { return MemStat{}, errDarwinCgo }
func LoadAverage() (LoadAvg, error) { return LoadAvg{}, errDarwinCgo }
