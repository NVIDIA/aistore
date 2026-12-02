// Package ios is a collection of interfaces to the local storage subsystem;
// the package includes OS-dependent implementations for those interfaces.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ios

type (
	DiskStats struct {
		RBps, Ravg, WBps, Wavg, Util int64
	}
	AllDiskStats map[string]DiskStats
)
