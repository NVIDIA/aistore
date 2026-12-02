// Package apc: API control messages and constants
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package apc

// api.PutApndArchArgs flags
const (
	ArchAppend = 1 << iota
	ArchAppendIfExist
)
