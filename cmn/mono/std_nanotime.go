//go:build !mono

// Package mono provides low-level monotonic time
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package mono

import (
	"time"
)

func NanoTime() int64 { return time.Now().UnixNano() }
