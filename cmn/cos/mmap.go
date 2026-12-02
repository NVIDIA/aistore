// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"sync"

	"github.com/NVIDIA/aistore/cmn/debug"
)

const (
	MultiHashMapCount = 0x40 // m.b. a power of two
	MultiHashMapMask  = MultiHashMapCount - 1
)

type MultiHashMap struct {
	m [MultiHashMapCount]sync.Map
}

func (mhm *MultiHashMap) Get(idx int) *sync.Map {
	debug.Assert(idx >= 0 && idx < MultiHashMapCount, idx)
	return &mhm.m[idx]
}
