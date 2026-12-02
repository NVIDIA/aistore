// Package lpi: local page iterator
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package lpi

import "sync"

var pool sync.Pool

func allocPage() Page {
	v := pool.Get()
	if v != nil {
		return v.(Page)
	}
	return make(Page, 1000)
}

func freePage(v Page) {
	clear(v)
	pool.Put(v)
}
