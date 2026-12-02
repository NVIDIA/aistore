// Package fs_test provides tests for fs package
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs_test

import (
	"github.com/NVIDIA/aistore/cmn"
)

func init() {
	config := cmn.GCO.BeginUpdate()
	config.Log.Level = "3"
	cmn.GCO.CommitUpdate(config)
}
