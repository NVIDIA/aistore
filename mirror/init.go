// Package mirror provides local mirroring and replica management
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package mirror

import (
	"github.com/NVIDIA/aistore/xact/xreg"
)

func Init() {
	xreg.RegBckXact(&mncFactory{})
	xreg.RegBckXact(&putFactory{})
}
