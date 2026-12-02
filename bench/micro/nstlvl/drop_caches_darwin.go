// Package nstlvl is intended to measure impact (or lack of thereof) of POSIX directory nesting on random read performance.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package nstlvl

import (
	"os/exec"

	"github.com/NVIDIA/aistore/cmn/cos"
)

func DropCaches() {
	cmd := exec.Command("purge")
	_, err := cmd.Output()
	cos.AssertNoErr(err)
}
