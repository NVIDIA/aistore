// Package tlog provides common logf and logln primitives for dev tools
/*
 * SPDX-FileCopyrightText: Copyright (c) 2021-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package tlog

import (
	"fmt"
	"os"
	"testing"

	"github.com/NVIDIA/aistore/cmn/cos"
)

func prependTime(msg string) string {
	return fmt.Sprintf("[%s] %s", cos.FormatNowStamp(), msg)
}

func Logln(msg string) {
	if testing.Verbose() {
		fmt.Fprintln(os.Stdout, prependTime(msg))
	}
}

func Logf(f string, a ...any) {
	if testing.Verbose() {
		fmt.Fprintf(os.Stdout, prependTime(f), a...)
	}
}

func Logfln(f string, a ...any) {
	if testing.Verbose() {
		fmt.Fprintf(os.Stdout, prependTime(f)+"\n", a...)
	}
}

func LogfCond(cond bool, f string, a ...any) {
	if cond {
		Logf(f, a...)
	}
}
