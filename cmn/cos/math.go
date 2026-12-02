// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import "github.com/NVIDIA/aistore/cmn/debug"

func DivCeil(a, b int64) int64 {
	d, r := a/b, a%b
	if r > 0 {
		return d + 1
	}
	return d
}

// inlines (rather than generics)
func DivRound(a, b int) int          { return (a + b/2) / b }
func DivRoundI64(a, b int64) int64   { return (a + b/2) / b }
func DivRoundU64(a, b uint64) uint64 { return (a + b/2) / b }

// Euclidean algorithm (approx. 300 BCE)
func GCD(a, b int64) int64 {
	debug.Assert(a >= 0 && b >= 0)
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// returns smallest number divisible by `align` that is greater or equal `val`
func CeilAlignI64(val, align int64) int64 {
	mod := val % align
	if mod != 0 {
		val += align - mod
	}
	return val
}

func RatioPct(high, low, curr int64) int64 {
	debug.Assert(high > low && low > 0)
	if curr <= low {
		return 0
	}
	if curr >= high {
		return 100
	}
	return (curr - low) * 100 / (high - low)
}

// (see also: ClampDuration)
func ClampInt(i, mini, maxi int) int {
	debug.Assert(mini <= maxi, mini, " vs ", maxi)
	if i < mini {
		return mini
	}
	return min(i, maxi)
}

func ClampI64(i, mini, maxi int64) int64 {
	debug.Assert(mini <= maxi, mini, " vs ", maxi)
	if i < mini {
		return mini
	}
	return min(i, maxi)
}
