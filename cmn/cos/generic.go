// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

// left if non-zero; otherwise right
// (generics)

func Ternary[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}

func NonZero[T comparable](left, right T) T {
	var zero T
	return Ternary(left != zero, left, right)
}
