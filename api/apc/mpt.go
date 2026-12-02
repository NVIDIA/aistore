// Package apc: API control messages and constants
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package apc

type (
	MptCompletedPart struct {
		ETag       string `json:"etag"`
		PartNumber int    `json:"part-number"`
	}
	MptCompletedParts []MptCompletedPart
)

func (m MptCompletedParts) Len() int {
	return len(m)
}
