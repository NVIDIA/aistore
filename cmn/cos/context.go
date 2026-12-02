// Package cos provides common low-level types and utilities for all aistore projects.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"io"
)

type (
	// Declare a new type for Context field names.
	contextID string

	ReadWrapperFunc func(r io.ReadCloser) io.ReadCloser
	SetSizeFunc     func(size int64)
)

const (
	CtxReadWrapper contextID = "readWrapper" // context key for ReadWrapperFunc
	CtxSetSize     contextID = "setSize"     // context key for SetSizeFunc
)
