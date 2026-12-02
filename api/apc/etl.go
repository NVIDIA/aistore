// Package apc: API control messages and constants
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package apc

import "strings"

type ETLPipeline []string

const ETLPipelineSeparator = ","

func (ep *ETLPipeline) Join(node string) {
	*ep = append(*ep, node)
}

func (ep *ETLPipeline) Pack() string {
	return strings.Join(*ep, ETLPipelineSeparator)
}

func (ep *ETLPipeline) String() string {
	return ep.Pack()
}
