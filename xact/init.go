// Package xact provides core functionality for the AIStore eXtended Actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xact

type global struct {
	incFinished func()
}

var g global

func Init(incFinished func()) {
	g.incFinished = incFinished
}
