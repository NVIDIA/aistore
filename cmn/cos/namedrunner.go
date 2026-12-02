// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

type (
	Runner interface {
		Name() string
		Run() error
		Stop(error)
	}
	// a strict subset of the core.Xact
	Stopper interface {
		Abort(error) bool
		IsAborted() bool
		IsDone() bool
		Name() string
		ChanAbort() <-chan error
	}
)
