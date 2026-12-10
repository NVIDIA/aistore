// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import "sync/atomic"

// TODO: unify (as a struct of callbacks or similar) if and when adding another one
var (
	thisNodeName string
	cleanPathErr func(error)

	// is called at *runtime* - via Rom.Set() upon auth.intra_cluster.request_auth transition (off<->on);
	// note that the startup (LoadConfig => GCO.Put) path intentionally does not call this callback
	onSignVerifyToggle func(enabled bool)

	// sparsely log assorted type codes
	errLog struct {
		nbusy atomic.Int64
	}

	// RFC 3986: a set of reserved characters that have special meaning
	// within a URI (Uniform Resource Identifier).
	specialSymbols [256]bool
)

func init() {
	_initGCO()
	_initSpecialSymbols()
}

func _initSpecialSymbols() {
	// control characters (0x00–0x1F) and DEL
	for i := range 0x20 {
		specialSymbols[i] = true
	}
	specialSymbols[0x7f] = true

	// '%': Indicates percent-encoding (e.g., %20 for space) or a literal percent sign.
	// '?': Query string delimiter.
	// '#': Fragment identifier delimiter.
	// ' ': Space (unsafe, must be %20 encoded).
	// '+': Often used for space in x-www-form-urlencoded, or literal plus.
	for _, b := range []byte("%?# +") {
		specialSymbols[b] = true
	}
}

func Init(thisName string, cleanPath func(error), signVerify func(enabled bool)) {
	thisNodeName = thisName
	cleanPathErr = cleanPath
	onSignVerifyToggle = signVerify
}
