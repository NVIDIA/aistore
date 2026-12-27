// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import "github.com/NVIDIA/aistore/cmn/jsp"

const GitHubHome = "https://github.com/NVIDIA/aistore"

// ========================== NOTE =====================================
//
// - (major.minor) version indicates the current version of AIS software
//   and is updated manually prior to each release;
//   making a build with an updated version is the precondition to
//   creating the corresponding git tag
//
// - MetaVer* constants, on the other hand, specify all current on-disk
//   formatting versions (meta-versions) with the intent to support
//   backward compatibility in the future
//
// - Most of the enumerated types below utilize `jsp` package to serialize
//   and format their (versioned) instances. In its turn, `jsp` itself
//   has a certain meta-version that corresponds to the specific way
//   `jsp` formats its *signature* and other implementation details.

const (
	VersionAIStore = "5.3.rc1"
	VersionCLI     = "1.34"
	VersionLoader  = "2.27"
	VersionAuthN   = "2.4"
)

// node admission policy (see ais/soft_ver)
const MinVerNodeJoin = "5.0" // mandatory bridge release and HdrNodeVersion

// one threshold per release, shared by nodes and CLI
// - compare major.minor via cos.VersionAtLeast (ignores RC/build suffixes)
// - use VersionAIStore for exact matches
// - list releases with mixed-version checks in TestMinVerNodeJoin
//
// mark code that only supports older nodes, clients, or CLI: "[backward compatibility] pre-X.Y"
// - X.Y: the first release that does not need it
// - remove the code once MinVerNodeJoin >= X.Y (TestMinVerNodeJoin fails and lists it)
// - stored data and metadata (e.g., config, BMD, LOM): same tag, without "pre-X.Y" right after it
// (strict decoding, and no guarantee that it was rewritten since)
const (
	Ver5_1 = "5.1" // node verifying keys and intra-cluster authentication
	Ver5_2 = "5.2" // typed keepalive rejection, placement, per-target bucket summary
	Ver5_3 = "5.3" // backend on-demand, proxy page cache, first Smap software level
)

// NOTE: for (local) LOM meta-versions, see core/lom*

const (
	MetaverSmap  = 2 // Smap (cluster map) formatting version a.k.a. meta-version (see core/meta/jsp.go)
	MetaverBMD   = 2 // BMD (bucket metadata) --/--
	MetaverRMD   = 2 // Rebalance MD (jsp)
	MetaverVMD   = 2 // Volume MD (jsp)
	MetaverEtlMD = 2 // ETL MD (jsp)

	MetaverConfig      = 4 // Global Configuration (jsp)
	MetaverAuthNConfig = 1 // Authn config (jsp) // ditto
	MetaverAuthTokens  = 1 // Authn tokens (jsp) // ditto

	MetaverMetasync = 1 // metasync over network formatting version (jsp)

	MetaverJSP = jsp.Metaver // `jsp` own encoding version
)
