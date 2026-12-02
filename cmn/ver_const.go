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

// Software compatibility thresholds:
//   - keep all current and future capability and upgrade boundaries here, as string constants;
//     do not retain parsed cos.Version values in package-level variables;
//   - name thresholds for the capability they gate, even when several share the same release;
//     each value records when support was introduced and does not advance with VersionAIStore;
//   - use major.minor only: cos.VersionAtLeast parses on demand and ignores RC/build suffixes;
//     empty or malformed peer versions do not establish support;
//   - minimum-version checks establish capability support, not exact-version compatibility;
//     policies requiring identical versions must compare VersionAIStore separately;
//   - these software thresholds are independent of the on-disk MetaVer* constants below.
const (
	MinVerSysCPUStats      = "4.5" // MemCPUInfo CPU stats; older nodes report load averages
	MinVerNodeJoin         = "5.0" // mandatory bridge release and HdrNodeVersion
	MinVerIntraClusterAuth = "5.1" // node verifying keys and intra-cluster request authentication
	MinVerKaliveReject     = "5.2" // typed keepalive rejection understood by the sender
	MinVerPlacement        = "5.2" // weighted Smap and bucket placement overrides
	MinVerBsummPerTarget   = "5.2" // per-target bucket summary (apc.BsummCtrlMsg.PerTarget; proxy-side)
	MinVerBackendOnDemand  = "5.3" // on_demand field in cluster config and BMD
	MinVerPageCache        = "5.3" // proxy page cache (NBI listing)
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
