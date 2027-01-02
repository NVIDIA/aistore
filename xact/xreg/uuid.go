// Package xreg provides registry and (renew, find) functions for AIS eXtended Actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */

package xreg

import (
	"time"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/xoshiro256"
	"github.com/NVIDIA/aistore/core"

	onexxh "github.com/OneOfOne/xxhash"
)

// retry attempts when collision is detected in registry
const beidMaxRetry = 2

// estimate primary's current time: its time as of the last response + time elapsed since then;
// - close but not equal across targets: round down prior to calling GenBEID
// - use only when there's no cluster-wide "now" to share (e.g. mirroring, single-node)
func EffectiveNow() uint64 {
	return uint64(time.Now().UnixNano() - MyTime.Load() + PrimeTime.Load())
}

// derives a "best-effort UUID" from (bucket, smapVer, tag), bucket = now/div.
//
// `now` must be the same on all targets:
// - copy-listrange, archive: proxy's ptime (Args.PTime)
// - mirror: EffectiveNow rounded down to `div` (best effort: may still straddle a bucket boundary)
//
// prefix (if any) is part of the resulting xaction ID: the registry lookup must use the full ID
//
// retry with `now` as is, rather than its bucket:
// - the same job can be restarted within the same minute any number of times
// - targets with different histories (e.g., one failed to begin) disagree once, not for the entire minute
func GenBEID(prefix string, div uint64, smapVer int64, tag []byte, now uint64) (beid string, prev core.Xact, err error) {
	debug.Assert(div > 0)
	div = max(1, div)

	bucket := now / div
	th := onexxh.Checksum64(tag)
	sv := uint64(smapVer)

	// likely cause for retries:
	// - starting the same xaction type (same tag)
	// - twice within the same minute (div)
	// - under same Smap version

	for attempt := uint64(0); attempt <= beidMaxRetry; attempt++ {
		seed := beidSeed(bucket, sv, th, attempt)
		val := xoshiro256.Hash(seed)
		beid = prefix + cos.GenBEID(val, cos.LenBEID)

		prev, err = GetXact(beid)
		if err != nil {
			return "", nil, err
		}
		if prev == nil {
			return beid, nil, nil
		}
		bucket = now // (see above)
	}

	// giving up (extremely unlikely)
	return "", prev, nil
}

// xoshiro256.Hash diffusion
func beidSeed(bucket, smapv, tagh, attempt uint64) uint64 {
	const (
		g = cos.GoldenRatio
		c = cos.Mix64Mul
	)
	seed := bucket*g ^ (smapv + c) ^ (tagh + g)
	if attempt != 0 {
		seed ^= attempt * c
	}
	return seed
}
