// Package hk provides mechanism for registering cleanup
// functions which are invoked at specified intervals.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package hk

import "time"

// common cleanup-related durations
// see also: cmn/cos/common_durations

const (
	// hk timers
	DelOldIval        = 24 * time.Minute // cleanup old xactions; old transactions
	Prune2mIval       = 2 * time.Minute  // prune active xactions; age out Brief history; cleanup notifs; remove aged idle SDM recv
	PruneRateLimiters = 6 * time.Hour    // prune stale rate limiters on the front

	//
	// when things are getting _old_
	//
	OldAgeXshort   = time.Minute      // Brief xactions (currently, x-list only - see `xact.Descriptor`)
	OldAgeXstopped = time.Minute      // Brief xactions stopped by user: refuse renew-by-ID (see xreg)
	OldAgeXshortV  = 10 * time.Minute // ditto, at V(4, ModXs)

	OldAgeX        = time.Hour        // non-Brief xactions (see `xact.Descriptor`)
	OldAgeNotif    = 3 * time.Minute  // old notifications
	OldAgeNotifLso = 10 * time.Second // note: seconds
)
