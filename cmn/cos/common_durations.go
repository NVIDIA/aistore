// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"time"

	"github.com/NVIDIA/aistore/cmn/debug"
)

// Common sleep intervals for polling loops and retry-style backoffs.
// Not intended for high-frequency spinning or network-level timeouts.
// TODO: may need to amend for deployments with cplane_iteration below 100ms
// See also: hk/common_durations
const (
	PollSleepShort  = 100 * time.Millisecond
	PollSleepMedium = 250 * time.Millisecond
	PollSleepLong   = 500 * time.Millisecond
)

// scheduler latency (cmn/load): bounds of the Critical threshold
const (
	SchedLatencyCritMin = 50 * time.Millisecond
	SchedLatencyCritMax = 500 * time.Millisecond
)

// primary: max retry interval to publish node software versions (ais/soft_ver)
const SoftVerRetryMax = time.Hour

// sparse logging intervals
const (
	StatsLogMin = time.Minute      // internal stats
	JobLogMin   = 30 * time.Second // running job (progress and warnings)
	JobLogMax   = time.Minute
)

// wait duration => probing frequency
func ProbingFrequency(dur time.Duration) time.Duration {
	sleep := min(dur>>3, time.Second)
	sleep = max(dur>>6, sleep)
	return max(sleep, PollSleepShort)
}

// add +/-3% pseudo-random jitter to the interval
func Jitter(duration time.Duration, now int64) time.Duration {
	step := int64(duration >> 7)
	offset := (now & 0x7) - 4
	return duration + time.Duration(offset*step)
}

// constrain duration `d` to the closed interval [mind, maxd]
// (see also: ClampInt)
func ClampDuration(d, mind, maxd time.Duration) time.Duration {
	debug.Assert(mind <= maxd, mind, " vs ", maxd)
	if d < mind {
		return mind
	}
	return min(d, maxd)
}
