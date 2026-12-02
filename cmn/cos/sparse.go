// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"sync"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
)

const SparseFirst = 10

// Sparse returns true for sparse/progressive event reporting.
// It expects a positive, 1-based event counter: first SparseFirst events,
// then every 100th up to 1000, then powers of two.
func Sparse(cnt int64) bool {
	return cnt <= SparseFirst || (cnt <= 1000 && cnt%100 == 0) || cnt&(cnt-1) == 0
}

// SparseWarn logs repeated warnings at the Sparse schedule
func SparseWarn(verbose bool, cnt int64, args ...any) {
	if verbose || Sparse(cnt) {
		nlog.WarningDepth(1, args...)
	}
}

// time-based sparse log

const sparseVerboseDiv = 10

type (
	SparseLog struct {
		last ratomic.Int64 // mono time of the last log
	}
	StatsLog[T comparable] struct {
		prev T             // last logged snapshot, under mu
		last ratomic.Int64 // mono time of the last logged snapshot
		mu   sync.Mutex
	}
)

func sparseIval(ival time.Duration, verbose bool) time.Duration {
	if verbose {
		return ival / sparseVerboseDiv
	}
	return ival
}

func (sl *SparseLog) Due(now int64, ival time.Duration, verbose bool) bool {
	last := sl.last.Load()
	if last != 0 && time.Duration(now-last) < sparseIval(ival, verbose) {
		return false
	}
	return sl.last.CompareAndSwap(last, now)
}

// return the snapshot when changed and due
func (sl *StatsLog[T]) Due(now int64, ival time.Duration, verbose bool, snap func() T) (vals T, ok bool) {
	ival = sparseIval(ival, verbose)
	last := sl.last.Load()
	if (last != 0 && time.Duration(now-last) < ival) || !sl.mu.TryLock() {
		return vals, false
	}
	defer sl.mu.Unlock()
	if last = sl.last.Load(); last != 0 && time.Duration(now-last) < ival {
		return vals, false
	}
	if vals = snap(); vals == sl.prev {
		return vals, false
	}
	sl.prev = vals
	sl.last.Store(now)
	return vals, true
}

// format as 'tag[name=value ...]'
func StatsLine(tag string, names []string, vals []int64) string {
	debug.Assert(len(names) == len(vals))
	// upper bound: " name=" plus max int64 digits (w/ sign) per counter
	n := len(tag) + 2
	for _, name := range names {
		n += len(name) + 2 + 20
	}
	var sb SB
	sb.Init(n)
	sb.WriteString(tag)
	sb.WriteUint8('[')
	for i, name := range names {
		if i > 0 {
			sb.WriteUint8(' ')
		}
		sb.WriteString(name)
		sb.WriteUint8('=')
		sb.WriteInt64(vals[i])
	}
	sb.WriteUint8(']')
	return sb.String()
}
