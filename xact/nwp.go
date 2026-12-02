// Package xact provides core functionality for the AIStore eXtended Actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xact

import (
	"fmt"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/cmn/oom"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/sys"
)

// num-workers parallelism (nwp) ========================================================
//
// Multi-object xactions (tco, tcb, evict, prefetch, and archive) crunch lists, ranges,
// and/or prefixes of multi-object distributed workloads. Distributed processing is done
// by joggers (one per mountpath) and, in addition, by the so-called "nwp workers",
// or simply, workers.
//
// When the user does not explicitly specify NumWorkers,
// we use media-type intelligence (HDD, SSD, NVMe) to determine a reasonable default.
// For references, see: `grep NumWorkers api/`
//
// Default num-workers = numMpaths * media-multiplier, where:
// - NVMe:  8 workers per mountpath
// - SSD:   4 workers per mountpath
// - HDD:   1 worker  per mountpath
//
// TuneNumWorkers() - the main function below - does both:
// - computing the default number of workers,
// - throttling (or clamping) the latter down based on current system load
// =======================================================================================

// shared work channel sizing
const (
	NwpBurstMult = 48   // channel size = burst * num-workers
	NwpBurstMax  = 8192 // upper bound on (shared) workCh size
)

// num-workers specials
const (
	NwpNone = -1 // no workers: iterated LOMs executed by the iterating goroutine
	NwpMin  = 2  // throttled minimum
	NwpDflt = 0  // resolve at runtime via defaultNW()
)

// return the default number of workers based on:
// - number of available mountpaths
// - detected storage media type (NVMe, SSD, HDD)
// - media-type multiplier (see core/get_tunables)
func DefaultNW(numMpaths int) int {
	switch {
	case fs.IsRotational() || fs.IsSlow():
		return numMpaths * core.NwpMultHDD
	case fs.IsNVMe():
		return numMpaths * core.NwpMultNVMe
	default: // SSD
		return numMpaths * core.NwpMultSSD
	}
}

// user-specified num-workers must be -1 (none), 0 (default), or a positive number
func ValidateNumWorkers(numWorkers int) error {
	if numWorkers < NwpNone {
		return fmt.Errorf("invalid num-workers %d: expecting %d (none), %d (default), or a positive number",
			numWorkers, NwpNone, NwpDflt)
	}
	return nil
}

// estimate the requested number of workers given:
// a) user-specified number, if any
// b) current load, and
// c) media type (NVMe, etc.)
//
// used by all list-range type jobs, tcb, and blob-download
// - xname: xaction name (for logging)
// - numWorkers: requested number of workers (see ValidateNumWorkers)
// - numMpaths: number of available mountpaths
func TuneNumWorkers(xname string, numWorkers, numMpaths int) (int, error) {
	const memExtremeMsg = "extreme memory pressure"

	if err := ValidateNumWorkers(numWorkers); err != nil {
		return 0, err
	}

	schLoad := load.Sched()

	// 1. apply system default
	if numWorkers == NwpDflt {
		numWorkers = DefaultNW(numMpaths)
	}

	// 2. scheduler latency
	if schLoad == load.Critical {
		nlog.Warningln(xname, "critical", stats.SchedPrompt, load.SchedP99())
		return NwpNone, nil
	}

	numWorkers = min(sys.MaxParallelism()+4, numWorkers)

	// yellow alert (high)
	if schLoad == load.High {
		nlog.Warningln(xname, "high", stats.SchedPrompt, load.SchedP99())
		numWorkers = min(numWorkers, numMpaths)
	}

	// 3. memory pressure
	memLoad := load.Mem()
	switch memLoad {
	case load.Critical:
		oom.FreeToOS(true)
		if !cmn.Rom.TestingEnv() {
			return 0, &cmn.ErrXactAdmission{Xact: xname, Reason: memExtremeMsg + " - not starting"}
		}
		return NwpNone, nil
	case load.High:
		if schLoad == load.High {
			return NwpNone, nil
		}
		numWorkers = min(NwpMin+1, numWorkers)
	}

	// 4. CPU load
	cpuLoad := load.CPU()
	const tag = "cpu load is"
	switch cpuLoad {
	case load.Critical:
		nlog.Warningln(xname, tag, "critical")
		return NwpNone, nil
	case load.High:
		if schLoad == load.High {
			nlog.Warningln(xname, tag, "high and high", stats.SchedPrompt, load.SchedP99())
			return NwpNone, nil
		}
		numWorkers = min(NwpMin+1, numWorkers)
	}

	return numWorkers, nil
}
