// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"fmt"
	"time"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/xact"
)

// check before treating a 404 as a missing object (err != nil)
// - too late to abort (stopping): record the error
// - see "Bucket-level errors" in xact/README.md
func abortBckErr(r core.Xact, err error) bool {
	if !cmn.IsErrBucketLevel(err) {
		return false
	}
	if !r.Abort(err) {
		r.AddErr(err) // no-op if already aborted
	}
	return true
}

// watch the abort channel independently of the data path
// (normal Finish() closes `abort.ch` as well)
func bcastOnAbort(base *xact.Base, smap *meta.Smap) {
	<-base.ChanAbort()
	base.BcastAbort(smap)
}

func rgetstats(bp core.Backend, vlabs map[string]string, size, started int64) {
	tstats := core.T.StatsUpdater()
	delta := mono.SinceNano(started)
	tstats.IncWith(bp.MetricName(stats.GetCount), vlabs)
	tstats.AddWith(
		cos.NamedVal64{Name: bp.MetricName(stats.GetLatencyTotal), Value: delta, VarLabs: vlabs},
		cos.NamedVal64{Name: bp.MetricName(stats.GetSize), Value: size, VarLabs: vlabs},
	)
}

////////////
// tcrate //
////////////

// TODO:
// - support RateLimitConf.Verbs, here and elsewhere
// - `nat` with no respect to num-workers, ditto

type tcrate struct {
	src     *cos.BurstRateLim
	dst     *cos.BurstRateLim
	abortCh <-chan error
}

func (rate *tcrate) init(src, dst *meta.Bck, nat int, abortCh <-chan error) {
	var err error
	rate.abortCh = abortCh
	rate.src, err = src.NewFrontendRateLim(nat)
	if err == nil {
		if dst != nil && dst.Props != nil { // destination may not exist
			rate.dst, err = dst.NewFrontendRateLim(nat)
			if err != nil {
				rate.src = nil
				rate.dst = nil
			}
		}
	}
}

// return false iff aborted (on max wait proceed without a token)
func (rate *tcrate) acquire() bool {
	if rate.src != nil && !rate.src.RetryAcquire(time.Second, rate.abortCh) {
		return false
	}
	return rate.dst == nil || rate.dst.RetryAcquire(time.Second, rate.abortCh)
}

// [backward compatibility] pre-5.3 peers send 'done' in-band: mixed-version jobs are not supported
func abortInbandDone(r core.Xact, sid string) error {
	err := fmt.Errorf("%s: in-band 'done' from %s (older version?): mixed-version jobs are not supported",
		r.Name(), meta.Tname(sid))
	r.Abort(err)
	return err
}

func abortOpcode(r core.Xact, opcode int) error {
	err := fmt.Errorf("invalid header opcode (%d)", opcode)
	debug.AssertNoErr(err)
	r.Abort(err)
	return err
}
