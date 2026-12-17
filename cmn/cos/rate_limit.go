// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sync"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
)

// tunables
const (
	DfltRateMinBtwn = 10 * time.Millisecond

	DfltRateMinIval = time.Second
	DfltRateMaxIval = time.Hour

	DfltRateMaxWait = time.Minute

	DfltRateMaxRetries  = 10
	DfltRateMaxBurstPct = 50
)

// more tunables
const (
	erateLow    = 0.1
	erateMedium = 0.3
	erateHigh   = 0.5

	erateSample = 3
)

// names
const (
	rltag  = "rate-limiter"
	arltag = "adaptive-rate-limiter"
)

// reason
const (
	acquireOK = iota
	acquireNoTokens
	acquireTooSoon
)

type (
	Rater interface {
		LastUsed() int64
	}

	RateLim struct {
		tokens    float64       // current tokens
		maxTokens float64       // max tokens
		tokenIval float64       // duration in nanoseconds as in: maxTokens per tokenIval
		minBtwn   time.Duration // min duration since the previous granted; >= 1ms (above)
		// runtime: "last" timestamps
		tsb struct {
			granted int64
			refill  int64
		}
		mu       sync.Mutex
		lastUsed ratomic.Int64 // housekeeping, independent of token accounting
	}
	// usage: adapt to the rate limit from s3, gcp, et al. ("rate shaper")
	AdaptRateLim struct {
		RateLim
		origTokens int
		retries    int
		// runtime
		stats struct {
			// respectively, (errors, granted, prev. errors, prev. granted) counters
			nerr, n, perr, pn int
		}
		active ratomic.Bool // on-demand: pacing since the first 429/503
	}
	// usage: rate limit user GET, PUT, and DELETE requests
	BurstRateLim struct {
		RateLim
		origTokens int
		burstSize  int // max allowed burst; cannot exceed maxTokens/2
		// runtime
		stats struct {
			burstLeft int // remaining burst capacity for the current interval
			n         int // number of granted requests since last reset
		}
	}
)

/////////////
// RateLim //
/////////////

func NewRateLim(maxTokens int, tokenIval time.Duration) (*RateLim, error) {
	rl := &RateLim{}
	return rl, rl.init(rltag, maxTokens, tokenIval)
}

func (rl *RateLim) init(tag string, maxTokens int, tokenIval time.Duration) error {
	if tokenIval < DfltRateMinIval || tokenIval > DfltRateMaxIval {
		return fmt.Errorf("%s: invalid token interval %v (min=%v, max=%v)", tag, tokenIval, DfltRateMinIval, DfltRateMaxIval)
	}
	if maxTokens <= 0 || maxTokens >= math.MaxInt32 {
		return fmt.Errorf("%s: invalid number of tokens %d per (token) interval", tag, maxTokens)
	}
	{
		rl.maxTokens = float64(maxTokens)
		rl.tokenIval = float64(tokenIval)
		rl.minBtwn = rl.recompute()
		rl.Touch()
	}
	return nil
}

func (rl *RateLim) LastUsed() int64 { return rl.lastUsed.Load() }
func (rl *RateLim) Touch()          { rl.lastUsed.Store(mono.NanoTime()) }

// recompute minBtwn
func (rl *RateLim) recompute() time.Duration {
	return max(time.Duration(rl.tokenIval/rl.maxTokens), DfltRateMinBtwn)
}

func (rl *RateLim) TryAcquire() bool {
	var reason int
	rl.mu.Lock()
	reason = rl.acquire()
	rl.mu.Unlock()
	return reason == acquireOK
}

// is called under lock
func (rl *RateLim) acquire() int {
	now := mono.NanoTime()
	rl.lastUsed.Store(now)
	elapsed := time.Duration(now - rl.tsb.granted)
	if elapsed < rl.minBtwn>>1 {
		return acquireTooSoon
	}

	// replenish
	elapsed = time.Duration(now - rl.tsb.refill)
	if pct := float64(elapsed) / rl.tokenIval; pct > 0 {
		rl.tsb.refill = now
		if pct >= 1 {
			rl.tokens = rl.maxTokens
		} else {
			rl.tokens = min(rl.tokens+rl.maxTokens*pct, rl.maxTokens)
		}
	}

	if rl.tokens < 1 {
		return acquireNoTokens
	}
	rl.tokens--
	rl.tsb.granted = now
	return acquireOK
}

//////////////////
// AdaptRateLim //
//////////////////

func NewAdaptRateLim(maxTokens, retries int, tokenIval time.Duration) (*AdaptRateLim, error) {
	if retries < 0 || retries > DfltRateMaxRetries {
		return nil, fmt.Errorf("%s: invalid number of retries %d", arltag, retries)
	}
	arl := &AdaptRateLim{
		origTokens: maxTokens,
		retries:    retries,
	}
	return arl, arl.RateLim.init(arltag, maxTokens, tokenIval)
}

func (arl *AdaptRateLim) Acquire(ctx context.Context) error {
	var sleep time.Duration
	for i := 0; ; i++ {
		arl.mu.Lock()
		prevGranted := arl.tsb.granted
		reason := arl.RateLim.acquire()
		if reason == acquireOK {
			if i == 0 {
				elapsed := time.Duration(arl.tsb.granted - prevGranted)
				old := max(time.Duration(arl.tokenIval)<<2, DfltRateMaxWait)
				if elapsed > old {
					arl.stats.perr, arl.stats.pn = 0, 0 // reset stale stats
				}
			}
			arl.stats.n++
			if arl.stats.n >= arl.origTokens {
				arl.recompute()
			}
			arl.mu.Unlock()
			return nil
		}
		if i >= arl.retries {
			arl.mu.Unlock()
			return fmt.Errorf("%s: failed to acquire (%d, %v)", arltag, i, sleep)
		}
		sleep = ClampDuration(sleep+sleep>>1, arl.minBtwn, arl.minBtwn<<2)
		arl.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sleep):
		}
		if i > 0 {
			// poor-man's jitter
			runtime.Gosched()
		}
	}
}

// backoff before retrying (429, 503)
func (arl *AdaptRateLim) OnErr(sleep time.Duration) time.Duration {
	arl.mu.Lock()
	arl.stats.nerr++
	minBtwn := arl.minBtwn
	erate := arl._erate()
	arl.mu.Unlock()

	sleep = max(sleep, minBtwn)
	switch {
	case erate > erateHigh:
		sleep <<= 3
	case erate > erateMedium:
		sleep <<= 2
	default:
		sleep <<= 1
	}
	// cap base sleep before jitter at 6s, but never below the token-derived interval
	maxSleep := max(DfltRateMaxWait/DfltRateMaxRetries, minBtwn)
	sleep = min(sleep, maxSleep)
	sleep = max(Jitter(sleep, mono.NanoTime()), minBtwn)
	time.Sleep(sleep)
	return sleep
}

func (arl *AdaptRateLim) _erate() (erate float64) {
	if n := arl.stats.pn + arl.stats.n; n >= erateSample {
		erate = float64(arl.stats.nerr+arl.stats.perr) / float64(n)
	}
	return erate
}

// - recompute maxTokens for the next interval
// - swap/reset counters
func (arl *AdaptRateLim) recompute() {
	var (
		erate = arl._erate()
		delta = max(math.Floor(arl.maxTokens/10), 1)
	)
	switch {
	case arl.stats.nerr == 0 && arl.stats.perr == 0:
		if v := math.Ceil(arl.maxTokens); v > arl.maxTokens {
			arl.maxTokens = v
		} else {
			arl.maxTokens = min(arl.maxTokens+delta, float64(arl.origTokens))
		}
	case erate > erateHigh:
		arl.maxTokens = max(arl.maxTokens-delta*4, 1)
	case erate > erateMedium:
		arl.maxTokens = max(arl.maxTokens-delta*2, 1)
	case erate > erateLow:
		if v := math.Floor(arl.maxTokens); v < arl.maxTokens {
			arl.maxTokens = v
		} else {
			arl.maxTokens = max(arl.maxTokens-delta, 1)
		}
	case arl.stats.nerr > 0 && arl.stats.perr > 0:
		arl.maxTokens = max(arl.maxTokens-delta/2, 1)
	}

	arl.minBtwn = arl.RateLim.recompute()

	// swap/reset counters for the next interval
	arl.stats.perr, arl.stats.nerr = arl.stats.nerr, 0
	arl.stats.pn, arl.stats.n = arl.stats.n, 0
}

func (arl *AdaptRateLim) SleepMore(sleep time.Duration) error {
	var minBtwn time.Duration
	arl.mu.Lock()
	minBtwn = arl.minBtwn
	arl.mu.Unlock()
	debug.Assert(minBtwn > 0)
	if minBtwn <= sleep {
		return fmt.Errorf("failed to replenish after %v: %s", sleep, arl._str())
	}
	time.Sleep(minBtwn - sleep)
	return nil
}

// on max wait proceed without a token (nil error)
func (arl *AdaptRateLim) RetryAcquire(ctx context.Context, sleep time.Duration) error {
	for ; sleep < DfltRateMaxWait; sleep += sleep >> 1 {
		if arl.Acquire(ctx) == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sleep):
		}
	}
	return nil
}

func (arl *AdaptRateLim) _str() string {
	return fmt.Sprintf("%s[tokens=(%d,%f),retries=%d,minBtwn=%v]", arltag,
		arl.origTokens, arl.maxTokens, arl.retries, arl.minBtwn)
}

func (arl *AdaptRateLim) NumRetries() int { return arl.retries }

// on-demand mode: start pacing upon the first 429/503 - one way
// (learned rate recovers via recompute(), and the limiter itself is pruned when idle)
// TODO: consider deactivating once fully recovered and error-free for a while
func (arl *AdaptRateLim) Activate() {
	arl.Touch()
	arl.active.Store(true)
}
func (arl *AdaptRateLim) IsActive() bool { return arl.active.Load() }

//////////////////
// BurstRateLim //
//////////////////

func NewBurstRateLim(tag string, maxTokens, burstSize int, tokenIval time.Duration) (*BurstRateLim, error) {
	if burstSize <= 0 || burstSize > maxTokens*DfltRateMaxBurstPct/100 {
		return nil, fmt.Errorf("%s: invalid burst size %d (expecting positive integer <= (%d%% of maxTokens %d)",
			tag, burstSize, DfltRateMaxBurstPct, maxTokens)
	}
	brl := &BurstRateLim{
		origTokens: maxTokens,
		burstSize:  burstSize,
	}
	brl.stats.burstLeft = burstSize
	return brl, brl.RateLim.init(tag+" (bursty rate)", maxTokens, tokenIval)
}

func (brl *BurstRateLim) TryAcquire() bool {
	brl.mu.Lock()
	defer brl.mu.Unlock()

	switch brl.RateLim.acquire() {
	case acquireOK:
	case acquireNoTokens:
		return false
	case acquireTooSoon:
		if brl.stats.burstLeft <= 0 {
			return false
		}
		// adjust for burstiness and try again
		brl.recompute(1 - float64(brl.stats.burstLeft)/brl.maxTokens)
		if brl.RateLim.acquire() != acquireOK {
			return false
		}
		brl.stats.burstLeft--
	}

	brl.stats.n++
	if brl.stats.n >= brl.origTokens {
		debug.Assert(brl.stats.n >= int(brl.maxTokens)) // same
		brl.stats.burstLeft = brl.burstSize
		brl.stats.n = 0
	}
	return true
}

func (brl *BurstRateLim) recompute(factor float64) {
	brl.minBtwn = time.Duration(float64(brl.minBtwn) * factor)
}

// with exponential backoff (false if aborted while waiting, no token on max wait)
func (brl *BurstRateLim) RetryAcquire(sleep time.Duration, abortCh <-chan error) bool {
	var timer *time.Timer
	for ; sleep < DfltRateMaxWait; sleep += sleep >> 1 {
		if brl.TryAcquire() {
			return true
		}
		if timer == nil {
			timer = time.NewTimer(sleep)
			defer timer.Stop()
		} else {
			timer.Reset(sleep)
		}
		select {
		case <-abortCh:
			return false
		case <-timer.C:
		}
	}
	return true
}
