// Package cos_test: unit tests
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/cmn/cos"
)

// at most once per interval and at shorter interval when verbose
func TestSparseLog(t *testing.T) {
	var (
		sl   cos.SparseLog
		now  = int64(time.Hour)
		ival = time.Minute
	)
	if !sl.Due(now, ival, false) {
		t.Fatal("first call not logged")
	}
	if sl.Due(now+int64(ival)-1, ival, false) {
		t.Fatal("logged before the interval elapsed")
	}
	if sl.Due(now+int64(ival/10), ival, false) {
		t.Fatal("verbose interval when not verbose")
	}
	if !sl.Due(now+int64(ival/10), ival, true) {
		t.Fatal("verbose interval ignored")
	}

	for range 100 {
		now += 2 * int64(ival)
		var (
			wg     sync.WaitGroup
			logged atomic.Int64
			start  = make(chan struct{})
		)
		for range 64 {
			wg.Go(func() {
				<-start
				if sl.Due(now, ival, false) {
					logged.Add(1)
				}
			})
		}
		close(start)
		wg.Wait()
		if logged.Load() != 1 {
			t.Fatalf("concurrent callers logged %d times, expected 1", logged.Load())
		}
	}
}
