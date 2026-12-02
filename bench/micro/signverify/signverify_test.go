// Package signverify_test benchmarks sign/verify state access.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package signverify_test

import (
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"unsafe"

	"golang.org/x/sys/cpu"
)

// mirror the state layouts in ais/signverify.go with and without nonce padding
type (
	svSnapshot struct {
		on   bool
		last int64
	}
	svStateUnpadded struct {
		cur   atomic.Pointer[svSnapshot]
		nonce atomic.Uint64
	}
	svStatePadded struct {
		cur   atomic.Pointer[svSnapshot]
		_     cpu.CacheLinePad
		nonce atomic.Uint64
		_     cpu.CacheLinePad
	}
	svBenchSample struct {
		cpus   int
		layout string
		nsRead float64
	}
)

const (
	// avoid Go's benchmark iteration limit
	svBenchReadBatch = 64

	// use the smallest cache line supported by x/sys/cpu;
	// cpu.CacheLinePad can exceed the hardware line size
	svBenchBlockSize = 32
)

// go test ./bench/micro/signverify -run '^$' -bench . -benchmem -count=6 -cpu=1,2,4,8
//
// compare shared and separate cache lines for state reads and nonce increments.
// ReadWithNonce uses one writer and max(1, GOMAXPROCS-1) readers;
// at -cpu=1, the goroutines interleave.
// ns/op is per read batch or nonce increment; ns/read is wall time / total reads.
// nonce/s is approximate writer throughput.
func BenchmarkSignVerifyState(b *testing.B) {
	if unsafe.Sizeof(cpu.CacheLinePad{}) == 0 {
		b.Skip("cache-line padding unavailable on this architecture")
	}
	// overwrite calibration results; each repetition has its own *testing.B
	samples := make(map[*testing.B]svBenchSample)
	for _, workload := range []string{"ReadOnly", "NonceOnly", "ReadWithNonce"} {
		b.Run(workload, func(b *testing.B) {
			for _, layout := range []string{"unpadded", "padded"} {
				b.Run(layout, func(b *testing.B) {
					cur, nonce := newSVBenchState(b, layout == "padded")
					b.ReportAllocs()
					if workload == "NonceOnly" {
						for b.Loop() {
							nonce.Add(1)
						}
						return
					}
					nsRead := benchmarkSVReads(b, cur, nonce, workload == "ReadWithNonce")
					if workload == "ReadWithNonce" {
						samples[b] = svBenchSample{runtime.GOMAXPROCS(0), layout, nsRead}
					}
				})
			}
		})
	}
	if !b.Failed() {
		printSVBenchTable(samples)
	}
}

func newSVBenchState(b *testing.B, padded bool) (*atomic.Pointer[svSnapshot], *atomic.Uint64) {
	fixture := new(struct {
		_        cpu.CacheLinePad
		unpadded [2]svStateUnpadded
		padded   svStatePadded
	})
	cur, nonce := &fixture.padded.cur, &fixture.padded.nonce
	if !padded {
		s := &fixture.unpadded[0]
		if svBenchBlock(&s.cur) != svBenchBlock(&s.nonce) {
			s = &fixture.unpadded[1]
		}
		cur, nonce = &s.cur, &s.nonce
	}
	if shared := svBenchBlock(cur) == svBenchBlock(nonce); shared == padded {
		b.Fatalf("unexpected cache-line placement: padded=%t shared=%t", padded, shared)
	}
	cur.Store(&svSnapshot{on: true, last: 1})
	return cur, nonce
}

func svBenchBlock[T any](p *T) uintptr {
	return uintptr(unsafe.Pointer(p)) / svBenchBlockSize
}

func benchmarkSVReads(b *testing.B, cur *atomic.Pointer[svSnapshot], nonce *atomic.Uint64, withNonce bool) float64 {
	var (
		readers = max(1, runtime.GOMAXPROCS(0)-1)
		start   = make(chan struct{})
		done    = make(chan struct{})
		stop    atomic.Bool // keep stop polling separate from cur and nonce
		results = make(chan int64, readers)
	)
	readStart := start
	if withNonce {
		readStart = make(chan struct{})
		go func() {
			<-start
			nonce.Add(1)
			// ensure short runs include a nonce increment
			close(readStart)
			for !stop.Load() {
				// amortize the stop check
				for range 256 {
					nonce.Add(1)
				}
			}
			close(done)
		}()
	}
	for i := range readers {
		go func() {
			<-readStart
			var sum int64
			for batch := i; batch < b.N; batch += readers {
				for range svBenchReadBatch {
					state := cur.Load()
					if state.on {
						sum += state.last
					}
				}
			}
			// publish once to avoid contention between readers
			results <- sum
		}()
	}

	b.ResetTimer()
	close(start)
	var sum int64
	for range readers {
		sum += <-results
	}
	stop.Store(true)
	b.StopTimer()
	if withNonce {
		<-done
		b.ReportMetric(float64(nonce.Load())/b.Elapsed().Seconds(), "nonce/s")
	}
	reads := int64(b.N) * svBenchReadBatch
	if sum != reads {
		b.Fatalf("state read sum = %d, expected %d", sum, reads)
	}
	nsRead := float64(b.Elapsed().Nanoseconds()) / float64(reads)
	b.ReportMetric(nsRead, "ns/read")
	return nsRead
}

func printSVBenchTable(samples map[*testing.B]svBenchSample) {
	groups := make(map[int]map[string][]float64)
	for _, sample := range samples {
		if groups[sample.cpus] == nil {
			groups[sample.cpus] = make(map[string][]float64)
		}
		group := groups[sample.cpus]
		group[sample.layout] = append(group[sample.layout], sample.nsRead)
	}
	if len(groups) == 0 {
		return
	}
	fmt.Println("\nMedian results:")
	fmt.Println("| CPUs | Readers | Runs (unpadded/padded) | Unpadded ns/read | Padded ns/read | Ratio |")
	fmt.Println("| ---: | ------: | --------------------: | ---------------: | -------------: | ----: |")
	for _, cpus := range slices.Sorted(maps.Keys(groups)) {
		old, padded := groups[cpus]["unpadded"], groups[cpus]["padded"]
		if len(old) == 0 || len(padded) == 0 {
			continue
		}
		unpaddedNS, paddedNS := svBenchMedian(old), svBenchMedian(padded)
		fmt.Printf("| %d | %d | %d/%d | %.3f | %.3f | %.2f× |\n",
			cpus, max(1, cpus-1), len(old), len(padded), unpaddedNS, paddedNS, unpaddedNS/paddedNS)
	}
}

func svBenchMedian(values []float64) float64 {
	slices.Sort(values)
	n := len(values)
	return (values[(n-1)/2] + values[n/2]) / 2
}
