// Package transport_test benchmarks intra-cluster object streaming.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/transport"

	"golang.org/x/sys/unix"
)

// shared by all objects: the stream reads them one at a time
type benchPayload struct {
	buf []byte
	off int
}

func (p *benchPayload) Read(b []byte) (int, error) {
	n := copy(b, p.buf[p.off:])
	if p.off += n; p.off == len(p.buf) {
		p.off = 0
	}
	return n, nil
}

func (*benchPayload) Close() error { return nil }

func benchCPU(b *testing.B) int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_PROCESS_CPUTIME_ID, &ts); err != nil {
		b.Fatal(err)
	}
	return ts.Nano()
}

// one long-lived stream over loopback; include FIN and all completions
func BenchmarkStreamPool(b *testing.B) {
	const name = "bench-pool"
	var received atomic.Int64
	err := transport.Handle(name, func(_ *transport.ObjHdr, r io.Reader, err error) error {
		if err != nil {
			return err
		}
		transport.DrainAndFreeReader(r)
		received.Add(1)
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	defer transport.Unhandle(name)
	ts := httptest.NewServer(http.HandlerFunc(transport.RxAnyStream))
	defer ts.Close()
	benchStream(b, ts.URL+transport.ObjURLPath(name), &received)
}

// exercise send, read and completion without the socket or receiver
func BenchmarkStreamSender(b *testing.B) {
	benchStream(b, "http://localhost/bench", nil)
}

func benchStream(b *testing.B, url string, received *atomic.Int64) {
	for _, size := range []int{0, 1024, 32 << 10, 1 << 20} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			const batch = 128
			var client transport.Client
			if received != nil {
				received.Store(0)
				client = transport.NewIntraDataClient()
			} else {
				client = &benchDrain{}
			}
			var src io.ReadCloser
			if size > 0 {
				src = &benchPayload{buf: make([]byte, size)}
			}
			// cap outstanding sends at two batches to avoid the queue-full sleep
			ready := make(chan struct{}, 2)
			completed := 0
			cb := func(_ *transport.ObjHdr, _ io.ReadCloser, _ any, err error) {
				if err != nil {
					b.Error(err)
				}
				completed++
				if completed%batch == 0 {
					ready <- struct{}{}
				}
			}
			extra := &transport.Extra{Config: cmn.GCO.Get(), Burst: 4 * batch}
			s := transport.NewObjStream(client, url, "dst", extra)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			start := benchCPU(b)
			for i := range b.N {
				if i >= 2*batch && i%batch == 0 {
					<-ready
				}
				obj := transport.AllocSend()
				obj.Hdr.ObjName = "bench"
				obj.Hdr.ObjAttrs.Size = int64(size)
				obj.Reader = src
				obj.SentCB = cb
				if err := s.Send(obj); err != nil {
					b.Fatal(err)
				}
			}
			if err := s.Fin(); err != nil {
				b.Fatal(err)
			}
			cpu := benchCPU(b) - start
			b.StopTimer()
			if completed != b.N {
				b.Fatalf("sent %d, completed %d", b.N, completed)
			}
			if received != nil && received.Load() != int64(b.N) {
				b.Fatalf("sent %d, received %d", b.N, received.Load())
			}
			b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "objects/s")
		})
	}
}

// read the request with the same buffer size in both builds
type benchDrain struct{ buf [32 << 10]byte }

func (c *benchDrain) drain(r io.Reader) error {
	for {
		_, err := r.Read(c.buf[:])
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
