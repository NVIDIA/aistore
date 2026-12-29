//go:build !nethttp

// Package transport provides long-lived http/tcp connections for intra-cluster communications
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport

import (
	"bytes"
	"context"
	"net"
	"testing"

	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/tools/tassert"
)

// DNS server: count lookups; reply with the address returned by the callback
type fakeDNS struct {
	ip  func(lookup int64) net.IP
	cnt atomic.Int64
}

func TestDialDNSCache(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	tassert.CheckFatal(t, err)
	_, port, err := net.SplitHostPort(ln.Addr().String())
	tassert.CheckFatal(t, err)

	saved := net.DefaultResolver
	t.Cleanup(func() {
		ln.Close()
		net.DefaultResolver = saved
		FlushDNSCache()
	})
	var (
		good = net.IPv4(127, 0, 0, 1)
		bad  = net.IPv4bcast // fail to connect right away
		dial = func(t *testing.T, dns *fakeDNS, ok bool, lookups int64) {
			t.Helper()
			conn, err := dialTimeout("t1.test:" + port)
			if conn != nil {
				conn.Close()
			}
			tassert.Fatalf(t, (err == nil) == ok, "expected success=%t, got %v", ok, err)
			tassert.Fatalf(t, dns.cnt.Load() == lookups, "expected %d lookups, got %d", lookups, dns.cnt.Load())
		}
		start = func(ip func(int64) net.IP) *fakeDNS {
			dns := &fakeDNS{ip: ip}
			net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: dns.dial}
			FlushDNSCache()
			return dns
		}
	)
	t.Run("flush", func(t *testing.T) {
		dns := start(func(int64) net.IP { return good })
		dial(t, dns, true, 1)
		dial(t, dns, true, 1) // cached
		FlushDNSCache()
		dial(t, dns, true, 2)
	})
	t.Run("redial", func(t *testing.T) {
		dns := start(func(n int64) net.IP {
			if n == 1 {
				return bad
			}
			return good
		})
		dial(t, dns, true, 2)
		dial(t, dns, true, 2) // cached
	})
	t.Run("dns-lag", func(t *testing.T) {
		dns := start(func(n int64) net.IP {
			if n <= 2 {
				return bad
			}
			return good
		})
		dial(t, dns, false, 2) // stale, including redial
		dial(t, dns, true, 3)  // not stuck with the stale address
	})
	t.Run("flush-during-lookup", func(t *testing.T) {
		dns := start(func(n int64) net.IP {
			if n == 1 {
				FlushDNSCache()
			}
			return good
		})
		dial(t, dns, true, 1)
		dial(t, dns, true, 2) // late reply is not cached
	})
}

func (d *fakeDNS) dial(context.Context, string, string) (net.Conn, error) {
	client, server := net.Pipe()
	go d.reply(server)
	return client, nil
}

// DNS over TCP: 2-byte length, 12-byte header, question (name, type, class)
func (d *fakeDNS) reply(conn net.Conn) {
	const (
		hdrLen = 12
		typeA  = 1
	)
	defer conn.Close()
	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	if err != nil || n < 2+hdrLen {
		return
	}
	end := hdrLen + bytes.IndexByte(buf[2+hdrLen:n], 0) + 5
	msg := buf[2 : 2+end : 2+end]
	isA := msg[end-3] == typeA
	copy(msg[2:hdrLen], []byte{0x85, 0x80, 0, 1, 0, 0, 0, 0, 0, 0}) // no answers
	if isA {
		ip := d.ip(d.cnt.Add(1))
		msg[7] = 1 // one answer
		msg = append(msg, 0xc0, hdrLen, 0, typeA, 0, 1, 0, 0, 0, 0, 0, 4)
		msg = append(msg, ip.To4()...)
	}
	conn.Write(append([]byte{0, byte(len(msg))}, msg...))
}
