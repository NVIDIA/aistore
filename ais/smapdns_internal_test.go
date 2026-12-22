//go:build !nethttp

// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/transport"

	"github.com/valyala/fasthttp"
)

type fakeDNS struct {
	ip net.IP
}

func TestSmapUpdatedFlushDNS(t *testing.T) {
	const (
		oldAddr = "127.0.0.1:1"
		newAddr = "0.0.0.0:1"
	)
	var (
		h      = &htrun{si: &meta.Snode{}}
		client = transport.NewIntraDataClient()
		dns    = &fakeDNS{ip: net.IPv4(127, 0, 0, 1)}
		saved  = net.DefaultResolver
	)
	defer func() { net.DefaultResolver = saved }()
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: dns.dial}

	transport.FlushDNSCache()
	addr := dialedAddr(t, client)
	tassert.Fatalf(t, addr == oldAddr, "expected to dial %s, got %s", oldAddr, addr)

	dns.ip = net.IPv4zero
	h.smapUpdatedCB(smapWithKey(2, "key1"), smapWithKey(1, "key1"))
	addr = dialedAddr(t, client)
	tassert.Errorf(t, addr == oldAddr, "same target: expected cached %s, got %s", oldAddr, addr)

	h.smapUpdatedCB(smapWithKey(3, "key2"), smapWithKey(2, "key1"))
	addr = dialedAddr(t, client)
	tassert.Errorf(t, addr == newAddr, "restarted target: expected to dial %s, got %s", newAddr, addr)
}

func smapWithKey(version int64, key string) *smapX {
	m := newSmap()
	m.Version = version
	m.Tmap["t1"] = &meta.Snode{DaeID: "t1", DaeType: apc.Target, VerifyingKey: []byte(key)}
	return m
}

func dialedAddr(t *testing.T, client transport.Client) string {
	req, resp := fasthttp.AcquireRequest(), fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.SetRequestURI("http://t1.test:1")
	err := client.Do(req, resp)
	e, ok := errors.AsType[*fasthttp.ErrDialWithUpstream](err)
	tassert.Fatalf(t, ok, "expected dial error, got %v", err)
	return e.Upstream
}

func (d *fakeDNS) dial(context.Context, string, string) (net.Conn, error) {
	client, server := net.Pipe()
	go d.reply(server)
	return client, nil
}

func (d *fakeDNS) reply(conn net.Conn) {
	const hdrLen = 12
	buf := make([]byte, 512)
	n, _ := conn.Read(buf)
	end := hdrLen + bytes.IndexByte(buf[2+hdrLen:n], 0) + 5
	msg := buf[2 : 2+end]
	copy(msg[2:hdrLen], []byte{0x85, 0x80, 0, 1, 0, 1, 0, 0, 0, 0})
	msg = append(msg, 0xc0, hdrLen, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4)
	msg = append(msg, d.ip.To4()...)
	conn.Write(append([]byte{0, byte(len(msg))}, msg...))
	conn.Close()
}
