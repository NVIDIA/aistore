//go:build !nethttp

// Package transport provides long-lived http/tcp connections for intra-cluster communications
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/memsys"

	"github.com/valyala/fasthttp"
)

type Client interface {
	Do(req *fasthttp.Request, resp *fasthttp.Response) error
}

// request body: use larger buffer
// (by default, fasthttp reads the body in 4KB chunks and flushes each one)
type reqBody struct {
	io.Reader
}

// interface guard
var _ fasthttp.BodyWriterTo = reqBody{}

func whichClient() string { return "fasthttp" }

var intraDialer atomic.Pointer[fasthttp.TCPDialer]

// replace both the cache and the resolver: late replies can only populate
// the old cache, and new lookups cannot coalesce with outstanding ones
func FlushDNSCache() { intraDialer.Store(newDialer()) }

func newDialer() *fasthttp.TCPDialer {
	r := net.DefaultResolver
	return &fasthttp.TCPDialer{
		Concurrency: 1000, // same as fasthttp's default dialer
		Resolver:    &net.Resolver{PreferGo: r.PreferGo, StrictErrors: r.StrictErrors, Dial: r.Dial},
	}
}

// override fasthttp default timeout (3s)
// upon failure, assume stale address (fasthttp caches DNS for 1m): flush, unless
// already flushed, and retry once within the original timeout
func dialTimeout(addr string) (net.Conn, error) {
	d := intraDialer.Load()
	start := time.Now()
	conn, err := dial(d, addr, cmn.DfltDialupTimeout)
	if err == nil {
		return conn, nil
	}
	intraDialer.CompareAndSwap(d, newDialer()) // vs. FlushDNSCache()
	if left := cmn.DfltDialupTimeout - time.Since(start); left > 0 {
		return dial(intraDialer.Load(), addr, left)
	}
	return nil, err
}

func dial(d *fasthttp.TCPDialer, addr string, timeout time.Duration) (net.Conn, error) {
	if g.preferIPv6 {
		// dual-stack: try v6 first, fall back to v4
		return d.DialDualStackTimeout(addr, timeout)
	}
	return d.DialTimeout(addr, timeout)
}

// intra-cluster networking: fasthttp client
func NewIntraDataClient() Client {
	config := cmn.GCO.Get()
	httcfg := &config.Net.HTTP

	// (compare with cmn/client.go)
	cl := &fasthttp.Client{
		Dial:            dialTimeout,
		ReadTimeout:     replyTimeout(config),
		ReadBufferSize:  cos.NonZero(httcfg.ReadBufferSize, int(cmn.DefaultReadBufferSize)),   // 4K
		WriteBufferSize: cos.NonZero(httcfg.WriteBufferSize, int(cmn.DefaultWriteBufferSize)), // ditto
	}
	if config.Net.HTTP.UseHTTPS {
		tlsConfig, err := cmn.NewTLS(config.Net.HTTP.ToTLS(), true /*intra-cluster*/) // streams
		if err != nil {
			cos.ExitLog(err)
		}
		cl.TLSConfig = tlsConfig
	}
	return cl
}

func (s *base) doPlain(body io.Reader) (err error) {
	var (
		req  = fasthttp.AcquireRequest()
		resp = fasthttp.AcquireResponse()
	)
	err = s._do(body, req, resp)
	fasthttp.ReleaseRequest(req)
	fasthttp.ReleaseResponse(resp)
	return err
}

func (s *base) doCmpr(body io.Reader) (err error) {
	var (
		req  = fasthttp.AcquireRequest()
		resp = fasthttp.AcquireResponse()
	)
	req.Header.Set(apc.HdrCompress, apc.LZ4Compression)

	err = s._do(body, req, resp)

	fasthttp.ReleaseRequest(req)
	fasthttp.ReleaseResponse(resp)
	s.streamer.resetCompression()
	return err
}

func (s *base) _do(body io.Reader, req *fasthttp.Request, resp *fasthttp.Response) (err error) {
	req.Header.SetMethod(http.MethodPut)
	req.SetRequestURI(s.dstURL)
	req.SetBodyStream(reqBody{body}, -1)

	// header
	req.Header.Set(apc.HdrSessID, strconv.FormatInt(s.sessID, 10))
	req.Header.Set(apc.HdrSenderID, core.T.SID())
	if g.sign != nil {
		auth := g.sign(s.trname, s.sessID)
		auth.stamp(&req.Header)
	}

	// do
	err = s.client.Do(req, resp)
	if err != nil {
		s.yelp(err)
		return err
	}
	if status := resp.StatusCode(); status >= http.StatusBadRequest {
		b := resp.Body()
		err = cmn.CheckResp(&http.Response{
			StatusCode:    status,
			ContentLength: int64(len(b)),
			Body:          io.NopCloser(bytes.NewReader(b)),
		}, http.MethodPut, string(req.URI().Path()))
		s.yelp(err)
		return err
	}

	// drain response & cleanup
	err = resp.BodyWriteTo(io.Discard)
	if err != nil {
		s.yelp(err)
	}
	return nil
}

/////////////
// reqBody //
/////////////

func (reqBody) SupportsBodyWriteTo() bool { return true }

// write each read right away, without waiting to fill the buffer
// (compare w/ fasthttp writeBodyChunked)
func (b reqBody) WriteTo(w io.Writer) (total int64, _ error) {
	buf, slab := g.mm.AllocSize(memsys.DefaultBufSize)
	defer slab.Free(buf)
	for {
		n, err := b.Read(buf)
		if n > 0 {
			if _, errW := w.Write(buf[:n]); errW != nil {
				return total, errW
			}
			total += int64(n)
		}
		switch {
		case err == nil:
		case err != io.EOF:
			return total, err
		case n == 0:
			return total, nil
		default: // (n > 0, EOF): keep reading until (0, EOF)
		}
	}
}
