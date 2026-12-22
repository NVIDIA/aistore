//go:build nethttp

// Package transport provides long-lived http/tcp connections for intra-cluster communications
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
)

type Client interface {
	Do(req *http.Request) (*http.Response, error)
}

// net/http may still be reading when Do returns
type reqBody struct {
	r    io.Reader
	mu   sync.Mutex
	done atomic.Bool // EOF or Do returned, whichever comes first
}

func whichClient() string { return "net/http" }

func FlushDNSCache() {} // net.Dialer does not cache

// intra-cluster networking: net/http client
func NewIntraDataClient() (client *http.Client) {
	config := cmn.GCO.Get()
	httcfg := &config.Net.HTTP

	// (compare with cmn/client.go)
	cargs := cmn.TransportArgs{
		SndRcvBufSize:   config.Net.L4.BufSize(),
		WriteBufferSize: cos.NonZero(httcfg.WriteBufferSize, int(cmn.DefaultWriteBufferSize)),
		ReadBufferSize:  cos.NonZero(httcfg.ReadBufferSize, int(cmn.DefaultReadBufferSize)),
		IdleConnTimeout: cmn.DfltMaxIdleTimeout,
	}
	if config.Net.HTTP.UseHTTPS {
		client = cmn.NewClientTLS(cargs, config.Net.HTTP.ToTLS(), true /*intra-cluster*/) // streams
	} else {
		client = cmn.NewClient(cargs)
	}
	client.Transport.(*http.Transport).ResponseHeaderTimeout = replyTimeout(config)
	return
}

func (s *base) doPlain(r io.Reader) error {
	body := &reqBody{r: r}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPut, s.dstURL, body)
	if err != nil {
		return err
	}
	return s._do(req, body)
}

func (s *base) doCmpr(r io.Reader) error {
	body := &reqBody{r: r}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPut, s.dstURL, body)
	if err != nil {
		return err
	}
	req.Header.Set(apc.HdrCompress, apc.LZ4Compression)
	err = s._do(req, body)
	s.streamer.resetCompression()
	return err
}

func (s *base) _do(req *http.Request, body *reqBody) error {
	// header
	req.Header.Set(apc.HdrSessID, strconv.FormatInt(s.sessID, 10))
	req.Header.Set(apc.HdrSenderID, core.T.SID())
	if g.sign != nil {
		auth := g.sign(s.trname, s.sessID)
		auth.stamp(&req.Header)
	}

	// do
	resp, err := s.client.Do(req)
	eof := body.finish(s, err)
	if err != nil {
		s.yelp(err)
		return err
	}
	defer resp.Body.Close()
	if err = cmn.CheckResp(resp, req.Method, req.URL.Path); err != nil {
		s.yelp(err)
		return err
	}

	if !eof {
		// e.g., RxAnyStream may return 200 for an already closed endpoint
		return fmt.Errorf("%s: HTTP %d before request EOF: %w", s, resp.StatusCode, io.ErrUnexpectedEOF)
	}

	// drain response
	_, err = io.Copy(io.Discard, resp.Body)
	if err != nil {
		s.yelp(err)
	}
	return nil
}

/////////////
// reqBody //
/////////////

func (b *reqBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done.Load() {
		return 0, io.ErrClosedPipe
	}
	n, err := b.r.Read(p)
	if err == io.EOF {
		b.done.Store(true)
	}
	return n, err
}

// record EOF before Stop can cause it; never recycle an object during Read
func (b *reqBody) finish(s *base, err error) (eof bool) {
	if b.done.Swap(true) {
		return true
	}
	if err == nil || !cos.IsErrNetTimeoutConn(err) {
		s.Stop() // wake a reader waiting on workCh; leave retryable timeouts to sendLoop
	}
	// an in-flight object read must return before completion or lz4 reset
	b.mu.Lock()
	b.r = nil
	b.mu.Unlock()
	return false
}
