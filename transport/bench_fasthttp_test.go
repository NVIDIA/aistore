//go:build !nethttp

// Package transport_test benchmarks intra-cluster object streaming.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport_test

import "github.com/valyala/fasthttp"

func (c *benchDrain) Do(req *fasthttp.Request, resp *fasthttp.Response) error {
	defer req.CloseBodyStream()
	resp.SetStatusCode(fasthttp.StatusOK)
	return c.drain(req.BodyStream())
}
