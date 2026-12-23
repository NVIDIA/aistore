//go:build nethttp

// Package transport_test benchmarks intra-cluster object streaming.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package transport_test

import "net/http"

func (c *benchDrain) Do(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	if err := c.drain(req.Body); err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
}
