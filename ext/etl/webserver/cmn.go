// Package webserver provides a framework to impelemnt etl transformation webserver in golang.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package webserver

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
)

const GetContentType = cos.ContentBinary // (same default as Python base_etl_server)

func setResponseHeaders(header http.Header, size int64) {
	if size > 0 {
		header.Set(cos.HdrContentLength, strconv.FormatInt(size, 10))
	}
	header.Set(cos.HdrContentType, GetContentType)
}

// Returns an error with message if status code was > 200
func wrapHTTPError(resp *http.Response, err error) (*http.Response, error) {
	if err != nil {
		return resp, err
	}

	if resp.StatusCode > http.StatusNoContent {
		if resp.Body == nil {
			return resp, errors.New(resp.Status)
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return resp, err
		}
		return resp, fmt.Errorf("%s %s", resp.Status, string(b))
	}

	return resp, nil
}

func parsePipelineURL(pipelineURLHdr string) (string, string) {
	pipelineURLHdr = strings.TrimSpace(pipelineURLHdr)
	if pipelineURLHdr == "" {
		return "", ""
	}
	for pipelineURL := range strings.SplitSeq(pipelineURLHdr, apc.ETLPipelineSeparator) {
		pipelineURL = strings.TrimSpace(pipelineURL)
		if pipelineURL == "" {
			return "", ""
		}
	}
	before, after, ok := strings.Cut(pipelineURLHdr, apc.ETLPipelineSeparator)
	if !ok {
		// No comma found, only one URL (already validated)
		return pipelineURLHdr, ""
	}
	// Extract first URL and remaining pipeline
	return before, after
}
