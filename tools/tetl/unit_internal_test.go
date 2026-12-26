// Package tetl provides helpers for ETL.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package tetl

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/NVIDIA/aistore/cmn/cos"
)

type specTransport struct {
	statuses []int
	calls    int
}

func (tr *specTransport) RoundTrip(*http.Request) (*http.Response, error) {
	status := tr.statuses[min(tr.calls, len(tr.statuses)-1)]
	tr.calls++
	return &http.Response{StatusCode: status, Status: http.StatusText(status), Body: io.NopCloser(strings.NewReader("spec"))}, nil
}

func TestGetTransformYamlRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prev := client
		defer func() { client = prev; fetched.Clear() }()
		fetched.Clear()

		tr := &specTransport{statuses: []int{503, 429, 502, 200}}
		client = &http.Client{Transport: tr}
		b, err := GetTransformYaml(Echo)
		if err != nil || string(b) != "spec" || tr.calls != 4 {
			t.Fatalf("spec %q, calls %d, err %v", b, tr.calls, err)
		}
		if b, err = GetTransformYaml(Echo); err != nil || string(b) != "spec" || tr.calls != 4 {
			t.Fatalf("fetched again: spec %q, calls %d, err %v", b, tr.calls, err)
		}

		*tr = specTransport{statuses: []int{503}}
		if _, err := GetTransformYaml(MD5); !errors.Is(err, cos.ErrRetriableSoft) || tr.calls != 4 {
			t.Fatalf("503: calls %d, err %v", tr.calls, err)
		}

		*tr = specTransport{statuses: []int{404}}
		if _, err := GetTransformYaml(MD5); err == nil || tr.calls != 1 {
			t.Fatalf("404: calls %d, err %v", tr.calls, err)
		}
	})
}
