// Package mux_test exercises HTTP request dispatch.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package mux_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/NVIDIA/aistore/ais/internal/mux"
	"github.com/NVIDIA/aistore/tools/tassert"
)

func TestHTTPMux(t *testing.T) {
	m := mux.New(nil)
	var got string
	for _, p := range []string{"/", "/v1/etl", "/v1/etl/_object", "/v1/objects", "/s3", "/debug/pprof/"} {
		m.HandleFunc(p, func(http.ResponseWriter, *http.Request) { got = p })
	}
	for _, tc := range []struct{ uri, want string }{
		{"/v1/objects", "/v1/objects"},
		{"/v1/objects/", "/v1/objects"},
		{"/v1/objects/b/a//b", "/v1/objects"},
		{"/v1/objects/b/./o?x=1", "/v1/objects"},
		{"/v1/objects/b/a/../o", "/v1/objects"},
		{"//v1/objects/b/o", "/v1/objects"},
		{"/v1%2Fobjects/b/o", "/v1/objects"},
		{"/v1/objects-more/b", "/"},
		{"/s3/b/a%2F", "/s3"},
		{"/s3/b/a%252F", "/s3"},
		{"/v1/etl/_object", "/v1/etl/_object"},
		{"/v1/etl/_object/b/o", "/v1/etl/_object"},
		{"/v1/etl/_object2", "/v1/etl"},
		{"/debug/pprof", "/"},
		{"/debug/pprof/heap", "/debug/pprof/"},
	} {
		r := httptest.NewRequest(http.MethodPut, tc.uri, http.NoBody)
		before := *r.URL
		got = ""
		m.ServeHTTP(httptest.NewRecorder(), r)
		tassert.Fatalf(t, got == tc.want && *r.URL == before, "%s: got %q (%s), want %q", tc.uri, got, r.URL, tc.want)
	}
}

func TestHTTPMuxMethods(t *testing.T) {
	m := mux.New(nil)
	m.HandleFunc("/v1/daemon", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for _, method := range []string{
		http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodOptions, http.MethodTrace,
	} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest(method, "/v1/daemon", http.NoBody))
		tassert.Fatalf(t, w.Code == http.StatusNoContent, "%s: %d", method, w.Code)
	}
	for _, tc := range []struct {
		method, uri string
		status      int
	}{
		{http.MethodConnect, "/v1/daemon", http.StatusMethodNotAllowed},
		{"OTHER", "/v1/daemon", http.StatusMethodNotAllowed},
		{http.MethodGet, "*", http.StatusBadRequest},
		{http.MethodGet, "/unknown", http.StatusNotFound},
		{http.MethodGet, "/unknown/", http.StatusNotFound},
		{http.MethodGet, "/.well-known/unknown", http.StatusNotFound},
		{http.MethodGet, "/v1//daemon/?a=b", http.StatusMovedPermanently},
	} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest(tc.method, tc.uri, http.NoBody))
		tassert.Fatalf(t, w.Code == tc.status, "%s %s: %d", tc.method, tc.uri, w.Code)
		if tc.uri == "*" {
			tassert.Fatalf(t, w.Header().Get("Connection") == "close", "expected connection close")
		}
		if tc.status == http.StatusMovedPermanently {
			tassert.Fatalf(t, w.Header().Get("Location") == "/v1/daemon/?a=b", "redirect: %v", w.Header())
		}
	}
}

func TestHTTPMuxDuplicate(t *testing.T) {
	m := mux.New(nil)
	f := func(http.ResponseWriter, *http.Request) {}
	m.HandleFunc("/v1/objects", f)
	defer func() {
		tassert.Fatalf(t, recover() != nil, "accepted duplicate subtree")
	}()
	m.HandleFunc("/v1/objects/", f)
}

func TestWrap(t *testing.T) {
	var wraps int
	m := mux.New(func(h http.Handler, pattern string) http.Handler {
		wraps++
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Route", pattern)
			h.ServeHTTP(w, r)
		})
	})
	m.HandleFunc("/objects", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for _, p := range []string{"/objects", "/objects/", "/objects/b/o"} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest(http.MethodGet, p, http.NoBody))
		_, pattern := m.Match(p)
		tassert.Fatalf(t, w.Code == http.StatusNoContent && w.Header().Get("Route") == pattern, "%s: %d %v", p, w.Code, w.Header())
	}
	tassert.Fatalf(t, wraps == 2, "wrapped %d times", wraps)
}
