// Package mux dispatches HTTP requests to fixed paths and subtrees.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package mux

import (
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/NVIDIA/aistore/cmn"
)

type (
	// register before listening, then read-only (dynamic stream endpoints live in transport)
	Mux struct {
		exact    map[string]http.Handler
		prefixes []route // longest first
		maxLen   int
		wrap     func(http.Handler, string) http.Handler
	}
	route struct {
		h       http.Handler
		pattern string
	}
)

// wrap each handler once at registration, if requested
func New(wrap func(http.Handler, string) http.Handler) *Mux {
	return &Mux{exact: make(map[string]http.Handler), wrap: wrap}
}

// register both the path and its subtree unless the pattern already ends in a slash
func (m *Mux) HandleFunc(pattern string, f http.HandlerFunc) {
	if pattern == "" || pattern[0] != '/' || f == nil {
		panic("invalid HTTP route: " + pattern)
	}
	m.add(pattern, f)
	if !strings.HasSuffix(pattern, "/") {
		m.add(pattern+"/", f)
	}
}

func (m *Mux) add(pattern string, h http.Handler) {
	if _, ok := m.exact[pattern]; ok {
		panic("duplicate HTTP route: " + pattern)
	}
	if m.wrap != nil {
		h = m.wrap(h, pattern)
	}
	m.exact[pattern] = h
	m.maxLen = max(m.maxLen, len(pattern))
	if strings.HasSuffix(pattern, "/") {
		i := 0
		for i < len(m.prefixes) && len(m.prefixes[i].pattern) >= len(pattern) {
			i++
		}
		m.prefixes = slices.Insert(m.prefixes, i, route{h, pattern})
	}
}

// return the handler and registered pattern, or nil and an empty string on a miss
func (m *Mux) Match(p string) (http.Handler, string) {
	// tolerate a second leading slash for lookup only
	if len(p) > 5 && strings.HasPrefix(p, "//") {
		p = p[1:]
	}
	// avoid hashing entire object names
	if len(p) <= m.maxLen {
		if h := m.exact[p]; h != nil {
			return h, p
		}
	}
	// rule out prefixes that don't end at a slash before comparing strings
	for _, r := range m.prefixes {
		n := len(r.pattern)
		if len(p) >= n && p[n-1] == '/' && p[:n] == r.pattern {
			return r.h, r.pattern
		}
	}
	return nil, ""
}

func (m *Mux) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodOptions, http.MethodTrace:
	default:
		cmn.WriteErr405(w, r)
		return
	}
	if r.RequestURI == "*" {
		if r.ProtoAtLeast(1, 1) {
			w.Header().Set("Connection", "close")
		}
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if h, _ := m.Match(r.URL.Path); h != nil {
		h.ServeHTTP(w, r)
		return
	}
	miss(w, r)
}

// preserve redirects on a miss (proxy control has no catch-all)
func miss(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	if strings.Contains(p, "//") || strings.Contains(p, "/.") {
		clean := path.Clean(p)
		if clean != "/" && strings.HasSuffix(p, "/") {
			clean += "/"
		}
		p = clean
	}
	if p != r.URL.Path {
		u := url.URL{Path: p, RawQuery: r.URL.RawQuery}
		http.Redirect(w, r, u.String(), http.StatusMovedPermanently)
		return
	}
	http.NotFound(w, r)
}
