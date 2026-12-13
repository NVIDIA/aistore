// Package s3 provides Amazon S3 compatibility layer.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3 //nolint:testpackage // internal unit tests

import (
	"net/http"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/cmn/cos"
)

func TestMatchETag(t *testing.T) {
	const etag = "abc"
	tests := []struct {
		list       string
		weak, want bool
	}{
		{`"abc"`, false, true},
		{`abc`, false, true},
		{`"xyz", "abc"`, false, true},
		{`"xyz","abc"`, false, true},
		{`W/"abc"`, false, false},
		{`W/"abc"`, true, true},
		{`*`, false, true},
		{`"xyz"`, false, false},
		{`"other,abc"`, false, false}, // comma inside a quoted tag
		{`"other,abc"`, true, false},
		{`"a,b", "abc"`, false, true},
		{`""`, false, false},
		{`,,`, false, false},
	}
	for _, test := range tests {
		if got := matchETag(test.list, etag, test.weak); got != test.want {
			t.Errorf("matchETag(%q, %q, weak=%t) = %t, want %t", test.list, etag, test.weak, got, test.want)
		}
	}
	if !matchETag(`"x,y"`, "x,y", false) {
		t.Error(`matchETag("x,y") must match the ETag x,y`)
	}
}

func TestEvalReadCondsRepeatedFields(t *testing.T) {
	v := Validators{ETag: "abc", LastModified: "Mon, 02 Jan 2006 15:04:05 GMT"}
	v.mtime, _ = http.ParseTime(v.LastModified)

	tests := []struct {
		name   string
		header string
		values []string
		want   int
	}{
		{"if-match: mismatch, then match", cos.HdrIfMatch, []string{`"xyz"`, `"abc"`}, 0},
		{"if-match: all mismatch", cos.HdrIfMatch, []string{`"xyz"`, `"zzz"`}, http.StatusPreconditionFailed},
		{"if-match: empty, then match", cos.HdrIfMatch, []string{``, `"abc"`}, 0},
		{"if-none-match: mismatch, then match", cos.HdrIfNoneMatch, []string{`"xyz"`, `"abc"`}, http.StatusNotModified},
		{"if-none-match: all mismatch", cos.HdrIfNoneMatch, []string{`"xyz"`, `"zzz"`}, 0},
	}
	for _, test := range tests {
		rhdr := http.Header{}
		for _, val := range test.values {
			rhdr.Add(test.header, val)
		}
		if !HasReadConds(rhdr) {
			t.Errorf("%s: HasReadConds = false", test.name)
		}
		if got := EvalReadConds(rhdr, v); got != test.want {
			t.Errorf("%s: EvalReadConds = %d, want %d", test.name, got, test.want)
		}
	}
}

func TestEvalReadCondsDates(t *testing.T) {
	mtime := time.Date(2026, 1, 2, 15, 4, 5, 0, time.UTC)
	v := Validators{ETag: "abc", LastModified: mtime.Format(http.TimeFormat), mtime: mtime.Add(500 * time.Millisecond)}
	at := mtime.Format(http.TimeFormat)
	before := mtime.Add(-time.Hour).Format(http.TimeFormat)

	tests := []struct {
		name, header, value string
		want                int
	}{
		{"if-modified-since: same second", cos.HdrIfModifiedSince, at, http.StatusNotModified},
		{"if-modified-since: earlier", cos.HdrIfModifiedSince, before, 0},
		{"if-unmodified-since: same second", cos.HdrIfUnmodifiedSince, at, 0},
		{"if-unmodified-since: earlier", cos.HdrIfUnmodifiedSince, before, http.StatusPreconditionFailed},
		{"if-modified-since: invalid date", cos.HdrIfModifiedSince, "yesterday", 0},
	}
	// remote buckets: Last-Modified only (parsed when needed)
	vlm := Validators{ETag: "abc", LastModified: v.LastModified}
	for _, test := range tests {
		rhdr := http.Header{}
		rhdr.Set(test.header, test.value)
		if got := EvalReadConds(rhdr, v); got != test.want {
			t.Errorf("%s: EvalReadConds = %d, want %d", test.name, got, test.want)
		}
		if got := EvalReadConds(rhdr, vlm); got != test.want {
			t.Errorf("%s (Last-Modified only): EvalReadConds = %d, want %d", test.name, got, test.want)
		}
	}
}
