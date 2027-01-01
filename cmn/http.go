// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"

	jsoniter "github.com/json-iterator/go"
)

// RFC 3986 defines a set of reserved characters that have special meaning
// within a URI (Uniform Resource Identifier):
// - '%': Indicates percent-encoding (e.g., %20 for space) or a literal percent sign.
// - '?': Query string delimiter.
// - '#': Fragment identifier delimiter.
// - ' ': Space (unsafe, must be %20 encoded).
// - '+': Often used for space in x-www-form-urlencoded, or literal plus.
// - control characters (0x00-0x1F, 0x7F): must be percent-encoded.
// Not checking:
// - '&': See '?' above
// - '=': Ditto
func HasSpecialSymbols(path string) bool {
	for i := range len(path) {
		if specialSymbols[path[i]] {
			return true
		}
	}
	return false
}

// escape object name to place it in the URL path of an outgoing request
// - node => node and node => remote AIS
// - common case: no special symbols, return as is
// - not idempotent: '%' gets escaped as well
func EscapeObjName(objName string) string {
	if !HasSpecialSymbols(objName) {
		return objName
	}
	return url.PathEscape(objName)
}

// PrependProtocol prepends protocol in URL in case it is missing.
// By default it adds `http://` to the URL.
func PrependProtocol(url string, protocol ...string) string {
	if url == "" || strings.Contains(url, "://") {
		return url
	}
	proto := "http"
	if len(protocol) == 1 {
		proto = protocol[0]
	}
	return proto + "://" + url // rfc2396.txt
}

// Ref: https://www.rfc-editor.org/rfc/rfc7233#section-2.1
// (compare w/ htrange.contentRange)
func MakeRangeHdr(start, length int64) string {
	debug.Assert(start != 0 || length != 0)
	return fmt.Sprintf("%s%d-%d", cos.HdrRangeValPrefix, start, start+length-1)
}

// Ref: https://www.rfc-editor.org/rfc/rfc7233#section-4.2
func ParseRangeHdr(contentRange string) (start, length, objectSize int64, err error) {
	var (
		end int64
		n   int
	)
	n, err = fmt.Sscanf(contentRange, "bytes %d-%d/%d", &start, &end, &objectSize)
	if n != 3 {
		err = fmt.Errorf("contentRange (\"%s\") malformed", contentRange)
		return
	}
	length = end + 1 - start
	return
}

// ParseURL splits URL path at "/" and matches resulting items against the specified, if any.
// - splitAfter == true:  strings.Split() the entire path;
// - splitAfter == false: strings.SplitN(len(itemsPresent)+itemsAfter)
// Returns all items that follow the specified `items`.

const maxItems = 1000

func ParseURL(path string, itemsPresent []string, itemsAfter int, splitAfter bool) ([]string, error) {
	// path.Clean(string) reduced to this:
	for path != "" && path[0] == '/' {
		path = path[1:]
	}

	var (
		split []string
		l     = len(itemsPresent)
	)
	if splitAfter {
		split = strings.SplitN(path, "/", maxItems)
	} else {
		split = strings.SplitN(path, "/", l+max(1, itemsAfter))
	}

	apiItems := split[:0] // filtering without allocation
	for _, item := range split {
		if item != "" { // omit empty
			apiItems = append(apiItems, item)
		}
	}
	if len(apiItems) < l {
		return nil, fmt.Errorf("invalid URL '%s': expected %d items, got %d", path, l, len(apiItems))
	}
	for idx, item := range itemsPresent {
		if item != apiItems[idx] {
			return nil, fmt.Errorf("invalid URL '%s': expected '%s', got '%s'", path, item, apiItems[idx])
		}
	}

	apiItems = apiItems[l:]
	if len(apiItems) < itemsAfter {
		return nil, fmt.Errorf("URL '%s' is too short: expected %d items, got %d", path, itemsAfter+l, len(apiItems)+l)
	}
	if len(apiItems) > itemsAfter && !splitAfter {
		return nil, fmt.Errorf("URL '%s' is too long: expected %d items, got %d", path, itemsAfter+l, len(apiItems)+l)
	}
	return apiItems, nil
}

// control request body limits:
// - apply to requests arriving via public network (intra-cluster requests are not limited)
// - compare w/ per-request limits in ais/s3 (s3.ReadBody)
const (
	MaxCtrlBodySize      = cos.MiB
	MaxLargeCtrlBodySize = 64 * cos.MiB // explicit lists: object names, get-batch entries, multipart parts, etc.
	MaxIntraEagerAlloc   = 64 * cos.MiB // not a limit: eager allocation for sizes from intra-cluster peers (see ReadAllIntra)
)

// reject known size over the limit; bound chunked (unknown size) reads
func LimitCtrlBody(w http.ResponseWriter, r *http.Request, maxSize int64) error {
	switch {
	case r.ContentLength > maxSize:
		return &ErrReqBodyTooLarge{size: r.ContentLength, limit: maxSize}
	case r.ContentLength < 0:
		r.Body = http.MaxBytesReader(w, r.Body, maxSize)
	}
	return nil
}

// return non-nil when a limited (see LimitCtrlBody) control body was exceeded
// - http.MaxBytesReader keeps returning its error, including for zero-length reads
// - jsoniter does not preserve reader errors; probe the body instead
func CtrlBodyExceeded(r *http.Request) *ErrReqBodyTooLarge {
	_, err := r.Body.Read(nil)
	return reqBodyErr(err)
}

// limit, drain, and close a control body that is not to be decoded
func DrainCtrlBody(w http.ResponseWriter, r *http.Request, maxSize int64) error {
	if err := LimitCtrlBody(w, r, maxSize); err != nil {
		return err
	}
	err := cos.DrainReader(r.Body)
	cos.Close(r.Body)
	if ebody := reqBodyErr(err); ebody != nil {
		return ebody
	}
	return err
}

// read all; given known size, allocate once
// - eager allocation is bounded by MaxCtrlBodySize: size may come from untrusted Content-Length
// - see also: ReadAllIntra
func ReadAllN(r io.Reader, size int64) ([]byte, error) { return readAllN(r, size, MaxCtrlBodySize) }

// same as ReadAllN, with eager allocation bounded by MaxIntraEagerAlloc
// - only for sizes from intra-cluster peers (e.g., cluster metadata, HeadBatch)
func ReadAllIntra(r io.Reader, size int64) ([]byte, error) {
	return readAllN(r, size, MaxIntraEagerAlloc)
}

func readAllN(r io.Reader, size, maxEager int64) (b []byte, err error) {
	if size == 0 {
		debug.Func(func() {
			n, _ := io.Copy(io.Discard, r)
			debug.Assert(n == 0, "expected zero, got ", n)
		})
		return nil, nil
	}
	buf := &bytes.Buffer{}
	if size > 0 {
		buf.Grow(int(min(size, maxEager)) + bytes.MinRead) // (+ MinRead: detect EOF without regrowing)
	}

	// io.Copy may return EOF (or even wrapped EOF) after copying all remaining bytes
	// if that's the case and ContentLengthUnknown, we treat EOF as ok
	_, err = io.Copy(buf, r)
	if err != nil && size == cos.ContentLengthUnknown && cos.IsOkEOF(err) {
		err = nil
	}

	debug.Func(func() {
		if err == nil && size != cos.ContentLengthUnknown {
			debug.Assert(buf.Len() == int(size), buf.Len(), " vs ", size)
		}
	})
	return buf.Bytes(), err
}

// read the request body and close it
func ReadBytes(r *http.Request) ([]byte, error) { return readBytes(r, MaxCtrlBodySize) }

// (see ReadAllIntra)
func ReadBytesIntra(r *http.Request) ([]byte, error) { return readBytes(r, MaxIntraEagerAlloc) }

func readBytes(r *http.Request, maxEager int64) (b []byte, err error) {
	var e error

	b, e = readAllN(r.Body, r.ContentLength, maxEager)
	if e != nil {
		if ebody := reqBodyErr(e); ebody != nil {
			cos.Close(r.Body)
			return nil, ebody
		}
		err = fmt.Errorf("failed to read %s request, err: %w", r.Method, e)
		if e == io.EOF {
			trailer := r.Trailer.Get("Error")
			if trailer != "" {
				err = fmt.Errorf("failed to read %s request, err: %w, trailer: %s", r.Method, e, trailer)
			}
		}
	}
	cos.Close(r.Body)

	return b, err
}

// decode JSON from the request body and close it
// (compare w/ ais/htrun readJSON())
func ReadJSON(w http.ResponseWriter, r *http.Request, out any) (err error) {
	err = jsoniter.NewDecoder(r.Body).Decode(out)
	cos.Close(r.Body)
	if err == nil {
		return
	}
	if ebody := CtrlBodyExceeded(r); ebody != nil {
		WriteErr(w, r, ebody)
		return ebody
	}
	return WriteErrJSON(w, r, out, err)
}

func WriteErrJSON(w http.ResponseWriter, r *http.Request, out any, err error) error {
	at := cos.Ternary(thisNodeName == "", r.URL.Path, thisNodeName)
	err = fmt.Errorf(FmtErrUnmarshal, at, fmt.Sprintf("[%T]", out), r.Method, err)
	if _, file, line, ok := runtime.Caller(2); ok {
		f := filepath.Base(file)
		err = fmt.Errorf("%v (%s, #%d)", err, f, line)
	}
	WriteErr(w, r, err)
	return err
}

// shallow copy http headers
// inlining but keeping it for now (to maybe add checks if need be)
func CopyHeaders(dst, src http.Header) { maps.Copy(dst, src) }

func ParseReadHeaderTimeout() (_ time.Duration, isSet bool) {
	val := os.Getenv(apc.EnvReadHeaderTimeout)
	if val == "" {
		return 0, false
	}
	timeout, err := time.ParseDuration(val)
	if err != nil {
		nlog.Errorf("invalid env '%s = %s': %v - ignoring, proceeding with default = %v",
			apc.EnvReadHeaderTimeout, val, err, apc.ReadHeaderTimeout)
		return 0, false
	}
	return timeout, true
}

// (compare with callResult.herr())
func CheckResp(resp *http.Response, method, path string) error {
	if resp.StatusCode < http.StatusBadRequest {
		return nil
	}

	var b []byte
	if method == http.MethodHead {
		// Content-Length may describe the corresponding GET, even on error
		if msg := resp.Header.Get(apc.HdrError); msg != "" {
			if herr := Str2HTTPErr(msg); herr != nil {
				debug.Assert(herr.Status == resp.StatusCode, "herr status: ", herr.Status, " vs resp status: ", resp.StatusCode)
				return herr
			}
			// default fallback
			return &ErrHTTP{
				TypeCode: TypeCodeHTTPErr(msg),
				Message:  msg,
				Status:   resp.StatusCode,
				Method:   method,
				URLPath:  path,
			}
		}
	} else {
		b, _ = ReadAllN(resp.Body, resp.ContentLength)
	}

	if len(b) == 0 {
		if resp.StatusCode == http.StatusServiceUnavailable {
			msg := fmt.Sprintf("[%s]: starting up, please try again later...", http.StatusText(http.StatusServiceUnavailable))
			return &ErrHTTP{Message: msg, Status: resp.StatusCode}
		}
		return &ErrHTTP{
			Message: "failed to execute " + method + " request",
			Status:  resp.StatusCode,
			Method:  method,
			URLPath: path,
		}
	}

	herr := &ErrHTTP{}
	if err := jsoniter.Unmarshal(b, herr); err == nil {
		if herr.Status >= http.StatusBadRequest {
			debug.Assert(herr.Status == resp.StatusCode, "herr status: ", herr.Status, " vs resp status: ", resp.StatusCode)
			return herr
		}
		// valid json w/ bad status - use http response
	}
	msg := string(b)
	return &ErrHTTP{
		TypeCode: TypeCodeHTTPErr(msg),
		Message:  msg,
		Status:   resp.StatusCode,
		Method:   method,
		URLPath:  path,
	}
}
