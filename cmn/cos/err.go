// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	ratomic "sync/atomic"
	"syscall"

	"github.com/NVIDIA/aistore/cmn/debug"
)

type (
	ErrNotFound struct {
		where fmt.Stringer
		what  string
	}
	ErrAlreadyExists struct {
		where fmt.Stringer
		what  string
	}
	ErrSignal struct {
		signal syscall.Signal
	}
	Errs struct {
		errs []error
		cnt  int64
		cap  int
		mu   sync.Mutex
	}
)

type (
	errInvalidPath struct {
		what string
		path string
		emsg string
	}
)

type (
	ErrRangeNotSatisfiable struct {
		err    error    // original (backend reported) error
		ranges []string // RFC 7233
		size   int64    // [0, size)
	}
	ErrPreconditionFailed struct {
		err error // original (backend reported) error
	}
)

var ErrRetriableSoft = errors.New("retriable soft error")
var errBufferUnderrun = errors.New("buffer underrun")

// ErrNotFound and IsNotExist ==========================================================

// * ErrNotFound is AIStore generic "missing entity" error.
// * IsNotExist(err) is a broad predicate that _additionally_ includes OS-level absence (os.IsNotExist).
//
// Usage:
// - Use ErrNotFound when the *category* is "not present" but the missing thing is not one of the
//   strongly-typed AIS errors (bucket/object/etc.), or when the caller wants a uniform "missing"
//   signal across subsystems (xactions, ETL metadata, internal registries).
// - ErrNotFound is intentionally generic: its message is expected to read naturally as
//   "<prefix or parent or context>: <what> does not exist".
//
// When NOT to use ErrNotFound:
// - Do not use it when a typed AIS error exists. Those errors have stable tcode/status
//   mapping, client expectations, and specialized context, e.g.:
//   * cmn.ErrBckNotFound / cmn.ErrRemoteBckNotFound
// - Do not double-wrap an existing typed "not found" into another ErrNotFound.

// note: where == nil is fine
func NewErrNotFound(where fmt.Stringer, what string) *ErrNotFound {
	return &ErrNotFound{where: where, what: what}
}

func NewErrNotFoundFmt(where fmt.Stringer, format string, a ...any) *ErrNotFound {
	return &ErrNotFound{where: where, what: fmt.Sprintf(format, a...)}
}

func (e *ErrNotFound) Error() string {
	s := e.what
	if !strings.Contains(s, "does not exist") && !strings.Contains(s, "not found") {
		s += " does not exist"
	}
	if e.where == nil {
		return s
	}
	return e.where.String() + ": " + s
}

func (*ErrNotFound) Is(target error) bool {
	return target == fs.ErrNotExist || target == os.ErrNotExist
}

// non-existence checker that must be consistently used to indicate
// (not-found / not-exists) errors of any kind
// includes:
// - 404 when/if provided
// - cos.ErrNotFound
// - fs.ErrNotExist (covers *os.PathError)
// - bare syscall.ENOENT (explicitly checked)
func IsNotExist(err error, ecode ...int) bool {
	if len(ecode) > 0 && ecode[0] == http.StatusNotFound {
		return true
	}
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOENT)
}

// client-side non-existence helper
func ClientNotExist(err error, what string) error {
	if err == nil {
		return nil
	}
	// PathError already contains the path; don’t repeat it
	if _, ok := errors.AsType[*fs.PathError](err); ok && (os.IsNotExist(err) || errors.Is(err, syscall.ENOENT)) {
		return NewErrNotFound(nil, what)
	}
	return err
}

// ErrRetriableSoft

func NewRetriableSoftFromStatus(status int) error {
	return fmt.Errorf("%d %s: %w", status, http.StatusText(status), ErrRetriableSoft)
}

// throttling or temporarily unavailable: worth retrying
func IsTransientStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

// ErrAlreadyExists

func NewErrAlreadyExists(where fmt.Stringer, what string) *ErrAlreadyExists {
	return &ErrAlreadyExists{where: where, what: what}
}

func (e *ErrAlreadyExists) Error() string {
	s := e.what + " already exists"
	if e.where == nil {
		return s
	}
	return e.where.String() + ": " + s
}

// Errs is a thread-safe collection of errors

const defaultMaxErrs = 8

func NewErrs(maxErrs ...int) Errs {
	capacity := defaultMaxErrs
	if len(maxErrs) > 0 && maxErrs[0] > 0 {
		capacity = maxErrs[0]
	}
	debug.Assert(capacity > 0)
	return Errs{
		errs: make([]error, 0, capacity),
		cap:  capacity,
	}
}

func (e *Errs) Add(err error) {
	debug.Assert(err != nil)
	debug.Assert(e.cap > 0, "use cos.NewErrs")
	e.mu.Lock()
	// first, check for duplication
	for _, added := range e.errs {
		if added.Error() == err.Error() {
			e.mu.Unlock()
			return
		}
	}
	if len(e.errs) < e.cap {
		e.errs = append(e.errs, err)
		ratomic.StoreInt64(&e.cnt, int64(len(e.errs)))
	}
	e.mu.Unlock()
}

func (e *Errs) Cnt() int { return int(ratomic.LoadInt64(&e.cnt)) }

func (e *Errs) JoinErr() (cnt int, err error) {
	if cnt = e.Cnt(); cnt > 0 {
		e.mu.Lock()
		err = errors.Join(e.errs...) // up to maxErrs
		e.mu.Unlock()
	}
	return
}

// Errs is an error
func (e *Errs) Error() string {
	var (
		err error
		cnt = e.Cnt()
	)
	if cnt == 0 {
		return ""
	}
	e.mu.Lock()
	debug.Assert(len(e.errs) > 0)
	err = e.errs[0]
	e.mu.Unlock()
	if cnt > 1 {
		err = fmt.Errorf("%v (and %d more error%s)", err, cnt-1, Plural(cnt-1))
	}
	return err.Error()
}

func (e *Errs) Unwrap() []error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.errs) // return a copy to avoid mutation
}

//
// IS-syscall helpers
//

func IsPathErr(err error) bool {
	_, ok := errors.AsType[*fs.PathError](err)
	return ok
}

// "file name too long" errno 0x24 (36); either one of the two possible reasons:
// - len(pathname) > PATH_MAX = 4096
// - len(basename) > 255
func IsErrFntl(err error) bool {
	return errors.Is(err, syscall.ENAMETOOLONG)
}

// likely out of socket descriptors
func IsErrConnectionNotAvail(err error) (yes bool) {
	return errors.Is(err, syscall.EADDRNOTAVAIL)
}

//
// retriable connection errs
//

// network-level (spurious or intermittent) timeout - always retriable
// (compare w/ IsErrClientTimeout)
func IsErrNetTimeoutConn(err error) bool {
	if nerr, ok := errors.AsType[net.Error](err); ok && nerr.Timeout() {
		return true
	}
	return errors.Is(err, syscall.ETIMEDOUT)
}

// can be retried when client has the original request
// (includes IsErrClientTimeout)
func IsErrRetriableConn(err error) (yes bool) {
	if IsErrClientTimeout(err) {
		return true
	}
	// canonical retry-ables
	return errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNABORTED)
}

// true when an HTTP response write failed
// because the client canceled, closed, or reset the connection
func IsClientGone(err error) bool {
	return errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, context.Canceled) ||
		isKtlsAbort(err)
}

// kTLS: aborted TX (sk_err = EBADMSG), typically when the peer resets mid-transmit
// - socket-side only: EBADMSG within net.OpError
// - excluding reader (local file) errors that TCPConn.ReadFrom wraps as well (copy fallback)
func isKtlsAbort(err error) bool {
	opErr, ok := errors.AsType[*net.OpError](err)
	if !ok || !errors.Is(opErr, syscall.EBADMSG) {
		return false
	}
	_, local := errors.AsType[*fs.PathError](opErr)
	return !local
}

// request/HTTP client timeout
func IsErrClientTimeout(err error) bool {
	// url.Error with Timeout()
	if uerr, ok := errors.AsType[*url.Error](err); ok && uerr.Timeout() {
		return true
	}
	// context deadline exceeded
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// net.Error Timeout() / ETIMEDOUT
	return IsErrNetTimeoutConn(err)
}

//
// misc. Is* helpers
//

func IsAnyEOF(err error) bool {
	return err == io.EOF || err == io.ErrUnexpectedEOF ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

// graceful
func IsOkEOF(err error) bool {
	return err == io.EOF || errors.Is(err, io.EOF)
}

func IsErrOOS(err error) bool {
	return errors.Is(err, syscall.ENOSPC)
}

func IsErrDNSLookup(err error) bool {
	_, ok := errors.AsType[*net.DNSError](err)
	return ok
}

func IsUnreachable(err error, status int) bool {
	return errors.Is(err, syscall.ECONNREFUSED) ||
		IsErrDNSLookup(err) ||
		errors.Is(err, context.DeadlineExceeded) ||
		status == http.StatusRequestTimeout ||
		status == http.StatusServiceUnavailable ||
		IsAnyEOF(err) ||
		status == http.StatusBadGateway
}

//
// ErrSignal
//

// https://tldp.org/LDP/abs/html/exitcodes.html
func (e *ErrSignal) ExitCode() int               { return 128 + int(e.signal) }
func NewSignalError(s syscall.Signal) *ErrSignal { return &ErrSignal{signal: s} }
func (e *ErrSignal) Error() string               { return fmt.Sprintf("Signal %d", e.signal) }

//
// url.Error
//

func Err2ClientURLErr(err error) (uerr *url.Error) {
	if e, ok := err.(*url.Error); ok {
		uerr = e
	}
	return
}

func IsErrClientURLTimeout(err error) bool {
	uerr := Err2ClientURLErr(err)
	return uerr != nil && uerr.Timeout()
}

//
// ErrMv and related bits
//

const ErrENOTDIR = "destination contains an object in its path"

type ErrMv struct {
	// - type 1: mv readme aaa/bbb, where destination aaa/bbb[/ccc/...] is a virtual directory
	// - type 2 (a.k.a. ENOTDIR): mv readme aaa/bbb/ccc, where destination aaa/bbb is (or contains) a file
	// - see also: ErrMv.Is() below
	ty int
}

func IsErrNotDir(err error) bool {
	return errors.Is(err, syscall.ENOTDIR)
}

func checkMvErr(err error, dst string) error {
	if finfo, errN := os.Stat(dst); errN == nil && finfo.IsDir() {
		return &ErrMv{1}
	}
	if IsErrNotDir(err) {
		return &ErrMv{2}
	}
	return err
}

func IsErrMv(err error) bool {
	_, ok := errors.AsType[*ErrMv](err)
	return ok
}

// to satisfy errors.Is()
func (e *ErrMv) Is(target error) bool {
	return e.ty == 2 && errors.Is(target, syscall.ENOTDIR)
}

func (e *ErrMv) Error() string {
	if e.ty == 2 {
		return ErrENOTDIR
	}
	return "destination exists and is a virtual directory"
}

// errInvalidPath

func (e *errInvalidPath) Error() string {
	if e.emsg == "" {
		return fmt.Sprintf("invalid %s %q", e.what, e.path)
	}
	return fmt.Sprintf("%s: invalid %s %q", e.emsg, e.what, e.path)
}

//
// common validation helpers: (object name | prefix | archpath)
//

// object name; do not allow empty name
func ValidateOname(name string) error {
	if name == "" {
		return &errInvalidPath{what: "object name", path: name}
	}
	return ValidateWname(name)
}

// object name; allow empty names
func ValidateWname(name string) error {
	return _validateNoTrail("object name", name)
}

// object name or virtual dir/prefix; allow trailing separator
// - e.g. HEAD(object) may probe a virtual directory prefix
func ValidateRname(name string) error {
	return _validatePath("object name", name, "")
}

// same as ValidateRname (above) but with the trailing separator disallowed
func _validateNoTrail(what, path string) error {
	if IsLastB(path, filepath.Separator) {
		return &errInvalidPath{what: what, path: path}
	}
	return _validatePath(what, path, "")
}

// common least-denominator for all path validators: reject "." and ".." path components
// and a leading "~/";
// ultimately, prevent illegal mountpath traversal
func _validatePath(what, path, emsg string) error {
	if strings.HasPrefix(path, "~/") {
		return &errInvalidPath{what: what, path: path, emsg: emsg}
	}

	var off int
	for {
		i := strings.IndexByte(path[off:], '.')
		if i < 0 {
			return nil
		}
		i += off
		if i == 0 || path[i-1] == '/' {
			rest := path[i+1:]
			if rest == "" || rest[0] == '/' {
				return &errInvalidPath{what: what, path: path, emsg: emsg}
			}
			if rest[0] == '.' && (len(rest) == 1 || rest[1] == '/') {
				return &errInvalidPath{what: what, path: path, emsg: emsg}
			}
		}
		off = i + 1
	}
}

// e.g. usage: cos.ValidatePrefix("bad list-objects request", lsmsg.Prefix)
func ValidatePrefix(emsg, prefix string) error {
	if prefix == "" {
		return nil
	}
	return _validatePath("prefix", prefix, emsg)
}

func ValidateArchpath(path string) error {
	return _validateNoTrail("archpath", path)
}

// ErrRangeNotSatisfiable
// http.StatusRequestedRangeNotSatisfiable = 416 // RFC 9110, 15.5.17

func NewErrRangeNotSatisfiable(err error, ranges []string, size int64) *ErrRangeNotSatisfiable {
	if IsTypedNil(err) {
		err = nil
	}
	return &ErrRangeNotSatisfiable{err, ranges, size}
}

func (e *ErrRangeNotSatisfiable) Error() string {
	if e.err != nil {
		return e.err.Error()
	}
	s := fmt.Sprintf("not satisfiable range%s %v", Plural(len(e.ranges)), e.ranges)
	if e.size < 0 {
		debug.Assert(e.size == ContentLengthUnknown)
		return s
	}
	return "size=" + strconv.FormatInt(e.size, 10) + ": " + s
}

func IsErrRangeNotSatisfiable(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrRangeNotSatisfiable); ok {
		return true
	}
	_, ok := errors.AsType[*ErrRangeNotSatisfiable](err)
	return ok
}

// ErrPreconditionFailed
// http.StatusPreconditionFailed = 412 // RFC 9110, 15.5.13

// (callers add the object name)
func NewErrPreconditionFailed(err error) *ErrPreconditionFailed {
	if IsTypedNil(err) {
		err = nil
	}
	return &ErrPreconditionFailed{err}
}

func (e *ErrPreconditionFailed) Error() string {
	const s = "remote object changed (precondition failed)"
	if e.err != nil {
		return s + ": " + e.err.Error()
	}
	return s
}

func (e *ErrPreconditionFailed) Unwrap() error { return e.err }

func IsErrPreconditionFailed(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrPreconditionFailed); ok {
		return true
	}
	_, ok := errors.AsType[*ErrPreconditionFailed](err)
	return ok
}
