// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/k8s"
	"github.com/NVIDIA/aistore/cmn/nlog"

	jsoniter "github.com/json-iterator/go"
)

// This source contains common AIS node inter-module errors -
// the errors that some AIS packages (within a given running AIS node) return
// and other AIS packages handle.

const (
	stackTracePrefix = "stack: ["

	fmtErrNamespace = "bucket namespace (uuid: %q, name: %q) " + cos.OnlyNice

	FmtErrIntegrity      = "[%s%d, for troubleshooting see %s/blob/main/docs/troubleshooting.md]"
	FmtErrUnmarshal      = "%s: failed to unmarshal %s (%s), err: %w"
	FmtErrMorphUnmarshal = "%s: failed to unmarshal %s (%T), err: %w"
	FmtErrBackwardCompat = "%v (upgrade through a supported intermediate release or restore matching metadata)"

	fmtErrFailedTo = "%s: failed to %s %s, err: %v" // (ErrFailedTo)

	BadSmapPrefix = "[bad cluster map]"

	StartupMayTimeout = "cluster startup is taking unusually long time..." // related ErrStartupTimeout

	FmtErrNewHTTPReq = "failed to create HTTP request %s %s: %v"

	TcodeChunkTruncated = "ErrChunkTruncated" // type code (tcode) of ErrChunkTruncated in the error reply
)

// ErrHTTP is the wire error type crossing HTTP boundaries. Its Status field
// is serialized alongside TypeCode and Message, and must match the HTTP response
// status line. Invariants:
// - Status >= 400 always (zero or <400 indicates incomplete/malformed - using HTTP response instead)
// - Status is preserved as-is when forwarding; callers must not reclassify from TypeCode/Message
// - TypeCode is a stable API, e.g.:
//   - ErrTooManyRequests is 1-to-1 with 429
//   - ErrBckNotFound is a specific 404
type (
	ErrHTTP struct {
		err        error  // original cause (not serialized); via Unwrap
		TypeCode   string `json:"tcode,omitempty"`
		Message    string `json:"message"`
		Method     string `json:"method"`
		URLPath    string `json:"url_path"`
		RemoteAddr string `json:"remote_addr"`
		Caller     string `json:"caller"`
		Node       string `json:"node"`
		trace      []byte
		Status     int `json:"status"`
	}
)

// assorted aistore errors
type (
	ErrBucketAlreadyExists struct{ bck Bck }
	ErrRemoteBucketOffline struct{ bck Bck }
	ErrBckNotFound         struct{ bck Bck }
	ErrRemoteBckNotFound   struct {
		bck          Bck
		detail       string
		cannotCreate bool
	}

	ErrBckNameConflict struct {
		Name     string
		Matches  []string
		Creating bool
	}

	ErrBusy struct {
		whereOrType string
		what        string
		detail      []string
	}

	ErrFailedTo struct {
		actor  string // most of the time it's this (target|proxy) node but may also be some other "actor"
		what   any    // not necessarily LOM
		err    error  // original error that can be Unwrap-ed
		action string // not necessarily msg.Action
		status int    // http status, if available
	}
	ErrUnsupp struct {
		err    error
		action string
		what   string
	}
	ErrNotImpl struct {
		action, what string
	}

	ErrInvalidBackendProvider struct {
		bck Bck
	}
	ErrRemoteMetadataMismatch struct {
		cause error
	}

	ErrCapExceeded struct {
		totalBytes     uint64
		totalBytesUsed uint64
		highWM         int64
		cleanupWM      int64
		usedPct        int32
		oos            bool
	}
	ErrGetCap struct {
		err error
	}

	ErrBucketAccessDenied struct{ errAccessDenied }
	ErrObjectAccessDenied struct{ errAccessDenied }
	errAccessDenied       struct {
		entity      string
		operation   string
		accessAttrs apc.AccessAttrs
	}

	ErrInvalidCksum struct {
		expectedHash string
		actualHash   string
	}

	ErrMpathNotFound struct {
		mpath    string
		fqn      string
		disabled bool
	}
	ErrInvalidMountpath struct {
		mpath string
		cause string
	}
	ErrMpathNoDisks struct {
		err   error
		mpath string
		fs    string
	}
	ErrMpathLostDisk struct {
		mpath   string
		fs      string
		lostd   string
		disks   []string
		fsdisks []string
	}
	ErrMpathNewDisk struct {
		mpath   string
		fs      string
		disks   []string
		fsdisks []string
	}
	ErrMpathCheck struct {
		err error
	}

	ErrInvalidFSPathsConf struct {
		err error
	}

	ErrNoNodes struct {
		role    string
		mmcount int // maintenance mode
	}
	ErrXactNotFound struct {
		cause string
	}
	ErrChunkTruncated struct {
		detail string
	}
	ErrObjDefunct struct {
		name   string // object's name
		d1, d2 uint64 // lom.md.(bucket-ID) and lom.bck.(bucket-ID), respectively
	}
	ErrAborted struct {
		err  error
		what string
		ctx  string
	}
	ErrInitBackend struct {
		Provider string
	}
	ErrMissingBackend struct {
		Provider string
		Msg      string
	}
	ErrETL struct {
		Reason string
		ETLErrCtx
		Ecode int
	}
	ETLErrCtx struct {
		TID              string
		ETLName          string
		ETLTransformArgs string
		PodName          string
		SvcName          string
		k8s.PodStatus
	}
	ErrLmetaCorrupted struct {
		err error
	}
	ErrLmetaNotFound struct {
		err  error
		name string
	}
	ErrFntlUnresolved struct {
		fqn string
	}

	ErrLimitedCoexistence struct {
		node    string // this (local) node
		xaction string
		action  string
		detail  string
	}
	ErrXactUsePrev struct { // (equivalent to xreg.WprUse; internal use)
		xaction string
	}
	ErrXactTgtInMaint struct {
		xaction string
		tname   string
	}
	ErrXactNonIC struct {
		xaction string
	}
	ErrStreamTerminated struct {
		err    error
		stream string
		reason string
		detail string
	}
	ErrNotRemoteBck struct {
		bck *Bck
		act string
	}

	ErrXactAdmission struct {
		Xact   string
		Reason string
	}

	ErrTooManyRequests struct {
		err    error
		status int // not (yet) used
	}
	ErrRateLimitFrontend ErrTooManyRequests // to differentiate by tcode

	ErrCreateHreq struct {
		err error // original
	}
	ErrMembershipChange struct {
		tag      string
		from, to string
	}

	ErrBackendRetry struct {
		err     error
		retries int
		total   time.Duration
	}

	ErrNotEnoughTargets struct {
		detail string
	}
)

// protection from stalled GET transfers in both directions
// see docs/configuration.md, section "Minimum transfer rate"
type (
	// backend GET (timeout.send_file_time; terminology: see XferRenewSize)
	// - must not match net.Error or context.DeadlineExceeded
	// - must not be mistaken for a (benign) client timeout
	ErrRemoteGetTimeout struct {
		tout      time.Duration
		renewSize int64
	}

	// GET response => client reading slowly or not at all
	ErrSlowReadingClient struct {
		err       error // (os.ErrDeadlineExceeded)
		tout      time.Duration
		renewSize int64
	}
	ErrSlowSendingPeer struct {
		err       error // (os.ErrDeadlineExceeded)
		tout      time.Duration
		renewSize int64
	}

	// control request body exceeds MaxCtrlBodySize or MaxLargeCtrlBodySize
	ErrReqBodyTooLarge struct {
		size  int64 // -1: chunked (unknown size)
		limit int64
	}
)

var (
	ErrSkip           = errors.New("skip")
	ErrStartupTimeout = errors.New("startup timeout") // related StartupMayTimeout
	ErrQuiesceTimeout = errors.New("timed out waiting for quiescence")
	ErrNoMountpaths   = errors.New("no mountpaths")

	// aborts
	ErrXactRenewAbort = errors.New("renewal abort")
	ErrXactUserAbort  = errors.New("user abort") // via apc.ActXactStop

	ErrGetTxBenign = errors.New("Warning: failed to transmit GET response") //nolint:staticcheck // making an exception for Warning
)

// ErrFailedTo

func NewErrFailedTo(actor fmt.Stringer, action string, what any, err error, ecode ...int) *ErrFailedTo {
	if e, ok := err.(*ErrFailedTo); ok {
		return e
	}
	if cos.IsTypedNil(err) {
		err = nil
	}

	e := &ErrFailedTo{action: action, what: what, err: err}
	e.actor = thisNodeName
	if actor != nil {
		e.actor = actor.String()
	}
	if len(ecode) > 0 {
		e.status = ecode[0]
		if err == nil && e.status > 0 {
			e.err = errors.New("error code: " + strconv.Itoa(e.status) + "(\"" + http.StatusText(e.status) + "\")")
		}
	}
	return e
}

func (e *ErrFailedTo) Error() string {
	return fmt.Sprintf(fmtErrFailedTo, e.actor, e.action, e.what, e.err)
}

func (e *ErrFailedTo) Unwrap() (err error) { return e.err }

func IsErrFailedTo(err error) bool {
	_, ok := err.(*ErrFailedTo)
	return ok
}

// ErrStreamTerminated

func NewErrStreamTerminated(stream string, err error, reason, detail string) *ErrStreamTerminated {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrStreamTerminated{stream: stream, err: err, reason: reason, detail: detail}
}

func (e *ErrStreamTerminated) Error() string {
	return fmt.Sprintf("%s terminated(%q, %v): %s", e.stream, e.reason, e.err, e.detail)
}

func (e *ErrStreamTerminated) Unwrap() (err error) { return e.err }

func IsErrStreamTerminated(err error) bool {
	_, ok := err.(*ErrStreamTerminated)
	return ok
}

// ErrUnsupp & ErrNotImpl

func NewErrUnsupp(action, what string) *ErrUnsupp { return &ErrUnsupp{action: action, what: what} }

func NewErrUnsuppErr(err error) *ErrUnsupp {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrUnsupp{err: err}
}

func (e *ErrUnsupp) Error() string {
	if e.err != nil {
		return e.err.Error()
	}
	return fmt.Sprintf("cannot %s %s - operation not supported", e.action, e.what)
}

func IsErrUnsupp(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrUnsupp); ok {
		return true
	}
	_, ok := errors.AsType[*ErrUnsupp](err)
	return ok
}

func NewErrNotImpl(action, what string) *ErrNotImpl { return &ErrNotImpl{action, what} }

func (e *ErrNotImpl) Error() string {
	return fmt.Sprintf("cannot %s %s - not implemented yet", e.action, e.what)
}

func isErrNotImpl(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrNotImpl); ok {
		return true
	}
	_, ok := errors.AsType[*ErrNotImpl](err)
	return ok
}

// (ais) ErrBucketAlreadyExists

func NewErrBckAlreadyExists(bck *Bck) *ErrBucketAlreadyExists {
	return &ErrBucketAlreadyExists{bck: *bck}
}

func (e *ErrBucketAlreadyExists) Error() string {
	return fmt.Sprintf("bucket %q already exists", e.bck.String())
}

func IsErrBucketAlreadyExists(err error) bool {
	_, ok := err.(*ErrBucketAlreadyExists)
	return ok
}

// bucket--not--found -------------------------------

func NewErrRemBckNotFound(bck *Bck, detail ...string) *ErrRemoteBckNotFound {
	e := &ErrRemoteBckNotFound{bck: *bck}
	if len(detail) > 0 {
		e.detail = detail[0]
	}
	return e
}

func NewErrAisBckNotFound(bck *Bck) *ErrBckNotFound { return &ErrBckNotFound{bck: *bck} }

// [for convenience]
func NewErrBckNotFound(bck *Bck) error {
	if bck.IsRemote() {
		return NewErrRemBckNotFound(bck)
	}
	return NewErrAisBckNotFound(bck)
}

func (e *ErrRemoteBckNotFound) CannotCreate() { e.cannotCreate = true }

func (e *ErrRemoteBckNotFound) Error() string {
	var s string
	if e.bck.IsCloud() {
		np := apc.NormalizeProvider(e.bck.Provider)
		s = fmt.Sprintf("%s bucket %q does not exist", np, e.bck.Cname(""))
	} else {
		s = fmt.Sprintf("remote bucket %q does not exist", e.bck.String())
	}
	if e.detail != "" {
		s += " (" + e.detail + ")"
	}
	if e.cannotCreate {
		s += " (further details at " + GitHubHome + "/blob/main/docs/bucket.md#bucket-lifecycle)"
	}
	return s
}

func IsErrRemoteBckNotFound(err error) bool {
	_, ok := err.(*ErrRemoteBckNotFound)
	return ok
}

func (e *ErrBckNotFound) Error() string {
	return fmt.Sprintf("bucket %q does not exist", e.bck.String())
}

func IsErrBckNotFound(err error) bool {
	_, ok := err.(*ErrBckNotFound)
	return ok
}

// ErrRemoteBucketOffline

func NewErrRemoteBckOffline(bck *Bck) *ErrRemoteBucketOffline {
	return &ErrRemoteBucketOffline{bck: *bck}
}

func (e *ErrRemoteBucketOffline) Error() string {
	return fmt.Sprintf("bucket %q is currently unreachable", e.bck.String())
}

// ErrInvalidBackendProvider

func (e *ErrInvalidBackendProvider) Error() string {
	if e.bck.Name != "" {
		return fmt.Sprintf("invalid backend provider %q for bucket %s: must be one of [%s]",
			e.bck.Provider, e.bck.String(), apc.AllProviders)
	}
	return fmt.Sprintf("invalid backend provider %q: must be one of [%s]", e.bck.Provider, apc.AllProviders)
}

func (*ErrInvalidBackendProvider) Is(err error) bool {
	_, ok := err.(*ErrInvalidBackendProvider)
	return ok
}

// ErrBckNameConflict

func NewErrBckNameConflict(name string, matches []string, creating bool) *ErrBckNameConflict {
	return &ErrBckNameConflict{Name: name, Matches: matches, Creating: creating}
}

func (e *ErrBckNameConflict) Error() string {
	if e.Creating {
		return fmt.Sprintf("cannot create bucket %q via S3 API: name already in use by %s",
			e.Name, strings.Join(e.Matches, ", "))
	}
	return fmt.Sprintf("ambiguous bucket name %q: matches %s; "+
		"S3 clients cannot disambiguate AIS bucket identities - use AIS URI syntax or expose a unique bucket name",
		e.Name, strings.Join(e.Matches, ", "))
}

func IsErrBckNameConflict(err error) bool {
	if _, ok := err.(*ErrBckNameConflict); ok {
		return true
	}
	_, ok := errors.AsType[*ErrBckNameConflict](err)
	return ok
}

// ErrRemoteMetadataMismatch

func NewErrRemoteMetadataMismatch(cause error) error {
	return &ErrRemoteMetadataMismatch{cause: cause}
}
func (e *ErrRemoteMetadataMismatch) Error() string {
	return fmt.Sprintf("metadata mismatch: %v", e.cause)
}

// ErrBusy

func NewErrBusy(whereOrType, what string, detail ...string) *ErrBusy {
	return &ErrBusy{whereOrType, what, detail}
}

func (e *ErrBusy) Error() string {
	var s string
	if len(e.detail) > 0 {
		s = " (" + e.detail[0] + ")"
	}
	return fmt.Sprintf("%s %q is currently busy%s, please try again", e.whereOrType, e.what, s)
}

func IsErrBusy(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrBusy); ok {
		return true
	}
	_, ok := errors.AsType[*ErrBusy](err)
	return ok
}

// errAccessDenied & ErrBucketAccessDenied

func (e *errAccessDenied) String() string {
	return fmt.Sprintf("%s: %s access denied (allowed: [%s])",
		e.entity, e.operation, e.accessAttrs.Describe(false /*include all*/))
}

func (e *ErrBucketAccessDenied) Error() string {
	return "bucket " + e.String()
}

func NewBucketAccessDenied(bucket, oper string, aattrs apc.AccessAttrs) *ErrBucketAccessDenied {
	return &ErrBucketAccessDenied{errAccessDenied{bucket, oper, aattrs}}
}

func (e *ErrObjectAccessDenied) Error() string {
	return "object " + e.String()
}

func NewObjectAccessDenied(object, oper string, aattrs apc.AccessAttrs) *ErrObjectAccessDenied {
	return &ErrObjectAccessDenied{errAccessDenied{object, oper, aattrs}}
}

// ErrCapExceeded

func NewErrCapExceeded(totalBytesUsed, totalBytes uint64, highWM, cleanupWM int64, usedPct int32, oos bool) *ErrCapExceeded {
	return &ErrCapExceeded{
		totalBytes:     totalBytes, // avail + used
		totalBytesUsed: totalBytesUsed,
		highWM:         highWM,
		cleanupWM:      cleanupWM,
		usedPct:        usedPct,
		oos:            oos,
	}
}

func (e *ErrCapExceeded) Error() string {
	suffix := fmt.Sprintf("total used %s out of %s", cos.IEC(int64(e.totalBytesUsed), 2),
		cos.IEC(int64(e.totalBytes), 2))
	if e.oos {
		return fmt.Sprintf("out of space: used %d%% of total capacity on at least one of the mountpaths (%s)",
			e.usedPct, suffix)
	}
	if e.highWM == 0 {
		debug.Assert(e.cleanupWM > 0)
		return fmt.Sprintf("low on free space: used capacity %d%% exceeded cleanup watermark(%d%%) (%s)",
			e.usedPct, e.cleanupWM, suffix)
	}
	debug.Assert(e.highWM > 0)
	return fmt.Sprintf("low on free space: used capacity %d%% exceeded high watermark(%d%%) (%s)",
		e.usedPct, e.highWM, suffix)
}

func IsErrCapExceeded(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrCapExceeded); ok || cos.IsErrOOS(err) /*syscall.ENOSPC*/ {
		return true
	}
	_, ok := errors.AsType[*ErrCapExceeded](err)
	return ok
}

// ErrGetCap

func NewErrGetCap(err error) *ErrGetCap {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrGetCap{err: err}
}

func (e *ErrGetCap) Error() string {
	return fmt.Sprintf("failed to update capacity: %v", e.err)
}

func IsErrGetCap(err error) bool {
	_, ok := err.(*ErrGetCap)
	return ok
}

// ErrInvalidCksum - end-to-end client side protection
// (compare with cos.ErrBadCksum)

func (e *ErrInvalidCksum) Error() string {
	return fmt.Sprintf("checksum: expected [%s], actual [%s]", e.expectedHash, e.actualHash)
}

func NewErrInvalidCksum(eHash, aHash string) *ErrInvalidCksum {
	return &ErrInvalidCksum{actualHash: aHash, expectedHash: eHash}
}

func (e *ErrInvalidCksum) Expected() string { return e.expectedHash }

// ErrMpathNotFound

func (e *ErrMpathNotFound) Error() string {
	if e.mpath != "" {
		if e.disabled {
			return "mountpath " + e.mpath + " is disabled"
		}
		return "mountpath " + e.mpath + " does not exist"
	}
	debug.Assert(e.fqn != "")
	if e.disabled {
		return "mountpath for fqn " + e.fqn + " is disabled"
	}
	return "mountpath for fqn " + e.fqn + " does not exist"
}

func (e *ErrMpathNotFound) Mpath() string  { return e.mpath }
func (e *ErrMpathNotFound) Disabled() bool { return e.disabled }

func NewErrMpathNotFound(mpath, fqn string, disabled bool) *ErrMpathNotFound {
	return &ErrMpathNotFound{mpath: mpath, fqn: fqn, disabled: disabled}
}

func IsErrMpathNotFound(err error) bool {
	_, ok := err.(*ErrMpathNotFound)
	return ok
}

// ErrInvalidMountpath

func (e *ErrInvalidMountpath) Error() string {
	return "invalid mountpath [" + e.mpath + "]; " + e.cause
}

func NewErrInvalidMountpath(mpath, cause string) *ErrInvalidMountpath {
	return &ErrInvalidMountpath{mpath: mpath, cause: cause}
}

// ErrMpathNoDisks

func NewErrMpathNoDisks(mpath, fsname string, err error) *ErrMpathNoDisks {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrMpathNoDisks{mpath: mpath, fs: fsname, err: err}
}

func (e *ErrMpathNoDisks) Error() string {
	return fmt.Sprintf("mp[%s, fs=%s] has no disks, err: %v", e.mpath, e.fs, e.err)
}

// ErrMpathLostDisk

func NewErrMpathLostDisk(mpath, fsname, lostd string, disks, fsdisks []string) *ErrMpathLostDisk {
	return &ErrMpathLostDisk{mpath: mpath, fs: fsname, lostd: lostd, disks: disks, fsdisks: fsdisks}
}

func (e *ErrMpathLostDisk) Error() string {
	return fmt.Sprintf("mp[%s, fs=%s]: disk %q is lost (orig: %v, available now: %v)", e.mpath, e.fs, e.lostd, e.disks, e.fsdisks)
}

// ErrMpathNewDisk

func NewErrMpathNewDisk(mpath, fsname string, disks, fsdisks []string) *ErrMpathNewDisk {
	return &ErrMpathNewDisk{mpath: mpath, fs: fsname, disks: disks, fsdisks: fsdisks}
}

func (e *ErrMpathNewDisk) Error() string {
	plural := len(e.fsdisks) - len(e.disks)
	return fmt.Sprintf("mp[%s, fs=%s]: newly attached disk%s (orig: %v, available now: %v)",
		e.mpath, e.fs, cos.Plural(plural), e.disks, e.fsdisks)
}

func IsErrMpathNewDisk(err error) bool {
	_, ok := err.(*ErrMpathNewDisk)
	return ok
}

// ErrMpathCheck

func NewErrMpathCheck(err error) *ErrMpathCheck {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrMpathCheck{err: err}
}

func (e *ErrMpathCheck) Error() string {
	return e.err.Error()
}

func IsErrMpathCheck(err error) bool {
	_, ok := err.(*ErrMpathCheck)
	return ok
}

// ErrInvalidFSPathsConf

func NewErrInvalidFSPathsConf(err error) *ErrInvalidFSPathsConf {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrInvalidFSPathsConf{err}
}

func (e *ErrInvalidFSPathsConf) Unwrap() (err error) { return e.err }

func (e *ErrInvalidFSPathsConf) Error() string {
	return fmt.Sprintf("invalid \"fspaths\" configuration: %v", e.err)
}

// ErrNoNodes

func NewErrNoNodes(role string, mmcount int) *ErrNoNodes {
	return &ErrNoNodes{role: role, mmcount: mmcount}
}

func (e *ErrNoNodes) Error() (s string) {
	var what string
	if e.role == apc.Proxy {
		what = "gateway"
		s = "no proxies (gateways) in the cluster"
	} else {
		debug.Assert(e.role == apc.Target)
		what = "target"
		s = "no storage targets in the cluster"
	}
	if e.mmcount > 0 {
		s += fmt.Sprintf(" (%d %s%s in maintenance mode or being decommissioned)",
			e.mmcount, what, cos.Plural(e.mmcount))
	}
	return
}

// ErrXactNotFound

func (e *ErrXactNotFound) Error() string {
	return "xaction " + e.cause + " not found"
}

func NewErrXactNotFoundError(cause string) *ErrXactNotFound {
	return &ErrXactNotFound{cause: cause}
}

func IsErrXactNotFound(err error) bool {
	_, ok := err.(*ErrXactNotFound)
	return ok
}

// ErrChunkTruncated

func NewErrChunkTruncated(detail string) *ErrChunkTruncated {
	return &ErrChunkTruncated{detail: detail}
}

func (e *ErrChunkTruncated) Error() string { return e.detail }

// ErrObjDefunct

func (e *ErrObjDefunct) Error() string {
	return fmt.Sprintf("%s is defunct (lom '%x' != '%x' bmd)", e.name, e.d1, e.d2)
}

func NewErrObjDefunct(name string, d1, d2 uint64) *ErrObjDefunct {
	return &ErrObjDefunct{name, d1, d2}
}

func IsErrObjDefunct(err error) bool {
	_, ok := errors.AsType[*ErrObjDefunct](err)
	return ok
}

// ErrAborted

func NewErrAborted(what, ctx string, err error) *ErrAborted {
	if e, ok := err.(*ErrAborted); ok {
		return e
	}
	if cos.IsTypedNil(err) {
		err = nil
	}
	return &ErrAborted{what: what, ctx: ctx, err: err}
}

func (e *ErrAborted) Error() (s string) {
	s = e.what + " aborted"
	if e.err != nil {
		s = fmt.Sprintf("%s, err: %v", s, e.err)
	}
	if e.ctx != "" {
		s += " (" + e.ctx + ")"
	}
	return
}

func (e *ErrAborted) Unwrap() (err error) { return e.err }

func IsErrAborted(err error) bool { return AsErrAborted(err) != nil }

func IsUserAbort(err error) bool { return errors.Is(err, ErrXactUserAbort) }

func AsErrAborted(err error) (errAborted *ErrAborted) {
	var ok bool
	if errAborted, ok = err.(*ErrAborted); ok {
		return
	}
	if wrapped, ok := errors.AsType[*ErrAborted](err); ok {
		errAborted = wrapped
	}
	return
}

// ErrInitBackend & ErrMissingBackend

func (e *ErrInitBackend) Error() string {
	p := apc.DisplayProvider(e.Provider)
	s := "cannot initialize " + p + " backend "
	s += "(present in the cluster configuration): "
	s += "missing " + p + "-supporting libraries in the build"
	return s
}

func (e *ErrMissingBackend) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	return apc.DisplayProvider(e.Provider) + " backend is missing in the cluster configuration"
}

func IsErrInitMissingBackend(err error) bool {
	_, ok := err.(*ErrInitBackend)
	if !ok {
		_, ok = err.(*ErrMissingBackend)
	}
	return ok
}

// ErrETL

func NewErrETL(ctx *ETLErrCtx, reason string, ecode ...int) *ErrETL {
	e := &ErrETL{Reason: reason}
	if len(ecode) > 0 {
		e.Ecode = ecode[0]
	}
	return e.WithContext(ctx)
}

func NewErrETLf(ctx *ETLErrCtx, format string, a ...any) *ErrETL {
	e := &ErrETL{
		Reason: fmt.Sprintf(format, a...),
	}
	return e.WithContext(ctx)
}

func (e *ErrETL) Error() string {
	s := make([]string, 0, 4)
	if e.TID != "" {
		s = append(s, fmt.Sprintf("t[%s]", e.TID))
	}
	if e.ETLName != "" {
		s = append(s, fmt.Sprintf("etl=%q", e.ETLName))
	}
	if e.PodName != "" {
		s = append(s, fmt.Sprintf("pod=%q", e.PodName))
	}
	if e.SvcName != "" {
		s = append(s, fmt.Sprintf("service=%q", e.SvcName))
	}
	if e.PodStatus.State != "" {
		s = append(s, fmt.Sprintf("pod_status=%q", e.PodStatus.String()))
	}
	return fmt.Sprintf("[%s] %s", strings.Join(s, ","), e.Reason)
}

func (e *ErrETL) withTarget(tid string) *ErrETL {
	if tid != "" {
		e.TID = tid
	}
	return e
}

func (e *ErrETL) withETLName(name string) *ErrETL {
	if name != "" {
		e.ETLName = name
	}
	return e
}

func (e *ErrETL) withSvcName(name string) *ErrETL {
	if name != "" {
		e.SvcName = name
	}
	return e
}

func (e *ErrETL) WithPodName(name string) *ErrETL {
	if name != "" {
		e.PodName = name
	}
	return e
}

func (e *ErrETL) withPodStatus(ps k8s.PodStatus) *ErrETL {
	if ps.State != "" {
		e.PodStatus = ps
	}
	return e
}

func (e *ErrETL) WithContext(ctx *ETLErrCtx) *ErrETL {
	if ctx == nil {
		return e
	}
	return e.
		withTarget(ctx.TID).
		WithPodName(ctx.PodName).
		withETLName(ctx.ETLName).
		withSvcName(ctx.SvcName).
		withPodStatus(ctx.PodStatus)
}

// ErrLmetaCorrupted & ErrLmetaNotFound

func NewErrLmetaCorrupted(err error) *ErrLmetaCorrupted {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrLmetaCorrupted{err}
}

func (e *ErrLmetaCorrupted) Error() string       { return e.err.Error() }
func (e *ErrLmetaCorrupted) Unwrap() (err error) { return e.err }

func IsErrLmetaCorrupted(err error) bool {
	_, ok := errors.AsType[*ErrLmetaCorrupted](err)
	return ok
}

func NewErrLmetaNotFound(name string, err error) *ErrLmetaNotFound {
	debug.AssertFunc(func() bool { return !cos.IsTypedNil(err) })
	return &ErrLmetaNotFound{name: name, err: err}
}

func (e *ErrLmetaNotFound) Error() string       { return e.name + ", err: " + e.err.Error() }
func (e *ErrLmetaNotFound) Unwrap() (err error) { return e.err }

func IsErrLmetaNotFound(err error) bool {
	_, ok := errors.AsType[*ErrLmetaNotFound](err)
	return ok
}

// ErrFntlUnresolved

func NewErrFntlUnresolved(fqn string) *ErrFntlUnresolved { return &ErrFntlUnresolved{fqn} }

func (e *ErrFntlUnresolved) Error() string {
	return "unresolved FNTL identity (" + e.fqn + ")"
}

// ErrLimitedCoexistence

func NewErrLimitedCoexistence(node, xaction, action, detail string) *ErrLimitedCoexistence {
	return &ErrLimitedCoexistence{node, xaction, action, detail}
}

func (e *ErrLimitedCoexistence) Error() string {
	return fmt.Sprintf("%s: %s is currently running, cannot run %q(%s) concurrently",
		e.node, e.xaction, e.action, e.detail)
}

func isErrLimitedCoexistence(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrLimitedCoexistence); ok {
		return true
	}
	_, ok := errors.AsType[*ErrLimitedCoexistence](err)
	return ok
}

// ErrXactUsePrev

func NewErrXactUsePrev(xaction string) *ErrXactUsePrev {
	return &ErrXactUsePrev{xaction}
}

func (e *ErrXactUsePrev) Error() string {
	return e.xaction + " is already running - not starting"
}

func IsErrXactUsePrev(err error) bool {
	_, ok := err.(*ErrXactUsePrev)
	return ok
}

// ErrNotRemoteBck

func ValidateRemoteBck(act string, bck *Bck) (err *ErrNotRemoteBck) {
	if !bck.IsRemote() {
		err = &ErrNotRemoteBck{act: act, bck: bck}
	}
	return err
}

func (e *ErrNotRemoteBck) Error() string {
	return fmt.Sprintf("%s: expecting remote bucket (have %s)", e.act, e.bck.String())
}

// ErrXactTgtInMaint

func NewErrXactTgtInMaint(xaction, tname string) *ErrXactTgtInMaint {
	return &ErrXactTgtInMaint{xaction, tname}
}

func (e *ErrXactTgtInMaint) Error() string {
	return fmt.Sprintf("%s is in maintenance or being decommissioned - cannot run %s",
		e.tname, e.xaction)
}

// ErrXactNonIC

func NewErrXactNonIC(xaction string) *ErrXactNonIC {
	return &ErrXactNonIC{xaction: xaction}
}

func (e *ErrXactNonIC) Error() string {
	return e.xaction + " does not report status to IC; use snaps-based status\n" +
		"(further details at " + GitHubHome + "/blob/main/xact/README.md)"
}

func IsErrXactNonIC(err error) bool {
	_, ok := err.(*ErrXactNonIC)
	return ok
}

// ErrXactAdmission

func (e *ErrXactAdmission) Error() string { return e.Xact + ": " + e.Reason }

func IsErrXactAdmission(err error) bool {
	_, ok := errors.AsType[*ErrXactAdmission](err)
	return ok
}

// ErrTooManyRequests (429, 503)

func NewErrTooManyRequests(err error, status int) *ErrTooManyRequests {
	debug.AssertFunc(func() bool { return err != nil && !cos.IsTypedNil(err) }) // Error() derefs it; IsTypedNil alone lets untyped nil through
	return &ErrTooManyRequests{err, status}
}

func (e *ErrTooManyRequests) Error() string {
	return e.err.Error()
}

func IsErrTooManyRequests(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrTooManyRequests); ok {
		return true
	}
	_, ok := errors.AsType[*ErrTooManyRequests](err)
	return ok
}

func NewErrRateLimitFrontend() *ErrRateLimitFrontend {
	return &ErrRateLimitFrontend{
		err:    errors.New(http.StatusText(http.StatusTooManyRequests)),
		status: http.StatusTooManyRequests,
	}
}

func (e *ErrRateLimitFrontend) Error() string { return e.err.Error() }

// ErrCreateHreq

func NewErrCreateHreq(err error) *ErrCreateHreq {
	debug.Assert(err != nil)
	return &ErrCreateHreq{err}
}

func (e *ErrCreateHreq) Error() string {
	return fmt.Sprintf("cannot create HTTP request: %v", e.err)
}

func (e *ErrCreateHreq) Unwrap() (err error) { return e.err }

// ErrMembershipChange

func NewErrMembershipChange(tag, from, to string) *ErrMembershipChange {
	return &ErrMembershipChange{tag, from, to}
}

func (e *ErrMembershipChange) Error() string {
	return fmt.Sprintf("%s: detected cluster membership change from %s to %s", e.tag, e.from, e.to)
}

func IsErrMembershipChange(err error) bool {
	debug.Assert(err != nil)
	if _, ok := err.(*ErrMembershipChange); ok {
		return true
	}
	_, ok := errors.AsType[*ErrMembershipChange](err)
	return ok
}

// ErrBackendRetry

func NewErrBackendRetry(err error, retries int, total time.Duration) *ErrBackendRetry {
	return &ErrBackendRetry{err: err, retries: retries, total: total}
}

func (e *ErrBackendRetry) Error() string {
	return fmt.Sprintf("backend rate limiter: request still throttled after %d retry attempt%s and %v total backoff: %v",
		e.retries, cos.Plural(e.retries), e.total, e.err)
}

func (e *ErrBackendRetry) Unwrap() error { return e.err }

// ErrNotEnoughTargets

func NewErrNotEnoughTargets(detail string) *ErrNotEnoughTargets {
	return &ErrNotEnoughTargets{detail}
}

func (e *ErrNotEnoughTargets) Error() string {
	const msg = "not enough target nodes"
	if e.detail == "" {
		return msg
	}
	return msg + ": " + e.detail
}

func IsErrNotEnoughTargets(err error) bool {
	_, ok := errors.AsType[*ErrNotEnoughTargets](err)
	return ok
}

//
// more is-error helpers --------------------------------------
//

// nought: not a thing
func IsErrBucketNought(err error) bool {
	_, cause := asBucketErr(err)
	return cause != nil
}

func asBucketErr(err error) (status int, cause error) {
	if herr := AsErrHTTP(err); herr != nil {
		switch herr.TypeCode {
		case "ErrBckNotFound", "ErrRemoteBckNotFound":
			return http.StatusNotFound, herr
		case "ErrRemoteBucketOffline":
			return http.StatusGone, herr
		}
	}
	if e, ok := errors.AsType[*ErrBckNotFound](err); ok {
		return http.StatusNotFound, e
	}
	if e, ok := errors.AsType[*ErrRemoteBckNotFound](err); ok {
		return http.StatusNotFound, e
	}
	if e, ok := errors.AsType[*ErrRemoteBucketOffline](err); ok {
		return http.StatusGone, e
	}
	return 0, nil
}

// lom.Load
func IsErrObjNought(err error) bool {
	return cos.IsNotExist(err) || IsStatusNotFound(err) || IsErrObjDefunct(err) || IsErrLmetaNotFound(err)
}

// confirm that remote object does not exist, given failed HEAD or GET and its status
// - return false when it is something else that's missing (bucket, remote cluster) or not clear what is
// - slow path only (err != nil)
// NOTE:
// - S3 HEAD(object) returns the same 404 (no body, no error code) for a missing object and a missing bucket
// - not making an extra call to tell one from the other: S3 bucket must be empty to be deleted
func IsErrRemoteObjNotFound(err error, ecode int) bool {
	if herr := AsErrHTTP(err); herr != nil { // remote AIS or peer
		return herr.Status == http.StatusNotFound && herr.TypeCode == "ErrNotFound"
	}
	return ecode == http.StatusNotFound && !IsErrBucketNought(err)
}

// used internally to report http.StatusNotFound _iff_ status is not set (is zero)
func isErrNotFoundExtended(err error, status int) bool {
	return IsErrBckNotFound(err) || IsErrRemoteBckNotFound(err) ||
		IsErrMpathNotFound(err) || IsErrXactNotFound(err) ||
		cos.IsNotExist(err, status) ||
		IsErrObjDefunct(err) || IsErrLmetaNotFound(err)
}

func IsReaderClosed(err error) bool {
	return errors.Is(err, fs.ErrClosed)
}

func IsErrBucketLevel(err error) bool { return IsErrBucketNought(err) }
func IsErrObjLevel(err error) bool    { return IsErrObjNought(err) }

/////////////
// ErrHTTP //
/////////////

func Str2HTTPErr(msg string) *ErrHTTP {
	var herr ErrHTTP
	if err := jsoniter.UnmarshalFromString(msg, &herr); err == nil && herr.Status >= http.StatusBadRequest {
		return &herr
	}
	return nil
}

func AsErrHTTP(err error) *ErrHTTP {
	if e, ok := err.(*ErrHTTP); ok {
		return e
	}
	if e, ok := errors.AsType[*ErrHTTP](err); ok {
		return e
	}
	return nil
}

func IsErrHTTPNotFound(err error) bool {
	if herr := AsErrHTTP(err); herr != nil {
		return herr.Status == http.StatusNotFound
	}
	return false
}

const maxTypeCodeLen = 30

func TypeCodeHTTPErr(s string) (tcode string) {
	if !strings.HasPrefix(s, "Err") {
		return
	}
	for i := 3; i < min(maxTypeCodeLen, len(s)); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			continue
		}
		if c == ':' && i+8 < len(s) && s[i+1] == ' ' {
			tcode = s[:i]
		}
		break
	}
	return
}

func NewErrHTTP(r *http.Request, err error, ecode int) (e *ErrHTTP) {
	e = &ErrHTTP{}
	e.init(r, err, ecode)
	return e
}

// uses `allocHterr` to allocate - caller must free via `FreeHterr`
func InitErrHTTP(r *http.Request, err error, ecode int) (e *ErrHTTP) {
	e = allocHterr()
	e.init(r, err, ecode)
	return e
}

func (e *ErrHTTP) init(r *http.Request, err error, ecode int) {
	const maxlen = 100
	debug.Assert(err != nil, "nil error, status ", ecode)
	e.Status = http.StatusBadRequest
	if ecode != 0 {
		e.Status = ecode
	}
	if err == nil {
		e.Message = http.StatusText(e.Status) // (see assert above)
	} else {
		tcode := fmt.Sprintf("%T", err)
		if i := strings.Index(tcode, "."); i > 0 && i < maxlen && len(tcode)-i < maxlen {
			if pkg := tcode[:i]; pkg != "*errors" && pkg != "errors" && pkg != "*fmt" && pkg != "fmt" {
				e.TypeCode = tcode[i+1:]
			}
		}
		_clean(err)
		e.Message = err.Error()
	}
	if r != nil {
		e.Method, e.URLPath = r.Method, r.URL.Path
		e.RemoteAddr = r.RemoteAddr
		e.Caller = r.Header.Get(apc.HdrSenderName)
	}
	e.Node = thisNodeName
}

// keep the original error, e.g. *url.Error from http.Client.Do,
// for errors.Is/As: connection refused, client timeout, etc.
func (e *ErrHTTP) SetCause(err error) { e.err = err }
func (e *ErrHTTP) Unwrap() error      { return e.err }

func (e *ErrHTTP) Error() (s string) {
	if e.TypeCode != "" && e.TypeCode != "ErrFailedTo" {
		if !strings.Contains(e.Message, e.TypeCode+":") {
			return e.TypeCode + ": " + e.Message
		}
	}
	return e.Message
}

func _clean(err error) {
	if cleanPathErr != nil {
		cleanPathErr(err)
	}
}

// Example:
// ErrBckNotFound: bucket "ais://abc" does not exist: HEAD /v1/buckets/abc (p[kWQp8080]: htrun.go:1035 <- prxtrybck.go:180 <- ...
func (e *ErrHTTP) StringEx() (s string) {
	s = e.Error()
	if e.Method != "" || e.URLPath != "" {
		if !cos.IsLastB(s, '.') {
			s += ":"
		}
		if e.Method != "" {
			s += " " + e.Method
		}
		if e.URLPath != "" {
			s += " " + e.URLPath
		}
	}
	if thisNodeName != "" && !strings.Contains(e.Message, thisNodeName) {
		s += " (failed at " + thisNodeName + ")"
	}
	if e.Caller != "" {
		s += " (called by " + e.Caller + ")"
	}
	if len(e.trace) == 0 {
		e._trace()
	}
	return s + " (" + string(e.trace) + ")"
}

func (e *ErrHTTP) _jsonError() *bytes.Buffer {
	buf := NewBuffer()
	enc := jsoniter.NewEncoder(buf)
	enc.SetEscapeHTML(false) // stop from escaping `<`, `>` and `&`.
	if err := enc.Encode(e); err != nil {
		buf.Reset()
		buf.WriteString(err.Error())
	}
	return buf
}

func (e *ErrHTTP) write(w http.ResponseWriter, r *http.Request, silent bool) {
	// to log or not to log (TODO: only ErrBusy so far - consider other type codes)
	var (
		suffix string
		logErr = !silent
	)
	if logErr && e.TypeCode == "ErrBusy" {
		cnt := errLog.nbusy.Add(1)
		logErr = Rom.V(4, cos.ModAIS) || cos.Sparse(cnt)
		if logErr && cnt > cos.SparseFirst {
			suffix = " [busy: " + strconv.FormatInt(cnt, 10) + "]"
		}
	}
	if logErr {
		s := e.StringEx()
		if thisNodeName != "" && !strings.Contains(e.Message, thisNodeName) {
			// node name instead of generic stack:
			replaced1 := strings.Replace(s, stackTracePrefix, thisNodeName+": ", 1)
			if replaced1 != s {
				replaced2 := strings.Replace(replaced1, " (failed at "+thisNodeName+")", "", 1)
				if replaced2 != replaced1 {
					s = replaced2
				}
			}
		}
		nlog.Errorln(s + suffix)
	}

	hdr := w.Header()
	hdr.Set(cos.HdrContentType, cos.ContentJSON)
	hdr.Set(cos.HdrContentTypeOptions, "nosniff")

	berr := e._jsonError()
	if r.Method == http.MethodHead {
		hdr.Set(apc.HdrError, berr.String())
		w.WriteHeader(e.Status)
	} else {
		w.WriteHeader(e.Status)
		w.Write(berr.Bytes()) // no newline
	}
	FreeBuffer(berr)
}

func (e *ErrHTTP) _trace() {
	buffer := bytes.NewBuffer(e.trace)
	fmt.Fprint(buffer, stackTracePrefix)
	for i := 1; i < 9; i++ {
		_, file, line, ok := runtime.Caller(i)
		if !ok {
			break
		}
		if !strings.Contains(file, "aistore") {
			break
		}
		f := filepath.Base(file)
		if f == "err.go" {
			continue
		}
		if buffer.Len() > len(stackTracePrefix) {
			buffer.WriteString(" <- ")
		}
		fmt.Fprintf(buffer, "%s:%d", f, line)
	}
	fmt.Fprint(buffer, "]")
	e.trace = buffer.Bytes()
}

func IsStatusServiceUnavailable(err error) (yes bool) {
	herr, ok := err.(*ErrHTTP)
	return ok && herr.Status == http.StatusServiceUnavailable
}

func IsStatusNotFound(err error) (yes bool) {
	herr, ok := err.(*ErrHTTP)
	return ok && herr.Status == http.StatusNotFound
}

func IsStatusBadGateway(err error) (yes bool) {
	herr, ok := err.(*ErrHTTP)
	return ok && herr.Status == http.StatusBadGateway
}

func IsStatusGone(err error) (yes bool) {
	herr, ok := err.(*ErrHTTP)
	return ok && herr.Status == http.StatusGone
}

//
// WriteErr and friends
//

// sends HTTP response header with the provided status (alloc/free via mem-pool)
func WriteErr(w http.ResponseWriter, r *http.Request, err error, opts ...int /*[status[, silent]]*/) {
	// 1. err is ErrHTTP
	if herr := _err2HTTP(err); herr != nil {
		// status precedence:
		// 1) explicit ecode via opts[0] (if it's a real error status)
		// 2) preserve existing herr.Status when it's already set to an error (>= 400);
		//    this matters on the proxy side, where a target's 429/404/etc.
		//    decoded into *ErrHTTP must not be silently rewritten to 400
		// 3) default to 400
		if len(opts) > 0 && opts[0] >= http.StatusBadRequest {
			herr.Status = opts[0]
		} else if herr.Status < http.StatusBadRequest {
			herr.Status = http.StatusBadRequest
		}
		herr.write(w, r, len(opts) > 1 /*silent*/)
		return
	}

	// 2. regular error (not ErrHTTP)
	var (
		herr   = allocHterr()
		l      = len(opts)
		status = http.StatusBadRequest
	)

	// assign status (in order of priority)
	if cos.IsNotExist(err) {
		// override opts[0] status, e.g.: "remote cluster "uuid" does not exist, status=500"
		status = http.StatusNotFound
	} else if l > 0 {
		status = opts[0]
	} else if errf, ok := err.(*ErrFailedTo); ok {
		status = errf.status
	} else {
		switch {
		case isErrNotFoundExtended(err, status):
			status = http.StatusNotFound
		case IsErrCapExceeded(err):
			status = http.StatusInsufficientStorage
		case cos.IsErrRangeNotSatisfiable(err):
			status = http.StatusRequestedRangeNotSatisfiable
		case cos.IsErrPreconditionFailed(err):
			status = http.StatusPreconditionFailed
		case IsErrUnsupp(err), isErrNotImpl(err):
			status = http.StatusNotImplemented
		case IsErrBusy(err) || isErrLimitedCoexistence(err):
			status = http.StatusConflict
		case IsErrTooManyRequests(err), IsErrXactAdmission(err):
			status = http.StatusTooManyRequests
		case IsErrReqBodyTooLarge(err):
			status = http.StatusRequestEntityTooLarge
		}
	}

	herr.init(r, err, status)
	herr.write(w, r, l > 1)
	FreeHterr(herr)
}

// internal use w/ duplication/simplicity traded off
func _err2HTTP(err error) *ErrHTTP {
	if e, ok := err.(*ErrHTTP); ok {
		return e
	}

	e, ok := errors.AsType[*ErrHTTP](err)
	if !ok {
		return nil
	}
	return e
}

// Create ErrHTTP (based on `msg` and `opts`) and write it into HTTP response.
func WriteErrMsg(w http.ResponseWriter, r *http.Request, msg string, opts ...int) {
	var ecode int
	if len(opts) > 0 {
		ecode = opts[0]
	}
	herr := InitErrHTTP(r, errors.New(msg), ecode)
	herr.write(w, r, len(opts) > 1 /*silent*/)
	FreeHterr(herr)
}

// 405 Method Not Allowed, see:
// * https://www.rfc-editor.org/rfc/rfc7231#section-6.5.5
func WriteErr405(w http.ResponseWriter, r *http.Request, methods ...string) {
	w.Header().Set("Allow", strings.Join(methods, ", "))
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
	} else {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
	}
}

// ErrRemoteGetTimeout

func NewErrRemoteGetTimeout(tout time.Duration, renewSize int64) *ErrRemoteGetTimeout {
	return &ErrRemoteGetTimeout{tout: tout, renewSize: renewSize}
}

func (e *ErrRemoteGetTimeout) Error() string {
	return fmt.Sprintf("remote GET timeout: received less than %s in %v (timeout.send_file_time)",
		cos.IEC(e.renewSize, 1), e.tout)
}

func IsErrRemoteGetTimeout(err error) bool {
	_, ok := errors.AsType[*ErrRemoteGetTimeout](err)
	return ok
}

// ErrSlowSendingPeer (intra-cluster receive; compare w/ ErrSlowReadingClient)

func NewErrSlowSendingPeer(err error, tout time.Duration, renewSize int64) *ErrSlowSendingPeer {
	return &ErrSlowSendingPeer{err: err, tout: tout, renewSize: renewSize}
}

func (e *ErrSlowSendingPeer) Error() string {
	return fmt.Sprintf("slow sending peer: read deadline exceeded (transport.rx_timeout window %v, renewal size %s): %v",
		e.tout, cos.IEC(e.renewSize, 1), e.err)
}

func (e *ErrSlowSendingPeer) Unwrap() error { return e.err }

func IsErrSlowSendingPeer(err error) bool {
	_, ok := errors.AsType[*ErrSlowSendingPeer](err)
	return ok
}

// ErrSlowReadingClient

func NewErrSlowReadingClient(err error, tout time.Duration, renewSize int64) *ErrSlowReadingClient {
	return &ErrSlowReadingClient{err: err, tout: tout, renewSize: renewSize}
}

func (e *ErrSlowReadingClient) Error() string {
	return fmt.Sprintf("slow reading client: sent less than %s in %v (timeout.send_file_time): %v",
		cos.IEC(e.renewSize, 1), e.tout, e.err)
}

func (e *ErrSlowReadingClient) Unwrap() error { return e.err }

func IsErrSlowReadingClient(err error) bool {
	_, ok := errors.AsType[*ErrSlowReadingClient](err)
	return ok
}

// ErrReqBodyTooLarge (413)

func (e *ErrReqBodyTooLarge) Error() string {
	if e.size < 0 {
		return fmt.Sprintf("request body exceeds %s limit", cos.IEC(e.limit, 0))
	}
	return fmt.Sprintf("request body size %s exceeds %s limit", cos.IEC(e.size, 0), cos.IEC(e.limit, 0))
}

func IsErrReqBodyTooLarge(err error) bool {
	_, ok := errors.AsType[*ErrReqBodyTooLarge](err)
	return ok
}

// convert http.MaxBytesError (chunked body, see LimitCtrlBody); otherwise, return nil
func reqBodyErr(err error) *ErrReqBodyTooLarge {
	if e, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return &ErrReqBodyTooLarge{size: -1, limit: e.Limit}
	}
	return nil
}
