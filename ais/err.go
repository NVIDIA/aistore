// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/core/meta"
)

type cieCode int

// cluster integrity error codes; keep values stable (logs, HTTP errors, troubleshooting docs)
const (
	cieMetadataUUID        cieCode = 10
	ciePrimarySmapConflict cieCode = 20
	cieTargetSmapUUID      cieCode = 30
	cieBmdUUID             cieCode = 40
	cieSmapUUIDRecv        cieCode = 50
	cieBmdUUIDSplit        cieCode = 60
	cieBmdUUIDMajority     cieCode = 70
	cieSmapUUIDJoin        cieCode = 80
	cieMetasyncSmap        cieCode = 90
	cieSmapBackupUUID      cieCode = 100
	cieConfigUUID          cieCode = 110
)

const ciePrefix = "cluster integrity error cie#"

func ciError(code cieCode) string {
	return fmt.Sprintf(cmn.FmtErrIntegrity, ciePrefix, code, cmn.GitHubHome)
}

// common error formats
const (
	fmtErrInsuffMpaths1 = "%s: not enough mountpaths (%d) to configure %s as %d-way mirror"
	fmtErrInsuffMpaths2 = "%s: not enough mountpaths (%d) to replicate %s (configured) %d times"
	fmtErrInvaldAction  = "invalid action %q (expected one of %v)"
	fmtUnknownQue       = "unexpected query [what=%s]"
	fmtNested           = "%s: nested (%v): failed to %s %q: %v"
	fmtOutside          = "%s is present (vs requested 'flt-outside'(%d))"
	fmtFailedRejoin     = "%s failed to rejoin cluster: %v(%d)"

	fmtNodeNotPresent = "node %s not present in %s"   // compare w/ errNodeNotFound
	fmtSelfNotPresent = "%s (self) not present in %s" // compare w/ errSelfNotFound

	fmtErrInvIntraObj = "%s: intra-cluster %s(obj) failed sender validation (remaddr: %s, err: %v)"
)

// private rejection codes
const (
	tcodePrimaryConflict = "ErrPrimaryConflict"
	tcodeKaliveRejected  = "ErrKaliveRejected"
	tcodeJoinRejected    = "ErrJoinRejected"   // the joining node must fix its request (e.g., placement weight)
	tcodeJoinUnresolved  = "ErrJoinUnresolved" // the joining node's public hostname does not resolve (yet)
	tcodeNotReadyToJoin  = "ErrNotReadyToJoin" // force-join destination is not ready yet or has rebalance enabled
	tcodeNotFound        = "ErrNotFound"       // cos.ErrNotFound
)

// error types
type (
	errTgtBmdUUIDDiffer struct{ detail string } // BMD & its uuid
	errPrxBmdUUIDDiffer struct{ detail string }
	errBmdUUIDSplit     struct{ detail string }
	errSmapUUIDDiffer   struct{ detail string } // ditto Smap
	errNodeNotFound     struct {
		si   *meta.Snode // self
		smap *smapX
		msg  string
		id   string
	}
	errSelfNotFound struct {
		si   *meta.Snode
		smap *smapX
		act  string
	}
	errNotEnoughTargets struct {
		si       *meta.Snode
		smap     *smapX
		required int // should at least contain
	}
	errDowngrade struct {
		si       *meta.Snode
		from, to string
	}
	errNodeVersDiffer struct {
		si     *meta.Snode // self
		action string
		differ []string // "<node>(<version>)"
	}
	errNotPrimary struct {
		si     *meta.Snode
		smap   *smapX
		detail string
	}
	errNoUnregister struct {
		action string
	}
	errInvIntraControl struct {
		si         *meta.Snode // self
		sname, sid string      // sender
	}
)

var (
	errRebalanceDisabled = errors.New("rebalance is disabled")
	errForwarded         = errors.New("forwarded")
	errFastKalive        = errors.New("cannot fast-keepalive")
	errKaliveRejected    = errors.New(tcodeKaliveRejected)

	// sentinel - do not wrap; compare w/ errInvIntraControl
	errNotIntraControl = errors.New("not an intra-control request")

	errDirectTargetAccess = errors.New("direct target access denied") // expecting regular redirect
)

// BMD uuid errs
var errNoBMD = errors.New("no bucket metadata")

// HEAD(object) without `props` (gateway, direct target access)
func errHeadNoProps(node fmt.Stringer) error {
	const tip = "use Go api.HeadObjectV2, Python SDK v2.0+, or a current CLI"
	return fmt.Errorf("%s: HEAD(object) v2 requires the %q query parameter\n"+
		"Note: HEAD(object) v1 was deprecated in v4.2 and is not supported since v5.3 - %s", node, apc.QparamHeadProps, tip)
}

func newErrPrimaryConflict(r *http.Request, self, sname string) *cmn.ErrHTTP {
	herr := cmn.NewErrHTTP(r, fmt.Errorf("%s and %s both claim to be primary", self, sname), http.StatusConflict)
	herr.TypeCode = tcodePrimaryConflict
	return herr
}

func isErrPrimaryConflict(err error) bool {
	herr := cmn.AsErrHTTP(err)
	return herr != nil && herr.Status == http.StatusConflict && herr.TypeCode == tcodePrimaryConflict
}

// recognize admission failure separately from an unreachable primary
func isErrKaliveRejected(err error) bool {
	herr := cmn.AsErrHTTP(err)
	return herr != nil && herr.Status == http.StatusConflict && herr.TypeCode == tcodeKaliveRejected
}

// reject join outright: retrying with the same request won't help
func newErrJoinRejected(r *http.Request, err error) *cmn.ErrHTTP {
	herr := cmn.NewErrHTTP(r, err, http.StatusBadRequest)
	herr.TypeCode = tcodeJoinRejected
	return herr
}

func isErrJoinRejected(err error) bool {
	herr := cmn.AsErrHTTP(err)
	return herr != nil && herr.Status == http.StatusBadRequest && herr.TypeCode == tcodeJoinRejected
}

// reject join for now: the joining node may retry
func newErrJoinUnresolved(r *http.Request, err error) *cmn.ErrHTTP {
	herr := cmn.NewErrHTTP(r, err, http.StatusBadRequest)
	herr.TypeCode = tcodeJoinUnresolved
	return herr
}

func isErrJoinUnresolved(err error) bool {
	herr := cmn.AsErrHTTP(err)
	return herr != nil && herr.Status == http.StatusBadRequest && herr.TypeCode == tcodeJoinUnresolved
}

func newErrNotReadyToJoin(r *http.Request, err error) *cmn.ErrHTTP {
	herr := cmn.NewErrHTTP(r, err, http.StatusBadRequest)
	herr.TypeCode = tcodeNotReadyToJoin
	return herr
}

func isErrNotReadyToJoin(err error) bool {
	herr := cmn.AsErrHTTP(err)
	return herr != nil && herr.Status == http.StatusBadRequest && herr.TypeCode == tcodeNotReadyToJoin
}

func (e *errTgtBmdUUIDDiffer) Error() string { return e.detail }
func (e *errBmdUUIDSplit) Error() string     { return e.detail }
func (e *errPrxBmdUUIDDiffer) Error() string { return e.detail }
func (e *errSmapUUIDDiffer) Error() string   { return e.detail }

func (e *errNodeNotFound) Error() string {
	err := fmt.Errorf(fmtNodeNotPresent, e.id, e.smap)
	return fmt.Sprintf("%s: %s %v", e.si, e.msg, err)
}

func (e *errSelfNotFound) Error() string {
	err := fmt.Errorf(fmtSelfNotPresent, e.si, e.smap)
	return fmt.Sprintf("failed to %s: %v", e.act, err)
}

/////////////////////
// errNoUnregister //
/////////////////////

func (e *errNoUnregister) Error() string { return e.action }

func isErrNoUnregister(err error) (ok bool) {
	_, ok = err.(*errNoUnregister)
	return
}

//////////////////
// errDowngrade //
//////////////////

func newErrDowngrade(si *meta.Snode, from, to string) *errDowngrade {
	return &errDowngrade{si, from, to}
}

func (e *errDowngrade) Error() string {
	return fmt.Sprintf("%s: attempt to downgrade %s to %s", e.si, e.from, e.to)
}

func (e *errNodeVersDiffer) Error() string {
	return fmt.Sprintf("%s: cannot %s: node versions differ %v (have: %s) - complete the upgrade",
		e.si, e.action, e.differ, cmn.VersionAIStore)
}

func isErrDowngrade(err error) bool {
	if _, ok := err.(*errDowngrade); ok {
		return true
	}
	var erd *errDowngrade
	return errors.As(err, &erd)
}

/////////////////////////
// errNotEnoughTargets //
/////////////////////////

func (e *errNotEnoughTargets) Error() string {
	return fmt.Sprintf("%s: not enough targets: %s, need %d, have %d",
		e.si, e.smap, e.required, e.smap.CountActiveTs())
}

///////////////////
// errNotPrimary //
///////////////////

func newErrNotPrimary(si *meta.Snode, smap *smapX, detail ...string) *errNotPrimary {
	if len(detail) == 0 {
		return &errNotPrimary{si, smap, ""}
	}
	return &errNotPrimary{si, smap, detail[0]}
}

func (e *errNotPrimary) Error() string {
	var present, detail string
	if !e.smap.isPresent(e.si) {
		present = "not present in the "
	}
	if e.detail != "" {
		detail = ": " + e.detail
	}
	return fmt.Sprintf("%s is not primary [%s%s]%s", e.si, present, e.smap.StringEx(), detail)
}

////////////////////////
// errInvIntraControl //
////////////////////////

func (e *errInvIntraControl) Error() string {
	return fmt.Sprintf("%s: invalid intra-cluster request from [name=%q, id=%q]", e.si, e.sname, e.sid)
}
