// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmd/authn/tok"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
)

type bctx struct {
	w http.ResponseWriter
	r *http.Request

	p *proxy

	bck *meta.Bck
	msg *apc.ActMsg

	// URL query: the conventional/slow and
	// the fast alternative tailored exclusively for the datapath
	query url.Values
	dpq   *dpq

	perms apc.AccessAttrs // apc.AceGET, apc.AcePATCH etc.

	// 6 user or caller-provided control flags followed by
	// 2 result flags
	authorized      bool // skip the access check (the caller has already checked access)
	skipBackend     bool // initialize bucket via `bck.InitNoBackend`
	createAIS       bool // create ais bucket on the fly
	dontAddRemote   bool // do not create (ie., add -> BMD) remote bucket on the fly
	dontHeadRemote  bool // do not HEAD remote bucket (to find out whether it exists and/or get properties)
	probeHeadRemote bool // probe remote bucket existence via HEAD, but do not fail the request (e.g., when listing anonymously)

	// out
	isPresent bool // the bucket is confirmed to be present (in the cluster's BMD) // caution wrt mem-pool
	exists    bool // remote bucket is confirmed to exist                          // ditto; httpbckhead
}

////////////////
// ibargsPool //
////////////////

var (
	ibargsPool = sync.Pool{
		New: func() any { return new(bctx) },
	}
	ib0 bctx
)

func allocBctx() *bctx {
	return ibargsPool.Get().(*bctx)
}

func freeBctx(a *bctx) {
	*a = ib0
	ibargsPool.Put(a)
}

//
// lookup and add buckets on the fly
//

// initialize bucket and check access permissions
func (bctx *bctx) init() (int, error) {
	debug.Assert(bctx.bck != nil)
	debug.Assert(bctx.perms != apc.AccessNone || bctx.authorized)

	p := bctx.p
	bck := bctx.bck

	// remote ais aliasing
	if bck.IsRemoteAIS() {
		if p.remaisVersionFixup() {
			if uuid := p.a2u(bck.Ns.UUID); uuid != bck.Ns.UUID {
				// substitute the remote AIS cluster alias with its UUID
				// update both the API's `bck` and original query
				if cmn.Rom.V(5, cos.ModAIS) {
					nlog.Infoln(p.String(), "remais-subst", bck.String(), "query", bck.Ns.UUID, "=>", uuid)
				}
				bck.Ns.UUID = uuid
				bctx.setNamespace()
			}
		}
	}

	if err := bctx.accessSupported(); err != nil {
		return http.StatusMethodNotAllowed, err
	}

	var err error
	if bctx.skipBackend {
		err = bck.InitNoBackend(p.owner.bmd)
	} else {
		err = bck.Init(p.owner.bmd)
	}
	if err != nil {
		if cmn.IsErrBucketNought(err) {
			return http.StatusNotFound, err
		}
		return http.StatusBadRequest, err
	}

	bctx.isPresent = true

	if bctx.authorized {
		return 0, nil
	}
	return bctx.accessAllowed(bck)
}

// returns true when operation requires the 'perm' type access
func (bctx *bctx) _perm(perm apc.AccessAttrs) bool { return (bctx.perms & perm) == perm }

// (compare w/ accessAllowed)
func (bctx *bctx) accessSupported() error {
	if !bctx.bck.IsRemote() {
		return nil
	}

	var op string
	if bctx._perm(apc.AceMoveBucket) {
		op = "rename/move remote bucket"
		goto rerr
	}
	// Cloud bucket: destroy op. not allowed, and not supported yet
	// (have no separate perm for eviction, that's why an extra check)
	if rmb := bctx.bck.IsCloud() && bctx._perm(apc.AceDestroyBucket) && bctx.msg.Action == apc.ActDestroyBck; !rmb {
		return nil
	}
	op = "destroy cloud bucket"
rerr:
	return cmn.NewErrUnsupp(op, bctx.bck.Cname(""))
}

// (compare w/ accessSupported)
func (bctx *bctx) accessAllowed(bck *meta.Bck) (ecode int, err error) {
	err = bctx.p.access(bctx.r, bck, bctx.perms)
	ecode = aceErrToCode(err)
	return ecode, err
}

// initAndTry initializes the bucket (proxy-only, as the filename implies).
// The method _may_:
// - try to add remote bucket to BMD if it doesn't exist (grep "on-the-fly")
// - substitute a remote AIS cluster alias with its UUID in the original query
// NOTE:
// - on error it calls `p.writeErr` and friends, so make sure _not_ to do the same in the caller
func (bctx *bctx) initAndTry() (bck *meta.Bck, err error) {
	var (
		p     = bctx.p
		ecode int
	)
	// 1. init bucket
	bck = bctx.bck
	if ecode, err = bctx.init(); err == nil {
		return bck, nil
	}
	if ecode != http.StatusNotFound {
		werr := tok.NoTokenToHTTP(bctx.r, err)
		// user GET and PUT requests: making a _silent_ exception for assorted error codes
		// (counting them via stats.Inc though)
		if bctx.perms == apc.AceGET || bctx.perms == apc.AcePUT {
			if ecode == http.StatusUnauthorized || ecode == http.StatusForbidden {
				p.writeErr(bctx.w, bctx.r, werr, ecode, Silent)
				return nil, err
			}
		}
		p.writeErr(bctx.w, bctx.r, werr, ecode)
		return nil, err
	}
	// 2. handle two specific errors
	switch {
	case cmn.IsErrBckNotFound(err):
		debug.AssertFunc(func() bool { return bck.IsAIS() })
		if !bctx.createAIS {
			if bctx.perms == apc.AceBckHEAD {
				p.writeErr(bctx.w, bctx.r, err, ecode, Silent)
			} else {
				p.writeErr(bctx.w, bctx.r, err, ecode)
			}
			return nil, err
		}
	case cmn.IsErrRemoteBckNotFound(err):
		debug.AssertFunc(func() bool { return bck.IsRemote() })
		// when remote-bucket lookup is not permitted
		if bctx.dontHeadRemote {
			p.writeErr(bctx.w, bctx.r, err, ecode, Silent)
			return nil, err
		}
	default:
		debug.Func(func() { debug.Assertf(false, "%q: unexpected %v(%d)", bctx.bck.String(), err, ecode) })
		p.writeErr(bctx.w, bctx.r, err, ecode)
		return nil, err
	}

	// 3. create ais bucket _or_ lookup and, *if* confirmed, add remote bucket to the BMD
	// (see also: "on the fly")
	ns := bctx.bck.Ns
	bck, err = bctx.try()
	if err == nil && bctx.bck.IsRemoteAIS() && bctx.bck.Ns != ns {
		// Substitute the remote AIS cluster alias with its UUID in the request.
		bctx.setNamespace()
	}
	return bck, err
}

func (bctx *bctx) setNamespace() {
	ns := bctx.bck.Ns.Uname()
	if bctx.dpq != nil {
		bctx.dpq.bck.namespace = ns
		if bctx.query == nil {
			bctx.query = bctx.r.URL.Query()
		}
	}
	if bctx.query != nil {
		bctx.query.Set(apc.QparamNamespace, ns)
		bctx.r.URL.RawQuery = bctx.query.Encode()
	}
}

func (bctx *bctx) try() (bck *meta.Bck, _ error) {
	p := bctx.p
	bck, ecode, err := bctx._try() // NOTE: shadowing (may get reassigned to BackendBck, if defined)
	switch {
	case err == nil || err == errForwarded:
		return bck, err
	case cmn.IsErrBucketAlreadyExists(err):
		// a separate process may have created the bucket, re-init our in-memory bck obj
		nlog.Infoln(p.String(), err, "- re-initializing bucket")
		errN := bck.Init(p.owner.bmd)
		if errN != nil {
			nlog.Errorf("%s: nested bucket initialization err: %v, %v", p.String(), err, errN)
			p.writeErr(bctx.w, bctx.r, errN)
		}
		return bck, errN
	default:
		werr := tok.NoTokenToHTTP(bctx.r, err)
		if bctx.perms == apc.AceBckHEAD {
			p.writeErr(bctx.w, bctx.r, werr, ecode, Silent)
		} else {
			// likely, apc.AceObjLIST
			p.writeErr(bctx.w, bctx.r, werr, ecode)
		}
		return bck, err
	}
}

//
// methods that are internal to this source
//

func (bctx *bctx) _try() (*meta.Bck, int, error) {
	p := bctx.p
	if err := bctx.bck.Validate(); err != nil {
		return nil, http.StatusBadRequest, err
	}
	const tag = "add-bucket"
	dst, stop := p.forwardCPDest(bctx.w, bctx.r, bctx.msg, tag)
	if stop {
		return nil, 0, errForwarded
	}
	if dst.smap != nil {
		if dst.intra && bctx.redirectsToTarget() {
			return bctx.forwardInitAndTry(dst.smap)
		}
		p._forwardCP(bctx.w, bctx.r, bctx.msg, tag, dst)
		return nil, 0, errForwarded
	}

	bck := bctx.bck
	var (
		action    = apc.ActCreateBck
		remoteHdr http.Header
	)
	if backend := bck.Backend(); backend != nil {
		bck = backend // NOTE: from here on backend
	}
	if bck.IsAIS() {
		if err := p.access(bctx.r, nil /*bck*/, apc.AceCreateBucket); err != nil {
			return bck, aceErrToCode(err), err
		}
		nlog.Warningf("%s: %q doesn't exist, proceeding to create", p, bctx.bck.String())
		return bctx._creadd(bck, nil, action)
	}

	// authorize before remote lookup (first touch)
	if !bctx.authorized {
		debug.Assert(bctx.perms != apc.AccessNone)
		// bck.Init() returns ErrRemoteBckNotFound and leaves Props nil on first touch
		if bctx.bck.Props == nil {
			bargs := bckPropsArgs{bck: bck}
			bctx.bck.Props = bargs.inheritMerge()
		}
		if ecode, err := bctx.accessAllowed(bctx.bck); err != nil {
			return bck, ecode, err
		}
	}

	// lookup remote
	action = apc.ActAddRemoteBck // only if requested via bctx
	remoteHdr, ecode, err := bctx.lookup(bck)
	if err == nil && ecode != http.StatusOK && bck.IsCloud() {
		debug.Assert(ecode == http.StatusNotFound, ecode)
		e := cmn.NewErrRemBckNotFound(bck.Bucket())
		e.CannotCreate()
		err = e
	}
	if err != nil {
		// e.g. sequence: (create ais://@remais/foo; ais put bar ais://@remais/foo) back to back
		if cmn.IsErrRemoteBckNotFound(err) && bck.IsRemoteAIS() && cos.IsValidUUID(bck.Ns.UUID) {
			// retry 3 times with backoff (total time < 1s)
			debug.Assert(!bctx.isPresent)
			for _, sleep := range []time.Duration{cos.PollSleepShort, cos.PollSleepMedium, cos.PollSleepLong} {
				time.Sleep(sleep)
				remoteHdr, ecode, err = bctx.lookup(bck)
				if err == nil {
					break
				}
			}
		}
		if err != nil {
			return nil, ecode, err
		}
	}

	bargs := bckPropsArgs{bck: bck, hdr: remoteHdr}
	bck.Props = bargs.inheritMerge()

	// when explicitly asked _not to_
	bctx.exists = true
	if bctx.dontAddRemote {
		if bck.IsRemoteAIS() {
			var err error
			bck.Props, err = bargs.makeRemote()
			return bck, 0, err
		}
		return bck, 0, nil
	}

	return bctx._creadd(bck, remoteHdr, action)
}

// add/create
func (bctx *bctx) _creadd(bck *meta.Bck, remoteHdr http.Header, action string) (*meta.Bck, int, error) {
	p := bctx.p
	if err := p.createBucket(&apc.ActMsg{Action: action}, bck, remoteHdr); err != nil {
		return bck, crerrStatus(err), err
	}

	// finally, initialize the newly added/created
	if err := bck.Init(p.owner.bmd); err != nil {
		debug.AssertNoErr(err)
		ecode := http.StatusInternalServerError
		return bck, ecode, cmn.NewErrFailedTo(p, "post create-bucket init", bck, err, ecode)
	}

	err := p.onEC(bck)
	return bctx.bck, 0, err // original
}

func (bctx *bctx) lookup(bck *meta.Bck) (hdr http.Header, code int, err error) {
	var (
		q       = url.Values{}
		retried bool
	)
	if bctx.probeHeadRemote {
		q.Set(apc.QparamSilent, "true")
	}
retry:
	hdr, code, err = bctx.p.headRemoteBck(bck.Bucket(), q)

	if (code == http.StatusUnauthorized || code == http.StatusForbidden) && bctx.probeHeadRemote {
		if bctx.dontAddRemote {
			return nil, code, err
		}
		// NOTE: assuming OK
		nlog.Warningf("Proceeding to add remote bucket %s to the BMD after getting err: %v(%d)", bck.String(), err, code)
		nlog.Warningf("Using all cluster defaults for %s property values", bck.String())
		hdr := make(http.Header, 2)
		hdr.Set(apc.HdrBackendProvider, bck.Provider)
		hdr.Set(apc.HdrBucketVerEnabled, "false")
		return hdr, 0, nil
	}

	// NOTE: retrying once (via random target)
	if err != nil && !retried && cos.IsErrClientURLTimeout(err) {
		nlog.Warningf("%s: HEAD(%s) timeout %q - retrying...", bctx.p, bck.String(), errors.Unwrap(err))
		retried = true
		goto retry
	}

	return hdr, code, err
}

//
// forward initAndTry for object and get-batch requests
//

// POST /v1/forward (intra-control only)
type initAndTryMsg struct {
	Bck   meta.Bck        `json:"bck"`
	Perms apc.AccessAttrs `json:"perms"`
}

func (bctx *bctx) redirectsToTarget() bool {
	path := strings.TrimLeft(bctx.r.URL.Path, "/")
	return strings.HasPrefix(path, apc.Version+"/"+apc.Objects+"/") || strings.HasPrefix(path, apc.Version+"/"+apc.ML+"/")
}

// keep the object request at ingress and send only the bucket, permissions, and client credentials
func (bctx *bctx) forwardInitAndTry(smap *smapX) (*meta.Bck, int, error) {
	var (
		p, bck = bctx.p, bctx.bck
		hdr    http.Header
	)
	for _, key := range []string{apc.HdrAuthorization, s3.HeaderSecurityToken} {
		if v := bctx.r.Header.Get(key); v != "" {
			if hdr == nil {
				hdr = make(http.Header, 2)
			}
			hdr.Set(key, v)
		}
	}
	args := allocCargs()
	{
		msg := initAndTryMsg{Bck: *bck, Perms: bctx.perms}
		args.si = smap.Primary
		args.req = cmn.HreqArgs{Method: http.MethodPost, Path: apc.URLPathForward.S, Header: hdr, Body: cos.MustMarshal(&msg)}
		args.timeout = apc.LongTimeout
	}
	res := p.call(args, smap)
	freeCargs(args)
	defer freeCR(res)
	if res.err != nil {
		ecode := res.status
		if ecode == 0 {
			ecode = http.StatusBadGateway
		}
		return nil, ecode, res.err
	}

	// never retry the remote lookup here
	if uuid := res.header.Get(apc.HdrRemAisUUID); uuid != "" && bck.IsRemoteAIS() {
		bck.Ns.UUID = uuid
	}
	if err := bctx.initWithRetry(); err != nil {
		return nil, http.StatusServiceUnavailable, cmn.NewErrFailedTo(p, "post-forward init", bck, err, http.StatusServiceUnavailable)
	}
	ecode, err := bctx.accessAllowed(bck)
	return bck, ecode, err
}

// the primary may have added the bucket but not yet finished distributing the BMD
func (bctx *bctx) initWithRetry() error {
	const sleep = cos.PollSleepShort
	for wait := cmn.Rom.MaxKeepalive(); ; wait -= sleep {
		err := bctx.bck.Init(bctx.p.owner.bmd)
		if err == nil || !cmn.IsErrBucketNought(err) || wait <= 0 {
			return err
		}
		time.Sleep(sleep)
	}
}

// primary: validate the requested permissions before calling bctx.initAndTry
func (p *proxy) handleInitAndTry(w http.ResponseWriter, r *http.Request) {
	var msg initAndTryMsg
	if p.readCtrlJSON(w, r, &msg, cmn.MaxCtrlBodySize) != nil {
		return
	}
	switch msg.Perms {
	case apc.AceGET, apc.AceObjHEAD, apc.AcePUT, apc.AceAPPEND, apc.AceObjDELETE, apc.AceObjUpdate, apc.AcePromote, apc.AccessRW:
	default:
		p.writeErrMsg(w, r, "invalid object permissions", http.StatusBadRequest)
		return
	}
	args := bctx{p: p, w: w, r: r, bck: &msg.Bck, perms: msg.Perms}
	bck, err := args.initAndTry()
	if err != nil {
		return
	}
	if bck.IsRemoteAIS() {
		w.Header().Set(apc.HdrRemAisUUID, bck.Ns.UUID)
	}
	w.WriteHeader(http.StatusNoContent)
}
