// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/transport"

	"golang.org/x/sys/cpu"
)

// Intra-cluster sign/verify using per-node Ed25519 keys.
//
// The request envelope carries the sender ID, Smap version, nonce, and signature
// via redirect query parameters or control-plane headers. The canonical payload
// additionally covers the HTTP method, path, and content length.
// Copy redirects additionally bind the parsed S3 source bucket (not the raw header)
// or the native copy/transform destination (apc.QparamObjTo).
// The nonce carries the signing time (see newNonce); receivers reject signatures
// outside the nonce window (auth.intra_cluster.nonce_window).
//
// TODO:
// - bind the body: object POST action and name (separately in progress)
// - replay within the nonce window: no per-sender nonce tracking
// - chunked bodies: Content-Length -1 is signed as 0 (any length accepted)
// - add canonical query/body coverage; currently, client-controlled redirect inputs are unsigned:
//   * native API: target derives bucket provider and namespace from query (dpq, newBckFromQ)
//   * audit remaining native qparams (etl name, archpath, etc.) and bind authz-relevant ones
//   * S3: bind canonical query (parsed, sans sv qparams, re-encoded)
//   * mixed-version membership: introduce signed-envelope meta-version (nonce kind bits reserved)
// - copy binding (S3 source bucket, native destination) covers client-carried redirects only:
//   * redurl/_verifySigned via newSignerExt/newVerifierExt; the bound value is parsed once
//     on each side (dpq; s3.ParseCopyObjSrc) - never re-parsed from the raw query
// - enforce startup ordering: restarted node must not originate signed traffic before its new Smap entry gets propagated
// - tests: add TestSignVerifyToggleStress and run it in parallel w/ TestSmoke/prefetch/get-batch
// - add rotation, startup, and tampering tests

const (
	svNumBase     = 36  // base for all signed int64/uint64 fields
	svOverheadURL = 160 // pid+utm+vpams+x+u qparams (~145 worst-case)
)

// sign/verify request
type (
	svReq struct {
		r  *http.Request
		h  *htrun
		sb *cos.SB
		// signature (string or bytes) and its context
		sig     []byte // raw
		b64sig  string // base64
		smapVer int64
		nonce   uint64
		// copy redirects: S3 source bucket or native destination uname (see newSignerExt)
		xval string
	}
)

// sign/verify global state
type (
	_sv struct {
		on   bool
		last int64 // last `config.auth.intra_cluster.request_auth` toggle
	}
	svState struct {
		cur atomic.Pointer[_sv]
		_   cpu.CacheLinePad // (isolate)
	}
)

/////////////
// svState //
/////////////

func (h *htrun) toggleSignVerify(enabled bool) {
	h.svs.set(enabled)
}

func (svs *svState) init() {
	now := mono.NanoTime()
	svs.cur.Store(&_sv{
		on:   false,                  // off until cluster-started (at least until)
		last: now - int64(time.Hour), // expired at init time
	})
}

func (svs *svState) set(on bool) {
	debug.AssertFunc(func() bool { return on == cmn.Rom.SignVerifyEnabled() })

	cur := svs.cur.Load()
	if cur.on == on {
		return
	}
	upd := &_sv{
		on:   on,
		last: mono.NanoTime(),
	}
	svs.cur.Store(upd)
}

// signing nonce: wall-clock nanoseconds with the 4 high bits replaced by the nonce kind
// - kind 0: legacy monotonic counter (older signers) - not time-checked
// - kind 1: time-based; checked against the nonce window (see checkNonce)
// - not monotonic: follows the wall clock, including steps (a ratchet would outlast a corrected clock)
// - the 60-bit time wraps every ~36.5 years
const (
	nonceKindShift = 60
	nonceTimeMask  = 1<<nonceKindShift - 1
	nonceKindTime  = 1
)

func newNonce() uint64 {
	return nonceKindTime<<nonceKindShift | uint64(time.Now().UnixNano())&nonceTimeMask
}

// check time-based nonce: |now - nonce| <= nonce window (both directions; mod 2^60)
func checkNonce(nonce uint64) error {
	switch kind := nonce >> nonceKindShift; kind {
	case 0:
		// [backward compatibility] pre-5.3 signers use a monotonic counter
		return nil
	case nonceKindTime:
	default:
		return fmt.Errorf("unsupported nonce kind %d", kind)
	}
	var (
		d = nonceAge(uint64(time.Now().UnixNano()), nonce)
		w = cmn.SignNonceWindow(cmn.GCO.Get())
	)
	if d > w || d < -w {
		return fmt.Errorf("signature outside nonce window: age %v (window %v)", d, w)
	}
	return nil
}

// signed (now - nonce) in 60-bit time space; negative when the nonce is ahead of the local clock
func nonceAge(now, nonce uint64) time.Duration {
	x := (now - nonce) & nonceTimeMask
	return time.Duration(int64(x<<(64-nonceKindShift)) >> (64 - nonceKindShift)) // sign-extend
}

func (svs *svState) sign() bool {
	on := cmn.Rom.SignVerifyEnabled()
	cur := svs.cur.Load()

	// A note on stateful (config <=> htrun.svs) redundancy:
	// - the config.Auth.IntraCluster.RequestAuth expresses desired policy
	// - htrun.svs.cur.on expresses whether and when that policy has been enacted locally

	return (on && cur.on == on) || !svs.graceExpired(cur.last)
}

func (*svState) graceExpired(last int64) bool {
	maxrtt := max(cmn.Rom.CplaneOperation(), 2*time.Second)
	window := cos.ClampDuration(cmn.Rom.MaxKeepalive(), 3*maxrtt, 10*maxrtt)
	debug.Assert(window < time.Hour>>2) // see svs.init()
	return mono.Since(last) > window
}

func (svs *svState) strict() bool {
	on := cmn.Rom.SignVerifyEnabled() // ditto
	cur := svs.cur.Load()

	if !on || cur.on != on {
		return false
	}
	return svs.graceExpired(cur.last)
}

///////////
// svReq //
///////////

func sigLen() int {
	debug.AssertFunc(func() bool { return base64.RawURLEncoding.EncodedLen(cos.NodeSigningSignatureSize) == 86 })
	return 86
}

//
// send-side: sign the redirect with this node's private key
//

func newSigner(r *http.Request, h *htrun, sb *cos.SB, smapVer int64) (sv *svReq) {
	nonce := newNonce()
	sv = &svReq{
		r:       r,
		h:       h,
		sb:      sb,
		smapVer: smapVer,
		nonce:   nonce,
	}
	return
}

// sign a copy redirect, binding its S3 source bucket or native destination (see payload)
// - xval: as parsed by the proxy; compare w/ svBindCopy on the receive side
// - the suffix also distinguishes a copy from an ordinary PUT:
// - (adding or removing the header (or apc.QparamObjTo) invalidates the signature)
// - mixed-version copy requests fail verification; do not fall back
func newSignerExt(r *http.Request, h *htrun, sb *cos.SB, smapVer int64, xval string) (sv *svReq) {
	debug.Assert(xval != "")
	sv = newSigner(r, h, sb, smapVer)
	sv.xval = xval
	return
}

// sv.sig ends up pointing into sb (buildURL/qencode clone it), same as compute().
func (sv *svReq) sign(pid string) {
	debug.Assert(sv.h.nodeKeyPair != nil)

	sv.sb.Reset(sv.bufsizeSV(pid), false /*allow shrink*/) // borrow redurl's sb

	msg := sv.payload(pid)
	raw, err := cos.SignNodeMessage(sv.h.nodeKeyPair.SigningKey, msg)
	debug.AssertNoErr(err)

	// sv.sig points into redurl's sb, same as compute()
	sv.sig = sv.sb.ReserveAppend(sigLen())
	base64.RawURLEncoding.Encode(sv.sig, raw)
}

//
// receive side: verify a signed (svgrp) request from snode
//

func newVerifier(r *http.Request, h *htrun, svgrp *svgrp) (sv *svReq) {
	sv = &svReq{
		r: r,
		h: h,
	}
	if svgrp != nil {
		sv.smapVer = svgrp.smapVer
		sv.nonce = svgrp.nonce
		sv.b64sig = svgrp.sig
	}
	return
}

// verify a copy redirect (see newSignerExt)
func newVerifierExt(r *http.Request, h *htrun, svgrp *svgrp, xval string) (sv *svReq) {
	debug.Assert(xval != "")
	sv = newVerifier(r, h, svgrp)
	sv.xval = xval
	return
}

// return the copy binding of a redirected PUT, or empty (compare w/ proxy callers of newSignerExt)
// - S3: parsed source bucket; unparsable header yields empty (the target then rejects the copy)
// - native: destination as parsed (dpq), never re-parsed from the raw query
func svBindCopy(r *http.Request, dpq *dpq) string {
	if r.Method != http.MethodPut {
		return ""
	}
	if dpq.isS3 {
		src := r.Header.Get(cos.S3HdrObjSrc)
		if src == "" {
			return ""
		}
		bucket, _, _, _ := s3.ParseCopyObjSrc(src) // empty iff error
		return bucket
	}
	return dpq.sys.objto
}

func (sv *svReq) verify(sid string, snode *meta.Snode, smap *smapX) (int, error) {
	const (
		na = http.StatusUnauthorized
	)
	if l := len(sv.b64sig); l != sigLen() {
		if l == 0 {
			return na, fmt.Errorf("missing signature [smapVer %d vs %s]", sv.smapVer, smap.String())
		}
		return na, fmt.Errorf("invalid signature length: %d", l)
	}
	raw, err := base64.RawURLEncoding.DecodeString(sv.b64sig)
	if err != nil {
		return na, fmt.Errorf("invalid signature encoding: %w", err)
	}

	if snode == nil {
		e := fmt.Errorf(fmtNodeNotPresent, sid, smap)
		return na, fmt.Errorf("cannot verify request: %v, smapVer=%d", e, sv.smapVer)
	}
	debug.AssertFunc(func() bool { return snode.ID() == sid })

	if len(snode.VerifyingKey) != cos.NodeSigningPublicKeySize {
		return na, fmt.Errorf("sender %s: no verifying key", snode.StringEx())
	}

	sv.sb = sbAlloc()
	sv.sb.Reset(sv.bufsizeSV(sid), true /*allow shrink*/)
	msg := sv.payload(sid)
	verr := cos.VerifyNodeSignature(snode.VerifyingKey, msg, raw)
	sbFree(sv.sb)

	if verr != nil {
		return na, verr
	}
	if err := checkNonce(sv.nonce); err != nil {
		return na, err
	}
	return 0, nil
}

//
// common signing&verifying helpers
//

// canonical payload: (method, path, pid, smap-ver, content-length, nonce [, copy source or destination])
func (sv *svReq) payload(pid string) []byte {
	const (
		sepa = 0 // strings separator
	)

	r, sb := sv.r, sv.sb

	sb.WriteString(r.Method)
	sb.WriteUint8(sepa)
	sb.WriteString(r.URL.Path)
	sb.WriteUint8(sepa)
	sb.WriteString(pid)
	sb.WriteUint8(sepa)

	var b8 [8]byte
	binary.BigEndian.PutUint64(b8[:], uint64(sv.smapVer))
	sb.WriteBytes(b8[:])
	binary.BigEndian.PutUint64(b8[:], uint64(max(r.ContentLength, 0)))
	sb.WriteBytes(b8[:])
	binary.BigEndian.PutUint64(b8[:], sv.nonce)
	sb.WriteBytes(b8[:])

	// copy redirects only (see newSignerExt); other request payloads stay unchanged
	if sv.xval != "" {
		sb.WriteUint8(sepa)
		sb.WriteString(sv.xval)
	}

	return sb.Bytes()[:sb.Len()]
}

func (sv *svReq) bufsizeSV(pid string) int {
	r := sv.r
	return len(r.Method) + 1 + len(r.URL.Path) + 1 + len(pid) + 1 + 3*cos.SizeofI64 + sigLen() +
		len(sv.xval) + 1
}

func (sv *svReq) buildURL(nodeURL string, now int64) string {
	var (
		h  = sv.h
		r  = sv.r
		sb = sv.sb
	)
	// 1) build the query string while `sv.sig` still points into sb.buf
	q := qAlloc()
	raw := h.qencode(q, now, sv)
	qFree(q)

	// 2) reuse sb for final URL
	size := len(nodeURL) + len(r.URL.Path) + len(r.URL.RawQuery) + len(raw) + 2
	debug.Func(func() { debug.Assert(sb.Cap() >= size, sb.Cap(), " vs ", size) })
	sb.Reset(size, false)

	sb.WriteString(nodeURL)
	sb.WriteString(r.URL.Path)
	sb.WriteUint8('?')

	if r.URL.RawQuery != "" {
		sb.WriteString(r.URL.RawQuery)
		sb.WriteUint8('&')
	}

	sb.WriteString(raw)
	return sb.CloneString()
}

//
// mem-pools
//

var (
	sbPool = sync.Pool{New: func() any { return new(cos.SB) }} // reusable buffers
)

func sbAlloc() *cos.SB  { return sbPool.Get().(*cos.SB) }
func sbFree(sb *cos.SB) { sbPool.Put(sb) }

//
// misc helper - via h.checkIntra (compare with svgrpFromQ())
//

func svgrpFromHdr(hdr http.Header) (*svgrp, error) {
	sig := hdr.Get(apc.HdrSenderSig)
	if sig == "" {
		return nil, nil
	}
	if len(sig) != sigLen() {
		return nil, fmt.Errorf("invalid %s length: %d", apc.HdrSenderSig, len(sig))
	}
	nonce, err := strconv.ParseUint(hdr.Get(apc.HdrSenderNonce), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", apc.HdrSenderNonce, err)
	}
	var smapVer int64
	if v := hdr.Get(apc.HdrSenderSmapVer); v != "" {
		if smapVer, err = strconv.ParseInt(v, 10, 64); err != nil {
			return nil, fmt.Errorf("invalid %s: %w", apc.HdrSenderSmapVer, err)
		}
	}
	return &svgrp{sig: sig, nonce: nonce, smapVer: smapVer}, nil
}

//
// transport subsystem: sign/verify
//

// to separate transport authentication from signed HTTP requests and redirect URLs
// (which use a different canonical payload - see above)
const streamSigDomain = "ais-transport-v1"

// Canonical payload:
// | domain | 0 | trname | 0 | sender-ID | 0 | session-ID | Smap-version | nonce |
// Strings are separated with NUL; integers are fixed-width big-endian.
func _streamPayloadSize(trname, senderID string) int {
	return len(streamSigDomain) + 1 + len(trname) + 1 + len(senderID) + 1 + 3*cos.SizeofI64
}

//
// Tx: sign stream-connect (both stdlib and fasthttp clients)
//

func (t *target) streamSign(trname string, sessID int64) (auth transport.Auth) {
	smap := t.owner.smap.get()
	debug.AssertFunc(func() bool { return smap.isValid() })

	smapVer := smap.version()
	auth.SmapVer = smapVer
	if !t.svs.sign() {
		return
	}

	debug.Assert(t.nodeKeyPair != nil)
	var (
		senderID = t.SID()
		nonce    = newNonce()
		sb       = sbAlloc()
	)

	sb.Reset(_streamPayloadSize(trname, senderID), false /*allow shrink*/)
	msg := _streamPayload(sb, trname, senderID, sessID, smapVer, nonce)

	raw, err := cos.SignNodeMessage(t.nodeKeyPair.SigningKey, msg)
	debug.AssertNoErr(err)
	sbFree(sb)

	auth.Nonce = nonce
	auth.Sig = base64.RawURLEncoding.EncodeToString(raw)
	return
}

//
// Rx: verify stream-connect
//

func (t *target) streamVerify(trname string, sessID int64, senderID string, r *http.Request) error {
	if net := _reqNet(r); net != reqNetCtrl && net != reqNetData {
		return fmt.Errorf("stream %s[%d] from %s: invalid arrival network %s", trname, sessID, senderID, reqNetName(net))
	}

	smap := t.owner.smap.get()
	debug.AssertFunc(func() bool { return smap.isValid() })

	// sender identity and cluster membership are required even while unsigned
	// traffic remains permitted
	snode := smap.GetNode(senderID)
	if snode == nil {
		return fmt.Errorf(fmtNodeNotPresent, senderID, smap)
	}
	debug.AssertFunc(func() bool { return snode.ID() == senderID })

	svgrp, err := svgrpFromHdr(r.Header)
	if err != nil {
		return fmt.Errorf("stream %s[%d] from %s: %w", trname, sessID, senderID, err)
	}

	if svgrp == nil {
		if t.svs.strict() {
			return fmt.Errorf("stream %s[%d] from %s: missing signature (%s)", trname, sessID, senderID, smap.StringEx())
		}
		return nil
	}

	// a present signature is verified regardless
	if len(snode.VerifyingKey) != cos.NodeSigningPublicKeySize {
		return fmt.Errorf("stream sender %s: no verifying key", snode.StringEx())
	}

	raw, err := base64.RawURLEncoding.DecodeString(svgrp.sig)
	if err != nil {
		return fmt.Errorf("stream %s[%d] from %s: invalid signature encoding: %w", trname, sessID, senderID, err)
	}
	debug.Assert(len(raw) == cos.NodeSigningSignatureSize)

	sb := sbAlloc()
	sb.Reset(_streamPayloadSize(trname, senderID), false /*allow shrink*/)
	msg := _streamPayload(sb, trname, senderID, sessID, svgrp.smapVer, svgrp.nonce)
	err = cos.VerifyNodeSignature(snode.VerifyingKey, msg, raw)
	sbFree(sb)

	if err != nil {
		return fmt.Errorf("stream %s[%d] from %s: %w", trname, sessID, senderID, err)
	}
	if err := checkNonce(svgrp.nonce); err != nil {
		return fmt.Errorf("stream %s[%d] from %s: %w", trname, sessID, senderID, err)
	}
	return nil
}

func _streamPayload(sb *cos.SB, trname, senderID string, sessID, smapVer int64, nonce uint64) []byte {
	const (
		stringSepa = uint8(0)
	)
	sb.WriteString(streamSigDomain)
	sb.WriteUint8(stringSepa)
	sb.WriteString(trname)
	sb.WriteUint8(stringSepa)
	sb.WriteString(senderID)
	sb.WriteUint8(stringSepa)

	var b8 [8]byte
	binary.BigEndian.PutUint64(b8[:], uint64(sessID))
	sb.WriteBytes(b8[:])
	binary.BigEndian.PutUint64(b8[:], uint64(smapVer))
	sb.WriteBytes(b8[:])
	binary.BigEndian.PutUint64(b8[:], nonce)
	sb.WriteBytes(b8[:])

	return sb.Bytes()[:sb.Len()]
}
