// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
)

// Data Path Query parameters (DPQ): performance-motivated alternative to url.Query
// keys are matched literally; unescaping below applies to values
// parsing categories:
//  1. no unescaping (MptPartNo, FltPresence, BinfoWithOrWithoutRemote, et al.): map, as is
//  2. archive (path, mime, regx, mode): struct members; specialized parsing and validation
//  3. bucket (provider, namespace): struct members; namespace unescaped
//  4. system (ptime, pid, uuid, owt, objto): struct members; some unescaped
//  5. CSK/HMAC sign/verify (nonce, Smap version, signature): struct members
//  6. booleans (skipVC, isGFN, dontAddRemote, silent, et al.): struct members
//  7. VersionID and MptUploadID: map, unescaped; reject duplicate and empty
//  8. all the rest: map, unescaped (skip X-Amz-* and _except)
//
// add each new query to one of the non-default categories

const dpqTag = "dpq"

type (
	svgrp struct {
		nonce   uint64 // QparamNonce
		smapVer int64  // QparamSmapVer
		sig     string // QparamSig
	}
	dpq struct {
		m    cos.StrKVs // categories 1, 7, 8 above
		arch struct {
			path, mime, regx, mmode string // QparamArchpath et al. (plus archmode below) - keep as-is
		}
		bck struct {
			provider, namespace string // bucket
		}
		sys struct {
			pid   string // QparamPID
			ptime string // req timestamp at calling/redirecting proxy (QparamUnixTime)
			uuid  string // xaction
			owt   string // object write transaction { OwtPut, ... }
			objto string // uname of the destination object
		}
		sv svgrp

		// boolean fields
		skipVC        bool // QparamSkipVC (skip loading existing object's metadata)
		isGFN         bool // QparamIsGFNRequest
		dontAddRemote bool // QparamDontAddRemote
		silent        bool // QparamSilent
		latestVer     bool // QparamLatestVer
		sync          bool // QparamSync
		system        bool // QparamSystem (allow system buckets)

		// Special use (internal context)
		isS3 bool // frontend S3 API

		// GetBatch apc.ColocLevel
		coloc uint8
	}
)

var _except = map[string]bool{
	apc.QparamDontHeadRemote: false,

	s3.QparamAccessKeyID: false,
	s3.QparamExpires:     false,
	s3.QparamSignature:   false,
	s3.QparamXID:         false,

	// plus, all headers that have s3.HeaderPrefix "X-Amz-"
}

var (
	dpqPool = sync.Pool{
		New: func() any { return &dpq{m: make(cos.StrKVs, iniDpqCap)} },
	}
	dpq0 dpq
)

const (
	iniDpqCap = 8
	maxDpqCap = 100
)

func dpqAlloc() (d *dpq) {
	d = dpqPool.Get().(*dpq)
	return
}

func dpqFree(d *dpq) {
	c := len(d.m)
	m := d.m

	clear(m)
	*d = dpq0
	if c >= max(maxDpqCap-16, iniDpqCap*4) {
		d.m = make(cos.StrKVs, iniDpqCap) // gc & new
	} else {
		d.m = m // reuse
	}
	dpqPool.Put(d)
}

func (dpq *dpq) get(qparam string) string { return dpq.m[qparam] }

func (dpq *dpq) has(qparam string) bool {
	_, ok := dpq.m[qparam]
	return ok
}

func (dpq *dpq) parse(rawQuery string) error {
	var (
		query = rawQuery // r.URL.RawQuery
		iters int
	)
	for query != "" && iters < maxDpqCap {
		var (
			err   error
			value string
			key   = query
		)
		if i := strings.IndexByte(key, '&'); i >= 0 {
			key, query = key[:i], key[i+1:]
		} else {
			query = "" // last iter
		}
		if k, v, ok := _dpqKeqV(key); ok {
			key, value = k, v
		}

		switch key {
		// Bucket fields - special handling
		case apc.QparamProvider:
			dpq.bck.provider = value
		case apc.QparamNamespace:
			dpq.bck.namespace, err = _unescape(value)

		// Archive fields - special parsing likewise
		case apc.QparamArchpath, apc.QparamArchmime, apc.QparamArchregx, apc.QparamArchmode:
			err = dpq._arch(key, value)

		// All boolean fields are struct members
		case apc.QparamSkipVC:
			dpq.skipVC = cos.IsParseBool(value)
		case apc.QparamIsGFNRequest:
			dpq.isGFN = cos.IsParseBool(value)
		case apc.QparamDontAddRemote:
			dpq.dontAddRemote = cos.IsParseBool(value)
		case apc.QparamSilent:
			dpq.silent = cos.IsParseBool(value)
		case apc.QparamLatestVer:
			dpq.latestVer = cos.IsParseBool(value)
		case apc.QparamSync:
			dpq.sync = cos.IsParseBool(value)
		case apc.QparamSystem:
			dpq.system = cos.IsParseBool(value)

		case apc.QparamColoc:
			var coloc uint64
			coloc, err = strconv.ParseUint(value, 10, 8)
			dpq.coloc = uint8(coloc)

		// System fields
		case apc.QparamUnixTime:
			dpq.sys.ptime = value
		case apc.QparamPID:
			dpq.sys.pid = value
		case apc.QparamUUID:
			dpq.sys.uuid = value
		case apc.QparamOWT:
			dpq.sys.owt = value
		case apc.QparamObjTo:
			dpq.sys.objto, err = _unescape(value)

		// sign/verify fields
		case apc.QparamNonce:
			dpq.sv.nonce, err = strconv.ParseUint(value, svNumBase, 64)
		case apc.QparamSmapVer:
			dpq.sv.smapVer, err = strconv.ParseInt(value, svNumBase, 64)
		case apc.QparamSig:
			dpq.sv.sig = value // (base64.RawURLEncoding)

		// Version and upload IDs - unescape; reject duplicate and empty
		case apc.QparamVersionID, apc.QparamMptUploadID:
			if dpq.has(key) {
				return fmt.Errorf("%s: duplicate %s", dpqTag, key)
			}
			var v string
			if v, err = _unescape(value); err == nil {
				if err := apc.ValidateOpaqueID(key, v); err != nil {
					return fmt.Errorf("%s: %w", dpqTag, err)
				}
				dpq.m[key] = v
			}

		// Parameters that don't need unescaping
		case apc.QparamMptUploads, apc.QparamMptPartNo,
			apc.QparamFltPresence, apc.QparamBinfoWithOrWithoutRemote,
			apc.QparamETLName,
			apc.QparamAppendType,
			apc.QparamNewCustom,
			apc.QparamKeepRemote,
			apc.QparamTID:
			dpq.m[key] = value

		// All the rest - skip exceptions; unescape and store in the map
		default:
			if strings.HasPrefix(key, s3.HeaderPrefix) {
				continue
			}
			if _, ok := _except[key]; ok {
				continue
			}

			// e.g., apc.QparamETLTransformArgs (arbitrary JSON encoded via url.Values)
			dpq.m[key], err = _unescape(value)
		}

		// common error return
		if err != nil {
			if errors.Is(err, strconv.ErrSyntax) {
				err = strconv.ErrSyntax
			}
			return fmt.Errorf("%s: '%s=%s', err: %v", dpqTag, key, value, err)
		}
		iters++
	}
	if iters >= maxDpqCap {
		return fmt.Errorf("%s: exceeded maximum number of iterations (%d)", dpqTag, iters)
	}

	return nil
}

func _dpqKeqV(s string) (string, string, bool) {
	if i := strings.IndexByte(s, '='); i > 0 {
		return s[:i], s[i+1:], true
	}
	return s, "", false
}

func _unescape(s string) (string, error) {
	if !strings.ContainsAny(s, "%+") {
		return s, nil
	}
	return url.QueryUnescape(s)
}

//
// archive query
//

// parse & validate - keep existing logic
func (dpq *dpq) _arch(key, val string) (err error) {
	switch key {
	case apc.QparamArchpath:
		dpq.arch.path, err = _unescape(val)
		if err == nil && dpq.arch.path != "" {
			if dpq.arch.path[0] == '/' {
				dpq.arch.path = dpq.arch.path[1:]
			}
			err = cos.ValidateArchpath(dpq.arch.path)
		}
	case apc.QparamArchmime:
		dpq.arch.mime, err = _unescape(val)
	case apc.QparamArchregx:
		dpq.arch.regx, err = _unescape(val)
	case apc.QparamArchmode:
		dpq.arch.mmode, err = archive.ValidateMatchMode(val)
	}
	if err != nil {
		return err
	}
	// either/or
	if dpq.arch.path != "" && dpq.arch.mmode != "" { // (empty arch.regx is fine - is EmptyMatchAny)
		err = fmt.Errorf("%s: archpath=%q (match one) and archregx=%q (match many) are mutually exclusive", dpqTag,
			apc.QparamArchpath, apc.QparamArchregx)
	}
	return err
}

func (dpq *dpq) isArch() bool { return dpq.arch.path != "" || dpq.arch.mmode != "" }

// err & log
func (dpq *dpq) _archstr() string {
	if dpq.arch.path != "" {
		return fmt.Sprintf("(%s=%s)", apc.QparamArchpath, dpq.arch.path)
	}
	return fmt.Sprintf("(%s=%s, %s=%s)", apc.QparamArchregx, dpq.arch.regx, apc.QparamArchmode, dpq.arch.mmode)
}

//
// url.Values => svgrp
//

func svgrpFromQ(q url.Values) (*svgrp, error) {
	const tag = "from-q"
	sig := q.Get(apc.QparamSig)
	if sig == "" {
		return nil, nil
	}
	if len(sig) != sigLen() {
		return nil, fmt.Errorf("%s: invalid signature length: %d", tag, len(sig))
	}

	s := q.Get(apc.QparamNonce)
	nonce, err := strconv.ParseUint(s, svNumBase, 64)
	if err != nil {
		return nil, fmt.Errorf("%s: invalid nonce '%s=%s': %v", tag, apc.QparamNonce, s, err)
	}

	s = q.Get(apc.QparamSmapVer)
	smapVer, err := strconv.ParseInt(s, svNumBase, 64)
	if err != nil {
		return nil, fmt.Errorf("%s: invalid Smap version %q: %v", tag, s, err)
	}
	return &svgrp{nonce: nonce, smapVer: smapVer, sig: sig}, nil
}
