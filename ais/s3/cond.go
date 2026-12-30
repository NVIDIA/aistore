// Package s3 provides Amazon S3 compatibility layer
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
)

// GET and HEAD preconditions: If-Match, If-None-Match, If-Modified-Since, If-Unmodified-Since
// - evaluated against the object's ETag and Last-Modified, read once (see Validators)
// - repeated If-Match / If-None-Match fields are combined into one list (RFC 9110, section 5.3)
// - order and outcomes: RFC 9110, section 13.2.2 (as Amazon S3 does)
// - see also: conditional writes (docs/s3compat.md)

const errPreconditionFailed = "at least one of the preconditions you specified did not hold"

// Last-Modified and (unquoted) ETag, read once per request so that the
// response carries exactly the validators the preconditions were checked against
type Validators struct {
	mtime        time.Time
	LastModified string
	ETag         string
}

func GetValidators(oah OAH) (v Validators) {
	v.LastModified, v.mtime = oah.LastModifiedStr()
	v.ETag = oah.ETag(v.mtime, true /*allow syscall*/)
	return v
}

// fill response validators that were unavailable before reading the object
func (v *Validators) FillMissing(oah OAH) {
	if v.LastModified == "" {
		v.LastModified, v.mtime = oah.LastModifiedStr()
	}
	if v.ETag == "" {
		v.ETag = oah.ETag(v.mtime, false /*allow syscall*/)
	}
}

// parse Last-Modified only when needed (date preconditions)
func (v *Validators) modTime() time.Time {
	if v.mtime.IsZero() && v.LastModified != "" {
		v.mtime, _ = http.ParseTime(v.LastModified)
	}
	return v.mtime
}

func HasReadConds(rhdr http.Header) bool {
	return hdrList(rhdr, cos.HdrIfMatch) != "" || hdrList(rhdr, cos.HdrIfNoneMatch) != "" ||
		rhdr.Get(cos.HdrIfModifiedSince) != "" || rhdr.Get(cos.HdrIfUnmodifiedSince) != ""
}

// Reject a version-specific or conditional object deletion before any object IO.
// Parse decoded query keys too, since dpq only recognizes literal versionId.
func RejectObjDelete(w http.ResponseWriter, r *http.Request) bool {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		WriteErr(w, r, ErrInfo{Err: err, Code: ErrCodeInvalidArgument})
		return true
	}
	if ids, ok := q[QparamVersionID]; ok {
		if len(ids) != 1 {
			err := fmt.Errorf("duplicate %s", QparamVersionID)
			WriteErr(w, r, ErrInfo{Err: err, Code: ErrCodeInvalidArgument})
			return true
		}
		if err := apc.ValidateOpaqueID(QparamVersionID, ids[0]); err != nil {
			WriteErr(w, r, ErrInfo{Err: err, Code: ErrCodeInvalidArgument})
			return true
		}
		err := cmn.NewErrUnsupp(r.Method, "object version deletion")
		WriteErr(w, r, ErrInfo{Err: err, Status: http.StatusNotImplemented})
		return true
	}
	return RejectDeleteConds(w, r)
}

// Reject unsupported delete conditions before any object IO.
func RejectDeleteConds(w http.ResponseWriter, r *http.Request) bool {
	for _, hdr := range []string{
		cos.HdrIfMatch, cos.HdrIfNoneMatch, cos.HdrIfModifiedSince, cos.HdrIfUnmodifiedSince,
		"X-Amz-If-Match-Last-Modified-Time", "X-Amz-If-Match-Size",
	} {
		if _, ok := r.Header[hdr]; ok {
			err := cmn.NewErrUnsupp(r.Method, hdr)
			WriteErr(w, r, ErrInfo{Err: err, Status: http.StatusNotImplemented})
			return true
		}
	}
	return false
}

// ready is false when the outcome depends on a validator unavailable before caching
func EvalColdReadConds(rhdr http.Header, v Validators) (status int, ready bool) {
	status = EvalReadConds(rhdr, v)
	ready = v.hasCondValidator(rhdr, cos.HdrIfMatch, cos.HdrIfUnmodifiedSince) &&
		(status == http.StatusPreconditionFailed || v.hasCondValidator(rhdr, cos.HdrIfNoneMatch, cos.HdrIfModifiedSince))
	return status, ready
}

func (v *Validators) hasCondValidator(rhdr http.Header, etagHdr, dateHdr string) bool {
	if list := hdrList(rhdr, etagHdr); list != "" {
		return list == "*" || v.ETag != ""
	}
	if date := rhdr.Get(dateHdr); date != "" {
		_, err := http.ParseTime(date)
		return err != nil || !v.modTime().IsZero()
	}
	return true
}

// return 0 to proceed, http.StatusPreconditionFailed, or http.StatusNotModified
func EvalReadConds(rhdr http.Header, v Validators) int {
	// 1. If-Match, or else If-Unmodified-Since
	if list := hdrList(rhdr, cos.HdrIfMatch); list != "" {
		if !matchETag(list, v.ETag, false /*weak*/) {
			return http.StatusPreconditionFailed
		}
	} else if s := rhdr.Get(cos.HdrIfUnmodifiedSince); s != "" {
		if since, err := http.ParseTime(s); err == nil {
			if mtime := v.modTime(); !mtime.IsZero() && mtime.Truncate(time.Second).After(since) {
				return http.StatusPreconditionFailed
			}
		}
	}

	// 2. If-None-Match, or else If-Modified-Since
	if list := hdrList(rhdr, cos.HdrIfNoneMatch); list != "" {
		if matchETag(list, v.ETag, true /*weak*/) {
			return http.StatusNotModified
		}
	} else if s := rhdr.Get(cos.HdrIfModifiedSince); s != "" {
		if since, err := http.ParseTime(s); err == nil {
			if mtime := v.modTime(); !mtime.IsZero() && !mtime.Truncate(time.Second).After(since) {
				return http.StatusNotModified
			}
		}
	}
	return 0
}

func PreconditionFailed() ErrInfo {
	return ErrInfo{Err: errors.New(errPreconditionFailed), Status: http.StatusPreconditionFailed, Code: ErrCodePreconditionFailed}
}

// all (non-empty) values of a list-valued header, as one comma-separated list
func hdrList(rhdr http.Header, name string) string {
	vals := rhdr.Values(name)
	switch len(vals) {
	case 0:
		return ""
	case 1:
		return strings.TrimSpace(vals[0])
	}
	l := make([]string, 0, len(vals))
	for _, s := range vals {
		if s = strings.TrimSpace(s); s != "" {
			l = append(l, s)
		}
	}
	return strings.Join(l, ",")
}

// match a comma-separated list of entity tags, or "*", against the object's (unquoted) ETag
// - strong comparison (If-Match): weak tags never match
// - weak comparison (If-None-Match): ignore the W/ prefix
// - commas are valid inside quoted tags - split only outside quotes
// - accept unquoted values as well
func matchETag(list, etag string, weak bool) bool {
	if list == "*" {
		return true // the object exists
	}
	if etag == "" {
		return false
	}
	var (
		quoted bool
		start  int
	)
	for i := 0; i <= len(list); i++ {
		if i < len(list) {
			switch list[i] {
			case '"':
				quoted = !quoted
				continue
			case ',':
				if quoted {
					continue
				}
			default:
				continue
			}
		}
		if _matchTag(strings.TrimSpace(list[start:i]), etag, weak) {
			return true
		}
		start = i + 1
	}
	return false
}

func _matchTag(tag, etag string, weak bool) bool {
	if strings.HasPrefix(tag, "W/") {
		if !weak {
			return false
		}
		tag = tag[2:]
	}
	if l := len(tag); l >= 2 && tag[0] == '"' && tag[l-1] == '"' {
		tag = tag[1 : l-1]
	}
	return tag != "" && tag == etag
}
