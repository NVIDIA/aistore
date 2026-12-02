// Package s3 provides Amazon S3 compatibility layer
/*
 * SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/memsys"
)

const ErrPrefix = "aws-error"

// assorted popular codes
const (
	NoSuchKey    = "NoSuchKey"
	NoSuchBucket = "NoSuchBucket"
	NoSuchUpload = "NoSuchUpload"
)

const (
	ErrCodeAccessDenied    = "AccessDenied"    // 403 (S3 has no 401)
	ErrCodeInvalidArgument = "InvalidArgument" // 400 (malformed query)
	ErrCodeInvalidRequest  = "InvalidRequest"  // catch-all
	ErrCodeNotImplemented  = "NotImplemented"  // 501

	ErrCodePreconditionFailed = "PreconditionFailed" // 412
)

// See https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html
// e.g. XML:
// <Error>
// <Code>NoSuchKey</Code>
// <Message>The resource you requested does not exist</Message>
// <Resource>/mybucket/myfoto.jpg</Resource>
// <RequestId>4442587FB7D0A2F9</RequestId>
// </Error>
type Error struct {
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	Resource  string `xml:"Resource"`
	RequestID string `xml:"RequestId"`
}

// NOTE: deleting a nonexistent object ------------------------------------------
//
// AIStore does not emulate S3's silent-success delete semantics. In AIS,
// deleting a missing object is reported as "not found" - with a single exception:
// when the bucket has an S3 backend. This does not violate HTTP idempotency:
// a repeated DELETE still has the same intended effect on server state,
// even though the response differs.
//
// When the bucket does have an S3 backend and the object is missing,
// we return whatever the backend gives us - which, for S3, is 204 (no error).
//
// Apart from this single exception, returning an error on delete of a nonexistent
// object is an intentional semantic choice for consistency with the rest of AIS.

// auxiliary structure to assist producing s3-compat error
type ErrInfo struct {
	Err    error
	Status int
	Code   string
}

func (e *Error) mustMarshal(sgl *memsys.SGL) {
	sgl.Write([]byte(xml.Header))
	err := xml.NewEncoder(sgl).Encode(e)
	debug.AssertNoErr(err)
}

// with user-friendly tip
func WriteMptErr(w http.ResponseWriter, r *http.Request, err error, ecode int, lom *core.LOM, uploadID string) {
	if ecode == 0 {
		ecode = http.StatusBadRequest
	}

	if isErrNoSuchUpload(err) {
		// For NoSuchUpload, suggest listing uploads in bucket
		bucketCname := aisToS3Path(lom.Bck().Cname(""))
		err = fmt.Errorf("%w\nList uploads in %s to see available upload IDs", err, bucketCname)
	} else {
		// For other errors, provide abort information
		objectPath := aisToS3Path(lom.Cname())
		err = fmt.Errorf("%w (Use upload ID %q on %s to abort)", err, uploadID, objectPath)
	}

	WriteErr(w, r, ErrInfo{Err: err, Status: ecode})
}

// aisToS3Path converts ais:// scheme to s3:// scheme
func aisToS3Path(path string) string {
	return strings.Replace(path, apc.AISScheme+apc.BckProviderSeparator, apc.S3Scheme+apc.BckProviderSeparator, 1)
}

func WriteErr(w http.ResponseWriter, r *http.Request, errInfo ErrInfo) {
	var (
		err       = errInfo.Err // in error
		out       Error         // out error
		in        *cmn.ErrHTTP
		errName   *cmn.ErrBckNameConflict
		errUnsupp *cmn.ErrUnsupp
		ok        bool
		allocated bool
	)
	debug.Assert(err != nil)

	if in, ok = err.(*cmn.ErrHTTP); !ok {
		in = cmn.InitErrHTTP(r, err, errInfo.Status)
		allocated = true
		if wrapped := cmn.AsErrHTTP(err); wrapped != nil {
			// Keep the wrapper's message (including multipart hints) and the wire error's identity.
			in.TypeCode = wrapped.TypeCode
			if wrapped.Status != 0 {
				in.Status = wrapped.Status
			}
		}
	}
	out.Message = in.Message
	switch {
	case errInfo.Code != "":
		out.Code = errInfo.Code
	case cmn.IsErrBucketAlreadyExists(err):
		out.Code = "BucketAlreadyExists"
	case cmn.IsErrBckNotFound(err):
		out.Code = NoSuchBucket
	case errors.As(err, &errName): // see also: cmn.IsErrBckNameConflict(err)
		if errName.Creating {
			out.Code = "BucketAlreadyExists"
			in.Status = http.StatusConflict
		} else {
			out.Code = "AmbiguousBucketName"
			in.Status = http.StatusNotFound
		}
	case isErrNoSuchUpload(err):
		out.Code = NoSuchUpload
	case in.Status == http.StatusNotImplemented && errors.As(err, &errUnsupp):
		out.Code = ErrCodeNotImplemented
	case in.Status == http.StatusPreconditionFailed:
		out.Code = ErrCodePreconditionFailed
	case in.TypeCode != "":
		out.Code = in.TypeCode
	default:
		l := len(ErrPrefix)
		// e.g. "aws-error[NotFound: blah]" as per backend/aws.go _awsErr() formatting
		if strings.HasPrefix(out.Message, ErrPrefix) {
			if i := strings.Index(out.Message[l+1:], ":"); i > 4 {
				code := out.Message[l+1 : l+i+1]
				if cos.IsAlphaNice(code) && code[0] >= 'A' && code[0] <= 'Z' {
					out.Code = code
				}
			}
		}
	}
	sgl := memsys.PageMM().NewSGL(0)
	out.mustMarshal(sgl)

	w.Header().Set(cos.HdrContentType, cos.ContentXML)
	w.Header().Set(cos.HdrContentTypeOptions, "nosniff")

	w.WriteHeader(in.Status)
	sgl.WriteTo2(w)
	sgl.Free()
	if allocated {
		cmn.FreeHterr(in)
	}
}

type errNoSuchUpload struct {
	err      error
	uploadID string
}

func NewErrNoSuchUpload(uploadID string, err error) error {
	return &errNoSuchUpload{uploadID: uploadID, err: err}
}

func (e *errNoSuchUpload) Error() string {
	if e.err == nil {
		return fmt.Sprintf("upload %q not found", e.uploadID)
	}
	return fmt.Sprintf("upload %q not found [err: %v]", e.uploadID, e.err)
}

func isErrNoSuchUpload(err error) bool {
	if _, ok := err.(*errNoSuchUpload); ok {
		return true
	}
	var errMpt *errNoSuchUpload
	return errors.As(err, &errMpt)
}
