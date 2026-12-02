// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
)

const (
	// from https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html
	// "The ETag may or may not be an MD5 digest of the object data. Whether or
	// not it is depends on how the object was created and how it is encrypted..."
	AwsMultipartDelim = "-"

	// Due to import cycle we need to define "x-amz-meta" header here
	// See also:
	// - ais/s3/const.go
	// - https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html#UserMetadata
	AwsHeaderMetaPrefix = "X-Amz-Meta-"
	gcpHeaderMetaPrefix = "X-Goog-Meta-"

	// OCI Object Storage user metadata
	// from: https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/managingobjects.htm
	// User metadata uses the "opc-meta-" prefix (canonicalized to "Opc-Meta-").
	OCIHeaderMetaPrefix = "Opc-Meta-"

	// type code: conditional write lost to a concurrent update (409)
	// (same as S3 error code, see https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html)
	TcodeCondWriteConflict = "ConditionalRequestConflict"
)

// default attempt limit per backend SDK request, including the first
const BackendMaxAttempts = 2

type backendFuncs struct {
	EncodeVersion  func(v any) (version string, isSet bool)
	EncodeETag     func(v any) (etag string, isSet bool) // NOTE: always return unquoted ETag
	EncodeCksum    func(v any) (cksumValue string, isSet bool)
	EncodeMetadata func(metadata map[string]string) (header map[string]string)
	DecodeMetadata func(header http.Header) (metadata map[string]string)
}

// unquote checksum, ETag, and version
// e.g., https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/ETag
func UnquoteCEV(val string) string {
	return strings.Trim(val, "\"")
}

// return a quoted ETag intended for two distinct cases:
// 1) when setting http.Header in the response
// 2) when populating S3 XML responses
func QuoteETag(v string) string {
	if v == "" || v[0] == '"' {
		return v
	}
	debug.AssertFunc(func() bool { return !strings.HasPrefix(v, "W/") }, v) // weak is not expected
	return `"` + v + `"`
}

func MD5ToQuotedETag(md5hash []byte) string { return QuoteETag(hex.EncodeToString(md5hash)) }

// NOTE: hex.DecodeString() won't complain on empty ("") etag - caller must validate
func ETagToMD5(etag string) ([]byte, error) {
	s := UnquoteCEV(etag)
	debug.Assert(s != "")
	return hex.DecodeString(s)
}

// backend-specific encoding/decoding functions
var BackendHelpers = struct {
	Amazon backendFuncs
	Azure  backendFuncs
	Google backendFuncs
	OCI    backendFuncs
}{
	Amazon: backendFuncs{
		EncodeVersion:  awsEncodeVersion,
		EncodeETag:     awsEncodeETag,
		EncodeCksum:    awsEncodeCksum,
		EncodeMetadata: awsEncodeMetadata,
		DecodeMetadata: awsDecodeMetadata,
	},
	Azure: backendFuncs{
		EncodeETag:  azureEncodeETag,
		EncodeCksum: azureEncodeCksum,
	},
	Google: backendFuncs{
		EncodeVersion:  googleEncodeVersion,
		EncodeETag:     _encStrUnquote,
		EncodeCksum:    googleEncodeCksum,
		EncodeMetadata: googleEncodeMetadata,
		DecodeMetadata: googleDecodeMetadata,
	},
	OCI: backendFuncs{
		EncodeVersion:  ociEncodeVersion,
		EncodeETag:     ociEncodeETag,
		EncodeCksum:    ociEncodeCksum,
		EncodeMetadata: ociEncodeMetadata,
		DecodeMetadata: ociDecodeMetadata,
	},
}

func IsS3MultipartEtag(etag string) bool {
	return strings.Contains(UnquoteCEV(etag), AwsMultipartDelim)
}

//
// common
//

func _encValidateUnquote(v any, validator func(string) bool) (string, bool) {
	s, ok := _encValidate(v, validator)
	if !ok {
		return "", false
	}
	return UnquoteCEV(s), true
}

func _encStrUnquote(v any) (string, bool) {
	s, ok := _encStr(v)
	if !ok {
		return "", false
	}
	return UnquoteCEV(s), true
}

func _encValidate(v any, validator func(string) bool) (string, bool) {
	switch x := v.(type) {
	case *string:
		if x == nil || *x == "" {
			return "", false
		}
		if validator != nil && !validator(*x) {
			return "", false
		}
		return *x, true
	case string:
		if x == "" {
			return "", false
		}
		if validator != nil && !validator(x) {
			return "", false
		}
		return x, true
	default:
		debug.FailTypeCast(v)
		return "", false
	}
}

func _encStr(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, x != ""
	default:
		debug.FailTypeCast(v)
		return "", false
	}
}

// AIS-internal keys that AIS itself writes to remote user metadata (e.g., object checksum):
func isAisMeta(k string) bool {
	if l := len(AwsHeaderMetaPrefix); len(k) > l && strings.EqualFold(k[:l], AwsHeaderMetaPrefix) {
		k = k[l:]
	}
	l := len(apc.HdrPrefixAIS)
	return len(k) >= l && strings.EqualFold(k[:l], apc.HdrPrefixAIS)
}

func _encMeta(metadata map[string]string, prefix string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	header := make(map[string]string, len(metadata))
	for k, v := range metadata {
		if isAisMeta(k) {
			continue
		}
		key := http.CanonicalHeaderKey(prefix + k)
		header[key] = v
	}
	return header
}

func _decMeta(header http.Header, prefix string) map[string]string {
	var metadata map[string]string
	for k := range header {
		if strings.HasPrefix(k, prefix) {
			if metadata == nil {
				metadata = make(map[string]string)
			}
			key := strings.TrimPrefix(k, prefix)
			value := header.Get(k)
			metadata[key] = value
		}
	}
	return metadata
}

// AWS

func awsEncodeVersion(v any) (string, bool) {
	return _encValidate(v, func(s string) bool {
		return awsIsVersionSet(&s)
	})
}

func awsIsVersionSet(version *string) bool {
	return version != nil && *version != "" && *version != "null"
}

func awsEncodeETag(v any) (string, bool) {
	return _encValidateUnquote(v, nil)
}

func awsEncodeCksum(v any) (string, bool) {
	value, isSet := _encValidate(v, func(s string) bool {
		return !IsS3MultipartEtag(s) // reject multipart etags
	})
	if !isSet {
		return "", false
	}
	return UnquoteCEV(value), true
}

func awsEncodeMetadata(metadata map[string]string) map[string]string {
	return _encMeta(metadata, AwsHeaderMetaPrefix)
}

func awsDecodeMetadata(header http.Header) map[string]string {
	return _decMeta(header, AwsHeaderMetaPrefix)
}

// Azure

func azureEncodeETag(v any) (string, bool) {
	return _encStrUnquote(v)
}

func azureEncodeCksum(v any) (string, bool) {
	switch x := v.(type) {
	case []byte:
		if len(x) == 0 {
			return "", false
		}
		return hex.EncodeToString(x), true
	default:
		debug.FailTypeCast(v)
		return "", false
	}
}

// Google

func googleEncodeVersion(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, x != ""
	case int64:
		return strconv.FormatInt(x, 10), true
	default:
		debug.FailTypeCast(v)
		return "", false
	}
}

func googleEncodeCksum(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		decoded, err := base64.StdEncoding.DecodeString(x)
		if err != nil {
			return "", false
		}
		return hex.EncodeToString(decoded), true
	case []byte:
		return hex.EncodeToString(x), true
	case uint32:
		// Encode a uint32 as Base64 in big-endian byte order.
		// See: https://cloud.google.com/storage/docs/xml-api/reference-headers#xgooghash.
		b := []byte{byte(x >> 24), byte(x >> 16), byte(x >> 8), byte(x)}
		return base64.StdEncoding.EncodeToString(b), true
	default:
		debug.FailTypeCast(v)
		return "", false
	}
}

// The GCP Go client represents custom metadata as bare key-value pairs.
// AIStore's S3-compatible API exposes the same values via X-Amz-Meta-*.
func googleEncodeMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	userMD := make(map[string]string, len(metadata))
	for k, v := range metadata {
		if !googleIsAisMeta(k) {
			userMD[k] = v
		}
	}
	return _encMeta(userMD, AwsHeaderMetaPrefix)
}

func googleDecodeMetadata(header http.Header) map[string]string {
	metadata := _decMeta(header, AwsHeaderMetaPrefix)
	for k := range metadata {
		if googleIsAisMeta(k) {
			delete(metadata, k)
		}
	}
	return metadata
}

func googleIsAisMeta(k string) bool {
	// AIS checksum keys retain their historical X-Goog-Meta-* names.
	if l := len(gcpHeaderMetaPrefix); len(k) > l && strings.EqualFold(k[:l], gcpHeaderMetaPrefix) {
		k = k[l:]
	}
	return isAisMeta(k)
}

// OCI

func ociEncodeVersion(_ any) (string, bool) {
	return "", false
}

func ociEncodeETag(v any) (string, bool) {
	return _encValidateUnquote(v, nil)
}

func ociEncodeCksum(v any) (string, bool) {
	value, isSet := _encValidate(v, nil)
	if !isSet {
		return "", false
	}
	return UnquoteCEV(value), true
}

func ociEncodeMetadata(metadata map[string]string) map[string]string {
	return _encMeta(metadata, OCIHeaderMetaPrefix)
}

func ociDecodeMetadata(header http.Header) map[string]string {
	return _decMeta(header, OCIHeaderMetaPrefix)
}

//
// misc. helpers
//

// store only non-default values
func IsDefaultContentType(v string) bool {
	return v == "" || v == cos.ContentBinary || v == cos.ContentBinaryS3
}

// close remote (backend) reader; never assert, except double-close
// - tag: string or fmt.Stringer (e.g., *core.LOM)
func CloseRemote(r io.ReadCloser, tag any, verbosity, mod int) {
	err := r.Close()
	if err == nil {
		return
	}
	debug.Assert(!IsReaderClosed(err), tag, err)
	if Rom.V(verbosity, mod) {
		nlog.Warningln(tag, "close remote:", err)
	}
}

//
// no-retry: the caller retries on its own and requires a single attempt
// from the backend (SDK client)
//

type ctxNoRetry struct{}

func WithNoRetry(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	} else if IsNoRetry(ctx) {
		return ctx
	}
	return context.WithValue(ctx, ctxNoRetry{}, true)
}

func IsNoRetry(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxNoRetry{}).(bool)
	return v
}
