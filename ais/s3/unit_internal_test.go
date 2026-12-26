// Package s3 provides Amazon S3 compatibility layer.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3 //nolint:testpackage // internal unit tests

import (
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools/tassert"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestS3(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "S3 Suite")
}

//
// err ----------------------------------------------------------------------
//

func TestMultipartWrappedHTTPError(t *testing.T) {
	for _, tc := range []struct {
		name, code, want string
		status           int
	}{
		{"conflict", cmn.TcodeCondWriteConflict, cmn.TcodeCondWriteConflict, http.StatusConflict},
		{"precondition", "ErrFailedTo", "PreconditionFailed", http.StatusPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := cmn.NewErrHTTP(nil, errors.New("native OCI rejected write"), tc.status)
			original.TypeCode = tc.code
			lom := &core.LOM{ObjName: "manifest"}
			lom.Bck().Name, lom.Bck().Provider = "bucket", apc.OCI
			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/s3/bucket/manifest?uploadId=upload", http.NoBody)
			WriteMptErr(w, req, original, tc.status, lom, "upload")
			var response Error
			if err := xml.Unmarshal(w.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || response.Code != tc.want {
				t.Fatalf("status=%d code=%q, want %d/%s", w.Code, response.Code, tc.status, tc.want)
			}
			if !strings.Contains(response.Message, "native OCI rejected write") || !strings.Contains(response.Message, `Use upload ID "upload"`) {
				t.Fatalf("lost original error or multipart cleanup hint: %q", response.Message)
			}
			if original.Message != "native OCI rejected write" || original.TypeCode != tc.code || original.Status != tc.status {
				t.Fatalf("error serialization mutated original: %+v", original)
			}
		})
	}
}

func TestWrappedHTTPErrorStatus(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		status, wrapped, want int
	}{
		{"outer-only", http.StatusConflict, 0, http.StatusConflict},
		{"wrapped-only", 0, http.StatusConflict, http.StatusConflict},
		{"wrapped-overrides", http.StatusBadRequest, http.StatusConflict, http.StatusConflict},
		{"both-zero", 0, 0, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := &cmn.ErrHTTP{Status: tc.wrapped, TypeCode: cmn.TcodeCondWriteConflict, Message: "native OCI rejected write"}
			err := fmt.Errorf("multipart completion: %w", original)
			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/s3/bucket/manifest", http.NoBody)
			WriteErr(w, req, ErrInfo{Err: err, Status: tc.status})
			var response Error
			if err := xml.Unmarshal(w.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.want || response.Code != original.TypeCode {
				t.Fatalf("status=%d code=%q, want %d/%s", w.Code, response.Code, tc.want, original.TypeCode)
			}
			if response.Message != err.Error() {
				t.Fatalf("lost wrapper message: %q, want %q", response.Message, err.Error())
			}
			if original.Status != tc.wrapped {
				t.Fatalf("error serialization mutated original status: %d, want %d", original.Status, tc.wrapped)
			}
		})
	}
}

//
// presigned ----------------------------------------------------------------
//

var _ = Describe("Presigned", func() {
	It("rejects SigV4 without a region", func() {
		q := url.Values{HeaderCredentials: {"key/20260803//s3/aws4_request"}}
		_, err := NewPresignedReq(&http.Request{Header: http.Header{}}, nil, nil, q, "us-east-1")
		Expect(err).To(HaveOccurred())
	})

	DescribeTable("NewPresignedReq", func(signed, configured string, shouldFail bool) {
		q := url.Values{}
		if signed != "" {
			q.Set(HeaderCredentials, "key/20260803/"+signed+"/s3/aws4_request")
		}
		_, err := NewPresignedReq(&http.Request{Header: http.Header{}}, nil, nil, q, configured)
		Expect(err != nil).To(Equal(shouldFail))
	},
		Entry("matching", "us-east-1", "us-east-1", false),
		Entry("host hijack", "us-east-1@attacker.com?", "us-east-1", true),
		Entry("unsigned fallback", "", "us-east-1", false),
	)

	Describe("makeS3URL", func() {
		DescribeTable("virtualHostedRequestStyle", func(region, bucketName, objName, query string) {
			got, err := makeS3URL(virtualHostedRequestStyle, region, bucketName, objName, query)
			Expect(err).ToNot(HaveOccurred())
			expected := fmt.Sprintf("https://%s.s3.%s.amazonaws.com/%s?%s", bucketName, region, objName, query)
			Expect(got).To(Equal(expected))
		},
			Entry("empty query", "us-west-1", "bucket", "object", ""),
			Entry("with query", "us-west-1", "bucket", "object", "&key=value"),
		)

		DescribeTable("pathRequestStyle", func(region, bucketName, objName, query string) {
			got, err := makeS3URL(pathRequestStyle, region, bucketName, objName, query)
			Expect(err).ToNot(HaveOccurred())
			expected := fmt.Sprintf("https://s3.%s.amazonaws.com/%s/%s?%s", region, bucketName, objName, query)
			Expect(got).To(Equal(expected))
		},
			Entry("empty query", "us-west-1", "bucket", "object", ""),
			Entry("with query", "us-west-1", "bucket", "object", "&key=value"),
		)

		It("should return error if request style is not recognized", func() {
			_, err := makeS3URL("something", "us-west-1", "bucket", "object", "&key=value")
			Expect(err).To(HaveOccurred())
		})

		It("escapes object names", func() {
			const objName = "dir/object?#100% done"
			got, err := makeS3URL(virtualHostedRequestStyle, "us-west-1", "bucket", objName, "key=value")
			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(Equal("https://bucket.s3.us-west-1.amazonaws.com/dir/object%3F%23100%25%20done?key=value"))

			got, err = makeS3URL(pathRequestStyle, "us-west-1", "bucket", objName, "key=value")
			Expect(err).ToNot(HaveOccurred())
			Expect(got).To(Equal("https://s3.us-west-1.amazonaws.com/bucket/dir/object%3F%23100%25%20done?key=value"))
		})
	})
})

//
// aws-chunked --------------------------------------------------------------
//

func TestAwsChunkedSingleChunk(t *testing.T) {
	// 0x1e = 30 bytes
	body := "1e;chunk-signature=abc123\r\n" +
		"this is a file with some text\n" +
		"\r\n" +
		"0;chunk-signature=def456\r\n" +
		"\r\n"

	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "30")
	tassert.Fatalf(t, IsAwsChunked(r), "expected IsAwsChunked true")

	HandleAwsChunked(r)
	tassert.Fatalf(t, r.ContentLength == 30, "expected ContentLength 30, got %d", r.ContentLength)

	data, err := io.ReadAll(r.Body)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "this is a file with some text\n",
		"expected decoded payload, got %q", string(data))
}

func TestAwsChunkedMultipleChunks(t *testing.T) {
	body := "5;chunk-signature=sig1\r\n" +
		"Hello" +
		"\r\n" +
		"6;chunk-signature=sig2\r\n" +
		" World" +
		"\r\n" +
		"0;chunk-signature=sig3\r\n" +
		"\r\n"

	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "11")
	HandleAwsChunked(r)

	data, err := io.ReadAll(r.Body)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "Hello World",
		"expected 'Hello World', got %q", string(data))
}

func TestAwsChunkedUnsigned(t *testing.T) {
	// unsigned variant: no ";chunk-signature=..." extension
	body := "3\r\n" +
		"foo" +
		"\r\n" +
		"3\r\n" +
		"bar" +
		"\r\n" +
		"0\r\n" +
		"\r\n"

	r := newChunkedRequest(body, "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "6")
	tassert.Fatalf(t, IsAwsChunked(r), "expected IsAwsChunked true")
	HandleAwsChunked(r)

	data, err := io.ReadAll(r.Body)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "foobar",
		"expected 'foobar', got %q", string(data))
}

func TestAwsChunkedEmptyPayload(t *testing.T) {
	body := "0;chunk-signature=sig\r\n" +
		"\r\n"

	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "0")
	HandleAwsChunked(r)

	data, err := io.ReadAll(r.Body)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(data) == 0, "expected empty payload, got %d bytes", len(data))
}

func TestAwsChunkedWithTrailers(t *testing.T) {
	body := "5;chunk-signature=sig1\r\n" +
		"hello" +
		"\r\n" +
		"0;chunk-signature=sig2\r\n" +
		"x-amz-checksum-crc32:abcd\r\n" +
		"x-amz-trailer-signature:efgh\r\n" +
		"\r\n"

	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", "5")
	HandleAwsChunked(r)

	data, err := io.ReadAll(r.Body)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "hello",
		"expected 'hello', got %q", string(data))
}

func TestAwsChunkedNoOp(t *testing.T) {
	r := &http.Request{
		Header: make(http.Header),
		Body:   io.NopCloser(strings.NewReader("plain data")),
	}
	r.Header.Set(cos.S3HdrContentSHA256, cos.S3UnsignedPayload)
	r.ContentLength = 10

	tassert.Fatalf(t, !IsAwsChunked(r), "expected IsAwsChunked false for UNSIGNED-PAYLOAD")
	tassert.Fatalf(t, r.ContentLength == 10, "ContentLength should not change")

	data, err := io.ReadAll(r.Body)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == "plain data", "body should be unmodified")
}

func TestAwsChunkedResetsContentSHA256(t *testing.T) {
	body := "0;chunk-signature=sig\r\n\r\n"
	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "0")
	HandleAwsChunked(r)

	sha := r.Header.Get(cos.S3HdrContentSHA256)
	tassert.Fatalf(t, sha == cos.S3UnsignedPayload,
		"expected header reset to %q, got %q", cos.S3UnsignedPayload, sha)
}

// TestAwsChunkedHeaderAcrossRefill places the chunk header so it straddles the
// 4 KiB buffer boundary, forcing nextChunk to refill mid-header-parse.
func TestAwsChunkedHeaderAcrossRefill(t *testing.T) {
	const bufSize = AwsChunkBufSize // 4096

	// First chunk: payload sized so that the second chunk's header starts
	// near the end of the first buffer fill and its '\n' lands after refill.
	//
	// Layout in the stream:
	//   [header1]  "a;chunk-signature=sig1\r\n"  (24 bytes)
	//   [data1]    10 bytes of 'A'
	//   [sep1]     "\r\n"                         (2 bytes)
	//   [padding]  fill up to bufSize-3 so the second header starts 3 bytes
	//              before the buffer boundary — "a;" fits, but the rest needs refill.
	//
	// We achieve this by making data1 large enough:
	//   24 + len(data1) + 2 = bufSize - 3
	//   len(data1) = bufSize - 29
	payloadLen := bufSize - 29
	payload := strings.Repeat("A", payloadLen)

	header2 := "5;chunk-signature=sig2\r\n"
	data2 := "Hello"
	terminator := "0;chunk-signature=sig3\r\n\r\n"

	body := fmt.Sprintf("%x;chunk-signature=sig1\r\n", payloadLen) +
		payload + "\r\n" +
		header2 + data2 + "\r\n" +
		terminator

	totalDecoded := strconv.Itoa(payloadLen + 5)
	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", totalDecoded)
	HandleAwsChunked(r)

	data, err := io.ReadAll(r.Body)
	tassert.CheckFatal(t, err)

	expected := payload + "Hello"
	tassert.Fatalf(t, string(data) == expected,
		"payload mismatch: got %d bytes, want %d", len(data), len(expected))
}

// TestAwsChunkedTooManyHexDigits verifies that a malicious chunk size with more
// than 16 hex digits is rejected.
func TestAwsChunkedTooManyHexDigits(t *testing.T) {
	// 17 hex digits followed by a valid header terminator
	body := "00000000000000001;chunk-signature=sig\r\nX\r\n0;chunk-signature=sig\r\n\r\n"

	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "1")
	HandleAwsChunked(r)

	_, err := io.ReadAll(r.Body)
	tassert.Fatalf(t, err != nil, "expected error for oversized hex chunk size")
	tassert.Fatalf(t, strings.Contains(err.Error(), "exceeds"),
		"expected 'exceeds' in error, got: %v", err)
}

// TestAwsChunkedTooManyHexDigitsAllZeros is a variant where all 17 digits are
// zeros — still must be rejected even though the numeric value is 0.
func TestAwsChunkedTooManyHexDigitsAllZeros(t *testing.T) {
	body := "00000000000000000;chunk-signature=sig\r\n\r\n"

	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "0")
	HandleAwsChunked(r)

	_, err := io.ReadAll(r.Body)
	tassert.Fatalf(t, err != nil, "expected error for oversized hex chunk size (all zeros)")
	tassert.Fatalf(t, strings.Contains(err.Error(), "exceeds"),
		"expected 'exceeds' in error, got: %v", err)
}

func TestAwsChunkedChunkSizeLimit(t *testing.T) {
	const maxChunkSize = 50_000 * cos.GiB

	body := fmt.Sprintf("%x;chunk-signature=sig\r\nX", maxChunkSize)
	r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "1")
	HandleAwsChunked(r)

	buf := make([]byte, 1)
	n, err := r.Body.Read(buf)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, n == 1 && buf[0] == 'X', "expected one byte at maximum chunk size")

	for _, chunkSize := range []string{
		strconv.FormatInt(maxChunkSize+1, 16),
		"8000000000000000",
		"ffffffffffffffff",
	} {
		t.Run(chunkSize, func(t *testing.T) {
			body := chunkSize + ";chunk-signature=sig\r\n"
			r := newChunkedRequest(body, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "1")
			HandleAwsChunked(r)

			_, err := io.ReadAll(r.Body)
			tassert.Fatalf(t, err != nil, "expected error for chunk size %s", chunkSize)
			tassert.Fatalf(t, strings.Contains(err.Error(), "exceeds maximum"),
				"expected maximum-size error, got: %v", err)
		})
	}
}

func newChunkedRequest(body, contentSHA256, decodedLen string) *http.Request {
	r := &http.Request{
		Header: make(http.Header),
		Body:   io.NopCloser(strings.NewReader(body)),
	}
	r.Header.Set(cos.S3HdrContentSHA256, contentSHA256)
	r.Header.Set(cos.S3HdrDecodedContentLength, decodedLen)
	r.Header.Set(cos.HdrContentLength, "999")
	r.ContentLength = 999
	return r
}

//
// copy source --------------------------------------------------------------
//

var _ = Describe("ParseCopyObjSrc", func() {
	DescribeTable("valid",
		func(src, bucket, object, versionID string) {
			b, o, v, err := ParseCopyObjSrc(src)
			Expect(err).NotTo(HaveOccurred())
			Expect(b).To(Equal(bucket))
			Expect(o).To(Equal(object))
			Expect(v).To(Equal(versionID))
		},
		Entry("leading slash", "/bkt/obj", "bkt", "obj", ""),
		Entry("no leading slash", "bkt/dir/obj", "bkt", "dir/obj", ""),
		Entry("literal %2F", "bkt/dir%252F", "bkt", "dir%2F", ""),
		Entry("literal plus", "bkt/a+b.txt", "bkt", "a+b.txt", ""),
		Entry("escaped plus", "bkt/a%2Bb.txt", "bkt", "a+b.txt", ""),
		Entry("escaped space", "bkt/a%20b", "bkt", "a b", ""),
		Entry("escaped question mark", "bkt/k%3Fq", "bkt", "k?q", ""),
		Entry("escaped slash", "bkt%2Fobj", "bkt", "obj", ""),
		Entry("malformed escape: raw", "bkt/100%", "bkt", "100%", ""),
		Entry("version ID", "/bkt/key?versionId=v1", "bkt", "key", "v1"),
		Entry("maximum version ID", "/bkt/key?versionId="+strings.Repeat("%2B", cos.KiB), "bkt", "key", strings.Repeat("+", cos.KiB)),
		Entry("version ID, escaped question mark", "/bkt/k%3Fq?versionId=v1", "bkt", "k?q", "v1"),
		Entry("version ID, escaped value", "/bkt/key?versionId=a%2Bb", "bkt", "key", "a+b"),
	)

	DescribeTable("invalid",
		func(src string) {
			b, o, v, err := ParseCopyObjSrc(src)
			Expect(err).To(HaveOccurred())
			Expect(b).To(BeEmpty())
			Expect(o).To(BeEmpty())
			Expect(v).To(BeEmpty())
		},
		Entry("empty", ""),
		Entry("bucket only", "bkt"),
		Entry("bucket only, slashes", "/bkt/"),
		Entry("trailing slash", "bkt/dir/"),
		Entry("consecutive slashes", "bkt//obj"),
		Entry("consecutive slashes, leading", "//bkt/obj"),
		Entry("consecutive slashes, trailing", "/bkt/obj//"),
		Entry("escaped consecutive slashes", "bkt%2F%2Fobj"),
		Entry("empty version ID", "/bkt/key?versionId="),
		Entry("long version ID", "/bkt/key?versionId="+strings.Repeat("%2B", cos.KiB+1)),
		Entry("duplicate version ID", "/bkt/key?versionId=v1&versionId=v2"),
		Entry("unexpected query param", "/bkt/key?foo=bar"),
		Entry("version ID and unexpected query param", "/bkt/key?versionId=v1&foo=bar"),
		Entry("malformed query", "/bkt/key?versionId=%zz"),
	)
})

//
// list objects -------------------------------------------------------------
//

var _ = Describe("ListObjects", func() {
	Describe("max-keys", func() {
		DescribeTable("effective page size",
			func(maxKeys string, bckMax int64, expected int, expectErr bool) {
				q := url.Values{}
				if maxKeys != "" {
					q.Set(QparamMaxKeys, maxKeys)
				}
				msg := &apc.LsoMsg{}
				got, err := FillLsoMsg(q, msg, bckMax)
				if expectErr {
					Expect(err).To(HaveOccurred())
					return
				}
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(Equal(int64(expected)))
				Expect(msg.PageSize).To(Equal(int64(expected)))
			},
			Entry("default (absent)", "", int64(apc.MaxPageSizeAIS), apc.MaxPageSizeAWS, false),
			Entry("honored as requested", "2", int64(apc.MaxPageSizeAIS), 2, false),
			Entry("clamped to the bucket max", "999999", int64(apc.MaxPageSizeAWS), apc.MaxPageSizeAWS, false),
			Entry("zero => list nothing", "0", int64(apc.MaxPageSizeAIS), 0, false),
			Entry("negative => InvalidArgument", "-1", int64(apc.MaxPageSizeAIS), 0, true),
			Entry("non-numeric => InvalidArgument", "abc", int64(apc.MaxPageSizeAIS), 0, true),
			Entry("oversized explicit value is capped at the s3 max, not the bucket max",
				"5000", int64(apc.MaxPageSizeAIS), apc.MaxPageSizeAWS, false),
		)
	})

	It("reads listing attributes without parsing unrelated metadata", func() {
		const modified = "2026-11-20T12:34:56Z"
		for _, test := range []struct{ custom, etag, modified string }{
			{cmn.CustomProps2S(cmn.ETag, "abc", cmn.LsoLastModified, modified, cos.HdrContentType, "text/plain; charset=utf-8"), "abc", modified},
			{cmn.CustomMD2S(cos.StrKVs{cmn.SourceObjMD: apc.Azure, cmn.ETag: "abc", cmn.LsoLastModified: modified, "note": "a b ETag:other"}), "abc", modified},
			{cmn.CustomProps2S(cmn.LsoLastModified, modified, "note", "a ETag:other"), "", modified},
			{cmn.CustomProps2S(cmn.ETag, "abc"), "abc", "fallback"},
		} {
			resp := NewListObjectResult("testbkt", 1)
			resp.FromLsoResult(&cmn.LsoRes{Entries: cmn.LsoEntries{{Name: "obj", Custom: test.custom, Atime: "fallback"}}}, "")
			Expect(resp.Contents[0].ETag).To(Equal(test.etag))
			Expect(resp.Contents[0].LastModified).To(Equal(test.modified))
		}
	})

	Describe("pagination", func() {
		newQuery := func() url.Values {
			return url.Values{QparamMaxKeys: {"2"}, QparamPrefix: {"dir/"}}
		}
		It("truncates and hands back a usable next-continuation-token", func() {
			msg := &apc.LsoMsg{}
			maxKeys, err := FillLsoMsg(newQuery(), msg, apc.MaxPageSizeAIS)
			Expect(err).NotTo(HaveOccurred())
			Expect(msg.Prefix).To(Equal("dir/"))

			resp := NewListObjectResult("testbkt", maxKeys)
			resp.FromLsoResult(&cmn.LsoRes{
				Entries:           cmn.LsoEntries{{Name: "dir/a"}, {Name: "dir/b"}},
				ContinuationToken: "dir/b",
			}, msg.ContinuationToken)

			Expect(resp.KeyCount).To(Equal(2))
			Expect(resp.MaxKeys).To(Equal(2))
			Expect(resp.IsTruncated).To(BeTrue())
			Expect(resp.NextContinuationToken).To(Equal("dir/b"))

			q := newQuery()
			q.Set(QparamContinuationToken, resp.NextContinuationToken)
			next := &apc.LsoMsg{}
			_, err = FillLsoMsg(q, next, apc.MaxPageSizeAIS)
			Expect(err).NotTo(HaveOccurred())
			Expect(next.ContinuationToken).To(Equal("dir/b"))
		})
		It("reports the last page as not truncated", func() {
			maxKeys, err := FillLsoMsg(newQuery(), &apc.LsoMsg{}, apc.MaxPageSizeAIS)
			Expect(err).NotTo(HaveOccurred())
			resp := NewListObjectResult("testbkt", maxKeys)
			resp.FromLsoResult(&cmn.LsoRes{Entries: cmn.LsoEntries{{Name: "dir/e"}}}, "")
			Expect(resp.IsTruncated).To(BeFalse())
			Expect(resp.NextContinuationToken).To(BeEmpty())
		})
	})
})

var _ = Describe("Delimiter", func() {
	DescribeTable("rejects anything but slash",
		func(delimiter string) {
			q := url.Values{QparamDelimiter: []string{delimiter}}
			_, err := FillLsoMsg(q, &apc.LsoMsg{}, apc.MaxPageSizeAIS)
			Expect(err).To(HaveOccurred())
		},
		Entry("comma", ","),
		Entry("dash", "-"),
		Entry("multi-char", "::"),
	)
	It("accepts slash and sets no-recursion", func() {
		msg := &apc.LsoMsg{}
		q := url.Values{QparamDelimiter: []string{"/"}}
		_, err := FillLsoMsg(q, msg, apc.MaxPageSizeAIS)
		Expect(err).NotTo(HaveOccurred())
		Expect(msg.IsFlagSet(apc.LsNoRecursion)).To(BeTrue())
	})
	It("leaves no-recursion unset when absent", func() {
		msg := &apc.LsoMsg{}
		_, err := FillLsoMsg(url.Values{}, msg, apc.MaxPageSizeAIS)
		Expect(err).NotTo(HaveOccurred())
		Expect(msg.IsFlagSet(apc.LsNoRecursion)).To(BeFalse())
	})
})

var _ = Describe("Continuation token", func() {
	Describe("compound (v5.1)", func() {
		DescribeTable("round-trip",
			func(uuid, tok string) {
				gotUUID, gotTok := DecodeToken(EncodeToken(uuid, tok))
				Expect(gotUUID).To(Equal(uuid))
				Expect(gotTok).To(Equal(tok))
			},
			Entry("object name", "Xk3nZq4i1", "dir/b"),
			Entry("name with dots", "Xk3nZq4i1", "images/2026/report.pdf"),
			Entry("single byte", "Xk3nZq4i1", "a"),
			// the inner token is opaque on the R-flow: anything goes, NUL included
			Entry("opaque remote token", "A9vehq4i1cV2", "1/2.3\x00weird&=+/tok"),
		)
		It("encodes end-of-listing as empty", func() {
			Expect(EncodeToken("Xk3nZq4i1", "")).To(BeEmpty())
		})
		It("is url-safe and unpadded", func() {
			Expect(EncodeToken("Xk3nZq4i1", "a/b+c=d?e&f")).To(MatchRegexp(`^[A-Za-z0-9_-]+$`))
		})
	})

	Describe("legacy (v5.0)", func() {
		DescribeTable("passes through with no uuid",
			func(tok string) {
				uuid, got := DecodeToken(tok)
				Expect(uuid).To(BeEmpty())
				Expect(got).To(Equal(tok))
			},
			Entry("plain object name", "images/2026/report.pdf"),
			Entry("name that is valid base64", "dGVzdA"),
			Entry("short name", "abcd"),
			// announces itself as compound, then fails to parse => still legacy
			Entry("version byte, no separator", base64.RawURLEncoding.EncodeToString([]byte{0x01, 'X', 'k'})),
			Entry("version byte, empty uuid", base64.RawURLEncoding.EncodeToString([]byte{0x01, 0x00, 'x'})),
			Entry("short uuid", base64.RawURLEncoding.EncodeToString([]byte("\x01Xk3nZq\x00dir/b"))),
			Entry("invalid uuid character", base64.RawURLEncoding.EncodeToString([]byte("\x01Xk3nZq4.1\x00dir/b"))),
			Entry("unknown version", base64.RawURLEncoding.EncodeToString([]byte("\x02Xk3nZq4i1\x00dir/b"))),
		)
		It("decodes the empty token to nothing", func() {
			uuid, tok := DecodeToken("")
			Expect(uuid).To(BeEmpty())
			Expect(tok).To(BeEmpty())
		})
	})
})

//
// multipart ----------------------------------------------------------------
//

// a missing part number must not leave the manifest locked
func TestListPartsMissingPartUnlocks(t *testing.T) {
	fs.NewTestMFS(mock.NewIOS())
	mpath := filepath.Join(t.TempDir(), "mpath")
	tassert.CheckFatal(t, cos.CreateDir(mpath))
	mi, err := fs.AddTestMpath(mpath, "daeID")
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { fs.Remove(mpath) })
	bck := meta.NewBck("list-parts", apc.AIS, cmn.NsGlobal, &cmn.Bprops{})
	mock.NewTarget(mock.NewBaseBownerMock(bck))
	tassert.CheckFatal(t, mi.CreateMissingBckDirs(bck.Bucket()))
	lom := &core.LOM{ObjName: "obj"}
	tassert.CheckFatal(t, lom.InitBck(bck))
	manifest, err := core.NewUfest("", lom, false /*must-exist*/)
	tassert.CheckFatal(t, err)

	// upload part 2 only
	c, err := manifest.NewChunk(2, lom)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, manifest.Add(c, 1, 2))

	if _, _, err := ListParts(manifest); err == nil {
		t.Fatal("expected error: part 1 is missing")
	}
	locked := make(chan struct{})
	go func() {
		manifest.Lock()
		manifest.Unlock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-time.After(5 * time.Second):
		t.Fatal("ListParts returned with the manifest still locked")
	}
}

//
// conditional reads (see cond.go)
//

func TestMatchETag(t *testing.T) {
	const etag = "abc"
	tests := []struct {
		list       string
		weak, want bool
	}{
		{`"abc"`, false, true},
		{`abc`, false, true},
		{`"xyz", "abc"`, false, true},
		{`"xyz","abc"`, false, true},
		{`W/"abc"`, false, false},
		{`W/"abc"`, true, true},
		{`*`, false, true},
		{`"xyz"`, false, false},
		{`"other,abc"`, false, false}, // comma inside a quoted tag
		{`"other,abc"`, true, false},
		{`"a,b", "abc"`, false, true},
		{`""`, false, false},
		{`,,`, false, false},
	}
	for _, test := range tests {
		if got := matchETag(test.list, etag, test.weak); got != test.want {
			t.Errorf("matchETag(%q, %q, weak=%t) = %t, want %t", test.list, etag, test.weak, got, test.want)
		}
	}
	if !matchETag(`"x,y"`, "x,y", false) {
		t.Error(`matchETag("x,y") must match the ETag x,y`)
	}
}

func TestEvalReadCondsRepeatedFields(t *testing.T) {
	v := Validators{ETag: "abc", LastModified: "Mon, 02 Jan 2006 15:04:05 GMT"}
	v.mtime, _ = http.ParseTime(v.LastModified)

	tests := []struct {
		name   string
		header string
		values []string
		want   int
	}{
		{"if-match: mismatch, then match", cos.HdrIfMatch, []string{`"xyz"`, `"abc"`}, 0},
		{"if-match: all mismatch", cos.HdrIfMatch, []string{`"xyz"`, `"zzz"`}, http.StatusPreconditionFailed},
		{"if-match: empty, then match", cos.HdrIfMatch, []string{``, `"abc"`}, 0},
		{"if-none-match: mismatch, then match", cos.HdrIfNoneMatch, []string{`"xyz"`, `"abc"`}, http.StatusNotModified},
		{"if-none-match: all mismatch", cos.HdrIfNoneMatch, []string{`"xyz"`, `"zzz"`}, 0},
	}
	for _, test := range tests {
		rhdr := http.Header{}
		for _, val := range test.values {
			rhdr.Add(test.header, val)
		}
		if !HasReadConds(rhdr) {
			t.Errorf("%s: HasReadConds = false", test.name)
		}
		if got := EvalReadConds(rhdr, v); got != test.want {
			t.Errorf("%s: EvalReadConds = %d, want %d", test.name, got, test.want)
		}
	}
}

func TestEvalReadCondsDates(t *testing.T) {
	mtime := time.Date(2026, 1, 2, 15, 4, 5, 0, time.UTC)
	v := Validators{ETag: "abc", LastModified: mtime.Format(http.TimeFormat), mtime: mtime.Add(500 * time.Millisecond)}
	at := mtime.Format(http.TimeFormat)
	before := mtime.Add(-time.Hour).Format(http.TimeFormat)

	tests := []struct {
		name, header, value string
		want                int
	}{
		{"if-modified-since: same second", cos.HdrIfModifiedSince, at, http.StatusNotModified},
		{"if-modified-since: earlier", cos.HdrIfModifiedSince, before, 0},
		{"if-unmodified-since: same second", cos.HdrIfUnmodifiedSince, at, 0},
		{"if-unmodified-since: earlier", cos.HdrIfUnmodifiedSince, before, http.StatusPreconditionFailed},
		{"if-modified-since: invalid date", cos.HdrIfModifiedSince, "yesterday", 0},
	}
	// remote buckets: Last-Modified only (parsed when needed)
	vlm := Validators{ETag: "abc", LastModified: v.LastModified}
	for _, test := range tests {
		rhdr := http.Header{}
		rhdr.Set(test.header, test.value)
		if got := EvalReadConds(rhdr, v); got != test.want {
			t.Errorf("%s: EvalReadConds = %d, want %d", test.name, got, test.want)
		}
		if got := EvalReadConds(rhdr, vlm); got != test.want {
			t.Errorf("%s (Last-Modified only): EvalReadConds = %d, want %d", test.name, got, test.want)
		}
	}
}

func TestEvalColdReadConds(t *testing.T) {
	const date = "Mon, 01 Jun 2026 12:00:00 GMT"
	rhdr := http.Header{cos.HdrIfModifiedSince: {date}}
	v := Validators{ETag: "backend"}
	if _, ready := EvalColdReadConds(rhdr, v); ready {
		t.Fatal("missing Last-Modified must defer a date condition")
	}
	rhdr.Set(cos.HdrIfMatch, "other")
	if status, ready := EvalColdReadConds(rhdr, v); !ready || status != http.StatusPreconditionFailed {
		t.Fatalf("failed If-Match takes precedence, got status=%d ready=%t", status, ready)
	}
	rhdr.Set(cos.HdrIfMatch, v.ETag)
	if _, ready := EvalColdReadConds(rhdr, v); ready {
		t.Fatal("passing If-Match still needs Last-Modified for If-Modified-Since")
	}
}
