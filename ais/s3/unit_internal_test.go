// Package s3 provides Amazon S3 compatibility layer.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3 //nolint:testpackage // internal unit tests

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/core"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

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
