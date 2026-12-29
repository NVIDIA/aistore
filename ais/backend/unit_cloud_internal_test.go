//go:build aws && azure && gcp && oci

// Package backend contains core/backend interface implementations for supported backend providers.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package backend

import (
	"bytes"
	"container/list"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	coremock "github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools/tassert"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	s3manager "github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	ocicmn "github.com/oracle/oci-go-sdk/v65/common"
	ocios "github.com/oracle/oci-go-sdk/v65/objectstorage"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

//
// aws ======================================================================
//

// quote a single If-Match ETag and preserve other forms
func TestAWSWriteConditions(t *testing.T) {
	for _, tc := range []struct{ key, value, match, none string }{
		{cos.HdrIfMatch, `"etag-1"`, `"etag-1"`, ""},
		{cos.HdrIfMatch, "etag-1", `"etag-1"`, ""},
		{cos.HdrIfMatch, "*", "*", ""},
		{cos.HdrIfMatch, `"*"`, `"*"`, ""},
		{cos.HdrIfMatch, `"one", "two"`, `"one", "two"`, ""},
		{cos.HdrIfMatch, `"one,two"`, `"one,two"`, ""},
		{cos.HdrIfNoneMatch, "*", "", "*"},
	} {
		r := &http.Request{Header: http.Header{tc.key: {tc.value}}}
		match, none, ecode, err := awsWriteConditions(r)
		if err != nil || ecode != 0 || aws.ToString(match) != tc.match || aws.ToString(none) != tc.none {
			t.Fatalf("%s=%q: match=%q none=%q ecode=%d err=%v", tc.key, tc.value, aws.ToString(match), aws.ToString(none), ecode, err)
		}
	}
	r := &http.Request{Header: http.Header{cos.HdrIfMatch: {`""`}}}
	if _, _, ecode, err := awsWriteConditions(r); err == nil || ecode != http.StatusBadRequest {
		t.Fatalf("empty If-Match: expected 400, got %d %v", ecode, err)
	}
}

// fake S3: CreateMultipartUpload, UploadPart, CompleteMultipartUpload, AbortMultipartUpload
type condS3Transport struct {
	match, none string
	status      int    // CompleteMultipartUpload
	code        string // ditto
	parts       int
	aborts      int
	completes   int
	mu          sync.Mutex
}

func (s *condS3Transport) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var (
		q      = r.URL.Query()
		status = http.StatusOK
		body   string
		h      = make(http.Header)
	)
	_, uploads := q["uploads"]
	switch {
	case r.Method == http.MethodPost && uploads:
		body = `<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>obj</Key><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>`
	case r.Method == http.MethodPut && q.Get("partNumber") != "":
		s.parts++
		h.Set(cos.HdrETag, `"part-etag"`)
	case r.Method == http.MethodDelete && q.Get("uploadId") != "":
		s.aborts++
		status = http.StatusNoContent
	case r.Method == http.MethodPost && q.Get("uploadId") != "":
		s.completes++
		s.match, s.none = r.Header.Get(cos.HdrIfMatch), r.Header.Get(cos.HdrIfNoneMatch)
		status = s.status
		if status != http.StatusOK {
			body = `<Error><Code>` + s.code + `</Code><Message>rejected</Message></Error>`
		} else {
			body = `<CompleteMultipartUploadResult><ETag>"final-etag"</ETag></CompleteMultipartUploadResult>`
		}
	default:
		status, body = http.StatusNotImplemented, `<Error><Code>NotImplemented</Code><Message>unexpected request</Message></Error>`
	}
	h.Set(cos.HdrContentType, "application/xml")
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

func condS3Upload(t *testing.T, transport *condS3Transport, size int, match, none *string) error {
	t.Helper()
	svc := s3.New(s3.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String("http://s3.invalid"),
		UsePathStyle:     true,
		HTTPClient:       transport,
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
	})
	uploader := s3manager.NewUploader(svc, func(u *s3manager.Uploader) {
		u.PartSize = s3manager.MinUploadPartSize
		u.Concurrency = 1
	})
	_, err := uploader.Upload(context.Background(), &s3.PutObjectInput{
		Bucket:      aws.String("bucket"),
		Key:         aws.String("obj"),
		Body:        bytes.NewReader(make([]byte, size)),
		IfMatch:     match,
		IfNoneMatch: none,
	})
	return err
}

// guard the uploader (s3manager) behavior that conditional writes depend on:
// - copy write conditions from PutObjectInput to CompleteMultipartUploadInput
// - abort multipart upload upon rejection
func TestAWSUploaderConditions(t *testing.T) {
	const multipart = int(2*s3manager.MinUploadPartSize + 1)
	bck := &cmn.Bck{Name: "bucket", Provider: apc.AWS}
	for _, tc := range []struct {
		name        string
		status      int
		code        string
		match, none *string
	}{
		{"success", http.StatusOK, "", aws.String(`"etag-1"`), nil},
		{"precondition", http.StatusPreconditionFailed, "PreconditionFailed", nil, aws.String("*")},
		{"conflict", http.StatusConflict, cmn.TcodeCondWriteConflict, aws.String(`"etag-1"`), nil},
		{"other-conflict", http.StatusConflict, "OperationAborted", nil, aws.String("*")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &condS3Transport{status: tc.status, code: tc.code}
			err := condS3Upload(t, transport, multipart, tc.match, tc.none)

			if transport.match != aws.ToString(tc.match) || transport.none != aws.ToString(tc.none) {
				t.Fatalf("conditions on the wire: match=%q none=%q", transport.match, transport.none)
			}
			if transport.parts < 2 || transport.completes != 1 {
				t.Fatalf("expecting multipart: parts=%d completes=%d", transport.parts, transport.completes)
			}
			wantAborts := 0
			if tc.status != http.StatusOK {
				wantAborts = 1
			}
			if transport.aborts != wantAborts {
				t.Fatalf("aborts=%d, want %d", transport.aborts, wantAborts)
			}
			if tc.status == http.StatusOK {
				if err != nil {
					t.Fatal(err)
				}
				return
			}

			ecode, errV := awsWriteError(err, bck, "obj", true)
			if ecode != tc.status {
				t.Fatalf("status %d, want %d (%v)", ecode, tc.status, errV)
			}
			switch {
			case tc.status == http.StatusPreconditionFailed:
				if !cos.IsErrPreconditionFailed(errV) {
					t.Fatalf("expecting precondition-failed error, got %v", errV)
				}
			case tc.code == cmn.TcodeCondWriteConflict:
				if herr := cmn.AsErrHTTP(errV); herr == nil || herr.TypeCode != cmn.TcodeCondWriteConflict {
					t.Fatalf("lost conditional-conflict type code: %v", errV)
				}
			default:
				if herr := cmn.AsErrHTTP(errV); herr != nil && herr.TypeCode == cmn.TcodeCondWriteConflict {
					t.Fatalf("unrelated conflict misclassified: %v", errV)
				}
			}
		})
	}
}

// respond to every request with the same status; count requests
type retryS3Transport struct {
	status int
	code   string
	n      atomic.Int32
}

func (s *retryS3Transport) Do(r *http.Request) (*http.Response, error) {
	s.n.Add(1)
	if r.Body != nil {
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
	}
	h := make(http.Header)
	h.Set(cos.HdrContentType, "application/xml")
	body := `<Error><Code>` + s.code + `</Code><Message>retry test</Message></Error>`
	if r.Method == http.MethodHead {
		body = ""
	}
	return &http.Response{StatusCode: s.status, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

func newRetryS3Client(transport *retryS3Transport) *s3.Client {
	sr := sdkRetryDflt // production settings, no backoff
	sr.noBackoff = true
	return s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String("http://s3.invalid"),
		UsePathStyle: true,
		HTTPClient:   transport,
		Credentials:  aws.AnonymousCredentials{},
		Retryer:      sr.s3(),
	})
}

// client retryer: at most cmn.BackendMaxAttempts; with cmn.WithNoRetry: exactly one
func TestAWSRetryAttempts(t *testing.T) {
	const (
		bucket = "bucket"
		key    = "obj"
	)
	ops := []struct {
		name string
		call func(ctx context.Context, svc *s3.Client) error
	}{
		{"head", func(ctx context.Context, svc *s3.Client) error {
			_, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, awsCallOpts(ctx)...)
			return err
		}},
		{"get", func(ctx context.Context, svc *s3.Client) error {
			_, err := svc.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, awsCallOpts(ctx)...)
			return err
		}},
		{"list", func(ctx context.Context, svc *s3.Client) error {
			_, err := svc.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}, awsCallOpts(ctx)...)
			return err
		}},
		{"delete", func(ctx context.Context, svc *s3.Client) error {
			_, err := svc.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, awsCallOpts(ctx)...)
			return err
		}},
		{"put", func(ctx context.Context, svc *s3.Client) error {
			uploader := s3manager.NewUploader(svc)
			uploader.ClientOptions = append(uploader.ClientOptions, awsCallOpts(ctx)...)
			_, err := uploader.Upload(ctx, &s3.PutObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String(key),
				Body:   bytes.NewReader(make([]byte, 1024)),
			})
			return err
		}},
	}
	statuses := []struct {
		status int
		code   string
	}{
		{http.StatusServiceUnavailable, "SlowDown"},
		{http.StatusTooManyRequests, "SlowDown"},
		{http.StatusInternalServerError, "InternalError"},
	}
	for _, op := range ops {
		for _, st := range statuses {
			for _, noRetry := range []bool{false, true} {
				ctx := context.Background()
				want := int32(cmn.BackendMaxAttempts)
				if noRetry {
					ctx = cmn.WithNoRetry(ctx)
					want = 1
				}
				transport := &retryS3Transport{status: st.status, code: st.code}
				svc := newRetryS3Client(transport)

				err := op.call(ctx, svc)
				tassert.Fatalf(t, err != nil, "%s(%d, no-retry=%t): expected error", op.name, st.status, noRetry)
				n := transport.n.Load()
				tassert.Fatalf(t, n == want, "%s(%d, no-retry=%t): expected %d request(s), got %d",
					op.name, st.status, noRetry, want, n)
			}
		}
	}
}

// AWS_MAX_ATTEMPTS and profile's max_attempts: take precedence over the client default
// but not over cmn.WithNoRetry
func TestAWSRetryMaxAttemptsPrecedence(t *testing.T) {
	orig := sdkRetryDflt
	sdkRetryDflt.noBackoff = true
	t.Cleanup(func() { sdkRetryDflt = orig })

	tests := []struct {
		name         string
		env, profile string
		wantUnmarked int32 // zero for invalid settings
	}{
		{"default", "", "", cmn.BackendMaxAttempts},
		{"env", "4", "", 4},
		{"profile", "", "3", 3},
		{"env-over-profile", "4", "3", 4},
		{"negative-env", "-1", "3", 0},
		{"negative-profile", "", "-1", 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			conf := "[default]\nregion = us-east-1\n"
			if tc.profile != "" {
				conf += "max_attempts = " + tc.profile + "\n"
			}
			confFile := filepath.Join(dir, "config")
			tassert.CheckFatal(t, os.WriteFile(confFile, []byte(conf), 0o600))
			// isolate from ambient AWS configuration
			t.Setenv("AWS_CONFIG_FILE", confFile)
			t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
			t.Setenv("AWS_PROFILE", "")
			t.Setenv("AWS_CA_BUNDLE", "")
			t.Setenv("AWS_ACCESS_KEY_ID", "fake")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "fake")
			t.Setenv("AWS_MAX_ATTEMPTS", tc.env)

			if tc.wantUnmarked == 0 {
				_, err := (&sessConf{}).s3client("")
				tassert.Fatalf(t, err != nil && strings.Contains(err.Error(), "invalid AWS retry attempt limit"),
					"expected invalid attempt limit error, got %v", err)
				return
			}
			cfg, err := (&sessConf{}).awsLoadConfig()
			tassert.CheckFatal(t, err)
			for _, noRetry := range []bool{false, true} {
				transport := &retryS3Transport{status: http.StatusServiceUnavailable, code: "SlowDown"}
				cfg.HTTPClient = transport
				svc := s3.NewFromConfig(cfg, func(o *s3.Options) {
					o.BaseEndpoint = aws.String("http://s3.invalid")
					o.UsePathStyle = true
				})
				ctx, want := context.Background(), tc.wantUnmarked
				if noRetry {
					ctx, want = cmn.WithNoRetry(ctx), 1
				}
				_, err = svc.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("obj")}, awsCallOpts(ctx)...)
				tassert.Fatalf(t, err != nil, "no-retry=%t: expected error", noRetry)
				n := transport.n.Load()
				tassert.Fatalf(t, n == want, "no-retry=%t: expected %d request(s), got %d", noRetry, want, n)
			}
		})
	}
}

//
// multipart metadata --------------------------------------------------------
//

func TestAWSStartMptMetadata(t *testing.T) {
	const contentType = "application/x-multipart-test"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(cos.HdrContentType) != contentType || r.Header.Get("X-Amz-Meta-Suite") != "multipart" {
			t.Errorf("start-mpt headers: %v", r.Header)
		}
		w.Header().Set(cos.HdrContentType, cos.ContentXML)
		_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>`)
	}))
	t.Cleanup(server.Close)
	lom := &core.LOM{ObjName: "object"}
	*lom.Bck() = meta.Bck{Name: "bucket", Provider: apc.AWS, Props: &cmn.Bprops{
		Extra: cmn.ExtraProps{AWS: cmn.ExtraPropsAWS{CloudRegion: "us-east-1", Profile: "mpt-metadata-test"}},
	}}
	lom.SetCustomKey(cos.HdrContentType, contentType)
	sc := sessConf{profile: "mpt-metadata-test", region: "us-east-1", endpoint: awsEndpoint(lom.Bck().Bucket())}
	svc := s3.New(s3.Options{Region: sc.region, BaseEndpoint: aws.String(server.URL), UsePathStyle: true,
		HTTPClient: server.Client(), Credentials: aws.AnonymousCredentials{}})
	clients.Store(sc._cid(), svc)
	t.Cleanup(func() { clients.Delete(sc._cid()) })
	req := httptest.NewRequest(http.MethodPost, "http://ais.invalid/v1/objects/bucket/object", http.NoBody)
	req.Header.Set(cos.HdrContentType, cos.ContentJSON)
	req.Header.Set("X-Amz-Meta-Suite", "multipart")
	id, _, err := (&s3bp{}).StartMpt(t.Context(), lom, req)
	if err != nil || id != "upload-1" {
		t.Fatalf("start: id=%q, err=%v", id, err)
	}
}

//
// azure ====================================================================
//

// client: at most cmn.BackendMaxAttempts; with cmn.WithNoRetry: exactly one
func TestAzureRetryAttempts(t *testing.T) {
	orig := sdkRetryDflt
	sdkRetryDflt.noBackoff = true
	t.Cleanup(func() { sdkRetryDflt = orig })

	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		io.Copy(io.Discard, r.Body)
		w.Header().Set("X-Ms-Error-Code", "ServerBusy")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	creds, err := azblob.NewSharedKeyCredential("account", base64.StdEncoding.EncodeToString([]byte("key")))
	tassert.CheckFatal(t, err)

	const (
		bucket = "bucket"
		key    = "obj"
	)
	var (
		cntURL = srv.URL + "/" + bucket
		blURL  = cntURL + "/" + key
	)
	ops := []struct {
		name string
		call func(ctx context.Context) error
	}{
		{"head-bucket", func(ctx context.Context) error {
			client, err := container.NewClientWithSharedKeyCredential(cntURL, creds, (*container.ClientOptions)(azOpts()))
			tassert.CheckFatal(t, err)
			_, err = client.GetProperties(azCtx(ctx), nil)
			return err
		}},
		{"list", func(ctx context.Context) error {
			client, err := container.NewClientWithSharedKeyCredential(cntURL, creds, (*container.ClientOptions)(azOpts()))
			tassert.CheckFatal(t, err)
			_, err = client.NewListBlobsFlatPager(nil).NextPage(azCtx(ctx))
			return err
		}},
		{"head", func(ctx context.Context) error {
			client, err := blockblob.NewClientWithSharedKeyCredential(blURL, creds, (*blockblob.ClientOptions)(azOpts()))
			tassert.CheckFatal(t, err)
			_, err = client.GetProperties(azCtx(ctx), nil)
			return err
		}},
		{"get", func(ctx context.Context) error {
			client, err := blockblob.NewClientWithSharedKeyCredential(blURL, creds, (*blockblob.ClientOptions)(azOpts()))
			tassert.CheckFatal(t, err)
			_, err = client.DownloadStream(azCtx(ctx), nil)
			return err
		}},
		{"put", func(ctx context.Context) error {
			client, err := azblob.NewClientWithSharedKeyCredential(srv.URL, creds, azOpts())
			tassert.CheckFatal(t, err)
			_, err = client.UploadStream(azCtx(ctx), bucket, key, strings.NewReader("value"), nil)
			return err
		}},
		{"delete", func(ctx context.Context) error {
			client, err := azblob.NewClientWithSharedKeyCredential(srv.URL, creds, azOpts())
			tassert.CheckFatal(t, err)
			_, err = client.DeleteBlob(azCtx(ctx), bucket, key, nil)
			return err
		}},
	}
	// multipart: through the backend
	var (
		bp  = &azbp{u: srv.URL, creds: creds}
		lom = &core.LOM{ObjName: key}
	)
	lom.Bck().Name, lom.Bck().Provider = bucket, apc.Azure
	ops = append(ops,
		struct {
			name string
			call func(ctx context.Context) error
		}{"put-mpt-part", func(ctx context.Context) error {
			_, _, err := bp.PutMptPart(ctx, lom, cos.NewByteReader([]byte("part")), nil, "upload", 4, 1)
			return err
		}},
		struct {
			name string
			call func(ctx context.Context) error
		}{"complete-mpt", func(ctx context.Context) error {
			_, _, _, err := bp.CompleteMpt(ctx, lom, nil, "upload", nil, apc.MptCompletedParts{{PartNumber: 1, ETag: "etag"}})
			return err
		}},
	)
	for _, op := range ops {
		for _, noRetry := range []bool{false, true} {
			ctx, want := context.Background(), int32(cmn.BackendMaxAttempts)
			if noRetry {
				ctx, want = cmn.WithNoRetry(ctx), 1
			}
			n.Store(0)
			err := op.call(ctx)
			tassert.Fatalf(t, err != nil, "%s(no-retry=%t): expected error", op.name, noRetry)
			got := n.Load()
			tassert.Fatalf(t, got == want, "%s(no-retry=%t): expected %d request(s), got %d", op.name, noRetry, want, got)
		}
	}
}

//
// multipart metadata --------------------------------------------------------
//

func TestAzureMultipartCompletionContentType(t *testing.T) {
	const contentType = "application/x-multipart-test"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := contentType
		if requests.Add(1) == 2 {
			want = cos.ContentBinary
		}
		if r.URL.Query().Get("comp") != "blocklist" || r.Header.Get("X-Ms-Blob-Content-Type") != want {
			t.Errorf("commit headers: %v, query: %v", r.Header, r.URL.Query())
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set(cos.HdrETag, `"etag"`)
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(server.Close)
	creds, err := azblob.NewSharedKeyCredential("account", base64.StdEncoding.EncodeToString([]byte("key")))
	tassert.CheckFatal(t, err)
	bp := &azbp{u: server.URL, creds: creds}
	lom := &core.LOM{ObjName: "object"}
	lom.Bck().Name, lom.Bck().Provider = "bucket", apc.Azure
	lom.SetCustomKey(cos.HdrContentType, contentType)
	_, _, ecode, err := bp.CompleteMpt(t.Context(), lom, nil, "upload-1", nil, apc.MptCompletedParts{{PartNumber: 1}})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, ecode == 0, "completion status: %d", ecode)
	lom.ObjAttrs().SetContentType("")
	_, _, ecode, err = bp.CompleteMpt(t.Context(), lom, nil, "upload-2", nil, apc.MptCompletedParts{{PartNumber: 1}})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, ecode == 0, "completion status: %d", ecode)
}

func TestAzurePutColdGetContentType(t *testing.T) {
	const contentType = "application/x-multipart-test"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(cos.HdrContentType, contentType)
		w.Header().Set(cos.HdrContentLength, "4")
		w.Header().Set(cos.HdrETag, `"etag"`)
		if r.Method == http.MethodPut {
			if r.Header.Get("X-Ms-Blob-Content-Type") != contentType {
				t.Errorf("PUT object Content-Type: %q", r.Header.Get("X-Ms-Blob-Content-Type"))
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Del(cos.HdrContentLength)
			w.WriteHeader(http.StatusCreated)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, "data")
		}
	}))
	t.Cleanup(server.Close)
	creds, err := azblob.NewSharedKeyCredential("account", base64.StdEncoding.EncodeToString([]byte("key")))
	tassert.CheckFatal(t, err)
	bp := &azbp{u: server.URL, creds: creds}
	lom := &core.LOM{ObjName: "object"}
	lom.Bck().Name, lom.Bck().Provider = "bucket", apc.Azure
	lom.SetCustomKey(cos.HdrContentType, contentType)
	lom.SetSize(4)
	_, err = bp.PutObj(t.Context(), io.NopCloser(strings.NewReader("data")), lom, nil)
	tassert.CheckFatal(t, err)
	lom.SetCustomMD(nil)
	res := bp.GetObjReader(t.Context(), lom, 0, 0)
	tassert.CheckFatal(t, res.Err)
	data, err := io.ReadAll(res.R)
	res.R.Close()
	tassert.CheckFatal(t, err)
	v, _ := lom.GetCustomKey(cos.HdrContentType)
	tassert.Errorf(t, v == contentType && string(data) == "data", "cold GET type=%q, body=%q", v, data)
}

//
// gcp ======================================================================
//

func TestGCPParseCreds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		json     string
		wantType option.CredentialsType
		wantProj string
		wantErr  bool
	}{
		{"service-account", `{"type":"service_account","project_id":"p1"}`, option.ServiceAccount, "p1", false},
		{"service-account-no-project", `{"type":"service_account"}`, option.ServiceAccount, "", false},
		{"external-account-no-project", extAcct(`{"file":"t","format":{"type":"text"}}`), option.ExternalAccount, "", false},
		{"unsupported-type", `{"type":"authorized_user"}`, "", "", true},
		{"bad-project-type", `{"private_key":"SECRET","type":"service_account","project_id":1}`, "", "", true},
		{"not-json", "SECRET_TOKEN=abc\n", "", "", true},
		{"external-account-no-source", extAcct(`null`), "", "", true},
		{"external-account-file-and-url", extAcct(`{"file":"t","url":"http://x"}`), "", "", true},
		{"external-account-file-and-executable", extAcct(`{"file":"t","executable":{"command":"x"}}`), "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			creds, err := gcpParseCreds([]byte(tc.json))
			if tc.wantErr {
				tassert.Fatalf(t, err != nil, "expected error")
				tassert.Fatalf(t, !strings.Contains(err.Error(), "SECRET"), "error leaks file content: %v", err)
				return
			}
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, creds.credType == tc.wantType && creds.projectID == tc.wantProj,
				"got (%q, %q), want (%q, %q)", creds.credType, creds.projectID, tc.wantType, tc.wantProj)
		})
	}
}

func TestGCPLoadCredsRejectsNonRegularOrOversized(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	tassert.CheckFatal(t, syscall.Mkfifo(fifo, 0o600))
	big := writeTestFile(t, dir, "big.json", `{"type":"service_account","pad":"`+strings.Repeat("x", gcpMaxCredsSize)+`"}`)

	for _, path := range []string{fifo, big} {
		_, err := gcpLoadCreds(path)
		tassert.Fatalf(t, err != nil, "%s: expected error", path)
	}
}

func TestGCPCreateSessExternalAccount(t *testing.T) {
	fs.NewTestMFS(nil)
	mpath := t.TempDir()
	_, err := fs.AddTestMpath(mpath, "t1")
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { fs.Remove(mpath) })

	const (
		subjectToken = "subject-token"
		accessToken  = "exchanged-access-token"
	)
	tokenFile := writeTestFile(t, t.TempDir(), "token", subjectToken)

	// "/token": STS endpoint that exchanges the subject token for an access token
	// "/": resource server that records the credentials of the authenticated request
	var gotSubject, gotAuth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" {
			gotAuth.Store(r.Header.Get("Authorization"))
			return
		}
		_ = r.ParseForm()
		gotSubject.Store(r.PostForm.Get("subject_token"))
		w.Header().Set(cos.HdrContentType, "application/json")
		fmt.Fprintf(w, `{"access_token":%q,"issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer","expires_in":3600}`, accessToken)
	}))
	t.Cleanup(srv.Close)

	creds := wifJSON(srv.URL+"/token", tokenFile)
	outside := writeTestFile(t, t.TempDir(), "wif.json", creds)
	sess, err := gcpCreateSess(t.Context(), outside, nil)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { sess.client.Close() })
	tassert.Fatalf(t, sess.projectID == "", "unexpected project ID %q", sess.projectID)

	resp, err := sess.httpClient.Get(srv.URL)
	tassert.CheckFatal(t, err)
	resp.Body.Close()
	tassert.Fatalf(t, resp.StatusCode == http.StatusOK, "unexpected status %d", resp.StatusCode)
	tassert.Fatalf(t, gotSubject.Load() == subjectToken, "STS got subject token %v", gotSubject.Load())
	tassert.Fatalf(t, gotAuth.Load() == "Bearer "+accessToken, "request got Authorization %q", gotAuth.Load())

	// credentials stored under a mountpath (directly or via symlink) are rejected
	inside := writeTestFile(t, mpath, "wif.json", creds)
	link := filepath.Join(t.TempDir(), "link.json")
	tassert.CheckFatal(t, os.Symlink(inside, link))
	for _, path := range []string{inside, link} {
		_, err = gcpCreateSess(t.Context(), path, nil)
		tassert.Fatalf(t, err != nil && strings.Contains(err.Error(), "mountpath"), "%s: got %v, want mountpath error", path, err)
	}
}

// credentials file without project_id: GOOGLE_CLOUD_PROJECT is the fallback;
// when neither is set, ListBuckets fails with 400
func TestGCPDefaultSessProjectID(t *testing.T) {
	t.Setenv(credPathEnvVar, writeTestFile(t, t.TempDir(), "wif.json", wifJSON("https://sts.googleapis.com/v1/token", "/var/gcp/token")))

	for _, envProject := range []string{"env-project", ""} {
		t.Setenv(projectIDEnvVar, envProject)
		bp := &gsbp{t: &coremock.TargetMock{}}
		sess, err := bp.getDfltSess()
		tassert.CheckFatal(t, err)
		t.Cleanup(func() { sess.client.Close() })
		tassert.Fatalf(t, sess.projectID == envProject, "project ID %q, want %q", sess.projectID, envProject)

		if envProject == "" {
			_, code, err := bp.ListBuckets(cmn.QueryBcks{})
			tassert.Fatalf(t, err != nil && code == http.StatusBadRequest, "got (%d, %v), want (%d, error)", code, err, http.StatusBadRequest)
		}
	}
}

func writeTestFile(t *testing.T, dir, name, content string) string {
	path := filepath.Join(dir, name)
	tassert.CheckFatal(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

// external_account credentials with the given "credential_source" JSON
func extAcct(source string) string {
	return `{"type":"external_account","credential_source":` + source + `}`
}

func wifJSON(tokenURL, tokenFile string) string {
	return fmt.Sprintf(`{"type":"external_account","audience":"//iam.googleapis.com/x","subject_token_type":"urn:ietf:params:oauth:token-type:jwt",`+
		`"token_url":%q,"credential_source":{"file":%q}}`, tokenURL, tokenFile)
}

// client: at most cmn.BackendMaxAttempts; with cmn.WithNoRetry: exactly one
func TestGCPRetryAttempts(t *testing.T) {
	orig := sdkRetryDflt
	sdkRetryDflt.noBackoff = true
	t.Cleanup(func() { sdkRetryDflt = orig })

	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"error":{"code":503,"message":"retry test"}}`))
	}))
	t.Cleanup(srv.Close)

	client, err := gcsNewClient(context.Background(), []option.ClientOption{
		option.WithEndpoint(srv.URL + "/storage/v1/"),
		option.WithoutAuthentication(),
		option.WithHTTPClient(srv.Client()),
	})
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { client.Close() })

	const (
		bucket = "bucket"
		key    = "obj"
	)
	ops := []struct {
		name string
		call func(ctx context.Context) error
		// SDK retries idempotent operations only
		idempotent bool
	}{
		{"head-bucket", func(ctx context.Context) error {
			_, err := gcsBucket(ctx, client, bucket).Attrs(ctx)
			return err
		}, true},
		{"head", func(ctx context.Context) error {
			_, err := gcsBucket(ctx, client, bucket).Object(key).Attrs(ctx)
			return err
		}, true},
		{"get", func(ctx context.Context) error {
			_, err := gcsBucket(ctx, client, bucket).Object(key).NewReader(ctx)
			return err
		}, true},
		{"list", func(ctx context.Context) error {
			_, err := gcsBucket(ctx, client, bucket).Objects(ctx, nil).Next()
			if err == iterator.Done {
				return nil
			}
			return err
		}, true},
		{"delete", func(ctx context.Context) error {
			return gcsBucket(ctx, client, bucket).Object(key).Delete(ctx)
		}, false},
	}
	for _, op := range ops {
		for _, noRetry := range []bool{false, true} {
			ctx, want := context.Background(), int32(1)
			if noRetry {
				ctx = cmn.WithNoRetry(ctx)
			} else if op.idempotent {
				want = cmn.BackendMaxAttempts
			}
			n.Store(0)
			err := op.call(ctx)
			tassert.Fatalf(t, err != nil, "%s(no-retry=%t): expected error", op.name, noRetry)
			got := n.Load()
			tassert.Fatalf(t, got == want, "%s(no-retry=%t): expected %d request(s), got %d", op.name, noRetry, want, got)
		}
	}
}

func TestGCPBackendPutRetry(t *testing.T) {
	for _, tc := range []struct {
		name         string
		size         int
		noRetry      bool
		failAt       int32
		status       int
		wantRequests int32
	}{
		{name: "multipart-crc", size: 1024, wantRequests: 1},
		{name: "resumable-crc", size: 17 * cos.MiB, wantRequests: 3},
		{name: "multipart-throttled", size: 1024, failAt: 1, status: http.StatusServiceUnavailable, wantRequests: 1},
		{name: "session-throttled", size: 17 * cos.MiB, failAt: 1, status: http.StatusTooManyRequests, wantRequests: 1},
		{name: "chunk-throttled", size: 17 * cos.MiB, failAt: 2, status: http.StatusServiceUnavailable, wantRequests: 2},
		{name: "chunk-throttled-on-reissue", size: 17 * cos.MiB, noRetry: true, failAt: 3, status: http.StatusServiceUnavailable, wantRequests: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := strings.Repeat("x", tc.size)
			var crc [4]byte
			binary.BigEndian.PutUint32(crc[:], crc32.Checksum([]byte(data), crc32.MakeTable(crc32.Castagnoli)))
			wantCRC := base64.StdEncoding.EncodeToString(crc[:])
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := requests.Add(1)
				w.Header().Set(cos.HdrContentType, "application/json")
				if r.Method != http.MethodPost || n > tc.wantRequests {
					t.Errorf("unexpected request %d: %s %s", n, r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if n == tc.failAt {
					_, _ = io.Copy(io.Discard, r.Body)
					w.WriteHeader(tc.status)
					_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":"retry test"}}`, tc.status)
					return
				}
				switch {
				case r.URL.Query().Get("uploadType") == "resumable":
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Location", "http://"+r.Host+"/session")
					return
				case r.URL.Path == "/session":
					_, _ = io.Copy(io.Discard, r.Body)
					if strings.HasSuffix(r.Header.Get("Content-Range"), "/*") {
						w.Header().Set("X-Http-Status-Code-Override", "308")
						return
					}
					if got := r.Header.Get("X-Goog-Hash"); got != "crc32c="+wantCRC {
						t.Errorf("final chunk checksum = %q, want crc32c=%s", got, wantCRC)
					}
				case r.URL.Query().Get("uploadType") == "multipart":
					_, params, err := mime.ParseMediaType(r.Header.Get(cos.HdrContentType))
					if err != nil {
						t.Errorf("parse multipart content type: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					part, err := multipart.NewReader(r.Body, params["boundary"]).NextPart()
					var metadata struct {
						CRC string `json:"crc32c"`
					}
					if err != nil || json.NewDecoder(part).Decode(&metadata) != nil || metadata.CRC != wantCRC {
						t.Errorf("multipart checksum = %q, want %s", metadata.CRC, wantCRC)
					}
					_, _ = io.Copy(io.Discard, r.Body)
				default:
					t.Errorf("unexpected upload request: %s", r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				_, _ = fmt.Fprintf(w, `{"name":"obj","generation":"42","etag":"uploaded","crc32c":%q}`, wantCRC)
			}))
			t.Cleanup(srv.Close)

			client, err := gcsNewClient(t.Context(), []option.ClientOption{
				option.WithEndpoint(srv.URL + "/storage/v1/"),
				option.WithoutAuthentication(),
				option.WithHTTPClient(srv.Client()),
			})
			tassert.CheckFatal(t, err)
			t.Cleanup(func() { client.Close() })
			bp := &gsbp{t: &coremock.TargetMock{}, dfltSess: gcpSess{client: client}}
			bp.dfltOnce.Do(func() {})
			lom := &core.LOM{ObjName: "obj"}
			lom.Bck().Name, lom.Bck().Provider = "bucket", apc.GCP
			ctx := t.Context()
			if tc.noRetry {
				ctx = cmn.WithNoRetry(ctx)
			}
			body := io.NopCloser(strings.NewReader(data))
			code, err := bp.PutObj(ctx, body, lom, nil)
			if tc.failAt == 0 {
				tassert.CheckFatal(t, err)
				if version := lom.ObjAttrs().Version(); version != "42" {
					t.Errorf("committed version = %q, want 42", version)
				}
			} else if code != tc.status || !cmn.IsErrTooManyRequests(err) {
				t.Errorf("PUT returned (%d, %v), want throttling error %d", code, err, tc.status)
			}
			if got := requests.Load(); got != tc.wantRequests {
				t.Errorf("got %d requests, want %d", got, tc.wantRequests)
			}
		})
	}
}

//
// multipart metadata --------------------------------------------------------
//

func TestGCPStartMptMetadata(t *testing.T) {
	const contentType = "application/x-multipart-test"
	client := &http.Client{Transport: mptMetadataTransport(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get(cos.HdrContentType) != contentType || r.Header.Get("X-Goog-Meta-Suite") != "multipart" {
			t.Errorf("start-mpt headers: %v", r.Header)
		}
		if r.Header.Get("X-Goog-Meta-Ais-Cksum-Type") != "" {
			t.Error("forwarded a client-supplied AIS checksum")
		}
		body := `<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>`
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})}
	bp := &gsbp{dfltSess: gcpSess{httpClient: client}}
	bp.dfltOnce.Do(func() {})
	lom := &core.LOM{ObjName: "object"}
	lom.Bck().Name, lom.Bck().Provider = "bucket", apc.GCP
	lom.SetCustomKey(cos.HdrContentType, contentType)
	req := httptest.NewRequest(http.MethodPost, "http://ais.invalid/v1/objects/bucket/object", http.NoBody)
	req.Header.Set(cos.HdrContentType, cos.ContentJSON)
	req.Header.Set("X-Amz-Meta-Suite", "multipart")
	req.Header.Set("X-Amz-Meta-Ais-Cksum-Type", "md5")
	id, _, err := bp.StartMpt(t.Context(), lom, req)
	if err != nil || id != "upload-1" {
		t.Fatalf("start: id=%q, err=%v", id, err)
	}
}

// transport adapter for XML endpoints with fixed production URLs
type mptMetadataTransport func(*http.Request) (*http.Response, error)

func (f mptMetadataTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

//
// oci ======================================================================
//

type testOCIConfigProvider struct {
	key    *rsa.PrivateKey
	region string
}

func newTestOCIConfigProvider(t *testing.T, region string) ocicmn.ConfigurationProvider {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("failed to generate test RSA key: %v", err)
	}
	return testOCIConfigProvider{key: key, region: region}
}

func (p testOCIConfigProvider) Region() (string, error)       { return p.region, nil }
func (testOCIConfigProvider) KeyFingerprint() (string, error) { return "aa:bb:cc", nil }
func (testOCIConfigProvider) UserOCID() (string, error) {
	return "ocid1.user.oc1..exampleuniqueID", nil
}
func (testOCIConfigProvider) TenancyOCID() (string, error) {
	return "ocid1.tenancy.oc1..exampleuniqueID", nil
}
func (p testOCIConfigProvider) PrivateRSAKey() (*rsa.PrivateKey, error) { return p.key, nil }
func (testOCIConfigProvider) KeyID() (string, error) {
	return "ocid1.tenancy.oc1..example/ocid1.user.oc1..example/aa:bb:cc", nil
}
func (testOCIConfigProvider) AuthType() (ocicmn.AuthConfig, error) {
	return ocicmn.AuthConfig{AuthType: ocicmn.UserPrincipal}, nil
}

func TestOCIRegionForBck(t *testing.T) {
	bp := &ocibp{defaultRegion: "us-ashburn-1"}

	if got := bp.regionForBck(nil); got != "us-ashburn-1" {
		t.Fatalf("expected default region, got %q", got)
	}

	bck := &cmn.Bck{
		Name:     "bucket",
		Provider: apc.OCI,
		Props: &cmn.Bprops{
			Extra: cmn.ExtraProps{
				OCI: cmn.ExtraPropsOCI{Region: "us-phoenix-1"},
			},
		},
	}
	if got := bp.regionForBck(bck); got != "us-phoenix-1" {
		t.Fatalf("expected per-bucket region, got %q", got)
	}
}

func TestOCIFetchCliConfigInstancePrincipalExplicitRegion(t *testing.T) {
	orig := newOCIInstancePrincipalProvider
	defer func() { newOCIInstancePrincipalProvider = orig }()

	var gotRegion string
	newOCIInstancePrincipalProvider = func(region string) (ocicmn.ConfigurationProvider, error) {
		gotRegion = region
		return newTestOCIConfigProvider(t, "us-phoenix-1"), nil
	}

	t.Setenv(env.OCIInstancePrincipalAuth, "true")
	t.Setenv(env.OCIRegion, "us-phoenix-1")
	t.Setenv(env.OCICompartmentOCID, "ocid1.compartment.oc1..example")

	bp := &ocibp{}
	if err := bp.fetchCliConfig(); err != nil {
		t.Fatalf("fetchCliConfig failed: %v", err)
	}
	if gotRegion != "us-phoenix-1" {
		t.Fatalf("expected explicit region to be passed through, got %q", gotRegion)
	}
	if bp.defaultRegion != "us-phoenix-1" {
		t.Fatalf("expected default region to be set, got %q", bp.defaultRegion)
	}
	if bp.compartmentOCID != "ocid1.compartment.oc1..example" {
		t.Fatalf("expected compartment OCID to be preserved, got %q", bp.compartmentOCID)
	}
}

func TestOCIFetchCliConfigInstancePrincipalInferredRegion(t *testing.T) {
	orig := newOCIInstancePrincipalProvider
	defer func() { newOCIInstancePrincipalProvider = orig }()

	newOCIInstancePrincipalProvider = func(region string) (ocicmn.ConfigurationProvider, error) {
		if region != "" {
			t.Fatalf("expected empty region override, got %q", region)
		}
		return newTestOCIConfigProvider(t, "us-ashburn-1"), nil
	}

	t.Setenv(env.OCIInstancePrincipalAuth, "true")
	t.Setenv(env.OCIRegion, "")

	bp := &ocibp{}
	if err := bp.fetchCliConfig(); err != nil {
		t.Fatalf("fetchCliConfig failed: %v", err)
	}
	if bp.defaultRegion != "us-ashburn-1" {
		t.Fatalf("expected provider region to be used, got %q", bp.defaultRegion)
	}
}

func TestOCIFetchCliConfigInstancePrincipalRequiresRegion(t *testing.T) {
	orig := newOCIInstancePrincipalProvider
	defer func() { newOCIInstancePrincipalProvider = orig }()

	newOCIInstancePrincipalProvider = func(_ string) (ocicmn.ConfigurationProvider, error) {
		return newTestOCIConfigProvider(t, ""), nil
	}

	t.Setenv(env.OCIInstancePrincipalAuth, "true")
	t.Setenv(env.OCIRegion, "")

	bp := &ocibp{}
	err := bp.fetchCliConfig()
	if err == nil {
		t.Fatal("expected missing region to fail")
	}
	if !strings.Contains(err.Error(), env.OCIRegion) {
		t.Fatalf("expected error to mention %s, got %v", env.OCIRegion, err)
	}
}

func TestOCIPutClosesReaderOnInvalidRegion(t *testing.T) {
	r, err := os.Open(os.DevNull)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { _ = r.Close() })
	bp := &ocibp{defaultRegion: "attacker.test"}
	_, err = bp.PutObj(t.Context(), r, conditionalLOM(), nil)
	tassert.Fatalf(t, err != nil, "expected invalid region")
	_, err = r.Stat()
	tassert.Errorf(t, errors.Is(err, os.ErrClosed), "upload reader still open: %v", err)
}

func TestOCIClientRejectsInvalidRegion(t *testing.T) {
	provider := newTestOCIConfigProvider(t, "us-ashburn-1")
	bck := &cmn.Bck{Provider: apc.OCI, Props: &cmn.Bprops{}}
	for _, region := range []string{"attacker.test", "us-unknown-1"} {
		bp := &ocibp{defaultRegion: "us-ashburn-1", configurationProvider: provider}
		bck.Props.Extra.OCI.Region = region
		if client, _, err := bp.ociClient(bck); err == nil || client != nil {
			t.Errorf("accepted stored OCI region %q", region)
		}
		bp.defaultRegion = region
		if client, _, err := bp.ociClient(nil); err == nil || client != nil {
			t.Errorf("accepted invalid default region %q", region)
		}
		if _, ok := bp.clients.Load(region); ok {
			t.Errorf("cached client for invalid region %q", region)
		}
	}
}

func TestOCIClientCreatesRegionClientOnce(t *testing.T) {
	bp := &ocibp{
		defaultRegion:         "IAD",
		configurationProvider: newTestOCIConfigProvider(t, "us-ashburn-1"),
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	clients := make(chan *ocios.ObjectStorageClient, 8)
	errs := make(chan error, 8)

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			client, _, err := bp.ociClient(nil)
			if err == nil {
				clients <- client
			}
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(clients)
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("ociClient failed: %v", err)
		}
	}
	var first *ocios.ObjectStorageClient
	for client := range clients {
		if first == nil {
			first = client
			continue
		}
		if first != client {
			t.Fatal("expected all goroutines to receive the same cached client instance")
		}
	}
}

// tell missing object from missing bucket
func TestCloudObjNotFound(t *testing.T) {
	awsErr := func(status int, err error) error {
		resp := &smithyhttp.Response{Response: &http.Response{StatusCode: status}}
		return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{Response: resp, Err: err}}
	}
	bck := &cmn.Bck{Name: "bck", Provider: apc.AWS}
	for _, tc := range []struct {
		name     string
		err      error
		notFound bool
	}{
		{"head", awsErr(http.StatusNotFound, &s3types.NotFound{}), true}, // same for a missing bucket (see NOTE in cmn/err.go)
		{"get", awsErr(http.StatusNotFound, &s3types.NoSuchKey{}), true},
		{"bucket", awsErr(http.StatusNotFound, &s3types.NoSuchBucket{}), false},
		{"redirect", awsErr(http.StatusMovedPermanently, &smithy.GenericAPIError{Code: "PermanentRedirect"}), false},
		{"forbidden", awsErr(http.StatusForbidden, &smithy.GenericAPIError{Code: "Forbidden"}), false},
	} {
		ecode, err := awsErrorToAISError(tc.err, bck, "obj")
		tassert.Errorf(t, cmn.IsErrRemoteObjNotFound(err, ecode) == tc.notFound, "aws %s: %d, %v", tc.name, ecode, err)
	}
	for code, notFound := range map[bloberror.Code]bool{bloberror.BlobNotFound: true, bloberror.ContainerNotFound: false} {
		ecode, err := azureErrorToAISError(&azcore.ResponseError{StatusCode: http.StatusNotFound, ErrorCode: string(code)}, bck, "obj")
		tassert.Errorf(t, cmn.IsErrRemoteObjNotFound(err, ecode) == notFound, "azure %s: %d, %v", code, ecode, err)
	}
}

// preserve the SDK error when classifying 429 and 503 for AIS retries
func TestOCIErrorToAISErrorThrottling(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			errSDK := errors.New(http.StatusText(status))
			resp := ocios.GetObjectResponse{RawResponse: &http.Response{StatusCode: status}}
			code, err := ociErrorToAISError("GetObj", "test-bucket", "test/object", "", errSDK, resp)
			if code != status || err == nil || !cmn.IsErrTooManyRequests(err) {
				t.Fatalf("code=%d err=%v, want throttling error %d", code, err, status)
			}
			if msg := err.Error(); msg != errSDK.Error() {
				t.Fatalf("error text should carry the SDK message, got %q", msg)
			}
		})
	}
}

type conditionalOCITransport struct {
	sync.Mutex
	value, etag string
	exists      bool
	calls       int
}

func (s *conditionalOCITransport) Do(r *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	s.Lock()
	defer s.Unlock()
	s.calls++
	status, response := http.StatusOK, "{}"
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	match, none := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
	if (none == "*" && s.exists) || (match != "" && (!s.exists || match != s.etag)) {
		status, response = http.StatusPreconditionFailed, `{"code":"PreconditionFailed","message":"predicate failed"}`
	} else {
		s.exists, s.value, s.etag = true, string(body), fmt.Sprintf("opaque-%d", s.calls)
		h.Set("ETag", s.etag)
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(response)), Request: r}, nil
}

func conditionalOCIBackend(t *testing.T) (*ocibp, *conditionalOCITransport) {
	t.Helper()
	client, err := ocios.NewObjectStorageClientWithConfigurationProvider(newTestOCIConfigProvider(t, "us-ashburn-1"))
	if err != nil {
		t.Fatal(err)
	}
	transport := &conditionalOCITransport{}
	client.HTTPClient = transport
	client.Host = "http://oci.invalid"
	bp := &ocibp{namespace: "ns", defaultRegion: "us-ashburn-1", mpuThreshold: 1 << 30}
	bp.clients.Store("us-ashburn-1", &client)
	return bp, transport
}

func conditionalLOM() *core.LOM {
	lom := &core.LOM{ObjName: "manifest"}
	*lom.Bck() = meta.Bck{Name: "bucket", Provider: apc.OCI, Props: &cmn.Bprops{}}
	lom.SetCksum(cos.NoneCksum)
	return lom
}

func conditionalRequest(header, value string) *http.Request {
	r, _ := http.NewRequest(http.MethodPut, "http://ais.invalid/s3/bucket/manifest", http.NoBody)
	if header != "" {
		r.Header.Set(header, value)
	}
	return r
}

func TestOCIConditionalWire(t *testing.T) {
	bp, transport := conditionalOCIBackend(t)
	put := func(value, header, condition string) (int, error) {
		return bp.PutObj(context.Background(), io.NopCloser(strings.NewReader(value)), conditionalLOM(), conditionalRequest(header, condition))
	}
	if code, err := put("original", "If-None-Match", "*"); code != 0 || err != nil {
		t.Fatalf("initial create: %d %v", code, err)
	}
	original := cmn.QuoteETag(transport.etag)
	if code, err := put("lost", "If-None-Match", "*"); code != 412 || err == nil {
		t.Fatalf("create-only overwrite: %d %v", code, err)
	}
	if transport.value != "original" {
		t.Fatal("rejected create overwrote bytes")
	}
	if code, err := put("lost", "If-Match", `"stale"`); code != 412 || err == nil {
		t.Fatalf("stale ETag: %d %v", code, err)
	}
	if code, err := put("updated", "If-Match", original); code != 0 || err != nil {
		t.Fatalf("valid ETag: %d %v", code, err)
	}
	if transport.value != "updated" {
		t.Fatal("valid replacement was not persisted")
	}
	if code, err := put("lost", "If-Match", original); code != 412 || err == nil {
		t.Fatalf("reused ETag: %d %v", code, err)
	}
	if code, err := put("bare", "If-Match", transport.etag); code != 0 || err != nil {
		t.Fatalf("bare ETag: %d %v", code, err)
	}
	if transport.value != "bare" {
		t.Fatal("bare-ETag replacement was not persisted")
	}
}

func TestOCIConditionalMultipartCommit(t *testing.T) {
	bp, transport := conditionalOCIBackend(t)
	complete := func(header, value string) (int, error) {
		_, _, code, err := bp.CompleteMpt(context.Background(), conditionalLOM(), conditionalRequest(header, value), "upload", nil, nil)
		return code, err
	}
	if code, err := complete("If-None-Match", "*"); code != 0 || err != nil {
		t.Fatalf("initial completion %d %v", code, err)
	}
	etag, value := transport.etag, transport.value
	if code, err := complete("If-None-Match", "*"); code != 412 || err == nil {
		t.Fatalf("duplicate completion %d %v", code, err)
	}
	if transport.etag != etag || transport.value != value {
		t.Fatal("failed completion changed object")
	}
	if code, err := complete("If-Match", cmn.QuoteETag(etag)); code != 0 || err != nil {
		t.Fatalf("valid completion %d %v", code, err)
	}
}

func TestOCIConditionalInvalidHeader(t *testing.T) {
	// (other values are forwarded as is: the remote store decides)
	for _, tc := range []struct{ key, value string }{
		{"If-Match", ""}, {"If-Match", `""`}, {"If-None-Match", " "},
	} {
		bp, transport := conditionalOCIBackend(t)
		code, err := bp.PutObj(context.Background(), io.NopCloser(strings.NewReader("must-not-write")), conditionalLOM(), conditionalRequest(tc.key, tc.value))
		if code != 400 || err == nil || transport.calls != 0 {
			t.Fatalf("%s=%q code=%d err=%v calls=%d", tc.key, tc.value, code, err, transport.calls)
		}
	}
}

type failingOCIWriteTransport struct {
	match, none   string
	errorCode     string
	abortUploadID string
	status        int
	abortStatus   int
	aborts        int
	failPart      bool
}

func (s *failingOCIWriteTransport) Do(r *http.Request) (*http.Response, error) {
	status, body := s.status, `{"code":"PreconditionFailed","message":"rejected condition"}`
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	if s.status == http.StatusConflict {
		body = `{"code":"ConcurrentObjectUpdate","message":"competing update"}`
	}
	if s.errorCode != "" {
		body = `{"code":"` + s.errorCode + `","message":"rejected condition"}`
	}
	switch {
	case r.Method == http.MethodDelete:
		s.aborts++
		s.abortUploadID = r.URL.Query().Get("uploadId")
		status, body = http.StatusNoContent, ""
		if s.abortStatus != 0 {
			status, body = s.abortStatus, `{"code":"AbortRejected","message":"cleanup failed"}`
		}
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/u"):
		status, body = http.StatusOK, `{"uploadId":"upload","object":"manifest"}`
	case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/u/") && !s.failPart:
		status, body = http.StatusOK, ""
		h.Set("ETag", "part-etag")
	case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/u/"):
		s.match, s.none = r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
		if status == http.StatusOK {
			h.Set("ETag", "object-etag")
		}
	case s.status == http.StatusOK:
		h.Set("ETag", "object-etag")
	}
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

func TestOCIConditionalConflictCode(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		t.Run(strconv.FormatBool(conditional), func(t *testing.T) {
			bp, _ := conditionalOCIBackend(t)
			client, _, err := bp.ociClient(conditionalLOM().Bck().RemoteBck())
			if err != nil {
				t.Fatal(err)
			}
			client.HTTPClient = &failingOCIWriteTransport{status: http.StatusConflict}
			request := conditionalRequest("", "")
			if conditional {
				request = conditionalRequest("If-None-Match", "*")
			}
			status, err := bp.PutObj(t.Context(), io.NopCloser(strings.NewReader("value")), conditionalLOM(), request)
			if status != http.StatusConflict || err == nil {
				t.Fatalf("status=%d err=%v", status, err)
			}
			wire := cmn.AsErrHTTP(err)
			if conditional && (wire == nil || wire.TypeCode != cmn.TcodeCondWriteConflict) {
				t.Fatalf("incorrect conditional error: %v", err)
			}
			if !conditional && wire != nil && wire.TypeCode == cmn.TcodeCondWriteConflict {
				t.Fatal("unconditional conflict was misclassified")
			}
		})
	}
}

func TestOCIConditionalAutomaticMultipart(t *testing.T) {
	tests := []struct {
		name, errorCode string
		status          int
		abortStatus     int
		wantAborts      int
	}{
		{name: "success", status: http.StatusOK},
		{name: "precondition", status: http.StatusPreconditionFailed, wantAborts: 1},
		{name: "conflict", status: http.StatusConflict, wantAborts: 1},
		{name: "precondition-abort-fails", status: http.StatusPreconditionFailed, abortStatus: http.StatusServiceUnavailable, wantAborts: 1},
		{name: "conflict-abort-fails", status: http.StatusConflict, abortStatus: http.StatusBadRequest, wantAborts: 1},
		{name: "other-conflict", status: http.StatusConflict, errorCode: "UnrelatedConflict", wantAborts: 1},
		{name: "server-error", status: http.StatusInternalServerError, errorCode: "InternalServerError", wantAborts: 1},
	}
	for _, test := range tests {
		for _, header := range []string{"If-Match", "If-None-Match"} {
			t.Run(test.name+"/"+header, func(t *testing.T) {
				bp, _ := conditionalOCIBackend(t)
				bp.mpuThreshold, bp.mpuSegmentMaxSize, bp.mpuMaxThreads, bp.mpThreadPoolSize = 4, 16, 1, 1
				bp.mpChildPendingList = list.New()
				lom := conditionalLOM()
				lom.SetSize(8)
				client, _, err := bp.ociClient(lom.Bck().RemoteBck())
				if err != nil {
					t.Fatal(err)
				}
				retry := ocicmn.NewRetryPolicy(2, ocicmn.DefaultShouldRetryOperation, func(ocicmn.OCIOperationResponse) time.Duration { return 0 })
				client.Configuration.RetryPolicy = &retry
				transport := &failingOCIWriteTransport{status: test.status, errorCode: test.errorCode, abortStatus: test.abortStatus}
				client.HTTPClient = transport
				value := "*"
				if header == "If-Match" {
					value = `"opaque-etag"`
				}
				code, err := bp.PutObj(t.Context(), io.NopCloser(strings.NewReader("original")), lom, conditionalRequest(header, value))
				wantCode := test.status
				if test.status == http.StatusOK {
					wantCode = 0
				}
				if code != wantCode || (err == nil) != (test.status == http.StatusOK) {
					t.Fatalf("code=%d err=%v", code, err)
				}
				if err != nil && strings.Contains(err.Error(), "AbortRejected") {
					t.Fatalf("cleanup replaced the original commit error: %v", err)
				}
				if test.status == http.StatusConflict && test.errorCode == "" {
					wire := cmn.AsErrHTTP(err)
					if wire == nil || wire.TypeCode != cmn.TcodeCondWriteConflict {
						t.Fatalf("lost conditional conflict identity: %v", err)
					}
				}
				if (header == "If-Match" && (transport.match != "opaque-etag" || transport.none != "")) ||
					(header == "If-None-Match" && (transport.none != "*" || transport.match != "")) {
					t.Fatalf("commit conditions: match=%q none=%q", transport.match, transport.none)
				}
				if transport.aborts != test.wantAborts {
					t.Fatalf("aborts=%d, want %d", transport.aborts, test.wantAborts)
				}
				if test.wantAborts != 0 && transport.abortUploadID != "upload" {
					t.Fatalf("abort must use the failed upload ID: id=%q", transport.abortUploadID)
				}
			})
		}
	}
}

// abort the upload and preserve throttling errors from failed parts
func TestOCIAutomaticMultipartPartFailure(t *testing.T) {
	for _, tc := range []struct {
		status, wantCode int
		errorCode        string
	}{
		{http.StatusBadRequest, 0, "InvalidParameter"},
		{http.StatusTooManyRequests, http.StatusTooManyRequests, "TooManyRequests"},
		{http.StatusServiceUnavailable, http.StatusServiceUnavailable, "ServiceUnavailable"},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			bp, _ := conditionalOCIBackend(t)
			bp.mpuThreshold, bp.mpuSegmentMaxSize, bp.mpuMaxThreads, bp.mpThreadPoolSize = 4, 16, 1, 1
			bp.mpChildPendingList = list.New()
			lom := conditionalLOM()
			lom.SetSize(8)
			client, _, err := bp.ociClient(lom.Bck().RemoteBck())
			tassert.CheckFatal(t, err)
			transport := &failingOCIWriteTransport{status: tc.status, errorCode: tc.errorCode, failPart: true}
			client.HTTPClient = transport
			ctx := cmn.WithNoRetry(t.Context())
			code, err := bp.PutObj(ctx, io.NopCloser(strings.NewReader("original")), lom, conditionalRequest("If-None-Match", "*"))
			if err == nil || transport.aborts != 1 {
				t.Fatalf("code=%d err=%v aborts=%d, want failed upload and one abort", code, err, transport.aborts)
			}
			if code != tc.wantCode || cmn.IsErrTooManyRequests(err) != (tc.wantCode != 0) {
				t.Fatalf("code=%d err=%v, want code %d", code, err, tc.wantCode)
			}
			if transport.match != "" || transport.none != "" {
				t.Fatal("failed part upload reached multipart completion")
			}
		})
	}
}

const ociMetadataRangeETag = "remote-etag"

func TestOCIRangeReadsPreserveObjectAttributes(t *testing.T) {
	client, err := ocios.NewObjectStorageClientWithConfigurationProvider(newTestOCIConfigProvider(t, "us-ashburn-1"))
	tassert.CheckFatal(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("If-Match"); got != ociMetadataRangeETag {
			t.Errorf("If-Match = %q, want %q", got, ociMetadataRangeETag)
		}
		serveOCIMetadataRange(w, r)
	}))
	t.Cleanup(server.Close)
	client.Host = server.URL
	bp := &ocibp{namespace: "namespace", defaultRegion: "us-ashburn-1"}
	bp.clients.Store(bp.defaultRegion, &client)
	lom := &core.LOM{ObjName: "object"}
	lom.Bck().Name, lom.Bck().Provider = "bucket", apc.OCI
	lom.ObjAttrs().Size = 20
	lom.ObjAttrs().CustomMD = cos.StrKVs{"sentinel": "unchanged"}
	before := *lom.ObjAttrs()
	before.CustomMD = maps.Clone(before.CustomMD)
	// Check once before concurrency so a metadata mutation fails deterministically.
	checkOCIMetadataRange(t, bp, lom)
	tassert.Fatalf(t, reflect.DeepEqual(*lom.ObjAttrs(), before), "range GET changed object attributes")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { checkOCIMetadataRange(t, bp, lom) })
	}
	wg.Wait()
	tassert.Errorf(t, reflect.DeepEqual(*lom.ObjAttrs(), before), "concurrent range GETs changed object attributes")
}

func serveOCIMetadataRange(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("ETag", ociMetadataRangeETag)
	w.Header().Set("Opc-Meta-Env", "remote")
	w.Header().Set("Content-Type", "application/x-range-test")
	w.Header().Set("Content-Length", "5")
	w.Header().Set("Content-Range", "bytes 2-6/20")
	w.WriteHeader(http.StatusPartialContent)
	_, _ = io.WriteString(w, "range")
}

func checkOCIMetadataRange(t *testing.T, bp *ocibp, lom *core.LOM) {
	t.Helper()
	res := bp.GetObjReader(t.Context(), lom, 2, 5, &core.ObjPin{ETag: ociMetadataRangeETag})
	if res.Err != nil {
		t.Error(res.Err)
		return
	}
	body, readErr := io.ReadAll(res.R)
	closeErr := res.R.Close()
	tassert.CheckError(t, readErr)
	tassert.CheckError(t, closeErr)
	tassert.Errorf(t, string(body) == "range" && res.Size == 5, "range GET returned size=%d, body=%q", res.Size, body)
	tassert.Errorf(t, res.ExpCksum == nil, "range GET returned a whole-object checksum")
}

// respond to every request with 503; count requests
type retryOCITransport struct{ n atomic.Int32 }

func (s *retryOCITransport) Do(r *http.Request) (*http.Response, error) {
	s.n.Add(1)
	if r.Body != nil {
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
	}
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	body := `{"code":"ServiceUnavailable","message":"retry test"}`
	return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

// client: at most cmn.BackendMaxAttempts unless OCI_SDK_DEFAULT_RETRY_ENABLED is set;
// with cmn.WithNoRetry: exactly one, regardless
func TestOCIRetryAttempts(t *testing.T) {
	orig := sdkRetryDflt
	sdkRetryDflt.noBackoff = true
	t.Cleanup(func() { sdkRetryDflt = orig })

	ops := []struct {
		name string
		call func(ctx context.Context, bp *ocibp) error
	}{
		{"head", func(ctx context.Context, bp *ocibp) error {
			_, _, err := bp.HeadObj(ctx, conditionalLOM(), nil)
			return err
		}},
		{"get", func(ctx context.Context, bp *ocibp) error {
			res := bp.GetObjReader(ctx, conditionalLOM(), 0, 16, &core.ObjPin{ETag: "etag"})
			return res.Err
		}},
		{"list", func(ctx context.Context, bp *ocibp) error {
			_, err := bp.ListObjects(ctx, conditionalLOM().Bck(), &apc.LsoMsg{}, &cmn.LsoRes{})
			return err
		}},
		{"put", func(ctx context.Context, bp *ocibp) error {
			_, err := bp.PutObj(ctx, io.NopCloser(strings.NewReader("value")), conditionalLOM(), nil)
			return err
		}},
		{"delete", func(ctx context.Context, bp *ocibp) error {
			_, err := bp.DeleteObj(ctx, conditionalLOM())
			return err
		}},
		{"put-mpu", func(ctx context.Context, bp *ocibp) error {
			bp.mpuThreshold, bp.mpuSegmentMaxSize, bp.mpuMaxThreads, bp.mpThreadPoolSize = 4, 16, 1, 1
			bp.mpChildPendingList = list.New()
			lom := conditionalLOM()
			lom.SetSize(8)
			_, err := bp.PutObj(ctx, io.NopCloser(strings.NewReader("original")), lom, nil)
			return err
		}},
		{"start-mpt", func(ctx context.Context, bp *ocibp) error {
			_, _, err := bp.StartMpt(ctx, conditionalLOM(), nil)
			return err
		}},
		{"put-mpt-part", func(ctx context.Context, bp *ocibp) error {
			_, _, err := bp.PutMptPart(ctx, conditionalLOM(), cos.NewByteReader([]byte("part")), nil, "upload", 4, 1)
			return err
		}},
		{"complete-mpt", func(ctx context.Context, bp *ocibp) error {
			_, _, _, err := bp.CompleteMpt(ctx, conditionalLOM(), nil, "upload", nil, apc.MptCompletedParts{{PartNumber: 1, ETag: "etag"}})
			return err
		}},
		{"abort-mpt", func(ctx context.Context, bp *ocibp) error {
			_, err := bp.AbortMpt(ctx, conditionalLOM(), nil, "upload")
			return err
		}},
	}
	for _, tc := range []struct {
		env          string
		wantUnmarked int32
	}{
		{"", cmn.BackendMaxAttempts},
		{"false", 1}, // operator setting takes precedence (OCI_SDK_DEFAULT_RETRY_ENABLED=false => no retries)
	} {
		t.Run("env="+tc.env, func(t *testing.T) {
			t.Setenv("OCI_SDK_DEFAULT_RETRY_ENABLED", tc.env)
			for _, op := range ops {
				for _, noRetry := range []bool{false, true} {
					bp := &ocibp{
						namespace:             "ns",
						defaultRegion:         "us-ashburn-1",
						configurationProvider: newTestOCIConfigProvider(t, "us-ashburn-1"),
						mpuThreshold:          1 << 30,
						maxPageSize:           1000,
					}
					client, _, err := bp.ociClient(nil)
					tassert.CheckFatal(t, err)
					transport := &retryOCITransport{}
					client.HTTPClient = transport
					client.Host = "http://oci.invalid"

					ctx, want := context.Background(), tc.wantUnmarked
					if noRetry {
						ctx, want = cmn.WithNoRetry(ctx), 1
					}
					err = op.call(ctx, bp)
					tassert.Fatalf(t, err != nil, "%s(no-retry=%t): expected error", op.name, noRetry)
					got := transport.n.Load()
					tassert.Fatalf(t, got == want, "%s(no-retry=%t): expected %d request(s), got %d", op.name, noRetry, want, got)
				}
			}
		})
	}
}

//
// multipart metadata --------------------------------------------------------
//

func TestOCIStartMptMetadata(t *testing.T) {
	const contentType = "application/x-multipart-test"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var details ocios.CreateMultipartUploadDetails
		if err := json.NewDecoder(r.Body).Decode(&details); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if details.ContentType == nil || *details.ContentType != contentType {
			t.Errorf("object Content-Type: %v", details.ContentType)
		}
		if details.Metadata["opc-meta-suite"] != "multipart" {
			t.Errorf("object metadata: %v", details.Metadata)
		}
		w.Header().Set(cos.HdrContentType, cos.ContentJSON)
		_, _ = io.WriteString(w, `{"uploadId":"upload-1","object":"object"}`)
	}))
	t.Cleanup(server.Close)
	bp, _ := conditionalOCIBackend(t)
	client, _, err := bp.ociClient(nil)
	tassert.CheckFatal(t, err)
	client.HTTPClient, client.Host = server.Client(), server.URL
	lom := conditionalLOM()
	lom.SetCustomKey(cos.HdrContentType, contentType)
	req := httptest.NewRequest(http.MethodPost, "http://ais.invalid/v1/objects/bucket/object", http.NoBody)
	req.Header.Set(cos.HdrContentType, cos.ContentJSON)
	req.Header.Set("X-Amz-Meta-Suite", "multipart")
	id, _, err := bp.StartMpt(t.Context(), lom, req)
	if err != nil || id != "upload-1" {
		t.Fatalf("start: id=%q, err=%v", id, err)
	}
}
