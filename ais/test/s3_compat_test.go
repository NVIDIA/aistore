// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	crand "crypto/rand"
	"crypto/tls"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	aiss3 "github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3manager "github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// When a test here needs `feat.S3ReverseProxy` - and when it does NOT.
//
// By default the proxy answers an object-scoped S3 request with a signed 307; the client
// re-sends to the designated target and the data flows client <=> target. AuthN and
// intra-cluster signing do NOT change this: the signature travels in the redirect URL
// (`svgrp` params), so the target can authenticate a redirected request on its own.
// Enabling reverse proxy "because auth is on" or "intra-cluster signing is enabled" -
// is therefore not required.
// Moreover, it is wrong as it converts AIS proxy/gateway into a data-processing machine.
//
// See docs/s3compat.md, "S3 Clients: Two Distinct Types".
//
// Two things that do make redirects unusable - both are properties of the client:
//
//  1. Presigned requests (feat.S3PresignedRequest). SigV4 signs the host, so a redirect to
//     a target - a different host - cannot verify at the destination.
//  2. Body-carrying requests without GetBody. Standard net/http cannot replay a request body across a
//     307, and aws-sdk-go-v2 does not set GetBody by default. PUT / UploadPart therefore fail
//     on redirect unless the client installs `addGetBodyMiddleware` (see TestS3ETag).
//     Over HTTPS, the default trailing checksum also makes the body non-seekable. Clients from
//     config.LoadDefaultConfig and s3manager.Uploader must set RequestChecksumCalculationWhenRequired.
//
// Listing (ListObjects, ListBuckets) never redirects at all - the proxy serves it end to
// end - so listing tests need none of the above.

type customTransport struct {
	pathStyle bool
	rt        http.RoundTripper
}

func (t *customTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasPrefix(req.URL.Path, "/s3") {
		if t.pathStyle {
			req.URL.Path = "/s3" + req.URL.Path
		} else {
			bucket := strings.Split(req.URL.Host, ".")[0]
			u, _ := url.Parse(proxyURL)
			req.URL.Host = u.Host
			req.URL.Path = "/s3/" + bucket + req.URL.Path
		}
	}
	return t.rt.RoundTrip(req)
}

type addGetBodyMiddleware struct{}

func (*addGetBodyMiddleware) ID() string {
	return "AddGetBodyMiddleware"
}

func (*addGetBodyMiddleware) HandleFinalize(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
	req, ok := in.Request.(*smithyhttp.Request)
	if !ok {
		return next.HandleFinalize(ctx, in)
	}

	// NOTE: This fixes a problem with `write: connection reset by peer`.
	delete(req.Header, "Expect")

	if req.IsStreamSeekable() {
		req.GetBody = func() (io.ReadCloser, error) {
			if err := req.RewindStream(); err != nil {
				return nil, err
			}
			return io.NopCloser(req.GetStream()), nil
		}
	}
	return next.HandleFinalize(ctx, in)
}

func removeGeneratedContentType(stack *middleware.Stack) error {
	removeDefault := middleware.SerializeMiddlewareFunc("RemoveGeneratedContentType", func(
		ctx context.Context, in middleware.SerializeInput, next middleware.SerializeHandler,
	) (middleware.SerializeOutput, middleware.Metadata, error) {
		request, ok := in.Request.(*smithyhttp.Request)
		if !ok {
			return middleware.SerializeOutput{}, middleware.Metadata{}, fmt.Errorf("unexpected request type %T", in.Request)
		}
		if smithyhttp.GetIsContentTypeDefaultValue(ctx) {
			request.Header.Del(cos.HdrContentType)
		}
		return next.HandleSerialize(ctx, in)
	})
	return stack.Serialize.Insert(removeDefault, "OperationSerializer", middleware.After)
}

func newCustomTransport(pathStyle bool) *customTransport {
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
	}

	return &customTransport{
		pathStyle: pathStyle,
		rt: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           dialer.DialContext,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
			},
		},
	}
}

func newS3Client(pathStyle bool) *http.Client {
	return &http.Client{
		Transport: newCustomTransport(pathStyle),
	}
}

// getS3Credentials returns appropriate credentials based on cluster auth configuration
// If auth is enabled, returns JWT token from authenticated session
// Otherwise returns anonymous credentials
func getS3Credentials(t *testing.T) aws.CredentialsProvider {
	config, err := api.GetClusterConfig(tools.BaseAPIParams())
	tassert.CheckFatal(t, err)

	if config.Auth.ClientAuthRequired {
		authBP := tools.BaseAPIParams()
		if authBP.Token == "" {
			t.Fatal("Auth is enabled but no token available")
		}
		// Use JWT token via X-Amz-Security-Token header (requires allow_s3_token_compat)
		return credentials.NewStaticCredentialsProvider(
			"dummy-access-key",
			"dummy-secret-key",
			authBP.Token, // JWT as SessionToken
		)
	}

	return aws.AnonymousCredentials{}
}

func setBucketFeatures(t *testing.T, bck cmn.Bck, bprops *cmn.Bprops, nf feat.Flags) {
	if bprops.Features.IsSet(nf) {
		return // nothing to do
	}
	props := &cmn.BpropsToSet{Features: &nf}
	_, err := api.SetBucketProps(baseParams, bck, props)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		// restore original feature flags
		props := &cmn.BpropsToSet{Features: &bprops.Features}
		_, err := api.SetBucketProps(baseParams, bck, props)
		tassert.CheckFatal(t, err)
	})
}

func TestS3TargetEmptyBucket(t *testing.T) {
	smap := tools.GetClusterMap(t, tools.RandomProxyURL(t))
	target, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)

	expectedStatus := http.StatusBadRequest
	expectedCode := aiss3.ErrCodeInvalidRequest
	config := tools.GetClusterConfig(t)
	requiresProxyMediation := config.Auth.RequiresProxyMediation()
	if requiresProxyMediation {
		expectedStatus = http.StatusForbidden
		expectedCode = aiss3.ErrCodeAccessDenied
	}

	targetURL := target.URL(cmn.NetPublic)
	bp := tools.BaseAPIParams(targetURL)
	for _, method := range []string{
		http.MethodDelete, http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
	} {
		t.Run(method, func(t *testing.T) {
			req, err := http.NewRequest(method, targetURL+apc.URLPathS3.S, http.NoBody)
			tassert.CheckFatal(t, err)
			resp, err := bp.Client.Do(req)
			tassert.CheckFatal(t, err)
			defer resp.Body.Close()

			tassert.Fatalf(t, resp.StatusCode == expectedStatus,
				"expected status %d, got %d", expectedStatus, resp.StatusCode)
			if method != http.MethodGet {
				return
			}

			var s3Err aiss3.Error
			tassert.CheckFatal(t, xml.NewDecoder(resp.Body).Decode(&s3Err))
			tassert.Errorf(t, s3Err.Code == expectedCode,
				"expected S3 error code %q, got %q", expectedCode, s3Err.Code)
			if !requiresProxyMediation {
				tassert.Errorf(t, s3Err.Message == "invalid s3 request",
					"unexpected S3 error message %q", s3Err.Message)
			}
		})
	}

	tassert.CheckFatal(t, api.Health(bp))
}

func TestS3BucketSubresources(t *testing.T) {
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	bck := cmn.Bck{Name: "test-s3-sub-" + trand.String(6), Provider: apc.AIS}
	const objName = "keep"
	data := []byte("original")
	check := func(method, query string, want int) {
		t.Run(method+"/"+query, func(t *testing.T) {
			reqURL := proxyURL + apc.URLPathS3.Join(bck.Name) + "?" + query
			req, err := http.NewRequestWithContext(t.Context(), method, reqURL, http.NoBody)
			tassert.CheckFatal(t, err)
			api.SetAuxHeaders(req, &bp)
			resp, err := bp.Client.Do(req)
			tassert.CheckFatal(t, err)
			resp.Body.Close()
			tassert.Errorf(t, resp.StatusCode == want, "expected status %d, got %d", want, resp.StatusCode)

			if want != http.StatusNotFound {
				var got bytes.Buffer
				_, err = api.GetObject(bp, bck, objName, &api.GetArgs{Writer: &got})
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, bytes.Equal(got.Bytes(), data), "unexpected object data %q", got.Bytes())
			}
		})
	}
	check(http.MethodPut, "policy", http.StatusNotFound)
	// must still be able to create the bucket
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	tools.PutObject(t, bck, objName, readers.NewBytes(data), uint64(len(data)))

	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		for _, query := range []string{"cors", "policy=", "lifecycle", "tagging", "encryption", "replication", "unknown"} {
			check(method, query, http.StatusNotImplemented)
		}
		check(method, "cors=%zz", http.StatusBadRequest)
	}
	check(http.MethodPut, "versioning&policy", http.StatusNotImplemented)
	check(http.MethodDelete, "delete&policy", http.StatusNotImplemented)
}

func TestS3RejectsOversizedXMLBody(t *testing.T) {
	proxyURL := tools.RandomProxyURL(t)
	bck := cmn.Bck{Name: "test-s3-xml-limit-" + trand.String(6), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	tests := []struct {
		name, method, query string
		bodySize            int64
	}{
		{"multi-delete", http.MethodPost, aiss3.QparamMultiDelete, 8*cos.MiB + 1},
		{"versioning", http.MethodPut, aiss3.QparamVersioning, 4*cos.KiB + 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reqURL := proxyURL + apc.URLPathS3.Join(bck.Name) + "?" + test.query
			req, err := http.NewRequestWithContext(t.Context(), test.method, reqURL, cos.NopReader(test.bodySize))
			tassert.CheckFatal(t, err)
			req.ContentLength = test.bodySize
			req.Header.Set("Expect", "100-continue") // reject on Content-Length without uploading the body
			bp := tools.BaseAPIParams(proxyURL)
			api.SetAuxHeaders(req, &bp)

			resp, err := bp.Client.Do(req)
			tassert.CheckFatal(t, err)
			defer resp.Body.Close()
			tassert.Fatalf(t, resp.StatusCode == http.StatusRequestEntityTooLarge,
				"expected status %d, got %d", http.StatusRequestEntityTooLarge, resp.StatusCode)
		})
	}
}

// regression (see finLsoA / lsObjsA): lists 5 objects via the real S3
// ListObjectsV2 endpoint with max-keys=2, and uses each page's
// NextContinuationToken to fetch the following page.
func TestS3ListObjectsMaxKeysNextPage(t *testing.T) {
	// NOTE: no reverse proxy - aws-sdk-go-v2 follows `Location` verbatim, and signed
	// redirects are supported under AuthN and intra-cluster signing (docs/s3compat.md)

	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-s3-maxkeys-" + trand.String(6), Provider: apc.AIS}
		objNames = []string{"obj-0", "obj-1", "obj-2", "obj-3", "obj-4"}
	)

	baseParams := tools.BaseAPIParams(proxyURL)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	for _, nm := range objNames {
		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		_, err = api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: nm, Reader: reader})
		tassert.CheckFatal(t, err)
	}

	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	s3Client := s3.NewFromConfig(cfg)

	var seen []string

	// page 1: first 2 objects, must be truncated (3 more remain)
	out, err := s3Client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
		Bucket: aws.String(bck.Name), MaxKeys: aws.Int32(2),
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(out.Contents) == 2, "page 1: expected 2 entries, got %d", len(out.Contents))
	tassert.Fatalf(t, out.IsTruncated != nil && *out.IsTruncated, "page 1: expected IsTruncated=true")
	tassert.Fatalf(t, out.NextContinuationToken != nil && *out.NextContinuationToken != "",
		"page 1: expected a next-continuation-token")
	token := aws.ToString(out.NextContinuationToken)
	uuid, marker := aiss3.DecodeToken(token)
	tassert.Fatalf(t, cos.IsValidUUID(uuid) && marker == objNames[1],
		"page 1: unexpected compound token: uuid=%q, marker=%q", uuid, marker)
	for _, o := range out.Contents {
		seen = append(seen, *o.Key)
	}

	// page 2: next 2 objects, using the token page 1 returned
	out, err = s3Client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
		Bucket: aws.String(bck.Name), MaxKeys: aws.Int32(2), ContinuationToken: out.NextContinuationToken,
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(out.Contents) == 2, "page 2: expected 2 entries, got %d", len(out.Contents))
	tassert.Fatalf(t, out.IsTruncated != nil && *out.IsTruncated, "page 2: expected IsTruncated=true (1 more object remains)")
	tassert.Fatalf(t, aws.ToString(out.ContinuationToken) == token, "page 2: must echo the incoming wire token")
	token = aws.ToString(out.NextContinuationToken)
	nextUUID, marker := aiss3.DecodeToken(token)
	tassert.Fatalf(t, nextUUID == uuid && marker == objNames[3],
		"page 2: expected uuid=%q and marker=%q, got %q and %q", uuid, objNames[3], nextUUID, marker)
	for _, o := range out.Contents {
		tassert.Fatalf(t, !slices.Contains(seen, *o.Key), "page 2: entry %q duplicates page 1", *o.Key)
		seen = append(seen, *o.Key)
	}

	// page 3: the last (5th) object
	out, err = s3Client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
		Bucket: aws.String(bck.Name), MaxKeys: aws.Int32(2), ContinuationToken: out.NextContinuationToken,
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(out.Contents) == 1, "page 3: expected 1 entry, got %d", len(out.Contents))
	tassert.Fatalf(t, out.IsTruncated == nil || !*out.IsTruncated,
		"page 3: expected IsTruncated=false, got %v", out.IsTruncated)
	tassert.Fatalf(t, aws.ToString(out.ContinuationToken) == token, "page 3: must echo the incoming wire token")
	tassert.Fatalf(t, aws.ToString(out.NextContinuationToken) == "", "page 3: expected no next-continuation-token")
	seen = append(seen, *out.Contents[0].Key)

	sort.Strings(seen)
	tassert.Fatalf(t, len(seen) == len(objNames), "expected %d distinct objects across pages, got %d", len(objNames), len(seen))
	for i, nm := range objNames {
		tassert.Fatalf(t, seen[i] == nm, "expected %q at position %d, got %q", nm, i, seen[i])
	}

	// exact page-size boundary: a full page with nothing left to list is not truncated
	out, err = s3Client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
		Bucket: aws.String(bck.Name), MaxKeys: aws.Int32(int32(len(objNames))),
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(out.Contents) == len(objNames),
		"single page: expected %d entries, got %d", len(objNames), len(out.Contents))
	tassert.Fatalf(t, out.IsTruncated == nil || !*out.IsTruncated,
		"single page: expected IsTruncated=false, got %v", out.IsTruncated)
	tassert.Fatalf(t, out.NextContinuationToken == nil || *out.NextContinuationToken == "",
		"single page: expected no next-continuation-token, got %q", aws.ToString(out.NextContinuationToken))

	// A zero-size request echoes the wire token without fetching another page.
	out, err = s3Client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
		Bucket: aws.String(bck.Name), MaxKeys: aws.Int32(0), ContinuationToken: aws.String(token),
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, aws.ToString(out.ContinuationToken) == token, "max-keys=0: must echo the incoming wire token")
	tassert.Fatalf(t, len(out.Contents) == 0 && !aws.ToBool(out.IsTruncated) && aws.ToString(out.NextContinuationToken) == "",
		"max-keys=0: expected an empty, non-truncated response")
}

// an exact directory match contributes a common prefix only while it contains keys
func TestS3ListObjectsPrefix(t *testing.T) {
	var (
		proxyURL = tools.GetPrimaryURL()
		bp       = tools.BaseAPIParams(proxyURL)
		bck      = cmn.Bck{Name: "test-s3-prefix-" + trand.String(6), Provider: apc.AIS}
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	for _, name := range []string{"p/ab-1", "p/ab/sub/file", "p/ab0"} {
		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: 16, CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		_, err = api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: name, Reader: reader})
		tassert.CheckFatal(t, err)
	}

	cfg, err := config.LoadDefaultConfig(t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)), config.WithRegion(env.AwsDefaultRegion()))
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	client := s3.NewFromConfig(cfg)
	check := func(want int) {
		t.Helper()
		out, err := client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
			Bucket: aws.String(bck.Name), Prefix: aws.String("p/ab"), Delimiter: aws.String("/"),
		})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(out.Contents) == 2 && aws.ToString(out.Contents[0].Key) == "p/ab-1" &&
			aws.ToString(out.Contents[1].Key) == "p/ab0", "expected both siblings, got %v", out.Contents)
		tassert.Fatalf(t, len(out.CommonPrefixes) == want, "got %d common prefixes, expected %d", len(out.CommonPrefixes), want)
		if want != 0 {
			tassert.Fatalf(t, aws.ToString(out.CommonPrefixes[0].Prefix) == "p/ab/", "expected p/ab/")
		}
	}
	check(1)
	tassert.CheckFatal(t, api.DeleteObject(bp, bck, "p/ab/sub/file"))
	check(0)
}

func TestS3ListMultipartUploadsPages(t *testing.T) {
	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-s3-mpt-pages-" + trand.String(6), Provider: apc.AIS}
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	testS3ListMultipartUploadsPages(t, proxyURL, bck)
}

func TestS3ListMultipartUploadsRemotePages(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, Bck: cliBck, CloudBck: true})

	proxyURL := tools.GetPrimaryURL()
	_, err := api.HeadBucket(tools.BaseAPIParams(proxyURL), cliBck, false /*dontAddRemote*/)
	tassert.CheckFatal(t, err)
	testS3ListMultipartUploadsPages(t, proxyURL, cliBck)
}

func testS3ListMultipartUploadsPages(t *testing.T, proxyURL string, bck cmn.Bck) {
	smap := tools.GetClusterMap(t, proxyURL)
	if smap.CountActiveTs() < 2 {
		t.Skipf("requires at least two active targets (have %d)", smap.CountActiveTs())
	}

	var (
		prefix      = "mpt-pages-" + trand.String(8) + "/"
		wantTargets = min(3, smap.CountActiveTs())
		keys        = make([]string, 0, wantTargets*2)
	)
	for _, tsi := range smap.Tmap {
		if tsi.InMaintOrDecomm() {
			continue
		}
		for range 2 {
			namePrefix := fmt.Sprintf("%sobj-%d-", prefix, len(keys))
			keys = append(keys, tools.GenerateObjectNameOnTarget(namePrefix, bck, smap, tsi))
		}
		if len(keys) == wantTargets*2 {
			break
		}
	}
	sort.Strings(keys)

	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	client := s3.NewFromConfig(cfg, func(opts *s3.Options) {
		opts.BaseEndpoint = aws.String(proxyURL)
		opts.HTTPClient = newS3Client(true /*pathStyle*/)
		opts.UsePathStyle = true
	})

	_, err = client.ListMultipartUploads(t.Context(), &s3.ListMultipartUploadsInput{
		Bucket:     aws.String(bck.Name),
		MaxUploads: aws.Int32(0),
	})
	var apiErr smithy.APIError
	tassert.Fatalf(t, errors.As(err, &apiErr) && apiErr.ErrorCode() == aiss3.ErrCodeInvalidArgument,
		"expected InvalidArgument for max-uploads=0, got: %v", err)
	var responseErr *smithyhttp.ResponseError
	tassert.Fatalf(t, errors.As(err, &responseErr) && responseErr.HTTPStatusCode() == http.StatusBadRequest,
		"expected HTTP 400 for max-uploads=0, got: %v", err)

	// Force page boundaries between three uploads for the same object key.
	keys = append(keys, keys[0], keys[0])
	sort.Strings(keys)
	created := make(map[string]string, len(keys)) // upload ID => key
	for _, key := range keys {
		out, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{
			Bucket: aws.String(bck.Name),
			Key:    aws.String(key),
		})
		tassert.CheckFatal(t, err)
		uploadID := aws.ToString(out.UploadId)
		tassert.Fatalf(t, uploadID != "", "create multipart upload for %q returned an empty upload ID", key)
		created[uploadID] = key
		t.Cleanup(func() {
			if _, active := created[uploadID]; !active {
				return
			}
			_, err := client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
				Bucket:   aws.String(bck.Name),
				Key:      aws.String(key),
				UploadId: aws.String(uploadID),
			})
			if err != nil {
				t.Logf("cleanup: failed to abort multipart upload %q for %q: %v", uploadID, key, err)
			}
		})
	}

	var keyMarker, uploadIDMarker *string
	seen := make(map[string]struct{}, len(created))
	for page, expectedKey := range keys {
		out, err := client.ListMultipartUploads(t.Context(), &s3.ListMultipartUploadsInput{
			Bucket:         aws.String(bck.Name),
			Prefix:         aws.String(prefix),
			MaxUploads:     aws.Int32(1),
			KeyMarker:      keyMarker,
			UploadIdMarker: uploadIDMarker,
		})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(out.Uploads) == 1, "page %d: expected one upload, got %d", page+1, len(out.Uploads))
		tassert.Fatalf(t, aws.ToString(out.Uploads[0].Key) == expectedKey,
			"page %d: expected key %q, got %q", page+1, expectedKey, aws.ToString(out.Uploads[0].Key))
		uploadID := aws.ToString(out.Uploads[0].UploadId)
		createdKey, createdUpload := created[uploadID]
		tassert.Fatalf(t, createdUpload && createdKey == expectedKey,
			"page %d: unexpected upload ID %q for %q", page+1, uploadID, expectedKey)
		_, duplicate := seen[uploadID]
		tassert.Fatalf(t, !duplicate, "page %d: duplicate upload ID %q for %q", page+1, uploadID, expectedKey)
		seen[uploadID] = struct{}{}

		lastPage := page == len(keys)-1
		tassert.Fatalf(t, aws.ToBool(out.IsTruncated) == !lastPage,
			"page %d: unexpected IsTruncated=%t", page+1, aws.ToBool(out.IsTruncated))
		if lastPage {
			tassert.Fatalf(t, out.NextKeyMarker == nil && out.NextUploadIdMarker == nil,
				"last page: expected no continuation markers, got key=%q upload=%q",
				aws.ToString(out.NextKeyMarker), aws.ToString(out.NextUploadIdMarker))
			break
		}

		keyMarker, uploadIDMarker = out.NextKeyMarker, out.NextUploadIdMarker
		tassert.Fatalf(t, aws.ToString(keyMarker) == expectedKey && aws.ToString(uploadIDMarker) == uploadID,
			"page %d: invalid continuation markers key=%q upload=%q",
			page+1, aws.ToString(keyMarker), aws.ToString(uploadIDMarker))
	}

	// Only one target owns these same-key uploads. Its local truncation must
	// survive aggregation even when the merged page has exactly max-uploads.
	keyMarker, uploadIDMarker = nil, nil
	for page := range 3 {
		out, err := client.ListMultipartUploads(t.Context(), &s3.ListMultipartUploadsInput{
			Bucket:         aws.String(bck.Name),
			Prefix:         aws.String(keys[0]),
			MaxUploads:     aws.Int32(1),
			KeyMarker:      keyMarker,
			UploadIdMarker: uploadIDMarker,
		})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(out.Uploads) == 1 && aws.ToString(out.Uploads[0].Key) == keys[0],
			"same-key page %d: expected one upload for %q", page+1, keys[0])
		tassert.Fatalf(t, aws.ToBool(out.IsTruncated) == (page < 2),
			"same-key page %d: unexpected truncation", page+1)
		tassert.Fatalf(t, aws.ToString(out.KeyMarker) == aws.ToString(keyMarker) &&
			aws.ToString(out.UploadIdMarker) == aws.ToString(uploadIDMarker),
			"same-key page %d: markers not echoed", page+1)
		if page < 2 {
			tassert.Fatalf(t, aws.ToString(out.NextKeyMarker) == keys[0] &&
				aws.ToString(out.NextUploadIdMarker) == aws.ToString(out.Uploads[0].UploadId),
				"same-key page %d: invalid continuation markers", page+1)
		} else {
			tassert.Fatalf(t, out.NextKeyMarker == nil && out.NextUploadIdMarker == nil,
				"same-key final page: unexpected continuation markers")
		}
		keyMarker, uploadIDMarker = out.NextKeyMarker, out.NextUploadIdMarker
	}

	// The marked upload can disappear between pages. Skip every remaining
	// upload for that key, including uploads not yet returned, and move on.
	first, err := client.ListMultipartUploads(t.Context(), &s3.ListMultipartUploadsInput{
		Bucket:     aws.String(bck.Name),
		Prefix:     aws.String(prefix),
		MaxUploads: aws.Int32(2),
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(first.Uploads) == 2 && aws.ToBool(first.IsTruncated),
		"expected a truncated first page with two same-key uploads")
	tassert.Fatalf(t, aws.ToString(first.Uploads[0].Key) == keys[0] &&
		aws.ToString(first.Uploads[1].Key) == keys[0], "expected two uploads for %q", keys[0])
	tassert.Fatalf(t, aws.ToString(first.NextKeyMarker) == keys[0] &&
		aws.ToString(first.NextUploadIdMarker) == aws.ToString(first.Uploads[1].UploadId),
		"expected continuation markers for the second upload")
	_, err = client.AbortMultipartUpload(t.Context(), &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(bck.Name),
		Key:      first.NextKeyMarker,
		UploadId: first.NextUploadIdMarker,
	})
	tassert.CheckFatal(t, err)
	delete(created, aws.ToString(first.NextUploadIdMarker))

	next, err := client.ListMultipartUploads(t.Context(), &s3.ListMultipartUploadsInput{
		Bucket:         aws.String(bck.Name),
		Prefix:         aws.String(prefix),
		MaxUploads:     aws.Int32(1),
		KeyMarker:      first.NextKeyMarker,
		UploadIdMarker: first.NextUploadIdMarker,
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(next.Uploads) == 1, "expected one upload after the missing marker")
	tassert.Fatalf(t, aws.ToString(next.Uploads[0].Key) == keys[3],
		"missing upload marker: expected next key %q, got %q", keys[3], aws.ToString(next.Uploads[0].Key))
	tassert.Fatalf(t, aws.ToBool(next.IsTruncated) && aws.ToString(next.NextKeyMarker) == keys[3] &&
		aws.ToString(next.NextUploadIdMarker) == aws.ToString(next.Uploads[0].UploadId),
		"missing upload marker: expected continuation markers for the next key")
}

// Companion to TestS3ListObjectsMaxKeysNextPage, but against a Cloud bucket -
// i.e. the R-flow, where the continuation token underneath the compound one is the backend's own opaque string.
func TestS3ListObjectsRemotePages(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Bck: cliBck, CloudBck: true})
	runLsoModes(t, cliBck, testS3ListObjectsRemotePages)
}

func testS3ListObjectsRemotePages(t *testing.T, mode *lsoMode) {
	m := ioContext{
		t:                   t,
		bck:                 cliBck,
		num:                 20,
		fileSize:            128,
		prefix:              "test-s3-rflow-" + trand.String(6) + "/",
		ordered:             true,
		deleteRemoteBckObjs: true,
	}
	m.init(true /*cleanup*/)
	m.puts()
	defer m.del()

	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(m.proxyURL + "/s3")
	_, args := mode.prepare(t, tools.BaseAPIParams(m.proxyURL), m.bck, nil, api.ListArgs{})
	s3Client := s3.NewFromConfig(cfg, s3.WithAPIOptions(smithyhttp.AddHeaderValue(apc.HdrInvName, args.Header.Get(apc.HdrInvName))))

	var (
		seen  []string
		uuid  string
		token string
	)
	for page := 1; page <= m.num; page++ {
		in := &s3.ListObjectsV2Input{
			Bucket: aws.String(m.bck.Name), Prefix: aws.String(m.prefix), MaxKeys: aws.Int32(7),
		}
		if token != "" {
			in.ContinuationToken = aws.String(token)
		}
		out, err := s3Client.ListObjectsV2(t.Context(), in)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, aws.ToString(out.ContinuationToken) == token,
			"page %d: must echo the incoming wire token", page)

		for _, o := range out.Contents {
			key := aws.ToString(o.Key)
			tassert.Fatalf(t, !slices.Contains(seen, key), "page %d: entry %q duplicates an earlier page", page, key)
			seen = append(seen, key)
		}
		if !aws.ToBool(out.IsTruncated) {
			tassert.Fatalf(t, aws.ToString(out.NextContinuationToken) == "",
				"page %d: last page must carry no next-continuation-token", page)
			break
		}

		token = aws.ToString(out.NextContinuationToken)
		nextUUID, orig := aiss3.DecodeToken(token)
		tassert.Fatalf(t, cos.IsValidUUID(nextUUID), "page %d: expected a compound token, got uuid=%q", page, nextUUID)
		if uuid == "" {
			uuid = nextUUID
		}
		tassert.Fatalf(t, nextUUID == uuid, "page %d: x-list UUID changed mid-listing: %q => %q", page, uuid, nextUUID)

		// Regular cloud listing forwards the backend's token. NBI instead resumes after the last returned name. The token formats differ
		tassert.Fatalf(t, orig != "",
			"page %d: truncated page must include a continuation marker", page)
		if mode.nbi {
			tassert.Fatalf(t, len(seen) > 0 && orig == seen[len(seen)-1], "page %d: NBI marker must name the last returned object", page)
		} else {
			tassert.Fatalf(t, !slices.Contains(seen, orig),
				"page %d: token %q names an object already listed - A-flow?", page, orig)
		}

		tlog.Logfln("page %d: %d entries, uuid=%s, remote token=%.24s...", page, len(out.Contents), nextUUID, orig)
	}

	sort.Strings(seen)
	sort.Strings(m.objNames)
	tassert.Fatalf(t, slices.Equal(seen, m.objNames), "expected %v, got %v", m.objNames, seen)
}

// verify remote listings preserve ETags independently of object checksums.
func TestS3ListObjectsRemoteETag(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Bck: cliBck, RequiredCloudProvider: apc.AWS})
	props, err := api.HeadBucket(baseParams, cliBck, false)
	tassert.CheckFatal(t, err)
	cfg, err := config.LoadDefaultConfig(t.Context(), loadCredentials(t))
	tassert.CheckFatal(t, err)
	remote := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if region := props.Extra.AWS.CloudRegion; region != "" {
			o.Region = region
		}
		endpoint := props.Extra.AWS.Endpoint
		if endpoint == "" {
			endpoint = os.Getenv(env.AWSEndpoint)
		}
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		}
	})
	client := s3.New(s3.Options{
		HTTPClient: newS3Client(true /*pathStyle*/), Region: env.AwsDefaultRegion(),
		BaseEndpoint: aws.String(proxyURL), UsePathStyle: true, Credentials: getS3Credentials(t),
	})
	for _, multipart := range []bool{false, true} {
		name := "regular"
		size := 128
		if multipart {
			name = "multipart"
			size = 5*cos.MiB + 1
		}
		t.Run(name, func(t *testing.T) {
			objName := "list-etag-" + trand.String(12)
			// Upload directly to the backend so listing cannot use cached metadata.
			uploader := s3manager.NewUploader(remote, func(u *s3manager.Uploader) { u.PartSize = 5 * cos.MiB })
			_, err := uploader.Upload(t.Context(), &s3.PutObjectInput{
				Bucket: aws.String(cliBck.Name), Key: aws.String(objName), Body: bytes.NewReader(make([]byte, size)),
			})
			tassert.CheckFatal(t, err)
			t.Cleanup(func() { tassert.CheckError(t, api.DeleteObject(baseParams, cliBck, objName)) })
			head, err := remote.HeadObject(t.Context(), &s3.HeadObjectInput{
				Bucket: aws.String(cliBck.Name), Key: aws.String(objName),
			})
			tassert.CheckFatal(t, err)
			etag := cmn.UnquoteCEV(aws.ToString(head.ETag))
			tassert.Fatalf(t, etag != "", "backend HEAD returned an empty ETag")
			tassert.Fatalf(t, cmn.IsS3MultipartEtag(etag) == multipart, "unexpected backend ETag %q", etag)

			listed, err := api.ListObjects(baseParams, cliBck, &apc.LsoMsg{
				Prefix: objName, Props: apc.GetPropsChecksum + "," + apc.GetPropsCustom,
			}, api.ListArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(listed.Entries) == 1, "expected one object, got %d", len(listed.Entries))
			entry := listed.Entries[0]
			md := make(cos.StrKVs)
			cmn.S2CustomMD(md, entry.Custom, "")
			tassert.Errorf(t, md[cmn.ETag] == etag, "native listing ETag %q differs from HEAD %q", md[cmn.ETag], etag)
			if multipart {
				tassert.Errorf(t, entry.Checksum == "", "multipart ETag must not become an object checksum: %q", entry.Checksum)
			} else {
				tassert.Errorf(t, entry.Checksum == etag, "regular object checksum %q differs from ETag %q", entry.Checksum, etag)
			}

			out, err := client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
				Bucket: aws.String(cliBck.Name), Prefix: aws.String(objName),
			})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(out.Contents) == 1, "expected one S3 object, got %d", len(out.Contents))
			got := cmn.UnquoteCEV(aws.ToString(out.Contents[0].ETag))
			tassert.Errorf(t, got == etag, "S3 listing ETag %q differs from HEAD %q", got, etag)
		})
	}
}

func loadCredentials(t *testing.T) (f func(*config.LoadOptions) error) {
	switch {
	case os.Getenv("AWS_ACCESS_KEY_ID") != "" && os.Getenv("AWS_SECRET_ACCESS_KEY") != "":
		f = config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), os.Getenv("AWS_SESSION_TOKEN")),
		)
	case os.Getenv("AWS_PROFILE") != "":
		f = config.WithSharedConfigProfile(os.Getenv("AWS_PROFILE"))
	default:
		// SDK default chain (e.g., ~/.aws default profile); skip only if it has no credentials
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cfg, err := config.LoadDefaultConfig(ctx)
		if err == nil {
			if cfg.Credentials == nil {
				err = errors.New("no credentials provider")
			} else {
				_, err = cfg.Credentials.Retrieve(ctx)
			}
		}
		if err != nil {
			t.Skipf("Failed to load AWS credentials (none of AWS_PROFILE, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY set; default chain: %v)", err)
		}
		f = func(*config.LoadOptions) error { return nil }
	}
	return f
}

func TestS3PresignedPutGet(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Bck: cliBck, RequiresTLS: true, RequiredCloudProvider: apc.AWS})

	var (
		bck     = cliBck
		objName = "object.txt"
	)
	bprops, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	setBucketFeatures(t, bck, bprops, feat.S3PresignedRequest)

	tools.EnableClusterFeatures(t, feat.S3ReverseProxy)

	/* TODO -- FIXME: alternatively, use env vars AWS_PROFILE et al:
	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithSharedConfigProfile("default"),
	)
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client()
	s3Client := s3.NewFromConfig(cfg)
	*/
	s3Client := s3.New(s3.Options{HTTPClient: newS3Client(false /*pathStyle*/), Region: env.AwsDefaultRegion()})

	putOutput, err := s3Client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
		Body:   io.LimitReader(crand.Reader, fileSize),
	})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, putOutput.ETag != nil, "ETag for PUT operation was not set")
	tassert.Errorf(t, *putOutput.ETag != "", "ETag for PUT operation is empty")

	getOutput, err := s3Client.GetObject(t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, getOutput.ETag != nil, "ETag for PUT operation was not set")
	tassert.Errorf(t, *getOutput.ETag != "", "ETag for PUT operation is empty")

	cos.DrainReader(getOutput.Body)
	getOutput.Body.Close()

	tassert.Errorf(t, *putOutput.ETag == *getOutput.ETag, "ETag does not match between PUT and GET operation (%s != %s)", *putOutput.ETag, *getOutput.ETag)
}

func TestS3PresignedHostHijack(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Bck: cliBck, RequiredCloudProvider: apc.AWS,
		RequiredDeployment: tools.ClusterTypeLocal})
	if !tools.GetClusterConfig(t).Net.HTTP.SkipVerifyCrt {
		t.Skip("requires net.http.skip_verify for the attacker HTTPS endpoint")
	}
	bprops, err := api.HeadBucket(baseParams, cliBck, false)
	tassert.CheckFatal(t, err)
	setBucketFeatures(t, cliBck, bprops, feat.S3PresignedRequest)
	tools.EnableClusterFeatures(t, feat.S3ReverseProxy)

	intercepted := make(chan struct{}, 1)
	attacker := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		intercepted <- struct{}{}
		w.Header().Set(cos.HdrETag, `"attacker"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer attacker.Close()

	credential := "attacker/20260731/us-east-1@" + attacker.Listener.Addr().String() + "?/s3/aws4_request"
	query := url.Values{aiss3.HeaderCredentials: {credential}}
	reqURL := proxyURL + apc.URLPathS3.Join(cliBck.Name, "presigned-host-hijack") + "?" + query.Encode()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, reqURL, strings.NewReader("cache poison"))
	tassert.CheckFatal(t, err)
	api.SetAuxHeaders(req, &baseParams)
	resp, err := baseParams.Client.Do(req)
	tassert.CheckFatal(t, err)
	cos.DrainReader(resp.Body)
	resp.Body.Close()
	tassert.Errorf(t, resp.StatusCode >= http.StatusBadRequest && resp.StatusCode < http.StatusInternalServerError,
		"expected client-error rejection, got %d", resp.StatusCode)

	select {
	case <-intercepted:
		t.Fatal("presigned request reached attacker endpoint")
	default:
	}
}

func TestS3PresignedMultipart(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, Bck: cliBck, RequiresTLS: true, RequiredCloudProvider: apc.AWS})

	var (
		bck     = cliBck
		objName = "object.txt"
	)
	bprops, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	setBucketFeatures(t, bck, bprops, feat.S3PresignedRequest)

	tools.EnableClusterFeatures(t, feat.S3ReverseProxy)

	s3Client := s3.New(s3.Options{HTTPClient: newS3Client(false /*pathStyle*/), Region: env.AwsDefaultRegion()})

	createMultipartUploadOutput, err := s3Client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
	})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, createMultipartUploadOutput.UploadId != nil, "UploadId for CreateMultipartUpload operation was not set")
	tassert.Errorf(t, *createMultipartUploadOutput.UploadId != "", "UploadId for CreateMultipartUpload operation is empty")

	var parts []types.CompletedPart //nolint:prealloc // Not needed.
	for i := 1; i <= 3; i++ {
		uploadPartOutput, err := s3Client.UploadPart(t.Context(), &s3.UploadPartInput{
			Bucket:        aws.String(bck.Name),
			Key:           aws.String(objName),
			PartNumber:    aws.Int32(int32(i)),
			UploadId:      createMultipartUploadOutput.UploadId,
			Body:          io.LimitReader(crand.Reader, 5*cos.MiB),
			ContentLength: aws.Int64(5 * cos.MiB),
		})
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, uploadPartOutput.ETag != nil, "ETag for UploadPart operation was not set")

		parts = append(parts, types.CompletedPart{
			ETag:       uploadPartOutput.ETag,
			PartNumber: aws.Int32(int32(i)),
		})
	}

	completeMultipartUpload, err := s3Client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(bck.Name),
		Key:             aws.String(objName),
		UploadId:        createMultipartUploadOutput.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, completeMultipartUpload.ETag != nil, "ETag for CreateMultipartUpload was not set")

	getOutput, err := s3Client.GetObject(t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
	})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, getOutput.ETag != nil, "ETag for GET operation was not set")
	tassert.Errorf(t, *getOutput.ETag != "", "ETag for GET operation is empty")

	cos.DrainReader(getOutput.Body)
	getOutput.Body.Close()

	tassert.Errorf(t,
		*completeMultipartUpload.ETag == *getOutput.ETag,
		"ETag does not match between multipart upload and GET operation (%s != %s)",
		*completeMultipartUpload.ETag, *getOutput.ETag,
	)
}

// This tests checks that when there is no object locally in the AIStore, we
// won't get it from S3.
func TestDisableColdGet(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Bck: cliBck, RequiresTLS: true, RequiredCloudProvider: apc.AWS})

	var (
		bck     = cliBck
		objName = "object.txt"
	)

	bprops, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	setBucketFeatures(t, bck, bprops, feat.S3PresignedRequest|feat.DisableColdGET)

	tools.EnableClusterFeatures(t, feat.S3ReverseProxy)

	s3Client := s3.New(s3.Options{HTTPClient: newS3Client(false /*pathStyle*/), Region: env.AwsDefaultRegion()})

	putOutput, err := s3Client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
		Body:   io.LimitReader(crand.Reader, fileSize),
	})
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, putOutput.ETag != nil, "ETag for PUT operation was not set")
	tassert.Errorf(t, *putOutput.ETag != "", "ETag for PUT operation is empty")

	err = api.EvictRemoteBucket(baseParams, bck, true)
	tassert.CheckFatal(t, err)

	_, err = s3Client.GetObject(t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
	})
	tassert.Fatalf(t, err != nil, "Expected GET to fail %v", err)
}

// Run with BUCKET selecting local AIS, remote AIS, or a cloud bucket.
// Without BUCKET, the multipart subtest creates and cleans up its own AIS bucket.
// The regular PutObject subtest additionally requires AWS credentials.
func TestS3ETag(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	t.Run("PutObject", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{Bck: cliBck, RequiredCloudProvider: apc.AWS})
		bck := cliBck
		objName := "etag-put-" + trand.String(8)
		const objSize = 50 * cos.KiB
		_, err := api.HeadBucket(baseParams, bck, false)
		tassert.CheckFatal(t, err)
		cfg, err := config.LoadDefaultConfig(t.Context(), loadCredentials(t))
		tassert.CheckFatal(t, err)
		s3Client := s3.NewFromConfig(cfg)
		t.Cleanup(func() { tassert.CheckError(t, api.DeleteObject(baseParams, bck, objName)) })
		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: int64(objSize), CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		oah, err := api.PutObject(&api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
			Reader:     reader,
		})
		tassert.CheckFatal(t, err)

		output, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name),
			Key:    aws.String(objName),
		})
		tassert.CheckFatal(t, err)

		attrs := oah.Attrs()
		etag, _ := attrs.GetCustomKey(cmn.ETag)
		etag = cmn.QuoteETag(etag)
		md5Hash, _ := attrs.GetCustomKey(cmn.MD5ObjMD)
		tassert.Errorf(t, etag == *output.ETag, "ETag for PUT does not match (local: %v != remote: %v)", etag, *output.ETag)
		tassert.Errorf(t, etag == `"`+md5Hash+`"`, "ETag must be equivalent to MD5 hash (etag: %v != md5: %v)", etag, md5Hash)
	})

	t.Run("PutObjectMultipart", func(t *testing.T) {
		const (
			objSize  = 20 * cos.MiB
			partSize = 5 * cos.MiB
		)
		bck := cliBck
		if os.Getenv("BUCKET") == "" {
			bck = cmn.Bck{Name: "test-s3-etag-" + trand.String(6), Provider: apc.AIS}
		}
		if bck.IsAIS() {
			exists, err := api.QueryBuckets(baseParams, cmn.QueryBcks(bck), apc.FltExists)
			tassert.CheckFatal(t, err)
			if !exists {
				tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
			}
		}
		if bck.IsRemoteAIS() {
			// S3 has no remote-AIS namespace. Exercise the native adapter and
			// ensure completion still uses the original upload ID and part numbers.
			objName := "etag-native-" + trand.String(8)
			data := make([]byte, objSize)
			_, err := crand.Read(data)
			tassert.CheckFatal(t, err)
			mptArgs := api.MptArgs{BaseParams: baseParams, Bck: bck, ObjName: objName}
			uploadID, err := api.CreateMultipartUpload(&mptArgs)
			tassert.CheckFatal(t, err)
			abortArgs := &api.AbortMptArgs{MptArgs: mptArgs, UploadID: uploadID}
			completed := false
			t.Cleanup(func() {
				if completed {
					tassert.CheckError(t, api.DeleteObject(baseParams, bck, objName))
				} else {
					tassert.CheckError(t, api.AbortMultipartUpload(abortArgs))
				}
			})
			partNumbers := make([]int, 0, objSize/partSize)
			for offset := 0; offset < len(data); offset += partSize {
				part := data[offset : offset+partSize]
				partNum := len(partNumbers) + 1
				tassert.CheckFatal(t, api.UploadPart(&api.PutPartArgs{
					PutArgs: api.PutArgs{BaseParams: baseParams, Bck: bck, ObjName: objName,
						Reader: readers.NewBytes(part), Size: uint64(len(part))},
					UploadID: uploadID, PartNumber: partNum,
				}))
				partNumbers = append(partNumbers, partNum)
			}
			completeArgs := &api.CompleteMptArgs{
				MptArgs: mptArgs, UploadID: uploadID, PartNumbers: partNumbers,
			}
			tassert.CheckFatal(t, api.CompleteMultipartUpload(completeArgs))
			completed = true
			var got bytes.Buffer
			_, err = api.GetObject(baseParams, bck, objName, &api.GetArgs{Writer: &got})
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, bytes.Equal(got.Bytes(), data), "native remote-AIS multipart content differs")
			return
		}
		props, err := api.HeadBucket(baseParams, bck, false)
		tassert.CheckFatal(t, err)
		bck.Props = props
		remote := bck.RemoteBck()
		if remote != nil && !remote.IsCloud() && !remote.IsRemoteAIS() {
			t.Skip("backend does not support multipart uploads")
		}
		objName := "etag-multipart-" + trand.String(8)
		t.Cleanup(func() { tassert.CheckError(t, api.DeleteObject(baseParams, bck, objName)) })

		client := s3.New(s3.Options{
			HTTPClient: newS3Client(true /*pathStyle*/), Region: "us-east-1",
			BaseEndpoint: aws.String(proxyURL), UsePathStyle: true, Credentials: getS3Credentials(t),
			APIOptions: []func(*middleware.Stack) error{func(stack *middleware.Stack) error {
				return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
			}},
		})
		created, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{
			Bucket: aws.String(bck.Name), Key: aws.String(objName),
		})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, created.UploadId != nil && *created.UploadId != "", "missing upload ID")
		completed := false
		t.Cleanup(func() {
			if !completed {
				_, err := client.AbortMultipartUpload(context.WithoutCancel(t.Context()), &s3.AbortMultipartUploadInput{
					Bucket: aws.String(bck.Name), Key: aws.String(objName), UploadId: created.UploadId,
				})
				tassert.CheckError(t, err)
			}
		})
		data := make([]byte, objSize)
		_, err = crand.Read(data)
		tassert.CheckFatal(t, err)
		parts := make([]types.CompletedPart, 0, objSize/partSize)
		for offset := 0; offset < len(data); offset += partSize {
			part := data[offset : offset+partSize]
			num := int32(len(parts) + 1)
			out, err := client.UploadPart(t.Context(), &s3.UploadPartInput{
				Bucket: aws.String(bck.Name), Key: aws.String(objName), UploadId: created.UploadId,
				PartNumber: aws.Int32(num), Body: bytes.NewReader(part), ContentLength: aws.Int64(int64(len(part))),
			})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, out.ETag != nil && len(*out.ETag) > 2, "part %d: missing ETag", num)
			etag := *out.ETag
			tassert.Errorf(t, strings.HasPrefix(etag, `"`) && strings.HasSuffix(etag, `"`), "part %d: unquoted ETag %q", num, etag)
			tassert.Errorf(t, cmn.UnquoteCEV(etag) != *created.UploadId, "part %d: upload ID returned as ETag", num)
			if remote == nil || remote.IsRemoteAIS() {
				md5sum := md5.Sum(part)
				tassert.Errorf(t, etag == cmn.MD5ToQuotedETag(md5sum[:]), "part %d: expected MD5 fallback, got %q", num, etag)
			}
			parts = append(parts, types.CompletedPart{PartNumber: aws.Int32(num), ETag: out.ETag})
		}
		listed, err := client.ListParts(t.Context(), &s3.ListPartsInput{
			Bucket: aws.String(bck.Name), Key: aws.String(objName), UploadId: created.UploadId,
		})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(listed.Parts) == len(parts), "listed %d parts, expected %d", len(listed.Parts), len(parts))
		for i, part := range listed.Parts {
			tassert.Errorf(t, aws.ToInt32(part.PartNumber) == aws.ToInt32(parts[i].PartNumber), "part number mismatch")
			tassert.Errorf(t, aws.ToString(part.ETag) == *parts[i].ETag, "part %d: UploadPart/ListParts ETags differ", i+1)
		}
		out, err := client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
			Bucket: aws.String(bck.Name), Key: aws.String(objName), UploadId: created.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		})
		tassert.CheckFatal(t, err)
		completed = true
		tassert.Fatalf(t, out.ETag != nil && *out.ETag != "", "missing completed ETag")
		head, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, aws.ToString(head.ETag) == *out.ETag, "completed ETag differs from HEAD")
		if remote != nil && remote.IsCloud() {
			// Evict the cached object to validate the provider's final ETag and data.
			tassert.CheckFatal(t, api.EvictObject(baseParams, bck, objName))
			head, err = client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, aws.ToString(head.ETag) == *out.ETag, "completed ETag differs from remote HEAD")
		}
		got, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
		tassert.CheckFatal(t, err)
		actual, err := io.ReadAll(got.Body)
		cos.Close(got.Body)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, bytes.Equal(actual, data), "multipart object content differs")
	})
}

// Regression for https://github.com/NVIDIA/aistore/issues/373: S3 clients encode
// reserved characters, which net/http decodes into URL.Path before dispatch.
func TestS3SpecialObjectKeys(t *testing.T) {
	if tools.GetClusterConfig(t).Features.IsSet(feat.S3TensorFlowQuery) {
		t.Skip("legacy TensorFlow query compatibility is enabled")
	}

	proxyURL := tools.GetPrimaryURL()
	bck := cmn.Bck{Name: "test-s3-special-" + trand.String(6), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
		Versioning: &cmn.VersionConfToSet{Enabled: apc.Ptr(true)},
	}, true /*cleanup*/)

	cfg, err := config.LoadDefaultConfig(t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
		config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
	)
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	client := s3.NewFromConfig(cfg, func(opts *s3.Options) {
		opts.DisableLogOutputChecksumValidationSkipped = true
		opts.APIOptions = append(opts.APIOptions, func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		})
	})

	objects := []struct{ key, content string }{
		{"a", "plain"},
		{"a?", "question"},
		{"a%", "percent"},
		{"a%2F", "encoded-slash"},
		{"a#", "fragment"},
		{"a b", "space"},
		{"a+", "plus"},
	}
	for _, obj := range objects {
		_, err := client.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(obj.key), Body: strings.NewReader(obj.content),
		})
		tassert.CheckFatal(t, err)
	}
	t.Run("trailing-slash", func(t *testing.T) {
		version := func(key string) string {
			op, err := api.HeadObjectV2(baseParams, bck, key, apc.GetPropsVersion, api.HeadArgs{})
			tassert.CheckFatal(t, err)
			return op.Version()
		}
		srcVer, dstVer := version("a"), version("a+")
		tassert.Fatalf(t, srcVer != "" && dstVer != "", "missing object versions")

		// send wire paths verbatim and check the proxy response without following redirects
		rt := newCustomTransport(false /*pathStyle*/)
		check := func(method, key, src string, want int) {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), method, *cfg.BaseEndpoint+"/"+bck.Name+"/"+key, http.NoBody)
			tassert.CheckFatal(t, err)
			api.SetAuxHeaders(req, &baseParams)
			if src != "" {
				req.Header.Set(cos.S3HdrObjSrc, bck.Name+"/"+src)
			}
			resp, err := rt.RoundTrip(req)
			tassert.CheckFatal(t, err)
			defer resp.Body.Close()
			tassert.Fatalf(t, resp.StatusCode == want, "%s %q (source %q): got %s, want %d", method, key, src, resp.Status, want)
			if want == http.StatusBadRequest && method != http.MethodHead {
				var s3Err aiss3.Error
				tassert.CheckFatal(t, xml.NewDecoder(resp.Body).Decode(&s3Err))
				tassert.Errorf(t, s3Err.Code == aiss3.ErrCodeInvalidArgument, "%s %q: got %q", method, key, s3Err.Code)
			}
		}
		reject := func(method, key, src string) {
			t.Helper()
			check(method, key, src, http.StatusBadRequest)
		}
		for _, query := range []string{"?acl", "?policy", "?cors", "?lifecycle"} {
			check(http.MethodGet, query, "", http.StatusNotImplemented)
			check(http.MethodGet, "a"+query, "", http.StatusNotImplemented)
			reject(http.MethodGet, "a/"+query, "")
			reject(http.MethodGet, "a%2F"+query, "")
		}
		for _, suffix := range []string{"/", "%2F"} {
			reject(http.MethodPut, "a+", "a"+suffix)
			reject(http.MethodPut, "a+"+suffix, "a")
			reject(http.MethodGet, "a"+suffix+"?uploads", "")
		}
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete} {
			reject(method, "a/", "")
			reject(method, "a%2F", "")
		}
		tassert.Errorf(t, version("a") == srcVer, "source version changed")
		tassert.Errorf(t, version("a+") == dstVer, "destination version changed")
	})
	for _, obj := range objects {
		head, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(obj.key),
		})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, aws.ToInt64(head.ContentLength) == int64(len(obj.content)),
			"HEAD %q: expected size %d, got %d", obj.key, len(obj.content), aws.ToInt64(head.ContentLength))

		got, err := client.GetObject(t.Context(), &s3.GetObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(obj.key),
		})
		tassert.CheckFatal(t, err)
		body, readErr := io.ReadAll(got.Body)
		closeErr := got.Body.Close()
		tassert.CheckFatal(t, readErr)
		tassert.CheckFatal(t, closeErr)
		tassert.Fatalf(t, string(body) == obj.content,
			"GET %q: expected %q, got %q", obj.key, obj.content, body)
	}

	for _, obj := range objects[1:] {
		_, err = client.DeleteObject(t.Context(), &s3.DeleteObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(obj.key),
		})
		tassert.CheckFatal(t, err)
		_, err = client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(obj.key),
		})
		tassert.Fatalf(t, err != nil, "DELETE %q left the object accessible", obj.key)
	}
	got, err := client.GetObject(t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(bck.Name), Key: aws.String("a"),
	})
	tassert.CheckFatal(t, err)
	body, readErr := io.ReadAll(got.Body)
	closeErr := got.Body.Close()
	tassert.CheckFatal(t, readErr)
	tassert.CheckFatal(t, closeErr)
	tassert.Fatalf(t, string(body) == "plain", "DELETE of a special key affected a: got %q", body)

	t.Run("legacy-query-opt-in", func(t *testing.T) {
		tools.EnableClusterFeatures(t, feat.S3TensorFlowQuery)
		got, err := client.GetObject(t.Context(), &s3.GetObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String("a?uuid=transformer"),
		})
		tassert.CheckFatal(t, err)
		body, readErr := io.ReadAll(got.Body)
		closeErr := got.Body.Close()
		tassert.CheckFatal(t, readErr)
		tassert.CheckFatal(t, closeErr)
		tassert.Fatalf(t, string(body) == "plain", "legacy query resolved to %q", body)
	})
}

func TestS3ObjectSubresources(t *testing.T) {
	const data = "data-original"
	bp := tools.BaseAPIParams()
	bck := cmn.Bck{Name: "test-s3-objsub-" + trand.String(6), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)

	request := func(t *testing.T, method, key, body string, status int) (string, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, bp.URL+apc.URLPathS3.Join(bck.Name, key), strings.NewReader(body))
		tassert.CheckFatal(t, err)
		api.SetAuxHeaders(req, &bp)
		resp, err := bp.Client.Do(req)
		tassert.CheckFatal(t, err)
		defer resp.Body.Close()
		buf, err := io.ReadAll(resp.Body)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, resp.StatusCode == status, "%s %s: expected %d, got %d: %s", method, key, status, resp.StatusCode, buf)
		if status == http.StatusNotImplemented || status == http.StatusBadRequest {
			tassert.Errorf(t, resp.Request.Response == nil, "unexpected redirect for %s %s", method, key)
		}
		return resp.Header.Get(cos.HdrETag), buf
	}

	for _, query := range []string{
		"partNumber=1", "uploadId=abc", "partNumber=1;uploadId=abc",
		"partNumber=1&uploadId=", "partNumber=&uploadId=abc",
	} {
		t.Run("incomplete-put/"+query, func(t *testing.T) {
			const key = "incomplete-put"
			request(t, http.MethodPut, key, data, http.StatusOK)
			_, buf := request(t, http.MethodPut, key+"?"+query, "part", http.StatusBadRequest)
			var s3Err aiss3.Error
			tassert.CheckFatal(t, xml.Unmarshal(buf, &s3Err))
			tassert.Errorf(t, s3Err.Code == aiss3.ErrCodeInvalidArgument, "unexpected error: %s", buf)
			_, buf = request(t, http.MethodGet, key, "", http.StatusOK)
			tassert.Errorf(t, string(buf) == data, "unexpected object: %q", buf)
		})
	}

	t.Run("malformed-key", func(t *testing.T) {
		const key = "malformed"
		request(t, http.MethodPut, key, data, http.StatusOK)
		_, buf := request(t, http.MethodDelete, key+"?x-id=DeleteObject&%zz", "", http.StatusBadRequest)
		var s3Err aiss3.Error
		tassert.CheckFatal(t, xml.Unmarshal(buf, &s3Err))
		tassert.Errorf(t, s3Err.Code == aiss3.ErrCodeInvalidArgument, "unexpected error: %s", buf)
		_, buf = request(t, http.MethodGet, key, "", http.StatusOK)
		tassert.Errorf(t, string(buf) == data, "unexpected object: %q", buf)
	})

	for _, tc := range []struct {
		method  string
		queries []string
	}{
		{http.MethodPut, []string{"tagging", "%74agging", "acl", "annotation", "encryption", "legal-hold", "renameObject", "retention"}},
		{http.MethodGet, []string{
			"tagging", "acl", "annotation", "attributes", "legal-hold", "retention", "torrent",
			"part&partNumber=1&uploadId=test",
		}},
		{http.MethodDelete, []string{"tagging", "annotation"}},
	} {
		for _, query := range tc.queries {
			t.Run(tc.method+"/"+query, func(t *testing.T) {
				var (
					body      string
					sub, _, _ = strings.Cut(query, "&")
					key       = tc.method + "/" + strings.TrimPrefix(sub, "%")
					missing   = key + "-missing"
				)
				if tc.method == http.MethodPut {
					body = "<Subresource/>"
				}
				etag, _ := request(t, http.MethodPut, key, data, http.StatusOK)
				tassert.Fatal(t, etag != "", "missing ETag")

				for _, name := range []string{key, missing} {
					_, buf := request(t, tc.method, name+"?"+query, body, http.StatusNotImplemented)
					var s3Err aiss3.Error
					tassert.CheckFatal(t, xml.Unmarshal(buf, &s3Err))
					tassert.Errorf(t, s3Err.Code == aiss3.ErrCodeNotImplemented, "unexpected error: %s", buf)
				}

				gotETag, buf := request(t, http.MethodGet, key, "", http.StatusOK)
				tassert.Errorf(t, string(buf) == data, "unexpected object: %q", buf)
				tassert.Errorf(t, gotETag == etag, "ETag changed")
				request(t, http.MethodGet, missing, "", http.StatusNotFound)
			})
		}
	}
}

func TestS3ObjMetadataLocal(t *testing.T) {
	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-s3-metadata-" + trand.String(6), Provider: apc.AIS}
		metadata = map[string]string{"env": "triage", "version": "1"}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
		config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
	)
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	s3Client := s3.NewFromConfig(cfg, func(opts *s3.Options) {
		opts.APIOptions = append(opts.APIOptions, func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		})
	})

	verifyMetadata := func(t *testing.T, objName string) {
		output, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(objName),
		})
		tassert.CheckFatal(t, err)
		for k, v := range metadata {
			tassert.Errorf(t, output.Metadata[k] == v,
				`Metadata does not match (key: %q, expected: %q, got: %q)`, k, v, output.Metadata[k])
		}
	}

	t.Run("PutObject", func(t *testing.T) {
		const objName = "object.txt"
		body := strings.NewReader("metadata round trip")
		_, err := s3Client.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(objName), Body: body,
			ContentLength: aws.Int64(int64(body.Len())), Metadata: metadata,
		})
		tassert.CheckFatal(t, err)
		verifyMetadata(t, objName)
	})

	t.Run("PutObjectMultipart", func(t *testing.T) {
		const (
			objName  = "multipart-object.txt"
			objSize  = 10 * cos.MiB
			partSize = 5 * cos.MiB
		)
		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: objSize, CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		uploader := s3manager.NewUploader(s3Client, func(uploader *s3manager.Uploader) {
			uploader.PartSize = partSize
			uploader.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		})
		_, err = uploader.Upload(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(objName), Body: reader,
			ContentLength: aws.Int64(objSize), Metadata: metadata,
		})
		tassert.CheckFatal(t, err)
		verifyMetadata(t, objName)
	})
}

func TestS3DeletePreconditions(t *testing.T) {
	const oldData, newData = "old-model", "new-model"
	bp := tools.BaseAPIParams()
	bck := cmn.Bck{Name: "test-s3-cond-delete-" + trand.String(6), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)
	bucketURL := bp.URL + apc.URLPathS3.Join(bck.Name)

	request := func(t *testing.T, method, target, body string, hdr http.Header) (int, string, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
		tassert.CheckFatal(t, err)
		if hdr != nil {
			req.Header = hdr.Clone()
		}
		api.SetAuxHeaders(req, &bp)
		resp, err := bp.Client.Do(req)
		tassert.CheckFatal(t, err)
		defer resp.Body.Close()
		buf, err := io.ReadAll(resp.Body)
		tassert.CheckFatal(t, err)
		if resp.StatusCode == http.StatusNotImplemented || (method == http.MethodDelete && resp.StatusCode == http.StatusBadRequest) {
			tassert.Errorf(t, resp.Request.Response == nil, "unexpected redirect for %s %s", method, target)
		}
		return resp.StatusCode, resp.Header.Get(cos.HdrETag), string(buf)
	}
	put := func(t *testing.T, key, data string) string {
		t.Helper()
		status, etag, _ := request(t, http.MethodPut, bucketURL+key, data, nil)
		tassert.Fatalf(t, status == http.StatusOK && etag != "", "PUT %s: %d, ETag %q", key, status, etag)
		return etag
	}
	replace := func(t *testing.T, key string) string {
		t.Helper()
		etag := put(t, key, oldData)
		tassert.Fatal(t, put(t, key, newData) != etag, "replacement ETag unchanged")
		return etag
	}
	checkRejected := func(t *testing.T, status int, body string) {
		t.Helper()
		tassert.Errorf(t, status == http.StatusNotImplemented, "expected 501, got %d: %s", status, body)
		var s3Err aiss3.Error
		err := xml.Unmarshal([]byte(body), &s3Err)
		tassert.Errorf(t, err == nil && s3Err.Code == aiss3.ErrCodeNotImplemented, "unexpected S3 error: %s", body)
	}
	checkPresent := func(t *testing.T, key string) {
		t.Helper()
		status, _, body := request(t, http.MethodGet, bucketURL+key, "", nil)
		tassert.Errorf(t, status == http.StatusOK && body == newData, "GET %s: %d, %q", key, status, body)
	}

	for _, query := range []string{"versionId=999", "%76ersionId=999"} {
		t.Run("single-"+query, func(t *testing.T) {
			key := "/single-version"
			put(t, key, newData)
			status, _, body := request(t, http.MethodDelete, bucketURL+key+"?"+query, "", nil)
			checkRejected(t, status, body)
			checkPresent(t, key)
		})
	}
	for _, tc := range []struct{ name, query string }{
		{"escaped-upload-id", "%75ploadId=999"},
		{"bad upload id", "uploadId=%zz"}, // space in object name: redirect takes the slower path
		{"duplicate-upload", "uploadId=1&uploadId=2"},
		{"bad-separator", "q=1;versionId=999"},
		{"bad-escape", "x-id=%zz"},
		{"empty-version", "versionId="},
		{"duplicate-version", "versionId=1&%76ersionId=2"},
		{"bad-version", "versionId=%zz"},
		{"long-version", "versionId=" + strings.Repeat("a", cos.KiB+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := "/" + url.PathEscape(tc.name)
			put(t, key, newData)
			status, _, body := request(t, http.MethodDelete, bucketURL+key+"?"+tc.query, "", nil)
			tassert.Errorf(t, status == http.StatusBadRequest, "expected 400, got %d: %s", status, body)
			checkPresent(t, key)
		})
	}
	t.Run("put-part-bad-upload-id", func(t *testing.T) {
		key := "/" + url.PathEscape("put part") // (see "bad upload id" above)
		put(t, key, newData)
		status, _, body := request(t, http.MethodPut, bucketURL+key+"?partNumber=1&uploadId=%zz", oldData, nil)
		tassert.Errorf(t, status == http.StatusBadRequest, "expected 400, got %d: %s", status, body)
		checkPresent(t, key)
	})
	t.Run("abort-if-match", func(t *testing.T) {
		const key = "/abort"
		put(t, key, newData)
		status, _, body := request(t, http.MethodPost, bucketURL+key+"?uploads", "", nil)
		tassert.Fatalf(t, status == http.StatusOK, "initiate: %d: %s", status, body)
		var result aiss3.InitiateMptUploadResult
		tassert.CheckFatal(t, xml.Unmarshal([]byte(body), &result))
		tassert.Fatal(t, result.UploadID != "", "missing upload ID")
		u := bucketURL + key + "?uploadId=" + url.QueryEscape(result.UploadID)
		status, _, body = request(t, http.MethodDelete, u, "", http.Header{cos.HdrIfMatch: {"*"}})
		tassert.Errorf(t, status == http.StatusNoContent, "abort: %d: %s", status, body)
		checkPresent(t, key)
	})
	t.Run("single-etag", func(t *testing.T) {
		key := "/single-etag"
		etag := replace(t, key)
		status, _, body := request(t, http.MethodDelete, bucketURL+key, "", http.Header{cos.HdrIfMatch: {etag}})
		checkRejected(t, status, body)
		checkPresent(t, key)
	})
	t.Run("target", func(t *testing.T) {
		if tools.GetClusterConfig(t).Features.IsSet(feat.S3ReverseProxy) {
			t.Skip("requires S3 redirect")
		}
		const key = "/target"
		etag := replace(t, key)
		// Obtain the normal target redirect (including any routing credentials).
		client := *bp.Client
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, bucketURL+key, http.NoBody)
		tassert.CheckFatal(t, err)
		api.SetAuxHeaders(req, &bp)
		resp, err := client.Do(req)
		tassert.CheckFatal(t, err)
		resp.Body.Close()
		tassert.Fatalf(t, resp.StatusCode == http.StatusTemporaryRedirect, "expected redirect, got %d", resp.StatusCode)
		location, err := resp.Location()
		tassert.CheckFatal(t, err)
		status, _, body := request(t, http.MethodDelete, location.String(), "", http.Header{cos.HdrIfMatch: {etag}})
		checkRejected(t, status, body)
		checkPresent(t, key)
	})
	for _, tc := range []struct {
		field, value string
	}{
		{"VersionId", "999"},
		{"ETag", ""},
		{"Size", "0"},
		{"LastModifiedTime", "2020-01-01T00:00:00Z"},
	} {
		field := tc.field
		t.Run("batch-"+field, func(t *testing.T) {
			plain, constrained := "/plain-"+field, "/constrained-"+field
			put(t, plain, newData)
			value := tc.value
			if field == "ETag" {
				value = replace(t, constrained)
			} else {
				put(t, constrained, newData)
			}
			body := fmt.Sprintf("<Delete><Object><Key>%s</Key></Object><Object><Key>%s</Key><%s>%s</%s></Object></Delete>",
				plain[1:], constrained[1:], field, value, field)
			status, _, response := request(t, http.MethodPost, bucketURL+"?delete", body, nil)
			checkRejected(t, status, response)
			for range 3 {
				checkPresent(t, plain)
				checkPresent(t, constrained)
				time.Sleep(100 * time.Millisecond)
			}
		})
	}

	t.Run("unconditional-batch", func(t *testing.T) {
		const key = "/unconditional"
		put(t, key, newData)
		status, _, body := request(t, http.MethodPost, bucketURL+"?delete", "<Delete><Object><Key>unconditional</Key></Object></Delete>", nil)
		tassert.Errorf(t, status == http.StatusOK, "DeleteObjects: %d, %s", status, body)
		for range 20 {
			status, _, _ = request(t, http.MethodGet, bucketURL+key, "", nil)
			if status == http.StatusNotFound {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Errorf("GET after DeleteObjects: %d", status)
	})
}

// GET and HEAD with If-Match, If-None-Match, If-Modified-Since, If-Unmodified-Since (RFC 9110, section 13.2.2)
func TestS3ReadConditions(t *testing.T) {
	const objName = "conditional-read"
	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-s3-cond-read-" + trand.String(6), Provider: apc.AIS}
		body     = []byte(trand.String(4096))
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
		config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
	)
	tassert.CheckFatal(t, err)
	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	s3Client := s3.NewFromConfig(cfg, func(opts *s3.Options) {
		opts.APIOptions = append(opts.APIOptions, func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		})
	})

	_, err = s3Client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(bck.Name), Key: aws.String(objName), Body: bytes.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))),
	})
	tassert.CheckFatal(t, err)
	head, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, aws.ToString(head.ETag) != "" && head.LastModified != nil, "expecting ETag and Last-Modified")

	var (
		etag    = aws.ToString(head.ETag)
		lastMod = *head.LastModified
		past    = lastMod.Add(-time.Hour)
		future  = lastMod.Add(time.Hour)
	)
	type conds struct {
		ifMatch, ifNoneMatch     string
		ifModSince, ifUnmodSince time.Time
		// repeated header fields (sent in addition to the above)
		addIfMatch, addIfNoneMatch string
	}
	quotedComma := `"0000,` + strings.Trim(etag, `"`) + `"` // one entity-tag containing a comma
	tests := []struct {
		name   string
		conds  conds
		status int // 0: success (200 or 206)
	}{
		{"if-match", conds{ifMatch: etag}, 0},
		{"if-match-unquoted", conds{ifMatch: strings.Trim(etag, `"`)}, 0},
		{"if-match-list", conds{ifMatch: `"0000", ` + etag}, 0},
		{"if-match-any", conds{ifMatch: "*"}, 0},
		{"if-match-mismatch", conds{ifMatch: `"0000"`}, http.StatusPreconditionFailed},
		{"if-match-weak", conds{ifMatch: "W/" + etag}, http.StatusPreconditionFailed},
		{"if-none-match", conds{ifNoneMatch: etag}, http.StatusNotModified},
		{"if-none-match-weak", conds{ifNoneMatch: "W/" + etag}, http.StatusNotModified},
		{"if-none-match-any", conds{ifNoneMatch: "*"}, http.StatusNotModified},
		{"if-none-match-mismatch", conds{ifNoneMatch: `"0000"`}, 0},
		{"if-unmodified-since-past", conds{ifUnmodSince: past}, http.StatusPreconditionFailed},
		{"if-unmodified-since-future", conds{ifUnmodSince: future}, 0},
		{"if-modified-since-past", conds{ifModSince: past}, 0},
		{"if-modified-since-last-modified", conds{ifModSince: lastMod}, http.StatusNotModified},
		{"if-modified-since-future", conds{ifModSince: future}, http.StatusNotModified},
		// S3: If-Match true and If-Unmodified-Since false => 200
		{"if-match-and-unmodified-since-past", conds{ifMatch: etag, ifUnmodSince: past}, 0},
		{"if-match-mismatch-and-none-match", conds{ifMatch: `"0000"`, ifNoneMatch: etag}, http.StatusPreconditionFailed},
		{"if-match-quoted-comma", conds{ifMatch: quotedComma}, http.StatusPreconditionFailed},
		{"if-none-match-quoted-comma", conds{ifNoneMatch: quotedComma}, 0},
		{"if-match-repeated", conds{ifMatch: `"0000"`, addIfMatch: etag}, 0},
		{"if-none-match-repeated", conds{ifNoneMatch: `"0000"`, addIfNoneMatch: etag}, http.StatusNotModified},
	}

	checkStatus := func(t *testing.T, err error, status int) {
		if status == 0 {
			tassert.CheckFatal(t, err)
			return
		}
		tassert.Fatalf(t, err != nil, "expecting HTTP %d, got success", status)
		var herr interface{ HTTPStatusCode() int }
		tassert.Fatalf(t, errors.As(err, &herr), "expecting HTTP response error, got %v", err)
		tassert.Errorf(t, herr.HTTPStatusCode() == status, "expecting HTTP %d, got %d (%v)", status, herr.HTTPStatusCode(), err)
		if status == http.StatusPreconditionFailed {
			var apiErr smithy.APIError
			if errors.As(err, &apiErr) {
				tassert.Errorf(t, apiErr.ErrorCode() == aiss3.ErrCodePreconditionFailed,
					"expecting %s, got %s", aiss3.ErrCodePreconditionFailed, apiErr.ErrorCode())
			}
		}
	}
	timePtr := func(tm time.Time) *time.Time {
		if tm.IsZero() {
			return nil
		}
		return &tm
	}
	strPtr := func(s string) *string {
		if s == "" {
			return nil
		}
		return &s
	}

	// add (not replace) a header field after the SDK has set its own
	addHdr := func(name, value string) func(*s3.Options) {
		return func(opts *s3.Options) {
			opts.APIOptions = append(opts.APIOptions, func(stack *middleware.Stack) error {
				return stack.Build.Add(middleware.BuildMiddlewareFunc("addHdr-"+name, func(
					ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler,
				) (middleware.BuildOutput, middleware.Metadata, error) {
					if req, ok := in.Request.(*smithyhttp.Request); ok {
						req.Header.Add(name, value)
					}
					return next.HandleBuild(ctx, in)
				}), middleware.After)
			})
		}
	}
	optFns := func(c conds) (fns []func(*s3.Options)) {
		if c.addIfMatch != "" {
			fns = append(fns, addHdr(cos.HdrIfMatch, c.addIfMatch))
		}
		if c.addIfNoneMatch != "" {
			fns = append(fns, addHdr(cos.HdrIfNoneMatch, c.addIfNoneMatch))
		}
		return fns
	}

	for _, test := range tests {
		t.Run("GET/"+test.name, func(t *testing.T) {
			out, err := s3Client.GetObject(t.Context(), &s3.GetObjectInput{
				Bucket: aws.String(bck.Name), Key: aws.String(objName), Range: aws.String("bytes=0-9"),
				IfMatch: strPtr(test.conds.ifMatch), IfNoneMatch: strPtr(test.conds.ifNoneMatch),
				IfModifiedSince: timePtr(test.conds.ifModSince), IfUnmodifiedSince: timePtr(test.conds.ifUnmodSince),
			}, optFns(test.conds)...)
			checkStatus(t, err, test.status)
			if err == nil {
				data, err := io.ReadAll(out.Body)
				out.Body.Close()
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, bytes.Equal(data, body[:10]), "range read: content mismatch")
			}
		})
		t.Run("HEAD/"+test.name, func(t *testing.T) {
			out, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
				Bucket: aws.String(bck.Name), Key: aws.String(objName),
				IfMatch: strPtr(test.conds.ifMatch), IfNoneMatch: strPtr(test.conds.ifNoneMatch),
				IfModifiedSince: timePtr(test.conds.ifModSince), IfUnmodifiedSince: timePtr(test.conds.ifUnmodSince),
			}, optFns(test.conds)...)
			checkStatus(t, err, test.status)
			if err == nil {
				tassert.Errorf(t, aws.ToString(out.ETag) == etag, "HEAD: expecting ETag %s, got %s", etag, aws.ToString(out.ETag))
				tassert.Errorf(t, out.LastModified != nil && out.LastModified.Equal(lastMod),
					"HEAD: expecting Last-Modified %v, got %v", lastMod, out.LastModified)
			}
		})
	}

	// GET by part number: preconditions apply to the (whole) multipart object
	t.Run("GET-part", func(t *testing.T) {
		const (
			mpuName  = objName + "-mpu"
			partSize = 5 * cos.MiB
		)
		mpu, err := s3Client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{
			Bucket: aws.String(bck.Name), Key: aws.String(mpuName),
		})
		tassert.CheckFatal(t, err)
		var (
			parts []types.CompletedPart //nolint:prealloc // two parts
			pdata = make([]byte, partSize)
		)
		_, err = crand.Read(pdata)
		tassert.CheckFatal(t, err)
		for i := int32(1); i <= 2; i++ {
			out, err := s3Client.UploadPart(t.Context(), &s3.UploadPartInput{
				Bucket: aws.String(bck.Name), Key: aws.String(mpuName), UploadId: mpu.UploadId, PartNumber: aws.Int32(i),
				Body: bytes.NewReader(pdata), ContentLength: aws.Int64(partSize),
			})
			tassert.CheckFatal(t, err)
			parts = append(parts, types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(i)})
		}
		_, err = s3Client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
			Bucket: aws.String(bck.Name), Key: aws.String(mpuName), UploadId: mpu.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		})
		tassert.CheckFatal(t, err)
		mhead, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(mpuName)})
		tassert.CheckFatal(t, err)
		metag := aws.ToString(mhead.ETag)

		for _, pt := range []struct {
			name                 string
			ifMatch, ifNoneMatch string
			partNum              int32
			status               int
		}{
			{"if-match", metag, "", 1, 0},
			{"if-match-mismatch", `"0000"`, "", 1, http.StatusPreconditionFailed},
			{"if-none-match", "", metag, 1, http.StatusNotModified},
			{"if-none-match-mismatch", "", `"0000"`, 1, 0},
			// no such part: 404 takes precedence (RFC 9110, section 13.2.1)
			{"if-none-match-no-part", "", metag, 3, http.StatusNotFound},
			{"if-match-mismatch-no-part", `"0000"`, "", 3, http.StatusNotFound},
		} {
			t.Run(pt.name, func(t *testing.T) {
				out, err := s3Client.GetObject(t.Context(), &s3.GetObjectInput{
					Bucket: aws.String(bck.Name), Key: aws.String(mpuName), PartNumber: aws.Int32(pt.partNum),
					IfMatch: strPtr(pt.ifMatch), IfNoneMatch: strPtr(pt.ifNoneMatch),
				})
				checkStatus(t, err, pt.status)
				if err == nil {
					n, err := io.Copy(io.Discard, out.Body)
					out.Body.Close()
					tassert.CheckFatal(t, err)
					tassert.Errorf(t, n == partSize, "part 1: expecting %d bytes, got %d", partSize, n)
				}
			})
		}
	})
}

// blob-download GET (S3) with preconditions, remote bucket:
// - 304 or 412: do not download (and do not cache) the object
// - conditions hold: download via blob downloader, that is, using the requested chunk size
func TestS3BlobReadConditions(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{CloudBck: true, Bck: cliBck})
	const (
		objSize   = 4 * cos.MiB
		chunkSize = 256 * cos.KiB
	)
	var (
		proxyURL = tools.GetPrimaryURL()
		bp       = tools.BaseAPIParams(proxyURL)
		bck      = cliBck
		objName  = "blob-conditional-read-" + trand.String(6)
		body     = []byte(trand.String(objSize))
		s3Client = s3.New(s3.Options{
			HTTPClient: newS3Client(false /*pathStyle*/), Region: env.AwsDefaultRegion(),
			Credentials: getS3Credentials(t), BaseEndpoint: aws.String(proxyURL + "/s3"),
		})
	)
	tlog.Logfln("PUT and evict %s (%s)", bck.Cname(objName), cos.SizeIEC(objSize))
	tools.PutObject(t, bck, objName, readers.NewBytes(body), objSize)
	t.Cleanup(func() { tassert.CheckError(t, api.DeleteObject(bp, bck, objName)) })
	tassert.CheckFatal(t, api.EvictObject(bp, bck, objName))

	head, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, aws.ToString(head.ETag) != "" && head.LastModified != nil, "expecting ETag and Last-Modified")

	const mismatch = `"0000"`
	var (
		etag     = aws.ToString(head.ETag)
		explicit = [2]string{apc.HdrBlobDownload, "true"}
		above    = [2]string{apc.HdrBlobThreshold, strconv.Itoa(objSize)}
		below    = [2]string{apc.HdrBlobThreshold, strconv.Itoa(objSize + 1)}
	)
	for _, test := range []struct {
		name                 string
		blob                 [2]string
		ifMatch, ifNoneMatch string
		ifModSince           *time.Time
		warm                 bool
		status               int // 0: success
	}{
		{name: "if-match", blob: explicit, ifMatch: etag},
		{name: "if-match-threshold", blob: above, ifMatch: etag},
		{name: "if-none-match-mismatch", blob: explicit, ifNoneMatch: mismatch},
		{name: "if-match-mismatch", blob: explicit, ifMatch: mismatch, status: http.StatusPreconditionFailed},
		{name: "if-match-mismatch-threshold", blob: above, ifMatch: mismatch, status: http.StatusPreconditionFailed},
		{name: "if-none-match", blob: explicit, ifNoneMatch: etag, status: http.StatusNotModified},
		{name: "if-modified-since", blob: explicit, ifModSince: head.LastModified, status: http.StatusNotModified},
		// regular GET
		{name: "if-match-mismatch-below-threshold", blob: below, ifMatch: mismatch, status: http.StatusPreconditionFailed},
		{name: "if-match-mismatch-warm", blob: explicit, ifMatch: mismatch, warm: true, status: http.StatusPreconditionFailed},
	} {
		t.Run(test.name, func(t *testing.T) {
			evict := func() { tassert.CheckError(t, api.EvictObject(bp, bck, objName)) }
			if test.warm {
				_, err := api.GetObject(bp, bck, objName, nil)
				tassert.CheckFatal(t, err)
				t.Cleanup(evict)
			}

			input := &s3.GetObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName), IfModifiedSince: test.ifModSince}
			if test.ifMatch != "" {
				input.IfMatch = aws.String(test.ifMatch)
			}
			if test.ifNoneMatch != "" {
				input.IfNoneMatch = aws.String(test.ifNoneMatch)
			}
			out, err := s3Client.GetObject(t.Context(), input, s3.WithAPIOptions(
				smithyhttp.SetHeaderValue(test.blob[0], test.blob[1]),
				smithyhttp.SetHeaderValue(apc.HdrBlobChunk, strconv.Itoa(chunkSize)),
			))
			if test.status != 0 {
				var herr interface{ HTTPStatusCode() int }
				tassert.Fatalf(t, errors.As(err, &herr), "expecting HTTP %d, got %v", test.status, err)
				tassert.Errorf(t, herr.HTTPStatusCode() == test.status, "expecting HTTP %d, got %v", test.status, err)
				tassert.Errorf(t, tools.CheckObjIsPresent(proxyURL, bck, objName) == test.warm, "unexpected in-cluster presence")
				return
			}
			tassert.CheckFatal(t, err)
			data, err := io.ReadAll(out.Body)
			out.Body.Close()
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, bytes.Equal(data, body), "content mismatch (%d bytes)", len(data))
			tassert.Errorf(t, aws.ToString(out.ETag) == etag, "expecting ETag %s, got %s", etag, aws.ToString(out.ETag))

			// blob GET streams the last chunk before committing the object:
			// wait for the latter (via object lock) and check the in-cluster copy
			var warm bytes.Buffer
			_, err = api.GetObject(bp, bck, objName, &api.GetArgs{Writer: &warm})
			tassert.CheckFatal(t, err)
			t.Cleanup(evict)
			tassert.Errorf(t, bytes.Equal(warm.Bytes(), body), "in-cluster content mismatch (%d bytes)", warm.Len())

			op, err := api.HeadObjectV2(bp, bck, objName, apc.GetPropsChunked, api.HeadArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, op.Chunks != nil && op.Chunks.ChunkCount == objSize/chunkSize && op.Chunks.MaxChunkSize == chunkSize,
				"expecting blob download with %d chunks, got %+v", objSize/chunkSize, op.Chunks)
			tlog.Logfln("blob GET: %d chunks of %s", op.Chunks.ChunkCount, cos.SizeIEC(op.Chunks.MaxChunkSize))
		})
	}
}

func TestS3ContentTypeGCP(t *testing.T) {
	testS3ContentTypeRemote(t, apc.GCP, http.DetectContentType([]byte("content-type round trip")))
}

func TestS3ContentTypeOCI(t *testing.T) {
	testS3ContentTypeRemote(t, apc.OCI, cos.ContentBinary)
}

func testS3ContentTypeRemote(t *testing.T, provider, absentContentType string) {
	t.Helper()
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck, RequiredCloudProvider: provider})
	_, err := api.HeadBucket(baseParams, cliBck, false /*dontAddRemote*/)
	tassert.CheckFatal(t, err)

	var (
		bck      = cliBck
		s3Client = s3.New(s3.Options{
			HTTPClient:   newS3Client(true /*pathStyle*/),
			Region:       env.AwsDefaultRegion(),
			BaseEndpoint: aws.String(proxyURL),
			UsePathStyle: true,
			Credentials:  getS3Credentials(t),
		}, func(options *s3.Options) {
			options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
				return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
			})
		})
	)

	checkNativeGET := func(t *testing.T, objName, contentType string) {
		oah, err := api.GetObject(baseParams, bck, objName, nil)
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, oah.RespHeader().Get(cos.HdrContentType) == contentType,
			"native GET Content-Type: expected %q, got %q", contentType, oah.RespHeader().Get(cos.HdrContentType))
	}
	checkNativeHEAD := func(t *testing.T, objName, contentType string, latest, present bool) {
		u, err := url.Parse(baseParams.URL + apc.URLPathObjects.Join(bck.Name, objName))
		tassert.CheckFatal(t, err)
		q := u.Query()
		bck.SetQuery(q)
		if latest {
			q.Set(apc.QparamLatestVer, "true")
		}
		q.Set(apc.QparamProps, apc.GetPropsNameSize)
		u.RawQuery = q.Encode()

		req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, u.String(), http.NoBody)
		tassert.CheckFatal(t, err)
		api.SetAuxHeaders(req, &baseParams)
		resp, err := baseParams.Client.Do(req)
		tassert.CheckFatal(t, err)
		defer resp.Body.Close()
		tassert.Errorf(t, resp.StatusCode == http.StatusOK, "native HEAD status: expected %d, got %d", http.StatusOK, resp.StatusCode)
		tassert.Errorf(t, resp.Header.Get(cmn.HdrObjPresent) == strconv.FormatBool(present),
			"native HEAD present: expected %t, got %q", present, resp.Header.Get(cmn.HdrObjPresent))
		tassert.Errorf(t, resp.Header.Get(cos.HdrContentType) == contentType,
			"native HEAD Content-Type: expected %q, got %q", contentType, resp.Header.Get(cos.HdrContentType))
	}
	checkS3GET := func(t *testing.T, objName, contentType string) {
		out, err := s3Client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
		tassert.CheckFatal(t, err)
		_, copyErr := io.Copy(io.Discard, out.Body)
		closeErr := out.Body.Close()
		tassert.CheckFatal(t, copyErr)
		tassert.CheckFatal(t, closeErr)
		tassert.Errorf(t, out.ContentType != nil && *out.ContentType == contentType,
			"S3 GET Content-Type: expected %q, got %v", contentType, out.ContentType)
	}
	checkS3Metadata := func(t *testing.T, objName, contentType string) {
		out, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, out.ContentType != nil && *out.ContentType == contentType,
			"S3 HEAD Content-Type: expected %q, got %v", contentType, out.ContentType)
		if provider == apc.GCP && contentType == absentContentType {
			// S3 must return listing metadata even when the detected Content-Type contains a space.
			page, err := s3Client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String(bck.Name), Prefix: aws.String(objName)})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(page.Contents) == 1, "expected one S3 entry for %q, got %d", objName, len(page.Contents))
			obj := page.Contents[0]
			tassert.Errorf(t, aws.ToString(obj.Key) == objName && aws.ToString(obj.ETag) != "" && !aws.ToTime(obj.LastModified).IsZero(),
				"incomplete S3 listing for %q: %+v", objName, obj)

			// The native listing must preserve the full Content-Type, including the charset.
			lst, err := api.ListObjects(baseParams, bck, &apc.LsoMsg{Prefix: objName, Props: apc.GetPropsCustom}, api.ListArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, len(lst.Entries) == 1 && cmn.S2CustomVal(lst.Entries[0].Custom, cos.HdrContentType) == contentType,
				"expected native listing for %q to include Content-Type %q", objName, contentType)
		}
	}

	const payload = "content-type round trip"
	tests := []struct {
		name, contentType, expected string
		omitContentType             bool
	}{
		{name: "Custom", contentType: "application/x-aistore-content-type-test", expected: "application/x-aistore-content-type-test"},
		{name: "ExplicitDefault", contentType: cos.ContentBinary, expected: cos.ContentBinary},
		{name: "Absent", expected: absentContentType, omitContentType: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var (
				objName     = "content-type-" + trand.String(8)
				body        = strings.NewReader(payload)
				contentType *string
				options     []func(*s3.Options)
			)
			if test.contentType != "" {
				contentType = aws.String(test.contentType)
			}
			if test.omitContentType {
				// The SDK supplies application/octet-stream when ContentType is nil.
				// Remove that generated value to exercise a truly absent wire header.
				options = append(options, func(options *s3.Options) {
					options.APIOptions = append(options.APIOptions, removeGeneratedContentType)
				})
			}

			_, err := s3Client.PutObject(t.Context(), &s3.PutObjectInput{
				Bucket: aws.String(bck.Name), Key: aws.String(objName), Body: body,
				ContentLength: aws.Int64(int64(body.Len())), ContentType: contentType,
			}, options...)
			tassert.CheckFatal(t, err)
			t.Cleanup(func() { _ = api.DeleteObject(baseParams, bck, objName) })

			t.Run("Warm", func(t *testing.T) {
				checkS3Metadata(t, objName, test.expected)
				checkNativeHEAD(t, objName, test.expected, false /*latest*/, true /*present*/)
				checkNativeHEAD(t, objName, test.expected, true /*latest*/, true /*present*/)
				checkNativeGET(t, objName, test.expected)
			})

			tassert.CheckFatal(t, api.EvictObject(baseParams, bck, objName))
			t.Run("ColdHEAD", func(t *testing.T) {
				// Native HEAD only emits Content-Type for an in-cluster object.
				checkNativeHEAD(t, objName, "", false /*latest*/, false /*present*/)
				checkNativeHEAD(t, objName, "", true /*latest*/, false /*present*/)
				checkS3Metadata(t, objName, test.expected) // remote HEAD does not cache the object
			})

			t.Run("ColdNativeGET", func(t *testing.T) {
				checkNativeGET(t, objName, test.expected)
				checkNativeHEAD(t, objName, test.expected, false /*latest*/, true /*present*/)
				checkS3GET(t, objName, test.expected) // warm after the native cold GET
			})

			tassert.CheckFatal(t, api.EvictObject(baseParams, bck, objName))
			t.Run("ColdS3GET", func(t *testing.T) {
				checkS3GET(t, objName, test.expected)
				checkNativeHEAD(t, objName, test.expected, false /*latest*/, true /*present*/)
				checkNativeGET(t, objName, test.expected) // warm after the S3 cold GET
			})
		})
	}
}

func TestS3ObjMetadataGCP(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck, RequiredCloudProvider: apc.GCP})
	_, err := api.HeadBucket(baseParams, cliBck, false /*dontAddRemote*/)
	tassert.CheckFatal(t, err)

	var (
		bck             = cliBck
		objName         = "metadata-" + trand.String(8)
		metadata        = map[string]string{"env": "triage", "version": "1"}
		requestMetadata = map[string]string{
			"env": "triage", "version": "1",
			"ais-cksum-type": "forged", "x-goog-meta-ais-cksum-val": "forged",
		}
		s3Client = s3.New(s3.Options{
			HTTPClient:   newS3Client(true /*pathStyle*/),
			Region:       env.AwsDefaultRegion(),
			BaseEndpoint: aws.String(proxyURL),
			UsePathStyle: true,
			Credentials:  getS3Credentials(t),
		}, func(options *s3.Options) {
			options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
				return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
			})
		})
	)

	checkS3 := func(t *testing.T) {
		out, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name), Key: aws.String(objName),
		})
		tassert.CheckFatal(t, err)
		for k, v := range metadata {
			tassert.Errorf(t, out.Metadata[k] == v,
				"S3 HEAD metadata %q: expected %q, got %q", k, v, out.Metadata[k])
		}
		for _, k := range []string{"ais-cksum-type", "ais-cksum-val"} {
			tassert.Errorf(t, out.Metadata[k] != "forged",
				"S3 HEAD returned forged checksum metadata %q=%q", k, out.Metadata[k])
		}
	}
	checkNative := func(t *testing.T) {
		op, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsCustom, api.HeadArgs{})
		tassert.CheckFatal(t, err)
		var userCount int
		for k, v := range op.CustomMD {
			if !strings.HasPrefix(k, aiss3.HeaderMetaPrefix) {
				continue
			}
			userCount++
			key := strings.ToLower(strings.TrimPrefix(k, aiss3.HeaderMetaPrefix))
			tassert.Errorf(t, metadata[key] == v,
				"native HEAD returned unexpected metadata %q=%q", k, v)
		}
		tassert.Errorf(t, userCount == len(metadata),
			"native HEAD returned %d user metadata entries, expected %d: %v", userCount, len(metadata), op.CustomMD)
	}

	body := strings.NewReader("metadata round trip")
	_, err = s3Client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(bck.Name), Key: aws.String(objName), Body: body,
		ContentLength: aws.Int64(int64(body.Len())), Metadata: requestMetadata,
	})
	tassert.CheckFatal(t, err)
	t.Cleanup(func() { _ = api.DeleteObject(baseParams, bck, objName) })

	t.Run("Warm", func(t *testing.T) {
		checkS3(t)
		checkNative(t)
	})

	// Eviction proves that subsequent checks reconstruct metadata from GCP,
	// rather than from AIStore's cached LOM.
	tassert.CheckFatal(t, api.EvictObject(baseParams, bck, objName))
	t.Run("ColdHEAD", func(t *testing.T) {
		checkS3(t)
		checkNative(t)
	})

	t.Run("ColdNativeGET", func(t *testing.T) {
		oah, err := api.GetObject(baseParams, bck, objName, nil)
		tassert.CheckFatal(t, err)
		attrs := oah.Attrs()
		for k, v := range metadata {
			key := http.CanonicalHeaderKey(aiss3.HeaderMetaPrefix + k)
			tassert.Errorf(t, attrs.CustomMD[key] == v,
				"native GET metadata %q: expected %q, got %q", key, v, attrs.CustomMD[key])
		}
		checkS3(t) // warm after the native cold GET
	})
}

func TestS3ObjMetadataOCI(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck, RequiredCloudProvider: apc.OCI})
	_, err := api.HeadBucket(baseParams, cliBck, false /*dontAddRemote*/)
	tassert.CheckFatal(t, err)
	s3Client := s3.New(s3.Options{
		HTTPClient: newS3Client(true /*pathStyle*/), Region: env.AwsDefaultRegion(),
		BaseEndpoint: aws.String(proxyURL), UsePathStyle: true, Credentials: getS3Credentials(t),
	}, func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		})
	})

	for _, mode := range []string{"S3PUT", "NativePUT", "NativeMultipart"} {
		t.Run(mode, func(t *testing.T) {
			testS3ObjMetadataOCI(t, s3Client, mode)
		})
	}
}

func testS3ObjMetadataOCI(t *testing.T, s3Client *s3.Client, mode string) {
	t.Helper()
	size := 128
	if mode == "NativeMultipart" {
		size = 650000
		value := os.Getenv(env.OCIMultiPartUploadThreshold)
		if value == "" {
			t.Skipf("set %s in deployment and tests to exercise automatic MPU", env.OCIMultiPartUploadThreshold)
		}
		threshold, err := cos.ParseSize(value, "")
		tassert.CheckFatal(t, err)
		if threshold >= int64(size) {
			t.Skipf("automatic MPU threshold %d must be below object size %d", threshold, size)
		}
	}
	payload := []byte("metadata round trip\n")
	data := bytes.Repeat(payload, (size+len(payload)-1)/len(payload))[:size]
	objName := "metadata-" + trand.String(8)
	t.Cleanup(func() { _ = api.DeleteObject(baseParams, cliBck, objName) })
	const contentType = "application/x-aistore-metadata-test"
	metadata := map[string]string{"env": "triage", "version": "1"}
	putOCIAttributes(t, s3Client, mode, objName, data, contentType, metadata, true)
	checkOCIAttributes(t, s3Client, objName, data, contentType, metadata)
	for _, forwarded := range []bool{false, true} {
		name := "CopySameTarget"
		if forwarded {
			name = "CopyOtherTarget"
		}
		t.Run(name, func(t *testing.T) { testOCICopyAttributes(t, s3Client, objName, data, forwarded) })
	}
	if mode == "NativeMultipart" {
		t.Run("RangeReads", func(t *testing.T) { testOCIBlobAttributes(t, s3Client, objName, data) })
	}
	// Overwrite the cached object, first with fewer keys and a different type, then with neither.
	for _, replacement := range []struct {
		name, contentType string
		metadata          map[string]string
	}{
		{"Replace", "application/x-aistore-replacement", map[string]string{"env": "replacement"}},
		{"Clear", "", nil},
	} {
		t.Run(replacement.name, func(t *testing.T) {
			testOCIOverwriteAttributes(t, s3Client, mode, objName, data, replacement.contentType, replacement.metadata)
		})
	}
}

func putOCIAttributes(t *testing.T, client *s3.Client, mode, objName string, data []byte, contentType string, metadata map[string]string, forged bool) {
	t.Helper()
	md := make(map[string]string, len(metadata)+2)
	for k, v := range metadata {
		md[k] = v
	}
	if forged {
		md["ais-cksum-type"] = "forged"
		md["opc-meta-ais-cksum-val"] = "forged"
	}
	if mode == "S3PUT" {
		input := &s3.PutObjectInput{Bucket: aws.String(cliBck.Name), Key: aws.String(objName), Body: bytes.NewReader(data), ContentLength: aws.Int64(int64(len(data))), Metadata: md}
		if contentType != "" {
			input.ContentType = aws.String(contentType)
		}
		_, err := client.PutObject(t.Context(), input)
		tassert.CheckFatal(t, err)
		return
	}
	header := make(http.Header)
	if contentType != "" {
		header.Set(cos.HdrContentType, contentType)
	}
	for k, v := range md {
		prefix := cmn.AwsHeaderMetaPrefix
		if k == "version" {
			prefix = cmn.OCIHeaderMetaPrefix
		}
		header.Set(prefix+k, v)
	}
	_, err := api.PutObject(&api.PutArgs{BaseParams: baseParams, Bck: cliBck, ObjName: objName, Reader: readers.NewBytes(data), Size: uint64(len(data)), Header: header})
	tassert.CheckFatal(t, err)
}

func checkOCIAttributes(t *testing.T, client *s3.Client, objName string, data []byte, contentType string, metadata map[string]string) {
	t.Helper()
	if contentType == "" {
		contentType = cos.ContentBinary
	}
	for _, cold := range []bool{false, true} {
		if cold {
			tassert.CheckFatal(t, api.EvictObject(baseParams, cliBck, objName))
		}
		head, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(cliBck.Name), Key: aws.String(objName)})
		tassert.CheckFatal(t, err)
		checkOCIMetadataValues(t, head.Metadata, metadata)
		tassert.Errorf(t, aws.ToString(head.ContentType) == contentType, "S3 HEAD Content-Type: got %q, want %q", aws.ToString(head.ContentType), contentType)
		native, err := api.HeadObjectV2(baseParams, cliBck, objName, apc.GetPropsCustom, api.HeadArgs{})
		tassert.CheckFatal(t, err)
		checkOCIMetadataValues(t, native.CustomMD, metadata)
		var body bytes.Buffer
		got, err := api.GetObject(baseParams, cliBck, objName, &api.GetArgs{Writer: &body})
		tassert.CheckFatal(t, err)
		checkOCIMetadataValues(t, got.Attrs().CustomMD, metadata)
		tassert.Errorf(t, bytes.Equal(body.Bytes(), data), "native GET contents differ (cold=%t)", cold)
		tassert.Errorf(t, got.RespHeader().Get(cos.HdrContentType) == contentType, "native GET Content-Type: got %q, want %q", got.RespHeader().Get(cos.HdrContentType), contentType)
		if cold {
			tassert.CheckFatal(t, api.EvictObject(baseParams, cliBck, objName))
		}
		out, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String(cliBck.Name), Key: aws.String(objName)})
		tassert.CheckFatal(t, err)
		actual, readErr := io.ReadAll(out.Body)
		closeErr := out.Body.Close()
		tassert.CheckFatal(t, readErr)
		tassert.CheckFatal(t, closeErr)
		checkOCIMetadataValues(t, out.Metadata, metadata)
		tassert.Errorf(t, bytes.Equal(actual, data), "S3 GET contents differ (cold=%t)", cold)
		tassert.Errorf(t, aws.ToString(out.ContentType) == contentType, "S3 GET Content-Type: got %q, want %q", aws.ToString(out.ContentType), contentType)
	}
}

func checkOCIMetadataValues(t *testing.T, got, want map[string]string) {
	t.Helper()
	normalized := make(map[string]string, len(got))
	for k, v := range got {
		k = strings.TrimPrefix(k, cmn.AwsHeaderMetaPrefix)
		normalized[strings.ToLower(k)] = v
		tassert.Errorf(t, v != "forged", "exposed forged metadata %q=%q", k, v)
	}
	// AIS adds checksum metadata, so validate the requested keys rather than map length.
	for _, k := range []string{"env", "version"} {
		value, present := normalized[k]
		expected, required := want[k]
		tassert.Errorf(t, present == required && value == expected, "metadata %q: got %q (present=%t), want %q (present=%t)", k, value, present, expected, required)
	}
}

func testOCIOverwriteAttributes(t *testing.T, client *s3.Client, mode, objName string, data []byte, contentType string, metadata map[string]string) {
	t.Helper()
	putOCIAttributes(t, client, mode, objName, data, contentType, metadata, false)
	checkOCIAttributes(t, client, objName, data, contentType, metadata)
}

func testOCICopyAttributes(t *testing.T, client *s3.Client, src string, data []byte, forwarded bool) {
	t.Helper()
	smap := tools.GetClusterMap(t, proxyURL)
	if forwarded && smap.CountActiveTs() < 2 {
		t.Skip("forwarded copy requires two targets")
	}
	smap.InitDigests()
	bck := meta.CloneBck(&cliBck)
	owner, err := smap.HrwObjName2T(bck, src)
	tassert.CheckFatal(t, err)
	dst := ""
	for i := range 1000 {
		candidate := fmt.Sprintf("%s-copy-%d", src, i)
		target, err := smap.HrwObjName2T(bck, candidate)
		tassert.CheckFatal(t, err)
		if (target.ID() != owner.ID()) == forwarded {
			dst = candidate
			break
		}
	}
	tassert.Fatalf(t, dst != "", "could not select destination for forwarded=%t", forwarded)
	t.Cleanup(func() { _ = api.DeleteObject(baseParams, cliBck, dst) })
	tassert.CheckFatal(t, api.CopyObject(baseParams, &api.CopyArgs{FromBck: cliBck, FromObjName: src, ToBck: cliBck, ToObjName: dst}))
	checkOCIAttributes(t, client, dst, data, "application/x-aistore-metadata-test", map[string]string{"env": "triage", "version": "1"})
}

func testOCIBlobAttributes(t *testing.T, client *s3.Client, objName string, data []byte) {
	t.Helper()
	tassert.CheckFatal(t, api.EvictObject(baseParams, cliBck, objName))
	xid, err := blobDownload(baseParams, cliBck, objName, &apc.BlobMsg{
		FullSize: int64(len(data)), ChunkSize: cmn.ChunkSizeMin, NumWorkers: 4,
	})
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, api.WaitForXaction(baseParams, &xact.ArgsMsg{
		ID: xid, Kind: apc.ActBlobDl, Timeout: tools.EvictPrefetchTimeout,
	}))
	props, err := api.HeadObjectV2(baseParams, cliBck, objName, apc.GetPropsChunked, api.HeadArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, props.Chunks != nil && props.Chunks.ChunkCount > 1, "expected parallel blob download to create multiple chunks")
	checkOCIAttributes(t, client, objName, data, "application/x-aistore-metadata-test", map[string]string{"env": "triage", "version": "1"})
}

// export AWS_PROFILE=default; export AIS_ENDPOINT="http://localhost:8080"; export BUCKET="aws://..."; go test -v -run="TestS3ObjMetadata" -count=1 ./ais/test/.
func TestS3ObjMetadata(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, Bck: cliBck, RequiredCloudProvider: apc.AWS})

	var (
		bck     = cliBck
		objName = "object.txt"
		objSize = 50 * cos.KiB
	)

	_, err := api.HeadBucket(baseParams, bck, false)
	tassert.CheckFatal(t, err)

	cfg, err := config.LoadDefaultConfig(
		t.Context(),
		loadCredentials(t),
	)
	tassert.CheckFatal(t, err)
	s3Client := s3.NewFromConfig(cfg)

	metadata := map[string]string{
		"User": "guest",
		"name": "test",
	}

	t.Run("PutObject", func(t *testing.T) {
		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: int64(objSize), CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		header := make(http.Header)
		for k, v := range metadata {
			header.Set(aiss3.HeaderMetaPrefix+k, v)
		}
		_, err = api.PutObject(&api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
			Reader:     reader,
			Header:     header,
		})
		tassert.CheckFatal(t, err)

		output, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name),
			Key:    aws.String(objName),
		})
		tassert.CheckFatal(t, err)

		for k, v := range metadata {
			tassert.Errorf(t, output.Metadata[strings.ToLower(k)] == v, `Metadata does not match (key: %q, local: %q != remote: %q)`, k, v, output.Metadata[k])
		}

		// Evict the cached copy to force a remote HEAD through the AIStore S3 gateway.
		tassert.CheckFatal(t, api.EvictObject(baseParams, bck, objName))
		cfg.HTTPClient = newS3Client(true /*pathStyle*/)
		aisClient := s3.NewFromConfig(cfg, func(opts *s3.Options) {
			opts.BaseEndpoint = aws.String(proxyURL)
			opts.UsePathStyle = true
		})
		output, err = aisClient.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name),
			Key:    aws.String(objName),
		})
		tassert.CheckFatal(t, err)
		for k, v := range metadata {
			tassert.Errorf(t, output.Metadata[strings.ToLower(k)] == v,
				`Metadata does not match after cold HEAD (key: %q, local: %q != remote: %q)`,
				k, v, output.Metadata[k])
		}
	})

	t.Run("PutObjectMultipart", func(t *testing.T) {
		const (
			objSize  = 20 * cos.MiB
			partSize = 5 * cos.MiB
		)

		reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: int64(objSize), CksumType: cos.ChecksumNone})
		tassert.CheckFatal(t, err)
		cfg.HTTPClient = newS3Client(true /*pathStyle*/)
		aisClient := s3.NewFromConfig(cfg)
		uploader := s3manager.NewUploader(aisClient, func(uploader *s3manager.Uploader) {
			uploader.PartSize = partSize
			uploader.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			uploader.ClientOptions = []func(*s3.Options){
				func(opts *s3.Options) {
					opts.BaseEndpoint = aws.String(proxyURL)
				},
			}
		}, func(uploader *s3manager.Uploader) {
			uploader.ClientOptions = append(uploader.ClientOptions, func(options *s3.Options) {
				options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
					return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
				})
			})
		})
		_, err = uploader.Upload(t.Context(), &s3.PutObjectInput{
			Bucket:        aws.String(bck.Name),
			Key:           aws.String(objName),
			Body:          reader,
			ContentLength: aws.Int64(objSize),
			Metadata:      metadata,
		})
		tassert.CheckFatal(t, err)

		headOutput, err := s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(bck.Name),
			Key:    aws.String(objName),
		})
		tassert.CheckFatal(t, err)

		for k, v := range metadata {
			tassert.Errorf(t, headOutput.Metadata[strings.ToLower(k)] == v, `Metadata does not match (key: %q, local: %q != remote: %q)`, k, v, headOutput.Metadata[k])
		}
	})
}

// This test specifically targets the rlock implementation in tgts3mpt.go
// We will create large object (forces multipart storage) + concurrent S3 range requests
func TestS3MultipartPartOperations(t *testing.T) {
	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-mpt-rlock-" + trand.String(6), Provider: apc.AIS}
		objName  = "mpt-rlock-test.dat"
		objSize  = int64(200 * cos.MiB) // Large object for multipart storage
	)

	// Create AIStore bucket
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: objSize, CksumType: cos.ChecksumNone})
	tassert.CheckFatal(t, err)

	_, err = api.PutObject(&api.PutArgs{
		BaseParams: tools.BaseAPIParams(proxyURL),
		Bck:        bck,
		ObjName:    objName,
		Reader:     reader,
	})
	tassert.CheckFatal(t, err)
	tlog.Logfln("Created large object %s (%s)", objName, cos.SizeIEC(objSize))

	const (
		numConcurrentReaders   = 8
		numIterationsPerReader = 3
	)
	// Use S3 client for reading
	var (
		s3Client = s3.New(s3.Options{
			HTTPClient:   newS3Client(true /*pathStyle*/),
			Region:       "us-east-1",
			BaseEndpoint: aws.String(proxyURL),
			UsePathStyle: true,
			Credentials:  getS3Credentials(t),
		})
		errorsCh = make(chan error, numConcurrentReaders*numIterationsPerReader*2)
		wg       sync.WaitGroup
	)
	tlog.Logfln("Starting concurrent rlock test on multipart object: %d readers × %d iterations × 2 operations = %d total operations",
		numConcurrentReaders, numIterationsPerReader, numConcurrentReaders*numIterationsPerReader*2)

	// Test concurrent operations on the large object
	for readerID := range numConcurrentReaders {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			for iteration := range numIterationsPerReader {
				// Range requests across different parts of large object
				startByte := int64(id*25*cos.MiB + iteration*cos.MiB)
				endByte := startByte + 1023 // 1KB chunks

				getOutput, err := s3Client.GetObject(t.Context(), &s3.GetObjectInput{
					Bucket: aws.String(bck.Name),
					Key:    aws.String(objName),
					Range:  aws.String(fmt.Sprintf("bytes=%d-%d", startByte, endByte)),
				})
				if err != nil {
					errorsCh <- fmt.Errorf("reader %d iteration %d GetObject range failed: %v", id, iteration, err)
					return
				}

				data, err := io.ReadAll(getOutput.Body)
				getOutput.Body.Close()
				if err != nil {
					errorsCh <- fmt.Errorf("reader %d iteration %d: failed to read range body: %v", id, iteration, err)
					return
				}

				if len(data) != 1024 {
					errorsCh <- fmt.Errorf("reader %d iteration %d: expected 1024 bytes, got %d", id, iteration, len(data))
					return
				}

				// Head requests
				_, err = s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
					Bucket: aws.String(bck.Name),
					Key:    aws.String(objName),
				})
				if err != nil {
					errorsCh <- fmt.Errorf("reader %d iteration %d HeadObject failed: %v", id, iteration, err)
					return
				}
			}
		}(readerID)
	}

	// Wait for all concurrent operations to complete
	wg.Wait()
	close(errorsCh)

	// Check for any race condition errorsCh
	for err := range errorsCh {
		tassert.CheckFatal(t, err)
	}
}

func TestS3MultipartErrorHandling(t *testing.T) {
	// NOTE: reverse proxy is set unconditionally below - see also docs/s3compat.md
	// ("Feature flags: S3-Redirect-Rebuild versus S3-Reverse-Proxy")

	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-s3-mpt-err-" + trand.String(6), Provider: apc.AIS}
		testData = "test"
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	tools.EnableClusterFeatures(t, feat.S3ReverseProxy)

	s3Client := s3.New(s3.Options{
		HTTPClient:   newS3Client(true /*pathStyle*/),
		Region:       env.AwsDefaultRegion(),
		BaseEndpoint: aws.String(proxyURL),
		UsePathStyle: true,
		Credentials:  getS3Credentials(t),
	})

	// invalid upload IDs, including a long one with dots (see ais/tgtmpt.go ufestID)
	for _, uploadID := range []string{"invalid-upload-id", strings.Repeat("Ab3.x_Z-9", 29)[:255]} {
		_, err := s3Client.UploadPart(t.Context(), &s3.UploadPartInput{
			Bucket:        aws.String(bck.Name),
			Key:           aws.String("test-object"),
			PartNumber:    aws.Int32(1),
			UploadId:      aws.String(uploadID),
			Body:          strings.NewReader(testData),
			ContentLength: aws.Int64(int64(len(testData))),
		})
		checkNoSuchUpload(t, "upload-part", uploadID, err)

		_, err = s3Client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
			Bucket:   aws.String(bck.Name),
			Key:      aws.String("test-object"),
			UploadId: aws.String(uploadID),
			MultipartUpload: &types.CompletedMultipartUpload{
				Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: aws.String("etag")}},
			},
		})
		checkNoSuchUpload(t, "complete", uploadID, err)

		_, err = s3Client.AbortMultipartUpload(t.Context(), &s3.AbortMultipartUploadInput{
			Bucket:   aws.String(bck.Name),
			Key:      aws.String("test-object"),
			UploadId: aws.String(uploadID),
		})
		checkNoSuchUpload(t, "abort", uploadID, err)
	}

	created, err := s3Client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String(bck.Name), Key: aws.String("part-checksum"),
	})
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		_, err := s3Client.AbortMultipartUpload(context.WithoutCancel(t.Context()), &s3.AbortMultipartUploadInput{
			Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId,
		})
		tassert.CheckError(t, err)
	})
	for _, tc := range []struct {
		name, ty, data string
	}{
		{"valid-md5", cos.ChecksumMD5, testData},
		{"bad-md5", cos.ChecksumMD5, "oops"},
		{"bad-crc32c", cos.ChecksumCRC32C, "oops"},
		{"bad-sha256", cos.ChecksumSHA256, "oops"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			val := cos.ChecksumB2S([]byte(testData), tc.ty)
			part, err := s3Client.UploadPart(t.Context(), &s3.UploadPartInput{
				Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId,
				PartNumber: aws.Int32(1), Body: strings.NewReader(tc.data), ContentLength: aws.Int64(int64(len(tc.data))),
			}, s3.WithAPIOptions(
				smithyhttp.SetHeaderValue(apc.HdrObjCksumType, tc.ty),
				smithyhttp.SetHeaderValue(apc.HdrObjCksumVal, val),
			))
			if tc.data == testData {
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, aws.ToString(part.ETag) == cmn.QuoteETag(val), "unexpected ETag %q", aws.ToString(part.ETag))
				return
			}
			var httpErr *smithyhttp.ResponseError
			tassert.Errorf(t, errors.As(err, &httpErr) && httpErr.HTTPStatusCode() == http.StatusBadRequest,
				"expected HTTP 400 for mismatched part checksum, got %v", err)
		})
	}
}

func checkNoSuchUpload(t *testing.T, op, uploadID string, err error) {
	t.Helper()
	var s3Err smithy.APIError
	tassert.Errorf(t, errors.As(err, &s3Err) && s3Err.ErrorCode() == "NoSuchUpload",
		"%s [len(upload ID)=%d]: expected NoSuchUpload error, got: %v", op, len(uploadID), err)

	var httpErr *smithyhttp.ResponseError
	tassert.Errorf(t, errors.As(err, &httpErr) && httpErr.HTTPStatusCode() == http.StatusNotFound,
		"%s [len(upload ID)=%d]: expected HTTP 404, got: %v", op, len(uploadID), err)
}

func TestS3MultipartCompletionChecksum(t *testing.T) {
	proxyURL := tools.GetPrimaryURL()
	bp := tools.BaseAPIParams(proxyURL)
	bck := cmn.Bck{Name: "test-s3-mpt-cksum-" + trand.String(6), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh)},
	}, true)
	client := s3.New(s3.Options{
		HTTPClient: newS3Client(true), Region: env.AwsDefaultRegion(), RetryMaxAttempts: 1,
		BaseEndpoint: aws.String(proxyURL), UsePathStyle: true, Credentials: getS3Credentials(t),
		APIOptions: []func(*middleware.Stack) error{func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		}},
	})

	data := [][]byte{generatePartData(1, 64*cos.KiB), generatePartData(2, 1024)}
	full := bytes.Join(data, nil)
	xx, crc := computeXXHash(full), computeCRC32C(full)
	for _, tc := range []struct {
		name                   string
		order                  []int
		reject, accept, stored *cos.Cksum
	}{
		{"ordered", []int{1, 2}, computeXXHash(data[0]), xx, xx},
		{"combined-crc32c", []int{1, 2}, computeCRC32C(data[0]), crc, xx},
		{"out-of-order", []int{2, 1}, xx, crc, crc},
		{"crc32c-mismatch", []int{2, 1}, computeCRC32C(data[0]), crc, crc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created, err := client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{
				Bucket: aws.String(bck.Name), Key: aws.String(tc.name),
			})
			tassert.CheckFatal(t, err)
			t.Cleanup(func() {
				if created.UploadId != nil {
					_, _ = client.AbortMultipartUpload(context.WithoutCancel(t.Context()), &s3.AbortMultipartUploadInput{
						Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId,
					})
				}
			})
			parts := make([]types.CompletedPart, len(data))
			for _, n := range tc.order {
				num := aws.Int32(int32(n))
				part, err := client.UploadPart(t.Context(), &s3.UploadPartInput{
					Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId, PartNumber: num,
					Body: bytes.NewReader(data[n-1]), ContentLength: aws.Int64(int64(len(data[n-1]))),
				})
				tassert.CheckFatal(t, err)
				parts[n-1] = types.CompletedPart{PartNumber: num, ETag: part.ETag}
			}
			input := &s3.CompleteMultipartUploadInput{
				Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
			}
			_, err = client.CompleteMultipartUpload(t.Context(), input, s3ChecksumHeaders(tc.reject))
			var herr *smithyhttp.ResponseError
			tassert.Fatalf(t, errors.As(err, &herr) && herr.HTTPStatusCode() == http.StatusBadRequest,
				"expected HTTP 400, got %v", err)
			_, err = api.HeadObjectV2(bp, bck, tc.name, apc.GetPropsChecksum, api.HeadArgs{})
			tassert.Fatalf(t, cmn.IsStatusNotFound(err), "expected unpublished object, got %v", err)

			_, err = client.CompleteMultipartUpload(t.Context(), input, s3ChecksumHeaders(tc.accept))
			tassert.CheckFatal(t, err)
			created.UploadId = nil
			props, err := api.HeadObjectV2(bp, bck, tc.name, apc.GetPropsChecksum, api.HeadArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, tc.stored.Equal(props.Checksum()), "expected %v, got %v", tc.stored, props.Checksum())
		})
	}
}

func s3ChecksumHeaders(ck *cos.Cksum) func(*s3.Options) {
	return s3.WithAPIOptions(
		smithyhttp.SetHeaderValue(apc.HdrObjCksumType, ck.Ty()),
		smithyhttp.SetHeaderValue(apc.HdrObjCksumVal, ck.Val()),
	)
}

func TestS3MultipartUploadObjectBinding(t *testing.T) {
	var (
		proxyURL = tools.GetPrimaryURL()
		srcBck   = cmn.Bck{Name: "test-s3-mpt-bind-src-" + trand.String(6), Provider: apc.AIS}
		dstBck   = cmn.Bck{Name: "test-s3-mpt-bind-dst-" + trand.String(6), Provider: apc.AIS}
	)

	tools.CreateBucket(t, proxyURL, srcBck, nil, true /*cleanup*/)
	tools.CreateBucket(t, proxyURL, dstBck, nil, true /*cleanup*/)

	smap := tools.GetClusterMap(t, proxyURL)
	tsi, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)

	s3Client := s3.New(s3.Options{
		HTTPClient:   newS3Client(true /*pathStyle*/),
		Region:       env.AwsDefaultRegion(),
		BaseEndpoint: aws.String(proxyURL),
		UsePathStyle: true,
		Credentials:  getS3Credentials(t),
		APIOptions: []func(*middleware.Stack) error{func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		}},
	})

	for _, test := range []struct {
		name         string
		requestBck   cmn.Bck
		differentObj bool
		wantStatus   int
	}{
		{name: "same-object", requestBck: srcBck, wantStatus: http.StatusOK},
		{name: "same-bucket-different-object", requestBck: srcBck, differentObj: true, wantStatus: http.StatusNotFound},
		{name: "different-bucket", requestBck: dstBck, differentObj: true, wantStatus: http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			srcObj := tools.GenerateObjectNameOnTarget(test.name+"-src-", srcBck, smap, tsi)
			requestObj := srcObj
			if test.differentObj {
				requestObj = tools.GenerateObjectNameOnTarget(test.name+"-request-", test.requestBck, smap, tsi)
			}
			body := []byte("multipart object binding")

			created, err := s3Client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{
				Bucket: aws.String(srcBck.Name),
				Key:    aws.String(srcObj),
			})
			tassert.CheckFatal(t, err)
			uploadOpen := true
			t.Cleanup(func() {
				if uploadOpen {
					_, _ = s3Client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
						Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId,
					})
				}
			})

			part, err := s3Client.UploadPart(t.Context(), &s3.UploadPartInput{
				Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId,
				PartNumber: aws.Int32(1), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))),
			})
			tassert.CheckFatal(t, err)
			completed := &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{
				ETag: part.ETag, PartNumber: aws.Int32(1),
			}}}

			if test.wantStatus != http.StatusOK {
				_, err = s3Client.AbortMultipartUpload(t.Context(), &s3.AbortMultipartUploadInput{
					Bucket: aws.String(test.requestBck.Name), Key: aws.String(requestObj), UploadId: created.UploadId,
				})
				var abortAPIErr smithy.APIError
				tassert.Fatalf(t, errors.As(err, &abortAPIErr) && abortAPIErr.ErrorCode() == "NoSuchUpload",
					"expected abort NoSuchUpload for upload bound to %s/%s, got: %v", srcBck.Name, srcObj, err)
				var abortHTTPErr *smithyhttp.ResponseError
				tassert.Fatalf(t, errors.As(err, &abortHTTPErr) && abortHTTPErr.HTTPStatusCode() == test.wantStatus,
					"expected abort HTTP %d, got: %v", test.wantStatus, err)
			}
			_, err = s3Client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
				Bucket: aws.String(test.requestBck.Name), Key: aws.String(requestObj),
				UploadId: created.UploadId, MultipartUpload: completed,
			})
			if test.wantStatus == http.StatusOK {
				tassert.CheckFatal(t, err)
				uploadOpen = false
				return
			}
			var apiErr smithy.APIError
			tassert.Fatalf(t, errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchUpload",
				"expected NoSuchUpload for upload bound to %s/%s, got: %v", srcBck.Name, srcObj, err)
			var httpErr *smithyhttp.ResponseError
			tassert.Errorf(t, errors.As(err, &httpErr) && httpErr.HTTPStatusCode() == test.wantStatus,
				"expected HTTP %d, got: %v", test.wantStatus, err)

			_, err = s3Client.HeadObject(t.Context(), &s3.HeadObjectInput{
				Bucket: aws.String(test.requestBck.Name), Key: aws.String(requestObj),
			})
			tassert.Fatalf(t, errors.As(err, &httpErr) && httpErr.HTTPStatusCode() == http.StatusNotFound,
				"rejected completion published destination object: %v", err)

			_, err = s3Client.ListParts(t.Context(), &s3.ListPartsInput{
				Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId,
			})
			tassert.CheckFatal(t, err)
			_, err = s3Client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
				Bucket: created.Bucket, Key: created.Key, UploadId: created.UploadId, MultipartUpload: completed,
			})
			tassert.CheckFatal(t, err)
			uploadOpen = false

			got, err := s3Client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: created.Bucket, Key: created.Key})
			tassert.CheckFatal(t, err)
			data, err := io.ReadAll(got.Body)
			got.Body.Close()
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, bytes.Equal(data, body), "rejected completion changed the original upload's data")
		})
	}
}

func TestS3JWTAuth(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})

	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-s3-jwt-" + trand.String(6), Provider: apc.AIS}
		objName  = "test-object.txt"
	)

	// Get authenticated BaseParams
	authBP := tools.BaseAPIParams()

	// Create test bucket
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// Get a valid JWT token from the authenticated BaseParams
	testJWT := authBP.Token
	tassert.Fatalf(t, testJWT != "", "Expected valid auth token from tools.BaseAPIParams()")
	tlog.Logfln("Using JWT token[%s...] (length: %d bytes) for S3 auth", testJWT[:min(16, len(testJWT))], len(testJWT))

	// Create AWS SDK client with JWT as SessionToken
	cfg, err := config.LoadDefaultConfig(
		context.Background(),
		config.WithCredentialsProvider(getS3Credentials(t)),
		config.WithRegion(env.AwsDefaultRegion()),
		config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
	)
	tassert.CheckFatal(t, err)

	cfg.HTTPClient = newS3Client(false /*pathStyle*/)
	cfg.BaseEndpoint = aws.String(proxyURL + "/s3")

	// NOTE: PutObject below carries a body; without GetBody net/http cannot replay it
	// when following the proxy's 307 - hence the middleware (compare with TestS3ETag)
	s3Client := s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		})
	})

	// Test 1: List buckets
	// This request will have:
	// - Authorization: AWS4-HMAC-SHA256 ... (SigV4 signature)
	// - X-Amz-Security-Token: <JWT>
	// AIStore should ignore SigV4 and authenticate using JWT!
	tlog.Logln("Testing ListBuckets with JWT via X-Amz-Security-Token...")
	listOutput, err := s3Client.ListBuckets(context.Background(), &s3.ListBucketsInput{})
	tassert.CheckFatal(t, err)
	tlog.Logfln("Successfully listed %d buckets using JWT auth", len(listOutput.Buckets))

	// Verify our test bucket is in the list
	found := false
	for _, b := range listOutput.Buckets {
		if *b.Name == bck.Name {
			found = true
			break
		}
	}
	tassert.Errorf(t, found, "Expected to find bucket %s in list", bck.Name)

	// Test 2: PUT object with JWT auth
	tlog.Logfln("Testing PutObject to %s with JWT auth...", bck.Cname(objName))
	testData := "test data for JWT S3 auth"
	_, err = s3Client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
		Body:   strings.NewReader(testData),
	})
	tassert.CheckFatal(t, err)
	tlog.Logln("Successfully PUT object using JWT auth")

	// Test 3: GET object with JWT auth
	tlog.Logfln("Testing GetObject from %s with JWT auth...", bck.Cname(objName))
	getOutput, err := s3Client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(bck.Name),
		Key:    aws.String(objName),
	})
	tassert.CheckFatal(t, err)
	defer getOutput.Body.Close()

	body, err := io.ReadAll(getOutput.Body)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, string(body) == testData, "Expected data %q, got %q", testData, string(body))
	tlog.Logln("Successfully GET object using JWT auth")

	// Test 4: NEGATIVE TEST - Verify request WITHOUT JWT fails (proves auth is enforced)
	tlog.Logln("Testing that unauthenticated request fails (negative test)...")
	unauthCfg, err := config.LoadDefaultConfig(
		context.Background(),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				"dummy-key",
				"dummy-secret",
				"", // No SessionToken = no JWT
			),
		),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)

	unauthCfg.HTTPClient = newS3Client(false)
	unauthCfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	unauthClient := s3.NewFromConfig(unauthCfg)

	_, err = unauthClient.ListBuckets(context.Background(), &s3.ListBucketsInput{})
	tassert.Fatalf(t, err != nil, "Expected unauthenticated request to fail, but it succeeded")
	tlog.Logfln("✓ Unauthenticated request failed as expected: %v", err)
}

// TestS3JWTAuthFailures validates that S3 requests properly fail when S3 JWT compat mode
// is enabled but invalid or missing credentials are provided
func TestS3JWTAuthFailures(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresAuth: true})
	// NOTE: no reverse proxy - every request below is expected to be rejected on auth

	var (
		proxyURL = tools.GetPrimaryURL()
		bck      = cmn.Bck{Name: "test-s3-jwt-fail-" + trand.String(6), Provider: apc.AIS}
	)

	// Create test bucket
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	// Test 1: Request with NO credentials at all
	tlog.Logln("Test 1: Request with NO credentials should fail...")
	noCfg, err := config.LoadDefaultConfig(
		context.Background(),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider("", "", ""),
		),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	noCfg.HTTPClient = newS3Client(false)
	noCfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	noCredsClient := s3.NewFromConfig(noCfg)

	_, err = noCredsClient.ListBuckets(context.Background(), &s3.ListBucketsInput{})
	tassert.Fatalf(t, err != nil, "Expected request with no credentials to fail, but it succeeded")
	tlog.Logfln("✓ Request with no credentials failed as expected: %v", err)

	// Test 2: Request with AWS SigV4 credentials but NO JWT (SessionToken empty)
	tlog.Logln("Test 2: Request with SigV4 credentials but NO JWT should fail...")
	sigv4Cfg, err := config.LoadDefaultConfig(
		context.Background(),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				"AKIAIOSFODNN7EXAMPLE",                     // Valid-looking AWS access key
				"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", // Valid-looking secret
				"", // No SessionToken = no JWT
			),
		),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	sigv4Cfg.HTTPClient = newS3Client(false)
	sigv4Cfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	sigv4Client := s3.NewFromConfig(sigv4Cfg)

	_, err = sigv4Client.ListBuckets(context.Background(), &s3.ListBucketsInput{})
	tassert.Fatalf(t, err != nil, "Expected SigV4-only request to fail, but it succeeded")
	tlog.Logfln("✓ SigV4-only request (no JWT) failed as expected: %v", err)

	// Test 3: Request with INVALID JWT format
	tlog.Logln("Test 3: Request with invalid JWT format should fail...")
	invalidJWTCfg, err := config.LoadDefaultConfig(
		context.Background(),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				"dummy-key",
				"dummy-secret",
				"not-a-valid-jwt-token", // Invalid JWT format
			),
		),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	invalidJWTCfg.HTTPClient = newS3Client(false)
	invalidJWTCfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	invalidJWTClient := s3.NewFromConfig(invalidJWTCfg)

	_, err = invalidJWTClient.ListBuckets(context.Background(), &s3.ListBucketsInput{})
	tassert.Fatalf(t, err != nil, "Expected request with invalid JWT to fail, but it succeeded")
	tlog.Logfln("✓ Invalid JWT format failed as expected: %v", err)

	// Test 4: Request with malformed JWT (looks like JWT but invalid signature)
	tlog.Logln("Test 4: Request with malformed JWT signature should fail...")
	malformedJWT := "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJoYWNrZXIiLCJhZG1pbiI6dHJ1ZSwiZXhwIjo5OTk5OTk5OTk5fQ.InvalidSignature"
	malformedCfg, err := config.LoadDefaultConfig(
		context.Background(),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				"dummy-key",
				"dummy-secret",
				malformedJWT,
			),
		),
		config.WithRegion(env.AwsDefaultRegion()),
	)
	tassert.CheckFatal(t, err)
	malformedCfg.HTTPClient = newS3Client(false)
	malformedCfg.BaseEndpoint = aws.String(proxyURL + "/s3")
	malformedClient := s3.NewFromConfig(malformedCfg)

	_, err = malformedClient.ListBuckets(context.Background(), &s3.ListBucketsInput{})
	tassert.Fatalf(t, err != nil, "Expected request with malformed JWT to fail, but it succeeded")
	tlog.Logfln("✓ Malformed JWT signature failed as expected: %v", err)
}

// Cross-proxy S3 pagination:
// make sure each page (size = 3) lands on a different proxy: the owner (local execution) or non-owner (forwardLSO path).
func TestS3ListObjectsCrossProxyPages(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{MinProxies: 2})

	m := ioContext{
		t:        t,
		bck:      cmn.Bck{Name: "test-s3-xproxy-" + trand.String(6), Provider: apc.AIS},
		num:      110,
		fileSize: 16,
		prefix:   "xp/",
		ordered:  true,
	}
	debug.Assert(m.num > 50) // (page sizing below)

	m.init(true /*cleanup*/)
	tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)
	m.puts()

	expected := make([]string, len(m.objNames))
	copy(expected, m.objNames)
	sort.Strings(expected)

	newClient := func(url string) *s3.Client {
		cfg, err := config.LoadDefaultConfig(
			t.Context(),
			config.WithCredentialsProvider(getS3Credentials(t)),
			config.WithRegion(env.AwsDefaultRegion()),
		)
		tassert.CheckFatal(t, err)
		cfg.HTTPClient = newS3Client(false /*pathStyle*/)
		cfg.BaseEndpoint = aws.String(url + "/s3")
		return s3.NewFromConfig(cfg)
	}

	// page 1 - wherever the client happens to land
	pageSize := int32(1 + rand.IntN(m.num/10))
	out, err := newClient(proxyURL).ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
		Bucket: aws.String(m.bck.Name), MaxKeys: aws.Int32(pageSize),
	})
	tassert.CheckFatal(t, err)
	token := aws.ToString(out.NextContinuationToken)
	uuid, _ := aiss3.DecodeToken(token)
	tassert.Fatalf(t, cos.IsValidUUID(uuid), "page 1: bad compound token %q", token)

	// the listing is owned by HRW(uuid) over the proxy map - the same selection every
	// proxy makes independently; alternate owner / non-owner from here on
	smap := tools.GetClusterMap(t, proxyURL)
	owner, err := smap.HrwProxyTask(uuid)
	tassert.CheckFatal(t, err)
	var other *meta.Snode
	for _, psi := range smap.Pmap {
		if psi.ID() != owner.ID() && !psi.InMaintOrDecomm() {
			other = psi
			break
		}
	}
	tassert.Fatalf(t, other != nil, "expecting a second active proxy")
	tlog.Logf("x-list[%s]: owner %s, non-owner %s\n", uuid, owner.StringEx(), other.StringEx())

	seen := make([]string, 0, m.num)
	for _, o := range out.Contents {
		seen = append(seen, *o.Key)
	}

	for page := 2; token != ""; page++ {
		// even pages => owner (local execution), odd pages => non-owner (forwardLSO)
		via := owner
		if page%2 == 1 {
			via = other
		}

		// new s3 client: next-page(random-page-size)
		pageSize = int32(1 + rand.IntN(m.num/10))
		out, err = newClient(via.URL(cmn.NetPublic)).ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
			Bucket: aws.String(m.bck.Name), MaxKeys: aws.Int32(pageSize),
			ContinuationToken: aws.String(token),
		})
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, aws.ToString(out.ContinuationToken) == token,
			"page %d via %s: must echo the incoming wire token", page, via.StringEx())

		next := aws.ToString(out.NextContinuationToken)
		if next != "" {
			nextUUID, _ := aiss3.DecodeToken(next)
			tassert.Fatalf(t, nextUUID == uuid,
				"page %d via %s: x-list UUID changed %q => %q", page, via.StringEx(), uuid, nextUUID)
		}
		for _, o := range out.Contents {
			tassert.Fatalf(t, !slices.Contains(seen, *o.Key),
				"page %d via %s: duplicate entry %q", page, via.StringEx(), *o.Key)
			tassert.Fatalf(t, len(seen) == 0 || seen[len(seen)-1] < *o.Key,
				"page %d via %s: out of order: %q after %q", page, via.StringEx(), *o.Key, seen[len(seen)-1])
			seen = append(seen, *o.Key)
		}
		token = next
		tassert.Fatalf(t, page < 2*m.num, "runaway pagination")
	}

	tassert.Fatalf(t, len(seen) == len(expected), "expected %d objects across pages, got %d", len(expected), len(seen))
	for i := range expected {
		tassert.Fatalf(t, seen[i] == expected[i], "position %d: expected %q, got %q", i, expected[i], seen[i])
	}
}

// S3 clients (Boto3, AWS CLI) expose user metadata in case-sensitive dictionaries:
// check x-amz-meta-* names on the wire - direct (redirect) and reverse-proxied
func TestS3MetadataHeaderCasing(t *testing.T) {
	config := tools.GetClusterConfig(t)
	if !strings.HasPrefix(proxyURL, "http://") || config.Auth.ClientAuthRequired || config.Auth.RequiresProxyMediation() {
		t.Skip("raw HTTP header check requires HTTP cluster without authentication")
	}
	var (
		bp = tools.BaseAPIParams(proxyURL)
		m  = ioContext{
			t:         t,
			bck:       cmn.Bck{Name: "s3-meta-" + trand.String(8), Provider: apc.AIS},
			num:       1,
			fileSize:  128,
			fixedSize: true,
		}
		metadata = cos.StrKVs{"X-Amz-Meta-Owner": "TeamA", "X-Amz-Meta-Suite": "META-02", "X-Amz-Meta-Project-Name": "Training"}
	)
	tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)
	m.init(false /*cleanup*/)
	m.puts()
	objName := m.objNames[0]
	tassert.CheckFatal(t, api.SetObjectCustomProps(bp, m.bck, objName, metadata, true /*setNew*/))

	check := func(t *testing.T) {
		for _, method := range []string{http.MethodHead, http.MethodGet} {
			hdrs := rawS3Headers(t, method, proxyURL+"/s3/"+m.bck.Name+"/"+objName)
			for k, v := range metadata {
				tassert.Errorf(t, hdrs[strings.ToLower(k)] == v, "%s: missing lowercase %q: %v", method, k, hdrs)
			}
			// all x-amz-meta-* (including ais checksum)
			for k := range hdrs {
				if l := len(aiss3.HeaderMetaPrefix); len(k) > l && strings.EqualFold(k[:l], aiss3.HeaderMetaPrefix) {
					tassert.Errorf(t, k == strings.ToLower(k), "%s: not lowercase: %q", method, k)
				}
			}
		}
	}
	t.Run("redirect", func(t *testing.T) {
		if config.Features.IsSet(feat.S3ReverseProxy) {
			t.Skip("cluster runs with", feat.S3ReverseProxy.String())
		}
		check(t)
	})
	t.Run("reverse-proxy", func(t *testing.T) {
		tools.EnableClusterFeatures(t, feat.S3ReverseProxy)
		check(t)
	})
}

// read raw response header names (net/http and SDKs canonicalize them); follow 307
func rawS3Headers(t *testing.T, method, endpoint string) map[string]string {
	t.Helper()
	for range 5 {
		status, hdrs := rawS3Req(t, method, endpoint)
		if strings.Contains(status, " 307 ") {
			u, err := url.Parse(endpoint)
			tassert.CheckFatal(t, err)
			redirect, err := u.Parse(hdrs["Location"])
			tassert.CheckFatal(t, err)
			endpoint = redirect.String()
			continue
		}
		tassert.Fatalf(t, strings.Contains(status, " 200 "), "unexpected response %q", status)
		return hdrs
	}
	t.Fatal("too many S3 redirects")
	return nil
}

func rawS3Req(t *testing.T, method, endpoint string) (string, map[string]string) {
	u, err := url.Parse(endpoint)
	tassert.CheckFatal(t, err)
	conn, err := net.DialTimeout("tcp", u.Host, 10*time.Second)
	tassert.CheckFatal(t, err)
	defer conn.Close()
	tassert.CheckFatal(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

	req, err := http.NewRequest(method, endpoint, http.NoBody)
	tassert.CheckFatal(t, err)
	req.Close = true
	tassert.CheckFatal(t, req.Write(conn))

	var (
		reader = textproto.NewReader(bufio.NewReader(conn))
		hdrs   = make(map[string]string)
	)
	status, err := reader.ReadLine()
	tassert.CheckFatal(t, err)
	for {
		line, err := reader.ReadLine()
		tassert.CheckFatal(t, err)
		if line == "" {
			return status, hdrs
		}
		k, v, ok := strings.Cut(line, ":")
		tassert.Fatalf(t, ok, "invalid HTTP header %q", line)
		hdrs[k] = strings.TrimSpace(v)
	}
}
