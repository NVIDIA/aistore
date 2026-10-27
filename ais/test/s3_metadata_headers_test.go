// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/trand"
)

func TestS3MetadataHeaderCasing(t *testing.T) {
	proxyURL := tools.GetPrimaryURL()
	config := tools.GetClusterConfig(t)
	if !strings.HasPrefix(proxyURL, "http://") || config.Auth.ClientAuthRequired || config.Auth.RequiresProxyMediation() {
		t.Skip("raw HTTP header check requires an HTTP playground without authentication")
	}
	bp := tools.BaseAPIParams(proxyURL)
	bck := cmn.Bck{Name: "s3-header-case-" + trand.String(8), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	_, err := api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: "object", Reader: readers.NewBytes([]byte("metadata casing"))})
	tassert.CheckFatal(t, err)
	metadata := cos.StrKVs{"X-Amz-Meta-Owner": "TeamA", "X-Amz-Meta-Suite": "META-02", "X-Amz-Meta-Project-Name": "Training"}
	tassert.CheckFatal(t, api.SetObjectCustomProps(bp, bck, "object", metadata, true /*setNew*/))
	t.Cleanup(func() { tools.SetClusterConfig(t, cos.StrKVs{feat.PropName: config.Features.String()}) })
	for _, proxy := range []bool{false, true} {
		t.Run(fmt.Sprintf("proxy=%t", proxy), func(t *testing.T) {
			flags := config.Features &^ feat.S3ReverseProxy
			if proxy {
				flags = flags.Set(feat.S3ReverseProxy)
			}
			tools.SetClusterConfig(t, cos.StrKVs{feat.PropName: flags.String()})
			for _, method := range []string{http.MethodHead, http.MethodGet} {
				t.Run(method, func(t *testing.T) {
					headers := rawS3MetadataHeaders(t, method, proxyURL+"/s3/"+bck.Name+"/object")
					for key, value := range metadata {
						tassert.Errorf(t, headers[strings.ToLower(key)] == value, "missing lowercase header %q: %v", key, headers)
					}
					for key := range headers {
						if _, userMetadata := metadata[http.CanonicalHeaderKey(key)]; userMetadata {
							tassert.Errorf(t, key == strings.ToLower(key), "metadata header is not lowercase: %q", key)
						}
					}
				})
			}
		})
	}
}

// read wire headers before net/http or an SDK can normalize their names.
func rawS3MetadataHeaders(t *testing.T, method, endpoint string) map[string]string {
	t.Helper()
	for range 5 {
		u, err := url.Parse(endpoint)
		tassert.CheckFatal(t, err)
		conn, err := net.DialTimeout("tcp", u.Host, 10*time.Second)
		tassert.CheckFatal(t, err)
		t.Cleanup(func() { conn.Close() })
		tassert.CheckFatal(t, conn.SetDeadline(time.Now().Add(10*time.Second)))
		req, err := http.NewRequest(method, endpoint, http.NoBody)
		tassert.CheckFatal(t, err)
		req.Close = true
		tassert.CheckFatal(t, req.Write(conn))
		reader := textproto.NewReader(bufio.NewReader(conn))
		status, err := reader.ReadLine()
		tassert.CheckFatal(t, err)
		headers := make(map[string]string)
		for {
			line, err := reader.ReadLine()
			tassert.CheckFatal(t, err)
			if line == "" {
				break
			}
			key, value, ok := strings.Cut(line, ":")
			tassert.Fatalf(t, ok, "invalid HTTP header %q", line)
			headers[key] = strings.TrimSpace(value)
		}
		conn.Close()
		if strings.Contains(status, " 307 ") {
			redirect, err := u.Parse(headers["Location"])
			tassert.CheckFatal(t, err)
			endpoint = redirect.String()
			continue
		}
		tassert.Fatalf(t, strings.Contains(status, " 200 "), "unexpected response %q", status)
		return headers
	}
	t.Fatal("too many S3 redirects")
	return nil
}
