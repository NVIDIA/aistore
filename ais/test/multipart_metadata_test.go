// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/trand"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
)

func TestStartMptMetadata(t *testing.T) {
	var (
		bp  = tools.BaseAPIParams(tools.RandomProxyURL(t))
		bck = cmn.Bck{Name: "mpt-metadata-" + trand.String(8), Provider: apc.AIS}
	)
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)
	testStartMptMetadata(t, bp, bck)
}

func TestStartMptMetadataRemoteS3(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck, RequiredCloudProvider: apc.AWS})
	_, err := api.HeadBucket(baseParams, cliBck, false /*dontAddRemote*/)
	tassert.CheckFatal(t, err)
	testStartMptMetadata(t, baseParams, cliBck)
}

func TestStartMptMetadataRemoteGCP(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck, RequiredCloudProvider: apc.GCP})
	testStartMptMetadata(t, baseParams, cliBck)
}

func TestStartMptMetadataRemoteOCI(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck, RequiredCloudProvider: apc.OCI})
	testStartMptMetadata(t, baseParams, cliBck)
}

func TestStartMptMetadataRemoteAIS(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
	bck := cmn.Bck{Name: "mpt-metadata-" + trand.String(8), Provider: apc.AIS,
		Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID}}
	tools.CreateBucket(t, baseParams.URL, bck, nil, true /*cleanup*/)
	testStartMptMetadata(t, baseParams, bck)
}

func testStartMptMetadata(t *testing.T, bp api.BaseParams, bck cmn.Bck) {
	t.Helper()
	client := s3.New(s3.Options{
		HTTPClient: newS3Client(true), Region: "us-east-1", BaseEndpoint: aws.String(bp.URL),
		UsePathStyle: true, Credentials: getS3Credentials(t),
		APIOptions: []func(*middleware.Stack) error{func(stack *middleware.Stack) error {
			return stack.Finalize.Add(&addGetBodyMiddleware{}, middleware.After)
		}},
	})
	t.Run("Native", func(t *testing.T) { testMptMetadataCases(t, bp, bck, client, "Native") })
	t.Run("NativeMetadata", func(t *testing.T) { testMptMetadataCases(t, bp, bck, client, "NativeMetadata") })
	if !bck.IsRemoteAIS() { // S3 has no remote-AIS namespace
		t.Run("S3", func(t *testing.T) { testMptMetadataCases(t, bp, bck, client, "S3") })
	}
	if bck.IsAIS() {
		t.Run("NativePUT", func(t *testing.T) { testMptMetadataCases(t, bp, bck, client, "NativePUT") })
	}
}

func testMptMetadataCases(t *testing.T, bp api.BaseParams, bck cmn.Bck, client *s3.Client, mode string) {
	t.Helper()
	objName := "mpt-metadata-" + trand.String(8) + "-" + mode
	t.Cleanup(func() { tassert.CheckError(t, api.DeleteObject(bp, bck, objName)) })
	const customType = "application/x-multipart-test"
	run := func(t *testing.T, contentType string, withMetadata bool) {
		t.Helper()
		testMptMetadataObject(t, bp, bck, client, mode, objName, contentType, withMetadata)
	}
	t.Run("custom-type", func(t *testing.T) { run(t, customType, true) })
	t.Run("default-type", func(t *testing.T) {
		run(t, customType, true)
		run(t, cos.ContentBinary, true)
	})
	t.Run("s3-default-type", func(t *testing.T) {
		run(t, customType, true)
		run(t, cos.ContentBinaryS3, true)
	})
	if mode == "NativePUT" {
		return // native PUT merges prior metadata; omission below tests multipart replacement
	}
	t.Run("omitted-type", func(t *testing.T) {
		run(t, customType, true)
		run(t, "", true)
	})
	t.Run("omitted-metadata", func(t *testing.T) {
		run(t, customType, true)
		run(t, "", false)
	})
}

func testMptMetadataObject(t *testing.T, bp api.BaseParams, bck cmn.Bck, client *s3.Client,
	mode, objName, contentType string, withMetadata bool) {
	t.Helper()
	data := []byte("multipart metadata: " + contentType)
	custom := make(cos.StrKVs, 2)
	if mode != "Native" && withMetadata {
		custom["suite"] = "multipart"
	}
	if contentType != "" {
		custom[cos.HdrContentType] = contentType
	}
	switch mode {
	case "NativePUT":
		hdr := make(http.Header)
		cmn.ToHeader(&cmn.ObjAttrs{CustomMD: custom}, hdr, nil)
		_, err := api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: objName,
			Header: hdr, Reader: readers.NewBytes(data), Size: uint64(len(data))})
		tassert.CheckFatal(t, err)
	case "Native", "NativeMetadata":
		args := api.MptArgs{BaseParams: bp, Bck: bck, ObjName: objName, CustomMD: custom}
		uploadID, err := api.CreateMultipartUpload(&args)
		tassert.CheckFatal(t, err)
		completed := false
		t.Cleanup(func() {
			if !completed {
				args.Context = context.Background()
				tassert.CheckError(t, api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: args, UploadID: uploadID}))
			}
		})
		// part and completion metadata must not replace start-mpt metadata
		hdr := http.Header{cos.HdrContentType: []string{"application/x-part"}}
		cmn.ToHeader(&cmn.ObjAttrs{CustomMD: cos.StrKVs{"suite": "part"}}, hdr, nil)
		tassert.CheckFatal(t, api.UploadPart(&api.PutPartArgs{
			PutArgs: api.PutArgs{BaseParams: bp, Bck: bck, ObjName: objName,
				Header: hdr, Reader: readers.NewBytes(data), Size: uint64(len(data))},
			UploadID: uploadID, PartNumber: 1,
		}))
		args.CustomMD = cos.StrKVs{"suite": "complete", cos.HdrContentType: "application/x-complete"}
		tassert.CheckFatal(t, api.CompleteMultipartUpload(&api.CompleteMptArgs{
			MptArgs: args, UploadID: uploadID, PartNumbers: []int{1},
		}))
		completed = true
	case "S3":
		input := &s3.CreateMultipartUploadInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)}
		if withMetadata {
			input.Metadata = map[string]string{"suite": "multipart"}
		}
		if contentType != "" {
			input.ContentType = aws.String(contentType)
		}
		start, err := client.CreateMultipartUpload(t.Context(), input)
		tassert.CheckFatal(t, err)
		completed := false
		t.Cleanup(func() {
			if !completed {
				_, err := client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
					Bucket: input.Bucket, Key: input.Key, UploadId: start.UploadId})
				tassert.CheckError(t, err)
			}
		})
		part, err := client.UploadPart(t.Context(), &s3.UploadPartInput{
			Bucket: input.Bucket, Key: input.Key, UploadId: start.UploadId,
			PartNumber: aws.Int32(1), Body: bytes.NewReader(data), ContentLength: aws.Int64(int64(len(data))),
		})
		tassert.CheckFatal(t, err)
		_, err = client.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
			Bucket: input.Bucket, Key: input.Key, UploadId: start.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}},
		})
		tassert.CheckFatal(t, err)
		completed = true
	}
	want := contentType
	if cmn.IsDefaultContentType(want) {
		want = cos.ContentBinary
	}
	check := func(cold bool) {
		var got bytes.Buffer
		out, err := api.GetObject(bp, bck, objName, &api.GetArgs{Writer: &got})
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, out.RespHeader().Get(cos.HdrContentType) == want,
			"cold=%t Content-Type: got %q, want %q", cold, out.RespHeader().Get(cos.HdrContentType), want)
		tassert.Errorf(t, bytes.Equal(got.Bytes(), data), "multipart object contents differ (cold=%t)", cold)
		props, err := api.HeadObjectV2(bp, bck, objName, apc.GetPropsCustom, api.HeadArgs{})
		tassert.CheckFatal(t, err)
		storedType, stored := props.CustomMD[cos.HdrContentType]
		if cmn.IsDefaultContentType(contentType) {
			tassert.Errorf(t, !stored, "stored default Content-Type: %v", props.CustomMD)
		} else {
			tassert.Errorf(t, storedType == contentType, "stored Content-Type: got %q, want %q", storedType, contentType)
		}
		// arbitrary native keys are AIS metadata; cloud PUT does not promise to persist them
		if !cold || bck.IsRemoteAIS() || mode == "S3" {
			key := "suite"
			if mode == "S3" {
				key = http.CanonicalHeaderKey(cmn.AwsHeaderMetaPrefix + key)
			}
			if mode == "Native" || !withMetadata {
				_, stored := props.CustomMD[key]
				tassert.Errorf(t, !stored, "retained previous start-mpt metadata: %v", props.CustomMD)
			} else {
				tassert.Errorf(t, props.CustomMD[key] == "multipart", "start-mpt metadata missing: %v", props.CustomMD)
			}
		}
		if mode == "S3" {
			head, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(bck.Name), Key: aws.String(objName)})
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, aws.ToString(head.ContentType) == want, "S3 HEAD Content-Type: %v", head.ContentType)
			metadata := ""
			if withMetadata {
				metadata = "multipart"
			}
			tassert.Errorf(t, head.Metadata["suite"] == metadata, "S3 HEAD metadata: %v", head.Metadata)
		}
	}
	check(false)
	if bck.IsRemote() {
		tassert.CheckFatal(t, api.EvictObject(bp, bck, objName))
		check(true)
	}
}
