//go:build oci

// Package backend contains core/backend interface implementations for supported backend providers.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package backend

import (
	"context"
	"fmt"
	"net/http"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"

	ocios "github.com/oracle/oci-go-sdk/v65/objectstorage"
)

// StartMptOCI initiates multipart upload for OCI backend via S3 API compatibility.
//
// Background
// ==========
// AIStore provides a unified backend abstraction where all operations route through
// t.Backend(bck) to get the appropriate backend implementation (AWS, OCI, GCP, etc.).
// Regular S3 operations (PUT/GET/LIST) work with any backend through this
// abstraction, but multipart uploads are currently not universal (yet).
//
// This source enables S3 clients (boto3, s3cmd, aws cli, etc.) to perform multipart uploads
// against OCI backend without code changes, providing a migration path from
// AWS S3 to OCI and multi-cloud compatibility.
//
// S3 Client App → S3 API calls → AIStore /v1/s3 endpoint → OCI backend
//
// Stateful backend instance
// =========================
//
// Unlike AWS S3 MPU which can create sessions on-demand, OCI requires
// a pre-configured backend instance containing stateful components:
// - namespace (OCI-specific namespace identifier)
// - configurationProvider (authentication setup)
// - clients (region-keyed cache shared across oc:// buckets;
//        expensive to create (DNS, auth handshake)))
// - compartmentOCID and various MPU settings
//
// The backend parameter is guaranteed to be *ocibp by the call path
// routing logic (see ais/tgts3mpt)

func (bp *ocibp) StartMpt(ctx context.Context, lom *core.LOM, oreq *http.Request) (string, int, error) {
	ctx = mptContext(ctx)
	var (
		client                       *ocios.ObjectStorageClient
		cloudBck                     = lom.Bck().RemoteBck()
		createMultipartUploadRequest = ocios.CreateMultipartUploadRequest{
			RequestMetadata: ociReqMeta(ctx),
			NamespaceName:   &bp.namespace,
			BucketName:      &cloudBck.Name,
			CreateMultipartUploadDetails: ocios.CreateMultipartUploadDetails{
				Object: &lom.ObjName,
			},
		}
		createMultipartUploadResponse ocios.CreateMultipartUploadResponse
		err                           error
		uploadID                      string
		ecode                         int
	)
	// the initiating LOM carries the object type; native control requests carry JSON
	if v, ok := lom.GetCustomKey(cos.HdrContentType); ok {
		createMultipartUploadRequest.CreateMultipartUploadDetails.ContentType = &v
	}
	md := ociDecodeUserMetadata(ociPutHeaders(lom, oreq))
	createMultipartUploadRequest.CreateMultipartUploadDetails.Metadata = ociMptMetadata(md)
	client, _, err = bp.ociClient(cloudBck)
	if err != nil {
		ecode, err = ociClientToAISError("CreateMultipartUpload", cloudBck.Name, lom.ObjName, err)
		return "", ecode, err
	}

	createMultipartUploadResponse, err = client.CreateMultipartUpload(ctx, createMultipartUploadRequest)

	if err == nil {
		uploadID = *createMultipartUploadResponse.MultipartUpload.UploadId
	} else {
		ecode, err = ociErrorToAISError("CreateMultipartUpload()", cloudBck.Name, lom.ObjName, "", err, createMultipartUploadResponse.RawResponse)
	}

	return uploadID, ecode, err
}

func (bp *ocibp) PutMptPart(ctx context.Context, lom *core.LOM, r cos.ReadOpenCloser, _ *http.Request, uploadID string, size int64, partNum int32) (string, int, error) {
	ctx = mptContext(ctx)
	var (
		client            *ocios.ObjectStorageClient
		cloudBck          = lom.Bck().RemoteBck()
		partNumInt        = int(partNum)
		uploadPartRequest = ocios.UploadPartRequest{
			RequestMetadata: ociReqMeta(ctx),
			NamespaceName:   &bp.namespace,
			BucketName:      &cloudBck.Name,
			ObjectName:      &lom.ObjName,
			UploadId:        &uploadID,
			UploadPartNum:   &partNumInt,
			ContentLength:   &size,
			UploadPartBody:  r,
		}
		uploadPartResponse ocios.UploadPartResponse
		err                error
		etag               string
		ecode              int
	)
	client, _, err = bp.ociClient(cloudBck)
	if err != nil {
		ecode, err = ociClientToAISError("UploadPart", cloudBck.Name, lom.ObjName, err)
		return "", ecode, err
	}

	uploadPartResponse, err = client.UploadPart(ctx, uploadPartRequest)

	if err == nil {
		etag = *uploadPartResponse.ETag
	} else {
		ecode, err = ociErrorToAISError(fmt.Sprintf("UploadPart(%s:%v)", uploadID, partNumInt), cloudBck.Name, lom.ObjName, "", err, uploadPartResponse.RawResponse)
	}

	return etag, ecode, err
}

func (bp *ocibp) CompleteMpt(ctx context.Context, lom *core.LOM, oreq *http.Request, uploadID string, _ []byte, parts apc.MptCompletedParts) (string, string, int, error) {
	ctx = mptContext(ctx)
	var (
		client                       *ocios.ObjectStorageClient
		cloudBck                     = lom.Bck().RemoteBck()
		commitMultipartUploadRequest = ocios.CommitMultipartUploadRequest{
			RequestMetadata: ociReqMeta(ctx),
			NamespaceName:   &bp.namespace,
			BucketName:      &cloudBck.Name,
			ObjectName:      &lom.ObjName,
			UploadId:        &uploadID,
			CommitMultipartUploadDetails: ocios.CommitMultipartUploadDetails{
				PartsToCommit: make([]ocios.CommitMultipartUploadPartDetails, 0, len(parts)),
			},
		}
		commitMultipartUploadResponse ocios.CommitMultipartUploadResponse
		err                           error
		etag                          string
		ecode                         int
	)
	ifMatch, ifNoneMatch, err := ociWriteConditions(oreq)
	if err != nil {
		return "", "", http.StatusBadRequest, err
	}
	commitMultipartUploadRequest.IfMatch = ifMatch
	commitMultipartUploadRequest.IfNoneMatch = ifNoneMatch
	client, _, err = bp.ociClient(cloudBck)
	if err != nil {
		ecode, err = ociClientToAISError("CommitMultipartUpload", cloudBck.Name, lom.ObjName, err)
		return "", "", ecode, err
	}

	// Convert apc.MptCompletedParts to OCI types
	etags := make([]string, len(parts))
	for i := range parts {
		// OCI expects the provider ETag without S3 response quotes.
		etags[i] = cmn.UnquoteCEV(parts[i].ETag)
		commitMultipartUploadRequest.CommitMultipartUploadDetails.PartsToCommit = append(
			commitMultipartUploadRequest.CommitMultipartUploadDetails.PartsToCommit,
			ocios.CommitMultipartUploadPartDetails{
				PartNum: &parts[i].PartNumber,
				Etag:    &etags[i],
			})
	}

	commitMultipartUploadResponse, err = client.CommitMultipartUpload(ctx, commitMultipartUploadRequest)

	if err == nil {
		etag = *commitMultipartUploadResponse.ETag
	} else {
		ecode, err = ociWriteError(fmt.Sprintf("CommitMultipartUpload(%s)", uploadID), cloudBck.Name, lom.ObjName, err, commitMultipartUploadResponse.RawResponse, ifMatch, ifNoneMatch)
	}

	return "", etag, ecode, err
}

func (bp *ocibp) AbortMpt(ctx context.Context, lom *core.LOM, _ *http.Request, uploadID string) (int, error) {
	ctx = mptContext(ctx)
	var (
		client                      *ocios.ObjectStorageClient
		cloudBck                    = lom.Bck().RemoteBck()
		abortMultipartUploadRequest = ocios.AbortMultipartUploadRequest{
			RequestMetadata: ociReqMeta(ctx),
			NamespaceName:   &bp.namespace,
			BucketName:      &cloudBck.Name,
			ObjectName:      &lom.ObjName,
			UploadId:        &uploadID,
		}
		abortMultipartUploadResponse ocios.AbortMultipartUploadResponse
		err                          error
		ecode                        int
	)
	client, _, err = bp.ociClient(cloudBck)
	if err != nil {
		return ociClientToAISError("AbortMultipartUpload", cloudBck.Name, lom.ObjName, err)
	}

	abortMultipartUploadResponse, err = client.AbortMultipartUpload(ctx, abortMultipartUploadRequest)

	if err != nil {
		ecode, err = ociErrorToAISError(fmt.Sprintf("AbortMultipartUpload(%s)", uploadID), cloudBck.Name, lom.ObjName, "", err, abortMultipartUploadResponse.RawResponse)
	}

	return ecode, err
}
