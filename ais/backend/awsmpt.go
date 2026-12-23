//go:build aws

// Package backend contains core/backend interface implementations for supported backend providers.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package backend

import (
	"bytes"
	"context"
	"io"
	"net/http"

	aiss3 "github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func (*s3bp) StartMpt(ctx context.Context, lom *core.LOM, oreq *http.Request) (id string, ecode int, err error) {
	ctx = mptContext(ctx)
	if lom.IsFeatureSet(feat.S3PresignedRequest) && oreq != nil {
		pts, ecode, err := newPresignedReq(oreq.WithContext(ctx), lom, nil)
		if err != nil {
			return "", ecode, err
		}
		resp, err := pts.Do(core.T.DataClient())
		if err != nil {
			return "", _awsPresignedStatus(resp), err
		}
		if resp != nil {
			result, err := aiss3.DecodeXML[aiss3.InitiateMptUploadResult](resp.Body)
			if err != nil {
				return "", http.StatusBadRequest, err
			}
			return result.UploadID, http.StatusOK, nil
		}
	}

	var metadata map[string]string
	if oreq != nil {
		metadata = cmn.BackendHelpers.Amazon.DecodeMetadata(oreq.Header)
	}

	cloudBck := lom.Bck().RemoteBck()
	svc, errN := getS3Svc(cloudBck, "[start_mpt]")
	if errN != nil {
		return "", http.StatusInternalServerError, errN
	}

	input := s3.CreateMultipartUploadInput{
		Bucket:   aws.String(cloudBck.Name),
		Key:      aws.String(lom.ObjName),
		Metadata: metadata,
	}
	if v, ok := lom.GetCustomKey(cos.HdrContentType); ok {
		input.ContentType = aws.String(v)
	}
	out, err := svc.CreateMultipartUpload(ctx, &input, awsCallOpts(ctx)...)
	if err == nil {
		id = *out.UploadId
	} else {
		ecode, err = awsErrorToAISError(err, cloudBck, lom.ObjName)
	}
	return id, ecode, err
}

func (*s3bp) PutMptPart(ctx context.Context, lom *core.LOM, r cos.ReadOpenCloser, oreq *http.Request, uploadID string, size int64, partNum int32) (string, int, error) {
	ctx = mptContext(ctx)
	h := cmn.BackendHelpers.Amazon

	// presigned
	if lom.IsFeatureSet(feat.S3PresignedRequest) && oreq != nil {
		pts, ecode, err := newPresignedReq(oreq.WithContext(ctx), lom, r)
		if err != nil {
			return "", ecode, err
		}
		resp, err := pts.Do(core.T.DataClient())
		if err != nil {
			return "", _awsPresignedStatus(resp), err
		}
		if resp != nil {
			etag, _ := h.EncodeETag(resp.Header.Get(cos.HdrETag))
			return etag, resp.StatusCode, nil
		}
	}

	// regular
	cloudBck := lom.Bck().RemoteBck()
	svc, errN := getS3Svc(cloudBck, "[put_mpt_part]")
	if errN != nil {
		return "", http.StatusInternalServerError, errN
	}

	input := s3.UploadPartInput{
		Bucket:        aws.String(cloudBck.Name),
		Key:           aws.String(lom.ObjName),
		Body:          r,
		UploadId:      aws.String(uploadID),
		PartNumber:    &partNum,
		ContentLength: &size,
	}

	// disable retries if the reader is not seekable (to avoid "failed to rewind transport stream for retry")
	var (
		_, seekable = r.(io.ReadSeeker)
		out         *s3.UploadPartOutput
		err         error
	)
	if seekable {
		out, err = svc.UploadPart(ctx, &input, awsCallOpts(ctx)...)
	} else {
		out, err = svc.UploadPart(ctx, &input, s3NoRetryOpts...)
	}

	if err != nil {
		ecode, errV := awsErrorToAISError(err, cloudBck, lom.ObjName)
		return "", ecode, errV
	}
	etag, _ := h.EncodeETag(out.ETag)
	return etag, 0, nil
}

func (*s3bp) CompleteMpt(ctx context.Context, lom *core.LOM, oreq *http.Request, uploadID string, obody []byte, parts apc.MptCompletedParts) (version, etag string, _ int, _ error) {
	ctx = mptContext(ctx)
	h := cmn.BackendHelpers.Amazon

	// presigned
	if lom.IsFeatureSet(feat.S3PresignedRequest) && oreq != nil {
		pts, ecode, err := newPresignedReq(oreq.WithContext(ctx), lom, io.NopCloser(bytes.NewReader(obody)))
		if err != nil {
			return "", "", ecode, err
		}
		resp, err := pts.Do(core.T.DataClient())
		if err != nil {
			return "", "", _awsPresignedStatus(resp), err
		}
		if resp != nil {
			result, err := aiss3.DecodeXML[aiss3.CompleteMptUploadResult](resp.Body)
			if err != nil {
				return "", "", http.StatusBadRequest, err
			}
			version, _ = h.EncodeVersion(resp.Header.Get(cos.S3VersionHeader))
			etag, _ = h.EncodeETag(result.ETag)
			return version, etag, 0, nil
		}
	}

	// regular
	cloudBck := lom.Bck().RemoteBck()
	svc, errN := getS3Svc(cloudBck, "[complete_mpt]")
	if errN != nil {
		return "", "", http.StatusInternalServerError, errN
	}
	match, none, ecode, err := awsWriteConditions(oreq)
	if err != nil {
		return "", "", ecode, err
	}

	var (
		s3parts types.CompletedMultipartUpload
		input   = s3.CompleteMultipartUploadInput{
			Bucket:      aws.String(cloudBck.Name),
			Key:         aws.String(lom.ObjName),
			UploadId:    aws.String(uploadID),
			IfMatch:     match,
			IfNoneMatch: none,
		}
	)

	// Convert apc.MptCompletedParts to AWS types.CompletedPart
	s3parts.Parts = make([]types.CompletedPart, len(parts))
	nums := make([]int32, len(parts))
	for i := range parts {
		nums[i] = int32(parts[i].PartNumber)
		s3parts.Parts[i] = types.CompletedPart{
			PartNumber: &nums[i],
			ETag:       &parts[i].ETag,
		}
	}
	input.MultipartUpload = &s3parts

	out, err := svc.CompleteMultipartUpload(ctx, &input, awsCallOpts(ctx)...)
	if err != nil {
		ecode, errV := awsWriteError(err, cloudBck, lom.ObjName, input.IfMatch != nil || input.IfNoneMatch != nil)
		return "", "", ecode, errV
	}

	version, _ = h.EncodeVersion(out.VersionId)
	etag, _ = h.EncodeETag(out.ETag)
	return version, etag, 0, nil
}

func (*s3bp) AbortMpt(ctx context.Context, lom *core.LOM, oreq *http.Request, uploadID string) (ecode int, err error) {
	ctx = mptContext(ctx)
	if lom.IsFeatureSet(feat.S3PresignedRequest) && oreq != nil {
		pts, ecode, err := newPresignedReq(oreq.WithContext(ctx), lom, oreq.Body)
		if err != nil {
			return ecode, err
		}
		resp, err := pts.Do(core.T.DataClient())
		if err != nil {
			return _awsPresignedStatus(resp), err
		}
		if resp != nil {
			return resp.StatusCode, nil
		}
	}

	cloudBck := lom.Bck().RemoteBck()
	svc, errN := getS3Svc(cloudBck, "[abort_mpt]")
	if errN != nil {
		return http.StatusInternalServerError, errN
	}
	input := s3.AbortMultipartUploadInput{
		Bucket:   aws.String(cloudBck.Name),
		Key:      aws.String(lom.ObjName),
		UploadId: aws.String(uploadID),
	}
	if _, err = svc.AbortMultipartUpload(ctx, &input, awsCallOpts(ctx)...); err != nil {
		ecode, err = awsErrorToAISError(err, cloudBck, lom.ObjName)
	}
	return ecode, err
}

func getS3Svc(bck *cmn.Bck, tag string) (*s3.Client, error) {
	sc := sessConf{bck: bck}
	svc, err := sc.s3client(tag)
	if err != nil {
		if cmn.Rom.V(5, cos.ModBackend) {
			nlog.Warningln(tag, err)
		}
		return nil, err
	}
	return svc, nil
}
