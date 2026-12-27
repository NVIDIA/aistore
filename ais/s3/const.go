// Package s3 provides Amazon S3 compatibility layer
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3

import (
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
)

const (
	// AWS URL params
	QparamVersioning        = "versioning"        // configure or retrieve bucket versioning settings
	QparamVersionID         = apc.QparamVersionID // object version (e.g., in `x-amz-copy-source`)
	QparamLifecycle         = "lifecycle"
	QparamCORS              = "cors"
	QparamPolicy            = "policy"
	QparamACL               = "acl"
	QparamMultiDelete       = "delete"             // delete multiple objects in a single request
	QparamMaxKeys           = "max-keys"           // maximum number of objects to return in listing
	QparamPrefix            = "prefix"             // filter objects by key prefix
	QparamContinuationToken = "continuation-token" // pagination token for continued listing
	QparamStartAfter        = "start-after"        // start listing after this object key
	QparamDelimiter         = "delimiter"          // delimiter for grouping object keys

	// native multipart APIs use
	// canonical S3 constants
	QparamMptUploads  = apc.QparamMptUploads  // start multipart upload or list active uploads
	QparamMptUploadID = apc.QparamMptUploadID // complete, abort, or list parts of specific multipart upload
	QparamMptPartNo   = apc.QparamMptPartNo   // part number for multipart upload

	QparamMptMaxUploads     = "max-uploads"
	QparamMptKeyMarker      = "key-marker"
	QparamMptUploadIDMarker = "upload-id-marker"

	// object subresources (not supported; see also QparamACL)
	QparamAnnotation = "annotation"
	QparamAttributes = "attributes"
	QparamEncryption = "encryption"
	QparamLegalHold  = "legal-hold"
	QparamPart       = "part" // GetPart, distinct from partNumber (GetObject)
	QparamRename     = "renameObject"
	QparamRetention  = "retention"
	QparamTagging    = "tagging"
	QparamTorrent    = "torrent"

	QparamAccessKeyID = "AWSAccessKeyId"
	QparamExpires     = "Expires"
	QparamSignature   = "Signature"
	QparamXID         = "x-id"

	HeaderPrefix = "X-Amz-"

	// https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html#UserMetadata
	HeaderMetaPrefix = cmn.AwsHeaderMetaPrefix

	HeaderCredentials   = "X-Amz-Credential"     //nolint:gosec // This is just a header name definition...
	HeaderSecurityToken = "X-Amz-Security-Token" // AWS temporary security token (used for JWT in compatibility mode)

	versioningEnabled  = "Enabled"
	versioningDisabled = "Suspended"

	DefaultPartSize = 128 * cos.MiB

	s3Namespace = "http://s3.amazonaws.com/doc/2006-03-01"

	AISRegion = "ais"
	AISServer = "AIStore"
)
