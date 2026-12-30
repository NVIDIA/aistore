// Package s3 provides Amazon S3 compatibility layer
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package s3

import (
	"encoding/xml"
	"fmt"
	"time"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/memsys"
)

type (
	// List buckets response — emits <ListAllMyBucketsResult> per AWS S3 ListBuckets spec
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html#API_ListBuckets_ResponseSyntax
	ListBucketResult struct {
		XMLName xml.Name  `xml:"ListAllMyBucketsResult"`
		Ns      string    `xml:"xmlns,attr"`
		Owner   BckOwner  `xml:"Owner"`
		Buckets []*Bucket `xml:"Buckets>Bucket"`

		names map[string]*Bucket // name => last added (see Add)
	}
	BckOwner struct {
		ID   string `xml:"ID"`
		Name string `xml:"DisplayName"`
	}
	Bucket struct {
		Name    string `xml:"Name"`
		Created string `xml:"CreationDate"`
		String  string `xml:"String"`
	}

	// Bucket versioning
	VersioningConfiguration struct {
		Status string `xml:"Status"`
	}

	// Multiple object delete request
	Delete struct {
		Object []*DeleteObjectInfo `xml:"Object"`
		Quiet  bool                `xml:"Quiet"`
	}
	DeleteObjectInfo struct {
		Key              string  `xml:"Key"`
		Version          string  `xml:"Version"`
		VersionID        *string `xml:"VersionId,omitempty"`
		ETag             *string `xml:"ETag,omitempty"`
		LastModifiedTime *string `xml:"LastModifiedTime,omitempty"`
		Size             *string `xml:"Size,omitempty"`
	}
)

func NewListBucketResult() (r *ListBucketResult) {
	r = &ListBucketResult{
		Ns:      s3Namespace,
		Owner:   BckOwner{Name: "ListAllMyBucketsResult"},
		Buckets: make([]*Bucket, 0, 8),
		names:   make(map[string]*Bucket, 8),
	}
	r.Owner.ID = "1" // to satisfy s3
	return
}

func (r *ListBucketResult) Add(name, provider string, created int64) {
	var warn string
	if prev, ok := r.names[name]; ok {
		// NOTE: when name is not unique
		warn = fmt.Sprintf(" (WARNING: {%s, %s} and {%s, Provider: %s} share the same name)",
			prev.Name, prev.String, name, provider)
	}
	b := &Bucket{
		Name:    name,
		Created: cos.FormatTime(time.Unix(0, created), cos.ISO8601),
		String:  "Provider: " + provider + warn,
	}
	r.Buckets = append(r.Buckets, b)
	r.names[name] = b
}

func (r *ListBucketResult) MustMarshal(sgl *memsys.SGL) {
	sgl.Write([]byte(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func NewVersioningConfiguration(enabled bool) *VersioningConfiguration {
	if enabled {
		return &VersioningConfiguration{Status: versioningEnabled}
	}
	return &VersioningConfiguration{Status: versioningDisabled}
}

func (r *VersioningConfiguration) MustMarshal(sgl *memsys.SGL) {
	sgl.Write([]byte(xml.Header))
	err := xml.NewEncoder(sgl).Encode(r)
	debug.AssertNoErr(err)
}

func (r *VersioningConfiguration) Enabled() bool {
	return r.Status == versioningEnabled
}
