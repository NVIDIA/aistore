// Package integration_test provides integration tests for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"bytes"
	"net/http"
	"sync"
	"testing"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
)

// computeCRC32C computes CRC32C checksum of data
func computeCRC32C(data []byte) *cos.Cksum {
	h := cos.NewCksumHash(cos.ChecksumCRC32C)
	h.H.Write(data)
	h.Finalize()
	return &h.Cksum
}

// computeXXHash computes XXHash checksum of data
func computeXXHash(data []byte) *cos.Cksum {
	h := cos.NewCksumHash(cos.ChecksumOneXxh)
	h.H.Write(data)
	h.Finalize()
	return &h.Cksum
}

// generatePartData generates deterministic part data
func generatePartData(partNum, size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((partNum*17 + i) % 256)
	}
	return data
}

// TestMultipartChecksumSequential tests that sequential uploads use streaming checksum
// (bucket-configured type) when parts arrive in order.
func TestMultipartChecksumSequential(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		objName = "test-mpu-cksum-sequential"

		partSize = 64 * cos.KiB
		numParts = 3
	)

	// Generate parts
	parts := make([][]byte, numParts)
	var expectedContent []byte
	for i := range parts {
		parts[i] = generatePartData(i+1, partSize)
		expectedContent = append(expectedContent, parts[i]...)
	}

	// Create bucket with XXHash checksum type
	bprops := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh)},
	}
	tools.CreateBucket(t, proxyURL, bck, bprops, true /*cleanup*/)

	tlog.Logfln("sequential multipart upload with checksum validation: %s/%s", bck.Name, objName)

	// Create multipart upload
	uploadID, err := api.CreateMultipartUpload(&api.MptArgs{
		BaseParams: baseParams,
		Bck:        bck,
		ObjName:    objName},
	)
	tassert.CheckFatal(t, err)

	// Upload parts SEQUENTIALLY (wait for each to complete)
	for i, data := range parts {
		partNum := i + 1
		putPartArgs := &api.PutPartArgs{
			PutArgs: api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    objName,
				Reader:     readers.NewBytes(data),
				Size:       uint64(len(data)),
			},
			UploadID:   uploadID,
			PartNumber: partNum,
		}
		err = api.UploadPart(putPartArgs)
		tassert.CheckFatal(t, err)
		tlog.Logfln("  uploaded part %d sequentially", partNum)
	}

	// Complete multipart upload
	partNumbers := make([]int, numParts)
	for i := range partNumbers {
		partNumbers[i] = i + 1
	}
	err = api.CompleteMultipartUpload(&api.CompleteMptArgs{
		MptArgs: api.MptArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
		},
		UploadID:    uploadID,
		PartNumbers: partNumbers,
	})
	tassert.CheckFatal(t, err)

	// Verify object attributes
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	objProps, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsChecksum, hargs)
	tassert.CheckFatal(t, err)

	actualCksum := objProps.ObjAttrs.Checksum()
	tlog.Logfln("  checksum type: %s, value: %s", actualCksum.Ty(), actualCksum.Val())

	// For sequential upload, we MUST get the bucket-configured checksum type (XXHash)
	// because parts arrived in order and streaming checksum should be used
	tassert.Fatalf(t, actualCksum.Ty() == cos.ChecksumOneXxh,
		"sequential upload should use streaming checksum (expected %s, got %s)", cos.ChecksumOneXxh, actualCksum.Ty())

	// Validate checksum value
	expectedCksum := computeXXHash(expectedContent)
	tassert.Fatalf(t, actualCksum.Val() == expectedCksum.Val(),
		"checksum value mismatch: expected %s, got %s", expectedCksum.Val(), actualCksum.Val())

	// Verify content via download with checksum validation
	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Writer: writer}
	_, err = api.GetObjectWithValidation(baseParams, bck, objName, &getArgs)
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t, bytes.Equal(writer.Bytes(), expectedContent),
		"content mismatch after download")

	tlog.Logfln("sequential multipart upload checksum validation passed")
}

// TestMultipartChecksumParallel tests that parallel uploads fall back to CRC32C
// when parts arrive out of order.
func TestMultipartChecksumParallel(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		objName = "test-mpu-cksum-parallel"

		partSize = 64 * cos.KiB
		numParts = 20 // High parallelism to ensure out-of-order arrival
	)

	// Generate parts
	parts := make([][]byte, numParts)
	var expectedContent []byte
	for i := range parts {
		parts[i] = generatePartData(i+1, partSize)
		expectedContent = append(expectedContent, parts[i]...)
	}

	// Create bucket with XXHash checksum type
	bprops := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh)},
	}
	tools.CreateBucket(t, proxyURL, bck, bprops, true /*cleanup*/)

	tlog.Logfln("parallel multipart upload with checksum validation: %s/%s (%d parts)", bck.Name, objName, numParts)

	// Create multipart upload
	uploadID, err := api.CreateMultipartUpload(&api.MptArgs{
		BaseParams: baseParams,
		Bck:        bck,
		ObjName:    objName,
	})
	tassert.CheckFatal(t, err)

	// Upload ALL parts simultaneously to guarantee out-of-order arrival
	var wg sync.WaitGroup
	errCh := make(chan error, numParts)
	startCh := make(chan struct{}) // Barrier to start all goroutines at once

	for partNum := 1; partNum <= numParts; partNum++ {
		wg.Add(1)
		go func(pNum int, data []byte) {
			defer wg.Done()
			<-startCh // Wait for barrier

			putPartArgs := &api.PutPartArgs{
				PutArgs: api.PutArgs{
					BaseParams: baseParams,
					Bck:        bck,
					ObjName:    objName,
					Reader:     readers.NewBytes(data),
					Size:       uint64(len(data)),
				},
				UploadID:   uploadID,
				PartNumber: pNum,
			}
			if err := api.UploadPart(putPartArgs); err != nil {
				errCh <- err
			}
		}(partNum, parts[partNum-1])
	}

	close(startCh) // Release all goroutines simultaneously
	wg.Wait()
	close(errCh)

	for err := range errCh {
		tassert.CheckFatal(t, err)
	}

	// Complete multipart upload
	partNumbers := make([]int, numParts)
	for i := range partNumbers {
		partNumbers[i] = i + 1
	}
	err = api.CompleteMultipartUpload(&api.CompleteMptArgs{
		MptArgs: api.MptArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
		},
		UploadID:    uploadID,
		PartNumbers: partNumbers,
	})
	tassert.CheckFatal(t, err)

	// Verify object attributes
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	objProps, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsChecksum, hargs)
	tassert.CheckFatal(t, err)

	actualCksum := objProps.ObjAttrs.Checksum()
	tlog.Logfln("  checksum type: %s, value: %s", actualCksum.Ty(), actualCksum.Val())

	// Parallel uploads MUST fall back to CRC32C - this is the whole point of this test
	tassert.Fatalf(t, actualCksum.Ty() == cos.ChecksumCRC32C,
		"parallel upload must fall back to CRC32C, got %s (streaming checksum should have been abandoned)", actualCksum.Ty())

	// Validate CRC32C checksum value
	expectedCksum := computeCRC32C(expectedContent)
	tassert.Fatalf(t, actualCksum.Val() == expectedCksum.Val(),
		"CRC32C checksum value mismatch: expected %s, got %s", expectedCksum.Val(), actualCksum.Val())

	// Verify content
	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Writer: writer}
	_, err = api.GetObjectWithValidation(baseParams, bck, objName, &getArgs)
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t, bytes.Equal(writer.Bytes(), expectedContent),
		"content mismatch after download")

	tlog.Logfln("parallel multipart upload correctly fell back to CRC32C checksum")
}

// TestMultipartChecksumSinglePart tests checksum for single-part multipart upload.
func TestMultipartChecksumSinglePart(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		objName = "test-mpu-cksum-single"

		partData = generatePartData(1, 128*cos.KiB)
	)

	// Create bucket with CRC32C checksum type
	bprops := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumCRC32C)},
	}
	tools.CreateBucket(t, proxyURL, bck, bprops, true /*cleanup*/)

	tlog.Logfln("single-part multipart upload: %s/%s", bck.Name, objName)

	// Create and complete single-part upload
	uploadID, err := api.CreateMultipartUpload(&api.MptArgs{
		BaseParams: baseParams,
		Bck:        bck,
		ObjName:    objName,
	})
	tassert.CheckFatal(t, err)

	putPartArgs := &api.PutPartArgs{
		PutArgs: api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
			Reader:     readers.NewBytes(partData),
			Size:       uint64(len(partData)),
		},
		UploadID:   uploadID,
		PartNumber: 1,
	}
	err = api.UploadPart(putPartArgs)
	tassert.CheckFatal(t, err)

	err = api.CompleteMultipartUpload(&api.CompleteMptArgs{
		MptArgs: api.MptArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
		},
		UploadID:    uploadID,
		PartNumbers: []int{1},
	})
	tassert.CheckFatal(t, err)

	// Verify checksum
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	objProps, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsChecksum, hargs)
	tassert.CheckFatal(t, err)

	actualCksum := objProps.ObjAttrs.Checksum()
	tlog.Logfln("  checksum type: %s, value: %s", actualCksum.Ty(), actualCksum.Val())

	// Single part upload should use streaming checksum (bucket-configured type: CRC32C)
	tassert.Fatalf(t, actualCksum.Ty() == cos.ChecksumCRC32C,
		"single-part upload should use streaming checksum (expected %s, got %s)", cos.ChecksumCRC32C, actualCksum.Ty())

	// Validate CRC32C value
	expectedCksum := computeCRC32C(partData)
	tassert.Fatalf(t, actualCksum.Val() == expectedCksum.Val(),
		"checksum value mismatch: expected %s, got %s", expectedCksum.Val(), actualCksum.Val())

	// Validate via download
	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Writer: writer}
	_, err = api.GetObjectWithValidation(baseParams, bck, objName, &getArgs)
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t, bytes.Equal(writer.Bytes(), partData),
		"content mismatch")

	tlog.Logfln("single-part checksum validation passed (type: %s)", actualCksum.Ty())
}

// TestMultipartChecksumLargeParts tests checksum with larger parts.
func TestMultipartChecksumLargeParts(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		objName = "test-mpu-cksum-large"

		// Use larger parts (5MB each)
		partSize = 5 * cos.MiB
		numParts = 3
	)

	// Create bucket with CRC32C checksum type
	bprops := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumCRC32C)},
	}
	tools.CreateBucket(t, proxyURL, bck, bprops, true /*cleanup*/)

	tlog.Logfln("large parts multipart upload: %s/%s (%d parts x %s)",
		bck.Name, objName, numParts, cos.ToSizeIEC(int64(partSize), 0))

	// Generate parts
	parts := make([][]byte, numParts)
	var expectedContent []byte
	for i := range parts {
		parts[i] = generatePartData(i+1, partSize)
		expectedContent = append(expectedContent, parts[i]...)
	}

	// Create multipart upload
	uploadID, err := api.CreateMultipartUpload(&api.MptArgs{
		BaseParams: baseParams,
		Bck:        bck,
		ObjName:    objName,
	})
	tassert.CheckFatal(t, err)

	// Upload parts sequentially
	for i, data := range parts {
		partNum := i + 1
		putPartArgs := &api.PutPartArgs{
			PutArgs: api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    objName,
				Reader:     readers.NewBytes(data),
				Size:       uint64(len(data)),
			},
			UploadID:   uploadID,
			PartNumber: partNum,
		}
		err = api.UploadPart(putPartArgs)
		tassert.CheckFatal(t, err)
	}

	// Complete
	partNumbers := make([]int, numParts)
	for i := range partNumbers {
		partNumbers[i] = i + 1
	}
	err = api.CompleteMultipartUpload(&api.CompleteMptArgs{
		MptArgs: api.MptArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
		},
		UploadID:    uploadID,
		PartNumbers: partNumbers,
	})
	tassert.CheckFatal(t, err)

	// Verify checksum
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	objProps, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsChecksum, hargs)
	tassert.CheckFatal(t, err)

	actualCksum := objProps.ObjAttrs.Checksum()
	tlog.Logfln("  checksum type: %s, value: %s", actualCksum.Ty(), actualCksum.Val())

	// Sequential upload should use streaming checksum (bucket-configured type: CRC32C)
	tassert.Fatalf(t, actualCksum.Ty() == cos.ChecksumCRC32C,
		"large parts upload should use streaming checksum (expected %s, got %s)", cos.ChecksumCRC32C, actualCksum.Ty())

	// Validate CRC32C value
	expectedCksum := computeCRC32C(expectedContent)
	tassert.Fatalf(t, actualCksum.Val() == expectedCksum.Val(),
		"CRC32C mismatch: expected %s, got %s", expectedCksum.Val(), actualCksum.Val())

	// Verify content via download
	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Writer: writer}
	_, err = api.GetObjectWithValidation(baseParams, bck, objName, &getArgs)
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t, bytes.Equal(writer.Bytes(), expectedContent),
		"content mismatch after download")

	tlog.Logfln("large parts checksum validation passed")
}

// TestMultipartChecksumManyParts tests checksum with many small parts.
func TestMultipartChecksumManyParts(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		objName = "test-mpu-cksum-many"

		partSize = 32 * cos.KiB
		numParts = 20
	)

	// Create bucket
	bprops := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh)},
	}
	tools.CreateBucket(t, proxyURL, bck, bprops, true /*cleanup*/)

	tlog.Logfln("many parts multipart upload: %s/%s (%d parts)", bck.Name, objName, numParts)

	// Generate parts
	parts := make([][]byte, numParts)
	var expectedContent []byte
	for i := range parts {
		parts[i] = generatePartData(i+1, partSize)
		expectedContent = append(expectedContent, parts[i]...)
	}

	// Create multipart upload
	uploadID, err := api.CreateMultipartUpload(&api.MptArgs{
		BaseParams: baseParams,
		Bck:        bck,
		ObjName:    objName,
	})
	tassert.CheckFatal(t, err)

	// Upload parts sequentially
	for i, data := range parts {
		partNum := i + 1
		putPartArgs := &api.PutPartArgs{
			PutArgs: api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    objName,
				Reader:     readers.NewBytes(data),
				Size:       uint64(len(data)),
			},
			UploadID:   uploadID,
			PartNumber: partNum,
		}
		err = api.UploadPart(putPartArgs)
		tassert.CheckFatal(t, err)
	}

	// Complete
	partNumbers := make([]int, numParts)
	for i := range partNumbers {
		partNumbers[i] = i + 1
	}
	err = api.CompleteMultipartUpload(&api.CompleteMptArgs{
		MptArgs: api.MptArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
		},
		UploadID:    uploadID,
		PartNumbers: partNumbers,
	})
	tassert.CheckFatal(t, err)

	// Verify checksum
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	objProps, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsChecksum, hargs)
	tassert.CheckFatal(t, err)

	actualCksum := objProps.ObjAttrs.Checksum()
	tlog.Logfln("  checksum type: %s, value: %s", actualCksum.Ty(), actualCksum.Val())

	// Sequential upload should use streaming checksum (bucket-configured type: XXHash)
	tassert.Fatalf(t, actualCksum.Ty() == cos.ChecksumOneXxh,
		"many parts upload should use streaming checksum (expected %s, got %s)", cos.ChecksumOneXxh, actualCksum.Ty())

	// Validate XXHash value
	expectedCksum := computeXXHash(expectedContent)
	tassert.Fatalf(t, actualCksum.Val() == expectedCksum.Val(),
		"checksum mismatch: expected %s, got %s", expectedCksum.Val(), actualCksum.Val())

	// Verify via download
	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Writer: writer}
	_, err = api.GetObjectWithValidation(baseParams, bck, objName, &getArgs)
	tassert.CheckFatal(t, err)

	tassert.Fatalf(t, bytes.Equal(writer.Bytes(), expectedContent),
		"content mismatch")

	tlog.Logfln("many parts checksum validation passed (type: %s)", actualCksum.Ty())
}

func TestUploadPartChecksum(t *testing.T) {
	bp := tools.BaseAPIParams(tools.RandomProxyURL(t))
	bck := cmn.Bck{Name: "part-cksum-" + trand.String(8), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumCesXxh)},
	}, true)
	first, second := generatePartData(1, 64*cos.KiB), generatePartData(2, 64*cos.KiB)
	for _, tc := range []struct {
		name, ty          string
		part              int
		retry, contentSHA bool
	}{
		{"replace", cos.ChecksumCRC32C, 1, false, false},
		{"reject-last", cos.ChecksumCesXxh, 2, false, false},
		{"reject-last-content-sha256", cos.ChecksumSHA256, 2, false, true},
		{"retry", cos.ChecksumMD5, 2, true, false},
		{"retry-replacement", cos.ChecksumSHA256, 1, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mpt := api.MptArgs{BaseParams: bp, Bck: bck, ObjName: tc.name}
			id, err := api.CreateMultipartUpload(&mpt)
			tassert.CheckFatal(t, err)
			t.Cleanup(func() {
				if id != "" {
					_ = api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: mpt, UploadID: id})
				}
			})
			args := api.PutPartArgs{UploadID: id, PartNumber: 1, PutArgs: api.PutArgs{
				BaseParams: bp, Bck: bck, ObjName: tc.name, Size: uint64(len(first)),
				Reader: readers.NewBytes(first), Cksum: cos.NewCksum(tc.ty, cos.ChecksumB2S(first, tc.ty)),
			}}
			tassert.CheckFatal(t, api.UploadPart(&args))

			// Send different bytes with the first part's checksum.
			args.PartNumber, args.Reader = tc.part, readers.NewBytes(second)
			if tc.contentSHA {
				args.Header = make(http.Header)
				args.Header.Set(cos.S3HdrContentSHA256, args.Cksum.Val())
				args.Cksum = nil
			}
			err = api.UploadPart(&args)
			herr := cmn.AsErrHTTP(err)
			tassert.Fatalf(t, herr != nil && herr.Status == http.StatusBadRequest && herr.TypeCode == "ErrBadCksum",
				"expected bad part checksum, got %v", err)

			want, nums := first, []int{1}
			if tc.retry {
				args.Reader = readers.NewBytes(second)
				args.Cksum = cos.NewCksum(tc.ty, cos.ChecksumB2S(second, tc.ty))
				tassert.CheckFatal(t, api.UploadPart(&args))
				if tc.part == 1 {
					want = second
				} else {
					want, nums = bytes.Join([][]byte{first, second}, nil), []int{1, 2}
				}
			}
			tassert.CheckFatal(t, api.CompleteMultipartUpload(&api.CompleteMptArgs{MptArgs: mpt, UploadID: id, PartNumbers: nums}))
			id = ""
			var buf bytes.Buffer
			_, err = api.GetObjectWithValidation(bp, bck, tc.name, &api.GetArgs{Writer: &buf})
			tassert.CheckFatal(t, err)
			tassert.Fatal(t, bytes.Equal(buf.Bytes(), want), "unexpected completed object")
		})
	}
}

func TestUploadPartChecksumBackend(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal})
	bp := tools.BaseAPIParams(tools.RandomProxyURL(t))
	smap := tools.GetClusterMap(t, bp.URL)
	smap.InitDigests()
	remote := attachLsoCtxRemote(t, bp, smap.CountActiveTs())
	b := remote.addBck(t, bp, "part-cksum", lsoCtxUploadPart)
	mpt := api.MptArgs{BaseParams: bp, Bck: b.bck, ObjName: "obj"}
	owner, err := smap.HrwObjName2T(meta.CloneBck(&b.bck), mpt.ObjName)
	tassert.CheckFatal(t, err)
	id, err := api.CreateMultipartUpload(&mpt)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		tassert.CheckError(t, api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: mpt, UploadID: id}))
	})

	data := []byte("abc")
	good, bad := cos.ChecksumB2S(data, cos.ChecksumSHA256), cos.ChecksumB2S([]byte("xyz"), cos.ChecksumSHA256)
	for _, tc := range []struct {
		name, ais, sha string
	}{
		{"bad-ais", bad, good},
		{"bad-content-sha256", good, bad},
		{"both-bad", bad, bad},
		{"valid", good, good},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, err := api.GetDaemonStats(bp, owner)
			tassert.CheckFatal(t, err)
			calls := b.calls.Load()
			hdr := make(http.Header)
			hdr.Set(cos.S3HdrContentSHA256, tc.sha)
			err = api.UploadPart(&api.PutPartArgs{UploadID: id, PartNumber: 1, PutArgs: api.PutArgs{
				BaseParams: bp, Bck: b.bck, ObjName: mpt.ObjName, Reader: readers.NewBytes(data), Size: uint64(len(data)),
				Header: hdr, Cksum: cos.NewCksum(cos.ChecksumSHA256, tc.ais),
			}})
			reject := tc.ais != good || tc.sha != good
			if reject {
				herr := cmn.AsErrHTTP(err)
				tassert.Fatalf(t, herr != nil && herr.Status == http.StatusBadRequest && herr.TypeCode == "ErrBadCksum",
					"expected bad part checksum, got %v", err)
			} else {
				tassert.CheckFatal(t, err)
			}
			after, err := api.GetDaemonStats(bp, owner)
			tassert.CheckFatal(t, err)
			delta := tools.GetNamedStatsVal(after, stats.ErrPutCksumCount) - tools.GetNamedStatsVal(before, stats.ErrPutCksumCount)
			tassert.Errorf(t, delta == cos.Ternary(reject, int64(1), 0), "checksum errors increased by %d", delta)
			tassert.Errorf(t, b.calls.Load()-calls == cos.Ternary(reject, int64(0), 1), "backend received %d parts", b.calls.Load()-calls)
		})
	}

	// A rejected replacement must not overwrite the valid part on the backend.
	for _, tc := range []struct{ name, declared string }{
		{"short", "4"},
		{"long", "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := b.calls.Load()
			url := bp.URL + apc.URLPathS3.Join(b.bck.Name, mpt.ObjName) + "?uploadId=" + id + "&partNumber=1"
			body := bytes.NewBufferString("3\r\nxyz\r\n0\r\n\r\n")
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, url, body)
			tassert.CheckFatal(t, err)
			req.Header.Set(cos.S3HdrContentSHA256, "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
			req.Header.Set(cos.S3HdrDecodedContentLength, tc.declared)
			api.SetAuxHeaders(req, &bp)
			resp, err := bp.Client.Do(req)
			tassert.CheckFatal(t, err)
			resp.Body.Close()
			tassert.Fatalf(t, resp.StatusCode == http.StatusBadRequest, "expected HTTP 400, got %d", resp.StatusCode)
			tassert.Errorf(t, b.calls.Load() == calls, "backend received rejected replacement")
		})
	}
}

func TestUploadPartChecksumHeaders(t *testing.T) {
	bp := tools.BaseAPIParams(tools.RandomProxyURL(t))
	bck := cmn.Bck{Name: "part-headers-" + trand.String(8), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, nil, true)
	mpt := api.MptArgs{BaseParams: bp, Bck: bck, ObjName: "obj"}
	id, err := api.CreateMultipartUpload(&mpt)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		tassert.CheckError(t, api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: mpt, UploadID: id}))
	})

	// Set headers directly since the Go client computes an omitted digest.
	for i, tc := range []struct {
		name, ty, val string
		reject        bool
	}{
		{"empty", "", "", false},
		{"none", cos.ChecksumNone, "", false},
		{"none-with-value", cos.ChecksumNone, "deadbeef", false},
		{"missing-type", "", "deadbeef", false},
		{"missing-value", cos.ChecksumCRC32C, "", false},
		{"malformed", cos.ChecksumCRC32C, "invalid", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hdr := make(http.Header)
			hdr.Set(apc.HdrObjCksumType, tc.ty)
			hdr.Set(apc.HdrObjCksumVal, tc.val)
			err := api.UploadPart(&api.PutPartArgs{UploadID: id, PartNumber: i + 1, PutArgs: api.PutArgs{
				BaseParams: bp, Bck: bck, ObjName: mpt.ObjName, Reader: readers.NewBytes([]byte("abc")), Size: 3, Header: hdr,
			}})
			if tc.reject {
				herr := cmn.AsErrHTTP(err)
				tassert.Fatalf(t, herr != nil && herr.Status == http.StatusBadRequest, "expected HTTP 400, got %v", err)
			} else {
				tassert.CheckFatal(t, err)
			}
		})
	}
}

func TestCompleteMultipartChecksum(t *testing.T) {
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh)},
	}, true)

	parts := [][]byte{generatePartData(1, 64*cos.KiB), generatePartData(2, 1024)}
	full := bytes.Join(parts, nil)
	xx, crc := computeXXHash(full), computeCRC32C(full)
	for _, tc := range []struct {
		name                   string
		order                  []int
		reject, accept, stored *cos.Cksum
	}{
		{"ordered", []int{1, 2}, computeXXHash(parts[0]), xx, xx},
		{"combined-crc32c", []int{1, 2}, computeCRC32C(parts[0]), crc, xx},
		{"out-of-order", []int{2, 1}, xx, crc, crc},
		{"crc32c-mismatch", []int{2, 1}, computeCRC32C(parts[0]), crc, crc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mpt := api.MptArgs{BaseParams: bp, Bck: bck, ObjName: tc.name}
			id, err := api.CreateMultipartUpload(&mpt)
			tassert.CheckFatal(t, err)
			t.Cleanup(func() {
				if id != "" {
					_ = api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: mpt, UploadID: id})
				}
			})
			for _, n := range tc.order {
				data := parts[n-1]
				err = api.UploadPart(&api.PutPartArgs{
					PutArgs:  api.PutArgs{BaseParams: bp, Bck: bck, ObjName: tc.name, Reader: readers.NewBytes(data), Size: uint64(len(data))},
					UploadID: id, PartNumber: n,
				})
				tassert.CheckFatal(t, err)
			}
			args := api.CompleteMptArgs{MptArgs: mpt, UploadID: id, PartNumbers: []int{1, 2}, Cksum: tc.reject}
			err = api.CompleteMultipartUpload(&args)
			herr := cmn.AsErrHTTP(err)
			tassert.Fatalf(t, herr != nil && herr.Status == http.StatusBadRequest, "expected HTTP 400, got %v", err)
			_, err = api.HeadObjectV2(bp, bck, tc.name, apc.GetPropsChecksum, api.HeadArgs{})
			tassert.Fatalf(t, cmn.IsStatusNotFound(err), "expected unpublished object, got %v", err)

			args.Cksum = cos.NewCksum(tc.accept.Ty(), "")
			err = api.CompleteMultipartUpload(&args)
			tassert.Fatalf(t, err != nil && cmn.AsErrHTTP(err) == nil, "expected client error for empty checksum, got %v", err)

			args.Cksum = tc.accept
			tassert.CheckFatal(t, api.CompleteMultipartUpload(&args))
			id = ""
			props, err := api.HeadObjectV2(bp, bck, tc.name, apc.GetPropsChecksum, api.HeadArgs{})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, tc.stored.Equal(props.Checksum()), "expected %v, got %v", tc.stored, props.Checksum())
		})
	}
}
