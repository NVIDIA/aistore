// Package tests_test provides tests for chunk manifest functionality
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package tests_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools/trand"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Ufest Core Functionality", func() {
	const (
		tmpDir       = "/tmp/ufest_test"
		oneMpath     = tmpDir + "/onempath"
		bucketName   = "UFEST_TEST_Bucket"
		noCksumBname = "UFEST_TEST_NoCksum" // no checksum, FsyncPUT
	)

	localBck := cmn.Bck{Name: bucketName, Provider: apc.AIS, Ns: cmn.NsGlobal}
	noCksumBck := cmn.Bck{Name: noCksumBname, Provider: apc.AIS, Ns: cmn.NsGlobal}

	var (
		mix     = fs.Mountpath{Path: oneMpath}
		bmdMock = mock.NewBaseBownerMock(
			meta.NewBck(
				bucketName, apc.AIS, cmn.NsGlobal,
				&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumOneXxh}, BID: 301},
			),
			meta.NewBck(
				noCksumBname, apc.AIS, cmn.NsGlobal,
				&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumNone}, Features: feat.FsyncPUT, BID: 302},
			),
		)
	)

	BeforeEach(func() {
		_ = cos.CreateDir(oneMpath)
		_, _ = fs.AddTestMpath(oneMpath, "daeID")
		_ = mock.NewTarget(bmdMock)
	})

	AfterEach(func() {
		_, _ = fs.Remove(oneMpath)
		_ = os.RemoveAll(tmpDir)
	})

	Describe("NewUfest Constructor", func() {
		testObjectName := "test-objects/constructor-test.bin"
		testFileSize := int64(cos.MiB)

		It("should create manifest with generated ID when ID is empty", func() {
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom := newBasicLom(localFQN, testFileSize)

			startTime := time.Now()
			manifest, err := core.NewUfest("", lom, false)
			Expect(err).NotTo(HaveOccurred())

			Expect(manifest).NotTo(BeNil())
			Expect(len(manifest.ID())).To(BeNumerically(">=", 8))
			Expect(manifest.Created().After(startTime.Add(-time.Second))).To(BeTrue())
			Expect(manifest.Active()).To(BeTrue())
			Expect(manifest.Lom()).To(Equal(lom))
		})

		It("should create manifest with provided ID", func() {
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom := newBasicLom(localFQN, testFileSize)

			customID := "custom-upload-" + trand.String(8)
			manifest, err := core.NewUfest(customID, lom, false)
			Expect(err).NotTo(HaveOccurred())

			Expect(manifest.ID()).To(Equal(customID))
			Expect(manifest.Active()).To(BeTrue())
		})
	})

	Describe("Add Method - Core Chunk Management", func() {
		var (
			manifest *core.Ufest
			lom      *core.LOM
		)

		BeforeEach(func() {
			var err error
			testObjectName := "test-objects/add-test.bin"
			testFileSize := int64(5 * cos.MiB)
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom = newBasicLom(localFQN, testFileSize)
			manifest, err = core.NewUfest("test-upload-123", lom, false)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should add first chunk successfully", func() {
			chunkSize := int64(cos.MiB)
			chunkNum := int64(1)

			chunk, err := manifest.NewChunk(int(chunkNum), lom)
			Expect(err).NotTo(HaveOccurred())
			chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "badc0ffee0ddf00d"))

			err = manifest.Add(chunk, chunkSize, chunkNum)
			Expect(err).NotTo(HaveOccurred())

			// Verify chunk was added through public interface
			retrievedChunk, err := manifest.GetChunk(1)
			Expect(err).NotTo(HaveOccurred())
			Expect(retrievedChunk).NotTo(BeNil())
			Expect(retrievedChunk.Path()).To(Equal(chunk.Path()))
			Expect(retrievedChunk.Size()).To(Equal(chunkSize))
			Expect(retrievedChunk.Num()).To(Equal(uint16(1)))
		})

		It("should add multiple chunks in order", func() {
			chunks := []struct {
				size int64
				num  int64
			}{
				{size: cos.MiB, num: 1},
				{size: cos.MiB, num: 2},
				{size: cos.MiB, num: 3},
			}

			// Add chunks in order
			for _, c := range chunks {
				chunk, err := manifest.NewChunk(int(c.num), lom)
				Expect(err).NotTo(HaveOccurred())
				chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "123c0ffee0ddf00d"))
				err = manifest.Add(chunk, c.size, c.num)
				Expect(err).NotTo(HaveOccurred())
			}

			// Verify all chunks are accessible
			for _, c := range chunks {
				retrievedChunk, err := manifest.GetChunk(int(c.num))
				Expect(err).NotTo(HaveOccurred())
				Expect(retrievedChunk).NotTo(BeNil())
				Expect(retrievedChunk.Size()).To(Equal(c.size))
			}
		})

		It("should add chunks out of order and maintain correct ordering", func() {
			chunks := []struct {
				size int64
				num  int64
			}{
				{size: cos.MiB, num: 3},
				{size: cos.MiB, num: 1},
				{size: cos.MiB, num: 2},
			}

			// Add chunks out of order - use NewChunk to create proper chunks
			for _, c := range chunks {
				chunk, err := manifest.NewChunk(int(c.num), lom)
				Expect(err).NotTo(HaveOccurred())
				chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "123c0ffee045f00d"))
				err = manifest.Add(chunk, c.size, c.num)
				Expect(err).NotTo(HaveOccurred())
			}

			// Verify chunks are retrievable by number
			chunk1, err := manifest.GetChunk(1)
			Expect(err).NotTo(HaveOccurred())
			chunk2, err := manifest.GetChunk(2)
			Expect(err).NotTo(HaveOccurred())
			chunk3, err := manifest.GetChunk(3)
			Expect(err).NotTo(HaveOccurred())

			Expect(chunk1).NotTo(BeNil())
			Expect(chunk2).NotTo(BeNil())
			Expect(chunk3).NotTo(BeNil())
			Expect(chunk1.Num()).To(Equal(uint16(1)))
			Expect(chunk2.Num()).To(Equal(uint16(2)))
			Expect(chunk3.Num()).To(Equal(uint16(3)))
		})

		It("should replace existing chunk with same number (last wins)", func() {
			originalChunk, err := manifest.NewChunk(1, lom)
			Expect(err).NotTo(HaveOccurred())
			originalChunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "123c0ffee045f00d"))
			err = manifest.Add(originalChunk, cos.MiB, 1)
			Expect(err).NotTo(HaveOccurred())

			// Replace with new chunk - create new chunk object with same number
			replacementChunk, err := manifest.NewChunk(1, lom)
			Expect(err).NotTo(HaveOccurred())
			replacementChunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "abcc0ffee045f00d"))
			err = manifest.Add(replacementChunk, 2*cos.MiB, 1)
			Expect(err).NotTo(HaveOccurred())

			// Verify replacement
			retrievedChunk, err := manifest.GetChunk(1)
			Expect(err).NotTo(HaveOccurred())
			Expect(retrievedChunk).NotTo(BeNil())
			Expect(retrievedChunk.Path()).To(Equal(replacementChunk.Path()))
			Expect(retrievedChunk.Size()).To(Equal(int64(2 * cos.MiB)))
		})

		It("should keep the replacement chunk file when it reuses the replaced chunk's path", func() {
			for _, num := range []int{1, 2} {
				for _, data := range []string{"original", "replacement"} {
					chunk, err := manifest.NewChunk(num, lom)
					Expect(err).NotTo(HaveOccurred())
					Expect(os.MkdirAll(filepath.Dir(chunk.Path()), cos.PermRWXRX)).To(Succeed())
					Expect(os.WriteFile(chunk.Path(), []byte(data), cos.PermRWR)).To(Succeed())
					Expect(manifest.Add(chunk, int64(len(data)), int64(num))).To(Succeed())
				}
				retrievedChunk, err := manifest.GetChunk(num)
				Expect(err).NotTo(HaveOccurred())
				b, err := os.ReadFile(retrievedChunk.Path())
				Expect(err).NotTo(HaveOccurred())
				Expect(string(b)).To(Equal("replacement"))
			}
		})

		It("should reject chunks with invalid numbers", func() {
			// Test chunk number exceeding uint16 limit
			_, err := manifest.NewChunk(70000, lom) // > math.MaxUint16
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds the maximum allowed"))

			_, err = manifest.NewChunk(-1, lom)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid chunk number"))
		})

		It("should handle concurrent chunk additions safely", func() {
			const numWorkers = 10
			var wg sync.WaitGroup

			// Add chunks concurrently
			for i := 1; i <= numWorkers; i++ {
				wg.Add(1)
				go func(chunkNum int) {
					defer wg.Done()
					chunk, err := manifest.NewChunk(chunkNum, lom)
					Expect(err).NotTo(HaveOccurred())
					chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "123c0ffee0ddf00d"))
					err = manifest.Add(chunk, cos.MiB, int64(chunkNum))
					Expect(err).NotTo(HaveOccurred())
				}(i)
			}

			wg.Wait()

			// Verify all chunks were added
			for i := 1; i <= numWorkers; i++ {
				chunk, err := manifest.GetChunk(i)
				Expect(err).NotTo(HaveOccurred())
				Expect(chunk).NotTo(BeNil())
				Expect(chunk.Num()).To(Equal(uint16(i)))
			}
		})
	})

	Describe("GetChunk Method", func() {
		var manifest *core.Ufest

		BeforeEach(func() {
			var err error
			testObjectName := "test-objects/getchunk-test.bin"
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom := newBasicLom(localFQN, int64(cos.MiB))
			manifest, err = core.NewUfest("test-get-123", lom, false)
			Expect(err).NotTo(HaveOccurred())

			// Add some test chunks using NewChunk
			for i := 1; i <= 3; i++ {
				chunk, err := manifest.NewChunk(i, lom)
				Expect(err).NotTo(HaveOccurred())
				chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "123c0ffee0ddf00d"))
				err = manifest.Add(chunk, cos.MiB, int64(i))
				Expect(err).NotTo(HaveOccurred())
			}
		})

		It("should retrieve existing chunks", func() {
			chunk, err := manifest.GetChunk(2)
			Expect(err).NotTo(HaveOccurred())
			Expect(chunk).NotTo(BeNil())
			Expect(chunk.Num()).To(Equal(uint16(2)))

			expectedChunk, err := manifest.NewChunk(2, manifest.Lom())
			Expect(err).NotTo(HaveOccurred())
			Expect(chunk.Path()).To(Equal(expectedChunk.Path()))
		})

		It("should return nil for non-existent chunks", func() {
			chunk, err := manifest.GetChunk(99)
			Expect(err).To(HaveOccurred())
			Expect(chunk).To(BeNil())
		})
	})

	Describe("NewChunk Method - HRW Distribution", func() {
		var manifest *core.Ufest

		BeforeEach(func() {
			var err error
			testObjectName := "test-objects/chunkname-test.bin"
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom := newBasicLom(localFQN, int64(cos.MiB))
			manifest, err = core.NewUfest("test-name-123", lom, false)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should generate chunk names for valid numbers", func() {
			chunk1, err := manifest.NewChunk(1, manifest.Lom())
			Expect(err).NotTo(HaveOccurred())
			Expect(chunk1.Path()).NotTo(BeEmpty())

			chunk2, err := manifest.NewChunk(2, manifest.Lom())
			Expect(err).NotTo(HaveOccurred())
			Expect(chunk2.Path()).NotTo(BeEmpty())

			// Names should be different
			Expect(chunk1.Path()).NotTo(Equal(chunk2.Path()))
		})

		It("should reject invalid chunk numbers", func() {
			_, err := manifest.NewChunk(0, manifest.Lom())
			Expect(err).To(HaveOccurred())

			_, err = manifest.NewChunk(-1, manifest.Lom())
			Expect(err).To(HaveOccurred())
		})

		It("should generate unique names for different upload IDs", func() {
			manifest2, err := core.NewUfest("different-id", manifest.Lom(), false)
			Expect(err).NotTo(HaveOccurred())

			chunk1, err1 := manifest.NewChunk(1, manifest.Lom())
			chunk2, err2 := manifest2.NewChunk(1, manifest2.Lom())

			Expect(err1).NotTo(HaveOccurred())
			Expect(err2).NotTo(HaveOccurred())
			Expect(chunk1.Path()).NotTo(Equal(chunk2.Path()))
		})
	})

	Describe("Abort Method - Cleanup", func() {
		var manifest *core.Ufest

		BeforeEach(func() {
			var err error
			testObjectName := "test-objects/abort-test.bin"
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom := newBasicLom(localFQN, int64(cos.MiB))
			manifest, err = core.NewUfest("test-abort-123", lom, false)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should clean up chunk files on abort", func() {
			// Create actual chunk files using NewChunk
			var chunkPaths []string
			for i := 1; i <= 3; i++ {
				chunk, err := manifest.NewChunk(i, manifest.Lom())
				Expect(err).NotTo(HaveOccurred())
				chunkPaths = append(chunkPaths, chunk.Path())

				// Create directory and file
				_ = cos.CreateDir(filepath.Dir(chunk.Path()))
				if file, err := cos.CreateFile(chunk.Path()); err == nil {
					file.Close()
				}

				chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "123c0ffee0ddf00d"))
				err = manifest.Add(chunk, cos.MiB, int64(i))
				Expect(err).NotTo(HaveOccurred())
			}

			// Verify files exist before abort
			for _, path := range chunkPaths {
				Expect(path).To(BeAnExistingFile())
			}

			// Abort and verify cleanup
			manifest.Abort(manifest.Lom())
			Expect(manifest.Aborted()).To(BeTrue())

			// Files should be removed (may not fail if already gone)
			for _, path := range chunkPaths {
				Expect(path).NotTo(BeAnExistingFile())
			}
		})

		It("should handle missing chunk files gracefully", func() {
			// Add chunk references to valid but non-existent files
			chunk, err := manifest.NewChunk(1, manifest.Lom())
			Expect(err).NotTo(HaveOccurred())
			chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "123c0ffee0ddf00d"))
			err = manifest.Add(chunk, cos.MiB, 1)
			Expect(err).NotTo(HaveOccurred())

			manifest.Abort(manifest.Lom())
		})
	})

	Describe("Persistence - Store and Load", func() {
		var (
			manifest *core.Ufest
			lom      *core.LOM
		)

		BeforeEach(func() {
			var err error
			testObjectName := "test-objects/persist-test.bin"
			testFileSize := int64(3 * cos.MiB)
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)

			_ = cos.CreateDir(filepath.Dir(localFQN))

			createTestFile(localFQN, 0)

			lom = newBasicLom(localFQN, testFileSize)
			manifest, err = core.NewUfest("test-persist-123", lom, false)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should store partial manifest without completion", func() {
			chunk, err := manifest.NewChunk(1, lom)
			Expect(err).NotTo(HaveOccurred())
			chunk.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "badc0ffee0ddf00d"))
			chunk.MD5 = creatChunkMD5andWhole(chunk.Path(), cos.MiB, nil)
			chunk.SetETag(`"provider-part-1"`)
			err = manifest.Add(chunk, cos.MiB, 1)
			Expect(err).NotTo(HaveOccurred())

			err = manifest.StorePartial(lom, false /*locked*/)
			Expect(err).NotTo(HaveOccurred())

			Expect(manifest.Active()).To(BeTrue())

			clone, err := core.NewUfest(manifest.ID(), lom, true)
			Expect(err).NotTo(HaveOccurred())

			lom.Lock(false)
			defer lom.Unlock(false)
			err = clone.LoadPartial(lom)
			Expect(err).NotTo(HaveOccurred())
			Expect(clone.Active()).To(BeTrue())
			loaded, err := clone.GetChunk(1)
			Expect(err).NotTo(HaveOccurred())
			Expect(loaded.ETag).To(Equal(`"provider-part-1"`))
			Expect(loaded.MD5).To(Equal(chunk.MD5))
		})

		It("should fail to load non-existent manifest", func() {
			var err error
			lom.Lock(false)
			defer lom.Unlock(false)
			loadManifest, err := core.NewUfest("", lom, true) // mustExist=true
			Expect(err).NotTo(HaveOccurred())
			err = loadManifest.LoadCompleted(lom)
			Expect(err).To(HaveOccurred())
		})

		It("persists and reloads manifest with identical ID and chunks", func() {
			testObject := "mpu/manifest-roundtrip.bin"
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObject)

			createTestFile(localFQN, 0)
			lom := newBasicLom(localFQN)

			u, err := core.NewUfest("rt12345-"+cos.GenTie(), lom, false)
			Expect(err).NotTo(HaveOccurred())

			// add a few chunks with independent MD5s and opaque ETags
			sizes := []int64{64 * cos.KiB, 33 * cos.KiB, 128 * cos.KiB}
			var md5s [][]byte
			for i, sz := range sizes {
				c, err := u.NewChunk(i+1, lom)
				Expect(err).NotTo(HaveOccurred())
				m := creatChunkMD5andWhole(c.Path(), int(sz), nil) // writes file & returns MD5
				c.MD5 = m
				c.SetETag(fmt.Sprintf(`"provider-part-%d"`, i+1))
				md5s = append(md5s, m)
				Expect(u.Add(c, sz, int64(i+1))).NotTo(HaveOccurred())
			}

			Expect(lom.CompleteUfest(u, false)).NotTo(HaveOccurred())

			// fresh manifest load
			loaded, err := core.NewUfest("", lom, true /* must-exist */)
			Expect(err).NotTo(HaveOccurred())
			lom.Lock(false)
			Expect(loaded.LoadCompleted(lom)).NotTo(HaveOccurred())
			lom.Unlock(false)

			Expect(loaded.ID()).To(Equal(u.ID()))
			Expect(loaded.Count()).To(Equal(len(sizes)))
			Expect(loaded.Size()).To(Equal(u.Size()))
			for i := 1; i <= len(sizes); i++ {
				oc, err := u.GetChunk(i)
				Expect(err).NotTo(HaveOccurred())
				lc, err := loaded.GetChunk(i)
				Expect(err).NotTo(HaveOccurred())
				Expect(lc).NotTo(BeNil())
				Expect(lc.Num()).To(Equal(oc.Num()))
				Expect(lc.Size()).To(Equal(oc.Size()))
				Expect(lc.ETag).To(Equal(fmt.Sprintf(`"provider-part-%d"`, i)))
				Expect(bytes.Equal(lc.MD5, md5s[i-1])).To(BeTrue())
			}
		})

		It("classifies corrupted manifest as ErrLmetaCorrupted on load", func() {
			testObject := "mpu/corrupted-manifest.bin"
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObject)
			createTestFile(localFQN, 0)
			lom := newBasicLom(localFQN)

			u, err := core.NewUfest("corrupt-"+cos.GenTie(), lom, false)
			Expect(err).NotTo(HaveOccurred())

			c, err := u.NewChunk(1, lom)
			Expect(err).NotTo(HaveOccurred())
			createTestChunk(c.Path(), 4*cos.KiB, nil)
			Expect(u.Add(c, 4*cos.KiB, 1)).NotTo(HaveOccurred())
			Expect(lom.CompleteUfest(u, false)).NotTo(HaveOccurred())

			// Corrupt the stored manifest
			mfqn := lom.GenFQN(fs.ChunkMetaCT)

			// 2) Corrupt it: flip a middle byte
			buf, err := os.ReadFile(mfqn)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(buf)).To(BeNumerically(">", 8)) // sanity
			buf[len(buf)/2] ^= 0x5A
			Expect(os.WriteFile(mfqn, buf, 0o644)).NotTo(HaveOccurred())

			// 3) Reload and expect classified corruption
			loaded, err := core.NewUfest("", lom, true)
			Expect(err).NotTo(HaveOccurred())
			lom.Lock(false)
			err = loaded.LoadCompleted(lom)
			lom.Unlock(false)
			Expect(err).To(HaveOccurred())

			fmt.Fprintf(GinkgoWriter, ">>> corruption load error: %T | %v\n", err, err)

			var (
				lmerr *cmn.ErrLmetaCorrupted
				bcerr *cos.ErrBadCksum
			)
			Expect(errors.As(err, &lmerr) || errors.As(err, &bcerr)).To(BeTrue(),
				"expected ErrLmetaCorrupted or ErrBadCksum")
		})

		It("detects corrupted compressed data via checksum or decompression failure", func() {
			testObject := "mpu/checksum-corrupt.bin"
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObject)
			createTestFile(localFQN, 0)
			lom := newBasicLom(localFQN)

			u, err := core.NewUfest("cksum-test-"+cos.GenTie(), lom, false)
			Expect(err).NotTo(HaveOccurred())

			// Add multiple chunks to ensure we have enough data
			for i := 1; i <= 3; i++ {
				c, err := u.NewChunk(i, lom)
				Expect(err).NotTo(HaveOccurred())
				createTestChunk(c.Path(), 8*cos.KiB, nil)
				Expect(u.Add(c, 8*cos.KiB, int64(i))).NotTo(HaveOccurred())
			}
			Expect(lom.CompleteUfest(u, false)).NotTo(HaveOccurred())

			mfqn := lom.GenFQN(fs.ChunkMetaCT)
			buf, err := os.ReadFile(mfqn)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(buf)).To(BeNumerically(">", 16)) // Need enough data

			// Corrupt the compressed data (not the trailing checksum)
			// Trailing checksum is last 8 bytes, so corrupt byte before that
			corruptIdx := len(buf) - 16
			buf[corruptIdx] ^= 0xFF
			Expect(os.WriteFile(mfqn, buf, 0o644)).NotTo(HaveOccurred())

			// Reload and expect either decompression failure or checksum mismatch
			loaded, err := core.NewUfest("", lom, true)
			Expect(err).NotTo(HaveOccurred())
			lom.Lock(false)
			err = loaded.LoadCompleted(lom)
			lom.Unlock(false)

			// Corrupting compressed data can fail in two ways:
			// 1. LZ4 decompression fails (ErrLmetaCorrupted) - most common
			// 2. Checksum validation fails (ErrBadCksum) - if corruption doesn't break LZ4
			var (
				lmerr *cmn.ErrLmetaCorrupted
				bcerr *cos.ErrBadCksum
			)
			Expect(errors.As(err, &lmerr) || errors.As(err, &bcerr)).To(BeTrue(),
				"expected ErrLmetaCorrupted or ErrBadCksum for corrupted compressed data")
		})

	})

	Describe("Validation Tests", func() {
		var manifest *core.Ufest

		BeforeEach(func() {
			var err error
			testObjectName := "test-objects/validation-test.bin"
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom := newBasicLom(localFQN, int64(cos.MiB))
			manifest, err = core.NewUfest("test-validation-123", lom, false)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should reject nil chunk", func() {
			err := manifest.Add(nil, cos.MiB, 1)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("nil chunk"))
		})

		It("should reject invalid chunk number", func() {
			// Test zero chunk number
			_, err := manifest.NewChunk(0, manifest.Lom())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid chunk number"))

			// Test negative chunk number
			_, err = manifest.NewChunk(-5, manifest.Lom())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid chunk number"))
		})

		It("should enforce chunk number limits", func() {
			// Test exceeding uint16 limit
			_, err := manifest.NewChunk(70000, manifest.Lom()) // > math.MaxUint16 (65535)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds the maximum allowed"))
		})
	})

	Describe("MaxChunkCount Limit", func() {
		var (
			manifest *core.Ufest
			lom      *core.LOM
		)

		BeforeEach(func() {
			var err error
			testObjectName := "test-objects/maxchunks-test.bin"
			testFileSize := int64(1 * cos.TiB)
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, testObjectName)
			lom = newBasicLom(localFQN, testFileSize)
			manifest, err = core.NewUfest("test-maxchunks-"+trand.String(8), lom, false)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should reject chunk number exceeding MaxChunkCount", func() {
			invalidChunkNum := core.MaxChunkCount + 1
			_, err := manifest.NewChunk(invalidChunkNum, lom)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds the maximum allowed"))
		})

		It("should accept chunk number at MaxChunkCount", func() {
			validChunkNum := core.MaxChunkCount
			chunk, err := manifest.NewChunk(validChunkNum, lom)
			Expect(err).NotTo(HaveOccurred())
			Expect(chunk).NotTo(BeNil())
			Expect(chunk.Num()).To(Equal(uint16(validChunkNum)))
		})

		It("should reject chunk number at zero", func() {
			_, err := manifest.NewChunk(0, lom)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid chunk number"))
		})

		It("should reject negative chunk number", func() {
			_, err := manifest.NewChunk(-1, lom)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid chunk number"))
		})
	})

	Describe("ChunkWriter", func() {
		var (
			manifest *core.Ufest
			lom      *core.LOM
			cw       core.ChunkWriter
			buf      = make([]byte, 4*cos.KiB)
		)

		BeforeEach(func() {
			var err error
			localFQN := mix.MakePathFQN(&localBck, fs.ObjCT, "test-objects/chunk-writer.bin")
			lom = newBasicLom(localFQN, int64(cos.MiB))
			manifest, err = core.NewUfest("", lom, false)
			Expect(err).NotTo(HaveOccurred())
			Expect(cos.CreateDir(mix.MakePathBck(&localBck))).To(Succeed()) // (CreatePart checks bucket dir)
			cw = core.ChunkWriter{}
			cw.Init(lom, manifest)
		})

		It("should write the chunk, tee extra writers, and record CRC32C", func() {
			data := []byte(trand.String(100 * cos.KiB))
			var tee bytes.Buffer
			written, err := cw.WriteChunk(1, bytes.NewReader(data), int64(len(data)), buf, &tee)
			Expect(err).NotTo(HaveOccurred())
			Expect(written).To(Equal(int64(len(data))))
			Expect(tee.Bytes()).To(Equal(data))

			chunk, err := manifest.GetChunk(1)
			Expect(err).NotTo(HaveOccurred())
			Expect(chunk.Size()).To(Equal(int64(len(data))))
			onDisk, err := os.ReadFile(chunk.Path())
			Expect(err).NotTo(HaveOccurred())
			Expect(onDisk).To(Equal(data))

			var ck cos.CksumHash
			ck.Init(cos.ChecksumCRC32C)
			ck.H.Write(data)
			ck.Finalize()
			combined, err := manifest.CombineCRC32C()
			Expect(err).NotTo(HaveOccurred())
			Expect(combined.Value()).To(Equal(ck.Value()))
		})

		It("should reject a short read and remove the chunk file", func() {
			data := []byte(trand.String(10 * cos.KiB))
			_, err := cw.WriteChunk(2, bytes.NewReader(data), int64(len(data))+1, buf)
			Expect(err).To(HaveOccurred())
			Expect(manifest.Count()).To(BeZero())

			chunk, err := manifest.NewChunk(2, lom)
			Expect(err).NotTo(HaveOccurred())
			Expect(chunk.Path()).NotTo(BeAnExistingFile())
		})

		It("should reset the checksum between chunks", func() {
			for part := 1; part <= 2; part++ {
				data := bytes.Repeat([]byte{byte(part)}, part*len(buf)+17)
				_, err := cw.WriteChunk(part, bytes.NewReader(data), int64(len(data)), buf)
				Expect(err).NotTo(HaveOccurred())
			}
			data := append(bytes.Repeat([]byte{1}, len(buf)+17), bytes.Repeat([]byte{2}, 2*len(buf)+17)...)
			combined, err := manifest.CombineCRC32C()
			Expect(err).NotTo(HaveOccurred())
			Expect(combined.Value()).To(Equal(cos.ChecksumB2S(data, cos.ChecksumCRC32C)))
		})

		DescribeTable("should preserve the configured checksum for in-order chunks", func(cksumType string) {
			props := *lom.Bprops()
			props.Cksum.Type = cksumType
			lom.Bck().Props = &props
			cw = core.ChunkWriter{}
			cw.Init(lom, manifest)
			manifest.InitStreamingChecksum(lom.CksumType())

			var data []byte
			for part := 1; part <= 3; part++ {
				chunkData := bytes.Repeat([]byte{byte(part)}, part*len(buf)+17)
				data = append(data, chunkData...)
				inOrder, stream := manifest.CheckInOrder(part)
				Expect(inOrder).To(BeTrue())
				Expect(stream).NotTo(BeNil())
				_, err := cw.WriteChunk(part, bytes.NewReader(chunkData), int64(len(chunkData)), buf, stream)
				manifest.StreamWriteDone()
				Expect(err).NotTo(HaveOccurred())
			}

			whole, err := manifest.WholeChecksum()
			Expect(err).NotTo(HaveOccurred())
			Expect(whole.Type()).To(Equal(cksumType))
			Expect(whole.Value()).To(Equal(cos.ChecksumB2S(data, cksumType)))
			combined, err := manifest.CombineCRC32C()
			Expect(err).NotTo(HaveOccurred())
			Expect(combined.Value()).To(Equal(cos.ChecksumB2S(data, cos.ChecksumCRC32C)))
		},
			Entry("xxhash", cos.ChecksumCesXxh),
			Entry("sha256", cos.ChecksumSHA256),
		)

		It("should leave chunks without a checksum when the bucket has none (and fsync when configured)", func() {
			localFQN := mix.MakePathFQN(&noCksumBck, fs.ObjCT, "test-objects/chunk-writer-nocksum.bin")
			lom := newBasicLom(localFQN, int64(cos.MiB))
			Expect(lom.CksumType()).To(Equal(cos.ChecksumNone))
			Expect(lom.IsFeatureSet(feat.FsyncPUT)).To(BeTrue())
			manifest, err := core.NewUfest("", lom, false)
			Expect(err).NotTo(HaveOccurred())
			Expect(cos.CreateDir(mix.MakePathBck(&noCksumBck))).To(Succeed())

			var cw core.ChunkWriter
			cw.Init(lom, manifest)
			data := []byte("unchecked chunk")
			_, err = cw.WriteChunk(1, bytes.NewReader(data), int64(len(data)), buf)
			Expect(err).NotTo(HaveOccurred())
			_, err = manifest.CombineCRC32C()
			Expect(err).To(MatchError(ContainSubstring("missing CRC32C checksum")))
		})

		It("should accept any length when size is zero", func() {
			data := []byte(trand.String(3 * cos.KiB))
			written, err := cw.WriteChunk(3, bytes.NewReader(data), 0, buf)
			Expect(err).NotTo(HaveOccurred())
			Expect(written).To(Equal(int64(len(data))))
			Expect(manifest.Count()).To(Equal(1))
		})
	})
})
