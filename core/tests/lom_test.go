// Package tests_test provides tests for the core package
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package tests_test

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools/readers"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("LOM", func() {
	const (
		tmpDir    = "/tmp/lom_test"
		numMpaths = 3

		bucketLocalA = "LOM_TEST_Local_A"
		bucketLocalB = "LOM_TEST_Local_B"
		bucketLocalC = "LOM_TEST_Local_C"

		bucketCloudA = "LOM_TEST_Cloud_A"
		bucketCloudB = "LOM_TEST_Cloud_B"

		sameBucketName = "LOM_TEST_Local_and_Cloud"
	)

	var (
		localBckA = cmn.Bck{Name: bucketLocalA, Provider: apc.AIS, Ns: cmn.NsGlobal}
		localBckB = cmn.Bck{Name: bucketLocalB, Provider: apc.AIS, Ns: cmn.NsGlobal}
		cloudBckA = cmn.Bck{Name: bucketCloudA, Provider: apc.AWS, Ns: cmn.NsGlobal}
	)

	var (
		mpaths []string
		mis    []*fs.Mountpath

		oldCloudProviders = cmn.GCO.Get().Backend.Providers
	)

	for i := range numMpaths {
		mpath := fmt.Sprintf("%s/mpath%d", tmpDir, i)
		mpaths = append(mpaths, mpath)
		mis = append(mis, &fs.Mountpath{Path: mpath})
		_ = cos.CreateDir(mpath)
	}

	config := cmn.GCO.BeginUpdate()
	config.TestFSP.Count = 1
	cmn.GCO.CommitUpdate(config)

	fs.NewTestMFS(nil)
	for _, mpath := range mpaths {
		_, _ = fs.AddTestMpath(mpath, "daeID")
	}

	bmd := mock.NewBaseBownerMock(
		meta.NewBck(
			bucketLocalA, apc.AIS, cmn.NsGlobal,
			&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumNone}, BID: 1},
		),
		meta.NewBck(
			bucketLocalB, apc.AIS, cmn.NsGlobal,
			&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumOneXxh}, LRU: cmn.LRUConf{Enabled: true}, BID: 2},
		),
		meta.NewBck(
			bucketLocalC, apc.AIS, cmn.NsGlobal,
			&cmn.Bprops{
				Cksum:  cmn.CksumConf{Type: cos.ChecksumOneXxh},
				LRU:    cmn.LRUConf{Enabled: true},
				Mirror: cmn.MirrorConf{Enabled: true, Copies: 2},
				BID:    3,
			},
		),
		meta.NewBck(sameBucketName, apc.AIS, cmn.NsGlobal, &cmn.Bprops{BID: 4}),
		meta.NewBck(bucketCloudA, apc.AWS, cmn.NsGlobal, &cmn.Bprops{BID: 5}),
		meta.NewBck(bucketCloudB, apc.AWS, cmn.NsGlobal, &cmn.Bprops{BID: 6}),
		meta.NewBck(sameBucketName, apc.AWS, cmn.NsGlobal, &cmn.Bprops{BID: 7}),
	)

	BeforeEach(func() {
		// Dummy backend provider for tests involving cloud buckets
		config := cmn.GCO.BeginUpdate()
		config.Backend.Providers = map[string]cmn.Ns{
			apc.AWS: cmn.NsGlobal,
		}

		cmn.GCO.CommitUpdate(config)

		for _, mpath := range mpaths {
			_ = cos.CreateDir(mpath) // AfterEach removes tmpDir
			_, _ = fs.AddTestMpath(mpath, "daeID")
		}
		_ = mock.NewTarget(bmd)
	})

	AfterEach(func() {
		_ = os.RemoveAll(tmpDir)

		config := cmn.GCO.BeginUpdate()
		config.Backend.Providers = oldCloudProviders
		cmn.GCO.CommitUpdate(config)
	})

	Describe("FQN Resolution", func() {
		testObject := "foldr/test-obj.ext"
		desiredLocalFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObject)

		When("run for an ais bucket", func() {
			It("Should populate fields from Bucket and ObjName", func() {
				fs.Disable(mpaths[1]) // Ensure that it matches desiredLocalFQN
				fs.Disable(mpaths[2]) // Ensure that it matches desiredLocalFQN

				lom := &core.LOM{ObjName: testObject}
				err := lom.InitCmnBck(&cmn.Bck{Name: bucketLocalA, Provider: apc.AIS})
				Expect(err).NotTo(HaveOccurred())
				Expect(lom.FQN).To(BeEquivalentTo(desiredLocalFQN))

				Expect(lom.Uname()).To(BeEquivalentTo(lom.Bck().MakeUname(testObject)))
				Expect(lom.Bck().Provider).To(Equal(apc.AIS))

				// from lom.go: redundant in-part; tradeoff to speed-up workfile name gen, etc.
				Expect(lom.Mountpath().Path).To(BeEquivalentTo(mpaths[0]))
				expectEqualBck(lom.Bucket(), &localBckA)
				Expect(lom.ObjName).To(BeEquivalentTo(testObject))

				fs.Enable(mpaths[1])
				fs.Enable(mpaths[2])
			})

			It("Should populate fields from a FQN", func() {
				lom := &core.LOM{}
				err := lom.InitFQN(desiredLocalFQN, nil)
				Expect(err).NotTo(HaveOccurred())
				Expect(lom.Bck().Name).To(BeEquivalentTo(bucketLocalA))
				Expect(lom.ObjName).To(BeEquivalentTo(testObject))

				Expect(lom.Uname()).To(BeEquivalentTo(lom.Bck().MakeUname(testObject)))
				Expect(lom.Bck().Provider).To(Equal(apc.AIS))

				// from lom.go: redundant in-part; tradeoff to speed-up workfile name gen, etc.
				Expect(lom.Mountpath().Path).To(BeEquivalentTo(mpaths[0]))
				expectEqualBck(lom.Bucket(), &localBckA)
				Expect(lom.ObjName).To(BeEquivalentTo(testObject))
			})

			It("Should resolve work files", func() {
				testPid := strconv.FormatInt(9876, 16)
				testTieIndex := strconv.FormatInt(1355314332000000, 16)[5:]
				workObject := "foldr/get.test-obj.ext" + "." + testTieIndex + "." + testPid
				localFQN := mis[0].MakePathFQN(&cloudBckA, fs.WorkCT, workObject)

				var parsed fs.ParsedFQN
				_, err := core.ResolveFQN(localFQN, &parsed)
				Expect(err).NotTo(HaveOccurred())
				Expect(parsed.ContentType).To(BeEquivalentTo(fs.WorkCT))
			})
		})

		When("run for a cloud bucket", func() {
			testObject := "foldr/test-obj.ext"
			desiredCloudFQN := mis[0].MakePathFQN(&cloudBckA, fs.ObjCT, testObject)

			It("Should populate fields from Bucket and ObjName", func() {
				// Ensure that it matches desiredCloudFQN
				fs.Disable(mpaths[1])
				fs.Disable(mpaths[2])

				lom := &core.LOM{ObjName: testObject}
				err := lom.InitCmnBck(&cmn.Bck{Name: bucketCloudA, Provider: apc.AWS, Ns: cmn.NsGlobal})
				Expect(err).NotTo(HaveOccurred())
				Expect(lom.FQN).To(BeEquivalentTo(desiredCloudFQN))

				Expect(lom.Uname()).To(BeEquivalentTo(lom.Bck().MakeUname(testObject)))
				Expect(lom.Bck().Provider).To(Equal(apc.AWS))

				// from lom.go: redundant in-part; tradeoff to speed-up workfile name gen, etc.
				Expect(lom.Mountpath().Path).To(Equal(mpaths[0]))
				expectEqualBck(lom.Bucket(), &cloudBckA)
				Expect(lom.ObjName).To(Equal(testObject))

				fs.Enable(mpaths[2])
				fs.Enable(mpaths[1])
			})

			It("Should populate fields from a FQN", func() {
				lom := &core.LOM{}
				err := lom.InitFQN(desiredCloudFQN, nil)
				Expect(err).NotTo(HaveOccurred())
				Expect(lom.Bck().Name).To(BeEquivalentTo(bucketCloudA))
				Expect(lom.ObjName).To(BeEquivalentTo(testObject))

				Expect(lom.Uname()).To(BeEquivalentTo(lom.Bck().MakeUname(testObject)))
				Expect(lom.Bck().Provider).To(Equal(apc.AWS))

				// from lom.go: redundant in-part; tradeoff to speed-up workfile name gen, etc.
				Expect(lom.Mountpath().Path).To(Equal(mpaths[0]))
				expectEqualBck(lom.Bucket(), &cloudBckA)
				Expect(lom.ObjName).To(Equal(testObject))
			})
		})

		When("run for invalid FQN", func() {
			DescribeTable("should return error",
				func(fqn string) {
					lom := &core.LOM{}
					err := lom.InitFQN(fqn, nil)
					Expect(err).To(HaveOccurred())
				},
				Entry(
					"invalid object name",
					mis[0].MakePathFQN(
						&cmn.Bck{Name: bucketCloudA, Provider: apc.AIS, Ns: cmn.NsGlobal},
						fs.ObjCT,
						" ??? ",
					),
				),
				Entry(
					"invalid fqn",
					"?/.,",
				),
				Entry(
					"missing content type",
					mpaths[0],
				),
				Entry(
					"missing bucket type",
					filepath.Join(mpaths[0], fs.ObjCT),
				),
				Entry(
					"missing bucket",
					mis[0].MakePathBck(
						&cmn.Bck{Name: "", Provider: apc.AIS, Ns: cmn.NsGlobal},
					),
				),
				Entry(
					"missing object",
					mis[0].MakePathCT(
						&cmn.Bck{Name: bucketLocalA, Provider: apc.AIS, Ns: cmn.NsGlobal},
						fs.ObjCT,
					),
				),
			)
		})
	})

	Describe("Load", func() {
		Describe("Exists", func() {
			testFileSize := 123
			testObjectName := "fstat-foldr/test-obj.ext"
			localFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObjectName)

			It("should find out that object does not exist", func() {
				os.Remove(localFQN)
				lom := &core.LOM{}
				err := lom.InitFQN(localFQN, nil)
				Expect(err).NotTo(HaveOccurred())
				err = lom.Load(false, false)
				Expect(cos.IsNotExist(err)).To(BeTrue())
			})

			It("should find out that object exists", func() {
				createTestFile(localFQN, testFileSize)
				lom := &core.LOM{}
				err := lom.InitFQN(localFQN, nil)
				lom.SetSize(int64(testFileSize))
				Expect(err).NotTo(HaveOccurred())
				Expect(persist(lom)).NotTo(HaveOccurred())
				err = lom.Load(false, false)
				Expect(err).NotTo(HaveOccurred())
				Expect(lom.Lsize()).To(BeEquivalentTo(testFileSize))
			})
		})

		Describe("Atime", func() {
			desiredAtime := time.Unix(1500000000, 0)
			testObjectName := "foldr/test-obj.ext"

			It("should fetch atime for bucket with LRU disabled", func() {
				localFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObjectName)
				createTestFile(localFQN, 0)
				Expect(os.Chtimes(localFQN, desiredAtime, desiredAtime)).ShouldNot(HaveOccurred())

				lom := &core.LOM{}
				err := lom.InitFQN(localFQN, nil)
				Expect(err).NotTo(HaveOccurred())
				lom.TestAtime()
				Expect(lom.Persist()).NotTo(HaveOccurred())
				err = lom.Load(false, false)
				Expect(err).NotTo(HaveOccurred())

				Expect(time.Unix(0, lom.AtimeUnix())).To(BeEquivalentTo(desiredAtime))
			})
			It("should fetch atime for bucket with LRU enabled", func() {
				localFQN := mis[0].MakePathFQN(&localBckB, fs.ObjCT, testObjectName)
				createTestFile(localFQN, 0)
				Expect(os.Chtimes(localFQN, desiredAtime, desiredAtime)).ShouldNot(HaveOccurred())

				lom := &core.LOM{}
				err := lom.InitFQN(localFQN, nil)
				Expect(err).NotTo(HaveOccurred())
				lom.TestAtime()
				Expect(lom.Persist()).NotTo(HaveOccurred())
				err = lom.Load(false, false)
				Expect(err).NotTo(HaveOccurred())

				Expect(time.Unix(0, lom.AtimeUnix())).To(BeEquivalentTo(desiredAtime))
			})
		})

		Describe("checksum", func() {
			testFileSize := 456
			testObjectName := "cksum-foldr/test-obj.ext"
			// Bucket needs to have checksum enabled
			localFQN := mis[0].MakePathFQN(&localBckB, fs.ObjCT, testObjectName)
			dummyCksm := cos.NewCksum(cos.ChecksumOneXxh, "badc0ffee1234567")

			Describe("ComputeCksumIfMissing", func() {
				It("should ignore if bucket checksum is none", func() {
					testObject := "foldr/test-obj.ext"
					noneFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObject)

					lom := newBasicLom(noneFQN)
					cksum, err := lom.ComputeSetCksum(false)
					Expect(err).NotTo(HaveOccurred())
					Expect(cksum).To(BeNil())
				})

				It("should not compute if not missing", func() {
					lom := filePut(localFQN, testFileSize)
					lom.SetCksum(dummyCksm)
					cksum, err := lom.ComputeSetCksum(false)
					Expect(err).NotTo(HaveOccurred())
					Expect(cksum).NotTo(BeEquivalentTo(dummyCksm))
					Expect(cksum.Value()).NotTo(BeEquivalentTo(""))
					_, err = lom.ComputeSetCksum(false)
					Expect(err).NotTo(HaveOccurred())
					Expect(lom.Checksum()).To(BeEquivalentTo(cksum))
				})

				It("should compute missing checksum", func() {
					lom := filePut(localFQN, testFileSize)
					expectedChecksum := getTestFileHash(localFQN)

					cksum, err := lom.ComputeSetCksum(false)
					Expect(err).NotTo(HaveOccurred())
					cksumType, cksumValue := cksum.Get()
					Expect(cksumType).To(BeEquivalentTo(cos.ChecksumOneXxh))
					Expect(cksumValue).To(BeEquivalentTo(expectedChecksum))
					Expect(lom.Checksum().Equal(cksum)).To(BeTrue())

					newLom := newBasicLom(lom.FQN)
					err = newLom.Load(false, false)
					Expect(err).NotTo(HaveOccurred())
					cksumType, _ = newLom.Checksum().Get()
					Expect(cksumType).To(BeEquivalentTo(cos.ChecksumNone))
				})
			})

			Describe("ValidateMetaChecksum", func() {
				It("should ignore if bucket checksum is none", func() {
					testObject := "foldr/test-obj.ext"
					noneFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObject)

					lom := newBasicLom(noneFQN)
					err := lom.ValidateMetaChecksum()
					Expect(err).NotTo(HaveOccurred())
					Expect(lom.Checksum()).To(BeNil())
				})

				It("should fill object with checksum if was not present", func() {
					lom := filePut(localFQN, testFileSize)
					expectedChecksum := getTestFileHash(localFQN)

					fsLOM := newBasicLom(localFQN)
					err := fsLOM.Load(false, false)
					Expect(err).NotTo(HaveOccurred())

					cksumType, _ := fsLOM.Checksum().Get()
					Expect(cksumType).To(BeEquivalentTo(cos.ChecksumNone))

					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())
					lom.UncacheUnless()

					Expect(lom.Checksum()).ToNot(BeNil())
					_, val := lom.Checksum().Get()
					fsLOM = newBasicLom(localFQN)
					err = fsLOM.Load(false, false)
					Expect(err).ShouldNot(HaveOccurred())
					_, fsVal := fsLOM.Checksum().Get()
					Expect(fsVal).To(BeEquivalentTo(expectedChecksum))
					Expect(val).To(BeEquivalentTo(expectedChecksum))
				})

				It("should accept when filesystem and memory checksums match", func() {
					lom := filePut(localFQN, testFileSize)
					Expect(lom.ValidateMetaChecksum()).NotTo(HaveOccurred())
				})

				It("should accept when both filesystem and memory checksums are nil", func() {
					lom := filePut(localFQN, testFileSize)
					Expect(lom.ValidateMetaChecksum()).NotTo(HaveOccurred())
				})

				It("should not accept when memory has wrong checksum", func() {
					lom := filePut(localFQN, testFileSize)
					Expect(lom.ValidateMetaChecksum()).NotTo(HaveOccurred())

					lom.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "badc0ffee0ddf00d"))
					Expect(persist(lom)).NotTo(HaveOccurred())
					Expect(lom.ValidateContentChecksum(false)).To(HaveOccurred())
				})

				It("should not accept when object content has changed", func() {
					lom := filePut(localFQN, testFileSize)
					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())

					Expect(os.WriteFile(localFQN, []byte("wrong file"), cos.PermRWR)).To(BeNil())

					Expect(lom.ValidateContentChecksum(false)).To(HaveOccurred())
				})

				It("should not check object content when recompute false", func() {
					lom := filePut(localFQN, testFileSize)
					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())

					Expect(os.WriteFile(localFQN, []byte("wrong file"), cos.PermRWR)).To(BeNil())
					Expect(lom.ValidateMetaChecksum()).NotTo(HaveOccurred())
				})

				It("should not accept when xattr has wrong checksum", func() {
					lom := filePut(localFQN, testFileSize)
					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())

					lom.SetCksum(cos.NewCksum(cos.ChecksumOneXxh, "badc0ffee0ddf00d"))
					Expect(lom.ValidateMetaChecksum()).To(HaveOccurred())
				})

				// This may happen when the checksum was set to `none` previously and someone updated the config.
				// After that, old objects will have old checksum type saved, whereas in the `lom.CksumType()`
				// the new checksum type will be returned.
				It("should correctly validate meta checksum after the checksum type has changed", func() {
					// Using bucket that has checksum type that is *not* `none`.
					createTestFile(localFQN, testFileSize)
					lom := newBasicLom(localFQN)
					// Set checksum type to `none` to simulate LOM with old checksum type (set to `none`).
					orig := lom.Bck().Props.Cksum.Type
					lom.Bck().Props.Cksum.Type = cos.ChecksumNone
					lom.SetCksum(cos.NewCksum(cos.ChecksumNone, ""))

					Expect(persist(lom)).NotTo(HaveOccurred())
					Expect(lom.ValidateMetaChecksum()).NotTo(HaveOccurred())

					lom.Bck().Props.Cksum.Type = orig
				})
			})

			// copy-paste of some of ValidateMetaChecksum tests, however if there's no
			// mocking solution, it's needed to have the same tests for both methods
			Describe("ValidateContentChecksum", func() {
				It("should ignore if bucket checksum is none", func() {
					testObject := "foldr/test-obj.ext"
					noneFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObject)

					lom := newBasicLom(noneFQN)
					err := lom.ValidateContentChecksum(false)
					Expect(err).NotTo(HaveOccurred())
					Expect(lom.Checksum()).To(BeNil())
				})

				It("should fill object with checksum if was not present", func() {
					lom := filePut(localFQN, testFileSize)
					expectedChecksum := getTestFileHash(localFQN)

					fsLOM := newBasicLom(localFQN)
					err := fsLOM.Load(false, false)
					Expect(err).ShouldNot(HaveOccurred())

					cksumType, _ := fsLOM.Checksum().Get()
					Expect(cksumType).To(BeEquivalentTo(cos.ChecksumNone))

					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())
					lom.UncacheUnless()

					Expect(lom.Checksum()).ToNot(BeNil())
					_, cksumValue := lom.Checksum().Get()

					fsLOM = newBasicLom(localFQN)
					err = fsLOM.Load(false, false)
					Expect(err).ShouldNot(HaveOccurred())

					_, fsCksmVal := fsLOM.Checksum().Get()
					Expect(fsCksmVal).To(BeEquivalentTo(expectedChecksum))
					Expect(cksumValue).To(BeEquivalentTo(expectedChecksum))
				})

				It("should accept when filesystem and memory checksums match", func() {
					createTestFile(localFQN, testFileSize)
					lom := newBasicLom(localFQN)
					lom.TestAtime()
					Expect(lom.Persist()).NotTo(HaveOccurred())
					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())
				})

				It("should accept when both filesystem and memory checksums are nil", func() {
					createTestFile(localFQN, testFileSize)
					lom := newBasicLom(localFQN)

					lom.TestAtime()
					Expect(lom.Persist()).NotTo(HaveOccurred())

					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())
				})

				It("should not accept when object content has changed", func() {
					createTestFile(localFQN, testFileSize)
					lom := newBasicLom(localFQN)

					lom.TestAtime()
					Expect(lom.Persist()).NotTo(HaveOccurred())

					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())

					err := os.WriteFile(localFQN, []byte("wrong file"), cos.PermRWR)
					Expect(err).ShouldNot(HaveOccurred())

					Expect(lom.ValidateContentChecksum(false)).To(HaveOccurred())
				})

				It("should correctly validate content checksum after the checksum type has changed", func() {
					// Using bucket that has checksum type that is *not* `none`.
					createTestFile(localFQN, testFileSize)
					lom := newBasicLom(localFQN)
					// Set checksum type to `none` to simulate LOM with old checksum type (set to `none`).
					lom.SetCksum(cos.NewCksum(cos.ChecksumNone, ""))

					lom.TestAtime()
					Expect(lom.Persist()).NotTo(HaveOccurred())
					Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())
				})
			})

			Describe("FromFS", func() {
				It("should error if file does not exist", func() {
					testObject := "foldr/test-obj-doesnt-exist.ext"
					noneFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObject)
					lom := newBasicLom(noneFQN)

					Expect(lom.FromFS()).To(HaveOccurred())
				})

				DescribeTable("should allow resetting a stale handle before cold PUT", func(fromFS bool) {
					stale := newBasicLom(localFQN)
					want := *stale // initialized, not loaded
					_ = prepareLOMChunked(localFQN, 2)
					stale.Lock(false)
					err := stale.Load(false, true)
					stale.Unlock(false)
					Expect(err).NotTo(HaveOccurred())
					Expect(stale.IsChunked()).To(BeTrue())

					remover := newBasicLom(localFQN)
					remover.Lock(true)
					err = remover.Load(false, true)
					if err == nil {
						err = remover.RemoveObj()
					}
					remover.Unlock(true)
					Expect(err).NotTo(HaveOccurred())

					stale.Lock(false)
					if fromFS {
						err = stale.FromFS()
					} else {
						err = stale.Load(false, true)
					}
					if cos.IsNotExist(err) {
						stale.Reset() // cold GET explicitly discards the previous object's state
					}
					stale.Unlock(false)
					Expect(cos.IsNotExist(err)).To(BeTrue())
					Expect(*stale).To(Equal(want))
					Expect(stale.IsChunked(true /*object absent*/)).To(BeFalse())
					Expect(stale.HasShardIdx()).To(BeFalse())
					Expect(stale.Checksum()).To(BeNil())
					Expect(stale.Lsize(true /*object absent*/)).To(BeZero())
					Expect(stale.AtimeUnix()).To(BeZero())
					Expect(stale.VersionPtr()).To(BeNil())
					Expect(stale.GetCustomMD()).To(BeNil())

					// Finalize a monolithic replacement using the same handle, as cold PUT does.
					stale.Lock(true)
					createTestFile(localFQN, testFileSize)
					stale.SetSize(int64(testFileSize))
					stale.SetAtimeUnix(time.Now().UnixNano())
					err = stale.PersistMain(false)
					stale.Unlock(true)
					Expect(err).NotTo(HaveOccurred())
					Expect(stale.Load(false, false)).To(Succeed())
					Expect(stale.IsChunked()).To(BeFalse())
					Expect(stale.Lsize()).To(Equal(int64(testFileSize)))
				},
					Entry("FromFS", true),
					Entry("Load", false),
				)

				It("should keep long-name identity before cold PUT", func() {
					objName := "foldr/" + strings.Repeat("x", 280) // exceeds the local filename limit
					stale := &core.LOM{ObjName: objName}
					Expect(stale.InitCmnBck(&cloudBckA)).To(Succeed())
					want := *stale
					long := stale.Mountpath().MakePathFQN(&cloudBckA, fs.ObjCT, objName)
					Expect(want.FQN).To(Equal(stale.Mountpath().MakePathFQN(&cloudBckA, fs.ObjCT, fs.ShortenFntl(long))))

					// First cold GET, then reuse the shortened handle after another handle evicts it.
					for range 2 {
						stale.Lock(false)
						err := stale.Load(false, true)
						if cos.IsNotExist(err) {
							stale.Reset()
						}
						stale.Unlock(false)
						Expect(cos.IsNotExist(err)).To(BeTrue())
						Expect(stale.ObjName).To(Equal(objName)) // backend GET must use the original key
						Expect(stale.FQN).To(Equal(want.FQN))
						Expect(stale.IsFntl()).To(BeFalse())
						Expect(*stale).To(Equal(want))

						// Cold PUT finalization must recreate the shortened file and its original-name mapping.
						stale.Lock(true)
						wfqn := stale.GenFQN(fs.WorkCT, fs.WorkfileColdget)
						createTestFile(wfqn, testFileSize)
						stale.SetSize(int64(testFileSize))
						stale.SetAtimeUnix(time.Now().UnixNano())
						err = stale.RenameFinalize(wfqn)
						if err == nil {
							err = stale.PersistMain(false)
						}
						stale.Unlock(true)
						Expect(err).NotTo(HaveOccurred())
						Expect(stale.Load(false, false)).To(Succeed())
						Expect(stale.IsFntl()).To(BeTrue())
						Expect(stale.FQN).To(Equal(want.FQN))
						ofqn, _ := stale.GetCustomKey(cmn.OrigFntl)
						Expect(ofqn).To(Equal(long))
						Expect(stale.ObjName).To(Equal(objName))

						remover := &core.LOM{ObjName: objName}
						Expect(remover.InitCmnBck(&cloudBckA)).To(Succeed())
						remover.Lock(true)
						err = remover.Load(false, true)
						if err == nil {
							err = remover.RemoveObj()
						}
						remover.Unlock(true)
						Expect(err).NotTo(HaveOccurred())
					}
				})

				DescribeTable("should keep the original-name mapping when re-finalizing a loaded FNTL LOM", func(mode string) {
					objName := "absent-parent/" + strings.Repeat("y", 280)
					lom := &core.LOM{ObjName: objName}
					Expect(lom.InitCmnBck(&cloudBckA)).To(Succeed())
					mi := lom.Mountpath()
					ofqn := mi.MakePathFQN(&cloudBckA, fs.ObjCT, objName)
					physical := fs.ShortenFntl(ofqn)
					Expect(lom.FQN).To(Equal(mi.MakePathFQN(&cloudBckA, fs.ObjCT, physical)))
					manifest := mi.MakePathFQN(&cloudBckA, fs.ChunkMetaCT, physical)
					id := cos.GenUUID()
					Expect(lom.GenFQN(fs.ChunkMetaCT, id)).To(Equal(
						fs.CSM.Gen(objName, fs.ChunkMetaCT, &cloudBckA, mi, id)))

					// refill the same handle after a backend replaces custom metadata
					for i := range 2 {
						var err error
						lom.Lock(true)
						if i > 0 {
							Expect(lom.Load(false, true)).To(Succeed())
							Expect(lom.IsFntl()).To(BeTrue())
							lom.SetCustomMD(cos.StrKVs{cmn.ETag: "remote"})
						}
						lom.SetAtimeUnix(time.Now().UnixNano())
						switch {
						case mode == "chunked":
							var ufest *core.Ufest
							ufest, err = core.NewUfest("", lom, false)
							Expect(err).NotTo(HaveOccurred())
							for num := 1; num <= 2; num++ {
								chunk, e := ufest.NewChunk(num, lom)
								Expect(e).NotTo(HaveOccurred())
								createTestFile(chunk.Path(), testFileSize)
								Expect(ufest.Add(chunk, int64(testFileSize), int64(num))).To(Succeed())
							}
							err = lom.CompleteUfest(ufest, true /*locked*/)
						case mode == "streaming" && i > 0:
							fh, e := lom.Create()
							Expect(e).NotTo(HaveOccurred())
							_, e = fh.Write(make([]byte, testFileSize))
							Expect(fh.Close()).To(Succeed())
							Expect(e).NotTo(HaveOccurred())
							lom.SetSize(int64(testFileSize))
							err = lom.PersistMain(false)
						default:
							wfqn := lom.GenFQN(fs.WorkCT, fs.WorkfileColdget)
							createTestFile(wfqn, testFileSize)
							lom.SetSize(int64(testFileSize))
							if err = lom.RenameFinalize(wfqn); err == nil {
								err = lom.PersistMain(false)
							}
						}
						lom.Unlock(true)
						Expect(err).NotTo(HaveOccurred())

						Expect(lom.Load(false, false)).To(Succeed())
						v, _ := lom.GetCustomKey(cmn.OrigFntl)
						Expect(v).To(Equal(ofqn))
						Expect(lom.FQN).To(Equal(mi.MakePathFQN(&cloudBckA, fs.ObjCT, physical)))
						Expect(newBasicLom(lom.FQN).ObjName).To(Equal(objName))
						fresh := &core.LOM{ObjName: objName}
						Expect(fresh.InitCmnBck(&cloudBckA)).To(Succeed())
						Expect(fresh.FromFS()).To(Succeed())
						Expect(fresh.FQN).To(Equal(lom.FQN))
						if mode == "chunked" {
							Expect(manifest).To(BeARegularFile())
							Expect(lom.GenFQN(fs.ChunkMetaCT)).To(Equal(manifest))
						}
					}

					lom.Lock(true)
					err := lom.RemoveObj()
					lom.Unlock(true)
					Expect(err).NotTo(HaveOccurred())
				},
					Entry("monolithic", "monolithic"),
					Entry("chunked", "chunked"),
					Entry("streaming", "streaming"),
				)

				It("should relocate a chunked FNTL object under the destination mapping", func() {
					name := "dir/" + strings.Repeat("r", 280)
					dst := &core.LOM{ObjName: name}
					Expect(dst.InitCmnBck(&localBckA)).To(Succeed())
					ofqn := dst.Mountpath().MakePathFQN(&localBckA, fs.ObjCT, name)
					var src *core.LOM
					for _, mi := range fs.GetAvail() {
						Expect(mi.CreateMissingBckDirs(&localBckA)).To(Succeed())
						if mi.Path != dst.Mountpath().Path {
							src = newBasicLom(mi.MakePathFQN(&localBckA, fs.ObjCT, name))
						}
					}
					Expect(src).NotTo(BeNil())
					src.Lock(true)
					defer src.Unlock(true)
					src.SetAtimeUnix(time.Now().UnixNano())
					u, err := core.NewUfest("", src, false)
					Expect(err).NotTo(HaveOccurred())
					for num, data := range []string{"first", "second"} {
						chunk, err := u.NewChunk(num+1, src)
						Expect(err).NotTo(HaveOccurred())
						Expect(os.WriteFile(chunk.Path(), []byte(data), cos.PermRWR)).To(Succeed())
						Expect(u.Add(chunk, int64(len(data)), int64(num+1))).To(Succeed())
					}
					Expect(src.CompleteUfest(u, true)).To(Succeed())
					oldManifest := src.GenFQN(fs.ChunkMetaCT)
					moved, err := u.Relocate(dst.Mountpath(), nil)
					Expect(err).NotTo(HaveOccurred())
					Expect(moved.FQN).To(Equal(dst.FQN))
					Expect(moved.ObjName).To(Equal(name))
					moved.UncacheDel()

					Expect(dst.Load(false, true)).To(Succeed())
					Expect(dst.GetCustomMD()).To(HaveKeyWithValue(cmn.OrigFntl, ofqn))
					Expect(newBasicLom(dst.FQN).ObjName).To(Equal(name))
					reader, err := dst.Open()
					Expect(err).NotTo(HaveOccurred())
					data, err := io.ReadAll(reader)
					Expect(reader.Close()).To(Succeed())
					Expect(err).NotTo(HaveOccurred())
					Expect(string(data)).To(Equal("firstsecond"))
					Expect(src.FQN).NotTo(BeAnExistingFile())
					Expect(oldManifest).NotTo(BeAnExistingFile())
				})

				It("should preserve the original mountpath in a walked mirror's mapping", func() {
					name := strings.Repeat("m", 280)
					ofqn := mis[0].MakePathFQN(&localBckA, fs.ObjCT, name)
					fqn := mis[1].MakePathFQN(&localBckA, fs.ObjCT, fs.ShortenFntl(ofqn))
					lom := filePut(fqn, testFileSize)
					lom.SetCustomKey(cmn.OrigFntl, ofqn)
					Expect(persist(lom)).To(Succeed())

					lom = newBasicLom(fqn)
					lom.Lock(true)
					defer lom.Unlock(true)
					Expect(lom.Load(false, true)).To(Succeed())
					lom.SetCustomMD(nil)
					Expect(lom.PersistMain(false)).To(Succeed())
					Expect(lom.GetCustomMD()).To(HaveKeyWithValue(cmn.OrigFntl, ofqn))
					Expect(newBasicLom(fqn).ObjName).To(Equal(name))
				})

				It("should keep FNTL mappings local to each copy destination", func() {

					long := strings.Repeat("s", 280)
					src := &core.LOM{ObjName: long}
					Expect(src.InitCmnBck(&localBckA)).To(Succeed())
					Expect(src.Mountpath().CreateMissingBckDirs(src.Bucket())).To(Succeed())
					src.Lock(true)
					defer src.Unlock(true)
					fh, err := src.Create()
					Expect(err).NotTo(HaveOccurred())
					Expect(fh.Close()).To(Succeed())
					Expect(persist(src)).To(Succeed())

					for _, name := range []string{"short", "dir/" + long} {
						dst := &core.LOM{ObjName: name}
						Expect(dst.InitCmnBck(&localBckB)).To(Succeed())
						ofqn := dst.Mountpath().MakePathFQN(dst.Bucket(), fs.ObjCT, name)
						Expect(dst.Mountpath().CreateMissingBckDirs(dst.Bucket())).To(Succeed())
						dst.CopyAttrs(src, true)
						Expect(dst.GetCustomMD()).NotTo(HaveKey(cmn.OrigFntl))
						dst.Lock(true)
						err := src.CopyTo(dst, nil)
						dst.Unlock(true)
						Expect(err).NotTo(HaveOccurred())
						walked := newBasicLom(dst.FQN)
						Expect(walked.Load(false, false)).To(Succeed())
						Expect(walked.ObjName).To(Equal(name))
						if fs.IsFntl(name) {
							Expect(walked.GetCustomMD()).To(HaveKeyWithValue(cmn.OrigFntl, ofqn))
						} else {
							Expect(walked.IsFntl()).To(BeFalse())
							Expect(walked.GetCustomMD()).NotTo(HaveKey(cmn.OrigFntl))
						}
					}
				})

				long := "foldr/" + strings.Repeat("x", 280)
				DescribeTable("should give a walked FNTL LOM the identity of its original name",
					func(bck cmn.Bck, objName string, hashMismatch, takeover bool) {
						ofqn := mis[0].MakePathFQN(&bck, fs.ObjCT, objName)
						name := fs.ShortenFntl(ofqn)
						if hashMismatch {
							name = fs.ShortenFntl(ofqn + "x")
						}
						fqn := mis[0].MakePathFQN(&localBckA, fs.ObjCT, name)
						lom := filePut(fqn, testFileSize)
						lom.SetCustomKey(cmn.OrigFntl, ofqn)
						Expect(persist(lom)).To(Succeed())

						walked := newBasicLom(fqn)
						if takeover {
							Expect(walked.ObjName).To(Equal(objName))
							ct, err := core.NewCTFromFQN(fqn, core.T.Bowner())
							Expect(err).NotTo(HaveOccurred())
							var jogged core.LOM
							Expect(jogged.InitCT(ct)).To(Succeed())
							Expect(jogged.FQN).To(Equal(fqn))
							Expect(jogged.ObjName).To(Equal(objName))
							Expect(jogged.Uname()).To(Equal(walked.Uname()))
							Expect(jogged.Digest()).To(Equal(walked.Digest()))
						} else {
							Expect(walked.ObjName).To(Equal(name))
						}
					},
					Entry("matching", localBckA, long, false, true),
					Entry("hash mismatch", localBckA, long, true, false),
					Entry("other bucket", localBckB, long, false, false),
					Entry("name not too long", localBckA, "foldr/short", false, false),
				)

				It("should fill object with correct meta", func() {
					startTime := time.Now()
					time.Sleep(50 * time.Millisecond)
					lom1 := filePut(localFQN, testFileSize)
					lom2 := newBasicLom(localFQN)
					Expect(lom1.Persist()).NotTo(HaveOccurred())

					Expect(lom1.ValidateContentChecksum(false)).NotTo(HaveOccurred())
					Expect(lom1.Persist()).ToNot(HaveOccurred())

					Expect(lom2.Load(false, false)).ToNot(HaveOccurred()) // Calls `FromFS`.
					Expect(lom2.Checksum()).To(BeEquivalentTo(lom1.Checksum()))
					Expect(lom2.Version()).To(BeEquivalentTo(lom1.Version()))
					Expect(lom2.Lsize()).To(BeEquivalentTo(testFileSize))
					Expect(time.Unix(0, lom2.AtimeUnix()).After(startTime)).To(BeTrue())
				})
			})
		})

		Describe("Version", func() {
			testObject := "foldr/test-obj.ext"
			desiredVersion := "9001"
			localFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObject)

			It("should be able to get version", func() {
				lom := filePut(localFQN, 0)
				lom.SetVersion(desiredVersion)
				Expect(persist(lom)).NotTo(HaveOccurred())

				err := lom.Load(false, false)
				Expect(err).ToNot(HaveOccurred())
				Expect(lom.Version()).To(BeEquivalentTo(desiredVersion))
			})
		})

		Describe("CustomMD", func() {
			testObject := "foldr/test-obj.ext"
			localFQN := mis[0].MakePathFQN(&localBckA, fs.ObjCT, testObject)

			It("should correctly set and get custom metadata", func() {
				lom := filePut(localFQN, 0)
				lom.SetCustomMD(cos.StrKVs{
					cmn.SourceObjMD: apc.GCP,
					cmn.ETag:        "etag",
					cmn.CRC32CObjMD: "crc32",
				})
				value, exists := lom.GetCustomKey(cmn.SourceObjMD)
				Expect(exists).To(BeTrue())
				Expect(value).To(Equal(apc.GCP))
				_, exists = lom.GetCustomKey("unknown")
				Expect(exists).To(BeFalse())
			})
		})
	})

	Describe("copy object methods", func() {
		const (
			testObjectName = "foldr/test-obj.ext"
			testFileSize   = 101
			desiredVersion = "9002"
		)

		findMpath := func(objectName, bucket string, defaultLoc bool, ignoreFQNs ...string) string {
		OuterLoop:
			for _, mi := range mis {
				bck := cmn.Bck{Name: bucket, Provider: apc.AIS, Ns: cmn.NsGlobal}
				fqn := mi.MakePathFQN(&bck, fs.ObjCT, objectName)
				for _, ignoreFQN := range ignoreFQNs {
					if fqn == ignoreFQN {
						continue OuterLoop
					}
				}

				var parsed fs.ParsedFQN
				hrw, _ := core.ResolveFQN(fqn, &parsed)
				if defaultLoc && hrw == fqn {
					return fqn
				} else if !defaultLoc && hrw != fqn {
					return fqn
				}
			}
			cos.Assert(false)
			return ""
		}

		mirrorFQNs := []string{
			// Bucket with redundancy
			findMpath(testObjectName, bucketLocalC, true /*defaultLoc*/),
			findMpath(testObjectName, bucketLocalC, false /*defaultLoc*/),
		}
		// Add another mirrorFQN but it must be different than the second one.
		mirrorFQNs = append(
			mirrorFQNs,
			findMpath(testObjectName, bucketLocalC, false /*defaultLoc*/, mirrorFQNs[1]),
		)
		// Object with different name as default one.
		renamedObjFQN := findMpath("other.txt", bucketLocalC, true /*defaultLoc*/)

		copyFQNs := []string{
			// Bucket with no redundancy
			findMpath(testObjectName, bucketLocalB, true /*defaultLoc*/),
			findMpath(testObjectName, bucketLocalB, false /*defaultLoc*/),
		}

		prepareLOM := func(fqn string) (lom *core.LOM) {
			// Prepares a basic lom with a copy
			createTestFile(fqn, testFileSize)
			lom = &core.LOM{}
			err := lom.InitFQN(fqn, nil)

			lom.SetSize(int64(testFileSize))
			lom.SetVersion(desiredVersion)
			Expect(persist(lom)).NotTo(HaveOccurred())
			lom.UncacheUnless()
			Expect(err).NotTo(HaveOccurred())
			err = lom.Load(false, false)
			Expect(err).NotTo(HaveOccurred())
			Expect(lom.ValidateContentChecksum(false)).NotTo(HaveOccurred())
			return
		}

		prepareCopy := func(lom *core.LOM, fqn string, locked ...bool) (dst *core.LOM) {
			var (
				err error
				bck = lom.Bck()
			)
			if len(locked) == 0 {
				lom.Lock(true)
				defer lom.Unlock(true)
			}
			dst = newBasicLom(fqn)
			if dst.Uname() != lom.Uname() {
				dst.Lock(true)
				defer dst.Unlock(true)
			}
			err = lom.CopyTo(dst, make([]byte, testFileSize))
			Expect(err).ShouldNot(HaveOccurred())
			Expect(dst.FQN).To(BeARegularFile())
			Expect(dst.Lsize(true)).To(BeEquivalentTo(testFileSize))

			hrwLom := &core.LOM{ObjName: lom.ObjName}
			Expect(hrwLom.InitBck(bck)).NotTo(HaveOccurred())
			hrwLom.UncacheUnless()

			// Reload copy, to make sure it is fresh
			dst = newBasicLom(dst.FQN)
			Expect(dst.Load(false, true)).NotTo(HaveOccurred())
			lck := dst.IsLocked() > apc.LockNone
			Expect(dst.ValidateContentChecksum(lck)).NotTo(HaveOccurred())
			hrwLom.UncacheUnless()
			return
		}

		checkCopies := func(defaultLOM *core.LOM, copiesFQNs ...string) {
			expectedHash := getTestFileHash(defaultLOM.FQN)

			for _, copyFQN := range copiesFQNs {
				copyLOM := newBasicLom(copyFQN)
				Expect(copyLOM.Load(false, true)).NotTo(HaveOccurred())

				_, cksumValue := copyLOM.Checksum().Get()
				Expect(cksumValue).To(Equal(expectedHash))
				Expect(copyLOM.Version()).To(Equal(desiredVersion))
				Expect(copyLOM.Lsize(true)).To(BeEquivalentTo(testFileSize))

				Expect(copyLOM.IsCopy()).To(Equal(copyFQN != defaultLOM.FQN))
				Expect(copyLOM.HasCopies()).To(BeTrue())
				Expect(copyLOM.NumCopies()).To(Equal(len(copiesFQNs)))
				for _, cfqn := range copiesFQNs {
					Expect(copyLOM.GetCopies()).To(HaveKey(cfqn))
				}

				// Check that the content of the copy is correct.
				copyObjHash := getTestFileHash(copyFQN)
				Expect(copyObjHash).To(BeEquivalentTo(expectedHash))
			}
		}

		Describe("CopyObject", func() {
			It("should successfully copy the object", func() {
				lom := prepareLOM(copyFQNs[0])
				copyLOM := prepareCopy(lom, copyFQNs[1])
				expectedHash := getTestFileHash(lom.FQN)

				lom.Lock(false)
				defer lom.Unlock(false)
				// Check that no copies were added to metadata
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeFalse())
				Expect(lom.NumCopies()).To(Equal(1))
				Expect(lom.GetCopies()).To(BeNil())

				// Check copy created
				Expect(copyLOM.FQN).NotTo(Equal(lom.FQN))
				_, cksumValue := copyLOM.Checksum().Get()
				Expect(cksumValue).To(Equal(expectedHash))
				Expect(copyLOM.Version()).To(Equal(desiredVersion))
				Expect(copyLOM.Lsize(true)).To(BeEquivalentTo(testFileSize))
				Expect(copyLOM.IsCopy()).To(BeFalse())
				Expect(copyLOM.HasCopies()).To(BeFalse())
				Expect(copyLOM.NumCopies()).To(Equal(1))
				Expect(copyLOM.GetCopies()).To(BeNil())

				// Check copy contents are correct
				copyObjHash := getTestFileHash(copyFQNs[1])
				Expect(copyObjHash).To(BeEquivalentTo(expectedHash))
			})

			It("should successfully copy the object in case it is mirror copy", func() {
				lom := prepareLOM(mirrorFQNs[0])
				copyLOM := prepareCopy(lom, mirrorFQNs[1])
				expectedHash := getTestFileHash(lom.FQN)

				// Check that copies were added to metadata
				lom.Lock(false)
				defer lom.Unlock(false)
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(2))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1])))

				// Check copy created
				Expect(copyLOM.FQN).NotTo(Equal(lom.FQN))
				_, cksumValue := copyLOM.Checksum().Get()
				Expect(cksumValue).To(Equal(expectedHash))
				Expect(copyLOM.Version()).To(Equal(desiredVersion))
				Expect(copyLOM.Lsize(true)).To(BeEquivalentTo(testFileSize))

				Expect(copyLOM.IsCopy()).To(BeTrue())
				Expect(copyLOM.HasCopies()).To(BeTrue())
				Expect(copyLOM.NumCopies()).To(Equal(lom.NumCopies()))
				Expect(copyLOM.GetCopies()).To(Equal(lom.GetCopies()))

				// Check that the content of the copy is correct.
				copyObjHash := getTestFileHash(mirrorFQNs[1])
				Expect(copyObjHash).To(BeEquivalentTo(expectedHash))
			})

			It("should successfully copy the object and update metadata for other copies", func() {
				lom := prepareLOM(mirrorFQNs[0])
				lom.Lock(true)
				defer lom.Unlock(true)
				_ = prepareCopy(lom, mirrorFQNs[1], true)
				_ = prepareCopy(lom, mirrorFQNs[2], true)

				// Check that copies were added to metadata.
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(3))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1]), HaveKey(mirrorFQNs[2])))

				// Check metadata of created copies (it also checks default object).
				checkCopies(lom, mirrorFQNs[0], mirrorFQNs[1], mirrorFQNs[2])
			})

			It("should check for missing copies during `syncMetaWithCopies`", func() {
				lom := prepareLOM(mirrorFQNs[0])
				lom.Lock(true)
				defer lom.Unlock(true)
				_ = prepareCopy(lom, mirrorFQNs[1], true)

				// Check that copies were added to metadata.
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(2))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1])))

				// Make one copy disappear.
				cos.RemoveFile(mirrorFQNs[1])

				// Prepare another one (to trigger `syncMetaWithCopies`).
				_ = prepareCopy(lom, mirrorFQNs[2], true)

				// Check metadata of left copies (it also checks default object).
				checkCopies(lom, mirrorFQNs[0], mirrorFQNs[2])
			})

			It("should copy object without adding it to copies if dst bucket does not support mirroring", func() {
				lom := prepareLOM(mirrorFQNs[0])
				_ = prepareCopy(lom, mirrorFQNs[1])
				nonMirroredLOM := prepareCopy(lom, copyFQNs[0])
				expectedHash := getTestFileHash(lom.FQN)

				// Check that copies were added to metadata.
				lom.Lock(false)
				defer lom.Unlock(false)
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(2))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1])))

				// Check that nothing has changed in the src.
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(2))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1])))

				// Check destination lom.
				nonMirroredLOM.Lock(false)
				defer nonMirroredLOM.Unlock(false)
				Expect(nonMirroredLOM.FQN).NotTo(Equal(lom.FQN))
				_, cksumValue := nonMirroredLOM.Checksum().Get()
				Expect(cksumValue).To(Equal(expectedHash))
				Expect(nonMirroredLOM.Version()).To(Equal("1"))
				Expect(nonMirroredLOM.Lsize(true)).To(BeEquivalentTo(testFileSize))

				Expect(nonMirroredLOM.IsCopy()).To(BeFalse())
				Expect(nonMirroredLOM.HasCopies()).To(BeFalse())
				Expect(nonMirroredLOM.NumCopies()).To(Equal(1))
				Expect(nonMirroredLOM.GetCopies()).To(BeNil())

				// Check that the content of the copy is correct.
				copyObjHash := getTestFileHash(nonMirroredLOM.FQN)
				Expect(copyObjHash).To(BeEquivalentTo(expectedHash))
			})

			// This test case can happen when we rename object to some different name.
			It("should not count object as mirror/copy if new object has different name", func() {
				lom := prepareLOM(mirrorFQNs[0])
				copyLOM := prepareCopy(lom, renamedObjFQN)
				expectedHash := getTestFileHash(lom.FQN)

				// Check that no copies were added to metadata.
				lom.Lock(false)
				defer lom.Unlock(false)
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.IsHRW()).To(BeTrue())
				Expect(lom.HasCopies()).To(BeFalse())
				Expect(lom.NumCopies()).To(Equal(1))
				Expect(lom.GetCopies()).To(BeNil())

				// Check copy created.
				copyLOM.Lock(false)
				defer copyLOM.Unlock(false)
				Expect(copyLOM.FQN).NotTo(Equal(lom.FQN))
				_, cksumValue := copyLOM.Checksum().Get()
				Expect(cksumValue).To(Equal(expectedHash))
				Expect(copyLOM.Version()).To(Equal(desiredVersion)) // TODO: ???
				Expect(copyLOM.Lsize(true)).To(BeEquivalentTo(testFileSize))
				Expect(copyLOM.IsHRW()).To(BeTrue())
				Expect(copyLOM.IsCopy()).To(BeFalse())
				Expect(copyLOM.HasCopies()).To(BeFalse())
				Expect(copyLOM.NumCopies()).To(Equal(1))
				Expect(copyLOM.GetCopies()).To(BeNil())
			})

			// This test case can happen when user adds new mountpath and all existing
			// copies become non-HRW and now we need to create a HRW object.
			It("should copy object if mirroring the non-HRW object to HRW object", func() {
				copyLOM := prepareLOM(mirrorFQNs[1])
				// Recreate main/HRW object from the copy.
				lom := prepareCopy(copyLOM, mirrorFQNs[0])

				// Check that HRW object was created correctly.
				lom.Lock(false)
				defer lom.Unlock(false)
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(2))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1])))
				Expect(lom.Version()).To(Equal(desiredVersion))
				Expect(lom.Lsize(true)).To(BeEquivalentTo(testFileSize))

				// Check that copy from which HRW object was created is also updated.
				Expect(copyLOM.FQN).NotTo(Equal(lom.FQN))
				Expect(copyLOM.Version()).To(Equal(desiredVersion))
				Expect(copyLOM.Lsize(true)).To(BeEquivalentTo(testFileSize))
				Expect(copyLOM.IsCopy()).To(BeTrue())
				Expect(copyLOM.HasCopies()).To(BeTrue())
				Expect(copyLOM.NumCopies()).To(Equal(lom.NumCopies()))
				Expect(copyLOM.GetCopies()).To(Equal(lom.GetCopies()))
			})

			It("should preserve destination when copying a later source chunk fails", func() {
				lom := prepareLOMChunked(copyFQNs[0], 3)
				dst := prepareLOM(copyFQNs[0] + "-failed-copy")
				prevHash := getTestFileHash(dst.FQN)

				lom.Lock(false)
				defer lom.Unlock(false)
				dst.Lock(true)
				defer dst.Unlock(true)

				u, err := core.NewUfest("", lom, true)
				Expect(err).NotTo(HaveOccurred())
				Expect(u.LoadCompleted(lom)).To(Succeed())
				chunk, err := u.GetChunk(3)
				Expect(err).NotTo(HaveOccurred())
				Expect(os.Remove(chunk.Path())).To(Succeed())

				// Chunk #1 is readable, but the copy cannot complete.
				err = lom.CopyTo(dst, make([]byte, 32*cos.KiB))
				Expect(err).To(MatchError(ContainSubstring(chunk.Path())))
				Expect(getTestFileHash(dst.FQN)).To(Equal(prevHash))
			})

			It("should successfully copy chunked object with all chunks", func() {
				lom := prepareLOMChunked(copyFQNs[0], 3)

				// Custom copy for chunked objects (prepareCopy expects testFileSize)
				lom.Lock(true)
				defer lom.Unlock(true)
				copyLOM := newBasicLom(copyFQNs[1])
				err := lom.CopyTo(copyLOM, make([]byte, 32*cos.KiB))
				Expect(err).ShouldNot(HaveOccurred())
				Expect(copyLOM.FQN).To(BeARegularFile())

				// Reload copy to ensure fresh state
				copyLOM = newBasicLom(copyLOM.FQN)
				Expect(copyLOM.Load(false, true)).NotTo(HaveOccurred())

				// Verify both source and destination are chunked
				Expect(lom.IsChunked()).To(BeTrue())
				Expect(copyLOM.IsChunked()).To(BeTrue())

				// Verify destination has same number of chunks
				srcUfest, err := core.NewUfest("", lom, true)
				Expect(err).NotTo(HaveOccurred())
				Expect(srcUfest.LoadCompleted(lom)).NotTo(HaveOccurred())

				dstUfest, err := core.NewUfest("", copyLOM, true)
				Expect(err).NotTo(HaveOccurred())
				Expect(dstUfest.LoadCompleted(copyLOM)).NotTo(HaveOccurred())

				Expect(srcUfest.Count()).To(Equal(dstUfest.Count()))

				// Verify all chunks exist and have correct content
				for i := 1; i <= srcUfest.Count(); i++ {
					srcChunk, err := srcUfest.GetChunk(i)
					Expect(err).NotTo(HaveOccurred())
					dstChunk, err := dstUfest.GetChunk(i)
					Expect(err).NotTo(HaveOccurred())
					Expect(srcChunk).NotTo(BeNil())
					Expect(dstChunk).NotTo(BeNil())

					// Check chunk files exist
					Expect(srcChunk.Path()).To(BeARegularFile())
					Expect(dstChunk.Path()).To(BeARegularFile())

					// Verify chunk content is identical
					srcHash := getTestFileHash(srcChunk.Path())
					dstHash := getTestFileHash(dstChunk.Path())
					Expect(srcHash).To(Equal(dstHash))
				}

				// Final validation: Compare full object content using lom.Open() readers
				srcReader, err := lom.Open()
				Expect(err).NotTo(HaveOccurred())
				defer srcReader.Close()

				dstReader, err := copyLOM.Open()
				Expect(err).NotTo(HaveOccurred())
				defer dstReader.Close()

				// Read and compare entire content
				srcContent, err := io.ReadAll(srcReader)
				Expect(err).NotTo(HaveOccurred())
				dstContent, err := io.ReadAll(dstReader)
				Expect(err).NotTo(HaveOccurred())

				Expect(len(srcContent)).To(Equal(len(dstContent)))
				Expect(srcContent).To(Equal(dstContent))
			})
		})

		Describe("DelCopies", func() {
			It("should delete mirrored copy", func() {
				lom := prepareLOM(mirrorFQNs[0])
				_ = prepareCopy(lom, mirrorFQNs[1])

				// Check that no copies were added to metadata.
				lom.Lock(false)
				defer lom.Unlock(false)
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(2))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1])))

				// Delete copy and check if it's gone.
				Expect(lom.DelCopies(mirrorFQNs[1])).ToNot(HaveOccurred())
				Expect(persist(lom)).ToNot(HaveOccurred())
				Expect(mirrorFQNs[1]).NotTo(BeAnExistingFile())

				// Reload default object and check if the lom was correctly updated.
				lom = newBasicLom(mirrorFQNs[0])
				Expect(lom.Load(false, true)).ToNot(HaveOccurred())
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeFalse())
				Expect(lom.NumCopies()).To(Equal(1))
				Expect(lom.GetCopies()).To(BeNil())
			})

			It("should delete mirrored copy and update other copies", func() {
				lom := prepareLOM(mirrorFQNs[0])
				_ = prepareCopy(lom, mirrorFQNs[1])
				_ = prepareCopy(lom, mirrorFQNs[2])
				expectedHash := getTestFileHash(lom.FQN)

				// Check that copies were added to metadata.
				lom.Lock(true)
				defer lom.Unlock(true)
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(3))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1]), HaveKey(mirrorFQNs[2])))

				// Delete copy and check if it's gone.
				Expect(lom.DelCopies(mirrorFQNs[1])).ToNot(HaveOccurred())
				Expect(persist(lom)).ToNot(HaveOccurred())
				Expect(mirrorFQNs[1]).NotTo(BeAnExistingFile())

				// Reload default object and check if the lom was correctly updated.
				lom = newBasicLom(mirrorFQNs[0])
				Expect(lom.Load(false, true)).ToNot(HaveOccurred())
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(2))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[2])))

				// Check that left copy was correctly updated.
				copyLOM := newBasicLom(mirrorFQNs[2])
				Expect(copyLOM.Load(false, true)).NotTo(HaveOccurred())
				_, cksumValue := copyLOM.Checksum().Get()
				Expect(cksumValue).To(Equal(expectedHash))
				Expect(copyLOM.Version()).To(Equal(desiredVersion))
				Expect(copyLOM.Lsize()).To(BeEquivalentTo(testFileSize))

				Expect(copyLOM.IsCopy()).To(BeTrue())
				Expect(copyLOM.HasCopies()).To(BeTrue())
				Expect(copyLOM.NumCopies()).To(Equal(lom.NumCopies()))
				Expect(copyLOM.GetCopies()).To(Equal(lom.GetCopies()))
			})
		})

		Describe("DelAllCopies", func() {
			It("should be able to delete all copies", func() {
				lom := prepareLOM(mirrorFQNs[0])
				_ = prepareCopy(lom, mirrorFQNs[1])
				_ = prepareCopy(lom, mirrorFQNs[2])

				// Sanity check for default object.
				lom.Lock(false)
				defer lom.Unlock(false)
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeTrue())
				Expect(lom.NumCopies()).To(Equal(3))
				Expect(lom.GetCopies()).To(And(HaveKey(mirrorFQNs[0]), HaveKey(mirrorFQNs[1]), HaveKey(mirrorFQNs[2])))

				// Delete all copies and check if they are gone.
				Expect(lom.DelAllCopies()).NotTo(HaveOccurred())
				Expect(persist(lom)).ToNot(HaveOccurred())
				Expect(mirrorFQNs[1]).NotTo(BeAnExistingFile())
				Expect(mirrorFQNs[2]).NotTo(BeAnExistingFile())

				// Reload default object and see if the lom was correctly updated.
				lom = newBasicLom(mirrorFQNs[0])
				Expect(lom.Load(false, true)).ToNot(HaveOccurred())
				Expect(lom.IsCopy()).To(BeFalse())
				Expect(lom.HasCopies()).To(BeFalse())
				Expect(lom.NumCopies()).To(Equal(1))
				Expect(lom.GetCopies()).To(BeNil())
			})
		})
	})

	Describe("local and cloud bucket with the same name", func() {
		It("should have different fqn", func() {
			testObject := "foldr/test-obj.ext"
			localSameBck := cmn.Bck{Name: sameBucketName, Provider: apc.AIS, Ns: cmn.NsGlobal}
			cloudSameBck := cmn.Bck{Name: sameBucketName, Provider: apc.AWS, Ns: cmn.NsGlobal}
			desiredLocalFQN := mis[0].MakePathFQN(&localSameBck, fs.ObjCT, testObject)
			desiredCloudFQN := mis[0].MakePathFQN(&cloudSameBck, fs.ObjCT, testObject)

			fs.Disable(mpaths[1]) // Ensure that it matches desiredCloudFQN
			fs.Disable(mpaths[2]) // ditto

			lomLocal := &core.LOM{ObjName: testObject}
			err := lomLocal.InitCmnBck(&cmn.Bck{Name: sameBucketName, Provider: apc.AIS})
			Expect(err).NotTo(HaveOccurred())
			err = lomLocal.Load(false, false)
			Expect(cos.IsNotExist(err)).To(BeTrue())
			Expect(lomLocal.FQN).To(Equal(desiredLocalFQN))
			uname := lomLocal.Bck().MakeUname(testObject)
			Expect(lomLocal.Uname()).To(Equal(cos.UnsafeS(uname)))
			Expect(lomLocal.Bck().Provider).To(Equal(apc.AIS))
			Expect(lomLocal.Mountpath().Path).To(Equal(mpaths[0]))
			expectEqualBck(lomLocal.Bucket(), &localSameBck)
			Expect(lomLocal.ObjName).To(Equal(testObject))

			lomCloud := &core.LOM{ObjName: testObject}
			err = lomCloud.InitBck(&meta.Bck{Name: sameBucketName, Provider: apc.AWS})
			Expect(err).NotTo(HaveOccurred())
			err = lomCloud.Load(false, false)
			Expect(cos.IsNotExist(err)).To(BeTrue())
			Expect(lomCloud.FQN).To(Equal(desiredCloudFQN))

			uname = lomCloud.Bck().MakeUname(testObject)
			Expect(lomCloud.Uname()).To(Equal(cos.UnsafeS(uname)))
			Expect(lomCloud.Bck().Provider).To(Equal(apc.AWS))
			Expect(lomCloud.Mountpath().Path).To(Equal(mpaths[0]))
			expectEqualBck(lomCloud.Bucket(), &cloudSameBck)
			Expect(lomCloud.ObjName).To(Equal(testObject))

			fs.Enable(mpaths[1])
			fs.Enable(mpaths[2])
		})
	})
})

//
// HELPERS
//

// needs to be called inside of gomega scope like Describe/It
func newBasicLom(fqn string, size ...int64) *core.LOM {
	lom := &core.LOM{}
	err := lom.InitFQN(fqn, nil)
	Expect(err).NotTo(HaveOccurred())

	if len(size) > 0 {
		lom.SetSize(size[0])
	}
	return lom
}

func filePut(fqn string, size int) *core.LOM {
	createTestFile(fqn, size)
	lom := newBasicLom(fqn)
	lom.SetSize(int64(size))
	lom.IncVersion()
	Expect(persist(lom)).NotTo(HaveOccurred())
	lom.UncacheUnless()
	return lom
}

func createTestFile(fqn string, size int) {
	_ = os.Remove(fqn)
	testFile, err := cos.CreateFile(fqn)
	Expect(err).ShouldNot(HaveOccurred())

	if size > 0 {
		reader, _ := readers.New(&readers.Arg{
			Type:      readers.Rand,
			Size:      int64(size),
			CksumType: cos.ChecksumNone,
		})
		defer reader.Close()
		_, err := io.Copy(testFile, reader)
		_ = testFile.Close()

		Expect(err).ShouldNot(HaveOccurred())
	}
}

func createTestChunk(fqn string, size int, xxhash io.Writer) {
	_ = os.Remove(fqn)
	testFile, err := cos.CreateFile(fqn)
	Expect(err).ShouldNot(HaveOccurred())

	if size > 0 {
		mw := cos.IniWriterMulti(testFile, xxhash)
		reader, _ := readers.New(&readers.Arg{
			Type:      readers.Rand,
			Size:      int64(size),
			CksumType: cos.ChecksumNone,
		})
		defer reader.Close()
		_, err := io.Copy(mw, reader)
		_ = testFile.Close()

		Expect(err).ShouldNot(HaveOccurred())
	} else {
		_ = testFile.Close()
	}
}

func getTestFileHash(fqn string) (hash string) {
	reader, _ := os.Open(fqn)
	_, cksum, err := cos.ChecksumReader(reader, cos.ChecksumOneXxh)
	Expect(err).NotTo(HaveOccurred())
	hash = cksum.Value()
	reader.Close()
	return
}

func expectEqualBck(left, right *cmn.Bck) {
	p := right.Props
	right.Props = left.Props
	_ = Expect(left).To(Equal(right))
	right.Props = p
}

func persist(lom *core.LOM) error {
	if lom.AtimeUnix() == 0 {
		lom.SetAtimeUnix(time.Now().UnixNano())
	}
	return lom.Persist()
}

// prepareLOMChunked creates a chunked LOM with specified number of chunks
func prepareLOMChunked(fqn string, numChunks int) *core.LOM {
	const (
		chunkSize      = 32 * cos.KiB
		chunkedVersion = "test_chunked_v1"
	)

	// Create the main LOM and main object file
	lom := &core.LOM{}
	err := lom.InitFQN(fqn, nil)
	Expect(err).NotTo(HaveOccurred())

	totalSize := int64(numChunks * chunkSize)
	lom.SetSize(totalSize)
	lom.SetVersion(chunkedVersion)

	// Create main object file (combination of all chunks)
	createTestFile(lom.FQN, int(totalSize))

	// Create Ufest for chunked upload
	ufest, err := core.NewUfest("", lom, false)
	Expect(err).NotTo(HaveOccurred())

	// Create chunks
	for i := 1; i <= numChunks; i++ {
		chunk, err := ufest.NewChunk(i, lom)
		Expect(err).NotTo(HaveOccurred())

		createTestFile(chunk.Path(), chunkSize)

		err = ufest.Add(chunk, int64(chunkSize), int64(i))
		Expect(err).NotTo(HaveOccurred())
	}

	// Complete the Ufest - this handles chunked flag setting and persistence internally
	err = lom.CompleteUfest(ufest, false)
	Expect(err).NotTo(HaveOccurred())

	// Reload to ensure fresh state and verify chunked flag
	lom.UncacheUnless()
	Expect(lom.Load(false, false)).NotTo(HaveOccurred())
	Expect(lom.IsChunked()).To(BeTrue()) // Verify chunked flag is set
	return lom
}
