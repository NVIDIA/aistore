// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"bytes"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"sync"
	"testing"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

func propsStats(t *testing.T, proxyURL string) (objChanged, bytesChanged int64) {
	cstats := tools.GetClusterStats(t, proxyURL)
	objChanged = 0
	bytesChanged = 0

	for _, v := range cstats.Target {
		objChanged += tools.GetNamedStatsVal(v, stats.VerChangeCount)
		bytesChanged += tools.GetNamedStatsVal(v, stats.VerChangeSize)
	}
	return
}

func propsUpdateObjects(t *testing.T, proxyURL string, bck cmn.Bck, oldVersions map[string]string,
	msg *apc.LsoMsg, versionEnabled bool, cksumType string) (newVersions map[string]string) {
	newVersions = make(map[string]string, len(oldVersions))
	tlog.Logln("Updating...")
	r, err := readers.New(&readers.Arg{Type: readers.Rand, Size: int64(fileSize), CksumType: cksumType})
	if err != nil {
		t.Fatalf("Failed to create reader: %v", err)
	}
	baseParams := tools.BaseAPIParams(proxyURL)
	for fname := range oldVersions {
		putArgs := api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    fname,
			Cksum:      r.Cksum(),
			Reader:     r,
		}
		_, err = api.PutObject(&putArgs)
		if err != nil {
			t.Errorf("Failed to PUT new data to object %s: %v", bck.Cname(fname), err)
		}
	}

	reslist := testListObjects(t, proxyURL, bck, msg)
	tassert.Errorf(t, len(oldVersions) == len(reslist.Entries), "len(oldVersions) %d != %d len(reslist.Entries)",
		len(oldVersions), len(reslist.Entries))

	var (
		ver string
		ok  bool
	)
	for _, m := range reslist.Entries {
		if ver, ok = oldVersions[m.Name]; !ok {
			continue
		}
		newVersions[m.Name] = m.Version

		if !m.IsPresent() && bck.IsRemote() {
			t.Errorf("%s: not marked as cached one", bck.Cname(m.Name))
		}
		if !versionEnabled {
			continue
		}
		if ver == m.Version {
			t.Fatalf("%s: version was expected to update", bck.Cname(m.Name))
		} else if m.Version == "" {
			t.Fatalf("%s: version is empty", bck.Cname(m.Name))
		}
	}
	tlog.Logfln("All %d object versions updated", len(reslist.Entries))

	return
}

func propsReadObjects(t *testing.T, proxyURL string, bck cmn.Bck, lst map[string]string) {
	versChanged, bytesChanged := propsStats(t, proxyURL)
	baseParams := tools.BaseAPIParams(proxyURL)
	for objName := range lst {
		_, err := api.GetObject(baseParams, bck, objName, nil)
		if err != nil {
			t.Errorf("Failed to GET %s: %v", bck.Cname(objName), err)
			continue
		}
	}
	versChangedFinal, bytesChangedFinal := propsStats(t, proxyURL)
	if versChangedFinal-versChanged > 0 {
		tlog.Logfln("Versions changed: %d (%s)", versChangedFinal-versChanged, cos.IEC(bytesChangedFinal-bytesChanged, 1))
	}
	if versChanged != versChangedFinal || bytesChanged != bytesChangedFinal {
		t.Fatalf("All objects must be retrieved from the cache but cold get happened: %d times (%d bytes)",
			versChangedFinal-versChanged, bytesChangedFinal-bytesChanged)
	}
}

func propsEvict(t *testing.T, proxyURL string, bck cmn.Bck, objMap map[string]string, msg *apc.LsoMsg, versionEnabled bool) {
	// generate object list to evict 1/3rd of all objects - random selection
	toEvict := len(objMap) / 3
	if toEvict == 0 {
		toEvict = 1
	}
	toEvictList := make([]string, 0, toEvict)
	evictMap := make(map[string]bool, toEvict)
	tlog.Logfln("Evicting %v objects:", toEvict)

	for fname := range objMap {
		evictMap[fname] = true
		toEvictList = append(toEvictList, fname)
		tlog.Logfln("    %s", bck.Cname(fname))
		if len(toEvictList) >= toEvict {
			break
		}
	}

	baseParams := tools.BaseAPIParams(proxyURL)
	evdMsg := &apc.EvdMsg{ListRange: apc.ListRange{ObjNames: toEvictList}}
	xid, err := api.EvictMultiObj(baseParams, bck, evdMsg)
	if err != nil {
		t.Errorf("Failed to evict objects: %v\n", err)
	}
	args := xact.ArgsMsg{ID: xid, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	tlog.Logfln("Reading object list...")

	// read a new object list and check that evicted objects do not have atime and cached==false
	// version must be the same
	reslist := testListObjects(t, proxyURL, bck, msg)
	if reslist == nil {
		return
	}

	for _, m := range reslist.Entries {
		oldVersion, ok := objMap[m.Name]
		if !ok {
			continue
		}
		tlog.Logfln("%s: fl [%d], cached [%t], atime [%v], version [%s]", bck.Cname(m.Name), m.Flags, m.IsPresent(), m.Atime, m.Version)

		// e.g. misplaced replica
		if !m.IsStatusOK() {
			continue
		}

		if _, wasEvicted := evictMap[m.Name]; wasEvicted {
			if m.Atime != "" {
				t.Errorf("Evicted %s still has atime %q", bck.Cname(m.Name), m.Atime)
			}
			if m.IsPresent() {
				t.Errorf("Evicted %s is still marked as _cached_", bck.Cname(m.Name))
			}
		}

		if !versionEnabled {
			continue
		}

		if m.Version == "" {
			t.Errorf("%s: version is empty", bck.Cname(m.Name))
		} else if m.Version != oldVersion {
			t.Errorf("%s: version has changed from %s to %s", bck.Cname(m.Name), oldVersion, m.Version)
		}
	}
}

func propsRecacheObjects(t *testing.T, proxyURL string, bck cmn.Bck, objs map[string]string, msg *apc.LsoMsg, versionEnabled bool) {
	tlog.Logfln("Reading...")
	propsReadObjects(t, proxyURL, bck, objs)

	tlog.Logfln("Listing objects...")
	reslist := testListObjects(t, proxyURL, bck, msg)
	tassert.Fatalf(t, reslist != nil && len(reslist.Entries) > 0, "Unexpected: no objects in the bucket %s", bck.String())

	var (
		version string
		ok      bool
	)
	tlog.Logfln("Checking object properties...")
	for _, m := range reslist.Entries {
		if version, ok = objs[m.Name]; !ok {
			continue
		}
		if !m.IsPresent() {
			t.Errorf("%s: not marked as cached one", bck.Cname(m.Name))
		}
		if m.Atime == "" {
			t.Errorf("%s: access time is empty", bck.Cname(m.Name))
		}
		if !versionEnabled {
			continue
		}
		if m.Version == "" {
			t.Errorf("Failed to read %s version", bck.Cname(m.Name))
		} else if version != m.Version {
			t.Errorf("%s versions mismatch: expected [%s], have[%s]", bck.Cname(m.Name), version, m.Version)
		}
	}
}

func propsRebalance(t *testing.T, proxyURL string, bck cmn.Bck, objects map[string]string, msg *apc.LsoMsg,
	versionEnabled bool, cksumType string) {
	baseParams := tools.BaseAPIParams(proxyURL)
	propsCleanupObjects(t, proxyURL, bck, objects)

	smap := tools.GetClusterMap(t, proxyURL)
	origActiveTargetCnt := smap.CountActiveTs()
	if origActiveTargetCnt < 2 {
		t.Skipf("Only %d targets found, need at least 2", origActiveTargetCnt)
	}

	removeTarget, _ := smap.GetRandTarget()

	args := &apc.ActValRmNode{DaemonID: removeTarget.ID(), SkipRebalance: true}
	_, err := tools.StartMaintenance(baseParams, args)
	tassert.CheckFatal(t, err)
	smap, err = tools.WaitForClusterState(
		proxyURL,
		"target removed",
		smap.Version,
		smap.CountActivePs(),
		smap.CountActiveTs()-1,
	)
	tassert.CheckFatal(t, err)

	// rewrite objects and compare versions - they should change
	newobjs := propsUpdateObjects(t, proxyURL, bck, objects, msg, versionEnabled, cksumType)

	args = &apc.ActValRmNode{DaemonID: removeTarget.ID()}
	rebID, err := tools.StopMaintenance(baseParams, args)
	tassert.CheckFatal(t, err)
	_, err = tools.WaitForClusterState(
		proxyURL,
		"target joined",
		smap.Version,
		smap.CountActivePs(),
		smap.CountActiveTs()+1,
	)
	tassert.CheckFatal(t, err)
	tools.WaitForRebalanceByID(t, baseParams, rebID)

	tlog.Logfln("Listing objects...")
	reslist := testListObjects(t, proxyURL, bck, msg)
	tassert.Fatalf(t, reslist != nil && len(reslist.Entries) > 0, "Unexpected: no objects in the bucket %s", bck.String())

	var (
		version  string
		ok       bool
		objFound int
	)
	tlog.Logfln("Checking object properties...")
	for _, m := range reslist.Entries {
		if version, ok = newobjs[m.Name]; !ok {
			continue
		}
		if !m.IsStatusOK() {
			continue
		}
		objFound++
		if !m.IsPresent() && bck.IsRemote() {
			t.Errorf("%s: not marked as cached one", bck.Cname(m.Name))
		}
		if m.Atime == "" {
			t.Errorf("%s: access time is empty", bck.Cname(m.Name))
		}
		if !versionEnabled {
			continue
		}
		if version != m.Version {
			t.Errorf("%s post-rebalance version mismatch: have [%s], expected [%s]", bck.Cname(m.Name), m.Version, version)
		}
	}

	if objFound != len(objects) {
		t.Errorf("Wrong number of objects after rebalance: have %d, expected %d", objFound, len(objects))
	}
}

func propsCleanupObjects(t *testing.T, proxyURL string, bck cmn.Bck, newVersions map[string]string) {
	errCh := make(chan error, 100)
	wg := &sync.WaitGroup{}
	for objName := range newVersions {
		wg.Add(1)
		go tools.Del(proxyURL, bck, objName, wg, errCh, true /*silent*/)
	}
	wg.Wait()
	tassert.SelectErr(t, errCh, "delete", true)
	close(errCh)
}

func TestObjPropsVersion(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	for _, versioning := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", versioning), func(t *testing.T) {
			propsVersionAllProviders(t, versioning)
		})
	}
}

func TestObjChunkedOverride(t *testing.T) {
	// Test all 4 permutations of chunked vs monolithic uploads and overrides
	testCases := []struct {
		name              string
		firstUploadChunks bool
		overrideChunks    bool
	}{
		{"monolithic-to-monolithic", false, false},
		{"chunked-to-monolithic", true, false},
		{"monolithic-to-chunked", false, true},
		{"chunked-to-chunked", true, true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			runProviderTests(t, func(t *testing.T, bck *meta.Bck) {
				b := bck.Clone()
				tools.CheckSkip(t, &tools.SkipTestArgs{NotCloudBck: true, Bck: b}) // takes too much CI time
				testChunkedOverride(t, baseParams, b, tc.firstUploadChunks, tc.overrideChunks)
			})
		})
	}
}

// testChunkedOverride tests object upload and override with different chunk configurations
func testChunkedOverride(t *testing.T, baseParams api.BaseParams, bck cmn.Bck, firstChunked, overrideChunked bool) {
	const (
		objPrefix = "test-chunked-override"
		numObjs   = 20
		numChunks = 4
	)

	// Create ioContext for first upload
	m := ioContext{
		t:             t,
		bck:           bck,
		num:           numObjs,
		prefix:        objPrefix + trand.String(10),
		fileSizeRange: [2]uint64{32 * cos.KiB, 8 * cos.MiB},
		getErrIsFatal: true,
	}

	if testing.Short() {
		m.num = 5
		m.fileSizeRange[1] /= 64
	}

	// Set chunking configuration for first upload
	if firstChunked {
		m.chunksConf = &ioCtxChunksConf{
			numChunks: numChunks,
			multipart: true,
		}
	} else {
		m.chunksConf = &ioCtxChunksConf{multipart: false} // explicitly disable chunking
	}

	m.init(true /*cleanup*/)
	initMountpaths(t, proxyURL)
	tlog.Logfln("First upload...")
	m.puts()

	m.gets(nil, true)

	if overrideChunked {
		m.chunksConf = &ioCtxChunksConf{
			numChunks: numChunks,
			multipart: true,
		}
	} else {
		m.chunksConf = &ioCtxChunksConf{multipart: false} // explicitly disable chunking
	}

	p, err := api.HeadBucket(baseParams, bck, true /* don't add */)
	tassert.CheckFatal(t, err)

	tlog.Logfln("Override upload...")
	for i := range len(m.objNames) {
		m.updateAndValidate(baseParams, i, p.Cksum.Type)

		// verify that the object's version is incremented after being overridden
		op, err := api.HeadObjectV2(baseParams, bck, m.objNames[i], apc.GetPropsVersion, api.HeadArgs{FltPresence: apc.FltPresent})
		tassert.CheckFatal(t, err)

		// TODO: revisit versioning for remote buckets with multipart uploads
		tassert.Fatalf(t, bck.IsRemote() || op.Version() == "2", "Expected version 2 for %s, got %s", m.objNames[i], op.Version())

		// after update, we should have exactly `numChunks-1` number of chunks on disk; previous chunks associated with this object should be cleaned up
		if overrideChunked {
			fqns := m.findObjChunksOnDisk(bck, m.objNames[i])
			tassert.Fatalf(t, len(fqns) == m.chunksConf.numChunks-1, "Expected %d chunks on disk for %s, got %d", m.chunksConf.numChunks-1, m.objNames[i], len(fqns))
		}
	}

	m.gets(nil, true)
	m.ensureNoGetErrors()

	tlog.Logfln("Successfully completed test: first_chunked=%t, override_chunked=%t", firstChunked, overrideChunked)
}

func propsVersionAllProviders(t *testing.T, versioning bool) {
	runProviderTests(t, func(t *testing.T, bck *meta.Bck) {
		config := tools.GetClusterConfig(t)

		oldChkVersion := config.Versioning.ValidateWarmGet
		oldVersioning := config.Versioning.Enabled

		newConfig := make(cos.StrKVs)
		if oldVersioning != versioning {
			newConfig[cmn.PropBucketVerEnabled] = strconv.FormatBool(versioning)
		}
		warmCheck := versioning
		if oldChkVersion != warmCheck {
			newConfig["versioning.validate_warm_get"] = strconv.FormatBool(warmCheck)
		}
		if len(newConfig) != 0 {
			tools.SetClusterConfig(t, newConfig)
		}

		defer func() {
			// restore configuration
			newConfig := make(cos.StrKVs)
			oldWarmCheck := oldChkVersion && oldVersioning
			if oldWarmCheck != warmCheck {
				newConfig["versioning.validate_warm_get"] = strconv.FormatBool(oldWarmCheck)
			}
			if oldVersioning != versioning {
				newConfig[cmn.PropBucketVerEnabled] = strconv.FormatBool(oldVersioning)
			}
			if len(newConfig) != 0 {
				tools.SetClusterConfig(t, newConfig)
			}
		}()

		if b := bck.RemoteBck(); b != nil && b.Provider == apc.AWS {
			// needed for the test
			// reminder:
			// "when versioning info is requested, use ListObjectVersions API (beware: extremely slow, versioned S3 buckets only)"
			var (
				of = bck.Props.Features
				nf = feat.S3ListObjectVersions
			)
			props := &cmn.BpropsToSet{Features: &nf}
			_, err := api.SetBucketProps(baseParams, bck.Clone(), props)
			tassert.CheckFatal(t, err)
			defer func() {
				props := &cmn.BpropsToSet{Features: &of}
				_, err := api.SetBucketProps(baseParams, bck.Clone(), props)
				tassert.CheckFatal(t, err)
			}()
		}

		propsVersion(t, bck.Clone(), bck.Props.Versioning.Enabled, bck.Props.Cksum.Type)
	})
}

func propsVersion(t *testing.T, bck cmn.Bck, versionEnabled bool, cksumType string) {
	var (
		m = ioContext{
			t:                   t,
			bck:                 bck,
			num:                 15,
			fileSize:            cos.KiB,
			prefix:              "props/" + trand.String(10) + "/obj-",
			deleteRemoteBckObjs: true,
		}
		proxyURL = tools.RandomProxyURL()
	)

	m.init(true /*cleanup*/)
	m.puts()
	// Read object versions.
	msg := &apc.LsoMsg{Prefix: m.prefix}
	msg.AddProps(apc.GetPropsVersion, apc.GetPropsAtime, apc.GetPropsStatus)
	reslist := testListObjects(t, proxyURL, bck, msg)
	tassert.Fatalf(t, reslist != nil && len(reslist.Entries) == m.num,
		"expected %d objects under %s", m.num, bck.Cname(m.prefix))

	// PUT objects must have all properties set: atime, cached, version
	filesList := make(map[string]string)
	for _, m := range reslist.Entries {
		tlog.Logfln("%s initial version:\t%q", bck.Cname(m.Name), m.Version)

		if !m.IsPresent() && bck.IsRemote() {
			t.Errorf("%s: not marked as _cached_", bck.Cname(m.Name))
		}
		if m.Atime == "" {
			t.Errorf("%s: access time is empty", bck.Cname(m.Name))
		}
		filesList[m.Name] = m.Version
		if !versionEnabled {
			continue
		}
		if m.Version == "" {
			t.Fatalf("Failed to read %s version", bck.Cname(m.Name))
		}
	}

	// rewrite objects and compare versions - they should change
	newVersions := propsUpdateObjects(t, proxyURL, bck, filesList, msg, versionEnabled, cksumType)

	// check that files are read from cache
	propsReadObjects(t, proxyURL, bck, filesList)

	// TODO: this should work for the remote cluster as well
	if bck.IsCloud() {
		// try to evict some files and check if they are gone
		propsEvict(t, proxyURL, bck, newVersions, msg, versionEnabled)

		// read objects to put them to the cache. After that all objects must have cached=true
		propsRecacheObjects(t, proxyURL, bck, newVersions, msg, versionEnabled)
	}

	// test rebalance should keep object versions
	propsRebalance(t, proxyURL, bck, newVersions, msg, versionEnabled, cksumType)

	// cleanup
	propsCleanupObjects(t, proxyURL, bck, newVersions)
}

func TestObjProps(t *testing.T) {
	const (
		typeLocal     = "local"
		typeRemoteAIS = "remoteAIS"
		typeCloud     = "cloud"
	)
	var (
		proxyURL   = tools.RandomProxyURL()
		baseParams = tools.BaseAPIParams(proxyURL)

		tests = []struct {
			bucketType   string
			checkPresent bool
			verEnabled   bool
			evict        bool
		}{
			{checkPresent: true, bucketType: typeLocal},
			{checkPresent: true, bucketType: typeCloud, evict: false},
			{checkPresent: true, bucketType: typeCloud, evict: true},

			{checkPresent: false, verEnabled: false, bucketType: typeLocal},
			{checkPresent: false, verEnabled: true, bucketType: typeLocal},

			{checkPresent: false, verEnabled: false, bucketType: typeRemoteAIS, evict: false},
			{checkPresent: false, verEnabled: false, bucketType: typeRemoteAIS, evict: true},

			{checkPresent: false, verEnabled: false, bucketType: typeCloud, evict: false},
			{checkPresent: false, verEnabled: false, bucketType: typeCloud, evict: true},
			// valid only if the cloud bucket has versioning enabled
			{checkPresent: false, verEnabled: true, bucketType: typeCloud, evict: false},
			{checkPresent: false, verEnabled: true, bucketType: typeCloud, evict: true},
		}
	)

	for _, test := range tests {
		name := fmt.Sprintf(
			"checkPresent=%t/verEnabled=%t/type=%s/evict=%t",
			test.checkPresent, test.verEnabled, test.bucketType, test.evict,
		)
		t.Run(name, func(t *testing.T) {
			m := ioContext{
				t:         t,
				num:       10,
				fileSize:  512,
				fixedSize: true,
				prefix:    "props/obj-",
			}

			m.init(true /*cleanup*/)

			switch test.bucketType {
			case typeCloud:
				m.bck = cliBck
				tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck})
			case typeLocal:
				tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)
			case typeRemoteAIS:
				tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
				m.bck.Ns.UUID = tools.RemoteCluster.UUID
				tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)
			default:
				tassert.CheckFatal(t, fmt.Errorf("unknown type %q", test.bucketType))
			}

			defaultBckProp, err := api.HeadBucket(baseParams, m.bck, true /* don't add */)
			tassert.CheckFatal(t, err)

			_, err = api.SetBucketProps(baseParams, m.bck, &cmn.BpropsToSet{
				Versioning: &cmn.VersionConfToSet{
					Enabled: apc.Ptr(test.verEnabled),
				},
			})
			if test.bucketType == typeCloud && test.verEnabled != defaultBckProp.Versioning.Enabled {
				s := "versioned"
				if !defaultBckProp.Versioning.Enabled {
					s = "unversioned"
				}
				tassert.Errorf(
					t, err != nil,
					"Cloud bucket %s is %s - expecting set-props to fail", m.bck.String(), s)
			} else {
				tassert.CheckFatal(t, err)
			}
			if test.bucketType == typeCloud || test.bucketType == typeRemoteAIS {
				m.remotePuts(test.evict)
				defer api.SetBucketProps(baseParams, m.bck, &cmn.BpropsToSet{
					Versioning: &cmn.VersionConfToSet{
						Enabled: apc.Ptr(defaultBckProp.Versioning.Enabled),
					},
				})
			} else {
				m.puts()
				m.gets(nil, false) // set the access time
			}

			for _, objName := range m.objNames {
				flt := apc.FltPresent
				if test.checkPresent {
					flt = apc.FltPresentNoProps
				}
				if test.bucketType != typeLocal && test.evict && !test.checkPresent {
					flt = apc.FltExistsOutside
				}

				reqProps := apc.JoinProps(apc.GetPropsVersion, apc.GetPropsAtime, apc.GetPropsCopies, apc.GetPropsEC)
				props, err := api.HeadObjectV2(baseParams, m.bck, objName, reqProps, api.HeadArgs{FltPresence: flt})
				switch {
				case test.checkPresent && test.bucketType != typeLocal && test.evict:
					tassert.Fatalf(t, err != nil, "%s should be marked as 'not exists' (it is not cached)", m.bck.Cname(objName))
				case err != nil:
					t.Fatalf("HEAD %s: %v", m.bck.Cname(objName), err)
				}
				if test.checkPresent {
					tassert.Errorf(t, props == nil, "props should be empty")
					continue
				}

				tassert.Errorf(
					t, uint64(props.Size) == m.fileSize,
					"object size (%d) is different from expected (%d)", props.Size, m.fileSize,
				)
				if test.bucketType != typeLocal {
					if test.evict {
						tassert.Errorf(t, !props.Present, "object should not be present (cached)")
					} else {
						tassert.Errorf(t, props.Present, "object should be present (cached)")
					}
					v := props.Version()
					if defaultBckProp.Versioning.Enabled && (test.verEnabled || test.evict) {
						tassert.Errorf(t, v != "", "%s object version should not be empty", test.bucketType)
					} else {
						tassert.Errorf(t, v == "" || defaultBckProp.Versioning.Enabled ||
							test.bucketType == typeRemoteAIS,
							"%s object version should be empty, have %q (enabled=%t)",
							test.bucketType, v, defaultBckProp.Versioning.Enabled)
					}
					if test.evict {
						tassert.Errorf(t, props.Atime == 0,
							"expected %s access time to be empty (not cached)", m.bck.Cname(objName))
					} else {
						tassert.Errorf(t, props.Atime != 0, "expected access time to be set (cached)")
					}
				} else {
					tassert.Errorf(t, props.Present, "object seems to be not present")
					tassert.Errorf(
						t, props.Mirror.Copies == 1,
						"number of copies (%d) is different than 1", props.Mirror.Copies,
					)
					v := props.Version()
					if test.verEnabled {
						tassert.Errorf(
							t, v == "1",
							"object version (%s) different than expected (1)", v,
						)
					} else {
						tassert.Errorf(t, v == "", "object version should be empty")
					}
					tassert.Errorf(t, props.Atime != 0, "expected access time to be set")
				}
				tassert.Errorf(t, !props.EC.IsECCopy, "expected object not to be ec copy")
				tassert.Errorf(
					t, props.EC.DataSlices == 0,
					"expected data slices (%d) to be 0", props.EC.DataSlices,
				)
				tassert.Errorf(
					t, props.EC.ParitySlices == 0,
					"expected parity slices (%d) to be 0", props.EC.ParitySlices,
				)
			}
		})
	}
}

func testListObjects(t *testing.T, proxyURL string, bck cmn.Bck, msg *apc.LsoMsg) *cmn.LsoRes {
	switch {
	case msg == nil:
		tlog.Logfln("LIST %s []", bck.String())
	case msg.Prefix == "" && msg.PageSize == 0 && msg.ContinuationToken == "":
		tlog.Logfln("LIST %s [cached: %t]", bck.String(), msg.IsFlagSet(apc.LsCached))
	default:
		tlog.Logfln("LIST %s [prefix: %q, page_size: %d, cached: %t, token: %q]",
			bck.String(), msg.Prefix, msg.PageSize, msg.IsFlagSet(apc.LsCached), msg.ContinuationToken)
	}
	baseParams := tools.BaseAPIParams(proxyURL)
	resList, err := api.ListObjects(baseParams, bck, msg, api.ListArgs{})
	tassert.Fatalf(t, err == nil, "%s: list-objects failed: %v", bck.String(), err)
	return resList
}

//
// custom MD ---------------------------------------------------------------------
//

// a PUT that does not happen (no-op, rejected) must not change custom MD
// - including the cached one (overwrites merge into a LOM loaded from lcache)
func TestPutObjectCustomMDUnchanged(t *testing.T) {
	const cksumType = cos.ChecksumOneXxh
	bp := tools.BaseAPIParams(tools.RandomProxyURL(t))
	bck := cmn.Bck{Name: "put-custom-md-" + trand.String(8), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, &cmn.BpropsToSet{
		Cksum:  &cmn.CksumConfToSet{Type: apc.Ptr(cksumType)},
		Chunks: &cmn.ChunksConfToSet{ObjSizeLimit: apc.Ptr(cos.SizeIEC(0))},
	}, true /*cleanup*/)

	data := []byte("committed payload")
	cksum := cos.NewCksum(cksumType, cos.ChecksumB2S(data, cksumType))
	badCksum := cos.NewCksum(cksumType, cos.ChecksumB2S([]byte("another payload"), cksumType))
	original := cos.StrKVs{"X-Amz-Meta-Revision": "original", cos.HdrContentType: "application/x-original"}
	changed := cos.StrKVs{"X-Amz-Meta-Revision": "uncommitted", cos.HdrContentType: cos.ContentBinary}

	for _, name := range []string{"noop", "rejected"} {
		t.Run(name, func(t *testing.T) {
			tassert.CheckFatal(t, putCustomMDObject(bp, bck, name, data, original, cksum))
			checkCustomMD(t, bp, bck, name, original) // warm the LOM before the overwrite

			if name == "noop" {
				// same content: PUT is a no-op
				tassert.CheckFatal(t, putCustomMDObject(bp, bck, name, data, changed, cksum))
			} else {
				err := putCustomMDObject(bp, bck, name, []byte("rejected payload"), changed, badCksum)
				herr := cmn.AsErrHTTP(err)
				tassert.Fatalf(t, herr != nil && herr.TypeCode == "ErrBadCksum", "expected ErrBadCksum, got %v", err)
			}

			checkCustomMD(t, bp, bck, name, original)
			checkCustomMDObjectData(t, bp, bck, name, data)
		})
	}
}

// concurrent HEADs read cached custom MD without locking - PATCH (merge, replace) must not modify it in place
func TestPatchCustomMDConcurrentHead(t *testing.T) {
	const (
		name    = "object"
		workers = 4
		rounds  = 32
	)
	bp := tools.BaseAPIParams(tools.RandomProxyURL(t))
	bck := cmn.Bck{Name: "patch-custom-md-" + trand.String(8), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, &cmn.BpropsToSet{
		WritePolicy: &cmn.WritePolicyConfToSet{MD: apc.Ptr(apc.WriteImmediate)},
	}, true /*cleanup*/)

	replaced := cos.StrKVs{"left": "original", "right": "original", "keep": "fixed"}
	update := cos.StrKVs{"left": "updated", "right": "updated", "added": "merge-only"}
	merged := maps.Clone(replaced)
	maps.Copy(merged, update)
	tassert.CheckFatal(t, putCustomMDObject(bp, bck, name, []byte("payload"), replaced, nil))
	checkCustomMD(t, bp, bck, name, replaced)

	var wg sync.WaitGroup
	ready := make(chan struct{}, workers)
	stop := make(chan struct{})
	defer func() {
		close(stop)
		wg.Wait()
	}()
	for range workers {
		wg.Go(func() {
			ready <- struct{}{}
			for {
				select {
				case <-stop:
					return
				default:
				}
				op, err := api.HeadObjectV2(bp, bck, name, apc.GetPropsCustom, api.HeadArgs{FltPresence: apc.FltPresent})
				if err != nil {
					t.Errorf("concurrent HEAD: %v", err)
					return
				}
				if !maps.Equal(op.CustomMD, replaced) && !maps.Equal(op.CustomMD, merged) {
					t.Errorf("HEAD observed partial metadata: %v, expected %v or %v", op.CustomMD, replaced, merged)
					return
				}
			}
		})
	}
	for range workers {
		<-ready
	}
	for range rounds {
		tassert.CheckFatal(t, api.SetObjectCustomProps(bp, bck, name, update, false /*merge*/))
		checkCustomMD(t, bp, bck, name, merged)
		tassert.CheckFatal(t, api.SetObjectCustomProps(bp, bck, name, replaced, true /*replace*/))
		checkCustomMD(t, bp, bck, name, replaced)
	}
}

// copy into an existing destination replaces its custom MD (monolithic and chunked, same and cross target)
// and leaves the source's (cached) custom MD intact
func TestCopyObjectCustomMD(t *testing.T) {
	const src = "source"
	bp := tools.BaseAPIParams(tools.RandomProxyURL(t))
	mono := cmn.Bck{Name: "copy-custom-md-" + trand.String(8), Provider: apc.AIS}
	chunked := cmn.Bck{Name: mono.Name + "-chunked", Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, mono, &cmn.BpropsToSet{
		Chunks: &cmn.ChunksConfToSet{ObjSizeLimit: apc.Ptr(cos.SizeIEC(0))},
	}, true /*cleanup*/)
	tools.CreateBucket(t, bp.URL, chunked, &cmn.BpropsToSet{
		Chunks: &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(cos.SizeIEC(chunkPolicyLimit)), ChunkSize: apc.Ptr(cos.SizeIEC(chunkPolicySize)),
		},
	}, true /*cleanup*/)

	data := bytes.Repeat([]byte{0xa5}, chunkPolicyLimit+1)
	srcMD := cos.StrKVs{"revision": "source", cos.HdrContentType: "application/x-source"}
	oldMD := cos.StrKVs{"revision": "old", cos.HdrContentType: "application/x-old", "stale": "destination-only"}
	tassert.CheckFatal(t, putCustomMDObject(bp, mono, src, data, srcMD, nil))
	checkCustomMD(t, bp, mono, src, srcMD)
	smap := tools.GetClusterMap(t, bp.URL)
	smap.InitDigests()
	owner, err := smap.HrwObjName2T(meta.CloneBck(&mono), src)
	tassert.CheckFatal(t, err)
	var other *meta.Snode
	for _, target := range smap.Tmap {
		if target.ID() != owner.ID() && !target.InMaintOrDecomm() {
			other = target
			break
		}
	}

	for _, test := range []struct {
		name  string
		bck   cmn.Bck
		cross bool
	}{
		{"same-target-monolithic", mono, false},
		{"same-target-chunked", chunked, false},
		{"cross-target-monolithic", mono, true},
		{"cross-target-chunked", chunked, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := owner
			if test.cross {
				if other == nil {
					t.Skip("cross-target copy requires two active targets")
				}
				target = other
			}
			dst := tools.GenerateObjectNameOnTarget(test.name+"-", test.bck, smap, target)
			tassert.CheckFatal(t, putCustomMDObject(bp, test.bck, dst, []byte("old payload"), oldMD, nil))
			checkCustomMD(t, bp, test.bck, dst, oldMD)

			tassert.CheckFatal(t, api.CopyObject(bp, &api.CopyArgs{FromBck: mono, FromObjName: src, ToBck: test.bck, ToObjName: dst}))
			checkCustomMD(t, bp, test.bck, dst, srcMD)
			checkCustomMDObjectData(t, bp, test.bck, dst, data)
			if test.bck.Name == chunked.Name {
				checkObjectChunked(t, bp, test.bck, dst, chunkPolicySize)
			} else {
				checkObjectMonolithic(t, bp, test.bck, dst)
			}
			checkCustomMD(t, bp, mono, src, srcMD)

			// modifying the copy must leave the source's cached metadata intact
			patched := maps.Clone(srcMD)
			patched["revision"] = "destination"
			tassert.CheckFatal(t, api.SetObjectCustomProps(bp, test.bck, dst, cos.StrKVs{"revision": "destination"}, false))
			checkCustomMD(t, bp, test.bck, dst, patched)
			checkCustomMD(t, bp, mono, src, srcMD)
			checkCustomMDObjectData(t, bp, mono, src, data)

			// A cross-target COPY must replace metadata even when the bytes match.
			if test.cross {
				tassert.CheckFatal(t, api.CopyObject(bp, &api.CopyArgs{FromBck: mono, FromObjName: src, ToBck: test.bck, ToObjName: dst}))
				checkCustomMD(t, bp, test.bck, dst, srcMD)
			}
		})
	}
}

func putCustomMDObject(bp api.BaseParams, bck cmn.Bck, name string, data []byte, md cos.StrKVs, cksum *cos.Cksum) error {
	hdr := make(http.Header)
	cmn.ToHeader(&cmn.ObjAttrs{CustomMD: md}, hdr, nil)
	_, err := api.PutObject(&api.PutArgs{
		BaseParams: bp, Bck: bck, ObjName: name, Reader: readers.NewBytes(data), Size: uint64(len(data)), Header: hdr, Cksum: cksum,
	})
	return err
}

func checkCustomMD(t *testing.T, bp api.BaseParams, bck cmn.Bck, name string, want cos.StrKVs) {
	t.Helper()
	op, err := api.HeadObjectV2(bp, bck, name, apc.GetPropsCustom, api.HeadArgs{FltPresence: apc.FltPresent})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, maps.Equal(op.CustomMD, want), "%s: custom metadata = %v, want %v", bck.Cname(name), op.CustomMD, want)
}

func checkCustomMDObjectData(t *testing.T, bp api.BaseParams, bck cmn.Bck, name string, want []byte) {
	t.Helper()
	var got bytes.Buffer
	_, err := api.GetObject(bp, bck, name, &api.GetArgs{Writer: &got})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, bytes.Equal(got.Bytes(), want), "%s: object data changed (size %d, expected %d)", bck.Cname(name), got.Len(), len(want))
}
