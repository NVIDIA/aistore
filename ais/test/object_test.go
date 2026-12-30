// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/NVIDIA/aistore/ais/backend"
	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/docker"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/tools/trand"
	"github.com/NVIDIA/aistore/xact"
)

const (
	getOP  = "GET"
	putOP  = "PUT"
	copyOP = "COPY"
)

func TestObjectInvalidName(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams()
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
	)

	tests := []struct {
		op      string
		objName string
	}{
		{op: putOP, objName: "."},
		{op: putOP, objName: ".."},
		{op: putOP, objName: "../smth.txt"},
		{op: putOP, objName: "../."},
		{op: putOP, objName: "../.."},
		{op: putOP, objName: "///"},
		{op: putOP, objName: ""},
		{op: putOP, objName: "1\x00"},
		{op: putOP, objName: "\n"},

		{op: getOP, objName: ""},
		{op: getOP, objName: ".."},
		{op: getOP, objName: "///"},
		{op: getOP, objName: "...../log/aisnode.INFO"},
		{op: getOP, objName: "/...../log/aisnode.INFO"},
		{op: getOP, objName: "/\\../\\../\\../\\../log/aisnode.INFO"},
		{op: getOP, objName: "\\../\\../\\../\\../log/aisnode.INFO"},
		{op: getOP, objName: "/../../../../log/aisnode.INFO"},
		{op: getOP, objName: "/././../../../../log/aisnode.INFO"},

		{op: copyOP, objName: "."},
		{op: copyOP, objName: ".."},
		{op: copyOP, objName: "../smth.txt"},
		{op: copyOP, objName: "a/../../../../tmp/aisnode.INFO"},
		{op: copyOP, objName: "../../../../../../../../../tmp/aisnode.INFO"},
		{op: copyOP, objName: "~/.ssh/authorized_keys"},
	}

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	const copySrc = "copy-source"
	srcReader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: cos.KiB, CksumType: cos.ChecksumNone})
	tassert.CheckFatal(t, err)
	_, err = api.PutObject(&api.PutArgs{
		BaseParams: baseParams,
		Bck:        bck,
		ObjName:    copySrc,
		Reader:     srcReader,
	})
	tassert.CheckFatal(t, err)

	for _, test := range tests {
		t.Run(test.op, func(t *testing.T) {
			switch test.op {
			case putOP:
				reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: cos.KiB, CksumType: cos.ChecksumNone})
				tassert.CheckFatal(t, err)
				_, err = api.PutObject(&api.PutArgs{
					BaseParams: baseParams,
					Bck:        bck,
					ObjName:    test.objName,
					Reader:     reader,
				})
				tassert.Errorf(t, err != nil, "expected error to occur (object name: %q)", test.objName)
			case getOP:
				_, err := api.GetObjectWithValidation(baseParams, bck, test.objName, nil)
				tassert.Errorf(t, err != nil, "expected error to occur (object name: %q)", test.objName)
			case copyOP:
				err := api.CopyObject(baseParams, &api.CopyArgs{
					FromBck:     bck,
					FromObjName: copySrc,
					ToBck:       bck,
					ToObjName:   test.objName,
				})
				tassert.Errorf(t, err != nil, "expected error to occur (object name: %q)", test.objName)
			default:
				panic(test.op)
			}
		})
	}
}

func TestObjectPostNameValidation(t *testing.T) {
	var (
		proxyURL = tools.RandomProxyURL(t)
		bp       = tools.BaseAPIParams(proxyURL)
		bck      = cmn.Bck{Name: "post-name-" + trand.String(8), Provider: apc.AIS}
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	tests := []struct {
		name, action, objName, msgName string
		value                          any
		status                         int
		message                        string
	}{
		{name: "multipart upload", action: apc.ActMptUpload, objName: "../escape",
			status: http.StatusBadRequest, message: `invalid object name "../escape"`},
		{name: "multipart complete", action: apc.ActMptComplete, objName: "dir/../../escape",
			value: apc.MptCompletedParts{}, status: http.StatusBadRequest, message: `invalid object name "dir/../../escape"`},
		{name: "check lock", action: apc.ActCheckLock, objName: "valid/object", status: http.StatusOK},
		{name: "blob download", action: apc.ActBlobDl, msgName: "~/escape", value: &apc.BlobMsg{},
			status: http.StatusBadRequest, message: `invalid object name "~/escape"`},
		{name: "promote", action: apc.ActPromote, msgName: apc.PromoteRoot + "/../escape", value: &apc.PromoteArgs{},
			status:  http.StatusBadRequest,
			message: `invalid promote source "/var/lib/ais/promote/../escape": must not contain '.' or '..' path elements`},
		{name: "unsupported", action: "unsupported", status: http.StatusBadRequest, message: `invalid action "unsupported"`},
	}
	for _, test := range tests {
		msg := &apc.ActMsg{Action: test.action, Name: test.msgName, Value: test.value}
		err := postObjectAction(bp, bck, test.objName, msg)
		if test.status == http.StatusOK {
			tassert.CheckFatal(t, err)
			continue
		}
		herr := cmn.AsErrHTTP(err)
		tassert.Fatalf(t, herr != nil && herr.Status == test.status && herr.Message == test.message,
			"%s: expected status %d and message %q, got %v", test.name, test.status, test.message, err)
	}
}

func postObjectAction(bp api.BaseParams, bck cmn.Bck, objName string, msg *apc.ActMsg) error {
	q := url.Values{}
	bck.SetQuery(q)
	bp.Method = http.MethodPost
	req := api.AllocRp()
	req.BaseParams = bp
	req.Path = apc.URLPathObjects.Join(bck.Name)
	if objName != "" {
		req.Path = apc.URLPathObjects.Join(bck.Name, objName)
	}
	req.Query = q
	req.Header = http.Header{cos.HdrContentType: []string{cos.ContentJSON}}
	req.Body = cos.MustMarshal(msg)
	err := req.DoRequest()
	api.FreeRp(req)
	return err
}

func TestRemoteBucketObject(t *testing.T) {
	var (
		baseParams = tools.BaseAPIParams()
		bck        = cliBck
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, RemoteBck: true, Bck: bck})

	tests := []struct {
		ty     string
		exists bool
	}{
		{putOP, false},
		{putOP, true},
		{getOP, false},
		{getOP, true},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%s:%v", test.ty, test.exists), func(t *testing.T) {
			object := trand.String(10)
			if !test.exists {
				bck.Name = trand.String(10)
			} else {
				bck.Name = cliBck.Name
			}

			reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: cos.KiB, CksumType: cos.ChecksumNone})
			tassert.CheckFatal(t, err)

			defer api.DeleteObject(baseParams, bck, object)

			switch test.ty {
			case putOP:
				var oah api.ObjAttrs
				oah, err = api.PutObject(&api.PutArgs{
					BaseParams: baseParams,
					Bck:        bck,
					ObjName:    object,
					Reader:     reader,
				})
				if err == nil {
					oa := oah.Attrs()
					tlog.Logfln("PUT(%s) attrs %s", bck.Cname(object), oa.String())
				}
			case getOP:
				if test.exists {
					_, err = api.PutObject(&api.PutArgs{
						BaseParams: baseParams,
						Bck:        bck,
						ObjName:    object,
						Reader:     reader,
					})
					tassert.CheckFatal(t, err)
				}

				var (
					out  api.ObjAttrs
					body bytes.Buffer
				)
				out, err = api.GetObjectWithValidation(baseParams, bck, object, &api.GetArgs{Writer: &body})
				if test.exists && err == nil {
					attrs := out.Attrs()
					t.Run("versionId", func(t *testing.T) {
						testRemoteObjectVersionID(t, baseParams, bck, object, attrs.Version(), body.Bytes())
					})
				}
			default:
				t.Fail()
			}

			if !test.exists {
				if err == nil {
					t.Errorf("expected error when doing %s on non existing %q bucket", test.ty, bck.String())
				}
			} else if err != nil {
				t.Errorf("expected no error when executing %s on existing %q bucket(err = %v)",
					test.ty, bck.String(), err)
			}
		})
	}
}

func testRemoteObjectVersionID(t *testing.T, bp api.BaseParams, bck cmn.Bck, objName, oldVersion string, oldBody []byte) {
	t.Helper()
	if oldVersion == "" {
		t.Skip("backend did not return an object version")
	}
	get := func(version string, latest bool) (api.ObjAttrs, []byte, error) {
		var body bytes.Buffer
		query := url.Values{apc.QparamVersionID: {version}}
		if latest {
			query.Set(apc.QparamLatestVer, "true")
		}
		out, err := api.GetObject(bp, bck, objName, &api.GetArgs{Writer: &body, Query: query})
		return out, body.Bytes(), err
	}
	checkMatch := func(t *testing.T, version string, latest bool, want []byte) {
		t.Helper()
		out, got, err := get(version, latest)
		tassert.CheckFatal(t, err)
		attrs := out.Attrs()
		tassert.Fatalf(t, attrs.Version() == version, "got version %q, want %q", attrs.Version(), version)
		tassert.Fatalf(t, bytes.Equal(got, want), "wrong payload for version %q", version)
	}
	checkHead := func(t *testing.T, version string, latest, present bool, status int) {
		t.Helper()
		args := api.HeadArgs{VersionID: version, LatestVer: latest, Silent: true}
		op, err := api.HeadObjectV2(bp, bck, objName, apc.GetPropsVersion, args)
		tassert.Fatalf(t, api.HTTPStatus(err) == status, "HEAD version %q (latest %t): got %v, want %d",
			version, latest, err, status)
		if status == http.StatusOK {
			tassert.Fatalf(t, op.Version() == version, "HEAD: got version %q, want %q", op.Version(), version)
			tassert.Fatalf(t, op.Present == present, "HEAD: got present %t, want %t", op.Present, present)
		}
	}
	props, err := api.HeadBucket(bp, bck, true /*dontAddRemote*/)
	tassert.CheckFatal(t, err)
	bck.Props = props
	smap := tools.GetClusterMap(t, bp.URL)
	smap.InitDigests()
	owner, err := smap.HrwObjName2T(meta.CloneBck(&bck), objName)
	tassert.CheckFatal(t, err)
	before, err := api.GetDaemonStats(bp, owner)
	tassert.CheckFatal(t, err)

	checkMatch(t, oldVersion, false, oldBody)
	checkHead(t, oldVersion, false, true, http.StatusOK)

	after, err := api.GetDaemonStats(bp, owner)
	tassert.CheckFatal(t, err)
	remote := bck.RemoteBck()
	prefix := remote.Provider
	if remote.IsRemoteAIS() {
		prefix = apc.RemAIS
	}
	for _, op := range []string{stats.GetCount, stats.HeadCount} {
		metric := prefix + "." + op
		delta := tools.GetNamedStatsVal(after, metric) - tools.GetNamedStatsVal(before, metric)
		tassert.Errorf(t, delta == 0, "warm version match: %s changed by %d on %s", metric, delta, owner.ID())
	}

	// overwrite the cached and remote copies so the first version is no longer available
	newBody := []byte("replacement for versionId")
	put, err := api.PutObject(&api.PutArgs{
		BaseParams: bp, Bck: bck, ObjName: objName, Reader: readers.NewBytes(newBody), Size: uint64(len(newBody)),
	})
	tassert.CheckFatal(t, err)
	attrs := put.Attrs()
	newVersion := attrs.Version()
	tassert.Fatalf(t, newVersion != "" && newVersion != oldVersion, "overwrite did not change version %q", oldVersion)

	_, _, err = get(oldVersion, false)
	tassert.Fatalf(t, api.HTTPStatus(err) == http.StatusNotImplemented, "warm GET of old version: %v", err)
	checkMatch(t, newVersion, false, newBody)
	checkHead(t, oldVersion, false, false, http.StatusNotImplemented)
	checkHead(t, newVersion, false, true, http.StatusOK)

	t.Run("cold", func(t *testing.T) {
		if props.Features.IsSet(feat.DisableColdGET) {
			t.Skip("cold GET disabled on the test bucket")
		}
		tassert.CheckFatal(t, api.EvictObject(bp, bck, objName))

		checkHead(t, oldVersion, true, false, http.StatusNotImplemented)
		checkHead(t, newVersion, true, false, http.StatusOK)
		_, _, err = get(oldVersion, true)
		tassert.Fatalf(t, api.HTTPStatus(err) == http.StatusNotImplemented, "cold GET of old version: %v", err)
		_, err = api.HeadObjectV2(bp, bck, objName, apc.GetPropsName, api.HeadArgs{FltPresence: apc.FltPresentNoProps, Silent: true})
		tassert.Fatalf(t, api.HTTPStatus(err) == http.StatusNotFound, "HEAD or rejected cold GET populated the cache: %v", err)
		checkMatch(t, newVersion, true, newBody)
	})
}

func TestVersionIDDelayedMetadata(t *testing.T) {
	const obj = "object"
	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
		Versioning:  &cmn.VersionConfToSet{Enabled: apc.Ptr(true)},
		WritePolicy: &cmn.WritePolicyConfToSet{MD: apc.Ptr(apc.WriteDelayed)},
	}, true /*cleanup*/)
	data := []byte("delayed metadata")
	tools.PutObject(t, bck, obj, readers.NewBytes(data), uint64(len(data)))

	_, err := api.GetObject(baseParams, bck, obj, &api.GetArgs{Query: url.Values{apc.QparamVersionID: {"unavailable"}}})
	tassert.Fatalf(t, api.HTTPStatus(err) == http.StatusNotImplemented, "expected 501, got %v", err)

	var got bytes.Buffer
	_, err = api.GetObject(baseParams, bck, obj, &api.GetArgs{Writer: &got})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, bytes.Equal(got.Bytes(), data), "unexpected payload %q", got.Bytes())
}

func TestAppendObject(t *testing.T) {
	for _, cksumType := range cos.SupportedChecksums() {
		t.Run(cksumType, func(t *testing.T) {
			var (
				proxyURL   = tools.RandomProxyURL(t)
				baseParams = tools.BaseAPIParams(proxyURL)
				bck        = cmn.Bck{
					Name:     trand.String(10),
					Provider: apc.AIS,
				}
				objName = "test/obj1"

				objHead = "1111111111"
				objBody = "222222222222222"
				objTail = "333333333"
				content = objHead + objBody + objTail
				objSize = len(content)
			)
			tools.CreateBucket(t, proxyURL, bck,
				&cmn.BpropsToSet{Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cksumType)}},
				true, /*cleanup*/
			)

			var (
				err    error
				handle string
				cksum  = cos.NewCksumHash(cksumType)
			)
			for _, body := range []string{objHead, objBody, objTail} {
				args := api.AppendArgs{
					BaseParams: baseParams,
					Bck:        bck,
					Object:     objName,
					Handle:     handle,
					Reader:     cos.NewByteReader([]byte(body)),
				}
				handle, err = api.AppendObject(&args)
				tassert.CheckFatal(t, err)

				_, err = cksum.H.Write([]byte(body))
				tassert.CheckFatal(t, err)
			}

			// Flush object with cksum to make it persistent in the bucket.
			cksum.Finalize()
			err = api.FlushObject(&api.FlushArgs{
				BaseParams: baseParams,
				Bck:        bck,
				Object:     objName,
				Handle:     handle,
				Cksum:      cksum.Clone(),
			})
			tassert.CheckFatal(t, err)

			// Read the object from the bucket.
			writer := bytes.NewBuffer(nil)
			getArgs := api.GetArgs{Writer: writer}
			oah, err := api.GetObjectWithValidation(baseParams, bck, objName, &getArgs)
			if !cos.NoneH(cksum) {
				tassert.CheckFatal(t, err)
			}
			tassert.Errorf(
				t, writer.String() == content,
				"invalid object content: [%d](%s), expected: [%d](%s)",
				oah.Size(), writer.String(), objSize, content,
			)
		})
		time.Sleep(3 * time.Second)
	}
}

func TestAppendObjectChunks(t *testing.T) {
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	for _, test := range []struct {
		name    string
		size    int
		limit   cos.SizeIEC
		chunked bool
	}{
		{name: "disabled", size: chunkPolicyLimit + 1},
		{name: "below-limit", size: chunkPolicyLimit - 3, limit: chunkPolicyLimit},
		{name: "at-limit", size: chunkPolicyLimit - 2, limit: chunkPolicyLimit, chunked: true},
		{name: "above-limit", size: chunkPolicyLimit - 1, limit: chunkPolicyLimit, chunked: true},
		{name: "already-chunked", size: 3*int(chunkPolicySize) + 1, limit: chunkPolicyLimit, chunked: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			bck := cmn.Bck{Name: "append-chunks-" + trand.String(8), Provider: apc.AIS}
			tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(cos.ChecksumOneXxh)},
				Chunks: &cmn.ChunksConfToSet{
					ObjSizeLimit: apc.Ptr(test.limit), ChunkSize: apc.Ptr(cos.SizeIEC(chunkPolicySize)),
				},
			}, true /*cleanup*/)
			const objName = "append"
			data := bytes.Repeat([]byte("original"), test.size/8+1)[:test.size]
			tools.PutObject(t, bck, objName, readers.NewBytes(data), uint64(len(data)))
			if test.limit > 0 && test.size >= int(test.limit) {
				checkObjectChunked(t, bp, bck, objName, chunkPolicySize)
			} else {
				checkObjectMonolithic(t, bp, bck, objName)
			}
			var handle string
			for _, tail := range []string{"x", "y"} {
				var err error
				handle, err = api.AppendObject(&api.AppendArgs{
					BaseParams: bp, Bck: bck, Object: objName, Handle: handle,
					Reader: readers.NewBytes([]byte(tail)),
				})
				tassert.CheckFatal(t, err)
			}
			err := api.FlushObject(&api.FlushArgs{BaseParams: bp, Bck: bck, Object: objName, Handle: handle})
			tassert.CheckFatal(t, err)
			data = append(data, 'x', 'y')
			var actual bytes.Buffer
			_, err = api.GetObject(bp, bck, objName, &api.GetArgs{Writer: &actual})
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, bytes.Equal(data, actual.Bytes()), "appended content differs: got %d bytes, expected %d", actual.Len(), len(data))
			op, err := api.HeadObjectV2(bp, bck, objName, apc.GetPropsChecksum, api.HeadArgs{})
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, op.Cksum.Equal(cos.NewCksum(cos.ChecksumOneXxh, cos.ChecksumB2S(data, cos.ChecksumOneXxh))),
				"appended object checksum differs: %v", op.Cksum)
			if test.chunked {
				checkObjectChunked(t, bp, bck, objName, chunkPolicySize)
			} else {
				checkObjectMonolithic(t, bp, bck, objName)
			}
		})
	}
}

func TestCopyObject(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bckFrom    = cmn.Bck{
			Name:     "obj-cp-from-" + trand.String(5),
			Provider: apc.AIS,
		}
		bckTo = cmn.Bck{
			Name:     "obj-cp-to-" + trand.String(5),
			Provider: apc.AIS,
		}
		objFrom = "test-from-obj"
		objTo   = "test-to-obj"
		data    = []byte("this is test data for copy object")
	)

	// Create bucket and PUT source object
	tools.CreateBucket(t, proxyURL, bckFrom, nil, true /*cleanup*/)
	tools.CreateBucket(t, proxyURL, bckTo, nil, true /*cleanup*/)
	putArgs := api.PutArgs{
		BaseParams: baseParams,
		Bck:        bckFrom,
		ObjName:    objFrom,
		Reader:     readers.NewBytes(data),
	}
	_, err := api.PutObject(&putArgs)
	tassert.CheckFatal(t, err)

	err = api.CopyObject(baseParams, &api.CopyArgs{
		FromBck:     bckFrom,
		FromObjName: objFrom,
		ToBck:       bckTo,
		ToObjName:   objTo,
	})
	tassert.CheckFatal(t, err)

	// GET destination object to validate content
	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Writer: writer}
	_, err = api.GetObject(baseParams, bckTo, objTo, &getArgs)
	tassert.CheckFatal(t, err)

	// Compare content
	tassert.Errorf(t, bytes.Equal(writer.Bytes(), data), "copied object content mismatch: expected %q, got %q",
		string(data), writer.String())

	// HEAD both source and destination to ensure existence
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	_, err = api.HeadObjectV2(baseParams, bckFrom, objFrom, apc.GetPropsName, hargs)
	tassert.CheckFatal(t, err)
	_, err = api.HeadObjectV2(baseParams, bckTo, objTo, apc.GetPropsName, hargs)
	tassert.CheckFatal(t, err)

	// Attempt to copy to a nonexistent bucket
	bckNonexistent := cmn.Bck{
		Name:     "nonexistent-bucket-" + trand.String(5),
		Provider: apc.AIS,
	}
	err = api.CopyObject(baseParams, &api.CopyArgs{
		FromBck:     bckFrom,
		FromObjName: objFrom,
		ToBck:       bckNonexistent,
		ToObjName:   objTo,
	})
	tassert.Errorf(t, err != nil, "expected error when copying to nonexistent bucket")
	if err != nil {
		status := api.HTTPStatus(err)
		tassert.Errorf(t, status == http.StatusNotFound, "expected status %d, got %d", http.StatusNotFound, status)
	}

	t.Run("same-target-to-remote", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
		bck := cmn.Bck{Name: "copy-to-" + trand.String(8), Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID}}
		tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
		smap := tools.GetClusterMap(t, proxyURL)
		smap.InitDigests()
		owner, err := smap.HrwObjName2T(meta.CloneBck(&bckFrom), objFrom)
		tassert.CheckFatal(t, err)
		dst := tools.GenerateObjectNameOnTarget("to-", bck, smap, owner)
		err = api.CopyObject(baseParams, &api.CopyArgs{
			FromBck: bckFrom, FromObjName: objFrom, ToBck: bck, ToObjName: dst,
		})
		tassert.CheckFatal(t, err)

		// read directly from the remote cluster, bypassing the local cache
		var actual bytes.Buffer
		remote := cmn.Bck{Name: bck.Name, Provider: apc.AIS}
		_, err = api.GetObjectWithValidation(tools.BaseAPIParams(tools.RemoteCluster.URL), remote, dst, &api.GetArgs{Writer: &actual})
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, bytes.Equal(data, actual.Bytes()), "copied content changed")
	})

	t.Run("to-remote-by-alias", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
		remoteBP := tools.BaseAPIParams(tools.RemoteCluster.URL)
		remote := cmn.Bck{Name: "copy-alias-" + trand.String(8), Provider: apc.AIS}
		tools.CreateBucket(t, tools.RemoteCluster.URL, remote, nil, true /*cleanup*/)
		bck := cmn.Bck{Name: remote.Name, Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.Alias}}
		t.Cleanup(func() { tools.EvictRemoteBucket(t, proxyURL, bck, false /*keepMD*/) })
		err := api.CopyObject(baseParams, &api.CopyArgs{
			FromBck: bckFrom, FromObjName: objFrom, ToBck: bck, ToObjName: objFrom,
		})
		tassert.CheckFatal(t, err)

		var actual bytes.Buffer
		_, err = api.GetObjectWithValidation(remoteBP, remote, objFrom, &api.GetArgs{Writer: &actual})
		tassert.CheckFatal(t, err)
		tassert.Errorf(t, bytes.Equal(data, actual.Bytes()), "copied content changed")
	})

	t.Run("remote-noop-check", func(t *testing.T) {
		tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
		bck := cmn.Bck{Name: "copy-head-" + trand.String(8), Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID}}
		tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
		tools.PutObject(t, bck, objFrom, readers.NewBytes(data), uint64(len(data)))
		smap := tools.GetClusterMap(t, proxyURL)
		smap.InitDigests()
		owner, err := smap.HrwObjName2T(meta.CloneBck(&bck), objFrom)
		tassert.CheckFatal(t, err)
		for _, test := range []struct {
			name      string
			content   []byte
			wantHeads int64
		}{
			{name: "missing"},
			{name: "different", content: []byte("different destination")},
			{name: "matching", content: data, wantHeads: 1},
		} {
			t.Run(test.name, func(t *testing.T) {
				dst := tools.GenerateObjectNameOnTarget(test.name+"-", bck, smap, owner)
				if test.content != nil {
					tools.PutObject(t, bck, dst, readers.NewBytes(test.content), uint64(len(test.content)))
				}
				before, err := api.GetDaemonStats(baseParams, owner)
				tassert.CheckFatal(t, err)
				err = api.CopyObject(baseParams, &api.CopyArgs{
					FromBck: bck, FromObjName: objFrom, ToBck: bck, ToObjName: dst,
				})
				tassert.CheckFatal(t, err)
				after, err := api.GetDaemonStats(baseParams, owner)
				tassert.CheckFatal(t, err)
				metric := apc.RemAIS + "." + stats.HeadCount
				heads := tools.GetNamedStatsVal(after, metric) - tools.GetNamedStatsVal(before, metric)
				errors := tools.GetNamedStatsVal(after, stats.ErrHeadCount) - tools.GetNamedStatsVal(before, stats.ErrHeadCount)
				tassert.Errorf(t, heads == test.wantHeads && errors == 0,
					"expected %d remote HEADs and no HEAD errors, got %d and %d", test.wantHeads, heads, errors)
				var actual bytes.Buffer
				_, err = api.GetObjectWithValidation(baseParams, bck, dst, &api.GetArgs{Writer: &actual})
				tassert.CheckFatal(t, err)
				tassert.Errorf(t, bytes.Equal(data, actual.Bytes()), "copied content changed")
			})
		}
	})
}

func TestCopyObjectConcurrentEvict(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: cliBck, Long: true})
	const (
		objSize = 128 * cos.KiB
		copies  = 8
	)
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	orig, err := api.HeadBucket(bp, cliBck, false)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		tassert.CheckError(t, setBucketChunksAndWait(bp, cliBck, &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(orig.Chunks.ObjSizeLimit), ChunkSize: apc.Ptr(orig.Chunks.ChunkSize),
		}))
	})
	for _, test := range []struct {
		name  string
		limit cos.SizeIEC
	}{
		{name: "monolithic"},
		{name: "chunked", limit: chunkPolicyLimit},
	} {
		t.Run(test.name, func(t *testing.T) {
			tassert.CheckFatal(t, setBucketChunksAndWait(bp, cliBck, &cmn.ChunksConfToSet{
				ObjSizeLimit: apc.Ptr(test.limit), ChunkSize: apc.Ptr(cos.SizeIEC(cloudMinPartSize)),
			}))
			m := ioContext{
				t: t, bck: cliBck, num: 1, prefix: "copy-evict/" + trand.String(8) + "/",
				fileSize: objSize, fixedSize: true, ordered: true,
				chunksConf: &ioCtxChunksConf{}, skipRemoteEvict: true,
			}
			m.init(false)
			t.Cleanup(func() { m.del() })
			m.remotePuts(false /*evict*/)
			src := m.objNames[0]
			var expected bytes.Buffer
			_, err := api.GetObjectWithValidation(bp, m.bck, src, &api.GetArgs{Writer: &expected})
			tassert.CheckFatal(t, err)
			dstBck := cmn.Bck{Name: "copy-evict-" + trand.String(8), Provider: apc.AIS}
			tools.CreateBucket(t, proxyURL, dstBck, nil, true /*cleanup*/)
			smap := tools.GetClusterMap(t, proxyURL)
			smap.InitDigests()
			owner, err := smap.HrwObjName2T(meta.CloneBck(&m.bck), src)
			tassert.CheckFatal(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			start, results := make(chan struct{}), make(chan error, copies+1)
			reusedDst := make(chan struct{}, 1)
			dstNames := make([]string, 0, copies)
			args := api.CopyArgs{FromBck: m.bck, FromObjName: src, ToBck: dstBck}
			for i := range copies {
				copyArgs := args
				copyArgs.ToObjName = tools.GenerateObjectNameOnTarget(fmt.Sprintf("copy-%d-", i), dstBck, smap, owner)
				dstNames = append(dstNames, copyArgs.ToObjName)
				go copyObjectEvictWorker(ctx, bp, &copyArgs, false, expected.Bytes(), start, reusedDst, results)
			}
			go copyObjectEvictWorker(ctx, bp, &args, true, expected.Bytes(), start, reusedDst, results)
			close(start)
			for range copies + 1 {
				err := <-results
				cancel() // eviction finished, or a worker failed; drain all COPY workers
				tassert.CheckError(t, err)
			}
			if t.Failed() {
				return
			}
			for i, name := range append(dstNames, src) {
				bck := dstBck
				if i == copies {
					bck = m.bck
				}
				var actual bytes.Buffer
				_, err := api.GetObjectWithValidation(bp, bck, name, &api.GetArgs{Writer: &actual})
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, bytes.Equal(expected.Bytes(), actual.Bytes()), "%s: content changed", bck.Cname(name))
				lock, err := api.CheckObjectLock(bp, bck, name)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, lock == apc.LockNone, "%s: lock not released: %d", bck.Cname(name), lock)
			}
			if test.limit == 0 {
				checkObjectMonolithic(t, bp, m.bck, src)
			} else {
				checkObjectChunked(t, bp, m.bck, src, cloudMinPartSize)
			}
		})
	}
}

func copyObjectEvictWorker(ctx context.Context, bp api.BaseParams, args *api.CopyArgs, evict bool,
	expected []byte, start <-chan struct{}, reusedDst chan struct{}, results chan<- error) {
	<-start
	for i := 0; ctx.Err() == nil; i++ {
		if evict && i >= 500 {
			// Keep evicting until a COPY has revisited an existing destination.
			select {
			case <-reusedDst:
				results <- nil
				return
			default:
			}
		}
		var err error
		if evict {
			err = api.EvictObject(bp, args.FromBck, args.FromObjName)
			if err == nil {
				var actual bytes.Buffer
				_, err = api.GetObjectWithValidation(bp, args.FromBck, args.FromObjName, &api.GetArgs{Writer: &actual})
				if err == nil && !bytes.Equal(expected, actual.Bytes()) {
					err = fmt.Errorf("%s: content changed", args.FromBck.Cname(args.FromObjName))
				}
			}
		} else {
			err = api.CopyObject(bp, args)
		}
		if err != nil {
			results <- fmt.Errorf("iteration=%d evict=%t: %w", i, evict, err)
			return
		}
		if !evict && i == 1 {
			// The second successful COPY has reached isNOP with a reused destination.
			select {
			case reusedDst <- struct{}{}:
			default:
			}
		}
	}
	results <- nil
}

func TestCopyChunkedObjectChecksum(t *testing.T) {
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	smap := tools.GetClusterMap(t, proxyURL)

	for _, test := range []struct {
		srcCksumTy string
		dstCksumTy string
		parts      int
	}{
		{cos.ChecksumCesXxh, cos.ChecksumCesXxh, 1},
		{cos.ChecksumCesXxh, cos.ChecksumSHA256, 1},
		{cos.ChecksumCesXxh, cos.ChecksumNone, 1},
		{cos.ChecksumCesXxh, cos.ChecksumCesXxh, 3},
		{cos.ChecksumCesXxh, cos.ChecksumSHA256, 3},
		{cos.ChecksumCesXxh, cos.ChecksumNone, 3},
		{cos.ChecksumCRC32C, cos.ChecksumCesXxh, 1},
		{cos.ChecksumNone, cos.ChecksumCesXxh, 3},
	} {
		t.Run(fmt.Sprintf("%s-to-%s/%d-parts", test.srcCksumTy, test.dstCksumTy, test.parts), func(t *testing.T) {
			bck := cmn.Bck{Name: "copy-checksum-" + trand.String(8), Provider: apc.AIS}
			tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(test.srcCksumTy)},
			}, true /*cleanup*/)
			data := append(bytes.Repeat([]byte("checksum"), 8*cos.KiB), []byte("unequal last part")...)
			data[len(data)/2] ^= 0xff
			const srcName = "source"
			tassert.CheckFatal(t, tools.PutMultipartObject(bp, bck, srcName, uint64(len(data)), &tools.PutObjectsArgs{
				Reader: readers.NewBytes(data), MultipartNumChunks: test.parts,
			}))
			// parallel part uploads may produce CRC32C regardless of srcCksumTy
			srcProps, err := api.HeadObjectV2(bp, bck, srcName, apc.GetPropsChecksum, api.HeadArgs{})
			tassert.CheckFatal(t, err)
			srcCksum := srcProps.ObjAttrs.Checksum()

			_, err = api.SetBucketProps(bp, bck, &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(test.dstCksumTy)},
			})
			tassert.CheckFatal(t, err)
			dstName := tools.GenerateObjectNameForTarget(srcName, "copied-", bck, smap, true /*same target*/)

			err = api.CopyObject(bp, &api.CopyArgs{FromBck: bck, FromObjName: srcName, ToBck: bck, ToObjName: dstName})
			tassert.CheckFatal(t, err)

			props, err := api.HeadObjectV2(bp, bck, dstName, apc.JoinProps(apc.GetPropsChecksum, apc.GetPropsSize), api.HeadArgs{})
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, props.Size == int64(len(data)), "expected size %d, got %d", len(data), props.Size)
			actual := props.ObjAttrs.Checksum()
			if test.dstCksumTy == cos.ChecksumNone {
				tassert.Errorf(t, cos.NoneC(actual), "expected no checksum, got %v", actual)
				return
			}
			switch ty := srcCksum.Type(); {
			case !cos.NoneC(srcCksum) && (ty == test.dstCksumTy || ty == cos.ChecksumCRC32C):
				tassert.Errorf(t, srcCksum.Equal(actual), "expected source checksum %v, got %v", srcCksum, actual)
			default:
				tassert.Fatalf(t, actual.Type() == cos.ChecksumCRC32C, "expected combined CRC32C, got %v", actual)
			}
			expected := cos.NewCksum(actual.Type(), cos.ChecksumB2S(data, actual.Type()))
			tassert.Errorf(t, expected.Equal(actual), "expected %v, got %v", expected, actual)
		})
	}
}

func TestCopyChunkedObjectInvalidSize(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiredDeployment: tools.ClusterTypeLocal})
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	smap := tools.GetClusterMap(t, proxyURL)
	initMountpaths(t, proxyURL)

	for _, test := range []struct {
		checksum string
		delta    int64
	}{
		{cos.ChecksumNone, -1},
		{cos.ChecksumNone, 1},
		{cos.ChecksumCesXxh, -1},
		{cos.ChecksumCesXxh, 1},
	} {
		t.Run(fmt.Sprintf("%s/size-delta=%d", test.checksum, test.delta), func(t *testing.T) {
			m := ioContext{
				t:          t,
				num:        1,
				fileSize:   2 * cos.KiB,
				chunksConf: &ioCtxChunksConf{numChunks: 2, multipart: true},
			}
			m.init(false /*bucket cleanup below*/)
			tools.CreateBucket(t, proxyURL, m.bck, &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{Type: apc.Ptr(test.checksum)},
			}, true /*cleanup*/)
			m.puts()
			srcName := m.objNames[0]
			chunks := m.findObjChunksOnDisk(m.bck, srcName)
			tassert.Fatalf(t, len(chunks) == 1, "expected one extra chunk, got %v", chunks)
			info, err := os.Stat(chunks[0])
			tassert.CheckFatal(t, err)
			tassert.CheckFatal(t, os.Truncate(chunks[0], info.Size()+test.delta))
			dstName := tools.GenerateObjectNameForTarget(srcName, "copied-", m.bck, smap, true /*same target*/)

			err = api.CopyObject(bp, &api.CopyArgs{FromBck: m.bck, FromObjName: srcName, ToBck: m.bck, ToObjName: dstName})
			tassert.Errorf(t, err != nil, "expected COPY to reject a chunk with size delta %d", test.delta)
			_, err = api.HeadObjectV2(bp, m.bck, dstName, apc.GetPropsSize, api.HeadArgs{})
			tassert.Errorf(t, cmn.IsStatusNotFound(err), "expected no destination object, got %v", err)
			m.validateChunksOnDisk(m.bck, dstName, 0)
		})
	}
}

func TestCopyObjectChunksAboveMaxMonolithicSize(t *testing.T) {
	const (
		maxMonoSize = int64(64 * cos.MiB)
		objSize     = maxMonoSize + 1
		chunkSize   = int64(16 * cos.MiB)
		srcName     = "legacy"
	)
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, MinTargets: 2})

	// Create a temporary bucket and restore its original chunk configuration on cleanup.
	proxyURL := tools.RandomProxyURL(t)
	bp := tools.BaseAPIParams(proxyURL)
	bck := cmn.Bck{Name: "copy-hard-limit-" + trand.String(8), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	orig, err := api.HeadBucket(bp, bck, true /*dontAddRemote*/)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		err := setBucketChunksAndWait(bp, bck, &cmn.ChunksConfToSet{
			ObjSizeLimit:      apc.Ptr(orig.Chunks.ObjSizeLimit),
			MaxMonolithicSize: apc.Ptr(orig.Chunks.MaxMonolithicSize),
			ChunkSize:         apc.Ptr(orig.Chunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})

	// Disable auto-chunking and set the hard limit above objSize, so the initial PUT is monolithic.
	err = setBucketChunksAndWait(bp, bck, &cmn.ChunksConfToSet{
		ObjSizeLimit:      apc.Ptr(cos.SizeIEC(0)),
		MaxMonolithicSize: apc.Ptr(cos.SizeIEC(2 * maxMonoSize)),
		ChunkSize:         apc.Ptr(cos.SizeIEC(chunkSize)),
	})
	tassert.CheckFatal(t, err)

	// PUT an object above the final hard limit and confirm its initial monolithic layout.
	r, err := readers.New(&readers.Arg{Type: readers.Rand, Size: objSize, CksumType: cos.ChecksumOneXxh})
	tassert.CheckFatal(t, err)
	defer r.Close()
	tools.PutObject(t, bck, srcName, r, uint64(objSize))

	props := apc.JoinProps(apc.GetPropsSize, apc.GetPropsChunked)
	src, err := api.HeadObjectV2(bp, bck, srcName, props, api.HeadArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, src.Size == objSize, "expected source size %d, got %d", objSize, src.Size)
	tassert.Fatalf(t, src.Chunks != nil && src.Chunks.ChunkCount == 0,
		"expected monolithic source, got %+v", src.Chunks)

	// Lowering the hard limit automatically rechunks the existing source.
	err = setBucketChunksAndWait(bp, bck, &cmn.ChunksConfToSet{
		MaxMonolithicSize: apc.Ptr(cos.SizeIEC(maxMonoSize)),
	})
	tassert.CheckFatal(t, err)
	src, err = api.HeadObjectV2(bp, bck, srcName, props, api.HeadArgs{})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, src.Chunks != nil && src.Chunks.ChunkCount > 0,
		"expected existing source to be rechunked, got %+v", src.Chunks)

	// Exercise both copy paths by selecting destination names whose HRW target is known.
	smap := tools.GetClusterMap(t, proxyURL)
	for _, test := range []struct {
		name       string
		sameTarget bool
	}{
		{name: "same-target", sameTarget: true},
		{name: "cross-target"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if !test.sameTarget && smap.CountActiveTs() < 2 {
				t.Skip("cross-target copy requires at least two active targets")
			}
			dstName := tools.GenerateObjectNameForTarget(srcName, test.name+"-copied", bck, smap, test.sameTarget)

			// COPY is a new write and must apply the current hard limit and configured chunk size.
			copyObjectAndCheckChunks(t, bp, bck, srcName, bck, dstName, objSize, chunkSize)

			srcLock, err := api.CheckObjectLock(bp, bck, srcName)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, srcLock == apc.LockNone, "expected source to be unlocked, got lock %d", srcLock)
			dstLock, err := api.CheckObjectLock(bp, bck, dstName)
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, dstLock == apc.LockNone, "expected destination to be unlocked, got lock %d", dstLock)
		})
	}
}

func TestCopyObjectAutoChunks(t *testing.T) {
	const (
		objCount  = 10
		objSize   = int64(64 * cos.KiB)
		chunkSize = int64(cmn.ChunkSizeMin)
	)
	tools.CheckSkip(t, &tools.SkipTestArgs{MinTargets: 2})
	proxyURL := tools.RandomProxyURL(t)
	bck := cmn.Bck{Name: "copy-object-auto-chunk-" + trand.String(8), Provider: apc.AIS}
	tools.CreateBucket(t, proxyURL, bck, &cmn.BpropsToSet{
		Chunks: &cmn.ChunksConfToSet{
			ObjSizeLimit: apc.Ptr(cos.SizeIEC(0)), // disable auto-chunking
			ChunkSize:    apc.Ptr(cos.SizeIEC(chunkSize)),
		}}, true /*cleanup*/)

	m := ioContext{
		t: t, bck: bck, num: objCount, prefix: "copy-auto-chunk/src-",
		fileSize: uint64(objSize), fixedSize: true, chunksConf: &ioCtxChunksConf{},
	}
	m.init(true /*cleanup*/)
	m.puts()
	t.Run("below-limit", func(t *testing.T) {
		copyObjectsAndCheckPolicy(t, &m, objSize+cos.KiB, chunkSize, false /*chunked*/)
	})
	t.Run("at-limit", func(t *testing.T) {
		copyObjectsAndCheckPolicy(t, &m, objSize, chunkSize, true /*chunked*/)
	})
}

func copyObjectsAndCheckPolicy(t *testing.T, m *ioContext, sizeLimit, chunkSize int64, chunked bool) {
	t.Helper()
	bp := tools.BaseAPIParams(m.proxyURL)
	err := setBucketChunksAndWait(bp, m.bck, &cmn.ChunksConfToSet{
		ObjSizeLimit: apc.Ptr(cos.SizeIEC(sizeLimit)),
	})
	tassert.CheckFatal(t, err)

	var (
		group errgroup.Group
		props = apc.JoinProps(apc.GetPropsSize, apc.GetPropsChunked)
		smap  = tools.GetClusterMap(t, m.proxyURL)
	)
	for i, srcName := range m.objNames {
		dstPrefix := fmt.Sprintf("%s-copy-%d-", srcName, sizeLimit)
		dstName := tools.GenerateObjectNameForTarget(srcName, dstPrefix, m.bck, smap, i%2 == 0)
		group.Go(func() error {
			src, err := api.HeadObjectV2(bp, m.bck, srcName, props, api.HeadArgs{})
			if err != nil {
				return fmt.Errorf("head source %s: %w", m.bck.Cname(srcName), err)
			}
			wantCount := int(cos.DivCeil(src.Size, chunkSize))
			if chunked && (src.Chunks == nil || src.Chunks.ChunkCount != wantCount || src.Chunks.MaxChunkSize != chunkSize) {
				return fmt.Errorf("expected chunked source %s, got %+v", m.bck.Cname(srcName), src.Chunks)
			}
			if !chunked && (src.Chunks == nil || src.Chunks.ChunkCount != 0) {
				return fmt.Errorf("expected monolithic source %s, got %+v", m.bck.Cname(srcName), src.Chunks)
			}
			if err := api.CopyObject(bp, &api.CopyArgs{
				FromBck: m.bck, FromObjName: srcName, ToBck: m.bck, ToObjName: dstName,
			}); err != nil {
				return fmt.Errorf("copy %s to %s: %w", m.bck.Cname(srcName), m.bck.Cname(dstName), err)
			}
			dst, err := api.HeadObjectV2(bp, m.bck, dstName, props, api.HeadArgs{})
			if err != nil {
				return fmt.Errorf("head destination %s: %w", m.bck.Cname(dstName), err)
			}
			if dst.Size != src.Size {
				return fmt.Errorf("%s: expected size %d, got %d", m.bck.Cname(dstName), src.Size, dst.Size)
			}
			if !chunked {
				if dst.Chunks == nil || dst.Chunks.ChunkCount != 0 {
					return fmt.Errorf("expected monolithic destination %s, got %+v", m.bck.Cname(dstName), dst.Chunks)
				}
				return sameObjectContent(bp, m.bck, srcName, dstName)
			}
			if dst.Chunks == nil || dst.Chunks.ChunkCount != wantCount || dst.Chunks.MaxChunkSize != chunkSize {
				return fmt.Errorf("%s: expected size %d and %d chunks of up to %s, got %+v",
					m.bck.Cname(dstName), src.Size, wantCount, cos.ToSizeIEC(chunkSize, 0), dst)
			}
			return sameObjectContent(bp, m.bck, srcName, dstName)
		})
	}
	tassert.CheckFatal(t, group.Wait())
}

func TestSameBucketName(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bckLocal   = cmn.Bck{
			Name:     cliBck.Name,
			Provider: apc.AIS,
		}
		bckRemote  = cliBck
		fileName1  = "mytestobj1.txt"
		fileName2  = "mytestobj2.txt"
		objRange   = "mytestobj{1..2}.txt"
		dataLocal  = []byte("I'm from ais:// bucket")
		dataRemote = []byte("I'm from the cloud!")
		files      = []string{fileName1, fileName2}
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: bckRemote})

	putArgsLocal := api.PutArgs{
		BaseParams: baseParams,
		Bck:        bckLocal,
		ObjName:    fileName1,
		Reader:     readers.NewBytes(dataLocal),
	}

	putArgsRemote := api.PutArgs{
		BaseParams: baseParams,
		Bck:        bckRemote,
		ObjName:    fileName1,
		Reader:     readers.NewBytes(dataRemote),
	}

	// PUT/GET/DEL Without ais bucket
	tlog.Logfln("Validating responses for non-existent ais bucket...")
	_, err := api.PutObject(&putArgsLocal)
	if err == nil {
		t.Fatalf("ais bucket %s does not exist: Expected an error.", bckLocal.String())
	}

	// PUT -> remote
	_, err = api.PutObject(&putArgsRemote)
	tassert.CheckFatal(t, err)
	putArgsRemote.ObjName = fileName2
	_, err = api.PutObject(&putArgsRemote)
	tassert.CheckFatal(t, err)
	putArgsRemote.ObjName = fileName1

	_, err = api.GetObject(baseParams, bckLocal, fileName1, nil)
	if err == nil {
		t.Fatalf("ais bucket %s does not exist: Expected an error.", bckLocal.String())
	}

	err = api.DeleteObject(baseParams, bckLocal, fileName1)
	if err == nil {
		t.Fatalf("ais bucket %s does not exist: Expected an error.", bckLocal.String())
	}

	tlog.Logfln("PrefetchList num=%d", len(files))
	{
		var msg apc.PrefetchMsg
		msg.ObjNames = files
		prefetchListID, err := api.Prefetch(baseParams, bckRemote, &msg)
		tassert.CheckFatal(t, err)
		args := xact.ArgsMsg{ID: prefetchListID, Kind: apc.ActPrefetchObjects, Timeout: tools.RebalanceTimeout}
		err = api.WaitForXaction(baseParams, &args)
		tassert.CheckFatal(t, err)
	}

	tlog.Logfln("PrefetchRange %s", objRange)
	{
		var msg apc.PrefetchMsg
		msg.Template = objRange
		prefetchRangeID, err := api.Prefetch(baseParams, bckRemote, &msg)
		tassert.CheckFatal(t, err)
		args := xact.ArgsMsg{ID: prefetchRangeID, Kind: apc.ActPrefetchObjects, Timeout: tools.RebalanceTimeout}
		err = api.WaitForXaction(baseParams, &args)
		tassert.CheckFatal(t, err)
	}

	// Verify both objects are cached locally before deletion
	for _, objName := range files {
		exists := tools.CheckObjIsPresent(proxyURL, bckRemote, objName)
		if !exists {
			t.Fatalf("Object %s should be cached locally after prefetch", objName)
		}
	}

	// delete one obj from remote, and check evictions (below)
	err = api.DeleteObject(baseParams, bckRemote, fileName1)
	tassert.CheckFatal(t, err)

	tlog.Logfln("EvictList %v", files)
	evdListMsg := &apc.EvdMsg{ListRange: apc.ListRange{ObjNames: files}}
	evictListID, err := api.EvictMultiObj(baseParams, bckRemote, evdListMsg)
	tassert.CheckFatal(t, err)

	// Wait for xaction to complete
	args := xact.ArgsMsg{ID: evictListID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	_, err = api.WaitForSnaps(baseParams, &args, args.NotRunning())
	tassert.CheckFatal(t, err)

	// Query the xaction snaps directly to get errors
	snaps, err := api.QueryXactionSnaps(baseParams, &args)
	tassert.CheckFatal(t, err)

	// Extract error from snapshots
	var statusErr string
	for _, snapList := range snaps {
		for _, snap := range snapList {
			if snap.Err != "" {
				statusErr = snap.Err
				break
			}
		}
		if statusErr != "" {
			break
		}
	}

	tlog.Logfln("Received expected evict status error: %s", statusErr)
	tassert.Errorf(t, statusErr != "", "expecting errors when not finding listed objects")

	tlog.Logfln("EvictRange")
	evdRangeMsg := &apc.EvdMsg{ListRange: apc.ListRange{ObjNames: nil, Template: objRange}}
	evictRangeID, err := api.EvictMultiObj(baseParams, bckRemote, evdRangeMsg)
	tassert.CheckFatal(t, err)
	args = xact.ArgsMsg{ID: evictRangeID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	tools.CreateBucket(t, proxyURL, bckLocal, nil, true /*cleanup*/)

	// PUT
	tlog.Logfln("PUT %s and %s -> both buckets...", fileName1, fileName2)
	_, err = api.PutObject(&putArgsLocal)
	tassert.CheckFatal(t, err)
	putArgsLocal.ObjName = fileName2
	_, err = api.PutObject(&putArgsLocal)
	tassert.CheckFatal(t, err)

	_, err = api.PutObject(&putArgsRemote)
	tassert.CheckFatal(t, err)
	putArgsRemote.ObjName = fileName2
	_, err = api.PutObject(&putArgsRemote)
	tassert.CheckFatal(t, err)

	hargs := api.HeadArgs{FltPresence: apc.FltPresent}

	// Check that ais bucket has 2 objects
	tlog.Logfln("Validating that ais bucket contains %s and %s ...", fileName1, fileName2)
	_, err = api.HeadObjectV2(baseParams, bckLocal, fileName1, apc.GetPropsName, hargs)
	tassert.CheckFatal(t, err)
	_, err = api.HeadObjectV2(baseParams, bckLocal, fileName2, apc.GetPropsName, hargs)
	tassert.CheckFatal(t, err)

	// Prefetch/Evict should work
	{
		var msg apc.PrefetchMsg
		msg.ObjNames = files
		prefetchListID, err := api.Prefetch(baseParams, bckRemote, &msg)
		tassert.CheckFatal(t, err)
		args = xact.ArgsMsg{ID: prefetchListID, Kind: apc.ActPrefetchObjects, Timeout: tools.RebalanceTimeout}
		err = api.WaitForXaction(baseParams, &args)
		tassert.CheckFatal(t, err)
	}

	evictListID, err = api.EvictMultiObj(baseParams, bckRemote, evdListMsg)
	tassert.CheckFatal(t, err)
	args = xact.ArgsMsg{ID: evictListID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	// Delete from cloud bucket
	tlog.Logfln("Deleting %s and %s from cloud bucket ...", fileName1, fileName2)
	deleteID, err := api.DeleteMultiObj(baseParams, bckRemote, evdListMsg)
	tassert.CheckFatal(t, err)
	args = xact.ArgsMsg{ID: deleteID, Kind: apc.ActDeleteObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	// Delete from ais bucket
	tlog.Logfln("Deleting %s and %s from ais bucket ...", fileName1, fileName2)
	deleteID, err = api.DeleteMultiObj(baseParams, bckLocal, evdListMsg)
	tassert.CheckFatal(t, err)
	args = xact.ArgsMsg{ID: deleteID, Kind: apc.ActDeleteObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	_, err = api.HeadObjectV2(baseParams, bckLocal, fileName1, apc.GetPropsName, hargs)
	if err == nil {
		t.Errorf("Object %s not deleted", fileName1)
	} else if !isErrNotFound(err) {
		t.Errorf("HEAD(deleted-object %q) returns a wrong error type: %v (%T)", fileName1, err, err)
	}

	_, err = api.HeadObjectV2(baseParams, bckLocal, fileName2, apc.GetPropsName, hargs)
	if err == nil {
		t.Errorf("Object %s not deleted", fileName2)
	} else if status := api.HTTPStatus(err); status != http.StatusNotFound {
		t.Errorf("HEAD(deleted-object %q): expected status 404, got %d: %v (%T)", fileName2, status, err, err)
	}

	hargsRemote := api.HeadArgs{FltPresence: apc.FltExists}
	_, err = api.HeadObjectV2(baseParams, bckRemote, fileName1, apc.GetPropsName, hargsRemote)
	if err == nil {
		t.Errorf("remote file %s not deleted", fileName1)
	}
	_, err = api.HeadObjectV2(baseParams, bckRemote, fileName2, apc.GetPropsName, hargsRemote)
	if err == nil {
		t.Errorf("remote file %s not deleted", fileName2)
	}
}

func Test_SameAISAndRemoteBucketName(t *testing.T) {
	var (
		defLocalProps  cmn.BpropsToSet
		defRemoteProps cmn.BpropsToSet

		bckLocal = cmn.Bck{
			Name:     cliBck.Name,
			Provider: apc.AIS,
		}
		bckRemote  = cliBck
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		fileName   = "mytestobj1.txt"
		dataLocal  = []byte("im local")
		dataRemote = []byte("I'm from the cloud!")
		msg        = &apc.LsoMsg{Props: "size,status", Prefix: "my"}
		found      = false
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: bckRemote})

	tools.CreateBucket(t, proxyURL, bckLocal, nil, true /*cleanup*/)

	bucketPropsLocal := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{
			Type: apc.Ptr(cos.ChecksumNone),
		},
	}
	bucketPropsRemote := &cmn.BpropsToSet{}

	// Put
	tlog.Logfln("PUT %s => %s", fileName, bckLocal.String())
	putArgs := api.PutArgs{
		BaseParams: baseParams,
		Bck:        bckLocal,
		ObjName:    fileName,
		Reader:     readers.NewBytes(dataLocal),
	}
	_, err := api.PutObject(&putArgs)
	tassert.CheckFatal(t, err)

	resLocal, err := api.ListObjects(baseParams, bckLocal, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	tlog.Logfln("PUT %s => %s", fileName, bckRemote.String())
	putArgs = api.PutArgs{
		BaseParams: baseParams,
		Bck:        bckRemote,
		ObjName:    fileName,
		Reader:     readers.NewBytes(dataRemote),
	}
	_, err = api.PutObject(&putArgs)
	tassert.CheckFatal(t, err)

	resRemote, err := api.ListObjects(baseParams, bckRemote, msg, api.ListArgs{})
	tassert.CheckFatal(t, err)

	if len(resLocal.Entries) != 1 {
		t.Fatalf("Expected number of files in ais bucket (%s) does not match: expected %v, got %v",
			bckRemote.String(), 1, len(resLocal.Entries))
	}

	for _, en := range resRemote.Entries {
		if en.Name == fileName {
			found = true
			break
		}
	}

	if !found {
		t.Fatalf("File (%s) not found in cloud bucket (%s)", fileName, bckRemote.String())
	}

	// Get
	oahLocal, err := api.GetObject(baseParams, bckLocal, fileName, nil)
	tassert.CheckFatal(t, err)
	lenLocal := oahLocal.Size()
	oahRemote, err := api.GetObject(baseParams, bckRemote, fileName, nil)
	tassert.CheckFatal(t, err)
	lenRemote := oahRemote.Size()

	if lenLocal == lenRemote {
		t.Errorf("Local file and cloud file have same size, expected: local (%v) cloud (%v) got: local (%v) cloud (%v)",
			len(dataLocal), len(dataRemote), lenLocal, lenRemote)
	}

	// Delete
	err = api.DeleteObject(baseParams, bckRemote, fileName)
	tassert.CheckFatal(t, err)

	oahLocal, err = api.GetObject(baseParams, bckLocal, fileName, nil)
	tassert.CheckFatal(t, err)
	lenLocal = oahLocal.Size()

	// Check that local object still exists
	if lenLocal != int64(len(dataLocal)) {
		t.Errorf("Local file %s deleted", fileName)
	}

	// Check that cloud object is deleted
	_, err = api.HeadObjectV2(baseParams, bckRemote, fileName, apc.GetPropsName, api.HeadArgs{FltPresence: apc.FltExistsOutside})
	if err == nil {
		t.Errorf("Remote object %s not deleted", fileName)
	} else if !isErrNotFound(err) {
		t.Errorf("HEAD(deleted-remote-object %q) returns a wrong error type: %v (%T)", fileName, err, err)
	}

	// Set Props Object
	_, err = api.SetBucketProps(baseParams, bckLocal, bucketPropsLocal)
	tassert.CheckFatal(t, err)

	_, err = api.SetBucketProps(baseParams, bckRemote, bucketPropsRemote)
	tassert.CheckFatal(t, err)

	// Validate ais bucket props are set
	localProps, err := api.HeadBucket(baseParams, bckLocal, true /* don't add */)
	tassert.CheckFatal(t, err)
	validateBucketProps(t, bucketPropsLocal, localProps)

	// Validate cloud bucket props are set
	cloudProps, err := api.HeadBucket(baseParams, bckRemote, true /* don't add */)
	tassert.CheckFatal(t, err)
	validateBucketProps(t, bucketPropsRemote, cloudProps)

	// Reset ais bucket props and validate they are reset
	_, err = api.ResetBucketProps(baseParams, bckLocal)
	tassert.CheckFatal(t, err)
	localProps, err = api.HeadBucket(baseParams, bckLocal, true /* don't add */)
	tassert.CheckFatal(t, err)
	validateBucketProps(t, &defLocalProps, localProps)

	// Check if cloud bucket props remain the same
	cloudProps, err = api.HeadBucket(baseParams, bckRemote, true /* don't add */)
	tassert.CheckFatal(t, err)
	validateBucketProps(t, bucketPropsRemote, cloudProps)

	// Reset cloud bucket props
	_, err = api.ResetBucketProps(baseParams, bckRemote)
	tassert.CheckFatal(t, err)
	cloudProps, err = api.HeadBucket(baseParams, bckRemote, true /* don't add */)
	tassert.CheckFatal(t, err)
	validateBucketProps(t, &defRemoteProps, cloudProps)

	// Check if ais bucket props remain the same
	localProps, err = api.HeadBucket(baseParams, bckLocal, true /* don't add */)
	tassert.CheckFatal(t, err)
	validateBucketProps(t, &defLocalProps, localProps)
}

func Test_coldgetmd5(t *testing.T) {
	var (
		m = ioContext{
			t:        t,
			bck:      cliBck,
			num:      5,
			fileSize: largeFileSize,
			prefix:   "md5/obj-",
		}
		totalSize  = int64(uint64(m.num) * m.fileSize)
		proxyURL   = tools.RandomProxyURL(t)
		propsToSet *cmn.BpropsToSet
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck})

	m.initAndSaveState(true /*cleanup*/)

	baseParams := tools.BaseAPIParams(proxyURL)
	p, err := api.HeadBucket(baseParams, m.bck, false /* don't add */)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		propsToSet = &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				ValidateColdGet: apc.Ptr(p.Cksum.ValidateColdGet),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckError(t, err)
		m.del()
	})

	m.remotePuts(true /*evict*/)

	// Disable Cold Get Validation
	if p.Cksum.ValidateColdGet {
		propsToSet = &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				ValidateColdGet: apc.Ptr(false),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
	}

	start := time.Now()
	m.gets(nil /*api.GetArgs*/, false /*withValidation*/)
	tlog.Logfln("GET %s without MD5 validation: %v", cos.IEC(totalSize, 0), time.Since(start))

	m.evict()

	// Enable cold get validation.
	propsToSet = &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{
			ValidateColdGet: apc.Ptr(true),
		},
	}
	_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
	tassert.CheckFatal(t, err)

	start = time.Now()
	m.gets(nil /*api.GetArgs*/, true /*withValidation*/)
	tlog.Logfln("GET %s with MD5 validation:    %v", cos.IEC(totalSize, 0), time.Since(start))
}

func TestColdGetChunked(t *testing.T) {
	const (
		chunkSize = 16 * cos.MiB
		autoLimit = 32 * cos.MiB
		smallSize = 24 * cos.MiB
		largeSize = 48 * cos.MiB
		hardLimit = 64 * cos.MiB
	)

	tests := []struct {
		name          string
		objSize       uint64 // object size
		objSizeLimit  uint64 // auto-chunking threshold (zero disables)
		maxMonoSize   uint64 // hard limit (zero uses the default)
		multipart     bool   // explicitly upload multipart objects
		contentSHA    bool   // regular PUT with a whole-object SHA256 header
		evict         bool   // evict after provision
		expectChunked bool
		longOnly      bool // run only with long tests
	}{
		// max_monolithic_size only: keep large-object coverage in long tests.
		{name: "maxmono/multipart-cold-above", objSize: hardLimit + 1, maxMonoSize: hardLimit, multipart: true, evict: true, expectChunked: true, longOnly: true},
		{name: "maxmono/multipart-cold-below", objSize: largeSize, maxMonoSize: hardLimit, multipart: true, evict: true, longOnly: true},
		{name: "maxmono/put-cold-above", objSize: hardLimit + 1, maxMonoSize: hardLimit, evict: true, expectChunked: true, longOnly: true},
		{name: "maxmono/put-cold-below", objSize: largeSize, maxMonoSize: hardLimit, evict: true, longOnly: true},
		{name: "maxmono/multipart-warm-above", objSize: hardLimit + 1, maxMonoSize: hardLimit, multipart: true, expectChunked: true, longOnly: true},
		{name: "maxmono/multipart-warm-below", objSize: largeSize, maxMonoSize: hardLimit, multipart: true, expectChunked: true, longOnly: true},
		{name: "maxmono/put-warm-above", objSize: hardLimit + 1, maxMonoSize: hardLimit, expectChunked: true, longOnly: true},
		{name: "maxmono/put-warm-below", objSize: largeSize, maxMonoSize: hardLimit, longOnly: true},

		// objsize_limit only: use small objects so all cases run in short tests.
		{name: "objsize/multipart-cold-below", objSize: smallSize, objSizeLimit: autoLimit, multipart: true, evict: true},
		{name: "objsize/multipart-cold-at", objSize: autoLimit, objSizeLimit: autoLimit, multipart: true, evict: true, expectChunked: true},
		{name: "objsize/multipart-cold-above", objSize: largeSize, objSizeLimit: autoLimit, multipart: true, evict: true, expectChunked: true},
		{name: "objsize/put-cold-below", objSize: smallSize, objSizeLimit: autoLimit, evict: true},
		{name: "objsize/put-cold-at", objSize: autoLimit, objSizeLimit: autoLimit, evict: true, expectChunked: true},
		{name: "objsize/put-cold-above", objSize: largeSize, objSizeLimit: autoLimit, evict: true, expectChunked: true},
		{name: "objsize/multipart-warm-below", objSize: smallSize, objSizeLimit: autoLimit, multipart: true, expectChunked: true},
		{name: "objsize/multipart-warm-above", objSize: largeSize, objSizeLimit: autoLimit, multipart: true, expectChunked: true},
		{name: "objsize/put-warm-below", objSize: smallSize, objSizeLimit: autoLimit},
		{name: "objsize/put-warm-above", objSize: largeSize, objSizeLimit: autoLimit, expectChunked: true, contentSHA: true},

		// Both limits set: cold GET follows the policy; warm GET preserves the source layout.
		{name: "both/multipart-cold-below-soft", objSize: smallSize, objSizeLimit: autoLimit, maxMonoSize: hardLimit, multipart: true, evict: true},
		{name: "both/put-cold-at-soft", objSize: autoLimit, objSizeLimit: autoLimit, maxMonoSize: hardLimit, evict: true, expectChunked: true},
		{name: "both/multipart-warm-below-soft", objSize: smallSize, objSizeLimit: autoLimit, maxMonoSize: hardLimit, multipart: true, expectChunked: true},
		{name: "both/put-warm-above-soft", objSize: largeSize, objSizeLimit: autoLimit, maxMonoSize: hardLimit, expectChunked: true},
		{name: "both/put-cold-above-hard", objSize: hardLimit + 1, objSizeLimit: autoLimit, maxMonoSize: hardLimit, evict: true, expectChunked: true, longOnly: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				numObjs  = 1
				proxyURL = tools.RandomProxyURL(t)
			)

			m := ioContext{
				t:             t,
				bck:           cliBck,
				num:           numObjs,
				fileSizeRange: [2]uint64{tt.objSize, tt.objSize},
				prefix:        "coldget-chunked/" + tt.name + trand.String(5),
				getErrIsFatal: true,
				chunksConf:    &ioCtxChunksConf{},
			}

			tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck, Long: tt.longOnly})

			// Configure source provisioning
			if tt.multipart {
				m.chunksConf = &ioCtxChunksConf{
					numChunks: int(cos.DivCeil(int64(tt.objSize), int64(chunkSize))),
					multipart: true,
				}
			}

			m.init(true /*cleanup*/)
			initMountpaths(t, proxyURL)
			baseParams := tools.BaseAPIParams(proxyURL)

			// Save original bucket props for cleanup
			p, err := api.HeadBucket(baseParams, m.bck, false)
			tassert.CheckFatal(t, err)

			// Configure bucket chunking properties and wait for the automatic rechunk.
			err = setBucketChunksAndWait(baseParams, m.bck, &cmn.ChunksConfToSet{
				ObjSizeLimit:      apc.Ptr(cos.SizeIEC(tt.objSizeLimit)),
				MaxMonolithicSize: apc.Ptr(cos.SizeIEC(tt.maxMonoSize)),
				ChunkSize:         apc.Ptr(cos.SizeIEC(chunkSize)),
			})
			tassert.CheckFatal(t, err)

			t.Cleanup(func() {
				err := setBucketChunksAndWait(baseParams, m.bck, &cmn.ChunksConfToSet{
					ObjSizeLimit:      apc.Ptr(p.Chunks.ObjSizeLimit),
					MaxMonolithicSize: apc.Ptr(p.Chunks.MaxMonolithicSize),
					ChunkSize:         apc.Ptr(p.Chunks.ChunkSize),
				})
				tassert.CheckError(t, err)
			})

			// Provision objects to remote backend
			tlog.Logfln("Provisioning %d objects (multipart=%v, size=%s, evict=%v)...", numObjs, tt.multipart, cos.ToSizeIEC(int64(tt.objSize), 0), tt.evict)
			var wholeSHA string
			if tt.contentSHA {
				reader, err := readers.New(&readers.Arg{Type: readers.Rand, Size: int64(tt.objSize), CksumType: p.Cksum.Type})
				tassert.CheckFatal(t, err)
				h := sha256.New()
				_, err = io.Copy(h, reader)
				tassert.CheckFatal(t, err)
				wholeSHA = hex.EncodeToString(h.Sum(nil))
				_, err = reader.Seek(0, io.SeekStart)
				tassert.CheckFatal(t, err)
				m.objNames = append(m.objNames, m.prefix+"-sha256")
				// Automatic parts must not validate against the whole-object digest.
				_, err = api.PutObject(&api.PutArgs{
					BaseParams: baseParams, Bck: m.bck, ObjName: m.objNames[0],
					Reader: reader, Size: tt.objSize, Cksum: reader.Cksum(),
					Header: http.Header{cos.S3HdrContentSHA256: []string{wholeSHA}},
				})
				tassert.CheckFatal(t, err)
			} else {
				m.remotePuts(false /*evict*/)
			}

			if tt.evict {
				err = api.EvictRemoteBucket(baseParams, m.bck, true /*keepMD*/)
				tassert.CheckFatal(t, err)
				tlog.Logln("Performing cold GET...")
			} else {
				tlog.Logln("Performing warm GET...")
			}
			if tt.contentSHA {
				h := sha256.New()
				m.gets(&api.GetArgs{Writer: h}, true)
				tassert.Errorf(t, hex.EncodeToString(h.Sum(nil)) == wholeSHA, "automatic chunk upload changed object content")
			} else {
				m.gets(nil, true)
			}

			if tt.expectChunked {
				expectedChunkSize := int64(chunkSize)
				if tt.multipart && !tt.evict { // warm GET preserves the client multipart part size
					expectedChunkSize = cos.DivCeil(int64(tt.objSize), int64(m.chunksConf.numChunks))
				}
				wantCount := int(cos.DivCeil(int64(tt.objSize), expectedChunkSize))
				for _, objName := range m.objNames {
					checkObjectChunked(t, baseParams, m.bck, objName, expectedChunkSize)
					chunks := m.findObjChunksOnDisk(m.bck, objName)
					tassert.Fatalf(t, len(chunks) == wantCount-1,
						"expected %d chunk files for %s, found %d", wantCount-1, objName, len(chunks))
				}
			} else {
				for _, objName := range m.objNames {
					checkObjectMonolithic(t, baseParams, m.bck, objName)
				}
			}

			tlog.Logfln("Test case '%s' completed successfully!", tt.name)
		})
	}
}

func TestCopyRemoteObjectHardLimitSameTarget(t *testing.T) {
	const (
		chunkSize   = 16 * cos.MiB
		maxMonoSize = 64 * cos.MiB
		objSize     = maxMonoSize + 1
	)
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		m          = ioContext{
			t:         t,
			bck:       cliBck,
			num:       1,
			fileSize:  objSize,
			fixedSize: true,
			ordered:   true,
			prefix:    "copy-remote-hard-limit/" + trand.String(5),
		}
	)
	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck, Long: true})
	m.init(true /*cleanup*/)
	m.remotePuts(true /*evict*/)

	orig, err := api.HeadBucket(baseParams, m.bck, true /*dontAddRemote*/)
	tassert.CheckFatal(t, err)
	t.Cleanup(func() {
		err := setBucketChunksAndWait(baseParams, m.bck, &cmn.ChunksConfToSet{
			ObjSizeLimit:      apc.Ptr(orig.Chunks.ObjSizeLimit),
			MaxMonolithicSize: apc.Ptr(orig.Chunks.MaxMonolithicSize),
			ChunkSize:         apc.Ptr(orig.Chunks.ChunkSize),
		})
		tassert.CheckError(t, err)
	})
	err = setBucketChunksAndWait(baseParams, m.bck, &cmn.ChunksConfToSet{
		ObjSizeLimit:      apc.Ptr(cos.SizeIEC(0)),
		MaxMonolithicSize: apc.Ptr(cos.SizeIEC(maxMonoSize)),
		ChunkSize:         apc.Ptr(cos.SizeIEC(chunkSize)),
	})
	tassert.CheckFatal(t, err)

	srcName := m.prefix + "0"
	smap := tools.GetClusterMap(t, proxyURL)
	// Same bucket lets the placement helper deterministically exercise the local reader-copy path.
	dstName := tools.GenerateObjectNameForTarget(srcName, m.prefix+"copied-", m.bck, smap, true /*same target*/)
	copyObjectAndCheckChunks(t, baseParams, m.bck, srcName, m.bck, dstName, objSize, chunkSize)
}

func copyObjectAndCheckChunks(t *testing.T, bp api.BaseParams, srcBck cmn.Bck, srcName string,
	dstBck cmn.Bck, dstName string, objSize, chunkSize int64) {
	err := api.CopyObject(bp, &api.CopyArgs{
		FromBck: srcBck, FromObjName: srcName, ToBck: dstBck, ToObjName: dstName,
	})
	tassert.CheckFatal(t, err)

	props := apc.JoinProps(apc.GetPropsChunked, apc.GetPropsSize)
	op, err := api.HeadObjectV2(bp, dstBck, dstName, props, api.HeadArgs{FltPresence: apc.FltPresent})
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, op.Size == objSize, "expected destination size %d, got %d", objSize, op.Size)
	expected := int(cos.DivCeil(objSize, chunkSize))
	tassert.Fatalf(t, op.Chunks != nil && op.Chunks.ChunkCount == expected,
		"expected %d destination chunks, got %+v", expected, op.Chunks)
	tassert.Fatalf(t, op.Chunks.MaxChunkSize == chunkSize,
		"expected maximum chunk size %d, got %d", chunkSize, op.Chunks.MaxChunkSize)
}

func TestHeadBucket(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     testBucketName,
			Provider: apc.AIS,
		}
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	bckPropsToSet := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{
			ValidateWarmGet: apc.Ptr(true),
		},
		LRU: &cmn.LRUConfToSet{
			Enabled: apc.Ptr(true),
		},
	}
	_, err := api.SetBucketProps(baseParams, bck, bckPropsToSet)
	tassert.CheckFatal(t, err)

	p, err := api.HeadBucket(baseParams, bck, false /* don't add */)
	tassert.CheckFatal(t, err)

	validateBucketProps(t, bckPropsToSet, p)
}

func TestHeadRemoteBucket(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cliBck
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: bck})

	bckPropsToSet := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{
			ValidateWarmGet: apc.Ptr(true),
			ValidateColdGet: apc.Ptr(true),
		},
		LRU: &cmn.LRUConfToSet{
			Enabled: apc.Ptr(true),
		},
	}
	_, err := api.SetBucketProps(baseParams, bck, bckPropsToSet)
	tassert.CheckFatal(t, err)
	defer resetBucketProps(t, proxyURL, bck)

	p, err := api.HeadBucket(baseParams, bck, true /* don't add */)
	tassert.CheckFatal(t, err)
	validateBucketProps(t, bckPropsToSet, p)
}

func TestHeadNonexistentBucket(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	bucket, err := tools.GenerateNonexistentBucketName("head", baseParams)
	tassert.CheckFatal(t, err)

	bck := cmn.Bck{
		Name:     bucket,
		Provider: apc.AIS,
	}

	_, err = api.HeadBucket(baseParams, bck, true /* don't add */)
	if err == nil {
		t.Fatal("Expected an error, but go no errors.")
	}

	status := api.HTTPStatus(err)
	if status != http.StatusNotFound {
		t.Errorf("Expected status %d, got %d", http.StatusNotFound, status)
	}
}

// 1.	PUT file
// 2.	Change contents of the file or change XXHash
// 3.	GET file.
// NOTE: The following test can only work when running on a local setup
// (targets are co-located with where this test is running from, because
// it searches a local oldFileIfo system).
func TestChecksumValidateOnWarmGetForRemoteBucket(t *testing.T) {
	var (
		m = ioContext{
			t:        t,
			bck:      cliBck,
			num:      3,
			fileSize: cos.KiB,
			prefix:   "cksum/obj-",
		}

		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	m.init(true /*cleanup*/)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck})
	if docker.IsRunning() {
		t.Skipf("test %q requires xattrs to be set, doesn't work with docker", t.Name())
	}

	p, err := api.HeadBucket(baseParams, m.bck, false /* don't add */)
	tassert.CheckFatal(t, err)

	_ = mock.NewTarget(mock.NewBaseBownerMock(
		meta.NewBck(
			m.bck.Name, m.bck.Provider, cmn.NsGlobal,
			&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumCesXxh}, Extra: p.Extra, BID: 0xa73b9f11},
		),
	))

	initMountpaths(t, proxyURL)

	m.puts()

	t.Cleanup(func() {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				Type:            apc.Ptr(p.Cksum.Type),
				ValidateWarmGet: apc.Ptr(p.Cksum.ValidateWarmGet),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckError(t, err)
		m.del()
	})

	objName := m.nextObjName()
	_, err = api.GetObjectWithValidation(baseParams, m.bck, objName, nil)
	tassert.CheckError(t, err)

	if !p.Cksum.ValidateWarmGet {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				ValidateWarmGet: apc.Ptr(true),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
	}

	fqn := m.findObjOnDisk(m.bck, objName)
	tools.CheckPathExists(t, fqn, false /*dir*/)
	oldFileInfo, _ := os.Stat(fqn)

	// Test when the contents of the file are changed
	tlog.Logfln("Changing contents of the file [%s]: %s", objName, fqn)
	err = os.WriteFile(fqn, []byte("Contents of this file have been changed."), cos.PermRWR)
	tassert.CheckFatal(t, err)
	validateGETUponFileChangeForChecksumValidation(t, proxyURL, objName, fqn, oldFileInfo)

	// Test when the xxHash of the file is changed
	objName = m.nextObjName()
	fqn = m.findObjOnDisk(m.bck, objName)
	tools.CheckPathExists(t, fqn, false /*dir*/)
	oldFileInfo, _ = os.Stat(fqn)

	tlog.Logfln("Changing file xattr[%s]: %s", objName, fqn)
	err = tools.SetXattrCksum(fqn, m.bck, cos.NewCksum(cos.ChecksumCesXxh, "deadbeefcafebabe"))
	tassert.CheckError(t, err)
	validateGETUponFileChangeForChecksumValidation(t, proxyURL, objName, fqn, oldFileInfo)

	// Test for no checksum algo
	objName = m.nextObjName()
	fqn = m.findObjOnDisk(m.bck, objName)

	if p.Cksum.Type != cos.ChecksumNone {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				Type: apc.Ptr(cos.ChecksumNone),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
	}

	tlog.Logfln("Changing file xattr[%s]: %s", objName, fqn)
	err = tools.SetXattrCksum(fqn, m.bck, cos.NewCksum(cos.ChecksumCesXxh, "badc0ffee0ddf00d"))
	tassert.CheckError(t, err)

	_, err = api.GetObject(baseParams, m.bck, objName, nil)
	tassert.Errorf(t, err == nil, "A GET on an object when checksum algo is none should pass. Error: %v", err)
}

func TestValidateOnWarmGetRemoteBucket(t *testing.T) {
	var (
		m = ioContext{
			t:        t,
			bck:      cliBck,
			num:      10,
			fileSize: cos.KiB,
			prefix:   "validate/obj-",
		}

		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	m.init(true /*cleanup*/)

	tools.CheckSkip(t, &tools.SkipTestArgs{CloudBck: true, Bck: m.bck})
	if docker.IsRunning() {
		t.Skipf("test %q requires xattrs to be set, doesn't work with docker", t.Name())
	}
	if m.chunksConf != nil {
		t.Skipf("skipping %s: relies on 'initMountpaths/findObjOnDisk' to modify content and cannot work with chunked objects", t.Name())
	}

	p, err := api.HeadBucket(baseParams, m.bck, false /*don't add*/)
	tassert.CheckFatal(t, err)

	tMock := mock.NewTarget(mock.NewBaseBownerMock(
		meta.NewBck(
			m.bck.Name, m.bck.Provider, cmn.NsGlobal,
			&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumCesXxh}, Extra: p.Extra, BID: 0xa73b9f11},
		),
	))

	// add mock backend
	var mockBackend core.Backend
	switch m.bck.Provider {
	case apc.AWS:
		mockBackend, _ = backend.NewAWS(tMock, mock.NewStatsTracker(), false /*starting up*/)
	case apc.GCP:
		mockBackend, _ = backend.NewGCP(tMock, mock.NewStatsTracker(), false /*starting up*/)
	case apc.Azure:
		mockBackend, _ = backend.NewAzure(tMock, mock.NewStatsTracker(), false /*starting up*/)
	case apc.OCI:
		mockBackend, _ = backend.NewOCI(tMock, mock.NewStatsTracker(), false /*starting up*/)
	default:
		t.Fatalf("unexpected backend provider %q", m.bck.Provider)
	}
	tMock.Backends = map[string]core.Backend{m.bck.Provider: mockBackend}

	initMountpaths(t, proxyURL)

	m.puts()

	if !p.Cksum.ValidateWarmGet {
		propsToSet := &cmn.BpropsToSet{
			Versioning: &cmn.VersionConfToSet{ValidateWarmGet: apc.Ptr(true)},
			Cksum: &cmn.CksumConfToSet{
				Type:            apc.Ptr(cos.ChecksumCesXxh),
				ValidateWarmGet: apc.Ptr(true),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
	}
	t.Cleanup(func() {
		propsToSet := &cmn.BpropsToSet{
			Versioning: &cmn.VersionConfToSet{
				ValidateWarmGet: apc.Ptr(p.Versioning.ValidateWarmGet),
			},
			Cksum: &cmn.CksumConfToSet{
				Type:            apc.Ptr(p.Cksum.Type),
				ValidateWarmGet: apc.Ptr(p.Cksum.ValidateWarmGet),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckError(t, err)
		m.del()
	})

	// FIXME: We should also have tests for `ColdGetEnabled`.

	t.Run("ColdGetDisabled", func(t *testing.T) {
		propsToSet := &cmn.BpropsToSet{Features: apc.Ptr(feat.DisableColdGET)}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
		t.Cleanup(func() {
			propsToSet := &cmn.BpropsToSet{Features: apc.Ptr(p.Features)}
			_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
			tassert.CheckError(t, err)
		})

		for name, test := range map[string]struct {
			beforeTest func(*testing.T)
			modify     func(*testing.T, *core.LOM)
		}{
			"checksum": {modify: func(_ *testing.T, lom *core.LOM) {
				lom.SetCksum(cos.NewCksum(cos.ChecksumCesXxh, "deadbeefcafebabe"))
			}},
			"local_content": {modify: func(t *testing.T, lom *core.LOM) {
				err := os.WriteFile(lom.FQN, []byte("modified"), cos.PermRWR)
				tassert.CheckFatal(t, err)
			}},
			"remote_content": {
				modify: func(t *testing.T, lom *core.LOM) {
					if tMock.Backend(lom.Bck()) == nil {
						t.Skipf(`Skipping because tests are not built with '-tags="%s"' option`, lom.Bck().Provider)
					}

					r := io.NopCloser(bytes.NewReader([]byte("modified")))
					_, err := tMock.Backend(lom.Bck()).PutObj(t.Context(), r, lom, nil)
					tassert.CheckFatal(t, err)
				},
			},
			"remote_version": {
				beforeTest: func(t *testing.T) {
					if !p.Versioning.Enabled {
						t.Skip("Validation is not enabled for this bucket")
					}
				},
				modify: func(t *testing.T, lom *core.LOM) {
					// We override remote object with the same content - it should
					// bump the version without changing the other metadata.
					data, err := os.ReadFile(lom.FQN)
					tassert.CheckFatal(t, err)
					r := io.NopCloser(bytes.NewReader(data))
					backend := tMock.Backend(lom.Bck())

					if backend == nil {
						t.Skipf("Warning: mock backend is nil, most likely reason: missing build tag\n"+
							"(try running this test with -tags=%q)\n\n", "debug,aws,gcp,azure")
					}

					_, err = backend.PutObj(t.Context(), r, lom, nil)
					tassert.CheckFatal(t, err)
				},
			},
		} {
			t.Run(name, func(t *testing.T) {
				if test.beforeTest != nil {
					test.beforeTest(t)
				}

				objName := m.nextObjName()

				// Modify local version.
				fqn := m.findObjOnDisk(m.bck, objName)
				tools.ModifyLOM(t, fqn, m.bck, test.modify)

				// Make sure that object is not returned.
				_, err = api.GetObjectWithValidation(baseParams, m.bck, objName, nil)
				tassert.Fatalf(t, err != nil, "Expected error to occur")
			})
		}
	})
}

func TestEvictRemoteBucket(t *testing.T) {
	t.Run("Cloud/KeepMD", func(t *testing.T) { testEvictRemoteBucket(t, cliBck, true) })
	t.Run("Cloud/DeleteMD", func(t *testing.T) { testEvictRemoteBucket(t, cliBck, false) })
	t.Run("RemoteAIS", testEvictRemoteAISBucket)
	t.Run("MultiObject", testEvictMultiObject)
}

func testEvictRemoteAISBucket(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
	bck := cmn.Bck{
		Name:     trand.String(10),
		Provider: apc.AIS,
		Ns: cmn.Ns{
			UUID: tools.RemoteCluster.UUID,
		},
	}
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	testEvictRemoteBucket(t, bck, false)
}

func testEvictRemoteBucket(t *testing.T, bck cmn.Bck, keepMD bool) {
	var (
		m = ioContext{
			t:        t,
			bck:      bck,
			num:      10,
			fileSize: largeFileSize,
			prefix:   "evict/obj-",
		}
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: m.bck})
	m.initAndSaveState(true /*cleanup*/)

	t.Cleanup(func() {
		m.del()
		resetBucketProps(t, proxyURL, m.bck)
	})

	m.remotePuts(false /*evict*/)

	// Test property, mirror is disabled for cloud bucket that hasn't been accessed,
	// even if system config says otherwise
	_, err := api.SetBucketProps(baseParams, m.bck, &cmn.BpropsToSet{
		Mirror: &cmn.MirrorConfToSet{Enabled: apc.Ptr(true)},
	})
	tassert.CheckFatal(t, err)

	bProps, err := api.HeadBucket(baseParams, m.bck, true /* don't add */)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, bProps.Mirror.Enabled, "test property hasn't changed")

	// Wait for async mirroring to finish
	flt := xact.ArgsMsg{Kind: apc.ActMakeNCopies, Bck: m.bck}
	api.WaitForSnapsIdle(baseParams, &flt)
	time.Sleep(time.Second)

	err = api.EvictRemoteBucket(baseParams, m.bck, keepMD)
	tassert.CheckFatal(t, err)

	for _, objName := range m.objNames {
		exists := tools.CheckObjIsPresent(proxyURL, m.bck, objName)
		tassert.Errorf(t, !exists, "object remains cached: %s", objName)
	}
	bProps, err = api.HeadBucket(baseParams, m.bck, true /* don't add */)
	tassert.CheckFatal(t, err)
	if keepMD {
		tassert.Fatalf(t, bProps.Mirror.Enabled, "test property was reset")
	} else {
		tassert.Fatalf(t, !bProps.Mirror.Enabled, "test property not reset")
	}
}

func testEvictMultiObject(t *testing.T) {
	var (
		bck        = cliBck
		prefix     = "evict-multi/" + trand.String(12) + "/"
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{RemoteBck: true, Bck: bck})
	m := ioContext{t: t, bck: bck, prefix: prefix}
	t.Cleanup(func() { m.del(-1, 0) })

	names := []string{
		"obj1.txt", "obj2.txt", "test_prefix_1.txt", "test_prefix_2.txt", "single_obj.txt",
		"template_001.txt", "template_002.txt", "keepmd_test.txt", "nonrec/file.txt",
		"nonrec/deep/file.txt", "nested/deep/file.txt",
	}
	for _, name := range names {
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    prefix + name,
			Reader:     readers.NewBytes([]byte(name)),
		})
		tassert.CheckFatal(t, err)
	}

	for _, objName := range names {
		exists := tools.CheckObjIsPresent(proxyURL, bck, prefix+objName)
		tassert.Fatalf(t, exists, "object should be cached: %s", objName)
	}

	// Evict specific objects using list
	tlog.Logln("Testing evict with object list...")
	evdListMsg := &apc.EvdMsg{ListRange: apc.ListRange{ObjNames: []string{prefix + "obj1.txt", prefix + "obj2.txt"}}}
	evictListID, err := api.EvictMultiObj(baseParams, bck, evdListMsg)
	tassert.CheckFatal(t, err)
	time.Sleep(time.Second)
	args := xact.ArgsMsg{ID: evictListID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	for _, objName := range []string{"obj1.txt", "obj2.txt"} {
		exists := tools.CheckObjIsPresent(proxyURL, bck, prefix+objName)
		tassert.Errorf(t, !exists, "object should be evicted: %s", objName)
	}

	// Evict with prefix (template without ranges)
	tlog.Logln("Testing evict with prefix...")
	evdPrefixMsg := &apc.EvdMsg{ListRange: apc.ListRange{Template: prefix + "test_prefix_"}}
	evictPrefixID, err := api.EvictMultiObj(baseParams, bck, evdPrefixMsg)
	tassert.CheckFatal(t, err)
	time.Sleep(time.Second)
	args = xact.ArgsMsg{ID: evictPrefixID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	for _, objName := range []string{"test_prefix_1.txt", "test_prefix_2.txt"} {
		exists := tools.CheckObjIsPresent(proxyURL, bck, prefix+objName)
		tassert.Errorf(t, !exists, "object should be evicted: %s", objName)
	}

	// Single object eviction with --keep-md (equivalent)
	tlog.Logln("Testing single object evict...")
	evdSingleMsg := &apc.EvdMsg{ListRange: apc.ListRange{ObjNames: []string{prefix + "keepmd_test.txt"}}}
	evictSingleID, err := api.EvictMultiObj(baseParams, bck, evdSingleMsg)
	tassert.CheckFatal(t, err)
	time.Sleep(time.Second)
	args = xact.ArgsMsg{ID: evictSingleID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	exists := tools.CheckObjIsPresent(proxyURL, bck, prefix+"keepmd_test.txt")
	tassert.Errorf(t, !exists, "object should be evicted: keepmd_test.txt")

	// Template-based eviction with brace expansion
	tlog.Logln("Testing evict with template...")
	evdTemplateMsg := &apc.EvdMsg{ListRange: apc.ListRange{Template: prefix + "template_{001..002}.txt"}}
	evictTemplateID, err := api.EvictMultiObj(baseParams, bck, evdTemplateMsg)
	tassert.CheckFatal(t, err)
	time.Sleep(time.Second)
	args = xact.ArgsMsg{ID: evictTemplateID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	for _, objName := range []string{"template_001.txt", "template_002.txt"} {
		exists := tools.CheckObjIsPresent(proxyURL, bck, prefix+objName)
		tassert.Errorf(t, !exists, "object should be evicted: %s", objName)
	}

	// Non-recursive prefix eviction
	tlog.Logln("Testing non-recursive evict...")
	evdNonRecMsg := &apc.EvdMsg{
		ListRange: apc.ListRange{Template: prefix + "nonrec/"},
		NonRecurs: true,
	}
	evictNonRecID, err := api.EvictMultiObj(baseParams, bck, evdNonRecMsg)
	tassert.CheckFatal(t, err)
	args = xact.ArgsMsg{ID: evictNonRecID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)
	time.Sleep(time.Second)

	exists = tools.CheckObjIsPresent(proxyURL, bck, prefix+"nonrec/file.txt")
	tassert.Errorf(t, !exists, "direct file should be evicted: nonrec/file.txt")
	exists = tools.CheckObjIsPresent(proxyURL, bck, prefix+"nonrec/deep/file.txt")
	tassert.Fatalf(t, exists, "deeper file should remain cached: nonrec/deep/file.txt")

	// Recursive prefix eviction (default behavior)
	tlog.Logln("Testing recursive evict...")
	evdRecMsg := &apc.EvdMsg{ListRange: apc.ListRange{Template: prefix + "nested/"}}
	evictRecID, err := api.EvictMultiObj(baseParams, bck, evdRecMsg)
	tassert.CheckFatal(t, err)
	time.Sleep(time.Second)
	args = xact.ArgsMsg{ID: evictRecID, Kind: apc.ActEvictObjects, Timeout: tools.RebalanceTimeout}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	exists = tools.CheckObjIsPresent(proxyURL, bck, prefix+"nested/deep/file.txt")
	tassert.Errorf(t, !exists, "nested object should be evicted: nested/deep/file.txt")

	// Verify remaining objects still exist
	remainingObjects := []string{"single_obj.txt", "nonrec/deep/file.txt"}
	for _, objName := range remainingObjects {
		exists := tools.CheckObjIsPresent(proxyURL, bck, prefix+objName)
		tassert.Fatalf(t, exists, "object should still be cached: %s", objName)
	}

	tlog.Logf("Multi-object eviction test completed successfully")
}

func validateGETUponFileChangeForChecksumValidation(t *testing.T, proxyURL, objName, fqn string,
	oldFileInfo os.FileInfo) {
	// Do a GET to see to check if a cold get was executed by comparing old and new size
	var (
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cliBck
	)

	_, err := api.GetObjectWithValidation(baseParams, bck, objName, nil)
	tassert.CheckError(t, err)

	tools.CheckPathExists(t, fqn, false /*dir*/)
	newFileInfo, _ := os.Stat(fqn)
	if newFileInfo.Size() != oldFileInfo.Size() {
		t.Errorf("Expected size: %d, Actual Size: %d", oldFileInfo.Size(), newFileInfo.Size())
	}
}

//  1. PUT file
//  2. Change contents of the file or change XXHash
//  3. GET file (first GET should fail with Internal Server Error and the
//     second should fail with not found).
//
// Note: The following test can only work when running on a local setup
// (targets are co-located with where this test is running from, because
// it searches a local file system)
func TestChecksumValidateOnWarmGetForBucket(t *testing.T) {
	var (
		m = ioContext{
			t: t,
			bck: cmn.Bck{
				Provider: apc.AIS,
				Name:     trand.String(15),
				Props:    &cmn.Bprops{BID: 2},
			},
			num:      3,
			fileSize: cos.KiB,
		}

		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		_          = mock.NewTarget(mock.NewBaseBownerMock(
			meta.NewBck(
				m.bck.Name, apc.AIS, cmn.NsGlobal,
				&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumCesXxh}, BID: 1},
			),
			meta.CloneBck(&m.bck),
		))
		cksumConf = m.bck.DefaultProps(initialClusterConfig).Cksum
	)

	m.init(true /*cleanup*/)

	if docker.IsRunning() {
		t.Skipf("test %q requires write access to xattrs, doesn't work with docker", t.Name())
	}

	initMountpaths(t, proxyURL)

	tools.CreateBucket(t, proxyURL, m.bck, nil, true /*cleanup*/)

	m.puts()

	if !cksumConf.ValidateWarmGet {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				ValidateWarmGet: apc.Ptr(true),
			},
		}
		_, err := api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
	}

	// Test changing the file content.
	var (
		objName   = m.objNames[0]
		fqn       string
		isChunked = m.chunksConf != nil && m.chunksConf.multipart
	)
	if isChunked {
		fqns := m.findObjChunksOnDisk(m.bck, objName)
		tassert.Fatalf(t, len(fqns) > 0, "object should have chunks: %s", objName)
		fqn = fqns[0]
	} else {
		fqn = m.findObjOnDisk(m.bck, objName)
	}

	tlog.Logfln("Changing contents of the file [%s]: %s", objName, fqn)
	err := os.WriteFile(fqn, []byte("Contents of this file have been changed."), cos.PermRWR)
	tassert.CheckFatal(t, err)
	executeTwoGETsForChecksumValidation(proxyURL, m.bck, objName, isChunked, t)

	// Skip xattr tests for chunked/multipart objects
	if !isChunked {
		// Test changing the file xattr.
		objName = m.objNames[1]
		fqn = m.findObjOnDisk(m.bck, objName)
		tlog.Logfln("Changing file xattr[%s]: %s", objName, fqn)
		err = tools.SetXattrCksum(fqn, m.bck, cos.NewCksum(cos.ChecksumCesXxh, "deadbeefcafebabe"))
		tassert.CheckError(t, err)
		executeTwoGETsForChecksumValidation(proxyURL, m.bck, objName, isChunked, t)

		// Test for none checksum algorithm.
		objName = m.objNames[2]
		fqn = m.findObjOnDisk(m.bck, objName)

		if cksumConf.Type != cos.ChecksumNone {
			propsToSet := &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{
					Type: apc.Ptr(cos.ChecksumNone),
				},
			}
			_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
			tassert.CheckFatal(t, err)
		}

		tlog.Logfln("Changing file xattr[%s]: %s", objName, fqn)
		err = tools.SetXattrCksum(fqn, m.bck, cos.NewCksum(cos.ChecksumCesXxh, "deadbeefcafebabe"))
		tassert.CheckError(t, err)
		_, err = api.GetObject(baseParams, m.bck, objName, nil)
		tassert.CheckError(t, err)
	}
}

func executeTwoGETsForChecksumValidation(proxyURL string, bck cmn.Bck, objName string, isChunked bool, t *testing.T) {
	baseParams := tools.BaseAPIParams(proxyURL)
	_, err := api.GetObjectWithValidation(baseParams, bck, objName, nil)
	herr := cmn.AsErrHTTP(err)
	switch {
	case herr == nil:
		t.Error("Error is nil, expected internal server error on a GET for an object")
	case isChunked && herr.TypeCode != cmn.TcodeChunkTruncated:
		t.Errorf("Expected chunk truncated error on a GET for a corrupted object, got [%v]", herr)
	case !isChunked && herr.TypeCode != "ErrBadCksum":
		t.Errorf("Expected bad checksum error on a GET for a corrupted object, got [%v]", herr)
	}

	// Execute another GET to make sure that the object is deleted
	_, err = api.GetObjectWithValidation(baseParams, bck, objName, nil)
	herr = cmn.AsErrHTTP(err)
	switch {
	case herr == nil:
		t.Error("Error is nil, expected not found on a second GET for a corrupted object")
	case isChunked && herr.TypeCode != cmn.TcodeChunkTruncated:
		t.Errorf("Expected chunk truncated error on a GET for a corrupted object, got [%v]", herr)
	case !isChunked && !isErrNotFound(herr):
		t.Errorf("Expected Not Found on a second GET for a corrupted object, got [%v]", herr)
	}
}

func TestRangeRead(t *testing.T) {
	initMountpaths(t, tools.RandomProxyURL(t)) // to run findObjOnDisk() and validate range

	runProviderTests(t, func(t *testing.T, bck *meta.Bck) {
		var (
			m = ioContext{
				t:         t,
				bck:       bck.Clone(),
				num:       5,
				fileSize:  5271,
				fixedSize: true,
			}
			proxyURL   = tools.RandomProxyURL(t)
			baseParams = tools.BaseAPIParams(proxyURL)
			cksumProps = bck.CksumConf()
		)

		m.init(true /*cleanup*/)

		m.puts()
		if m.bck.IsRemote() {
			defer m.del()
		}
		objName := m.objNames[0]

		t.Cleanup(func() {
			tlog.Logln("Cleaning up...")
			propsToSet := &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{
					EnableReadRange: apc.Ptr(cksumProps.EnableReadRange),
				},
			}
			_, err := api.SetBucketProps(baseParams, m.bck, propsToSet)
			tassert.CheckError(t, err)
		})

		tlog.Logln("Valid range with object checksum...")
		// Validate that entire object checksum is being returned
		if cksumProps.EnableReadRange {
			propsToSet := &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{
					EnableReadRange: apc.Ptr(false),
				},
			}
			_, err := api.SetBucketProps(baseParams, m.bck, propsToSet)
			tassert.CheckFatal(t, err)
		}
		testValidCases(&m, bck.Clone(), cksumProps, m.fileSize, objName)

		// Validate only that range checksum is being returned
		tlog.Logln("Valid range with range checksum...")
		if !cksumProps.EnableReadRange {
			propsToSet := &cmn.BpropsToSet{
				Cksum: &cmn.CksumConfToSet{
					EnableReadRange: apc.Ptr(true),
				},
			}
			_, err := api.SetBucketProps(baseParams, bck.Clone(), propsToSet)
			tassert.CheckFatal(t, err)
		}
		testValidCases(&m, m.bck, cksumProps, m.fileSize, objName)

		tlog.Logln("Valid range query...")
		verifyValidRangesQuery(t, proxyURL, m.bck, objName, "bytes=-1", 1)
		verifyValidRangesQuery(t, proxyURL, m.bck, objName, "bytes=0-", int64(m.fileSize))
		verifyValidRangesQuery(t, proxyURL, m.bck, objName, "bytes=10-", int64(m.fileSize-10))
		verifyValidRangesQuery(t, proxyURL, m.bck, objName, fmt.Sprintf("bytes=-%d", m.fileSize), int64(m.fileSize))
		verifyValidRangesQuery(t, proxyURL, m.bck, objName, fmt.Sprintf("bytes=-%d", m.fileSize+2), int64(m.fileSize))

		tlog.Logln("======================================================================")
		tlog.Logln("Invalid range query:")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "potatoes=0-1")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, fmt.Sprintf("bytes=%d-", m.fileSize+1))
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, fmt.Sprintf("bytes=%d-%d", m.fileSize+1, m.fileSize+2))
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes=0--1")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes=1-0")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes=-1-0")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes=-1-2")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes=10--1")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes=1-2,4-6")
		verifyInvalidRangesQuery(t, proxyURL, m.bck, objName, "bytes=--1")
	})
}

func testValidCases(m *ioContext, bck cmn.Bck, cksumConf *cmn.CksumConf, fileSize uint64, objName string) {
	const byteRange = int64(500)
	iterations := int64(fileSize) / byteRange
	for j := range iterations {
		off := j * byteRange
		verifyValidRanges(m, bck, cksumConf, objName, off, byteRange, byteRange)
	}
	if rem := int64(fileSize) % byteRange; rem != 0 {
		verifyValidRanges(m, bck, cksumConf, objName, iterations*byteRange, byteRange, rem)
	}
}

func verifyValidRanges(m *ioContext, bck cmn.Bck, cksumConf *cmn.CksumConf, objName string, offset, length, expectedLength int64) {
	var (
		w          = bytes.NewBuffer(nil)
		rng        = cmn.MakeRangeHdr(offset, length)
		hdr        = http.Header{cos.HdrRange: []string{rng}}
		baseParams = tools.BaseAPIParams(m.proxyURL)
		args       = api.GetArgs{Writer: w, Header: hdr}
		oah        api.ObjAttrs
		err        error
	)
	isrng := offset > 0 || length != 0
	if isrng && !cksumConf.EnableReadRange {
		oah, err = api.GetObject(baseParams, bck, objName, &args)
	} else {
		oah, err = api.GetObjectWithValidation(baseParams, bck, objName, &args)
	}
	tassert.CheckError(m.t, err)
	if oah.Size() != expectedLength {
		m.t.Errorf("number of bytes received (%d) is different from expected (%d)", oah.Size(), expectedLength)
	}

	fqn := m.findObjOnDisk(bck, objName)

	file, err := os.Open(fqn)
	if err != nil {
		m.t.Fatalf("Unable to open file: %s. Error:  %v", fqn, err)
	}
	defer file.Close()
	outputBytes := w.Bytes()
	sectionReader := io.NewSectionReader(file, offset, length)
	expectedBytesBuffer := bytes.NewBuffer(nil)
	_, err = expectedBytesBuffer.ReadFrom(sectionReader)
	if err != nil {
		m.t.Errorf("Unable to read the file %s, from offset: %d and length: %d. Error: %v", fqn, offset, length, err)
	}
	expectedBytes := expectedBytesBuffer.Bytes()
	if len(outputBytes) != len(expectedBytes) {
		m.t.Errorf("Bytes length mismatch. Expected bytes: [%d]. Actual bytes: [%d]", len(expectedBytes), len(outputBytes))
	}
	if int64(len(outputBytes)) != expectedLength {
		m.t.Errorf("Returned bytes don't match expected length. Expected length: [%d]. Output length: [%d]",
			expectedLength, len(outputBytes))
	}
	for i := range expectedBytes {
		if expectedBytes[i] != outputBytes[i] {
			m.t.Errorf("Byte mismatch. Expected: %v, Actual: %v", string(expectedBytes), string(outputBytes))
		}
	}
}

func verifyValidRangesQuery(t *testing.T, proxyURL string, bck cmn.Bck, objName, rangeQuery string, expectedLength int64) {
	var (
		baseParams = tools.BaseAPIParams(proxyURL)
		hdr        = http.Header{cos.HdrRange: {rangeQuery}}
		args       = api.GetArgs{Header: hdr}
	)
	oah, err := api.GetObject(baseParams, bck, objName, &args)
	tassert.CheckFatal(t, err)

	// check size
	tassert.Errorf(t, oah.Size() == expectedLength, "expected range length %d, got %d",
		expectedLength, oah.Size())

	// check read range response headers
	respHeader := oah.RespHeader()
	acceptRanges := respHeader.Get(cos.HdrAcceptRanges)
	tassert.Errorf(t, acceptRanges == "bytes", "%q header is not set correctly: %s",
		cos.HdrAcceptRanges, acceptRanges)
	contentRange := respHeader.Get(cos.HdrContentRange)
	tassert.Errorf(t, contentRange != "", "%q header should be set", cos.HdrContentRange)
}

func verifyInvalidRangesQuery(t *testing.T, proxyURL string, bck cmn.Bck, objName, rangeQuery string) {
	var (
		baseParams = tools.BaseAPIParams(proxyURL)
		hdr        = http.Header{cos.HdrRange: {rangeQuery}}
		args       = api.GetArgs{Header: hdr}
	)
	_, err := api.GetObjectWithValidation(baseParams, bck, objName, &args)
	tassert.Errorf(t, err != nil, "must fail for %q combination", rangeQuery)
}

func Test_checksum(t *testing.T) {
	var (
		m = ioContext{
			t:        t,
			bck:      cliBck,
			num:      5,
			fileSize: largeFileSize,
		}
		totalSize  = int64(uint64(m.num) * m.fileSize)
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
	)

	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true, RemoteBck: true, Bck: m.bck})

	p, err := api.HeadBucket(baseParams, m.bck, false /* don't add */)
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				Type:            apc.Ptr(p.Cksum.Type),
				ValidateColdGet: apc.Ptr(p.Cksum.ValidateColdGet),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckError(t, err)
		m.del()
	})

	m.remotePuts(true /*evict*/)

	// Disable checksum.
	if p.Cksum.Type != cos.ChecksumNone {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				Type: apc.Ptr(cos.ChecksumNone),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
	}

	// Disable cold get validation.
	if p.Cksum.ValidateColdGet {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				ValidateColdGet: apc.Ptr(false),
			},
		}
		_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
		tassert.CheckFatal(t, err)
	}

	start := time.Now()
	m.gets(nil /*api.GetArgs*/, false /*withValidate*/)
	tlog.Logfln("GET %s without any checksum validation: %v", cos.IEC(totalSize, 0), time.Since(start))

	m.evict()

	propsToSet := &cmn.BpropsToSet{
		Cksum: &cmn.CksumConfToSet{
			Type:            apc.Ptr(cos.ChecksumCesXxh),
			ValidateColdGet: apc.Ptr(true),
		},
	}
	_, err = api.SetBucketProps(baseParams, m.bck, propsToSet)
	tassert.CheckFatal(t, err)

	start = time.Now()
	m.gets(nil /*api.GetArgs*/, true /*withValidate*/)
	tlog.Logfln("GET %s and validate checksum: %v", cos.IEC(totalSize, 0), time.Since(start))
}

func validateBucketProps(t *testing.T, expected *cmn.BpropsToSet, actual *cmn.Bprops) {
	// Apply changes on props that we have received. If after applying anything
	// has changed it means that the props were not applied.
	tmpProps := actual.Clone()
	tmpProps.Apply(expected)
	if !reflect.DeepEqual(tmpProps, actual) {
		t.Errorf("bucket props are not equal, expected: %+v, got: %+v", tmpProps, actual)
	}
}

func resetBucketProps(t *testing.T, proxyURL string, bck cmn.Bck) {
	baseParams := tools.BaseAPIParams(proxyURL)
	_, err := api.ResetBucketProps(baseParams, bck)
	tassert.CheckError(t, err)
}

func TestPutObjectWithChecksum(t *testing.T) {
	var (
		proxyURL    = tools.RandomProxyURL(t)
		baseParams  = tools.BaseAPIParams(proxyURL)
		bck         = cliBck
		prefix      = "put-checksum/" + trand.String(12) + "/"
		objData     = []byte("I am object data")
		badCksumVal = "badchecksum"
	)

	if bck.IsAIS() {
		tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	} else {
		m := ioContext{t: t, bck: bck, prefix: prefix}
		t.Cleanup(func() { m.del(-1, 0) })
	}

	bprops, err := api.HeadBucket(baseParams, bck, false /* don't add */)
	tassert.CheckFatal(t, err)

	// Enable Cold Get Validation
	if !bprops.Cksum.ValidateColdGet {
		propsToSet := &cmn.BpropsToSet{
			Cksum: &cmn.CksumConfToSet{
				ValidateColdGet: apc.Ptr(true),
			},
		}
		_, err = api.SetBucketProps(baseParams, bck, propsToSet)
		tassert.CheckFatal(t, err)

		t.Cleanup(func() {
			propsToSet.Cksum.ValidateColdGet = apc.Ptr(false)
			_, err = api.SetBucketProps(baseParams, bck, propsToSet)
			tassert.CheckError(t, err)
		})
	}

	putArgs := api.PutArgs{
		BaseParams: baseParams,
		Bck:        bck,
		Reader:     readers.NewBytes(objData),
	}
	for _, cksumType := range cos.SupportedChecksums() {
		if cksumType == cos.ChecksumNone {
			continue
		}
		fileName := prefix + cksumType
		cksumValue := cos.ChecksumB2S(objData, cksumType)

		putArgs.Cksum = cos.NewCksum(cksumType, badCksumVal)
		putArgs.ObjName = fileName

		_, err := api.PutObject(&putArgs)
		if err == nil {
			t.Error("Bad checksum provided by the user, Expected an error")
		}

		_, err = api.HeadObjectV2(baseParams, bck, fileName, apc.GetPropsName, api.HeadArgs{FltPresence: apc.FltExists})
		if err == nil {
			t.Errorf("Object %s exists despite bad checksum", fileName)
		} else if !isErrNotFound(err) {
			t.Errorf("HEAD(non-existing-object) returns a wrong error type: %v (%T)", err, err)
		}
		putArgs.Cksum = cos.NewCksum(cksumType, cksumValue)
		oah, err := api.PutObject(&putArgs)
		tassert.CheckFatal(t, err)
		props := apc.JoinProps(apc.GetPropsChecksum, apc.GetPropsAtime, apc.GetPropsVersion, apc.GetPropsCustom)
		op, err := api.HeadObjectV2(baseParams, bck, fileName, props, api.HeadArgs{FltPresence: apc.FltPresent})
		tassert.CheckFatal(t, err)
		attrs1 := oah.Attrs()
		attrs2 := op.ObjAttrs
		tassert.Errorf(t, attrs1.CheckEq(&attrs2) == nil, "PUT(obj) attrs %s != %s HEAD\n", attrs1.String(), attrs2.String())
	}
}

func TestMultipartUpload(t *testing.T) {
	runProviderTests(t, testMultipartUpload)
}

func TestMultipartUploadObjectBinding(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		srcBck     = cmn.Bck{Name: "mpt-bind-src-" + trand.String(8), Provider: apc.AIS}
		dstBck     = cmn.Bck{Name: "mpt-bind-dst-" + trand.String(8), Provider: apc.AIS}
	)
	tools.CreateBucket(t, proxyURL, srcBck, nil, true /*cleanup*/)
	tools.CreateBucket(t, proxyURL, dstBck, nil, true /*cleanup*/)
	smap := tools.GetClusterMap(t, proxyURL)
	tsi, err := smap.GetRandTarget()
	tassert.CheckFatal(t, err)

	for _, test := range []struct {
		name         string
		requestBck   cmn.Bck
		differentObj bool
		wantStatus   int
	}{
		{name: "same-object", requestBck: srcBck, wantStatus: http.StatusOK},
		{name: "same-bucket-different-object", requestBck: srcBck, differentObj: true, wantStatus: http.StatusNotFound},
		{name: "different-bucket", requestBck: dstBck, differentObj: true, wantStatus: http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			srcObj := tools.GenerateObjectNameOnTarget(test.name+"-src-", srcBck, smap, tsi)
			requestObj := srcObj
			if test.differentObj {
				requestObj = tools.GenerateObjectNameOnTarget(test.name+"-request-", test.requestBck, smap, tsi)
			}
			srcArgs := api.MptArgs{Context: t.Context(), BaseParams: baseParams, Bck: srcBck, ObjName: srcObj}
			uploadID, err := api.CreateMultipartUpload(&srcArgs)
			tassert.CheckFatal(t, err)
			uploadOpen := true
			t.Cleanup(func() {
				if uploadOpen {
					_ = api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: srcArgs, UploadID: uploadID})
				}
			})

			body := []byte("multipart object binding")
			err = api.UploadPart(&api.PutPartArgs{
				PutArgs: api.PutArgs{
					Context: t.Context(), BaseParams: baseParams, Bck: srcBck, ObjName: srcObj,
					Reader: readers.NewBytes(body), Size: uint64(len(body)),
				},
				UploadID: uploadID, PartNumber: 1,
			})
			tassert.CheckFatal(t, err)

			requestArgs := api.MptArgs{
				Context: t.Context(), BaseParams: baseParams, Bck: test.requestBck, ObjName: requestObj,
			}
			if test.wantStatus != http.StatusOK {
				err = api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: requestArgs, UploadID: uploadID})
				herr := cmn.AsErrHTTP(err)
				tassert.Fatalf(t, herr != nil && herr.Status == test.wantStatus,
					"expected abort HTTP %d for upload bound to %s/%s, got: %v",
					test.wantStatus, srcBck.Name, srcObj, err)
			}
			err = api.CompleteMultipartUpload(&api.CompleteMptArgs{
				MptArgs: requestArgs, UploadID: uploadID, PartNumbers: []int{1},
			})
			if test.wantStatus == http.StatusOK {
				tassert.CheckFatal(t, err)
				uploadOpen = false
				return
			}
			herr := cmn.AsErrHTTP(err)
			tassert.Fatalf(t, herr != nil && herr.Status == test.wantStatus,
				"expected HTTP %d for upload bound to %s/%s, got: %v", test.wantStatus, srcBck.Name, srcObj, err)

			_, err = api.HeadObjectV2(baseParams, test.requestBck, requestObj, "", api.HeadArgs{})
			expectStatus(t, err, http.StatusNotFound)

			err = api.CompleteMultipartUpload(&api.CompleteMptArgs{
				MptArgs: srcArgs, UploadID: uploadID, PartNumbers: []int{1},
			})
			tassert.CheckFatal(t, err)
			uploadOpen = false

			var buf bytes.Buffer
			_, err = api.GetObject(baseParams, srcBck, srcObj, &api.GetArgs{Writer: &buf})
			tassert.CheckFatal(t, err)
			tassert.Errorf(t, bytes.Equal(buf.Bytes(), body), "rejected completion changed the original upload's data")
		})
	}
}

func testMultipartUpload(t *testing.T, mbck *meta.Bck) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = mbck.Clone()
		objName    = "test-multipart-object-" + trand.String(8)

		// Test data to upload in up to 3 parts
		part1Data = []byte("This is the first part of the multipart upload test. ")
		part2Data = []byte("This is the second part containing more test data. ")
		part3Data = []byte("This is the final third part to complete the upload.")

		partNumbers = make([]int, 0, 3)
	)
	defer api.DeleteObject(baseParams, bck, objName)

	tlog.Logfln("multipart upload: %s/%s", bck.Name, objName)

	// Step 1: Create multipart upload
	mptArgs := api.MptArgs{Context: t.Context(), BaseParams: baseParams, Bck: bck, ObjName: objName}
	uploadID, err := api.CreateMultipartUpload(&mptArgs)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, uploadID != "", "upload ID should not be empty")
	defer api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: mptArgs, UploadID: uploadID})

	// Step 2: Upload parts
	testParts := []struct {
		partNum int
		data    []byte
	}{
		{1, part1Data},
		{2, part2Data},
		{3, part3Data},
	}
	if remote := mbck.RemoteBck(); remote != nil && remote.IsCloud() {
		testParts = testParts[:1] // cloud backends require non-final parts to be at least 5MiB
	}
	expectedContent := make([]byte, 0)

	for _, part := range testParts {
		putPartArgs := &api.PutPartArgs{
			PutArgs: api.PutArgs{
				Context:    t.Context(),
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    objName,
				Reader:     readers.NewBytes(part.data),
				Size:       uint64(len(part.data)),
			},
			UploadID:   uploadID,
			PartNumber: part.partNum,
		}

		err = api.UploadPart(putPartArgs)
		tassert.CheckFatal(t, err)

		partNumbers = append(partNumbers, part.partNum)
		expectedContent = append(expectedContent, part.data...)
	}

	// Step 3: Complete multipart upload
	completeArgs := &api.CompleteMptArgs{MptArgs: mptArgs, UploadID: uploadID, PartNumbers: partNumbers}
	err = api.CompleteMultipartUpload(completeArgs)
	tassert.CheckFatal(t, err)

	// Step 4: Verify the uploaded object

	// Check object exists
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	objAttrs, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsSize, hargs)
	tassert.CheckFatal(t, err)

	// Verify object size matches expected content
	expectedSize := int64(len(expectedContent))
	tassert.Errorf(t, objAttrs.Size == expectedSize,
		"object size mismatch: expected %d, got %d", expectedSize, objAttrs.Size)

	// Download and verify content
	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Context: t.Context(), Writer: writer}
	_, err = api.GetObject(baseParams, bck, objName, &getArgs)
	tassert.CheckFatal(t, err)

	downloadedContent := writer.Bytes()
	tassert.Errorf(t, bytes.Equal(downloadedContent, expectedContent),
		"content mismatch: expected %q, got %q", string(expectedContent), string(downloadedContent))
}

func TestMultipartUploadContextCancellation(t *testing.T) {
	runProviderTests(t, testMultipartUploadContextCancellation)
}

func testMultipartUploadContextCancellation(t *testing.T, mbck *meta.Bck) {
	var (
		proxyURL = tools.RandomProxyURL(t)
		baseArgs = tools.BaseAPIParams(proxyURL)
		bck      = mbck.Clone()
		objName  = "mpt-context-cancel-" + trand.String(8)
		mptArgs  = api.MptArgs{Context: t.Context(), BaseParams: baseArgs, Bck: bck, ObjName: objName}
	)

	uploadID, err := api.CreateMultipartUpload(&mptArgs)
	tassert.CheckFatal(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	mptArgs.Context = ctx

	mptArgs.ObjName = "mpt-context-cancel-create"
	_, err = api.CreateMultipartUpload(&mptArgs)
	herr := cmn.AsErrHTTP(err)
	tassert.Fatalf(t, herr != nil && herr.Message == context.Canceled.Error(), "expected canceled create, got %v", err)

	mptArgs.ObjName = objName
	err = api.CompleteMultipartUpload(&api.CompleteMptArgs{MptArgs: mptArgs, UploadID: uploadID})
	herr = cmn.AsErrHTTP(err)
	tassert.Fatalf(t, herr != nil && herr.Message == context.Canceled.Error(), "expected canceled complete, got %v", err)

	err = api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: mptArgs, UploadID: uploadID})
	herr = cmn.AsErrHTTP(err)
	tassert.Fatalf(t, herr != nil && herr.Message == context.Canceled.Error(), "expected canceled abort, got %v", err)

	mptArgs.Context = t.Context()
	tassert.CheckFatal(t, api.AbortMultipartUpload(&api.AbortMptArgs{MptArgs: mptArgs, UploadID: uploadID}))
}

func TestMultipartUploadParallel(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		objName = "test-multipart-parallel-object"

		// Test data to upload in 5 parts
		part1Data = []byte("Part 1: This is the first chunk of data. ")
		part2Data = []byte("Part 2: This is the second chunk with more content. ")
		part3Data = []byte("Part 3: Here is the middle section of our test. ")
		part4Data = []byte("Part 4: Almost done with the parallel upload. ")
		part5Data = []byte("Part 5: Final part to complete our test object.")

		// Complete expected content in proper order
		expectedContent = append(append(append(append(part1Data, part2Data...), part3Data...), part4Data...), part5Data...)
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	tlog.Logfln("multipart upload (parallel): %s/%s", bck.Name, objName)

	// Step 1: Create multipart upload
	mptArgs := api.MptArgs{BaseParams: baseParams, Bck: bck, ObjName: objName}
	uploadID, err := api.CreateMultipartUpload(&mptArgs)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, uploadID != "", "upload ID should not be empty")

	// Step 2: Upload five parts in parallel with shuffled order
	testParts := []struct {
		partNum int
		data    []byte
	}{
		{1, part1Data},
		{2, part2Data},
		{3, part3Data},
		{4, part4Data},
		{5, part5Data},
	}

	shuffledOrder := []int{3, 1, 5, 2, 4} // Upload parts in shuffled order

	g := errgroup.Group{}
	for _, partIdx := range shuffledOrder {
		part := testParts[partIdx-1] // Convert to 0-based index

		g.Go(func() error {
			putPartArgs := &api.PutPartArgs{
				PutArgs: api.PutArgs{
					BaseParams: baseParams,
					Bck:        bck,
					ObjName:    objName,
					Reader:     readers.NewBytes(part.data),
					Size:       uint64(len(part.data)),
				},
				UploadID:   uploadID,
				PartNumber: part.partNum,
			}

			return api.UploadPart(putPartArgs)
		})
	}

	// Wait for all goroutines to complete and check for errors
	err = g.Wait()
	tassert.CheckFatal(t, err)

	// Step 3: Complete multipart upload with parts in correct order
	partNumbers := []int{1, 2, 3, 4, 5} // Parts must be completed in correct order
	completeArgs := &api.CompleteMptArgs{MptArgs: mptArgs, UploadID: uploadID, PartNumbers: partNumbers}
	err = api.CompleteMultipartUpload(completeArgs)
	tassert.CheckFatal(t, err)

	// Step 4: Verify the uploaded object
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	objAttrs, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsSize, hargs)
	tassert.CheckFatal(t, err)

	expectedSize := int64(len(expectedContent))
	tassert.Errorf(t, objAttrs.Size == expectedSize,
		"object size mismatch: expected %d, got %d", expectedSize, objAttrs.Size)

	writer := bytes.NewBuffer(nil)
	getArgs := api.GetArgs{Writer: writer}
	_, err = api.GetObject(baseParams, bck, objName, &getArgs)
	tassert.CheckFatal(t, err)

	downloadedContent := writer.Bytes()
	tassert.Errorf(t, bytes.Equal(downloadedContent, expectedContent),
		"content mismatch: expected %q, got %q", string(expectedContent), string(downloadedContent))

	tlog.Logfln("parallel multipart upload completed successfully with correct content ordering")
}

func TestMultipartMaxChunks(t *testing.T) {
	tools.CheckSkip(t, &tools.SkipTestArgs{Long: true})

	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		miniPartData = []byte("x") // Minimal 1-byte data per part
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	t.Run("exceed-limit", func(t *testing.T) {
		var (
			objName  = "test-multipart-exceed-limit"
			numParts = core.MaxChunkCount + 100 // Exceed limit by 100
		)

		mptArgs := api.MptArgs{BaseParams: baseParams, Bck: bck, ObjName: objName}
		uploadID, err := api.CreateMultipartUpload(&mptArgs)
		tassert.CheckFatal(t, err)

		err = uploadPartsInParallel(objName, uploadID, numParts, bck, miniPartData)

		// We expect an error because we're exceeding MaxChunkCount
		tassert.Fatalf(t, err != nil, "expected error when exceeding MaxChunkCount, but upload succeeded")
		herr := cmn.AsErrHTTP(err)
		tassert.Fatalf(t, herr != nil, "expected ErrHTTP, got %v", err)
		tassert.Fatalf(t, strings.Contains(herr.Message, "exceeds the maximum allowed"),
			"expected error message to contain 'exceeds the maximum allowed', got: %v", err)

		tlog.Logfln("multipart upload correctly rejected when exceeding MaxChunkCount (%d)", core.MaxChunkCount)

		// Cleanup: abort the upload
		abortArgs := &api.AbortMptArgs{MptArgs: mptArgs, UploadID: uploadID}
		_ = api.AbortMultipartUpload(abortArgs)
	})

	t.Run("equal-to-limit", func(t *testing.T) {
		var (
			objName  = "test-multipart-at-limit"
			numParts = core.MaxChunkCount // Exactly at the limit
		)

		mptArgs := api.MptArgs{BaseParams: baseParams, Bck: bck, ObjName: objName}
		uploadID, err := api.CreateMultipartUpload(&mptArgs)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, uploadID != "", "upload ID should not be empty")

		// Upload parts in parallel - all should succeed
		err = uploadPartsInParallel(objName, uploadID, numParts, bck, miniPartData)
		tassert.CheckFatal(t, err)

		// Complete multipart upload
		partNumbers := make([]int, numParts)
		for i := range numParts {
			partNumbers[i] = i + 1
		}
		completeArgs := &api.CompleteMptArgs{MptArgs: mptArgs, UploadID: uploadID, PartNumbers: partNumbers}
		err = api.CompleteMultipartUpload(completeArgs)
		tassert.CheckFatal(t, err)

		tlog.Logfln("multipart upload completed successfully with %d parts at MaxChunkCount", numParts)

		// Verify the uploaded object
		hargs := api.HeadArgs{FltPresence: apc.FltPresent}
		objAttrs, err := api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsSize, hargs)
		tassert.CheckFatal(t, err)

		expectedSize := int64(numParts * len(miniPartData))
		tassert.Fatalf(t, objAttrs.Size == expectedSize, "object size mismatch: expected %d, got %d", expectedSize, objAttrs.Size)

		// GET the object and validate content
		writer := bytes.NewBuffer(nil)
		getArgs := api.GetArgs{Writer: writer}
		_, err = api.GetObject(baseParams, bck, objName, &getArgs)
		tassert.CheckFatal(t, err)

		downloadedContent := writer.Bytes()
		tassert.Errorf(t, len(downloadedContent) == numParts,
			"content length mismatch: expected %d bytes, got %d", numParts, len(downloadedContent))

		// Validate all bytes are 'x'
		for i, b := range downloadedContent {
			if b != 'x' {
				t.Fatalf("byte at position %d is %q, expected 'x'", i, b)
			}
		}

		tlog.Logfln("object content validated successfully: %d bytes, all 'x'", len(downloadedContent))
	})
}

func uploadPartsInParallel(objName, uploadID string, numParts int, bck cmn.Bck, data []byte) error {
	g := errgroup.Group{}
	g.SetLimit(sys.MaxParallelism())

	for partNum := 1; partNum <= numParts; partNum++ {
		pn := partNum

		g.Go(func() error {
			putPartArgs := &api.PutPartArgs{
				PutArgs: api.PutArgs{
					BaseParams: baseParams,
					Bck:        bck,
					ObjName:    objName,
					Reader:     readers.NewBytes(data),
					Size:       uint64(len(data)),
				},
				UploadID:   uploadID,
				PartNumber: pn,
			}

			return api.UploadPart(putPartArgs)
		})
	}

	return g.Wait()
}

func TestMultipartUploadAbort(t *testing.T) {
	runProviderTests(t, testMultipartUploadAbort)
}

func testMultipartUploadAbort(t *testing.T, mbck *meta.Bck) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = mbck.Clone()
		objName    = "test-multipart-abort-" + trand.String(8)

		// Test data to upload in parts
		part1Data = []byte("Part 1: This is the first part before abort. ")
		part2Data = []byte("Part 2: This is the second part before abort. ")
		part3Data = []byte("Part 3: This part should fail after abort. ")
	)

	tlog.Logfln("multipart upload abort test: %s/%s", bck.Name, objName)

	// Step 1: Create multipart upload
	mptArgs := api.MptArgs{BaseParams: baseParams, Bck: bck, ObjName: objName}
	uploadID, err := api.CreateMultipartUpload(&mptArgs)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, uploadID != "", "upload ID should not be empty")
	abortArgs := &api.AbortMptArgs{MptArgs: mptArgs, UploadID: uploadID}

	// Step 2: Upload first two parts successfully
	testParts := []struct {
		partNum int
		data    []byte
	}{
		{1, part1Data},
		{2, part2Data},
	}

	for _, part := range testParts {
		putPartArgs := &api.PutPartArgs{
			PutArgs: api.PutArgs{
				BaseParams: baseParams,
				Bck:        bck,
				ObjName:    objName,
				Reader:     readers.NewBytes(part.data),
				Size:       uint64(len(part.data)),
			},
			UploadID:   uploadID,
			PartNumber: part.partNum,
		}

		err = api.UploadPart(putPartArgs)
		tassert.CheckFatal(t, err)
		tlog.Logfln("successfully uploaded part %d before abort", part.partNum)
	}

	// Step 3: Abort the multipart upload
	tlog.Logfln("aborting multipart upload with ID: %s", uploadID)
	err = api.AbortMultipartUpload(abortArgs)
	tassert.CheckFatal(t, err)

	// Negative tests below

	// Step 4: Try to upload another part after abort - should fail
	tlog.Logfln("attempting to upload part after abort (should fail)")
	putPartArgs := &api.PutPartArgs{
		PutArgs: api.PutArgs{
			BaseParams: baseParams,
			Bck:        bck,
			ObjName:    objName,
			Reader:     readers.NewBytes(part3Data),
			Size:       uint64(len(part3Data)),
		},
		UploadID:   uploadID,
		PartNumber: 3,
	}

	err = api.UploadPart(putPartArgs)
	tassert.Errorf(t, err != nil, "upload part after abort should fail, but succeeded")
	if err != nil {
		tlog.Logfln("correctly failed to upload part after abort: %v", err)
	}

	// Step 5: Try to complete multipart upload after abort - should fail
	tlog.Logfln("attempting to complete upload after abort (should fail)")
	partNumbers := []int{1, 2}
	completeArgs := &api.CompleteMptArgs{MptArgs: mptArgs, UploadID: uploadID, PartNumbers: partNumbers}
	err = api.CompleteMultipartUpload(completeArgs)
	tassert.Errorf(t, err != nil, "complete multipart upload after abort should fail, but succeeded")
	if err != nil {
		tlog.Logfln("correctly failed to complete upload after abort: %v", err)
	}

	// Step 6: Try to abort again - should be idempotent or fail gracefully
	tlog.Logfln("attempting to abort again (should be idempotent)")
	err = api.AbortMultipartUpload(abortArgs)
	if mbck.IsRemoteGCP() {
		tassert.Fatalf(t, err == nil, "GCP second abort must be idempotent, got %v", err)
	}
	// This may succeed (idempotent) or fail gracefully, both are acceptable
	if err != nil {
		tlog.Logfln("second abort failed as expected: %v", err)
	} else {
		tlog.Logfln("second abort succeeded (idempotent behavior)")
	}

	// Step 7: Verify that no object was created
	tlog.Logfln("verifying that object was not created after abort")
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}
	_, err = api.HeadObjectV2(baseParams, bck, objName, apc.GetPropsName, hargs)
	tassert.Errorf(t, err != nil, "object should not exist after abort, but HEAD succeeded")
	if err != nil {
		tlog.Logfln("correctly confirmed object does not exist after abort")
	}

	// Step 8: Test abort workflow with immediate abort (no parts uploaded)
	tlog.Logfln("testing immediate abort without uploading parts")
	objName2 := "test-multipart-immediate-abort-" + trand.String(8)
	mptArgs.ObjName = objName2
	uploadID2, err := api.CreateMultipartUpload(&mptArgs)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, uploadID2 != "", "upload ID should not be empty")

	// Immediately abort without uploading any parts
	abortArgs = &api.AbortMptArgs{MptArgs: mptArgs, UploadID: uploadID2}
	err = api.AbortMultipartUpload(abortArgs)
	tassert.CheckFatal(t, err)
	tlog.Logfln("successfully aborted upload immediately without any parts")

	// Verify this object also doesn't exist
	_, err = api.HeadObjectV2(baseParams, bck, objName2, apc.GetPropsName, hargs)
	tassert.Errorf(t, err != nil, "immediately aborted object should not exist")

	tlog.Logfln("multipart upload abort test completed successfully")
}

func TestMultipartUploadAndCopyBucket(t *testing.T) {
	var (
		proxyURL   = tools.RandomProxyURL(t)
		baseParams = tools.BaseAPIParams(proxyURL)
		bck        = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}
		dstBck = cmn.Bck{
			Name:     trand.String(10),
			Provider: apc.AIS,
		}

		// Create 30 multipart objects
		numObjects = 30

		// Test data to upload in 3 parts per object
		part1Data = []byte("This is the first part of the multipart upload test. ")
		part2Data = []byte("This is the second part containing more test data. ")
		part3Data = []byte("This is the final third part to complete the upload.")

		// Complete expected content per object
		expectedContent = append(append(part1Data, part2Data...), part3Data...)

		// Track all created objects
		createdObjects = make([]string, numObjects)
	)

	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)

	tlog.Logfln("Creating %d multipart objects in bucket: %s", numObjects, bck.Name)

	// Step 1: Create 30 multipart objects
	for i := range numObjects {
		objName := fmt.Sprintf("test-multipart-object-%d", i)
		createdObjects[i] = objName

		// Create multipart upload
		mptArgs := api.MptArgs{BaseParams: baseParams, Bck: bck, ObjName: objName}
		uploadID, err := api.CreateMultipartUpload(&mptArgs)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, uploadID != "", "upload ID should not be empty for object %d", i)

		// Upload three parts
		testParts := []struct {
			partNum int
			data    []byte
		}{
			{1, part1Data},
			{2, part2Data},
			{3, part3Data},
		}

		var partNumbers []int
		for _, part := range testParts {
			putPartArgs := &api.PutPartArgs{
				PutArgs: api.PutArgs{
					BaseParams: baseParams,
					Bck:        bck,
					ObjName:    objName,
					Reader:     readers.NewBytes(part.data),
					Size:       uint64(len(part.data)),
				},
				UploadID:   uploadID,
				PartNumber: part.partNum,
			}

			err = api.UploadPart(putPartArgs)
			tassert.CheckFatal(t, err)

			partNumbers = append(partNumbers, part.partNum)
		}

		// Complete multipart upload
		completeArgs := &api.CompleteMptArgs{MptArgs: mptArgs, UploadID: uploadID, PartNumbers: partNumbers}
		err = api.CompleteMultipartUpload(completeArgs)
		tassert.CheckFatal(t, err)
	}

	tlog.Logfln("Successfully created %d multipart objects", numObjects)

	// Step 2: Copy bucket
	tlog.Logfln("Copying bucket with %d chunked files: %s -> %s", numObjects, bck.Name, dstBck.Name)
	xid, err := api.CopyBucket(baseParams, bck, dstBck, &apc.TCBMsg{CopyBckMsg: apc.CopyBckMsg{}, ContinueOnError: true})
	if err != nil && ensurePrevRebalanceIsFinished(baseParams, err) {
		// can retry
		xid, err = api.CopyBucket(baseParams, bck, dstBck, &apc.TCBMsg{CopyBckMsg: apc.CopyBckMsg{}, ContinueOnError: true})
	}
	tassert.CheckFatal(t, err)

	t.Cleanup(func() {
		tools.DestroyBucket(t, proxyURL, dstBck)
	})

	// Wait for copy to complete
	args := xact.ArgsMsg{ID: xid, Kind: apc.ActCopyBck, Timeout: 3 * time.Minute}
	err = api.WaitForXaction(baseParams, &args)
	tassert.CheckFatal(t, err)

	// Step 3: Verify all objects were copied correctly
	tlog.Logfln("Verifying all %d copied objects in destination bucket", numObjects)

	expectedSize := int64(len(expectedContent))
	hargs := api.HeadArgs{FltPresence: apc.FltPresent}

	for i, objName := range createdObjects {
		// Check object exists in destination
		objAttrs, err := api.HeadObjectV2(baseParams, dstBck, objName, apc.GetPropsSize, hargs)
		tassert.CheckFatal(t, err)

		// Verify size
		tassert.Errorf(t, objAttrs.Size == expectedSize,
			"object %d size mismatch: expected %d, got %d", i, expectedSize, objAttrs.Size)

		// Download and verify content
		writer := bytes.NewBuffer(nil)
		getArgs := api.GetArgs{Writer: writer}
		_, err = api.GetObject(baseParams, dstBck, objName, &getArgs)
		tassert.CheckFatal(t, err)

		downloadedContent := writer.Bytes()
		tassert.Errorf(t, bytes.Equal(downloadedContent, expectedContent),
			"object %d content mismatch", i)
	}

	tlog.Logfln("SUCCESS: All %d multipart chunked objects copied correctly", numObjects)
}

func TestOperationsWithRanges(t *testing.T) {
	runProviderTests(t, func(t *testing.T, bck *meta.Bck) {
		for _, evict := range []bool{false, true} {
			t.Run(fmt.Sprintf("evict=%t", evict), func(t *testing.T) {
				if evict && bck.IsAIS() {
					t.Skip("operation `evict` is not applicable to AIS buckets")
				}

				prefix := "ranges/" + trand.String(12) + "/"
				m := ioContext{
					t: t, bck: bck.Clone(), num: 25, fileSize: cos.KiB,
					fixedSize: true, ordered: true, skipRemoteEvict: true, chunksConf: &ioCtxChunksConf{},
				}
				m.init(false /*cleanup*/)
				// include evicted objects in cleanup, scoped to this subtest
				t.Cleanup(func() {
					m.prefix = prefix
					m.del(-1 /*all under prefix*/, 0 /*list remote*/)
				})
				for _, group := range []string{"a/", "b/"} {
					m.prefix = prefix + group
					m.puts()
				}

				bp := tools.BaseAPIParams(m.proxyURL)
				op, kind := api.DeleteMultiObj, apc.ActDeleteObjects
				lsmsg := &apc.LsoMsg{Prefix: prefix, Props: apc.GetPropsName}
				if evict {
					op, kind = api.EvictMultiObj, apc.ActEvictObjects
					lsmsg.Flags = apc.LsCached
				}
				timeout := cos.Ternary(bck.IsRemote(), 40*time.Second, 10*time.Second)

				tests := []struct {
					template string
					removed  int
				}{
					{"missing/a/{0..10}", 0}, // missing prefix
					{"a/{60..160}", 0},       // beyond the last object
					{"a/{20..25}", 5},        // includes a missing endpoint
					{"b/{1..10}", 10},
					{"b/", 15}, // prefix only
				}
				remaining := 2 * m.num
				for _, test := range tests {
					msg := &apc.EvdMsg{ListRange: apc.ListRange{Template: prefix + test.template}}
					xid, err := op(bp, m.bck, msg)
					tassert.CheckFatal(t, err)
					tassert.CheckFatal(t, api.WaitForXaction(bp, &xact.ArgsMsg{ID: xid, Kind: kind, Timeout: timeout}))

					remaining -= test.removed
					lst, err := api.ListObjects(bp, m.bck, lsmsg, api.ListArgs{})
					tassert.CheckFatal(t, err)
					tassert.Fatalf(t, len(lst.Entries) == remaining, "%s %q: have %d objects, want %d",
						kind, msg.Template, len(lst.Entries), remaining)
				}
			})
		}
	})
}

func TestGetClientDisconnectCount(t *testing.T) {
	var (
		proxyURL = tools.RandomProxyURL(t)
		bp       = tools.BaseAPIParams(proxyURL)
		bck      = cmn.Bck{Name: "get-disconnect-" + trand.String(8), Provider: apc.AIS}
		m        = ioContext{
			t:          t,
			bck:        bck,
			num:        10,
			fileSize:   8 * cos.MiB, // exceed loopback socket buffering to reset mid-transfer
			fixedSize:  true,
			chunksConf: &ioCtxChunksConf{}, // not chunked
		}
	)
	tools.CreateBucket(t, proxyURL, bck, nil, true /*cleanup*/)
	m.init(true /*cleanup*/)
	m.puts()

	smap := tools.GetClusterMap(t, proxyURL)
	config, err := api.GetClusterConfig(bp)
	tassert.CheckFatal(t, err)
	statsWait := config.Periodic.StatsTime.D() + time.Second

	for _, counted := range []bool{false, true} {
		if counted {
			_, err := api.SetBucketProps(bp, bck, &cmn.BpropsToSet{
				Features: apc.Ptr(feat.CountClientDisconnectStats),
			})
			tassert.CheckFatal(t, err)
		} else {
			// reset just in case
			var nf feat.Flags
			_, err := api.SetBucketProps(bp, bck, &cmn.BpropsToSet{
				Features: apc.Ptr(nf),
			})
			tassert.CheckFatal(t, err)
		}
		errGetBefore, getBefore := sumGetStats(t, bp, smap)

		tlog.Logfln("Count-Client-Disconnect-Stats=%t: resetting %d GETs mid-transfer", counted, m.num)
		for _, objName := range m.objNames {
			resetGETMidTransfer(t, bp, proxyURL, bck, objName, int64(m.fileSize))
		}
		tlog.Logfln("waiting %v for targets to update stats", statsWait)
		time.Sleep(statsWait)

		errGetAfter, getAfter := sumGetStats(t, bp, smap)
		aborted := int64(m.num) - (getAfter - getBefore)
		tassert.Fatalf(t, aborted > 0, "expected GETs to abort mid-transfer (%s: %d => %d)",
			stats.GetCount, getBefore, getAfter)

		var expected int64
		if counted {
			expected = aborted
		}
		tassert.Fatalf(t, errGetAfter-errGetBefore == expected,
			"Count-Client-Disconnect-Stats=%t, aborted %d: expected %s to grow by %d (%d => %d)",
			counted, aborted, stats.ErrGetCount, expected, errGetBefore, errGetAfter)
	}
}

// sumGetStats returns ErrGetCount and GetCount summed over all targets.
func sumGetStats(t *testing.T, bp api.BaseParams, smap *meta.Smap) (errGet, getCount int64) {
	for _, tsi := range smap.Tmap {
		ds, err := api.GetDaemonStats(bp, tsi)
		tassert.CheckFatal(t, err)
		errGet += tools.GetNamedStatsVal(ds, stats.ErrGetCount)
		getCount += tools.GetNamedStatsVal(ds, stats.GetCount)
	}
	return errGet, getCount
}

// resetGETMidTransfer GETs the object directly from its target and resets
// the TCP connection after reading the response headers.
func resetGETMidTransfer(t *testing.T, bp api.BaseParams, proxyURL string, bck cmn.Bck, objName string, objSize int64) {
	// Resolve the direct target GET URL via proxy redirect so this works with or
	// without AuthN / intra-cluster request signing.
	q := bck.AddToQuery(url.Values{})
	proxyGetURL := strings.TrimRight(proxyURL, "/") + apc.URLPathObjects.Join(bck.Name, objName) + "?" + q.Encode()
	noRedirectClient := *bp.Client
	noRedirectClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, proxyGetURL, http.NoBody)
	tassert.CheckFatal(t, err)
	if bp.Token != "" {
		req.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+bp.Token)
	}
	redirResp, err := noRedirectClient.Do(req)
	tassert.CheckFatal(t, err)
	redirResp.Body.Close()
	// 307 when signed, 301 otherwise
	tassert.Fatalf(t, redirResp.StatusCode == http.StatusTemporaryRedirect || redirResp.StatusCode == http.StatusMovedPermanently,
		"expected redirect status %d or %d, got %d", http.StatusTemporaryRedirect, http.StatusMovedPermanently, redirResp.StatusCode)
	targetGetURL := redirResp.Header.Get(cos.HdrLocation)
	tassert.Fatalf(t, targetGetURL != "", "empty redirect Location header")

	var (
		tr      *http.Transport
		tcpConn *net.TCPConn
	)
	if baseTr, ok := bp.Client.Transport.(*http.Transport); ok {
		tr = baseTr.Clone()
	} else {
		tr = http.DefaultTransport.(*http.Transport).Clone()
	}
	tr.DisableKeepAlives = true
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(4 * cos.KiB)
			tcpConn = tc
		}
		return conn, nil
	}
	if tr.DialTLSContext != nil {
		origDialTLS := tr.DialTLSContext
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := origDialTLS(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if nc, ok := conn.(interface{ NetConn() net.Conn }); ok {
				if tc, ok := nc.NetConn().(*net.TCPConn); ok {
					_ = tc.SetReadBuffer(4 * cos.KiB)
					tcpConn = tc
				}
			}
			return conn, nil
		}
	}
	defer tr.CloseIdleConnections()

	directClient := &http.Client{Transport: tr}
	directReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, targetGetURL, http.NoBody)
	tassert.CheckFatal(t, err)
	if bp.Token != "" {
		directReq.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+bp.Token)
	}
	resp, err := directClient.Do(directReq)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, resp.StatusCode == http.StatusOK, "expected status 200, got %d", resp.StatusCode)
	tassert.Fatalf(t, resp.ContentLength == objSize, "expected content length %d, got %d", objSize, resp.ContentLength)
	tassert.Fatalf(t, tcpConn != nil, "expected TCP connection to serving target")

	// Reset the connection mid-transfer after reading the response headers.
	tassert.CheckFatal(t, tcpConn.SetLinger(0))
	tassert.CheckFatal(t, tcpConn.Close())
	_ = resp.Body.Close()
}

func TestProxyControlBodies(t *testing.T) {
	bp := tools.BaseAPIParams()
	bck := cmn.Bck{Name: trand.String(10), Provider: apc.AIS}
	tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)
	data := bytes.Repeat([]byte("stored-data"), 200000) // object data exceeds the default control-body limit
	client := *bp.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunked=%t", chunked), func(t *testing.T) {
			objName := trand.String(10)
			_, err := api.PutObject(&api.PutArgs{BaseParams: bp, Bck: bck, ObjName: objName, Reader: readers.NewBytes(data)})
			tassert.CheckFatal(t, err)
			request := func(method string, msg apc.ActMsg, status int) {
				t.Helper()
				body := cos.MustMarshal(msg)
				r, err := http.NewRequestWithContext(t.Context(), method, bp.URL+apc.URLPathObjects.Join(bck.Name, objName)+"?provider=ais", bytes.NewReader(body))
				tassert.CheckFatal(t, err)
				if bp.Token != "" {
					r.Header.Set(apc.HdrAuthorization, apc.AuthenticationTypeBearer+" "+bp.Token)
				}
				if chunked {
					r.ContentLength = -1
					r.TransferEncoding = []string{"chunked"}
				}
				resp, err := client.Do(r)
				tassert.CheckFatal(t, err)
				defer resp.Body.Close()
				got, err := io.ReadAll(resp.Body)
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, resp.StatusCode == status, "%s: expected %d, got %d: %s", method, status, resp.StatusCode, got)
				tassert.Fatalf(t, resp.Header.Get(cos.HdrLocation) == "", "%s control request was redirected", method)
			}

			request(http.MethodPatch, apc.ActMsg{Value: cos.StrKVs{"key": "value"}}, http.StatusOK)
			oversized := apc.ActMsg{Value: cos.StrKVs{"key": strings.Repeat("x", cmn.MaxCtrlBodySize)}}
			request(http.MethodPatch, oversized, http.StatusRequestEntityTooLarge)
			request(http.MethodDelete, oversized, http.StatusRequestEntityTooLarge)
			// POST actions have the larger budget and carry no object data
			request(http.MethodPost, apc.ActMsg{Action: apc.ActCheckLock, Value: oversized.Value}, http.StatusOK)

			var got bytes.Buffer
			_, err = api.GetObject(bp, bck, objName, &api.GetArgs{Writer: &got})
			tassert.CheckFatal(t, err)
			tassert.Fatalf(t, bytes.Equal(got.Bytes(), data), "control request changed object data")
			request(http.MethodDelete, apc.ActMsg{}, http.StatusOK)
			_, err = api.GetObject(bp, bck, objName, nil)
			tassert.Fatalf(t, cmn.IsErrHTTPNotFound(err), "object was not deleted: %v", err)
		})
	}
}
