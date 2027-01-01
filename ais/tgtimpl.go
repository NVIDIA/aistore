// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact/xreg"
	"github.com/NVIDIA/aistore/xact/xs"
)

func (*target) DataClient() *http.Client    { return g.client.data }
func (*target) ControlClient() *http.Client { return g.client.control }

func (*target) GetAllRunning(inout *core.AllRunningInOut, periodic bool) {
	xreg.GetAllRunning(inout, periodic)
}

func (t *target) Health(si *meta.Snode, timeout time.Duration, query url.Values) ([]byte, int, error) {
	return t.reqHealth(si, timeout, query, t.owner.smap.get(), false /*retry*/)
}

func (t *target) PutObject(lom *core.LOM, params *core.PutParams) (err error) {
	debug.AssertFunc(func() bool { return params.WorkTag != "" && !params.Atime.IsZero() })
	workFQN := lom.GenFQN(fs.WorkCT, params.WorkTag)

	poi := allocPOI()
	{
		poi.t = t
		poi.lom = lom
		poi.config = cmn.GCO.Get()
		poi.r = params.Reader
		poi.workFQN = workFQN
		poi.atime = params.Atime.UnixNano()
		poi.xctn = params.Xact
		poi.size = params.Size
		poi.owt = params.OWT
		poi.skipEC = params.SkipEC
		poi.skipBackend = params.SkipBackend
		poi.locked = params.Locked
	}
	if poi.owt != cmn.OwtPut {
		poi.cksumToUse = params.Cksum
	}

	switch {
	case params.ChunkSize > 0:
		_, err = poi.chunk(params.ChunkSize)
	default:
		_, err = poi.putObject()
	}

	freePOI(poi)
	debug.Func(func() {
		if err == nil {
			size := lom.Lsize(true)
			// (NOTE: check callers that give us a zero)
			debug.Assertf(params.OWT == cmn.OwtTransform || params.Size <= 0 || params.Size == size, "%s: %d vs %d", lom, params.Size, size)
		}
	})
	return err
}

func (t *target) FinalizeObj(lom *core.LOM, workFQN string, xctn core.Xact, owt cmn.OWT, rmWork bool) (ecode int, err error) {
	if err = cos.Stat(workFQN); err != nil {
		return
	}
	poi := allocPOI()
	{
		poi.t = t
		poi.atime = time.Now().UnixNano()
		poi.lom = lom
		poi.workFQN = workFQN
		poi.owt = owt
		poi.xctn = xctn
		poi.keepWork = !rmWork
	}
	ecode, err = poi.finalize()
	freePOI(poi)
	return
}

func (t *target) EvictObject(lom *core.LOM) (ecode int, err error) {
	ecode, err = t.DeleteObject(lom, true /*evict*/)
	return
}

// - when reqProps are empty or nil: probe presence only (and return nil objprops-v2);
// - note that destination always checks LOM in-memory cache first (that's how lom.Load() always works);
// - see ais/tgthead.go
func (t *target) HeadObjT2T(lom *core.LOM, tsi *meta.Snode, reqProps ...string) (*cmn.ObjectPropsV2, error) {
	smap := t.owner.smap.get()
	return t.headt2t(lom, tsi, smap, reqProps)
}

// batch counterpart of HeadObjT2T
func (t *target) HeadBatchT2T(req *cmn.HdbReq, tsi *meta.Snode) (*apc.HdbResp, error) {
	smap := t.owner.smap.get()
	return t.headBatcht2t(req, tsi, smap)
}

// CopyObject:
// - either creates a full replica of the source object (the `lom` argument)
// - or transforms the object
//
// In both cases, the result is placed at the `params`-defined destination
// in accordance with the configured destination bucket policies.
//
// Destination object _may_ have a different name and _may_ be located in a different bucket.
//
// Scenarios include (but are not limited to):
//   - if both src and dst LOMs are from local buckets the copying then takes place between AIS targets
//     (of this same cluster);
//   - if the src is located in a remote bucket, we always first make sure it is also present in
//     the AIS cluster (by performing a cold GET if need be).
//   - if the dst is cloud, we perform a regular PUT logic thus also making sure that the new
//     replica gets created in the cloud bucket of _this_ AIS cluster.
func (t *target) CopyObject(lom *core.LOM, dm *bundle.DM, params *xs.CoiParams) xs.CoiRes {
	coi := (*coi)(params)
	return coi.do(t, dm, lom)
}

func (t *target) GetCold(ctx context.Context, lom *core.LOM, xkind string, owt cmn.OWT) (ecode int, err error) {
	// lock
	switch owt {
	case cmn.OwtGetTryLock: // e.g., downloader
		if !lom.TryLock(true) {
			if cmn.Rom.V(4, cos.ModAIS) {
				nlog.Warningln(t.String(), lom.String(), owt.String(), "is busy")
			}
			return 0, cmn.ErrSkip // TODO: must be cmn.ErrBusy
		}
	case cmn.OwtGetLock: // regular usage
		lom.Lock(true)
	default:
		// other cold-get use cases include:
		// - cmn.OwtGet, goi.getCold
		// - cmn.OwtGetPrefetchLock, xs/prefetch
		debug.Func(func() { debug.Assert(false, owt.String()) })
		return http.StatusInternalServerError, errors.New("cold-get: invalid " + owt.String())
	}

	// cold GET
	var (
		started = mono.NanoTime()
		bp      = t.Backend(lom.Bck())
	)
	lom.SetCustomMD(nil) // zero-out prev. version custom metadata, if any (compare w/ goi.getCold)
	if ecode, err = bp.GetObj(ctx, lom, owt, nil /*origReq*/); err != nil {
		lom.UncacheDel()
		lom.Unlock(true)
		if cmn.IsErrFailedTo(err) {
			nlog.Warningln(err)
		} else {
			nlog.Warningln("failed to GET remote", lom.Cname(), "[", err, ecode, "]")
		}
		return ecode, err
	}

	// unlock and stats
	lom.Unlock(true)
	lat := mono.SinceNano(started)
	t.rgetstats(bp, lom.Bck().Cname(""), xkind, lom.Lsize(), lat)

	return 0, nil
}

func (t *target) rgetstats(backend core.Backend, cname, xkind string, size, lat int64) {
	vlabs := map[string]string{
		stats.VlabBucket: cname,
		stats.VlabXkind:  xkind,
	}
	t.statsT.IncWith(backend.MetricName(stats.GetCount), vlabs)
	t.statsT.AddWith(
		cos.NamedVal64{Name: backend.MetricName(stats.GetLatencyTotal), Value: lat, VarLabs: vlabs},
		cos.NamedVal64{Name: backend.MetricName(stats.GetSize), Value: size, VarLabs: vlabs},
	)
}

func (t *target) GetColdBlob(params *core.BlobParams, oa *cmn.ObjAttrs) (xctn core.Xact, err error) {
	debug.Assert(params.Lom != nil)
	debug.Assert(params.Msg != nil)
	_, xblob, err := t.blobdlBackground(params, oa)
	if err != nil || xblob == nil {
		return nil, err
	}
	return xblob, nil
}

func (t *target) HeadCold(ctx context.Context, lom *core.LOM, origReq *http.Request) (oa *cmn.ObjAttrs, ecode int, err error) {
	var (
		bp    = t.Backend(lom.Bck())
		now   = mono.NanoTime()
		vlabs = map[string]string{stats.VlabBucket: lom.Bck().Cname("")}
	)
	oa, ecode, err = bp.HeadObj(ctx, lom, origReq)
	if err != nil {
		t.statsT.IncWith(stats.ErrHeadCount, vlabs)
	} else {
		t.statsT.IncWith(bp.MetricName(stats.HeadCount), vlabs)
		t.statsT.AddWith(
			cos.NamedVal64{Name: bp.MetricName(stats.HeadLatencyTotal), Value: mono.SinceNano(now), VarLabs: vlabs},
		)
	}
	return oa, ecode, err
}

func (t *target) GetFromNeighbor(params *core.GfnParams) (*http.Response, error) {
	var (
		lom   = params.Lom
		query = lom.Bck().NewQuery()
	)
	query.Set(apc.QparamIsGFNRequest, "true")
	if params.ArchPath != "" {
		// (compare w/ t.getObject)
		debug.Func(func() {
			debug.Assertf(!strings.HasPrefix(params.ArchPath, lom.ObjName),
				"expecting archpath _in_ archive, got (%q, %q)", params.ArchPath, lom.ObjName)
		})
		query.Set(apc.QparamArchpath, params.ArchPath)
	}

	reqArgs := cmn.AllocHra()
	{
		reqArgs.Method = http.MethodGet
		reqArgs.Base = params.Tsi.URL(cmn.NetIntraData)
		reqArgs.Path = apc.URLPathObjects.Join(lom.Bck().Name, cmn.EscapeObjName(lom.ObjName))
		reqArgs.Query = query
	}

	req, err := reqArgs.Req()
	if err != nil {
		cmn.FreeHra(reqArgs)
		return nil, err
	}
	t.setIntraHdrs(req)

	var (
		tout   = params.Timeout
		config = params.Config
	)
	if config == nil {
		config = cmn.GCO.Get()
	}
	if tout == 0 {
		tout = config.Timeout.SendFile.D()
		if params.ArchPath == "" {
			tout = cos.ClampDuration(tout, config.Client.Timeout.D(), time.Minute)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), tout)
	reqWith := req.WithContext(ctx)

	resp, err := g.client.data.Do(reqWith)
	if err == nil {
		err = cmn.CheckResp(resp, reqWith.Method, reqWith.URL.Path)
	}

	cmn.FreeHra(reqArgs)
	cmn.HreqFree(req)

	if err != nil {
		if resp != nil && resp.Body != nil {
			cos.DrainReader(resp.Body)
			cos.Close(resp.Body)
		}
		cancel()
		return nil, fmt.Errorf("GFN(%s, %s): %w", lom.Cname(), params.Tsi.StringEx(), err)
	}

	resp.Body = &cos.ReaderWithArgs{
		R:       resp.Body,
		OnClose: cancel,
	}
	return resp, nil
}

// send a signed intra-control POST to a peer; body is optional
// (e.g., T2T control - see xact/t2tctrl.go)
// compare with the method below that does only signing
// return response body (e.g., T2T status)
func (t *target) IntraCtrlPost(dst *meta.Snode, path string, body []byte) ([]byte, error) {
	cargs := allocCargs()
	{
		cargs.si = dst
		cargs.timeout = cmn.Rom.MaxKeepalive()
		cargs.req = cmn.HreqArgs{
			Method: http.MethodPost,
			Path:   path,
			Body:   body,
		}
		if len(body) > 0 {
			cargs.req.Header = http.Header{
				cos.HdrContentType: []string{cos.ContentBinary},
			}
		}
	}

	res := t.call(cargs, t.owner.smap.get())
	b, err := res.bytes, res.err

	freeCR(res)
	freeCargs(cargs)
	return b, err
}

// Stamp an already-constructed request to a known intra-cluster peer with
// sender identity and, when enabled, signature headers.
func (t *target) setIntraHdrs(req *http.Request) {
	smap := t.owner.smap.get()
	debug.AssertFunc(func() bool { return smap.isValid() })
	t.htrun.setIntraHdrs(req, smap, true /*peer is present in my Smap*/)
}
