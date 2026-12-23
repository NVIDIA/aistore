// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/stats"
)

// HEAD(object) with selective property retrieval via the `props` query param
// - empty or absent `props`: name and size only (e.g., intra-cluster presence probes)
// - cold-HEAD + latest: may call lom.Persist iff detected change (see _syncHEAD)
func (t *target) objHeadV2(r *http.Request, whdr http.Header, dpq *dpq, bck *meta.Bck, lom *core.LOM) (int, error) {
	var (
		started     = mono.NanoTime()
		versionID   = dpq.get(apc.QparamVersionID)
		fltPresence int
		exists      = true
	)
	if tmp := dpq.get(apc.QparamFltPresence); tmp != "" {
		var erp error
		fltPresence, erp = strconv.Atoi(tmp)
		debug.AssertNoErr(erp)
	}
	if err := lom.InitBck(bck); err != nil {
		if cmn.IsErrBucketNought(err) {
			return http.StatusNotFound, err
		}
		return 0, err
	}

	if err := lom.Load(true /*cache it*/, false /*locked*/); err == nil {
		if apc.IsFltNoProps(fltPresence) && versionID == "" {
			return 0, nil
		}
		if fltPresence == apc.FltExistsOutside {
			return 0, fmt.Errorf(fmtOutside, lom.Cname(), fltPresence)
		}
	} else {
		if !cmn.IsErrObjNought(err) {
			return 0, err
		}
		exists = false
		if fltPresence == apc.FltPresentCluster {
			exists = lom.RestoreToLocation()
		}
	}

	if !exists {
		if bck.IsAIS() || apc.IsFltPresent(fltPresence) {
			return http.StatusNotFound, cos.NewErrNotFound(t, lom.Cname())
		}
	}

	// version ID: when the in-cluster copy is absent or differs, respond with the matching remote object
	var voa *cmn.ObjAttrs
	if versionID != "" {
		if !exists || !versionMatches(lom.Bck(), lom, versionID) {
			if apc.IsFltPresent(fltPresence) {
				return http.StatusNotFound, cos.NewErrNotFound(t, lom.Cname())
			}
			oa, ecode, err := t.headColdVersion(lom, r, versionID, dpq.latestVer)
			if err != nil {
				return ecode, err
			}
			oa.Atime = 0
			voa, exists = oa, false
		}
		if apc.IsFltNoProps(fltPresence) {
			return 0, nil
		}
	}

	whdr.Set(cmn.HdrObjPresent, strconv.FormatBool(exists))

	// cold-HEAD: check remote backend if object not found locally or if latest version requested
	var (
		oah    *cmn.ObjAttrs
		latest = dpq.latestVer
	)
	switch {
	case voa != nil:
		oah = voa
	case versionID != "":
		oah = lom.ObjAttrs() // in-cluster copy is the requested version
	case !exists || latest:
		oa, ecode, err := t.HeadCold(context.Background(), lom, r)
		if err != nil {
			switch {
			case ecode == http.StatusTooManyRequests || ecode == http.StatusServiceUnavailable:
				debug.Func(func() { debug.Assertf(cmn.IsErrTooManyRequests(err), "expecting err-remote-retriable, got %T", err) })
			case ecode != http.StatusNotFound:
				err = cmn.NewErrFailedTo(t, "HEAD", lom.Cname(), err)
			case latest:
				ecode = http.StatusGone
			}
			return ecode, err
		}
		if apc.IsFltNoProps(fltPresence) {
			return 0, nil
		}

		if exists && latest {
			if e := lom.ObjAttrs().CheckEq(oa); e != nil {
				return http.StatusConflict, cmn.NewErrRemoteMetadataMismatch(e)
			}
			if lom.Bck().IsCloud() {
				_syncHEAD(lom, oa)
			}
			oah = lom.ObjAttrs()
		} else {
			oa.Atime = 0
			oah = oa
		}
	default:
		oah = lom.ObjAttrs()
	}

	// build and serialize to response headers (V2: selective properties)
	requestedProps := dpq.get(apc.QparamProps)
	if err := _objHeadV2(lom, exists, oah, requestedProps, whdr); err != nil {
		return http.StatusBadRequest, err
	}

	delta := mono.SinceNano(started)
	vlabs := bvlabs(bck)
	t.statsT.IncWith(stats.HeadCount, vlabs)
	t.statsT.AddWith(
		cos.NamedVal64{Name: stats.HeadLatencyTotal, Value: delta, VarLabs: vlabs},
	)
	return 0, nil
}

// remote-owned metadata (cmn.ObjAttrs.SyncRemote) - remote wins
// - best-effort: skip when the object is busy or changed/deleted
// - ignore errors (verbose log only)
func _syncHEAD(lom *core.LOM, oa *cmn.ObjAttrs) {
	if !lom.ObjAttrs().NeedSyncRemote(oa) {
		return
	}

	// slow path
	if !lom.TryLock(true) {
		return
	}
	defer lom.Unlock(true)

	// recheck under lock
	if err := lom.Load(false /*cache it*/, true /*locked*/); err != nil {
		return
	}
	if noa := lom.ObjAttrs(); noa.CheckEq(oa) != nil || !noa.SyncRemote(oa) {
		return
	}

	// do
	if err := lom.Persist(); err != nil {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Warningln("failed to sync-HEAD:", lom.Cname(), err)
		}
		return
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln("sync-HEAD:", lom.Cname())
	}
}

// serialize assorted properties to response header
func _objHeadV2(lom *core.LOM, exists bool, attrs *cmn.ObjAttrs, requestedProps string, hdr http.Header) error {
	var (
		withChecksum     bool
		withAtime        bool
		withVersion      bool
		withCustom       bool
		withLastModified bool
		withETag         bool
	)
	if requestedProps != "" {
		for prop := range strings.SplitSeq(requestedProps, apc.LsPropsSepa) {
			prop = strings.TrimSpace(prop)
			if prop == "" {
				continue
			}
			switch prop {
			// name and size are always included (no-op, but valid props)
			case apc.GetPropsName, apc.GetPropsSize:
			// base attrs (via cmn.ToHeader)
			case apc.GetPropsChecksum:
				withChecksum = true
			case apc.GetPropsAtime:
				withAtime = true
			case apc.GetPropsVersion:
				withVersion = true
			case apc.GetPropsCustom:
				withCustom = true
			case apc.GetPropsLastModified:
				withLastModified = true
			case apc.GetPropsETag:
				withETag = true

			// extended attrs
			case apc.GetPropsLocation:
				if exists {
					hdr.Set(cmn.HdrObjLocation, lom.Location())
				}
			case apc.GetPropsCopies:
				if exists {
					mirror := cmn.Mirror{Copies: lom.NumCopies(), Paths: lom.MirrorPaths()}
					mirror.ToHeader(hdr)
				}
			case apc.GetPropsEC:
				if exists && lom.ECEnabled() {
					if md, err := ec.ObjectMetadata(lom.Bck(), lom.ObjName); err == nil {
						ecmd := &cmn.EC{
							Generation:   md.Generation,
							DataSlices:   md.Data,
							ParitySlices: md.Parity,
							IsECCopy:     md.IsCopy,
						}
						ecmd.ToHeader(hdr)
					}
				}
			case apc.GetPropsChunked:
				if exists && lom.IsChunked() {
					lom.Lock(false)
					_chunksHeadV2(lom, hdr)
					lom.Unlock(false)
				}
			default:
				return fmt.Errorf("invalid property %q in props list", prop)
			}
		}
	}

	// size (always, including 0), and requested base attrs only
	// (cmn.ToHeader skips zero values)
	hdr.Set(cos.HdrContentLength, strconv.FormatInt(attrs.Size, 10))
	if exists {
		attrs.ContentTypeToHeader(hdr) // see related TODO above
	}
	if withChecksum || withAtime || withVersion || withCustom {
		var (
			sel   cmn.ObjAttrs
			cksum *cos.Cksum
		)
		if withChecksum {
			cksum = attrs.Checksum()
		}
		if withAtime {
			sel.Atime = attrs.Atime
		}
		if withVersion {
			sel.Ver = attrs.Ver
		}
		if withCustom {
			sel.CustomMD = attrs.CustomMD
		}
		cmn.ToHeader(&sel, hdr, cksum)
	}

	// only local validators may fall back to filesystem metadata
	var (
		source   s3.OAH = attrs
		mtimeStr string
		mtime    time.Time
	)
	if exists {
		source = lom
	}
	if withLastModified {
		if mtimeStr, mtime = source.LastModifiedStr(); mtimeStr != "" {
			hdr.Set(cos.HdrLastModified, mtimeStr)
		}
	}
	if withETag {
		if etag := source.ETag(mtime, exists /*allow syscall*/); etag != "" { // empty w/ no checksum
			hdr.Set(cos.HdrETag, cmn.QuoteETag(etag))
		}
	}
	return nil
}

// TODO: revisit to consider average chunk size, and more
func _chunksHeadV2(lom *core.LOM, hdr http.Header) {
	ufest, err := core.NewUfest("", lom, true /*mustExist*/)
	if err != nil {
		nlog.Errorln(err, "[", lom.Cname(), "]") // (unlikely)
		return
	}
	if err := ufest.LoadCompleted(lom); err != nil {
		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Warningln(err, "[", lom.Cname(), "]")
		}
		return
	}

	var (
		maxChunkSize int64
		count        = ufest.Count()
	)
	for num := 1; num <= count; num++ {
		if chunk, errChunk := ufest.GetChunk(num); errChunk == nil && chunk != nil {
			if chunkSize := chunk.Size(); chunkSize > maxChunkSize {
				maxChunkSize = chunkSize
			}
		}
	}
	chunks := &cmn.Chunks{ChunkCount: count, MaxChunkSize: maxChunkSize}
	chunks.ToHeader(hdr)
}
