// Package core provides core metadata and in-cluster API
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package core

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
)

//
// ais target: types and interfaces
//

// intra-cluster data path: control structures and types
type (
	PutParams struct {
		Reader      io.ReadCloser
		Cksum       *cos.Cksum // checksum to check
		Atime       time.Time
		Xact        Xact
		WorkTag     string // (=> work fqn)
		Size        int64
		ChunkSize   int64 // if set, the object will be chunked with this size regardless of the bucket's chunk properties
		OWT         cmn.OWT
		SkipEC      bool // don't erasure-code when finalizing
		SkipBackend bool // don't write to backend (e.g., cold-GET caching, rechunk)
		Locked      bool // true if the LOM is already locked by the caller
	}
	PromoteParams struct {
		Bck             *meta.Bck   // destination bucket
		Cksum           *cos.Cksum  // checksum to validate
		Config          *cmn.Config // during xaction
		Xact            Xact        // responsible xaction
		SrcRoot         *os.Root    // non-nil for API promote; caller owns and closes the root
		SrcMustExist    bool        // when true, a missing SrcFQN is an error and not a no-op
		apc.PromoteArgs             // all of the above
	}

	BlobParams struct {
		Lom     *LOM
		Msg     *apc.BlobMsg
		Context context.Context // optional; cancels range reads (client request, parent xaction)

		BlobThreshold int64 // minimum remote object size (bytes); zero disables threshold selection

		// caller/spawner for observability
		// (e.g.: prefetch[abcdef], GET, api-blobdl, and x-start)
		Parent string

		// optional termination callback that _replaces_ the target's IC notification
		// (currently, prefetch => blob-download only)
		TermCB func(n Notif, err error, aborted bool)

		// RespWriter selects one of two modes:
		//   - nil: background/cache-only download; no object-data SGL is allocated;
		//   - non-nil: synchronous streaming; each active worker owns one reusable,
		//     chunk-sized object-data SGL.
		// High memory pressure rejects streaming mode; critical pressure rejects both modes.
		// Streaming is also rejected when estimated SGL and copy-buffer memory exceeds
		// the allocator's available headroom above its configured minimum-free reserve.
		// Client-facing streaming admission failures return ErrTooManyRequests (HTTP 429)
		// before the xaction starts or writes a response; background failures remain ordinary errors.
		RespWriter io.Writer
	}

	GfnParams struct {
		Lom      *LOM
		Tsi      *meta.Snode
		Config   *cmn.Config
		ArchPath string
		Size     int64
		Timeout  time.Duration
	}
)

// Stamp an already-constructed intra-cluster request to a known intra-cluster peer with:
// - sender identity and,
// - when enabled, signature headers.
// See related: IntraCtrlPost
type (
	SetIntraHdrs func(req *http.Request)
)

type (
	// a node that can also write objects
	TargetPut interface {
		Node

		// Space
		OOS(*fs.CapStatus, *cmn.Config, *fs.Tcdf) fs.CapStatus

		// xactions (jobs) now
		GetAllRunning(inout *AllRunningInOut, periodic bool)

		// PUT params.Reader => lom
		PutObject(lom *LOM, params *PutParams) (err error)

		// utilize blob downloader to cold-GET => (lom | custom write callback)
		GetColdBlob(params *BlobParams, oa *cmn.ObjAttrs) (xctn Xact, err error)
	}

	// local target node
	TargetLoc interface {
		TargetPut

		fs.HC

		// backend
		Backend(*meta.Bck) Backend

		// Node health
		Health(si *meta.Snode, timeout time.Duration, query url.Values) (body []byte, ecode int, err error)
	}

	// all of the above; for implementations, see `ais/tgtimpl.go` and `ais/htrun.go`
	Target interface {
		TargetLoc

		// target <=> target & target => backend (no streams)
		DataClient() *http.Client
		ControlClient() *http.Client

		// core object (+ PutObject above)
		// rmWork: remove workFQN on error (otherwise, the caller removes it or rolls back)
		FinalizeObj(lom *LOM, workFQN string, xctn Xact, owt cmn.OWT, rmWork bool) (ecode int, err error)
		EvictObject(lom *LOM) (ecode int, err error)
		DeleteObject(lom *LOM, evict bool) (ecode int, err error)

		GetCold(ctx context.Context, lom *LOM, xkind string, owt cmn.OWT) (ecode int, err error)

		HeadCold(ctx context.Context, lom *LOM, origReq *http.Request) (objAttrs *cmn.ObjAttrs, ecode int, err error)

		Promote(params *PromoteParams) (ecode int, err error)
		HeadObjT2T(lom *LOM, tsi *meta.Snode, reqProps ...string) (*cmn.ObjectPropsV2, error)
		HeadBatchT2T(req *cmn.HdbReq, tsi *meta.Snode) (*apc.HdbResp, error)

		ECRestoreReq(ct *CT, tsi *meta.Snode, uuid string) error

		BMDVersionFixup(r *http.Request, bck ...cmn.Bck)

		GetFromNeighbor(params *GfnParams) (*http.Response, error)

		// Send a stamped/signed intra-control POST to the destination node.
		// The default way for subsystems below `ais` to issue one-shot control-plane
		// requests; see related: SetIntraHdrs (EC shared streams).
		IntraCtrlPost(dst *meta.Snode, path string, body []byte) ([]byte, error)
	}
)
