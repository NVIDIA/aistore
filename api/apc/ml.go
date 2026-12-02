// Package apc: API control messages and constants
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package apc

import (
	"encoding/json"
	"fmt"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
)

// Definitions
// ===========
// - GetBatch() supports reading (and returning in a single TAR) - multiple objects, multiple archived (sharded) files,
//   multiple ranges over the specified objects (or archived files), or any mix thereof.
//
// - TAR is not the only supported output format - compression is supported in a variety of ways (see `OutputFormat`)
//    - here and elsewhere, "TAR" is used strictly for reading convenience.
//
// - When GetBatch() returns an error all the other returned data and/or metadata (if any) can be ignored and dropped.
//
// - When GetBatch() succeeds (err == nil):
//    - user should expect the same exact number of entries in the MossResp and the same number of files
//      in the resulting TAR
//    - the order: entries in the response (MossResp, TAR) are ordered in **precisely** the same order as in the MossReq.
//
// - Naming convention:
//    - by default, files in the resulting TAR are named <Bucket>/<ObjName>
//    - `OnlyObjName` further controls the naming:
//       - when set:            archived (sharded) files are named as <ObjName>/<archpath> in the resulting TAR
//       - otherwise (default): archived files are named as <Bucket>/<ObjName>/<archpath>
//    The third variant (just <archpath>) is not currently supported to avoid ambiguity.
//
// - When (and only if) `ContinueOnErr` is set true:
//   - missing files will not result in GetBatch() failure
//   - missing files will be present in the resulting TAR
//     - with "__404__/" prefix and zero size
//     - if you extract resulting TAR you'll find them all in one place: under __404__/<Bucket>/<ObjName>.
//
// - Colocation hint:
//   - 0 (default): no optimization - suitable for uniformly distributed data lakes where objects are spread
//     evenly across all targets
//   - 1: target-aware - indicates that objects in this batch are collocated on few targets;
//     proxy will compute HRW distribution and select the optimal distributed target (DT) to minimize
//     cross-cluster data movement
//   - 2: target and shard-aware - implies level 1, plus indicates that archpaths are collocated in few shards;
//     enables additional optimization for archive handle reuse
//   E.g., use level 1 or 2 when input TARs were constructed to requested batches.
//
// - Start/Length (MossIn structure below) define an optional read range.
//   When ArchPath is empty, the range applies to the object bytes as stored.
//   In other words, a range over an archive object with empty ArchPath is a raw byte range.
//   When ArchPath is set, the range applies to the extracted archived file.
//   Forms (offset + length):
//     - (Start=0, Length=0):    the entire object/file (no range)
//     - (Start=N, Length=L>0):  exactly L bytes starting at offset N
//     - (Start=N, Length=-1):   open-ended - from offset N to the end (cos.ContentLengthUnknown);
//                               (Start=0, Length=-1) is therefore equivalent to the whole object/file
//   Length 0 with a non-zero Start is rejected (use -1 to read to the end). Out-of-bounds
//   ranges (Start >= size, or Start+Length > size) => ErrRangeNotSatisfiable.
//
// - Returned size:
//   - when the requested file is found the corresponding MossOut.Size will be equal
//     (the number of bytes in the respective TAR-ed payload)
//   - when Start/Length define a valid read range, MossOut.Size equals Length.

const (
	MossMissingDir = "__404__"
)

const (
	MossMetaPart = "metadata"
	MossDataPart = "archive"
)

type ColocLevel uint8

const (
	ColocNone ColocLevel = iota // no optimization
	ColocOne                    // target-aware: when routing request, select DT (leader) to maximize number of entries per target
	ColocTwo                    // shard-aware: ColocOne + cache hot shards in memory
)

type (
	MossIn struct {
		ObjName string `json:"objname"`
		// optional fields
		Bucket   string `json:"bucket,omitempty"`   // if present, overrides cmn.Bck from the GetBatch request
		Provider string `json:"provider,omitempty"` // e.g. "s3", "ais", etc.
		Uname    string `json:"uname,omitempty"`    // per-object, fully qualified - defines the entire (bucket, provider, objname) triplet, and more
		ArchPath string `json:"archpath,omitempty"` // extract the specified file from an object ("shard") formatted as: .tar, .tgz or .tar.gz, .zip, .tar.lz4;
		Opaque   []byte `json:"opaque,omitempty"`   // user-provided identifier - e.g., to maintain one-to-many
		Start    int64  `json:"start,omitempty"`
		Length   int64  `json:"length,omitempty"`
	}
	MossReq struct {
		OutputFormat  string     `json:"mime,omitempty"`  // enum { archive.ExtTar, archive.ExtTGZ, ... } from "cmn/archive/mime.go"; empty string defaults to TAR
		In            []MossIn   `json:"in"`              // of arbitrary size >= 1
		ContinueOnErr bool       `json:"coer,omitempty"`  // primary usage: ignore missing files and/or objects - include them under "__404__/" prefix and keep going
		OnlyObjName   bool       `json:"onob"`            // name-in-archive: default naming convention is <Bucket>/<ObjName>; set this flag to have <ObjName> only
		StreamingGet  bool       `json:"strm"`            // stream resulting archive prior to finalizing it in memory
		Colocation    ColocLevel `json:"coloc,omitempty"` // enum { 0=ColocNone, 1=ColocOne, 2=ColocTwo }
	}
	MossOut struct {
		ObjName  string `json:"objname"`            // same as the corresponding MossIn.ObjName
		ArchPath string `json:"archpath,omitempty"` // ditto
		Bucket   string `json:"bucket"`             // ditto
		Provider string `json:"provider"`           // ditto
		ErrMsg   string `json:"err_msg,omitempty"`  // e.g., when missing
		Opaque   []byte `json:"opaque,omitempty"`   // from the corresponding MossIn; multi-objname logic on the client side
		Size     int64  `json:"size"`
	}
	MossResp struct {
		UUID string    `json:"uuid"`
		Out  []MossOut `json:"out"`
	}
)

// in-archive naming [convention]:
// bucket/object skipping provider, uuid, and/or namespace
func (in *MossIn) NameInRespArch(bucket string, onlyObjName bool) string {
	switch {
	case onlyObjName:
		return in.ObjName
	case in.Uname != "":
		debug.Assert(false, "Uname must be handled by the caller to produce cmn.Bck (and then call this method with it)")
		return ""
	case in.Bucket == "":
		return bucket + "/" + in.ObjName
	default:
		return in.Bucket + "/" + in.ObjName
	}
}

// validate ArchPath and ObjName
func (in *MossIn) UnmarshalJSON(data []byte) error {
	type alias MossIn
	var tmp = (*alias)(in)
	if err := json.Unmarshal(data, tmp); err != nil {
		return err
	}

	if err := cos.ValidateOname(in.ObjName); err != nil {
		return err
	}
	if in.ArchPath != "" {
		if err := cos.ValidateArchpath(in.ArchPath); err != nil {
			return fmt.Errorf("%v (oname: %q)", err, in.ObjName)
		}
	}
	// Length == cos.ContentLengthUnknown (-1) is an open-ended range [Start, EOF).
	// (Start=0, Length=0) is the whole object; a non-zero Start with Length 0 is invalid
	// (an explicit -1 is required to read to the end). Length < -1 is always invalid.
	if in.Start < 0 || in.Length < cos.ContentLengthUnknown || (in.Start != 0 && in.Length == 0) {
		// note: avoid echoing the -1 open-ended sentinel back to the user
		var s string
		if in.Length == cos.ContentLengthUnknown {
			s = fmt.Sprintf("start=%d (oname: %q)", in.Start, in.ObjName)
		} else {
			s = fmt.Sprintf("start=%d,length=%d (oname: %q)", in.Start, in.Length, in.ObjName)
		}
		return cos.NewErrRangeNotSatisfiable(nil, []string{s}, cos.ContentLengthUnknown /* -1 */)
	}
	return nil
}

func (in *MossIn) CheckRange(size int64) (off, length int64, err error) {
	off, length = in.Start, in.Length
	if off == 0 && length == 0 {
		return 0, size, nil // whole object (no range)
	}
	if length == cos.ContentLengthUnknown {
		// open-ended range: read [off, EOF) - report only the start (no -1 sentinel)
		if off < 0 || off >= size {
			s := fmt.Sprintf("start=%d", off)
			return 0, 0, cos.NewErrRangeNotSatisfiable(nil, []string{s}, size)
		}
		return off, size - off, nil
	}
	if off < 0 || length <= 0 || off >= size || length > size-off {
		s := fmt.Sprintf("start=%d,length=%d", off, length)
		return 0, 0, cos.NewErrRangeNotSatisfiable(nil, []string{s}, size)
	}
	return off, length, nil
}
