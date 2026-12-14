// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import (
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
)

// LOM custom metadata stored under `lomCustomMD`.
const (
	// source of the cold-GET and download; the values include all
	// 3rd party backend providers
	SourceObjMD = "source"

	// downloader' source is "web"
	WebObjMD = "web"

	// system-supported custom attrs - supportedRemAttrs
	VersionObjMD = "version" // "generation" for GCP, "version" for AWS but only if the bucket is versioned, etc.
	CRC32CObjMD  = cos.ChecksumCRC32C
	MD5ObjMD     = cos.ChecksumMD5
	ETag         = cos.HdrETag

	// LsoLastModified: RFC3339 (list-objects)
	// see also, and separately, cos.HdrLastModified: RFC1123GMT / (HTTP header semantics)
	LsoLastModified = "LastModified"

	// as the name implies
	OrigFntl = "orig_fntl"
)

// reserved custom metadata key (currently, only OrigFntl):
// - set internally and local to a given target: never sent over the wire (ToHeader, FromHeader)
// - cannot be set via API (AddCustomMD, ValidateUserCustomMD) and survives replacement (KeepReservedCustom)
func isReservedCust(k string) bool { return k == OrigFntl }

func _errCustFormatKey(k string) error {
	return fmt.Errorf("%s: %q is a reserved key", tagCustom, k)
}

// carry over reserved keys from the existing custom metadata
func CopyReservedCust(from, to cos.StrKVs) {
	if v, ok := from[OrigFntl]; ok {
		to[OrigFntl] = v
	}
}

// universally supported by all Cloud backends
var supportedRemAttrs = [...]string{VersionObjMD, CRC32CObjMD, MD5ObjMD, ETag, cos.HdrLastModified, cos.HdrContentType}

type (
	// ObjectProps is the legacy native object HEAD v1 response.
	//
	// Deprecated: Use ObjectPropsV2 for native object HEAD responses.
	ObjectProps struct {
		Bck Bck `json:"bucket"`
		ObjAttrs
		Name     string `json:"name"`
		Location string `json:"location"` // see also `GetPropsLocation`
		Mirror   Mirror `json:"mirror"`
		EC       EC     `json:"ec"`
		Present  bool   `json:"present"` // true if object is in-cluster
	}

	// NOTE: pointer fields are _advanced_ - included only when explicitly requested
	ObjectPropsV2 struct {
		EC           *EC     `json:"ec,omitempty"`
		Mirror       *Mirror `json:"mirror,omitempty"`
		Chunks       *Chunks `json:"chunks,omitempty"`
		Location     *string `json:"location,omitempty"`
		Bck          Bck     `json:"bucket"`
		Name         string  `json:"name"`
		LastModified string  `json:"last_modified"`
		ETag         string  `json:"etag"`
		ObjAttrs
		Present bool `json:"present"`
	}
)

type (
	// see also apc.HdrObjAtime et al. @ api/apc/const.go (and note that naming must be consistent)
	ObjAttrs struct {
		Cksum    *cos.Cksum `json:"checksum,omitempty"`  // object checksum (cloned)
		CustomMD cos.StrKVs `json:"custom-md,omitempty"` // custom metadata: ETag, MD5, CRC, user-defined ...
		Ver      *string    `json:"version,omitempty"`   // object version
		Atime    int64      `json:"atime,omitempty"`     // access time (nanoseconds since UNIX epoch)
		Size     int64      `json:"size,omitempty"`      // object size (bytes)
	}
	EC struct {
		Generation   int64 `json:"generation"`
		DataSlices   int   `json:"data"`
		ParitySlices int   `json:"parity"`
		IsECCopy     bool  `json:"replicated"`
	}
	Mirror struct {
		Paths  []string `json:"paths,omitempty"`
		Copies int      `json:"copies,omitempty"`
	}
	Chunks struct {
		ChunkCount   int   `json:"count"`          // number of chunks
		MaxChunkSize int64 `json:"max_chunk_size"` // size of the largest chunk (bytes)
	}
)

type headerSerializer interface {
	ToHeader(http.Header)
	FromHeader(http.Header) error
}

// validateToHeaderCoverage ensures ToHeader() and FromHeader() methods cover all struct fields.
// This runs at init time to catch missing updates when new fields are added.
func validateToHeaderCoverage(v headerSerializer, prefix string) {
	hdr := make(http.Header, 4)
	v.ToHeader(hdr)

	// 1. Verify ToHeader sets all fields
	// Note: IterFields on standalone struct returns "generation", but props2hdr has "ec.generation"
	err := IterFields(v, func(tag string, _ IterField) (error, bool) {
		fullTag := prefix + "." + tag
		headerName := props2hdr[fullTag]
		if hdr.Get(headerName) == "" {
			debug.Assert(false, "ToHeader method missing field: ", fullTag,
				" (header: ", headerName, ") - update ", prefix, ".ToHeader()")
		}
		return nil, false
	}, IterOpts{OnlyRead: true})
	debug.AssertNoErr(err)

	// 2. Verify FromHeader parses all fields (round-trip test)
	if err := v.FromHeader(hdr); err != nil {
		debug.Func(func() { debug.Assert(false, "FromHeader failed: ", err.Error(), " - update ", prefix, ".FromHeader()") })
	}
}

// interface guard
var (
	_ cos.OAH          = (*ObjAttrs)(nil)
	_ headerSerializer = (*EC)(nil)
	_ headerSerializer = (*Mirror)(nil)
	_ headerSerializer = (*Chunks)(nil)
)

// static map: [internal (json) obj prop => canonical http header]
var (
	props2hdr cos.StrKVs

	// Fixed header names are also needed by clients before InitObjProps2Hdr.
	hdrECGeneration  = apc.PropToHeader("ec.generation")
	hdrECData        = apc.PropToHeader("ec.data")
	hdrECParity      = apc.PropToHeader("ec.parity")
	hdrECReplicated  = apc.PropToHeader("ec.replicated")
	hdrMirrorCopies  = apc.PropToHeader("mirror.copies")
	hdrMirrorPaths   = apc.PropToHeader("mirror.paths")
	hdrChunksCount   = apc.PropToHeader("chunks.count")
	hdrChunksMaxSize = apc.PropToHeader("chunks.max_chunk_size")
	HdrObjPresent    = apc.PropToHeader("present")
	hdrObjLocation   = apc.PropToHeader(apc.GetPropsLocation)
)

func InitObjProps2Hdr() {
	props2hdr = make(cos.StrKVs, 24)

	// Register V1 property tags
	op := &ObjectProps{}
	err := IterFields(op, func(tag string, _ IterField) (error, bool) {
		name := apc.PropToHeader(tag)
		props2hdr[tag] = name // internal (json) obj prop => canonical http header
		return nil, false
	}, IterOpts{OnlyRead: false})
	debug.AssertNoErr(err)

	// Register V2-specific property tags (e.g., chunks.*)
	opV2 := &ObjectPropsV2{}
	err = IterFields(opV2, func(tag string, _ IterField) (error, bool) {
		if _, exists := props2hdr[tag]; !exists {
			name := apc.PropToHeader(tag)
			props2hdr[tag] = name
		}
		return nil, false
	}, IterOpts{OnlyRead: false})
	debug.AssertNoErr(err)

	// Validate ToHeader methods cover all fields - create fake instances, then verify all fields are in the resulting headers
	debug.Func(func() {
		validateToHeaderCoverage(&EC{Generation: 1, DataSlices: 2, ParitySlices: 1, IsECCopy: true}, "ec")
		validateToHeaderCoverage(&Mirror{Copies: 2, Paths: []string{"/tmp"}}, "mirror")
		validateToHeaderCoverage(&Chunks{ChunkCount: 10, MaxChunkSize: 1024}, "chunks")
	})
}

// (compare with apc.PropToHeader)
func PropToHeader(prop string) string {
	headerName, ok := props2hdr[prop]
	debug.Assert(ok, "unknown obj prop: ", prop) // NOTE: assuming, InitObjProps2Hdr captures all statically
	return headerName
}

//
// ToHeader methods - serialize struct fields to HTTP headers without reflection
// NOTE: when adding new fields to these structs, update the corresponding ToHeader method
//

func (ec *EC) ToHeader(hdr http.Header) {
	hdr.Set(PropToHeader("ec.generation"), strconv.FormatInt(ec.Generation, 10))
	hdr.Set(PropToHeader("ec.data"), strconv.Itoa(ec.DataSlices))
	hdr.Set(PropToHeader("ec.parity"), strconv.Itoa(ec.ParitySlices))
	hdr.Set(PropToHeader("ec.replicated"), strconv.FormatBool(ec.IsECCopy))
}

func (m *Mirror) ToHeader(hdr http.Header) {
	hdr.Set(PropToHeader("mirror.copies"), strconv.Itoa(m.Copies))
	if len(m.Paths) > 0 {
		hdr.Set(PropToHeader("mirror.paths"), strings.Join(m.Paths, ","))
	}
}

func (c *Chunks) ToHeader(hdr http.Header) {
	hdr.Set(PropToHeader("chunks.count"), strconv.Itoa(c.ChunkCount))
	hdr.Set(PropToHeader("chunks.max_chunk_size"), strconv.FormatInt(c.MaxChunkSize, 10))
}

//
// FromHeader methods - deserialize struct fields from HTTP headers without reflection
//

func (ec *EC) FromHeader(hdr http.Header) error {
	var err error
	if v := hdr.Get(hdrECGeneration); v != "" {
		if ec.Generation, err = strconv.ParseInt(v, 10, 64); err != nil {
			return fmt.Errorf("invalid ec.generation %q: %w", v, err)
		}
	}
	if v := hdr.Get(hdrECData); v != "" {
		if ec.DataSlices, err = strconv.Atoi(v); err != nil {
			return fmt.Errorf("invalid ec.data %q: %w", v, err)
		}
	}
	if v := hdr.Get(hdrECParity); v != "" {
		if ec.ParitySlices, err = strconv.Atoi(v); err != nil {
			return fmt.Errorf("invalid ec.parity %q: %w", v, err)
		}
	}
	if v := hdr.Get(hdrECReplicated); v != "" {
		ec.IsECCopy = cos.IsParseBool(v)
	}
	return nil
}

func (m *Mirror) FromHeader(hdr http.Header) error {
	var err error
	if v := hdr.Get(hdrMirrorCopies); v != "" {
		if m.Copies, err = strconv.Atoi(v); err != nil {
			return fmt.Errorf("invalid mirror.copies %q: %w", v, err)
		}
	}
	if v := hdr.Get(hdrMirrorPaths); v != "" {
		m.Paths = strings.Split(v, ",")
	}
	return nil
}

func (c *Chunks) FromHeader(hdr http.Header) error {
	var err error
	if v := hdr.Get(hdrChunksCount); v != "" {
		if c.ChunkCount, err = strconv.Atoi(v); err != nil {
			return fmt.Errorf("invalid chunks.count %q: %w", v, err)
		}
	}
	if v := hdr.Get(hdrChunksMaxSize); v != "" {
		if c.MaxChunkSize, err = strconv.ParseInt(v, 10, 64); err != nil {
			return fmt.Errorf("invalid chunks.max_chunk_size %q: %w", v, err)
		}
	}
	return nil
}

func (oa *ObjAttrs) String() string {
	return fmt.Sprintf("%dB, v%q, %s, %+v", oa.Size, oa.Version(), oa.Cksum, oa.CustomMD)
}

func (oa *ObjAttrs) Lsize(_ ...bool) int64   { return oa.Size }
func (oa *ObjAttrs) AtimeUnix() int64        { return oa.Atime }
func (oa *ObjAttrs) Checksum() *cos.Cksum    { return oa.Cksum }
func (oa *ObjAttrs) SetCksum(ty, val string) { oa.Cksum = cos.NewCksum(ty, val) }

func (oa *ObjAttrs) EqCksum(cksum *cos.Cksum) bool {
	return !cos.NoneC(oa.Cksum) && oa.Cksum.Equal(cksum)
}

// usage:
// - in-cluster object
// - no changes since the previous check, atime excluding
// see also:
// - ObjAttrs.CheckEq that compares (in-cluster <=> remote)
func (oa *ObjAttrs) EqLocal(other *ObjAttrs) bool {
	return oa.Size == other.Size && oa.Version() == other.Version() && oa.Cksum.Equal(other.Cksum) &&
		maps.Equal(oa.CustomMD, other.CustomMD)
}

func (oa *ObjAttrs) Version(_ ...bool) string {
	if oa.Ver == nil {
		return ""
	}
	return *oa.Ver
}

func (oa *ObjAttrs) VersionPtr() *string     { return oa.Ver }
func (oa *ObjAttrs) CopyVersion(oah cos.OAH) { oa.Ver = oah.VersionPtr() }

func (oa *ObjAttrs) SetVersion(ver string) {
	if ver == "" {
		oa.Ver = nil
	} else {
		oa.Ver = &ver
	}
}

func (oa *ObjAttrs) SetSize(size int64) {
	debug.Assert(oa.Size == 0)
	oa.Size = size
}

func (oa *ObjAttrs) GetCustomMD() cos.StrKVs   { return oa.CustomMD }
func (oa *ObjAttrs) SetCustomMD(md cos.StrKVs) { oa.CustomMD = md }

func (oa *ObjAttrs) GetCustomKey(key string) (val string, exists bool) {
	val, exists = oa.CustomMD[key]
	return
}

// add (or replace) custom keys; validate the merged result first and, on error, change nothing
func (oa *ObjAttrs) AddCustomMD(custom cos.StrKVs) error {
	var size int
	for k, v := range oa.CustomMD {
		if _, ok := custom[k]; !ok && !isReservedCust(k) {
			size += len(k) + len(v)
		}
	}
	for k, v := range custom {
		if isReservedCust(k) {
			return _errCustFormatKey(k)
		}
		size += len(k) + len(v)
		if err := CheckCustKV(k, v, size); err != nil {
			return err
		}
	}
	if size > maxSizeCustomKVs { // (empty `custom`, oversized existing)
		return newErrCustomSize(size)
	}
	for k, v := range custom {
		oa.SetCustomKey(k, v)
	}
	return nil
}

func (oa *ObjAttrs) SetCustomKey(k, v string) {
	debug.Assert(k != "")
	if oa.CustomMD == nil {
		oa.CustomMD = make(cos.StrKVs, 6)
	}
	// NOTE: custom MD stores unquoted ETag (see cmn/backend helpers and consistent quoting rules)
	debug.Func(func() {
		if k != ETag {
			return
		}
		debug.Assertf(v != "" && v[0] != '"', "empty or quoted ETag %q", v)
	})
	oa.CustomMD[k] = v
}

func (oa *ObjAttrs) DelStdCustom() {
	for _, key := range stdCustomProps {
		delete(oa.CustomMD, key)
	}
}

func (oa *ObjAttrs) DelCustomKey(k string) {
	delete(oa.CustomMD, k)
}

// SetContentType stores only non-default values.
func (oa *ObjAttrs) SetContentType(v string) {
	if IsDefaultContentType(v) {
		oa.DelCustomKey(cos.HdrContentType)
		return
	}
	oa.SetCustomKey(cos.HdrContentType, v)
}

// GET and HEAD responses: stored Content-Type, if any; otherwise cos.ContentBinary
func (oa *ObjAttrs) ContentTypeToHeader(hdr http.Header) {
	if v, ok := oa.GetCustomKey(cos.HdrContentType); ok && !IsDefaultContentType(v) {
		hdr.Set(cos.HdrContentType, v)
		return
	}
	hdr.Set(cos.HdrContentType, cos.ContentBinary)
}

// update in-cluster object's remote-owned metadata from (cold) HEAD results
func (oa *ObjAttrs) SyncRemote(rem *ObjAttrs) bool { return oa._syncRemote(rem, true) }

// check if in-cluster object's remote-owned metadata need to be updated (same as above, dry-run)
func (oa *ObjAttrs) NeedSyncRemote(rem *ObjAttrs) bool { return oa._syncRemote(rem, false) }

func (oa *ObjAttrs) _syncRemote(rem *ObjAttrs, apply bool) (changed bool) {
	for _, k := range supportedRemAttrs {
		v, cur := rem.CustomMD[k], oa.CustomMD[k] // (nil map ok)
		if k == cos.HdrContentType {
			if IsDefaultContentType(v) {
				v = ""
			}
			if IsDefaultContentType(cur) {
				cur = ""
			}
		} else if v == "" {
			// TODO:
			// an unlikely edge case: supported remote attr (e.g., VersionObjMD) transitions from set
			// to empty while CheckEq (below) still reports identity via a matching ETag/checksum
			continue
		}
		if cur == v {
			continue
		}
		if !apply {
			return true // changed
		}

		// apply
		if !changed {
			oa.CustomMD = maps.Clone(oa.CustomMD) // CoW
		}
		if v == "" {
			oa.DelCustomKey(k) // (Content-Type only)
		} else {
			oa.SetCustomKey(k, v)
		}
		switch k {
		case VersionObjMD:
			oa.SetVersion(v)
		case cos.HdrLastModified:
			oa.DelCustomKey(LsoLastModified)
		}
		changed = true
	}
	return changed
}

// clone OAH => ObjAttrs (see also lom.CopyAttrs)
func (oa *ObjAttrs) CopyFrom(oah cos.OAH, skipCksum bool) {
	oa.Atime = oah.AtimeUnix()
	oa.Size = oah.Lsize()
	oa.CopyVersion(oah)
	if !skipCksum {
		oa.Cksum = oah.Checksum().Clone()
	}
	for k, v := range oah.GetCustomMD() {
		oa.SetCustomKey(k, v)
	}
}

//
// to and from HTTP header converters (as in: HEAD /object)
//

// serialize "ais-" prefixed object attributes (checksum, atime, version, custom MD) - and only those
// - never sets standard headers (Content-Length, ETag, Content-Type, Last-Modified) - callers do
// - skips zero values (to serialize selectively, pass a copy with the unwanted fields zeroed out)
// - cksum: object checksum, range or archived-file checksum; nil: none
// (compare w/ ObjAttrs.FromHeader, which also parses Content-Length => Size)
func ToHeader(oah cos.OAH, hdr http.Header, cksum *cos.Cksum) {
	debug.Assert(hdr != nil)
	if !cos.NoneC(cksum) {
		hdr.Set(apc.HdrObjCksumType, cksum.Ty())
		hdr.Set(apc.HdrObjCksumVal, cksum.Val())
	}
	if at := oah.AtimeUnix(); at != 0 {
		hdr.Set(apc.HdrObjAtime, unixNano2S(at))
	}
	if v := oah.Version(true); v != "" {
		hdr.Set(apc.HdrObjVersion, v)
	}
	// custom metadata: one "key=value" header line per pair, no escaping
	// (compare w/ list-objects: CustomMD2S)
	// TODO: known (unlikely) limitations:
	// - key cannot contain '=' - FromHeader splits at the first '='
	// - values cannot contain CR/LF - net/http replaces CR/LF in header values
	// - clients that join repeated header lines (e.g., python requests: ", ")
	//   must not split on ',' - values can contain commas
	for k, v := range oah.GetCustomMD() {
		if isReservedCust(k) {
			continue
		}
		hdr.Add(apc.HdrObjCustomMD, k+"="+v)
	}
}

// stored (custom) Last-Modified, if any
// (compare w/ core.LOM.LastModifiedStr that may execute syscall)
func (oa *ObjAttrs) LastModifiedStr() (string, time.Time) {
	v, _ := oa.GetCustomKey(cos.HdrLastModified)
	return v, time.Time{}
}

// stored (custom) ETag, if any - unquoted
// (compare w/ core.LOM.ETag that may derive it from MD5 or mtime)
func (oa *ObjAttrs) ETag(time.Time, bool) string {
	v, _ := oa.GetCustomKey(ETag)
	return v
}

// native API responses: stored (custom) ETag, if any - quoted
// (custom MD stores it unquoted; see SetCustomKey)
func ETagToHeader(oah cos.OAH, hdr http.Header) {
	if v, ok := oah.GetCustomKey(ETag); ok && v != "" {
		hdr.Set(cos.HdrETag, QuoteETag(v))
	}
}

// return checksum separately for subsequent validation
// parse and set custom metadata, if available
func (oa *ObjAttrs) FromHeader(hdr http.Header) (cksum *cos.Cksum, _ error) {
	if ty := hdr.Get(apc.HdrObjCksumType); ty != "" {
		val := hdr.Get(apc.HdrObjCksumVal)
		cksum = cos.NewCksum(ty, val)
	}

	if at := hdr.Get(apc.HdrObjAtime); at != "" {
		atime, err := s2UnixNano(at)
		if err != nil {
			debug.AssertNoErr(err)
			return nil, err
		}
		oa.Atime = atime
	}
	if sz := hdr.Get(cos.HdrContentLength); sz != "" {
		size, err := strconv.ParseInt(sz, 10, 64)
		debug.AssertNoErr(err) // Content-Length is already parsed and validated
		oa.Size = size
	}
	if v := hdr.Get(apc.HdrObjVersion); v != "" {
		oa.Ver = &v
	}

	if err := oa.CustomMDFromHeader(hdr); err != nil {
		return nil, err
	}
	return cksum, nil
}

// parse and validate custom metadata: total size limited, reserved symbols prohibited, reserved keys dropped
// (see CheckCustKV and the wire format in ToHeader)
func (oa *ObjAttrs) CustomMDFromHeader(hdr http.Header) error {
	if custom, ok := hdr[apc.HdrObjCustomMD]; ok {
		kvs := make(cos.StrKVs, len(custom)) // (duplicate keys: last wins)
		for _, kv := range custom {
			k, v, found := strings.Cut(kv, "=")
			if !found {
				return fmt.Errorf("%s: invalid format %q (expecting key=value)", tagCustom, kv)
			}
			if isReservedCust(k) {
				continue // drop (older nodes may still send it)
			}
			kvs[k] = v
		}
		if err := oa.AddCustomMD(kvs); err != nil {
			return err
		}
	}

	return nil
}

// get a single custom key from request header (see wire format above)
func CustomKeyFromHeader(hdr http.Header, key string) (val string, exists bool) {
	for _, kv := range hdr[apc.HdrObjCustomMD] {
		if k, v, found := strings.Cut(kv, "="); found && k == key {
			val, exists = v, true // (duplicate keys: last wins)
		}
	}
	return val, exists
}

// FromHeaders deserializes ObjectPropsV2 from HTTP response headers.
// Used by HeadObjectV2 API to parse selective property responses.
func (op *ObjectPropsV2) FromHeaders(hdr http.Header, props string) error {
	// parse base ObjAttrs
	cksum, err := op.ObjAttrs.FromHeader(hdr)
	if err != nil {
		return err
	}
	op.Cksum = cksum

	// Parse present header (indicates if object is cached locally)
	if v := hdr.Get(HdrObjPresent); v != "" {
		op.Present = cos.IsParseBool(v)
	}

	op.LastModified = hdr.Get(cos.HdrLastModified)
	op.ETag = hdr.Get(cos.HdrETag)

	// Parse optional fields based on requested properties
	for prop := range strings.SplitSeq(props, apc.LsPropsSepa) {
		prop = strings.TrimSpace(prop)
		if prop == "" {
			continue
		}
		switch prop {
		case apc.GetPropsLocation:
			v := hdr.Get(hdrObjLocation)
			op.Location = &v
		case apc.GetPropsCopies:
			op.Mirror = &Mirror{}
			if err := op.Mirror.FromHeader(hdr); err != nil {
				return err
			}
		case apc.GetPropsEC:
			op.EC = &EC{}
			if err := op.EC.FromHeader(hdr); err != nil {
				return err
			}
		case apc.GetPropsChunked:
			op.Chunks = &Chunks{}
			if err := op.Chunks.FromHeader(hdr); err != nil {
				return err
			}
		}
	}
	return nil
}

// custom metadata keys that CheckEq reads (a subset of supportedRemAttrs)
var CheckEqKeys = [...]string{VersionObjMD, ETag, CRC32CObjMD, MD5ObjMD}

// local <=> remote equality in the context of cold-GET and download. This function
// decides whether we need to go ahead and re-read the object from its remote location.
//
// Other than a "binary" size and version checks, rest logic goes as follows: objects are
// considered equal if they have a) the same version and at least one matching checksum, or
// b) the same remote "source" and at least one matching checksum, or c) two matching checksums.
// (See also note below.)
//
// Note that ETag, checksum, or version mismatch leads to immediate return with error
// specifying the exact cause.
//
// Note version comparison may fail even when the objects are identical, content-wise:
// same size, ETag, and checksums may still "co-exist" with different versions.
//
// TODO: count == 1 with matching checksum being xxhash - must be configurable
//
// See also: ObjAttrs.EqLocal, ObjAttrs.EqCksum
func (oa *ObjAttrs) CheckEq(rem cos.OAH) error {
	var (
		ver       string
		md5       string
		etag      string
		cksumVal  string
		count     int // number of matches
		sameEtag  bool
		sameCksum bool
	)
	// 1. size
	if remSize := rem.Lsize(true); oa.Size != 0 && remSize != 0 && oa.Size != remSize {
		return fmt.Errorf("size %d != %d remote", oa.Size, remSize)
	}

	// 2. version (note that ais own version is a simple sequence number)
	if remMeta, ok := rem.GetCustomKey(VersionObjMD); ok && remMeta != "" {
		if locMeta, ok := oa.GetCustomKey(VersionObjMD); ok && locMeta != "" {
			if remMeta != locMeta {
				return fmt.Errorf("version-md %s != %s remote", locMeta, remMeta)
			}
			count++
			ver = locMeta
		}
	}

	// 3. checksum
	if a := rem.Checksum(); !cos.NoneC(a) {
		b := oa.Cksum
		if !cos.NoneC(b) && b.Ty() == a.Ty() {
			ty := a.Ty()
			if !a.Equal(b) {
				return fmt.Errorf("%s checksum %s != %s remote", ty, b, a)
			}
			cksumVal = a.Val()
			switch {
			case Rom.Features().IsSet(feat.TrustCryptoSafeChecksums):
				sameCksum = (ty == cos.ChecksumSHA256 || ty == cos.ChecksumSHA512)
			default:
				// NOTE trust non-cryptographic checksums except crc (unless overridden by feature flag)
				debug.Assert(ty != cos.ChecksumNone)
				sameCksum = ty != cos.ChecksumCRC32C
			}
			count++
		}
	}

	// 4. custom MD: ETag check (ignoring enclosing quotes)
	if remMeta, ok := rem.GetCustomKey(ETag); ok && remMeta != "" {
		if locMeta, ok := oa.GetCustomKey(ETag); ok && locMeta != "" {
			if !_eqIgnoreQuotes(remMeta, locMeta) {
				return fmt.Errorf("ETag %s != %s remote", locMeta, remMeta)
			}
			etag = locMeta
			if !_eqIgnoreQuotes(ver, locMeta) && !_eqIgnoreQuotes(cksumVal, locMeta) { // against double-counting
				count++
				sameEtag = true
			}
		}
	}
	// 4.1. custom MD: CRC
	if remMeta, ok := rem.GetCustomKey(CRC32CObjMD); ok && remMeta != "" {
		if locMeta, ok := oa.GetCustomKey(CRC32CObjMD); ok && locMeta != "" {
			if remMeta != locMeta {
				return fmt.Errorf("CRC32C %s != %s remote", locMeta, remMeta)
			}
			if cksumVal != locMeta {
				count++
			}
		}
	}

	// 4.2. custom MD: MD5 iff count < 2
	// (ETag ambiguity, see: https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.htm)
	if !sameEtag {
		if remMeta, ok := rem.GetCustomKey(MD5ObjMD); ok && remMeta != "" {
			if locMeta, ok := oa.GetCustomKey(MD5ObjMD); ok && locMeta != "" {
				if remMeta != locMeta {
					return fmt.Errorf("MD5 %s != %s remote", locMeta, remMeta)
				}
				md5 = locMeta
				if !_eqIgnoreQuotes(etag, md5) && cksumVal != md5 {
					count++ //  (ditto)
				}
			}
		}
	}

	switch {
	case count >= 2: // e.g., equal because they have the same (version & md5, where version != md5)
		return nil
	case count == 0:
	case sameEtag || sameCksum:
		// making exception for the same (trusted) checksum or ETag
		return nil
	}

	return fmt.Errorf("local (%v) vs remote (%v)", oa.GetCustomMD(), rem.GetCustomMD())
}

// background: https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/ETag
// NOTE: _not_ ignoring 'W/` weak validator
func _eqIgnoreQuotes(a, b string) bool {
	la, lb := len(a), len(b)
	if la < 16 || lb < 16 || a[0] == b[0] {
		return a == b
	}
	if a[0] == '"' && a[la-1] == '"' {
		return b == a[1:la-1]
	}
	if b[0] == '"' && b[lb-1] == '"' {
		return a == b[1:lb-1]
	}
	return a == b
}

//
// time utils (compare w/ ais/utils)
//

func unixNano2S(unixnano int64) string   { return strconv.FormatInt(unixnano, 10) }
func s2UnixNano(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) }

//
// core.LOM packing format: separators
//

const (
	StringSepa  = "\x00"
	StringSepaB = '\x00'

	CustomSepa  = "\x01"
	CustomSepaB = '\x01'

	RecordSepa = "\xe3/\xbd"

	LenStrSepa = 1
	LenRecSepa = len(RecordSepa)
)

// common helpers to validate custom metadata ----------------------------------------------------
const tagCustom = "custom metadata"

const (
	maxSizeCustomKVs = 2 * cos.KiB
)

func _errCustFormat(k, v string) error {
	return fmt.Errorf("%s '%q=%q': key or value contains reserved symbol", tagCustom, k, v)
}

func CheckCustKV(k, v string, size int) error {
	if k == "" {
		return fmt.Errorf("%s: empty key (value=%q)", tagCustom, v)
	}
	if strings.IndexByte(k, CustomSepaB) >= 0 || strings.Contains(k, RecordSepa) {
		return _errCustFormat(k, v)
	}
	if strings.IndexByte(v, CustomSepaB) >= 0 || strings.Contains(v, RecordSepa) {
		return _errCustFormat(k, v)
	}
	if size > maxSizeCustomKVs {
		return newErrCustomSize(size)
	}
	return nil
}

func newErrCustomSize(size int) error {
	return fmt.Errorf("%s: total size %d exceeds max %d bytes", tagCustom, size, maxSizeCustomKVs)
}

func CheckCustReserved(custom cos.StrKVs) error {
	for k := range custom {
		if isReservedCust(k) {
			return _errCustFormatKey(k)
		}
	}
	return nil
}

func CheckCustMD(custom cos.StrKVs) error {
	var size int
	for k, v := range custom {
		size += len(k) + len(v)
		if err := CheckCustKV(k, v, size); err != nil {
			return err
		}
	}
	return nil
}
