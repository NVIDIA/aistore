// Package core provides core metadata and in-cluster API
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package core

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"

	onexxh "github.com/OneOfOne/xxhash"
	"github.com/pierrec/lz4/v4"
)

// persistent manifest for a chunked object: ordered chunks with sizes, paths,
// checksums, and optional S3 MD5s and ETags
//
// on disk: versioned, LZ4-compressed metadata with a trailing checksum
//
// lifecycle:
// - each upload has its own partial manifest, checkpointed at the configured interval
// - completion requires parts 1 through count and publishes one completed manifest per object
// - parts can arrive out of order, and the latest copy of a part number wins
// - old manifests and orphaned chunks are eligible for space cleanup
//
// chunks:
// - up to MaxChunkCount parts, with a configured chunk size capped at 5 GiB
// - whole-object checksum and S3 multipart ETag can be computed from part metadata
// - chunked and monolithic objects support the same reads, including ranges and archives
//
// locking:
// - each manifest has its own mutex
// - acquire the LOM lock before the manifest mutex when both are needed

// TODO:
// - discard streaming checksum when a part fails or is still in progress (e.g., complete without the last part)
// - add internal stats counters
// - remove debug.AssertFunc (try-lock + err-busy)
// - part replacement:
//   - preserve the previous part if checkpointing the replacement fails
//   - prevent resuming with stale part metadata after replacement between checkpoints

const (
	umetaver = 1
)

const (
	iniChunksCap = 32
	// maximum number of chunks per object
	MaxChunkCount = 9999
)

const (
	sizeStore = memsys.MaxPageSlabSize // SGL buffer sizing for store

	// estimated packed size per chunk:
	// - fixed fields: 8 (size) + 2 (num) + 2 (flags) = 12 bytes
	// - path: 2 + 256 (long object/bucket names) = 258 bytes
	// - checksum: 2+6 (type) + 2+128 (SHA-512 hex) = 138 bytes
	// - MD5: 2 + 16 = 18 bytes
	// - ETag: 2 + 100 (complex S3 multipart) = 102 bytes
	// total per chunk: ~512 bytes
	estPackedChunkSize = 512

	// load buffer for MaxChunkCount chunks
	sizeLoad = MaxChunkCount * estPackedChunkSize
)

// in memory only
const (
	ufestActive int32 = iota
	ufestCompleted
	ufestAborted
)

// on disk
const (
	flCompleted uint16 = 1 << 0 // Ufest.flags
)

const (
	utag = "chunk-manifest"
	itag = "invalid " + utag

	tagCompleted = "completed"
	tagPartial   = "partial"
)

type (
	Uchunk struct {
		cksum *cos.Cksum // nil means none; otherwise non-empty
		path  string     // (may become v2 _remote location_)
		ETag  string     // S3/legacy
		MD5   []byte     // ditto
		size  int64      // this chunk size
		num   uint16     // chunk/part number
		flags uint16     // bit flags (compression; future use)
	}
	Ufest struct {
		created         time.Time      // creation time
		lom             *LOM           // parent lom (runtime)
		streamCksum     *cos.CksumHash // bucket-configured checksum (nil = abandoned or not configured)
		id              string         // upload ID/manifest ID
		chunks          []Uchunk       // all chunks
		size            int64          // total
		mu              sync.Mutex     // to protect state
		state           atomic.Int32   // active, completed, or aborted
		streamInUse     atomic.Bool    // true if a part is currently writing to streamCksum
		count           uint16         // = len(chunks)
		flags           uint16         // persistent (flCompleted)
		expectedPartNum uint16         // next expected part number (starts at 1)
	}
)

var (
	errNoChunks = errors.New("no chunks")
)

////////////
// Uchunk //
////////////

// readonly
func (c *Uchunk) Size() int64  { return c.size }
func (c *Uchunk) Num() uint16  { return c.num }
func (c *Uchunk) Path() string { return c.path }

// validate and set
func (c *Uchunk) SetCksum(cksum *cos.Cksum) {
	if !cos.NoneC(cksum) {
		debug.Func(func() { debug.AssertNoErr(cksum.Validate()) })
	}
	c.cksum = cksum
}

func (c *Uchunk) SetETag(etag string) { c.ETag = etag }

///////////
// Ufest //
///////////

func NewUfest(id string, lom *LOM, mustExist bool) (*Ufest, error) {
	if id != "" {
		if err := cos.ValidateManifestID(id); err != nil {
			return nil, err
		}
	}
	now := time.Now()
	if id == "" && !mustExist {
		id = cos.GenTAID(now)
	}
	u := &Ufest{
		id:              id,
		created:         now,
		chunks:          make([]Uchunk, 0, iniChunksCap),
		lom:             lom,
		expectedPartNum: 1, // first expected part number
	}
	return u, nil
}

func (u *Ufest) Active() bool    { return u.state.Load() == ufestActive }
func (u *Ufest) Completed() bool { return u.state.Load() == ufestCompleted }
func (u *Ufest) Aborted() bool   { return u.state.Load() == ufestAborted }

func (u *Ufest) Lom() *LOM          { return u.lom }
func (u *Ufest) Size() int64        { return u.size }
func (u *Ufest) Count() int         { return int(u.count) }
func (u *Ufest) Created() time.Time { return u.created }
func (u *Ufest) ID() string         { return u.id }

func (u *Ufest) Lock()   { u.mu.Lock() }
func (u *Ufest) Unlock() { u.mu.Unlock() }

// streaming checksum for in-order parts

// initialize the streaming checksum before adding the first part
func (u *Ufest) InitStreamingChecksum(cksumType string) {
	if cksumType != "" && cksumType != cos.ChecksumNone {
		u.streamCksum = cos.NewCksumHash(cksumType)
	}
}

// reserve the streaming checksum writer for the next part
// - if inOrder is true, call StreamWriteDone after writing
func (u *Ufest) CheckInOrder(partNum int) (bool, hash.Hash) {
	u.Lock()
	defer u.Unlock()

	if u.streamCksum == nil {
		return false, nil
	}

	// an out-of-order part invalidates the streaming checksum
	if uint16(partNum) != u.expectedPartNum {
		u.streamCksum = nil
		return false, nil
	}

	if !u.streamInUse.CAS(false, true) {
		// overlapping writes invalidate the streaming checksum
		u.streamCksum = nil
		return false, nil
	}

	u.expectedPartNum++
	return true, u.streamCksum.H
}

// fall back to combining the CRC32C checksums of accepted parts
func (u *Ufest) DiscardStreamChecksum() {
	u.Lock()
	u.streamCksum = nil
	u.Unlock()
}

// release the streaming checksum writer after the part write
func (u *Ufest) StreamWriteDone() {
	u.streamInUse.Store(false)
}

// return the streaming checksum, or nil if unavailable
func (u *Ufest) FinalizeStreamChecksum() *cos.Cksum {
	if u.streamCksum == nil {
		return nil
	}
	u.streamCksum.Finalize()
	return &u.streamCksum.Cksum
}

func _nolom(lom *LOM) error {
	if lom == nil || lom.mi == nil {
		return errors.New(utag + ": lom is nil or uninitialized")
	}
	return nil
}

// construct a new chunk and its pathname
// - arg `num` is chunk.num (starts from 1)
// - chunk #1 stays on the object's mountpath - see chunk1Path()
// - other chunks get HRW distributed
func (u *Ufest) NewChunk(num int, lom *LOM) (*Uchunk, error) {
	if err := _nolom(u.lom); err != nil {
		return nil, err
	}
	if err := _nolom(lom); err != nil {
		return nil, err
	}
	// TODO: strict and simple check (ie., not supporting mountpath changes during upload)
	if lom.FQN != u.lom.FQN {
		return nil, fmt.Errorf("%s: object mismatch: %s vs (%s, %s)", u._utag(u.lom.Cname()), u.lom.mi, lom.Cname(), lom.mi)
	}
	if num <= 0 {
		return nil, fmt.Errorf("%s: invalid chunk number (%d)", u._utag(lom.Cname()), num)
	}
	if num > MaxChunkCount {
		return nil, fmt.Errorf("%s: chunk number (%d) exceeds the maximum allowed (%d)", u._utag(lom.Cname()), num, MaxChunkCount)
	}

	// note first chunk's location
	if num == 1 {
		return &Uchunk{
			path: u.chunk1Path(lom, false /*completed*/),
			num:  1,
		}, nil
	}

	// all the rest chunks
	return u.newChunk2N(num, lom)
}

// effectively, "%04d"
// >=10000 uses raw num (update when needed)
func formatCnum(num int) string {
	if uint(num) >= 10000 {
		return strconv.Itoa(num)
	}
	var b [4]byte
	b[3] = byte('0' + num%10)
	num /= 10
	b[2] = byte('0' + num%10)
	num /= 10
	b[1] = byte('0' + num%10)
	num /= 10
	b[0] = byte('0' + num%10)
	return string(b[:])
}

// check whether completed chunks are properly located
// - caller checks the object's HRW mountpath using avail first
// - lom.IsHRW() can be stale after a volume change (e.g., BeginDD)
func (u *Ufest) IsHRW(avail fs.MPI) (bool, error) {
	debug.AssertFunc(func() bool { return u.Completed() }, "don't call with partial")
	for i := range u.chunks {
		c := &u.chunks[i]
		switch c.num {
		case 1:
			if c.path != u.lom.FQN {
				return false, nil
			}
		default:
			hrwkey := u.id + formatCnum(int(c.num))
			mi, _ /*digest*/, err := avail.Hrw(cos.UnsafeB(hrwkey))
			if err != nil {
				return false, err
			}
			if !mi.HasPath(c.path) {
				return false, nil
			}
		}
	}
	return true, nil
}

// (note fs.Hrw => fs.GetAvail())
func (u *Ufest) newChunk2N(num int, lom *LOM) (*Uchunk, error) {
	snum := formatCnum(num)
	hrwkey := u.id + snum
	mi, _ /*digest*/, err := fs.Hrw(cos.UnsafeB(hrwkey))
	if err != nil {
		return nil, err
	}

	ct := newChunkCT(lom, mi)
	return &Uchunk{
		path: ct.GenFQN("", u.id, snum),
		num:  uint16(num),
	}, nil
}

// add or replace a chunk and checkpoint the partial manifest as configured
func (u *Ufest) Add(c *Uchunk, size, num int64) error {
	if err := u._initChunk(c, size, num); err != nil {
		return err
	}
	u.mu.Lock()
	err := u._addStore(c)
	u.mu.Unlock()
	return err
}

// multipart upload: same as Add, except that the same part can be uploaded more than once, including concurrently
// - `wfqn` is empty: first attempt, written in place (see CreatePartExcl)
// - otherwise: another attempt with its own work file; rename and add under the same lock
func (u *Ufest) AddPart(c *Uchunk, fh *os.File, wfqn string, size, num int64) error {
	if err := u._initChunk(c, size, num); err != nil {
		return err
	}
	u.mu.Lock()
	defer u.mu.Unlock()

	if err := u._errCompleted(u.lom); err != nil {
		return err
	}
	if wfqn != "" {
		if err := cos.Rename(wfqn, c.path); err != nil {
			return err
		}
	} else if replaced, err := u._replaced(c, fh); err != nil || replaced {
		return err
	}
	return u._addStore(c)
}

// cleanup failed first attempt - unless its file is already replaced
func (u *Ufest) RemovePart(c *Uchunk, fh *os.File) error {
	u.mu.Lock()
	defer u.mu.Unlock()

	if replaced, err := u._replaced(c, fh); err != nil || replaced {
		return err
	}
	return cos.RemoveFile(c.path)
}

// generate unique work file name on the chunk's mountpath
func (u *Ufest) GenWorkFQN(c *Uchunk) (string, error) {
	mi, _, err := fs.FQN2Mpath(c.path)
	if err != nil {
		return "", err
	}
	return newChunkCT(u.lom, mi).GenFQN(fs.WorkCT, fs.WorkfilePart), nil
}

// a resumed manifest may still list a missing part. If we recreated it in place,
// only a different file at the same path means another writer won.
func (u *Ufest) _replaced(c *Uchunk, fh *os.File) (bool, error) {
	l := len(u.chunks)
	if l == 0 || u.chunks[l-1].num < c.num {
		return false, nil
	}
	idx := sort.Search(l, func(i int) bool { return u.chunks[i].num >= c.num })
	prev := &u.chunks[idx]
	if prev.num != c.num || prev.path != c.path {
		return false, nil
	}
	// each attempt has its own CRC32C instance
	// (checkpoint failure after _add() => different checksum)
	if c.cksum != nil && prev.cksum == c.cksum {
		return true, nil
	}
	fi, err := fh.Stat()
	if err != nil {
		return false, err
	}
	cur, err := os.Stat(c.path)
	if err != nil {
		return false, err
	}
	return !os.SameFile(fi, cur), nil
}

func (u *Ufest) _initChunk(c *Uchunk, size, num int64) error {
	// validate
	if err := _nolom(u.lom); err != nil {
		return err
	}
	if c == nil || c.num == 0 || c.path == "" {
		return fmt.Errorf("%s: nil chunk", u._utag(u.lom.Cname()))
	}
	if num != int64(c.num) {
		return fmt.Errorf("%s: invalid chunk number %d (expecting %d)", u._utag(u.lom.Cname()), num, c.num)
	}

	c.size = size
	c.num = uint16(num)
	return nil
}

// under lock
func (u *Ufest) _addStore(c *Uchunk) error {
	if err := u._add(c); err != nil {
		return err
	}
	lom := u.lom
	if n := lom.Bprops().Chunks.CheckpointEvery; n > 0 {
		if int(u.count)%n == 0 {
			return u.StorePartial(lom, true)
		}
	}
	return nil
}

func (u *Ufest) _add(c *Uchunk) error {
	l := len(u.chunks)
	// append
	if l == 0 || u.chunks[l-1].num < c.num {
		u.chunks = append(u.chunks, *c)
		u.size += c.size
		u.count = uint16(len(u.chunks))
		return nil
	}

	idx := sort.Search(l, func(i int) bool { return u.chunks[i].num >= c.num })

	// replace ("last wins")
	dup := &u.chunks[idx]
	if idx < l && dup.num == c.num {
		// same path (chunk paths are deterministic): the file already holds the replacement
		if dup.path != c.path {
			if err := cos.RemoveFile(dup.path); err != nil {
				return fmt.Errorf("%s: failed to replace chunk [%d, %s]: %v", utag, c.num, dup.path, err)
			}
		}
		u.size += c.size - dup.size
		*dup = *c
		return nil
	}

	// insert
	u.chunks = append(u.chunks, Uchunk{})
	copy(u.chunks[idx+1:], u.chunks[idx:])
	u.chunks[idx] = *c
	u.size += c.size
	u.count = uint16(len(u.chunks))

	return nil
}

// return i-th chunk in the ascending order of chunk numbers (compare with GetChunk below)
// - hold the manifest mutex (ditto)
func (u *Ufest) ChunkAt(i int) *Uchunk { return &u.chunks[i] }

// find a chunk by part number
// - hold the manifest mutex when accessing a shared, mutable manifest
func (u *Ufest) GetChunk(num int) (*Uchunk, error) {
	debug.Assert(num > 0, num)
	l := len(u.chunks)
	if l == 0 {
		return nil, errNoChunks
	}
	if num <= l {
		c := &u.chunks[num-1]
		if c.num == uint16(num) {
			return c, nil
		}
	}
	for i := range l {
		c := &u.chunks[i]
		if c.num == uint16(num) {
			return c, nil
		}
	}
	return nil, cos.NewErrNotFound(u.lom, "chunk "+strconv.Itoa(num))
}

func (u *Ufest) removeChunks(lom *LOM, exceptFirst bool) {
	var (
		ecnt int
		skip uint16
	)
	if exceptFirst {
		c := u.firstChunk()
		skip = c.num
	}
	for i := range u.chunks {
		c := &u.chunks[i]
		if exceptFirst && c.num == skip {
			continue
		}
		if err := cos.RemoveFile(c.path); err != nil {
			ecnt++
			if cmn.Rom.V(4, cos.ModCore) || ecnt == 1 {
				nlog.WarningDepth(1, u._utag(lom.Cname())+":",
					"failed to remove chunk [", c.num, c.path, err, ecnt, "]")
			}
		}
	}
	clear(u.chunks)
}

// remove staged chunks and the partial manifest
// - can also undo publication during completion rollback
func (u *Ufest) Abort(lom *LOM) {
	u.mu.Lock()
	defer u.mu.Unlock()

	u.flags &^= flCompleted
	u.state.Store(ufestAborted)

	u.removeChunks(lom, false /*except first*/)
	if u.id == "" {
		return
	}
	debug.Func(func() {
		err := cos.ValidateManifestID(u.id)
		debug.AssertNoErr(err)
	})
	partial := u._fqns(lom, false)
	if err := cos.RemoveFile(partial); err != nil {
		if cmn.Rom.V(4, cos.ModCore) {
			nlog.Warningln("abort", u._utag(lom.Cname()), "- failed to remove partial manifest [", err, "]")
		}
	}
}

// scenarios: a) remove-obj; b) update/overwrite (when exceptFirst = true)
func (u *Ufest) removeCompleted(exceptFirst bool) error {
	lom := u.lom
	debug.Func(func() { debug.Assert(lom.IsLocked() > apc.LockNone, "expecting locked", lom.Cname()) })
	u.mu.Lock()
	defer u.mu.Unlock()

	if err := u.load(true); err != nil {
		if cos.IsNotExist(err) {
			return nil
		}
		return err
	}
	u.removeChunks(lom, exceptFirst)
	fqn := u._fqns(lom, true)
	return cos.RemoveFile(fqn)
}

// must be called under lom (r)lock
func (u *Ufest) LoadCompleted(lom *LOM) error {
	debug.Func(func() { debug.Assert(lom.IsLocked() > apc.LockNone, "expecting locked", lom.Cname()) })
	debug.Assert(u.lom == lom || u.lom == nil)
	u.lom = lom

	if u.id != "" {
		if err := cos.ValidateManifestID(u.id); err != nil {
			return fmt.Errorf("%s %v: [%s]", tagCompleted, err, lom.Cname())
		}
	}

	if err := u.load(true); err != nil {
		return err
	}

	// size must match
	size := lom.Lsize()
	if size != u.size {
		if size == 0 && u.size != 0 {
			return fmt.Errorf("%s %s: %s is not loaded (size unknown)", u._itag(lom.Cname()), tagCompleted, lom.Cname())
		}
		return fmt.Errorf("%s load size mismatch: %s manifest-recorded size %d vs object size %d",
			u._itag(lom.Cname()), tagCompleted, u.size, size)
	}

	if u.flags&flCompleted == 0 { // (unlikely)
		debug.Assert(false)
		return fmt.Errorf("%s %s: not marked 'completed'", tagCompleted, u._utag(lom.Cname()))
	}
	u.state.Store(ufestCompleted)
	return nil
}

func (u *Ufest) LoadPartial(lom *LOM) error {
	debug.Func(func() { debug.Assert(lom.IsLocked() > apc.LockNone, "expecting locked", lom.Cname()) })

	if err := cos.ValidateManifestID(u.id); err != nil {
		return fmt.Errorf("%s %s manifest: %v", tagPartial, u._utag(lom.Cname()), err)
	}
	debug.Assert(u.lom == lom)
	u.lom = lom

	err := u.load(false /*completed*/)
	debug.Assert(u.flags&flCompleted == 0)
	return err
}

// load and validate the on-disk manifest
func (u *Ufest) load(completed bool) error {
	csgl := g.pmm.NewSGL(sizeLoad)
	defer csgl.Free()

	tag := cos.Ternary(completed, tagCompleted, tagPartial)
	if err := u.fread(csgl, completed); err != nil {
		return u._errLoad(tag, u.lom.Cname(), err)
	}
	if err := u._load(csgl); err != nil {
		return u._errLoad(tag, u.lom.Cname(), err)
	}
	if err := u.Check(completed); err != nil {
		return u._errLoad(tag, u.lom.Cname(), cmn.NewErrLmetaCorrupted(err))
	}
	return nil
}

func (u *Ufest) _load(csgl *memsys.SGL) error {
	totalSize := csgl.Size()
	if totalSize < int64(cos.SizeXXHash64) {
		return fmt.Errorf("manifest too short: %d bytes", totalSize)
	}

	checksumOffset := totalSize - int64(cos.SizeXXHash64)
	givenID := u.id

	// exclude the trailing checksum from the compressed stream
	compressedReader := io.LimitReader(csgl, checksumOffset)

	// checksum the compressed bytes during decompression
	h := onexxh.NewS64(cos.MLCG32)
	err := u._decompress(io.TeeReader(compressedReader, h))
	if err != nil {
		return cmn.NewErrLmetaCorrupted(err)
	}

	return u._validate(csgl, h, givenID)
}

func (u *Ufest) _decompress(compressedReader io.Reader) error {
	// hold decompressed data
	sgl := g.pmm.NewSGL(estPackedChunkSize * iniChunksCap)
	defer sgl.Free()

	zr := lz4.NewReader(compressedReader)
	if _, err := io.Copy(sgl, zr); err != nil {
		return fmt.Errorf("failed to decompress: %w", err)
	}

	debug.AssertFunc(func() bool { return sgl.Size() > 0 }, "decompressed manifest is empty")

	if err := u.unpack(sgl); err != nil {
		return fmt.Errorf("failed to unpack: %w", err)
	}

	return nil
}

func (u *Ufest) _validate(csgl io.Reader, h *onexxh.XXHash64, givenID string) error {
	// the last eight bytes hold the checksum of the compressed data
	var checksumBuf [cos.SizeXXHash64]byte
	if _, err := io.ReadFull(csgl, checksumBuf[:]); err != nil {
		return fmt.Errorf("failed to read expected checksum: %w", err)
	}
	expectedChecksum := binary.BigEndian.Uint64(checksumBuf[:])

	actualChecksum := h.Sum64()
	debug.Assert(expectedChecksum != 0, "expected checksum is zero")
	debug.Assert(actualChecksum != 0, "actual checksum is zero")

	if expectedChecksum != actualChecksum {
		return cos.NewErrMetaCksum(expectedChecksum, actualChecksum, utag)
	}

	if givenID != "" && givenID != u.id {
		return fmt.Errorf("loaded %s has different ID: given %q vs stored %q", u._utag(u.lom.Cname()), givenID, u.id)
	}
	debug.Func(func() { debug.AssertNoErr(cos.ValidateManifestID(u.id)) })

	return nil
}

const _atid = ", id="

func (u *Ufest) _errLoad(tag, cname string, err error) error {
	return fmt.Errorf("failed to load %s %s: %w", tag, u._utag(cname), err)
}

func (u *Ufest) _utag(cname string) string {
	return utag + "[" + cname + _atid + u.id + "]"
}

func (u *Ufest) _itag(cname string) string {
	return itag + "[" + cname + _atid + u.id + "]"
}

func (u *Ufest) _rtag() string {
	var cname string
	if u.lom != nil {
		cname = u.lom.Cname()
	}
	return "chunked content[" + cname + _atid + u.id + "]"
}

func (u *Ufest) storeCompleted(lom *LOM, overrideCompleted bool) error {
	u.mu.Lock()
	defer u.mu.Unlock()

	// validate
	if !overrideCompleted || u.Aborted() {
		if err := u._errCompleted(lom); err != nil {
			return err
		}
	}
	if u.count == 0 || int(u.count) != len(u.chunks) {
		err := fmt.Errorf("%s: num %d vs %d", u._itag(lom.Cname()), u.count, len(u.chunks))
		debug.AssertNoErr(err)
		return err
	}

	lsize := lom.Lsize(true)
	if u.size != 0 && u.size != lsize {
		return fmt.Errorf("%s store size: %d vs %d", u._itag(lom.Cname()), u.size, lsize)
	}

	var total int64
	for i := range u.count {
		total += u.chunks[i].size
	}
	if total != lsize {
		return fmt.Errorf("%s: total size mismatch (%d vs %d)", u._itag(lom.Cname()), total, lsize)
	}

	if err := u.Check(true /*completed*/); err != nil {
		return fmt.Errorf("%s: failed to store, err: %v", u._itag(lom.Cname()), err)
	}

	// fixup chunk #1 (already in place when relocating - see Relocate)
	c := u.firstChunk()
	orig := c.path
	debug.Func(func() { debug.Assert(c.path != lom.FQN || overrideCompleted, lom.Cname()) })
	if c.path != lom.FQN {
		if err := lom.RenameFinalize(c.path); err != nil {
			return err
		}
	}
	c.path = u.chunk1Path(lom, true /*completed*/)

	// store
	u.flags |= flCompleted

	sgl := g.pmm.NewSGL(u._packSize())

	debug.Assert(c.path == lom.FQN)
	err := u._store(lom, sgl, true)
	sgl.Free()

	if err == nil {
		u.state.Store(ufestCompleted)
		partial := u._fqns(lom, false)
		err = cos.RemoveFile(partial)
		debug.AssertNoErr(err)
		return nil
	}

	// undo (keep a relocated manifest completed)
	if !u.Completed() {
		u.flags &^= flCompleted
		u.state.Store(ufestAborted)
	}
	if nerr := cos.Rename(lom.FQN, orig); nerr != nil {
		nlog.Errorf("failed to store %s: w/ nested error [%v, %v]", u._itag(lom.Cname()), err, nerr)
		T.FSHC(err, lom.Mountpath(), lom.FQN)
	} else {
		c.path = orig
	}
	return err
}

func (u *Ufest) _errCompleted(lom *LOM) error {
	switch u.state.Load() {
	case ufestCompleted:
		return errors.New(u._itag(lom.Cname()) + ": already completed")
	case ufestAborted:
		return errors.New(u._itag(lom.Cname()) + ": aborted")
	}
	return nil
}

func (u *Ufest) StorePartial(lom *LOM, locked bool) error {
	if !locked {
		u.mu.Lock()
		defer u.mu.Unlock()
	}
	if err := u._errCompleted(lom); err != nil {
		return err
	}
	if err := cos.ValidateManifestID(u.id); err != nil {
		return fmt.Errorf("partial %s: %v", u._utag(lom.Cname()), err)
	}
	if err := u.Check(false /*completed*/); err != nil {
		return fmt.Errorf("%s: failed to store partial, err: %v", u._itag(lom.Cname()), err)
	}

	u.flags &^= flCompleted // always incomplete here
	sgl := g.pmm.NewSGL(u._packSize())
	err := u._store(lom, sgl, false)
	sgl.Free()
	return err
}

// estimating:
// - fixed portion: ~20 bytes
// - path: usually < 120 bytes
// - checksum value (wo/ type): ~16-32 bytes depending on algorithm
// - S3 fields: 0 to 50 bytes
func (u *Ufest) _packSize() int64 {
	estimated := int64(len(u.chunks)) * estPackedChunkSize
	return max(sizeStore, estimated+32)
}

func (u *Ufest) _store(lom *LOM, sgl *memsys.SGL, completed bool) error {
	if err := cos.ValidateManifestID(u.id); err != nil {
		return fmt.Errorf("cannot store %s: %v", u._utag(lom.Cname()), err)
	}

	// checksum while compressing
	h := onexxh.NewS64(cos.MLCG32)
	mw := io.MultiWriter(sgl, h)
	zw := lz4.NewWriter(mw)
	u.pack(zw)
	zw.Close()

	debug.AssertFunc(func() bool { return sgl.Size() > 0 }, "compressed manifest is empty")

	// append the checksum of the compressed data
	checksum := h.Sum64()
	debug.Assert(checksum != 0, "manifest checksum is zero")

	var checksumBuf [cos.SizeXXHash64]byte
	binary.BigEndian.PutUint64(checksumBuf[:], checksum)
	sgl.Write(checksumBuf[:])

	return u.fwrite(lom, sgl, completed)
}

//
// chunk validations
//

func (u *Ufest) Check(completed bool) error {
	if len(u.chunks) == 0 {
		return errNoChunks
	}

	// (same as target's MPU complete() --> _checkParts())
	if completed {
		if len(u.chunks) != int(u.count) {
			return fmt.Errorf("chunk counting error: count=%d vs len=%d", u.count, len(u.chunks))
		}
		for i := range u.count {
			c := &u.chunks[i]
			if c.num != i+1 {
				return fmt.Errorf("chunk at (%d) has invalid number %d (count=%d)", i, c.num, u.count)
			}
		}
		return nil
	}

	for i := 1; i < len(u.chunks); i++ {
		a, b := &u.chunks[i-1], &u.chunks[i]
		if a.num == 0 || a.num > MaxChunkCount {
			return fmt.Errorf("chunk at (%d) has invalid number %d", i, a.num)
		}
		if a.num >= b.num {
			return fmt.Errorf("chunks are not ascending in numbers: (%d: %d) vs (%d: %d)",
				i-1, a.num, i, b.num)
		}
	}
	return nil
}

// note: used only in tests and asserts
func (u *Ufest) ValidateChunkLocations(completed bool) error {
	l := len(u.chunks)
	if l == 0 {
		return errNoChunks
	}
	if completed && !u.Completed() {
		return errors.New("expecting completed manifest")
	}
	for i := range l {
		num := i + 1
		c, err := u.GetChunk(num)
		if err != nil {
			return err
		}
		var exp string
		if c == u.firstChunk() {
			exp = u.chunk1Path(u.lom, completed)
		} else {
			b, err := u.newChunk2N(num, u.lom)
			if err != nil {
				return err
			}
			exp = b.path
		}
		if c.path != exp {
			return fmt.Errorf("chunk at (%d) has invalid location: expecting %q, got %q", i, exp, c.path)
		}
	}
	return nil
}

//
// helpers for: first chunk and chunk #1
//

// return the lowest currently present (note: u.Add() keeps sorted order)
func (u *Ufest) firstChunk() *Uchunk {
	debug.Assert(len(u.chunks) > 0)
	return &u.chunks[0]
}

// return the path chunk #1 must have
func (u *Ufest) chunk1Path(lom *LOM, completed bool) string {
	if completed {
		return lom.FQN
	}
	return lom.GenFQN(fs.ChunkCT, u.id, formatCnum(1))
}

//
// fread | fwrite
// (completed | partial)
//

func (u *Ufest) _fqns(lom *LOM, completed bool) string {
	if completed {
		return lom.GenFQN(fs.ChunkMetaCT)
	}
	debug.Func(func() {
		err := cos.ValidateManifestID(u.id)
		debug.AssertNoErr(err)
	})
	return lom.GenFQN(fs.ChunkMetaCT, u.id)
}

func (u *Ufest) fread(sgl *memsys.SGL, completed bool) error {
	debug.Func(func() { debug.Assert(u.lom.IsLocked() > apc.LockNone, "expecting locked", u.lom.Cname()) })

	fqn := u._fqns(u.lom, completed)
	fh, err := os.Open(fqn)
	if err != nil {
		return err
	}
	defer cos.Close(fh)

	var n int64
	n, err = io.Copy(sgl, fh)
	if err != nil {
		return err
	}
	debug.AssertFunc(func() bool { return n == sgl.Len() })
	return nil
}

// write the manifest under its mutex
// - writing a completed manifest also requires the LOM write lock
func (u *Ufest) fwrite(lom *LOM, sgl *memsys.SGL, completed bool) error {
	debug.AssertFunc(func() bool { return (u.flags&flCompleted != 0) == completed })
	debug.Func(func() { debug.Assert(!completed || lom.IsLocked() == apc.LockWrite, "expecting w-locked", lom.Cname()) })

	fqn := u._fqns(lom, completed)
	wfh, err := cos.CreateFile(fqn)
	if err != nil {
		return err
	}
	defer cos.Close(wfh)

	var l, written int64
	l = sgl.Len()
	written, err = io.Copy(wfh, sgl)
	if err != nil {
		return err
	}
	if written != l {
		return fmt.Errorf("%s: invalid write size %d != %d", u._itag(lom.Cname()), written, l) // (unlikely)
	}
	return nil
}

//
// whole-object checksum and ETag
//

func (u *Ufest) ETagS3() (string, error) {
	debug.Assert(u.count > 0 && int(u.count) == len(u.chunks), "invalid chunks num ", u.count, " vs ", len(u.chunks))

	h := md5.New()
	for i := range u.count {
		c := &u.chunks[i]
		switch {
		case len(c.MD5) == md5.Size:
			h.Write(c.MD5)
			if c.ETag != "" {
				if bin, err := cmn.ETagToMD5(c.ETag); err == nil {
					debug.Func(func() {
						debug.Assert(bytes.Equal(bin, c.MD5),
							"ETag/md5 mismatch: ", c.ETag, " vs ", cmn.MD5ToQuotedETag(c.MD5))
					})
				}
			}
		case c.ETag != "":
			bin, err := cmn.ETagToMD5(c.ETag)
			if err == nil && len(bin) == cos.LenMD5Hash {
				h.Write(bin)
				continue
			}
			fallthrough
		default:
			err := fmt.Errorf("%s: invalid ETag for chunk %d: %q", u._rtag(), i+1, c.ETag)
			debug.AssertNoErr(err)
			return "", err
		}
	}
	// return the quoted S3 multipart ETag
	sum := h.Sum(nil)
	s := hex.EncodeToString(sum)
	return cmn.QuoteETag(s + cmn.AwsMultipartDelim + strconv.Itoa(int(u.count))), nil
}

// compute the whole-object checksum
func (u *Ufest) WholeChecksum() (*cos.Cksum, error) {
	if cksum := u.FinalizeStreamChecksum(); cksum != nil {
		return cksum, nil
	}

	if cksum, err := u.CombineCRC32C(); err == nil {
		return cksum, nil
	}

	// reread the payload if part metadata cannot supply a complete checksum
	cksumH := cos.NewCksumHash(cos.ChecksumCRC32C)
	if err := u.computeWholeChecksum(cksumH); err != nil {
		return nil, err
	}
	return &cksumH.Cksum, nil
}

// combine chunk checksums in object order, without rereading data
// - caller must have stopped all chunk writers
func (u *Ufest) CombineCRC32C() (*cos.Cksum, error) {
	debug.Func(func() { debug.AssertNoErr(u.Check(true /*completed*/)) })
	if u.count == 0 {
		return nil, errNoChunks
	}
	var combined uint32
	for i := range u.count {
		c := &u.chunks[i]
		if c.cksum == nil || c.cksum.Type() != cos.ChecksumCRC32C {
			return nil, fmt.Errorf("chunk %d missing CRC32C checksum", c.num)
		}
		crc, _ := strconv.ParseUint(c.cksum.Value(), 16, 32)
		combined = cos.CRC32CCombine(combined, uint32(crc), c.size)
	}
	return cos.NewCksum(cos.ChecksumCRC32C, fmt.Sprintf("%08x", combined)), nil
}

// reread all chunk payloads to compute a checksum of the given type
// see also: s3/mpt for ListParts
// TODO: optimize-out; callers to revise locking
func (u *Ufest) computeWholeChecksum(cksumH *cos.CksumHash) error {
	debug.Func(func() { debug.AssertNoErr(u.Check(true /*completed*/)) })
	const tag = "[whole-checksum]"

	var (
		written   int64
		c         = u.firstChunk()
		buf, slab = g.pmm.AllocSize(c.size)
	)
	defer slab.Free(buf)

	for i := range u.count {
		c := &u.chunks[i]

		fh, err := os.Open(c.path)
		if err != nil {
			fs.CleanPathErr(err)
			return fmt.Errorf("%s %s chunk %d: open: %w", tag, u._rtag(), c.num, err)
		}

		nn, e := io.CopyBuffer(cksumH.H, fh, buf)
		cos.Close(fh)
		if e != nil {
			fs.CleanPathErr(e)
			return fmt.Errorf("%s %s chunk %d: read: %w", tag, u._rtag(), c.num, e)
		}
		if nn != c.size {
			return fmt.Errorf("%s %s chunk %d: invalid size: written %d, have %d", tag, u._rtag(), c.num, nn, c.size)
		}

		written += nn
	}

	debug.Assert(written == u.size, "invalid chunks total size ", written, " vs ", u.size)
	cksumH.Finalize()
	return nil
}

//
// pack -- unpack -- read/write --------------------------------
//

func (u *Ufest) pack(w io.Writer) {
	var (
		b64 [cos.SizeofI64]byte
		b16 [cos.SizeofI16]byte
	)

	// meta-version
	w.Write([]byte{umetaver})

	// manifest ID
	_packStr(w, u.id)

	// creation time
	binary.BigEndian.PutUint64(b64[:], uint64(u.created.UnixNano()))
	w.Write(b64[:])

	// number of chunks
	binary.BigEndian.PutUint16(b16[:], u.count)
	w.Write(b16[:])
	// flags
	binary.BigEndian.PutUint16(b16[:], u.flags)
	w.Write(b16[:])

	// chunks
	debug.Assert(int(u.count) == len(u.chunks))
	for _, c := range u.chunks {
		// chunk size
		binary.BigEndian.PutUint64(b64[:], uint64(c.size))
		w.Write(b64[:])

		// path
		_packStr(w, c.path)

		// checksum
		_packCksum(w, c.cksum)

		// chunk number and flags
		binary.BigEndian.PutUint16(b16[:], c.num)
		w.Write(b16[:])
		binary.BigEndian.PutUint16(b16[:], c.flags)
		w.Write(b16[:])

		// S3 legacy
		_packBytes(w, c.MD5)
		_packStr(w, c.ETag)
	}
}

func _packStr(w io.Writer, s string) {
	_packBytes(w, cos.UnsafeB(s))
}

func _packBytes(w io.Writer, b []byte) {
	var b16 [cos.SizeofI16]byte
	binary.BigEndian.PutUint16(b16[:], uint16(len(b)))
	w.Write(b16[:])
	w.Write(b)
}

func _packCksum(w io.Writer, cksum *cos.Cksum) {
	if cos.NoneC(cksum) {
		_packStr(w, "")
		return
	}
	_packStr(w, cksum.Ty())
	_packStr(w, cksum.Val())
}

func (u *Ufest) unpack(r io.Reader) (err error) {
	var (
		buf8 [cos.SizeofI64]byte // buffer for 64-bit reads
		buf2 [cos.SizeofI16]byte // buffer for 16-bit reads
	)

	// meta-version
	if _, err = io.ReadFull(r, buf2[:1]); err != nil {
		return fmt.Errorf("failed to read meta-version: %w", err)
	}
	if buf2[0] != umetaver {
		return fmt.Errorf("unsupported %s meta-version %d (expecting %d)", utag, buf2[0], umetaver)
	}

	// upload ID
	if u.id, err = _unpackStr(r, buf2[:]); err != nil {
		return err
	}

	// start time
	if _, err = io.ReadFull(r, buf8[:]); err != nil {
		return fmt.Errorf("failed to read creation time: %w", err)
	}
	timeNano := int64(binary.BigEndian.Uint64(buf8[:]))
	u.created = time.Unix(0, timeNano)

	// number of chunks
	if _, err = io.ReadFull(r, buf2[:]); err != nil {
		return fmt.Errorf("failed to read chunk count: %w", err)
	}
	u.count = binary.BigEndian.Uint16(buf2[:])

	// flags
	if _, err = io.ReadFull(r, buf2[:]); err != nil {
		return fmt.Errorf("failed to read flags: %w", err)
	}
	u.flags = binary.BigEndian.Uint16(buf2[:])

	// chunks
	u.chunks = make([]Uchunk, u.count)
	u.size = 0
	for i := range u.count {
		c := &u.chunks[i]

		// chunk size
		if _, err = io.ReadFull(r, buf8[:]); err != nil {
			return fmt.Errorf("failed to read chunk %d size: %w", i, err)
		}
		c.size = int64(binary.BigEndian.Uint64(buf8[:]))
		u.size += c.size

		// chunk path
		if c.path, err = _unpackStr(r, buf2[:]); err != nil {
			return fmt.Errorf("failed to read chunk %d path: %w", i, err)
		}

		// chunk checksum
		if c.cksum, err = _unpackCksum(r, buf2[:]); err != nil {
			return fmt.Errorf("failed to read chunk %d checksum: %w", i, err)
		}

		// chunk number
		if _, err = io.ReadFull(r, buf2[:]); err != nil {
			return fmt.Errorf("failed to read chunk %d number: %w", i, err)
		}
		c.num = binary.BigEndian.Uint16(buf2[:])

		// chunk flags
		if _, err = io.ReadFull(r, buf2[:]); err != nil {
			return fmt.Errorf("failed to read chunk %d flags: %w", i, err)
		}
		c.flags = binary.BigEndian.Uint16(buf2[:])

		// S3 legacy - MD5
		if c.MD5, err = _unpackBytes(r, buf2[:]); err != nil {
			return fmt.Errorf("failed to read chunk %d MD5: %w", i, err)
		}
		if l := len(c.MD5); l != 0 && l != cos.LenMD5Hash {
			return fmt.Errorf("invalid MD5 size %d", l)
		}

		// S3 legacy - ETag
		if c.ETag, err = _unpackStr(r, buf2[:]); err != nil {
			return fmt.Errorf("failed to read chunk %d ETag: %w", i, err)
		}
	}
	return nil
}

func _unpackStr(r io.Reader, buf2 []byte) (s string, err error) {
	var b []byte
	b, err = _unpackBytes(r, buf2)
	if err == nil {
		s = string(b)
	}
	return
}

func _unpackBytes(r io.Reader, buf2 []byte) ([]byte, error) {
	// read the two-byte length
	if _, err := io.ReadFull(r, buf2); err != nil {
		return nil, fmt.Errorf("failed to read length: %w", err)
	}

	l := int(binary.BigEndian.Uint16(buf2))
	if l == 0 {
		return nil, nil
	}

	data := make([]byte, l)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, fmt.Errorf("failed to read %d bytes: %w", l, err)
	}
	return data, nil
}

func _unpackCksum(r io.Reader, buf2 []byte) (cksum *cos.Cksum, err error) {
	var (
		ty, val string
	)
	ty, err = _unpackStr(r, buf2)
	if err != nil || ty == "" {
		return nil, err
	}
	val, err = _unpackStr(r, buf2)
	if err == nil {
		cksum = cos.NewCksum(ty, val)
	}
	return
}

///////////
// lom.CompleteUfest (and its local context `ucmpl`) ----------------------------------------------------------
///////////

type ucmpl struct {
	u            *Ufest
	lom          *LOM
	prevLom      *LOM
	prevUfest    *Ufest
	firstFQN     string
	completedFQN string
	wfqnFirst    string
	wfqnMeta     string
	partialFQN   string
	remote       bool
	prevLoaded   bool
	publishing   bool
}

// publish the completed manifest under the LOM write lock
// - set locked if the caller already holds the write lock
// - on failure, discard the manifest and in-memory object metadata
// - an already-completed manifest remains intact
func (lom *LOM) CompleteUfest(u *Ufest, locked bool) (err error) {
	if !locked {
		lom.Lock(true)
		defer lom.Unlock(true)
	}
	debug.Func(func() { debug.Assert(lom.IsLocked() == apc.LockWrite, lom.Cname()) })

	if err = u._errCompleted(lom); err != nil { // (manifest intact - see above)
		return err
	}

	// load the previous metadata below, without copying the incoming custom MD
	prevLom := AllocLOM("")
	defer FreeLOM(prevLom)
	*prevLom = *lom
	prevLom.SetCustomMD(nil)
	ctx := ucmpl{
		u:       u,
		lom:     lom,
		prevLom: prevLom,
		remote:  lom.Bck().IsRemote(),
	}

	errLoad := prevLom.Load(false /*cache it*/, true /*locked*/)
	switch {
	case errLoad == nil:
		ctx.prevLoaded = true
	case cmn.IsErrObjNought(errLoad), cmn.IsErrLmetaCorrupted(errLoad):
		// not loaded => prev LOM untrusted: no _stash() -
		// prev chunks, copies, and shard index (if any) are left to space-cleanup
	default:
		// terminal
		T.FSHC(errLoad, prevLom.Mountpath(), prevLom.FQN)
		u.Abort(lom)
		return errLoad
	}

	ctx.firstFQN = prevLom.FQN
	ctx.completedFQN = prevLom.GenFQN(fs.ChunkMetaCT)

	if ctx.prevLoaded && prevLom.IsChunked() {
		prevUfest, e := NewUfest("", prevLom, true /*must-exist*/)
		if e == nil {
			e = prevUfest.load(true /*completed*/)
		}
		if e == nil {
			ctx.prevUfest = prevUfest
		} else if !cos.IsNotExist(e) {
			nlog.Errorln("failed to load previous", tagCompleted, prevLom.Cname(), "err:", e)
		}
	}
	if u.id != "" {
		ctx.partialFQN = u._fqns(lom, false /*completed*/) // before RenameFinalize (fntl)
	}

	// execute
	if err = ctx.do(); err == nil {
		ctx.commit()
	} else {
		ctx.rollback()
	}

	// both ways (storeCompleted's own removal misses fntl)
	if ctx.partialFQN != "" {
		if e := cos.RemoveFile(ctx.partialFQN); e != nil {
			nlog.Warningln("failed to remove partial manifest:", ctx.partialFQN, e)
		}
	}
	return err
}

// apply publication changes and return the first error for rollback
func (ctx *ucmpl) do() (err error) {
	debug.AssertFunc(func() bool {
		var total int64
		for i := range ctx.u.count {
			total += ctx.u.chunks[i].size
		}
		return total == ctx.u.size
	})

	lom := ctx.lom

	// TODO -- FIXME: this bit is out of place - must move to callers
	if lom.Bck().IsAIS() && lom.VersionConf().Enabled {
		if remSrc, ok := lom.GetCustomKey(cmn.SourceObjMD); !ok || remSrc == "" {
			lom.CopyVersion(ctx.prevLom)
			if e := lom.IncVersion(); e != nil {
				nlog.Errorln(e)
			}
		}
	}

	if !ctx.remote {
		if ctx.prevLoaded {
			if ctx.wfqnFirst, err = _stash(ctx.firstFQN, ctx.prevLom.GenFQN(fs.WorkCT, ctx.u.id)); err != nil {
				return err
			}
		}
		if ctx.prevUfest != nil {
			if ctx.wfqnMeta, err = _stash(ctx.completedFQN, ctx.prevLom.GenFQN(fs.WorkCT, ctx.u.id+"-meta")); err != nil {
				return err
			}
		}
	}

	ctx.publishing = true
	lom.SetSize(ctx.u.size)
	if err = ctx.u.storeCompleted(lom, false /*override*/); err != nil {
		return err
	}

	lom.SetAtimeUnix(ctx.u.created.UnixNano())
	lom.setlmfl(lmflChunk)
	debug.AssertFunc(func() bool { return lom.md.lid.haslmfl(lmflChunk) })

	// chunked objects have no copies (combination not supported)
	// old copies, if any, are removed in commit (dropPrev)
	lom.md.copies = nil

	return lom.PersistMain(true /*isChunked*/)
}

func (ctx *ucmpl) commit() {
	if ctx.wfqnFirst != "" {
		os.Remove(ctx.wfqnFirst)
	}
	if ctx.wfqnMeta != "" {
		os.Remove(ctx.wfqnMeta)
	}
	ctx.dropPrev()
}

func (ctx *ucmpl) rollback() {
	ctx.u.Abort(ctx.lom)

	// remote buckets: evict both old and failed local data rather than trying to restore any of it
	if ctx.remote {
		ctx.dropPrev()
		ctx.lom.UncacheDel()
		for _, fqn := range []string{ctx.lom.FQN, ctx.prevLom.FQN, ctx.lom.GenFQN(fs.ChunkMetaCT), ctx.completedFQN} {
			if err := cos.RemoveFile(fqn); err != nil {
				nlog.Warningln("failed to discard local object:", fqn, err)
			}
		}
		if ctx.prevLoaded && ctx.prevLom.HasShardIdx() {
			if err := ctx.prevLom.rmSidx(); err != nil {
				nlog.Warningln("failed to discard shard index:", ctx.prevLom.Cname(), err)
			}
		}
		return
	}

	// ais buckets: restore
	if ctx.wfqnFirst != "" {
		_renameWarn(ctx.wfqnFirst, ctx.firstFQN)
	}
	if ctx.wfqnMeta != "" {
		_renameWarn(ctx.wfqnMeta, ctx.completedFQN)
	} else if ctx.publishing {
		if e := cos.RemoveFile(ctx.completedFQN); e != nil {
			nlog.Warningln("rollback", ctx.u._utag(ctx.lom.Cname()), "- failed to remove completed manifest [", e, "]")
		}
	}
}

// remove previous chunks (except first), copies, and shard index (if any exist)
func (ctx *ucmpl) dropPrev() {
	if ctx.prevUfest != nil {
		ctx.prevUfest.removeChunks(ctx.prevLom, true /*except first*/)
	}
	if ctx.prevLoaded && ctx.prevLom.HasCopies() {
		if err := ctx.prevLom.DelAllCopies(); err != nil {
			nlog.Errorln("failed to delete old copies:", ctx.prevLom.Cname(), err)
		}
	}
	if ctx.prevLom.HasShardIdx() {
		if err := ctx.prevLom.rmSidx(); err != nil {
			nlog.Warningln("failed to remove old shard index:", ctx.prevLom.Cname(), err)
		}
	}
}

// rename-aside; no-op when src doesn't exist (see also _renameWarn)
func _stash(src, dst string) (string, error) {
	if err := cos.Rename(src, dst); err != nil {
		if cos.IsNotExist(err) {
			if _, e := os.Lstat(src); cos.IsNotExist(e) {
				return "", nil
			}
		}
		return "", err
	}
	return dst, nil
}

func _renameWarn(src, dst string) (err error) {
	if err = os.Rename(src, dst); err != nil {
		nlog.WarningDepth(1, "nested err:", err)
	}
	return
}

/////////////////
// UfestReader  ---------------------------------------------------------------------------------------------
/////////////////

// read a chunked object through the LomReader interface
// - create, read, and close in one goroutine

type (
	UfestReader struct {
		// parent
		u *Ufest
		// chunk
		cfh  *os.File
		coff int64
		cidx int
		// global
		goff int64
	}
)

var (
	_ cos.LomReader = (*UfestReader)(nil)
)

func (lom *LOM) NewUfestReader() (cos.LomReader, error) {
	debug.Func(func() { debug.Assert(lom.IsLocked() > apc.LockNone, "expecting locked: ", lom.Cname()) })

	u, e := NewUfest("", lom, true)
	debug.AssertNoErr(e)
	if err := u.LoadCompleted(lom); err != nil {
		return nil, err
	}
	return u.NewReader()
}

func (u *Ufest) NewReader() (*UfestReader, error) {
	if !u.Completed() {
		return nil, fmt.Errorf("%s: is incomplete - cannot be read", u._rtag())
	}
	return &UfestReader{u: u}, nil
}

func (r *UfestReader) Read(p []byte) (n int, err error) {
	u := r.u
	for len(p) > 0 {
		// done
		if r.cidx >= int(u.count) {
			debug.Assert(r.goff == u.size, "offset ", r.goff, " vs full size ", u.size)
			return n, io.EOF
		}
		c := &u.chunks[r.cidx]

		// open on demand
		if r.cfh == nil {
			debug.Assert(r.coff == 0)
			r.cfh, err = os.Open(c.path)
			if err != nil {
				return n, fmt.Errorf("%s: failed to open chunk (%d/%d)", r.u._rtag(), r.cidx+1, u.count)
			}
		}

		// read
		var (
			m   int
			rem = min(c.size-r.coff, int64(len(p)))
		)
		if rem > 0 {
			m, err = r.cfh.Read(p[:rem])
			n += m
		}
		p = p[m:]
		r.coff += int64(m)
		r.goff += int64(m)
		debug.Assert(r.goff <= u.size)
		debug.Assert(r.coff <= c.size)

		switch err {
		case io.EOF:
			if r.coff < c.size {
				return n, cmn.NewErrChunkTruncated(fmt.Sprintf("%s: chunk (%d/%d) appears to be truncated (%d/%d): %v",
					r.u._rtag(), r.cidx+1, u.count, r.coff, c.size, io.ErrUnexpectedEOF))
			}
			err = nil
		case nil:
			if rem > int64(m) {
				// unlikely (but legal) short read; keep filling from the current chunk
				continue
			}
		default:
			return n, err
		}

		// next chunk
		if r.coff >= c.size {
			cos.Close(r.cfh)
			r.cfh = nil
			r.coff = 0
			r.cidx++

			if len(p) == 0 {
				return n, nil
			}
		}
	}

	return n, nil
}

func (r *UfestReader) Close() error {
	if r.cfh != nil {
		cos.Close(r.cfh)
		r.cfh = nil
	}
	return nil
}

// map an object offset to a chunk index and offset within that chunk
// - off == u.size maps to EOF position: idx == len(chunks), coff == 0
func (u *Ufest) _locate(off int64) (idx int, coff int64, err error) {
	if off < 0 {
		return 0, 0, errors.New(utag + ": _locate called with negative offset")
	}
	if off > u.size {
		return 0, 0, io.EOF
	}
	coff = off
	for idx < len(u.chunks) && coff >= u.chunks[idx].size {
		coff -= u.chunks[idx].size
		idx++
	}
	return idx, coff, nil
}

func (r *UfestReader) seekTo(off int64) error {
	debug.Assert(r.cfh == nil && r.cidx == 0 && r.goff == 0, "expecting a fresh reader")

	idx, coff, err := r.u._locate(off)
	if err != nil {
		return err
	}
	r.goff = off
	r.cidx, r.coff = idx, coff
	if r.coff == 0 {
		return nil
	}

	fh, errN := os.Open(r.u.chunks[r.cidx].path)
	if errN != nil {
		return errN
	}
	if _, err := fh.Seek(r.coff, io.SeekStart); err != nil {
		cos.Close(fh)
		return err
	}
	r.cfh = fh
	return nil
}

// read from off without moving the reader's position
// - return io.EOF on a short read
func (r *UfestReader) ReadAt(p []byte, off int64) (n int, err error) {
	// locate
	var (
		u    = r.u
		idx  int
		coff int64
	)
	idx, coff, err = r.u._locate(off)
	if err != nil {
		return 0, err
	}

	total := len(p)
	if total == 0 {
		return 0, nil
	}

	// read
	for n < total && idx < len(u.chunks) {
		c := &u.chunks[idx]
		debug.Assert(c.size-coff > 0, c.size, " vs ", coff)
		toRead := min(int64(total-n), c.size-coff)
		fh, err := os.Open(c.path)
		if err != nil {
			return n, fmt.Errorf("%s: failed to open chunk (%d/%d)", r.u._rtag(), idx+1, u.count)
		}

		var m int
		m, err = fh.ReadAt(p[n:n+int(toRead)], coff)
		cos.Close(fh)

		n += m
		if err != nil {
			if err == io.EOF {
				return n, cmn.NewErrChunkTruncated(fmt.Sprintf("%s: chunk (%d/%d) appears to be truncated (%d/%d): %v",
					r.u._rtag(), idx+1, u.count, coff+int64(m), c.size, io.ErrUnexpectedEOF))
			}
			return n, fmt.Errorf("%s: failed to read chunk (%d/%d) at offset %d: %v",
				r.u._rtag(), idx+1, u.count, coff, err)
		}

		// next chunk
		idx++
		coff = 0
	}

	if n < total {
		err = io.EOF
	}
	return n, err
}

//
// relocation
//

type (
	// work
	moveRec struct {
		chunk   *Uchunk
		src     string
		dst     string
		dstWork string
	}
	moveRecs []moveRec
	// result
	moveRes struct {
		err        error
		oldPaths   []string
		cnt        int
		firstMoved bool
	}
)

func (recs moveRecs) cleanup() {
	for i := range recs {
		_ = cos.RemoveFile(recs[i].dstWork)
	}
}

// move a chunked object to its canonical locations without keeping extra copies
// - hold the LOM write lock and use the manifest from one goroutine
// see also: lom.CopyTo()
func (u *Ufest) Relocate(hrwMi *fs.Mountpath, buf []byte) (*LOM, error) {
	lom := u.lom

	debug.Func(func() {
		debug.Assertf(lom.IsLocked() == apc.LockWrite, "%s must be w-locked (have %d)", lom.Cname(), lom.IsLocked())
	})
	debug.AssertFunc(func() bool { return lom.IsChunked() })

	if err := u.Check(true /*completed*/); err != nil {
		return nil, err
	}

	oldManifestFQN := lom.GenFQN(fs.ChunkMetaCT)
	hlom := &LOM{}
	ofqn := hrwMi.MakePathFQN(lom.Bucket(), fs.ObjCT, lom.ObjName)
	if err := hlom.InitFQN(ofqn, lom.Bucket()); err != nil {
		return nil, err
	}

	res := u.reloc(hlom, buf)
	if res.err != nil {
		return nil, res.err
	}

	// nothing to do
	if !res.firstMoved && res.cnt == 0 {
		return lom, nil
	}

	// only chunks 2..N moved: re-persist manifest with updated paths
	if !res.firstMoved {
		if err := u.storeCompleted(lom, true /*override*/); err != nil {
			return nil, err
		}
		u.relocCleanup(res.oldPaths)
		return lom, nil
	}

	// chunk #1 moved to the new main location
	hlom.CopyAttrs(lom, false /*skip checksum*/)
	hlom.SetShardIdx(lom.HasShardIdx())

	// persist completed manifest at new location
	u.lom = hlom // ostensibly, to pass assert(validate-locations)
	if err := u.storeCompleted(hlom, true /*override*/); err != nil {
		return nil, err
	}

	// persist parent LOM
	hlom.SetSize(u.size)
	hlom.setlmfl(lmflChunk)
	if err := hlom.PersistMain(true /*chunked*/); err != nil {
		return nil, err
	}

	// cleanup (old chunks + old manifest)
	u.relocCleanup(res.oldPaths)
	if err := cos.RemoveFile(oldManifestFQN); err != nil {
		nlog.Warningf("%s: failed to remove old manifest %q: %v", lom.Cname(), oldManifestFQN, err)
	}

	return hlom, nil
}

func (u *Ufest) reloc(dstlom *LOM, buf []byte) moveRes {
	recs := make(moveRecs, 0, u.count)

	// 1) build recs
	for i := range u.chunks {
		chunk := &u.chunks[i]

		// resolve current chunk path => mountpath
		var parsed fs.ParsedFQN
		if err := parsed.Init(chunk.path); err != nil {
			return moveRes{err: err}
		}

		// compute destination path
		var dst string
		switch chunk.num {
		case 1:
			debug.Assert(i == 0, "expecting first chunk at index 0")
			if chunk.path != u.lom.FQN {
				return moveRes{err: fmt.Errorf("%s: chunk #1 at %q, expected %q", u.lom.Cname(), chunk.path, u.lom.FQN)}
			}
			if chunk.path == dstlom.FQN {
				continue
			}
			dst = dstlom.FQN
		default:
			c, err := u.newChunk2N(int(chunk.num), dstlom)
			if err != nil {
				return moveRes{err: err}
			}
			if c.path == chunk.path {
				continue // nothing to do
			}
			dst = c.path
		}

		dstWork := dst + ".reloc." + cos.GenTie()
		recs = append(recs, moveRec{src: chunk.path, dst: dst, dstWork: dstWork, chunk: chunk})
	}

	if len(recs) == 0 {
		return moveRes{} // nothing to do
	}

	// 2) copy all to dstWork; rollback on failure
	for i := range recs {
		rec := &recs[i]
		if _, _, err := cos.CopyFile(rec.src, rec.dstWork, buf, cos.ChecksumNone); err != nil {
			recs[:i].cleanup()
			return moveRes{err: err}
		}
	}

	// 3) finalize
	for i := range recs {
		rec := &recs[i]
		_ = cos.RemoveFile(rec.dst)
		if err := os.Rename(rec.dstWork, rec.dst); err != nil {
			// rollback: remove already-published dst files + remaining work files
			for k := range i {
				if e := cos.RemoveFile(recs[k].dst); e != nil {
					nlog.Warningln("rollback:", u.lom.Cname(), e)
				}
			}
			recs[i:].cleanup()
			return moveRes{err: err}
		}
	}

	// 4) update in-memory chunk paths; collect old paths
	var (
		res    = moveRes{oldPaths: make([]string, 0, len(recs))}
		except = make(cos.StrSet, len(recs))
	)
	for i := range recs {
		except.Set(recs[i].dst) // (not to delete)
	}
	for i := range recs {
		rec := &recs[i]
		debug.Assert(rec.src != rec.dst)
		if !except.Contains(rec.src) {
			res.oldPaths = append(res.oldPaths, rec.src)
		}

		rec.chunk.path = rec.dst
		if rec.chunk.num == 1 {
			res.firstMoved = true
		}
	}
	res.cnt = len(recs)
	return res
}

func (*Ufest) relocCleanup(oldPaths []string) {
	for _, p := range oldPaths {
		if err := cos.RemoveFile(p); err != nil {
			nlog.Warningf("reloc cleanup: failed to remove %q: %v", p, err)
		}
	}
}
