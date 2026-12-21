// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"

	onexxh "github.com/OneOfOne/xxhash"
)

const MDVersionLast = 1 // current version of metadata

// Metadata - EC information stored in metafiles for every encoded object
type (
	Metadata struct {
		Size        int64            `json:"obj_size"`      // obj size (after EC'ing sum size of slices differs from the original)
		Generation  int64            `json:"generation"`    // Timestamp when the object was EC'ed
		ObjCksum    string           `json:"obj_cksum"`     // checksum of the original object
		ObjVersion  string           `json:"obj_version"`   // object version
		CksumType   string           `json:"cksum_type"`    // slice checksum type
		CksumValue  string           `json:"slice_cksum"`   // slice checksum of the slice if EC is used
		FullReplica string           `json:"replica_node"`  // daemon ID where full(main) replica is
		Daemons     cos.MapStrUint16 `json:"nodes"`         // Locations of all slices: DaemonID <-> SliceID
		Data        int              `json:"data_slices"`   // the number of data slices
		Parity      int              `json:"parity_slices"` // the number of parity slices
		SliceID     int              `json:"slice_id"`      // 0 for full replica, 1 to N for slices
		MDVersion   uint32           `json:"md_version"`    // Metadata format version
		IsCopy      bool             `json:"is_copy"`       // object is replicated(true) or encoded(false)
	}
)

// target-wide high-water mark; retained only for this process lifetime
type generationClock struct {
	mu   sync.Mutex
	last int64
}

// interface guard
var (
	_ cos.Unpacker = (*Metadata)(nil)
	_ cos.Packer   = (*Metadata)(nil)
)

func NewMetadata() *Metadata {
	return &Metadata{MDVersion: MDVersionLast}
}

// read and decode the EC metafile at `fqn` (compare w/ CT.LoadMetafile)
func LoadMetafile(fqn string) (*Metadata, error) {
	b, err := os.ReadFile(fqn)
	if err != nil {
		return nil, err
	}
	md := &Metadata{}
	unpacker := cos.NewUnpacker(b)
	if err := unpacker.ReadAny(md); err != nil {
		return nil, fmt.Errorf("%w %q: %v", errDamagedMetafile, fqn, err)
	}

	return md, nil
}

func MetaFromReader(reader io.Reader, size int64) (*Metadata, error) {
	b, err := cmn.ReadAllN(reader, size)
	if err != nil {
		return nil, err
	}
	md := &Metadata{}
	unpacker := cos.NewUnpacker(b)
	err = unpacker.ReadAny(md)
	return md, err
}

// RemoteTargets returns list of Snodes that contain a slice or replica.
// This target(`t`) is removed from the list.
func (md *Metadata) RemoteTargets() []*meta.Snode {
	if len(md.Daemons) == 0 {
		return nil
	}
	nodes := make([]*meta.Snode, 0, len(md.Daemons))
	smap := core.T.Sowner().Get()
	for tid := range md.Daemons {
		if tid == core.T.SID() {
			continue
		}
		tsi := smap.GetTarget(tid)
		if tsi != nil {
			nodes = append(nodes, tsi)
		}
	}
	return nodes
}

// TODO: use 'buf, slab = smm.Alloc()'
func (md *Metadata) NewPack() []byte {
	var (
		buf []byte
		l   = md.PackedSize()
	)
	packer := cos.NewPacker(buf, l)
	packer.WriteAny(md)
	return packer.Bytes()
}

func (md *Metadata) Clone() *Metadata {
	clone := &Metadata{}
	cos.CopyStruct(clone, md)
	return clone
}

// ObjectMetadata returns metadata for an object or its slice if any exists
func ObjectMetadata(bck *meta.Bck, objName string) (*Metadata, error) {
	ct, err := core.NewCTFromBO(bck, objName, fs.ECMetaCT)
	if err != nil {
		return nil, err
	}
	return CT{ct}.LoadMetafile()
}

func (md *Metadata) Unpack(unpacker *cos.ByteUnpack) (err error) {
	var cksum uint64
	if md.MDVersion, err = unpacker.ReadUint32(); err != nil {
		return
	}
	switch md.MDVersion {
	case MDVersionLast:
		err = md.unpackLastVersion(unpacker)
	default:
		err = fmt.Errorf("unsupported metadata format version %d. Only %d supported",
			md.MDVersion, MDVersionLast)
	}
	if err != nil {
		return
	}

	if cksum, err = unpacker.ReadUint64(); err != nil {
		return
	}
	b := unpacker.Bytes()
	calcCksum := onexxh.Checksum64S(b[:len(b)-cos.SizeofI64], cos.MLCG32)
	if cksum != calcCksum {
		return cos.NewErrMetaCksum(cksum, calcCksum, "EC metadata")
	}
	return md.validate()
}

func (md *Metadata) validate() error {
	switch {
	case md.Generation <= 0:
		return fmt.Errorf("invalid EC metadata generation %d", md.Generation)
	case md.Size < 0 || md.Size > int64(cmn.MaxMonolithicSize):
		return fmt.Errorf("invalid EC metadata size %d", md.Size)
	case md.Data < cmn.MinSliceCount || md.Data > cmn.MaxSliceCount:
		return fmt.Errorf("invalid EC metadata data slice count %d", md.Data)
	case md.Parity < cmn.MinSliceCount || md.Parity > cmn.MaxSliceCount:
		return fmt.Errorf("invalid EC metadata parity slice count %d", md.Parity)
	case md.SliceID > md.Data+md.Parity:
		return fmt.Errorf("invalid EC metadata slice ID %d", md.SliceID)
	}
	for daemonID, sliceID := range md.Daemons {
		if int(sliceID) > md.Data+md.Parity {
			return fmt.Errorf("invalid EC metadata slice ID %d for daemon %q", sliceID, daemonID)
		}
	}
	return nil
}

func (md *Metadata) unpackLastVersion(unpacker *cos.ByteUnpack) (err error) {
	var i16 uint16
	if md.Generation, err = unpacker.ReadInt64(); err != nil {
		return err
	}
	if md.Size, err = unpacker.ReadInt64(); err != nil {
		return err
	}
	if i16, err = unpacker.ReadUint16(); err != nil {
		return err
	}
	md.Data = int(i16)
	if i16, err = unpacker.ReadUint16(); err != nil {
		return err
	}
	md.Parity = int(i16)
	if i16, err = unpacker.ReadUint16(); err != nil {
		return err
	}
	md.SliceID = int(i16)
	if md.IsCopy, err = unpacker.ReadBool(); err != nil {
		return err
	}
	if md.FullReplica, err = unpacker.ReadString(); err != nil {
		return err
	}
	if md.ObjCksum, err = unpacker.ReadString(); err != nil {
		return err
	}
	if md.ObjVersion, err = unpacker.ReadString(); err != nil {
		return err
	}
	if md.CksumType, err = unpacker.ReadString(); err != nil {
		return err
	}
	if md.CksumValue, err = unpacker.ReadString(); err != nil {
		return err
	}
	md.Daemons, err = unpacker.ReadMapStrUint16()
	return err
}

func (md *Metadata) Pack(packer *cos.BytePack) {
	packer.WriteUint32(md.MDVersion)
	packer.WriteInt64(md.Generation)
	packer.WriteInt64(md.Size)
	packer.WriteUint16(uint16(md.Data))
	packer.WriteUint16(uint16(md.Parity))
	packer.WriteUint16(uint16(md.SliceID))
	packer.WriteBool(md.IsCopy)
	packer.WriteString(md.FullReplica)
	packer.WriteString(md.ObjCksum)
	packer.WriteString(md.ObjVersion)
	packer.WriteString(md.CksumType)
	packer.WriteString(md.CksumValue)
	packer.WriteMapStrUint16(md.Daemons)
	h := onexxh.Checksum64S(packer.Bytes(), cos.MLCG32)
	packer.WriteUint64(h)
}

func (md *Metadata) PackedSize() int {
	daemonListSz := cos.SizeofLen
	for k := range md.Daemons {
		daemonListSz += cos.PackedStrLen(k) + cos.SizeofI16
	}
	return cos.SizeofI32 + cos.SizeofI64*2 + cos.SizeofI16*3 + 1 /*isCopy*/ +
		cos.PackedStrLen(md.ObjCksum) + cos.PackedStrLen(md.ObjVersion) +
		cos.PackedStrLen(md.CksumType) + cos.PackedStrLen(md.CksumValue) +
		cos.PackedStrLen(md.FullReplica) + daemonListSz + cos.SizeofI64 /*md cksum*/
}

// compare the metadata snapshot with the bytes protected by the object rlock
func (md *Metadata) matchesLOM(lom *core.LOM) bool {
	if lom.Lsize() != md.Size || (md.ObjVersion != "" && lom.Version() != md.ObjVersion) {
		return false
	}
	return md.ObjCksum == "" || lom.EqCksum(cos.NewCksum(md.CksumType, md.ObjCksum))
}

/////////////////////
// generationClock //
/////////////////////

// diagnostics only: nanoseconds since 2025-01-01 UTC
func displayGen(gen int64) int64 {
	const epoch = 1_735_689_600_000_000_000
	return gen - epoch
}

func (c *generationClock) next(prevGen, now int64) int64 {
	c.mu.Lock()
	c.last = max(now, prevGen+1, c.last+1)
	gen := c.last
	c.mu.Unlock()
	return gen
}

// decode failure (vs I/O error)
func IsErrDamagedMetafile(err error) bool { return errors.Is(err, errDamagedMetafile) }

// under the source rlock, propagate I/O errors to avoid reusing a generation
func nextGeneration(ctMeta *core.CT) (int64, error) {
	var prevGen int64
	old, err := CT{ctMeta}.LoadMetafile()
	switch {
	case err == nil:
		prevGen = old.Generation
	case cos.IsNotExist(err), errors.Is(err, errDamagedMetafile):
	default:
		return 0, err
	}
	return g.gen.next(prevGen, time.Now().UnixNano()), nil
}
