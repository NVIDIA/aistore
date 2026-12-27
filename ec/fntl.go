// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec

import (
	"os"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/transport"
)

// [backward compatibility] on-disk EC slices with shortened names
// TODO: remove this source and all "legacy" usages in ec/ with the EC v2 migration
// (bucket re-encode + space cleanup); see also apc.QparamECLegacyBase

// restore-request header key: the old encoder's wire name (see restoreCtx.addLegacyKey)
const legacyKey = "ec_legacy_base"

// a legacy read holds the lock for the name used by the old writer
type legacyCT struct {
	ct   *core.CT
	md   *Metadata
	base string
}

// legacy logical headers used hash(name) on HRW(name). an old encoder sent
// hash(sender FQN) verbatim and the receiver placed by that short name.
func findLegacyCT(bck *meta.Bck, name, senderBase string, generation int64, owner string) (*legacyCT, error) {
	if !fs.IsFntl(name) || !fs.IsShortFntl(senderBase) || generation <= 0 || owner == "" {
		return nil, os.ErrNotExist
	}
	for _, wire := range [...]string{name, senderBase} {
		ct, err := core.NewCTFromBO(bck, wire, fs.ECMetaCT)
		if err != nil {
			return nil, err
		}
		base := senderBase
		if wire == name {
			base = fs.ShortenFntl(name)
		}
		fqn := ct.Mountpath().MakePathFQN(bck.Bucket(), fs.ECMetaCT, base)
		ct.Lock(false)
		md, err := LoadMetafile(fqn)
		if err == nil && md.Generation == generation && md.FullReplica == owner {
			if id, ok := md.Daemons[core.T.SID()]; ok && int(id) == md.SliceID {
				return &legacyCT{ct: ct, md: md, base: base}, nil
			}
		}
		ct.Unlock(false)
		if err != nil && !cos.IsNotExist(err) {
			return nil, err
		}
	}
	return nil, os.ErrNotExist
}

// LegacyMetadata looks up a peer only for the generation confirmed under the logical name.
func LegacyMetadata(bck *meta.Bck, name, senderBase string, generation int64, owner string) (*Metadata, error) {
	old, err := findLegacyCT(bck, name, senderBase, generation, owner)
	if err != nil {
		return nil, err
	}
	old.ct.Unlock(false)
	return old.md, nil
}

// compare a peer's metafile with the main's generation and placement
func (md *Metadata) matchesPeer(peer *Metadata, sid string) bool {
	id, ok := md.Daemons[sid]
	return ok && int(id) == peer.SliceID && peer.Generation == md.Generation &&
		peer.FullReplica == md.FullReplica && peer.Size == md.Size && peer.IsCopy == md.IsCopy &&
		peer.Data == md.Data && peer.Parity == md.Parity && peer.ObjVersion == md.ObjVersion &&
		peer.ObjCksum == md.ObjCksum && peer.CksumType == md.CksumType
}

// take over the rlock from findLegacyCT until the response closes
func (old *legacyCT) open(attrs *cmn.ObjAttrs, expected *Metadata, isSlice bool) (cos.ReadOpenCloser, error) {
	ct, md := old.ct, old.md
	if !expected.matchesPeer(md, core.T.SID()) || isSlice != (md.SliceID != 0) {
		ct.Unlock(false)
		return nil, ErrorCTChanged
	}
	if isSlice {
		fqn := ct.Mountpath().MakePathFQN(ct.Bucket(), fs.ECSliceCT, old.base)
		return newSliceResponse(md, attrs, ct, fqn)
	}

	lom := core.AllocLOM(ct.ObjectName())
	err := lom.InitBck(ct.Bck())
	if err == nil && lom.Mountpath() != ct.Mountpath() {
		err = ErrorCTChanged
	}
	if err != nil {
		ct.Unlock(false)
		core.FreeLOM(lom)
		return nil, err
	}
	reader, err := lom.NewHandle(false)
	if err == nil && !md.matchesLOM(lom) {
		cos.Close(reader)
		err = ErrorCTChanged
	}
	if err != nil {
		ct.Unlock(false)
		core.FreeLOM(lom)
		return nil, err
	}
	attrs.CopyFrom(lom.ObjAttrs(), false)
	if md.Size == 0 {
		cos.Close(reader)
		ct.Unlock(false)
		core.FreeLOM(lom)
		return nil, nil
	}
	return newSendROC(reader, func() {
		ct.Unlock(false)
		core.FreeLOM(lom)
	}), nil
}

func (r *xactECBase) sendLegacyResponse(hdr *transport.ObjHdr, bck *meta.Bck, key string, expected *Metadata, isSlice bool) error {
	var (
		attrs  cmn.ObjAttrs
		reader cos.ReadOpenCloser
	)
	resp := newIntraReq(respPut, nil, bck)
	resp.exists = false
	if hdr.SID == expected.FullReplica {
		old, err := findLegacyCT(bck, hdr.ObjName, key, expected.Generation, hdr.SID)
		if err == nil {
			reader, err = old.open(&attrs, expected, isSlice)
			resp.meta, resp.exists = old.md, err == nil
		}
	}
	return r.sendResponse(respPut, hdr, bck, hdr.ObjName, reader, attrs, resp)
}
