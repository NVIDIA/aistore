// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec

import (
	"fmt"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/fs"
)

// EC replica, slice, or metafile on the selected mountpath
type CT struct{ *core.CT }

// read the replica's or slice's sibling metafile, or the selected metafile itself
func (ct CT) LoadMetafile() (*Metadata, error) {
	switch ct.ContentType() {
	case fs.ECMetaCT:
		return LoadMetafile(ct.FQN())
	case fs.ObjCT, fs.ECSliceCT:
		return LoadMetafile(ct.GenFQN(fs.ECMetaCT))
	default:
		return nil, fmt.Errorf("no EC metadata for content type %q: %s", ct.ContentType(), ct.FQN())
	}
}

// open the selected replica or slice at the expected generation; the reader owns the rlock
func (ct CT) Open(expected *Metadata) (cos.ReadOpenCloser, cmn.ObjAttrs, error) {
	var attrs cmn.ObjAttrs
	if ct.ContentType() == fs.ObjCT {
		// the selected file (not necessarily at its HRW mountpath)
		lom := core.AllocLOM(ct.ObjectName())
		if err := lom.InitCT(ct.CT); err != nil {
			core.FreeLOM(lom)
			return nil, attrs, err
		}
		reader, err := newReplicaResponse(&attrs, lom, expected)
		return reader, attrs, err
	}
	if ct.ContentType() != fs.ECSliceCT {
		return nil, attrs, fmt.Errorf("cannot open %q as EC data: %s", ct.ContentType(), ct.FQN())
	}
	ct.Lock(false)
	md, err := ct.LoadMetafile()
	if err != nil {
		ct.Unlock(false)
		return nil, attrs, err
	}
	if md.Generation != expected.Generation || md.SliceID != expected.SliceID ||
		md.Size != expected.Size || md.Data != expected.Data || md.Parity != expected.Parity ||
		md.IsCopy != expected.IsCopy || md.ObjVersion != expected.ObjVersion || md.ObjCksum != expected.ObjCksum ||
		md.CksumType != expected.CksumType || md.CksumValue != expected.CksumValue {
		ct.Unlock(false)
		return nil, attrs, fmt.Errorf("%s: %w", ct.Cname(), ErrorCTChanged)
	}
	reader, err := newSliceResponse(md, &attrs, ct.CT, ct.FQN())
	return reader, attrs, err
}
