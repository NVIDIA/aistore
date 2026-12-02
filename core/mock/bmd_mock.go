// Package mock provides a variety of mock implementations used for testing.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package mock

import (
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
)

type BownerMock struct {
	meta.BMD
}

// interface guard
var _ meta.Bowner = (*BownerMock)(nil)

func (r BownerMock) Get() *meta.BMD { return &r.BMD }

func NewBaseBownerMock(bcks ...*meta.Bck) *BownerMock {
	var (
		providers  = make(meta.Providers)
		namespaces = make(meta.Namespaces)
		buckets    = make(meta.Buckets)
	)
	providers[apc.AIS] = namespaces
	debug.AssertFunc(func() bool { return cmn.NsGlobalUname == cmn.NsGlobal.Uname() })
	namespaces[cmn.NsGlobalUname] = buckets

	owner := &BownerMock{BMD: meta.BMD{Version: 1, Providers: providers}}
	for _, bck := range bcks {
		isAis := bck.IsAIS()
		bck.Props.BID = core.NewBID(uint64(owner.BMD.Version), isAis)
		owner.Add(bck)
		owner.BMD.Version++
	}
	return owner
}
