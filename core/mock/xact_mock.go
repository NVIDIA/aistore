// Package mock provides a variety of mock implementations used for testing.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package mock

import (
	"context"
	"sync"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/xact"
)

func init() {
	cos.InitShortID(0)
}

// interface guard
var _ core.Xact = (*XactMock)(nil)

// XactMock provides core.Xact interface with mocked return values.
type XactMock struct {
	xact.Base
}

func (*XactMock) Run(*sync.WaitGroup) {
	panic("unused")
}

func NewXact(kind string) *XactMock {
	xctn := &XactMock{}
	xctn.InitBase(context.Background(), cos.GenUUID(), kind, nil)
	return xctn
}

func (*XactMock) CtlMsg() string     { return "" }
func (r *XactMock) Snap() *core.Snap { return r.Base.NewSnap(r) }
