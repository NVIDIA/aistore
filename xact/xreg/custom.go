// Package xreg provides registry and (renew, find) functions for AIS eXtended Actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xreg

import (
	"net/http"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
)

type (
	TCBArgs struct {
		BckFrom   *meta.Bck
		BckTo     *meta.Bck
		Msg       *apc.TCBMsg
		Phase     string
		DisableDM bool
	}
	TCOArgs struct {
		BckFrom   *meta.Bck
		BckTo     *meta.Bck
		Msg       *apc.TCOMsg
		DisableDM bool
	}
	ECEncodeArgs struct {
		Phase   string
		Recover bool
	}
	BckRenameArgs struct {
		TCBArgs
	}
	MNCArgs struct {
		Tag    string
		Copies int
	}
	BsummArgs struct {
		Msg    *apc.BsummCtrlMsg
		System bool
	}
	LsoArgs struct {
		Msg *apc.LsoMsg
		Hdr http.Header
	}
	ResArgs struct {
		Config *cmn.Config
		Smap   *meta.Smap
	}
	RebArgs struct {
		Bck    *meta.Bck                // (limited-scope)
		Prefix string                   // (ditto)
		CtlMsg func(core.Xact, *cos.SB) // (xreb => Reb)
		Flags  uint32                   // = xact.ArgsMsg.Flags
	}
)
