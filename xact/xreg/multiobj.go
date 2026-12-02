// Package xreg provides registry and (renew, find) functions for AIS eXtended Actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xreg

import (
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/core/meta"
)

type PrefetchArgs struct {
	Msg  *apc.PrefetchMsg
	Smap *meta.Smap
	DT   string
}

func RenewPutArchive(bckFrom, bckTo *meta.Bck, ptime uint64) RenewRes {
	return RenewBucketXact(apc.ActArchive, bckFrom, Args{Custom: bckTo, PTime: ptime}, bckFrom, bckTo)
}

func RenewEvictDelete(uuid, kind string, bck *meta.Bck, msg *apc.EvdMsg) RenewRes {
	return RenewBucketXact(kind, bck, Args{UUID: uuid, Custom: msg})
}

func RenewPrefetch(uuid string, bck *meta.Bck, args *PrefetchArgs) RenewRes {
	return RenewBucketXact(apc.ActPrefetchObjects, bck, Args{UUID: uuid, Custom: args})
}

// kind: (apc.ActCopyObjects | apc.ActETLObjects)
func RenewTCObjs(kind string, custom *TCOArgs, ptime uint64) RenewRes {
	return RenewBucketXact(kind, custom.BckFrom, Args{Custom: custom, PTime: ptime}, custom.BckFrom, custom.BckTo)
}
