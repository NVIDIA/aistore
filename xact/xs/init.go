// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/xact/xreg"
)

const (
	ctlMsgBufSize = 256
)

// for additional startup-time reg-s see lru, downloader, ec
func Pinit() {
	xreg.Init()

	xreg.RegNonBckXact(&eleFactory{})
}

//
// Tinit (as in: target init) must be called exactly once during target initialization.
// It initializes xs package globals and registers xaction factories.
//

var (
	allLsoFlags map[string]cos.BitFlags // `apc.LsoMsg` flags
)

func Tinit(coi COI) {
	xreg.Init()

	// init static map
	allLsoFlags = make(map[string]cos.BitFlags, len(apc.GetPropsAll))
	for i, n := range apc.GetPropsAll {
		allLsoFlags[n] = cos.BitFlags(1) << i
	}

	// xreg scope: global and multi-bucket
	xreg.RegNonBckXact(&eleFactory{})
	xreg.RegNonBckXact(&resFactory{})
	xreg.RegNonBckXact(&rebFactory{})
	xreg.RegNonBckXact(&nsummFactory{})
	xreg.RegNonBckXact(&mossFactory{})
	xreg.RegNonBckXact(&demandShardIndexFactory{})

	// xreg scope: bucket
	xreg.RegBckXact(&bmvFactory{})
	xreg.RegBckXact(&evdFactory{kind: apc.ActEvictObjects})
	xreg.RegBckXact(&evdFactory{kind: apc.ActDeleteObjects})
	xreg.RegBckXact(&evdFactory{kind: apc.ActEvictRemoteBck})
	xreg.RegBckXact(&prfFactory{})
	xreg.RegBckXact(&proFactory{})
	xreg.RegBckXact(&llcFactory{})

	xreg.RegBckXact(&archFactory{streamingF: streamingF{kind: apc.ActArchive}})
	xreg.RegBckXact(&lsoFactory{streamingF: streamingF{kind: apc.ActList}})
	xreg.RegBckXact(&nbiFactory{})

	xreg.RegBckXact(&blobFactory{})

	xreg.RegBckXact(&rechunkFactory{kind: apc.ActRechunk})
	xreg.RegBckXact(&shardSummFactory{})
	xreg.RegBckXact(&shardIndexFactory{kind: apc.ActIndexShard})

	// assign COI singleton
	gcoi = coi
	xreg.RegBckXact(&tcbFactory{kind: apc.ActCopyBck})
	xreg.RegBckXact(&tcbFactory{kind: apc.ActETLBck})
	xreg.RegBckXact(&tcoFactory{streamingF: streamingF{kind: apc.ActETLObjects}})
	xreg.RegBckXact(&tcoFactory{streamingF: streamingF{kind: apc.ActCopyObjects}})
}
