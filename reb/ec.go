// Package reb provides global cluster-wide rebalance upon adding/removing storage nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package reb

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact/xs"
)

// High level overview of how EC rebalance works.
// 1. EC traverses only metafile(%mt) directories. A jogger per mountpath.
// 2. A jogger skips a metafile if:
//    - its `FullReplica` is not the local target ID
//    - its `FullReplica` equals the local target ID and HRW chooses local target
// 3. Otherwise, a jogger calculates a correct target using HRW and moves CT there
// 4. A target on receiving:
// 4.1. Preparation:
//      - Update metadata: fix `Daemons` and `FullReplica` fields
// 4.1. If the target has another CT of the same object and generation:
//      - move local CT to a working directory
// 4.2. If the target contains another CT of the same object and generation:
//      - save sent CT and metafile
// 4.3 If anything was moved to working directory at step 4.1:
//      - select a target that has no valid CT of the object
//      - moves the local CT to the selected target
// 4.3. Finalization:
//      - broadcast new metadata to all targets in `Daemons` field for them to
//        update their metafiles. Targets do not overwrite their metafiles with a new
//        one. They update only `Daemons` and `FullReplica` fields.

func (reb *Reb) runECjoggers(rargs *rargs) {
	var (
		wg = &sync.WaitGroup{}
		b  = rargs.bck // limited scope
	)
	if b != nil {
		for _, mi := range rargs.avail {
			wg.Add(1)
			go reb.jogEC(mi, b.Bucket(), wg, rargs)
		}
		wg.Wait()
		return
	}
	for _, mi := range rargs.avail {
		bck := cmn.Bck{Provider: apc.AIS}
		wg.Add(1)
		go reb.jogEC(mi, &bck, wg, rargs)
	}
	for _, provider := range rargs.config.Backend.Providers {
		for _, mi := range rargs.avail {
			bck := cmn.Bck{Provider: provider.Name}
			wg.Add(1)
			go reb.jogEC(mi, &bck, wg, rargs)
		}
	}
	wg.Wait()
}

// mountpath walker - walks through files in /meta/ directory
func (reb *Reb) jogEC(mi *fs.Mountpath, bck *cmn.Bck, wg *sync.WaitGroup, rargs *rargs) {
	defer wg.Done()
	opts := &fs.WalkOpts{
		Mi:       mi,
		CTs:      []string{fs.ECMetaCT},
		Callback: reb.walkEC,
		Prefix:   rargs.prefix,
		Sorted:   false,
	}
	opts.Bck.Copy(bck)
	if err := fs.Walk(opts); err != nil {
		xreb := rargs.xreb
		if xreb.IsAborted() || xreb.IsDone() {
			nlog.Infoln(rargs.logHdr, "aborting traversal")
		} else {
			nlog.Warningln(rargs.logHdr, "failed to traverse, err:", err)
		}
	}
}

// Sends local CT along with EC metadata to default target.
// The CT is on a local drive and not loaded into SGL. Just read and send.
func (reb *Reb) sendFromDisk(ct *core.CT, md *ec.Metadata, target *meta.Snode, xreb *xs.Rebalance, dm *bundle.DM, workFQN ...string) error {
	var (
		lom    *core.LOM
		fqn    = ct.FQN()
		action = uint32(ecActRebCT)
	)
	if err := xreb.AbortErr(); err != nil {
		nlog.Warningln(xreb.Name(), "walk-ec aborted", err)
		return err
	}

	if len(workFQN) != 0 {
		fqn = workFQN[0]
		action = ecActMoveCT
	}
	// TODO: unify acquiring a reader for LOM and CT
	if ct.ContentType() == fs.ObjCT {
		lom = core.AllocLOM(ct.ObjectName())
		if err := lom.InitBck(ct.Bck()); err != nil {
			core.FreeLOM(lom)
			return err
		}
		lom.Lock(false)
		if err := lom.Load(false /*cache it*/, true /*locked*/); err != nil {
			lom.Unlock(false)
			core.FreeLOM(lom)
			return err
		}
	} else {
		lom = nil // sending slice; TODO: rlock
	}

	// open
	var (
		errReader error
		roc       cos.ReadOpenCloser
	)
	if lom != nil {
		defer core.FreeLOM(lom)
		roc, errReader = lom.NewDeferROC(true /*loaded*/) // + unlock
	} else {
		roc, errReader = cos.NewFileHandle(fqn)
	}
	if errReader != nil {
		return errReader
	}

	// transmit
	ntfn := stageNtfn{daemonID: core.T.SID(), stage: rebStageTraverse, rebID: reb.rebID(), md: md, action: action}
	o := transport.AllocSend()
	o.Hdr = transport.ObjHdr{ObjName: ct.ObjectName(), ObjAttrs: ctAttrs(md, lom)}
	o.Hdr.Bck.Copy(ct.Bck().Bucket())

	o.Hdr.Opaque = ntfn.NewPack(rebMsgEC)
	size := o.Hdr.ObjAttrs.Size
	if err := dm.Send(o, roc, target); err != nil {
		return fmt.Errorf("failed to send slices to nodes [%s..]: %v", target.ID(), err)
	}

	xreb.OutObjsAdd(1, size)
	return nil
}

// object attributes of a CT being sent:
// - replica: the LOM's
// - slice: its size and its own checksum (recorded in the slice's metafile at encode or restore);
// the receiver validates the payload against the latter (see ec.WriteSliceAndMeta)
func ctAttrs(md *ec.Metadata, lom *core.LOM) (oah cmn.ObjAttrs) {
	oah.Size = md.Size
	if lom != nil {
		oah.CopyFrom(lom.ObjAttrs(), false /*skip cksum*/)
	}
	if md.SliceID != 0 {
		oah.Size = ec.SliceSize(md.Size, md.Data)
		oah.Cksum = cos.NewCksum(md.CksumType, md.CksumValue)
	}
	return oah
}

// Saves received CT to a local drive if needed:
//  1. Full object/replica is received
//  2. A CT is received and this target is not the default target (it
//     means that the CTs came from default target after EC had been rebuilt)
func (*Reb) saveCTToDisk(ntfn *stageNtfn, hdr *transport.ObjHdr, data io.Reader, xreb *xs.Rebalance) (err error) {
	bck := meta.CloneBck(&hdr.Bck)
	if ern := bck.Init(core.T.Bowner()); ern != nil {
		return ern
	}

	md := ntfn.md.NewPack()
	if ntfn.md.SliceID != 0 {
		args := &ec.WriteArgs{Reader: data, MD: md, Cksum: hdr.ObjAttrs.Cksum, Generation: ntfn.md.Generation, Xact: xreb}
		err = ec.WriteSliceAndMeta(hdr, args)
	} else {
		var lom *core.LOM
		lom, err = ec.AllocLomFromHdr(hdr)
		if err == nil {
			defer core.FreeLOM(lom)
			args := &ec.WriteArgs{Reader: data, MD: md, Cksum: hdr.ObjAttrs.Cksum, Generation: ntfn.md.Generation, Xact: xreb}
			err = ec.WriteReplicaAndMeta(lom, args)
		}
	}

	return err
}

func (reb *Reb) findEmptyTarget(md *ec.Metadata, ct *core.CT, sender string) (*meta.Snode, error) {
	var (
		sliceCnt     = md.Data + md.Parity + 2
		smap         = reb.smap.Load()
		hrwList, err = smap.HrwObjTargetList(ct.Bck(), ct.Digest(), sliceCnt)
	)
	if err != nil {
		return nil, err
	}
	for _, tsi := range hrwList {
		if tsi.ID() == sender || tsi.ID() == core.T.SID() {
			continue
		}
		remoteMD, err := ec.RequestECMeta(ct.Bucket(), ct.ObjectName(), tsi, core.T.DataClient())
		if remoteMD != nil && remoteMD.Generation < md.Generation {
			return tsi, nil
		}
		if remoteMD != nil && remoteMD.Generation == md.Generation {
			_, ok := md.Daemons[tsi.ID()]
			if !ok {
				// ct.ObjectName()[remoteMD.SliceID] not found (new slice md.SliceID)
				return tsi, nil
			}
		}
		if err != nil && cos.IsNotExist(err) {
			return tsi, nil
		}
		if err != nil {
			nlog.Errorf("g[%d]: failed to read EC meta from %s: %v", reb.rebID(), tsi.StringEx(), err)
		}
	}
	return nil, errors.New("no _free_ targets")
}

// Check if this target has a metadata for the received CT
func detectLocalCT(req *stageNtfn, ct *core.CT) (*ec.Metadata, error) {
	if req.action == ecActMoveCT {
		// internal CT move after slice conflict - save always
		return nil, nil
	}
	if _, ok := req.md.Daemons[core.T.SID()]; !ok {
		return nil, nil
	}
	mdCT, err := core.NewCTFromBO(ct.Bck(), ct.ObjectName(), fs.ECMetaCT)
	if err != nil {
		return nil, err
	}
	locMD, err := ec.LoadMetadata(mdCT.FQN())
	if err != nil && cos.IsNotExist(err) {
		err = nil
	}
	return locMD, err
}

// When a target receives a slice and the target has a slice with different ID:
// - move slice to a workfile directory
// - return Snode that must receive the local slice, and workfile path
// - the caller saves received CT to local drives, and then sends workfile
func (reb *Reb) renameLocalCT(req *stageNtfn, ct *core.CT, md *ec.Metadata) (
	workFQN string, moveTo *meta.Snode, err error) {
	if md == nil || req.action == ecActMoveCT {
		return
	}
	if md.SliceID == 0 || md.SliceID == req.md.SliceID || req.md.Generation != md.Generation {
		return
	}
	// choose the destination first (network calls; no object lock)
	if moveTo, err = reb.findEmptyTarget(md, ct, req.daemonID); err != nil {
		return
	}
	if workFQN, err = displaceLocalCT(ct, md); err != nil || workFQN == "" {
		moveTo = nil // (changed since detected: nothing to move)
	}
	return
}

// under wlock: move the local slice to a workfile only if it is still the one examined
// (atomic rename does not guarantee that the slice remained unchanged after detection)
func displaceLocalCT(ct *core.CT, md *ec.Metadata) (string, error) {
	ct.Lock(true)
	defer ct.Unlock(true)
	if !isLocalCT(ct, md) {
		return "", nil
	}
	fqn := ct.GenFQN(fs.WorkCT, "reb-slice-conflict")
	// (same mountpath)
	if err := os.Rename(ct.FQN(), fqn); err != nil {
		return "", err
	}
	return fqn, nil
}

// under wlock: move the displaced slice back if nothing replaced it; otherwise remove it
func restoreLocalCT(ct *core.CT, md *ec.Metadata, workFQN string) {
	ct.Lock(true)
	defer ct.Unlock(true)
	if _, err := os.Stat(ct.FQN()); cos.IsNotExist(err) && isLocalCT(ct, md) {
		if errMv := os.Rename(workFQN, ct.FQN()); errMv != nil {
			nlog.Errorln("failed to restore displaced slice", ct.FQN(), "[", errMv, "]")
		}
		return
	}
	if errRm := cos.RemoveFile(workFQN); errRm != nil {
		nlog.Errorln("failed to remove displaced slice", workFQN, "[", errRm, "]")
	}
}

// local metafile still has md's (generation, slice ID)
func isLocalCT(ct *core.CT, md *ec.Metadata) bool {
	cur, err := ec.LoadMetadata(ct.GenFQN(fs.ECMetaCT))
	return err == nil && cur.Generation == md.Generation && cur.SliceID == md.SliceID
}

func (reb *Reb) walkEC(fqn string, de fs.DirEntry) error {
	xreb := reb.xctn()
	debug.Assert(xreb != nil)
	debug.Func(func() { debug.Assertf(xreb.RebID() == reb.rebID(), "xreb mismatch: %s vs %d", xreb, reb.rebID()) })

	if err := xreb.AbortErr(); err != nil {
		// notify `dir.Walk` to stop iterations
		nlog.Infoln(xreb.Name(), "walk-ec aborted", err)
		return err
	}
	dm := reb.dm
	if dm == nil {
		err := errors.New("reb/walk-ec: dm nil")
		xreb.Abort(err)
		return err
	}

	if de.IsDir() {
		return nil
	}

	ct, err := core.NewCTFromFQN(fqn, core.T.Bowner())
	if err != nil {
		return nil
	}
	// do not touch directories for buckets with EC disabled (for now)
	if !ct.Bck().Props.EC.Enabled {
		return filepath.SkipDir
	}

	md, err := ec.LoadMetadata(fqn)
	if err != nil {
		nlog.Warningf("failed to load %q metadata: %v", fqn, err)
		return nil
	}

	// Skip a CT if this target is not the 'main' one
	if md.FullReplica != core.T.SID() {
		return nil
	}

	smap := reb.smap.Load()
	hrwTarget, err := smap.HrwObjHash2T(ct.Bck(), ct.Digest())
	if err != nil || hrwTarget.ID() == core.T.SID() {
		return err
	}

	// check if both slice/replica and metafile exist
	isReplica := md.SliceID == 0
	var fileFQN string
	if isReplica {
		fileFQN = ct.GenFQN(fs.ObjCT)
	} else {
		fileFQN = ct.GenFQN(fs.ECSliceCT)
	}
	if err := cos.Stat(fileFQN); err != nil {
		nlog.Warningf("%s no CT for metadata[%d]: %s", core.T, md.SliceID, fileFQN)
		return nil
	}

	ct, err = core.NewCTFromFQN(fileFQN, core.T.Bowner())
	if err != nil {
		return nil
	}
	return reb.sendFromDisk(ct, md, hrwTarget, xreb, dm)
}
