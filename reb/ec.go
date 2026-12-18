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
	"path/filepath"
	"sync"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/transport"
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

func (rargs *rargs) runECjoggers() {
	var (
		wg = &sync.WaitGroup{}
		b  = rargs.bck // limited scope
	)
	if b != nil {
		for _, mi := range rargs.avail {
			wg.Add(1)
			go rargs.jogEC(mi, b.Bucket(), wg)
		}
		wg.Wait()
		return
	}
	for _, mi := range rargs.avail {
		bck := cmn.Bck{Provider: apc.AIS}
		wg.Add(1)
		go rargs.jogEC(mi, &bck, wg)
	}
	for _, provider := range rargs.config.Backend.Providers {
		for _, mi := range rargs.avail {
			bck := cmn.Bck{Provider: provider.Name}
			wg.Add(1)
			go rargs.jogEC(mi, &bck, wg)
		}
	}
	wg.Wait()
}

// mountpath walker - walks through files in /meta/ directory
func (rargs *rargs) jogEC(mi *fs.Mountpath, bck *cmn.Bck, wg *sync.WaitGroup) {
	defer wg.Done()
	opts := &fs.WalkOpts{
		Mi:       mi,
		CTs:      []string{fs.ECMetaCT},
		Callback: rargs.walkEC,
		Sorted:   false,
	}
	opts.Bck.Copy(bck)
	if err := fs.WalkPrefix(opts, rargs.prefix); err != nil {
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
func (rargs *rargs) sendFromDisk(ct *core.CT, objName string, md *ec.Metadata, target *meta.Snode, workFQN ...string) error {
	var (
		xreb   = rargs.xreb
		action = uint32(ecActRebCT)
		roc    cos.ReadOpenCloser
		attrs  cmn.ObjAttrs
		err    error
	)
	if err := xreb.AbortErr(); err != nil {
		nlog.Warningln(xreb.Name(), "walk-ec aborted", err)
		return err
	}

	if len(workFQN) != 0 {
		action = ecActMoveCT
		// displaced workfiles are private and immutable
		roc, err = cos.NewFileHandle(workFQN[0])
		attrs = ctAttrs(md)
	} else {
		roc, attrs, err = ec.CT{CT: ct}.Open(md)
	}
	if err != nil {
		return err
	}

	// transmit
	ntfn := stageNtfn{daemonID: core.T.SID(), stage: rebStageTraverse, rebID: xreb.RebID(), md: md, action: action}
	o := transport.AllocSend()
	o.Hdr = transport.ObjHdr{ObjName: objName, ObjAttrs: attrs}
	o.Hdr.Bck.Copy(ct.Bck().Bucket())

	o.Hdr.Opaque = ntfn.NewPack(rebMsgEC)
	size := o.Hdr.ObjAttrs.Size
	if err := rargs.dm.Send(o, roc, target); err != nil {
		return fmt.Errorf("failed to send slices to nodes [%s..]: %v", target.ID(), err)
	}

	xreb.OutObjsAdd(1, size)
	return nil
}

// displaced slices retain their own metadata; finalized CTs use ec.CT.Open
func ctAttrs(md *ec.Metadata) (oah cmn.ObjAttrs) {
	oah.Size = ec.SliceSize(md.Size, md.Data)
	oah.Cksum = cos.NewCksum(md.CksumType, md.CksumValue)
	return oah
}

// Saves received CT to a local drive if needed:
//  1. Full object/replica is received
//  2. A CT is received and this target is not the default target (it
//     means that the CTs came from default target after EC had been rebuilt)
//
// best-effort: never wait on the object lock (cmn.ErrBusy)
// - local: Displace, DisplaceFQN, Examined, and Recheck (the rest is filled in here)
func (*Reb) saveCTToDisk(ntfn *stageNtfn, hdr *transport.ObjHdr, data io.Reader, xreb *xs.Rebalance,
	local *ec.WriteArgs) (err error) {
	bck := meta.CloneBck(&hdr.Bck)
	if ern := bck.Init(core.T.Bowner()); ern != nil {
		return ern
	}

	md := ntfn.md.NewPack()
	if ntfn.md.SliceID != 0 {
		args := local
		args.Reader, args.MD, args.Cksum, args.Generation, args.Xact = data, md, hdr.ObjAttrs.Cksum, ntfn.md.Generation, xreb
		args.NoWait = true
		err = ec.WriteSliceAndMeta(hdr, args)
	} else {
		var lom *core.LOM
		lom, err = ec.AllocLomFromHdr(hdr)
		if err == nil {
			defer core.FreeLOM(lom)
			args := local
			args.Reader, args.MD, args.Cksum, args.Generation, args.Xact = data, md, hdr.ObjAttrs.Cksum, ntfn.md.Generation, xreb
			args.NoWait = true
			err = ec.WriteReplicaAndMeta(lom, args)
		}
	}

	return err
}

func (rargs *rargs) findEmptyTarget(md *ec.Metadata, ct *core.CT, sender string) (*meta.Snode, error) {
	var (
		sliceCnt     = md.Data + md.Parity + 2
		hrwList, err = rargs.smap.HrwObjTargetList(ct.Bck(), ct.Digest(), sliceCnt)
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
			nlog.Errorf("g[%d]: failed to read EC meta from %s: %v", rargs.id, tsi.StringEx(), err)
		}
	}
	return nil, errors.New("no _free_ targets")
}

// Check if this target has a metadata for the received CT
// - examined: the local metafile was read (nil md: none)
// - damaged metafile: examined, with ec.IsErrDamagedMetafile(err) (the commit repairs it)
func detectLocalCT(req *stageNtfn, ct *core.CT) (md *ec.Metadata, examined bool, err error) {
	if req.action == ecActMoveCT {
		// internal CT move after slice conflict - save always
		return nil, false, nil
	}
	// the sender's placement can omit a CT finalized locally since it was selected
	// finalizing can expose a provisional metafile until the data step completes
	// (best-effort: never wait on the object lock)
	if !ct.TryLock(false) {
		return nil, false, cmn.NewErrBusy("object", ct.Cname())
	}
	defer ct.Unlock(false)
	mdCT, err := core.NewCTFromBO(ct.Bck(), ct.ObjectName(), fs.ECMetaCT)
	if err != nil {
		return nil, false, err
	}
	md, err = ec.CT{CT: mdCT}.LoadMetafile()
	switch {
	case err == nil:
	case cos.IsNotExist(err):
		md = nil
	case ec.IsErrDamagedMetafile(err):
		return nil, true, err
	default:
		return nil, false, err
	}
	return md, true, nil
}

// When a target receives a CT and has a slice with a different ID (same generation):
// - choose the target to receive the local slice (network calls; no object lock)
// - the commit then moves the local slice to a workfile (see ec.WriteArgs.Displace)
// - and the caller sends that workfile
func (rargs *rargs) conflictTarget(req *stageNtfn, ct *core.CT, md *ec.Metadata) (*meta.Snode, error) {
	if md == nil || req.action == ecActMoveCT {
		return nil, nil
	}
	if md.SliceID == 0 || md.SliceID == req.md.SliceID || req.md.Generation != md.Generation {
		return nil, nil
	}
	return rargs.findEmptyTarget(md, ct, req.daemonID)
}

func (rargs *rargs) walkEC(fqn string, de fs.DirEntry) error {
	xreb := rargs.xreb

	if err := xreb.AbortErr(); err != nil {
		// notify `dir.Walk` to stop iterations
		nlog.Infoln(xreb.Name(), "walk-ec aborted", err)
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

	md, err := ec.LoadMetafile(fqn)
	if err != nil {
		nlog.Warningf("failed to load %q metadata: %v", fqn, err)
		return nil
	}

	// Skip a CT if this target is not the 'main' one
	if md.FullReplica != core.T.SID() {
		return nil
	}

	objName, digest := ct.ObjectName(), ct.Digest()
	if md.SliceID == 0 && fs.IsShortFntl(objName) {
		// resolve the main replica before choosing its target or filling the wire header
		var lom core.LOM
		if err := lom.InitCT(ct.Clone(fs.ObjCT)); err != nil {
			nlog.Warningln(xreb.Name(), "skipping", fqn, err)
			return nil
		}
		objName, digest = lom.ObjName, lom.Digest()
	}
	if rargs.prefix != "" && !cmn.ObjHasPrefix(objName, rargs.prefix) {
		return nil
	}
	hrwTarget, err := rargs.smap.HrwObjHash2T(ct.Bck(), digest)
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
	err = rargs.sendFromDisk(ct, objName, md, hrwTarget)
	if err != nil && (cos.IsNotExist(err) || errors.Is(err, ec.ErrorCTChanged)) {
		// changed or removed since loaded: skip it without halting the walk
		if cmn.Rom.V(4, cos.ModReb) {
			nlog.Infoln(xreb.Name(), "skip", ct.Cname(), err)
		}
		return nil
	}
	return err
}
