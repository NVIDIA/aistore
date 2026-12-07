// Package reb provides global cluster-wide rebalance upon adding/removing storage nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package reb

// TODO:
// - ecActMoveCT, busy destination: defer the commit (as regular EC receives do) rather than skip
// - ecActMoveCT: confirm finalization (T2T control) before the new main releases the displaced slice;
//   then remove its workfile, and recover from a failed send (see receiveCT)

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xs"
)

func (*Reb) _recvAbrt(err error, xreb *xs.Rebalance) error {
	xreb.Abort(err)
	return nil
}

// skip slow sending peer - logged (sparsely) by transport
func logRxErr(err error) {
	if !cmn.IsErrSlowSendingPeer(err) {
		nlog.ErrorDepth(1, err)
	}
}

func (reb *Reb) recvObj(hdr *transport.ObjHdr, objReader io.Reader, err error) error {
	defer transport.DrainAndFreeReader(objReader)
	if err != nil {
		logRxErr(err)
		return err
	}

	// guard
	xreb := reb.xctn()
	rebID := reb.rebID()
	if xreb == nil || xreb.IsDone() || xreb.IsAborted() || xreb.RebID() != rebID {
		return nil
	}
	smap := reb.smap.Load()
	if smap == (*meta.Smap)(nil) {
		nlog.Warningln("nil Smap during Rx", rebID)
		return nil
	}
	if len(hdr.Opaque) == 0 {
		err := fmt.Errorf("g[%d]: empty recv-obj action", rebID)
		debug.AssertNoErr(err)
		return reb._recvAbrt(err, xreb)
	}

	reb.lastrx.Store(mono.NanoTime())

	if hdr.Opaque[0] == rebMsgRegular {
		if len(hdr.Opaque) != regOpaqueSize {
			err := fmt.Errorf("g[%d]: invalid opaque len=%d (expecting %d)", rebID, len(hdr.Opaque), regOpaqueSize)
			debug.AssertNoErr(err)
			return reb._recvAbrt(err, xreb)
		}
		senderRebID := int64(binary.BigEndian.Uint64(hdr.Opaque[1:]))
		if senderRebID != rebID {
			if cmn.Rom.V(4, cos.ModReb) {
				nlog.Warningf("g[%d]: cross-generational recv-obj <= g[%d] from %s", rebID, senderRebID, meta.Tname(hdr.SID))
			}
			return nil
		}
		if err := reb.recvObjRegular(hdr, objReader, xreb); err != nil {
			return reb._recvAbrt(err, xreb)
		}
		return nil
	}

	unpacker := cos.NewUnpacker(hdr.Opaque)
	act, err := unpacker.ReadByte()
	if err != nil {
		nlog.Errorf("g[%d]: failed to recv recv-obj action (regular or EC): %v", rebID, err)
		return reb._recvAbrt(err, xreb)
	}

	if act != rebMsgEC {
		err := fmt.Errorf("g[%d]: invalid recv-obj action %d", rebID, act)
		debug.AssertNoErr(err)
		return reb._recvAbrt(err, xreb)
	}
	if err := reb.recvECData(hdr, unpacker, objReader, xreb); err != nil {
		return reb._recvAbrt(err, xreb)
	}
	return nil
}

func (reb *Reb) recvAckNtfn(hdr *transport.ObjHdr, _ io.Reader, err error) error {
	if err != nil {
		logRxErr(err)
		return err
	}

	// guard
	xreb := reb.xctn()
	if xreb == nil || xreb.IsDone() || xreb.IsAborted() || xreb.RebID() != reb.rebID() {
		return nil
	}
	smap := reb.smap.Load()
	if smap == (*meta.Smap)(nil) {
		nlog.Warningln("nil Smap during Rx", reb.rebID())
		return nil
	}

	reb.lastrx.Store(mono.NanoTime())

	unpacker := cos.NewUnpacker(hdr.Opaque)
	act, err := unpacker.ReadByte()
	if err != nil {
		err := fmt.Errorf("g[%d]: failed to unpack control (ack, ntfn) message type: %v", reb.rebID(), err)
		return reb._recvAbrt(err, xreb)
	}

	switch act {
	case rebMsgEC:
		err = reb.recvECAck(hdr, unpacker)
	case rebMsgRegular:
		debug.Assert(false, "regularAck/lomAck has been removed")
	case rebMsgNtfn:
		var ntfn stageNtfn
		err = unpacker.ReadAny(&ntfn)
		if err == nil {
			reb._handleNtfn(&ntfn, xreb, smap)
		}
	default:
		err = fmt.Errorf("g[%d]: invalid ACK message type '%d' (expecting '%d')", reb.rebID(), act, rebMsgRegular)
	}
	if err != nil {
		return reb._recvAbrt(err, xreb)
	}
	return nil
}

func (reb *Reb) _handleNtfn(ntfn *stageNtfn, xreb *xs.Rebalance, smap *meta.Smap) {
	rebID := reb.rebID()
	debug.Func(func() { debug.Assertf(xreb.RebID() == rebID, "xreb=%s rebID=%d", xreb, rebID) }) // checked by the caller

	switch {
	case rebID == ntfn.rebID: // same stage
		reb.stages.setStage(ntfn.daemonID, ntfn.stage)
		if ntfn.stage == rebStageAbort {
			otherStage := stages[ntfn.stage]
			loghdr := reb.logHdr(rebID, smap)
			err := fmt.Errorf("abort stage notification from %s(%s)", meta.Tname(ntfn.daemonID), otherStage)
			xreb.Abort(cmn.NewErrAborted(xreb.Name(), loghdr, err))
		}
	case rebID > ntfn.rebID: // other's old
		loghdr := reb.logHdr(rebID, smap)
		nlog.Warningln(loghdr, reb.warnID(ntfn.rebID, ntfn.daemonID))
	default: // other's newer
		loghdr := reb.logHdr(rebID, smap)
		err := fmt.Errorf("%s: %s", loghdr, reb.warnID(ntfn.rebID, ntfn.daemonID))
		reb._recvAbrt(err, xreb)
	}
}

//
// regular (non-EC) receive
//

func (reb *Reb) recvObjRegular(hdr *transport.ObjHdr, objReader io.Reader, xreb *xs.Rebalance) error {
	// Rx
	lom := core.AllocLOM(hdr.ObjName)
	defer core.FreeLOM(lom)
	if err := lom.InitCmnBck(&hdr.Bck); err != nil {
		nlog.Errorln(err)
		return nil
	}

	// log warn
	sid := hdr.SID
	if stage := reb.stages.stage.Load(); stage >= rebStageFin {
		if stage > rebStageFin {
			nlog.Warningf("%s g[%d]: post stage-fin receive from %s %s (stage %s)", core.T, reb.rebID(), meta.Tname(sid), lom, stages[stage])
		}
	} else if stage < rebStageTraverse {
		nlog.Errorf("%s g[%d]: early receive from %s %s (stage %s)", core.T, reb.rebID(), meta.Tname(sid), lom, stages[stage])
	}

	latestVer, sync := _latestVer(lom.VersionConf(), xreb.Args.Flags)

	//
	// when destination exists:
	// VA (local)  <--> VB (from tsid sender) [ <--> VC (from cloud ]
	//
	if lom.Load(false, false) == nil {
		if lom.CheckEq(&hdr.ObjAttrs) == nil {
			// no-op: optimize-out duplicated write
			goto drainOk
		}

		if lom.Bck().IsRemote() && latestVer {
			oa, ecode, err := core.T.HeadCold(context.Background(), lom, nil)
			if err == nil {
				switch {
				case oa.CheckEq(&hdr.ObjAttrs) == nil:
					goto rx // receiving latest-ver from tsid (the sender)
				case oa.CheckEq(lom.ObjAttrs()) == nil:
					if cmn.Rom.V(5, cos.ModReb) {
						nlog.Infof("%s g[%d]: sender stale (%s), keeping local == latest %s", core.T, xreb.ID(), hdr.Cname(), lom.Cname())
					}
					goto drainOk
				default:
					if cmn.Rom.V(5, cos.ModReb) {
						nlog.Infoln("cold-get latest (when VC differs)", xreb.ID(), lom.Cname())
					}
					ecodeCold, errCold := core.T.GetCold(context.Background(), lom, xreb.Kind(), cmn.OwtGetTryLock)
					if errCold == nil {
						if cmn.Rom.V(5, cos.ModReb) {
							nlog.Infoln("cold-get ok")
						}
						goto drainOk // ok
					}
					nlog.Warningln("cold-get fail", xreb.ID(), lom.Cname(), ecodeCold, errCold)
				}
			}

			// --sync to maybe delete
			if cos.IsNotExist(err, ecode) && sync {
				// try to delete in place (TODO: compare with lom.CheckRemoteMD; unify)
				locked := lom.TryLock(true)
				errDel := lom.RemoveObj(true)
				if locked {
					lom.Unlock(true)
				}
				if errDel != nil {
					nlog.Errorf("%s g[%d]: failed to sync-delete %s: %v", core.T, reb.rebID(), lom, errDel)
				} else {
					// TODO -- FIXME: optimize vlabs out
					vlabs := map[string]string{"bucket": lom.Bck().Cname("")}
					core.T.StatsUpdater().IncWith(stats.RemoteDeletedDelCount, vlabs)
					if cmn.Rom.V(5, cos.ModReb) {
						nlog.Infof("%s g[%d]: sync-deleted %s", core.T, reb.rebID(), lom)
					}
				}
				goto drain
			}

			goto ambiguity // proceeding to "ambiguity"
		}

		if lom.Bck().IsAIS() && lom.VersionConf().Enabled {
			if remSrc, ok := lom.GetCustomKey(cmn.SourceObjMD); !ok || remSrc == "" {
				va, vb := lom.Version(), hdr.ObjAttrs.Version()
				vera, erra := strconv.ParseUint(va, 10, 64)
				verb, errb := strconv.ParseUint(vb, 10, 64)
				if erra == nil && errb == nil && vera > 0 && verb > 0 {
					switch {
					case verb > vera:
						goto rx // sender newer
					case verb < vera:
						goto drainOk // we’re newer
					}
				}
			}
			goto ambiguity // proceeding to "ambiguity"
		}

	drainOk: // success paths that require only draining
		if err := cos.DrainReader(objReader); err != nil {
			return err
		}
		xreb.InObjsAdd(1, hdr.ObjAttrs.Size)
		return nil

	ambiguity:
		// cannot decide between the source and the destination
		nlog.Warningln("recv ambiguity - dropping/discarding [", xreb.ID(), lom.Cname(), lom.ObjAttrs().String(), hdr.ObjAttrs.String(), "]")

	drain: // drop/discard paths (no stats)
		return cos.DrainReader(objReader)
	}

rx:
	lom.CopyAttrs(&hdr.ObjAttrs, true /*skip-checksum*/) // see "PUT is a no-op"

	if xreb.IsAborted() {
		return nil
	}

	params := core.AllocPutParams()
	{
		params.WorkTag = fs.WorkfilePut
		params.Reader = io.NopCloser(objReader)
		params.Size = hdr.ObjAttrs.Size
		params.OWT = cmn.OwtRebalance
		params.Cksum = hdr.ObjAttrs.Cksum
		params.Atime = lom.Atime()
		params.Xact = xreb
	}
	erp := core.T.PutObject(lom, params)
	core.FreePutParams(params)
	if erp != nil {
		logRxErr(erp)
		return erp
	}
	// stats
	xreb.InObjsAdd(1, hdr.ObjAttrs.Size)
	return nil
}

func _latestVer(conf cmn.VersionConf, flags uint32) (latestVer, sync bool) {
	switch {
	case (flags&xact.FlagSync != 0) || conf.Sync:
		return true, true
	case (flags&xact.FlagLatestVer != 0) || conf.ValidateWarmGet:
		return true, false
	default:
		return false, false
	}
}

//
// EC receive
//

func (reb *Reb) recvECAck(hdr *transport.ObjHdr, unpacker *cos.ByteUnpack) (err error) {
	ack := &ecAck{}
	err = unpacker.ReadAny(ack)
	if err != nil {
		nlog.Errorf("g[%d]: failed to unpack EC ACK for %s: %v", reb.rebID(), hdr.Cname(), err)
	}
	return
}

// Receive MD update. Handling includes partially updating local information:
// only the list of daemons and the _main_ target.
func receiveMD(req *stageNtfn, hdr *transport.ObjHdr) error {
	ctMeta, err := core.NewCTFromBO(meta.CloneBck(&hdr.Bck), hdr.ObjName, fs.ECMetaCT)
	if err != nil {
		return err
	}
	if !ctMeta.TryLock(true) {
		return cmn.NewErrBusy("object", ctMeta.Cname()) // best-effort: never wait on the object lock
	}
	defer ctMeta.Unlock(true)
	md, err := ec.LoadMetadata(ctMeta.FQN())
	if err != nil {
		if cos.IsNotExist(err) {
			err = nil
		}
		return err
	}
	if md.Generation != req.md.Generation {
		return nil
	}
	md.FullReplica = req.md.FullReplica
	md.Daemons = req.md.Daemons
	mdBytes := md.NewPack()

	return ctMeta.Write(bytes.NewReader(mdBytes), -1, "" /*work fqn*/)
}

// Example flow: target A holds the main object; target B is its new owner and
// already holds slice k of the same object and EC generation.
//  1. Target A sends the main object to B (ecActRebCT). B removes A from Daemons and
//     sets FullReplica=B and Daemons[B]=0.
//  2. B moves its slice k to a workfile, selects a free target C, and adds
//     Daemons[C]=k. B saves the incoming main object and its updated metadata.
//  3. B sends the workfile to C (ecActMoveCT), with SliceID=k and the final
//     placement map. C saves the slice and metadata, preserving FullReplica=B
//     and Daemons[B]=0. C does not broadcast metadata.
//  4. B broadcasts the final placement to the other holders, including A.
//     Target C is excluded because it received the metadata with its slice. Each
//     recipient updates only FullReplica and Daemons, retaining its SliceID.
// Only ecActRebCT transfers main ownership; ecActMoveCT preserves the placement
// already established by the new main.

// receive a main replica or a slice displaced by main-replica relocation.
func (reb *Reb) receiveCT(req *stageNtfn, hdr *transport.ObjHdr, reader io.Reader, xreb *xs.Rebalance) error {
	ct, err := core.NewCTFromBO(meta.CloneBck(&hdr.Bck), hdr.ObjName, fs.ECSliceCT)
	if err != nil {
		return err
	}
	md, examined, err := detectLocalCT(req, ct)
	damaged := ec.IsErrDamagedMetafile(err)
	if err != nil && !damaged {
		if cmn.IsErrBusy(err) {
			nlog.Warningln(xreb.Name(), "skip", ct.Cname()+":", err)
			return nil
		}
		nlog.Errorf("%s: %v", ct.FQN(), err)
		return err
	}
	// only a full replica replaces its sender in the map
	if req.action == ecActRebCT {
		delete(req.md.Daemons, req.daemonID)
	}
	if md != nil && req.md.Generation < md.Generation {
		// Local CT is newer - do not save anything
		return nil
	}
	// check for slice conflict
	moveTo, err := reb.conflictTarget(req, ct, md)
	if err != nil {
		return err
	}
	if req.action == ecActRebCT {
		req.md.FullReplica = core.T.SID()
	}
	req.md.Daemons[core.T.SID()] = uint16(req.md.SliceID)
	// under the commit wlock: skip if the local CT changed since examined
	local := &ec.WriteArgs{Examined: md, Damaged: damaged, Recheck: examined}
	if moveTo != nil {
		req.md.Daemons[moveTo.ID()] = uint16(md.SliceID)
		local.DisplaceFQN, local.Displace = ct.GenFQN(fs.WorkCT, "reb-slice-conflict"), md
	}
	// save received CT to local drives (and displace the local slice under the same wlock)
	err = reb.saveCTToDisk(req, hdr, reader, xreb, local)
	if err != nil {
		switch {
		case errors.Is(err, ec.ErrorNewerGeneration):
			return nil // local CT is newer: keep it and do not finalize this placement
		case cmn.IsErrBusy(err), errors.Is(err, ec.ErrorCTChanged):
			// best-effort: nothing finalized; the sender retains its CT
			// (ecActMoveCT: the displaced slice is dropped - loss of redundancy; see TODO above)
			nlog.Warningln(xreb.Name(), "skip", ct.Cname()+":", err)
			return nil
		}
		return err
	}
	if req.action == ecActMoveCT {
		// the new main broadcasts the final placement
		return nil
	}

	// send local slice
	dm := reb.dm
	if dm == nil {
		err := errors.New("reb/ec: dm nil")
		if e := xreb.AbortErr(); e != nil {
			err = e
		} else {
			xreb.Abort(err)
		}
		return err
	}
	if moveTo != nil {
		req.md.SliceID = md.SliceID
		req.md.CksumType, req.md.CksumValue = md.CksumType, md.CksumValue
		if errMv := reb.sendFromDisk(ct, req.md, moveTo, xreb, dm, local.DisplaceFQN); errMv != nil {
			// cannot broadcast updated MD - displaced slice is already assigned to the `moveTo` node
			e := fmt.Errorf("failed to move slice to %s: %v", moveTo.StringEx(), errMv)
			xreb.AddErr(e, 0, cos.ModReb)
			return nil

			// TODO recover from:
			// - received slice and updated metadata have already been persisted;
			// - that metadata references the displaced slice => moveTo;
			// - the latter is actually workFQN at this point;
			// - returning error leaves the local EC state inconsistent.
		}
	}

	// broadcast updated MD. Count send failures, do not fail the receive.
	ntfnMD := stageNtfn{daemonID: core.T.SID(), stage: rebStageTraverse, rebID: reb.rebID(), md: req.md, action: ecActUpdateMD}
	nodes := req.md.RemoteTargets()
	if req.action == ecActRebCT {
		// the old main may retain its full replica - update its metadata too, so
		// a later rebalance does not mistake it for the current main
		if sender := reb.smap.Load().GetTarget(req.daemonID); sender != nil {
			nodes = append(nodes, sender)
		}
	}

	for _, tsi := range nodes {
		if moveTo != nil && moveTo.ID() == tsi.ID() {
			continue
		}
		if xreb.IsAborted() {
			break
		}
		o := transport.AllocSend()
		o.Hdr = transport.ObjHdr{ObjName: ct.ObjectName(), ObjAttrs: cmn.ObjAttrs{Size: 0}}
		o.Hdr.Bck.Copy(ct.Bck().Bucket())
		o.Hdr.Opaque = ntfnMD.NewPack(rebMsgEC)
		if errSend := dm.Send(o, nil, tsi); errSend != nil {
			xreb.NerrECMD.Inc()
			if cmn.Rom.V(4, cos.ModReb) {
				nlog.Warningln(xreb.Name(), "failed to send updated EC MD for", ct.Cname(), "to", tsi.StringEx(), "[", errSend, "]")
			}
			xreb.AddErr(fmt.Errorf("failed to send updated EC MD to %s: %w", tsi.StringEx(), errSend))
		}
	}
	return nil
}

// receiving EC CT
func (reb *Reb) recvECData(hdr *transport.ObjHdr, unpacker *cos.ByteUnpack, reader io.Reader, xreb *xs.Rebalance) error {
	req := &stageNtfn{}
	err := unpacker.ReadAny(req)
	if err != nil {
		err = fmt.Errorf("%s recvECData: invalid stage notification from t[%s] for %s: %v", core.T, hdr.SID, hdr.Cname(), err)
		return err
	}
	if req.rebID != reb.rebID() {
		nlog.Warningf("%s: not yet started or already finished rebalancing (%d, %d) - dropping EC MD for %s from t[%s]",
			core.T, req.rebID, reb.rebID(), hdr.Cname(), hdr.SID)
		return nil
	}
	if req.action == ecActUpdateMD {
		err := receiveMD(req, hdr)
		if err != nil {
			nlog.Errorf("Warning: %s g[%d]: failed to receive EC MD from t[%s] for %s: [%v]", core.T, req.rebID, hdr.SID, hdr.Cname(), err)
		}
		return nil
	}
	if err := reb.receiveCT(req, hdr, reader, xreb); err != nil {
		err = fmt.Errorf("%s g[%d]: failed to receive CT from t[%s] for %s: %w", core.T, req.rebID, hdr.SID, hdr.Cname(), err)
		logRxErr(err)
		return err
	}
	return nil
}
