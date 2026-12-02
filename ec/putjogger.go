// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/transport"

	"github.com/klauspost/reedsolomon"
)

type (
	encodeCtx struct {
		lom          *core.LOM       // replica
		md           *Metadata       //
		lh           *core.LomHandle // lom handle for the replica
		sliceSize    int64           // calculated slice size
		padSize      int64           // zero tail of the last object's data slice
		dataSlices   int             // the number of data slices
		paritySlices int             // the number of parity slices
		slices       []*slice        // all EC slices (in the order of slice IDs)
		targets      []*meta.Snode   // target list (in the order of slice IDs: targets[i] receives slices[i])
	}

	// a mountpath putJogger: processes PUT/DEL requests to one mountpath
	putJogger struct {
		parent *XactPut
		slab   *memsys.Slab
		buffer []byte
		mi     *fs.Mountpath

		putCh  chan *request // top priority operation (object PUT)
		xactCh chan *request // low priority operation (ec-encode)
		stopCh cos.StopCh    // jogger management channel: to stop it

		ntotal int64
		adv    load.Advice // throttle

		toDisk bool // use files or SGL (NOTE: toDisk == false may cause OOM)
	}
)

var (
	encCtxPool         sync.Pool
	emptyCtx           encodeCtx
	errSliceSendFailed = errors.New("failed to send slice")
)

func allocCtx() (ctx *encodeCtx) {
	if v := encCtxPool.Get(); v != nil {
		ctx = v.(*encodeCtx)
	} else {
		ctx = &encodeCtx{}
	}
	return
}

func (ctx *encodeCtx) freeReplica() {
	freeObject(ctx.lh)
}

///////////////
// putJogger //
///////////////

func (c *putJogger) run(wg *sync.WaitGroup) {
	nlog.Infoln("start [", c.parent.bck.Cname(""), c.mi.String(), "]")

	defer wg.Done()
	c.buffer, c.slab = g.pmm.Alloc()
	for {
		select {
		case req := <-c.putCh:
			c.do(req)
			freeReq(req)
		case req := <-c.xactCh:
			c.do(req)
			freeReq(req)
		case <-c.stopCh.Listen():
			c.freeResources()
			return
		}
	}
}

func (c *putJogger) freeResources() {
	c.slab.Free(c.buffer)
	c.buffer = nil
	c.slab = nil
}

func (c *putJogger) do(req *request) {
	lom, err := req.LIF.LOM()
	if err != nil {
		if cmn.Rom.V(4, cos.ModEC) {
			nlog.Warningln(err)
		}
		return
	}
	c.parent.IncPending()

	c._do(req, lom)

	if req.Callback != nil {
		req.Callback(lom, err)
	}
	core.FreeLOM(lom)
	c.parent.DecPending()
}

func (c *putJogger) _do(req *request, lom *core.LOM) {
	if req.Action == ActSplit {
		if err := lom.Load(false /*cache it*/, false /*locked*/); err != nil {
			if cmn.Rom.V(4, cos.ModEC) {
				nlog.Warningln(err)
			}
			return
		}
		ecConf := lom.Bprops().EC
		memRequired := lom.Lsize() * int64(ecConf.DataSlices+ecConf.ParitySlices) / int64(ecConf.ParitySlices)
		c.toDisk = useDisk(memRequired, c.parent.config)
	}

	now := time.Now()
	c.parent.stats.updateWaitTime(now.Sub(req.tm))
	req.tm = now

	err := c.ec(req, lom)
	if err != nil {
		err = cmn.NewErrFailedTo(core.T, req.Action, lom.Cname(), err)
		c.parent.AddErr(err, 0)
	}
	c.ntotal++
	if err == nil {
		c.adv.Throttle(c.ntotal)
	}
}

func (c *putJogger) stop() {
	nlog.Infoln("stop [", c.parent.bck.Cname(""), c.mi.String(), "]")
	c.stopCh.Close()
}

func (c *putJogger) ec(req *request, lom *core.LOM) (err error) {
	switch req.Action {
	case ActSplit:
		if err = c.encode(req, lom); err != nil {
			ctMeta := core.NewCTFromLOM(lom, fs.ECMetaCT)
			errRm := cos.RemoveFile(ctMeta.FQN())
			debug.AssertNoErr(errRm)
		}
		c.parent.stats.updateEncodeTime(time.Since(req.tm), err != nil)
	case ActDelete:
		err = c.cleanup(lom)
		c.parent.stats.updateDeleteTime(time.Since(req.tm), err != nil)
	default:
		err = fmt.Errorf("%s: invalid action %q", c.parent, req.Action)
	}

	if err == nil {
		c.parent.stats.updateObjTime(time.Since(req.putTime))
	}
	return err
}

func (c *putJogger) replicate(ctx *encodeCtx) error {
	err := c.createCopies(ctx)
	if err != nil {
		c.cleanup(ctx.lom)
	}
	return err
}

func (c *putJogger) splitAndDistribute(ctx *encodeCtx) error {
	initializeSlices(ctx, ctx.lom.Lsize())
	err := c.sendSlices(ctx)
	if err != nil {
		// on errSliceSendFailed, the slices were dispatched and the transport owns
		// both `ctx.lh` and the slices (see sendSlices)
		if err != errSliceSendFailed {
			ctx.freeReplica()
			freeSlices(ctx.slices)
		}
		c.cleanup(ctx.lom)
	}
	return err
}

// calculates and stores data and parity slices
func (c *putJogger) encode(req *request, lom *core.LOM) error {
	if cmn.Rom.V(4, cos.ModEC) {
		nlog.Infof("Encoding %q...", lom)
	}
	var (
		ecConf     = lom.Bprops().EC
		reqTargets = ecConf.ParitySlices + 1
		smap       = core.T.Sowner().Get()
	)
	if !req.IsCopy {
		reqTargets += ecConf.DataSlices
	}
	targetCnt := smap.CountActiveTs()
	if targetCnt < reqTargets {
		s := fmt.Sprintf("given EC config (d=%d, p=%d), %d targets required to encode %s (have %d, %s)",
			ecConf.DataSlices, ecConf.ParitySlices, reqTargets, lom, targetCnt, smap.StringEx())
		return cmn.NewErrNotEnoughTargets(s)
	}
	targets, err := smap.HrwObjTargetList(lom.Bck(), lom.Digest(), reqTargets)
	if err != nil {
		return err
	}

	var (
		ctMeta                = core.NewCTFromLOM(lom, fs.ECMetaCT)
		generation            = mono.NanoTime()
		cksumType, cksumValue = lom.Checksum().Get()
	)
	md := &Metadata{
		MDVersion:   MDVersionLast,
		Generation:  generation,
		Size:        lom.Lsize(),
		Data:        ecConf.DataSlices,
		Parity:      ecConf.ParitySlices,
		IsCopy:      req.IsCopy,
		ObjCksum:    cksumValue,
		CksumType:   cksumType,
		FullReplica: core.T.SID(),
		Daemons:     make(cos.MapStrUint16, reqTargets),
	}

	c.parent.LomAdd(lom)

	lom.Lock(false)
	ctx, err := c.newCtx(lom, md)
	defer c.freeCtx(ctx)
	if err != nil {
		lom.Unlock(false)
		return err
	}
	ctx.targets = targets[1:]
	md.Daemons[targets[0].ID()] = 0 // main or full replica always on the first target
	for i, tgt := range ctx.targets {
		sliceID := uint16(i + 1)
		if md.IsCopy {
			sliceID = 0
		}
		md.Daemons[tgt.ID()] = sliceID
	}

	if md.IsCopy {
		err = c.replicate(ctx)
	} else {
		err = c.splitAndDistribute(ctx)
	}
	lom.Unlock(false)
	if err != nil {
		return err
	}
	metaBuf := bytes.NewReader(md.NewPack())
	if err := ctMeta.Write(metaBuf, -1, "" /*work fqn*/); err != nil {
		return err
	}
	if _, exists := core.T.Bowner().Get().Get(ctMeta.Bck()); !exists {
		if errRm := cos.RemoveFile(ctMeta.FQN()); errRm != nil {
			nlog.Errorf("nested error: encode -> remove metafile: %v", errRm)
		}
		return fmt.Errorf("%s metafile saved while bucket %s was being destroyed", ctMeta.ObjectName(), ctMeta.Bucket())
	}
	return nil
}

func (*putJogger) newCtx(lom *core.LOM, md *Metadata) (ctx *encodeCtx, err error) {
	ctx = allocCtx()
	ctx.lom = lom
	ctx.dataSlices = lom.Bprops().EC.DataSlices
	ctx.paritySlices = lom.Bprops().EC.ParitySlices
	ctx.md = md

	ctx.lh, err = lom.NewHandle(false /*loaded*/)
	return ctx, err
}

func (*putJogger) freeCtx(ctx *encodeCtx) {
	*ctx = emptyCtx
	encCtxPool.Put(ctx)
}

func (c *putJogger) ctSendCallback(hdr *transport.ObjHdr, _ io.ReadCloser, _ any, err error) {
	g.smm.Free(hdr.Opaque)
	if err != nil {
		nlog.Errorf("failed to send o[%s]: %v", hdr.Cname(), err)
	}
	c.parent.DecPending()
}

// Remove slices and replicas across the cluster: remove local metafile
// if exists and broadcast the request to other targets
func (c *putJogger) cleanup(lom *core.LOM) error {
	ctMeta := core.NewCTFromLOM(lom, fs.ECMetaCT)
	md, err := LoadMetadata(ctMeta.FQN())
	if err != nil {
		if cos.IsNotExist(err) {
			// Metafile does not exist = nothing to clean up
			err = nil
		}
		return err
	}
	nodes := md.RemoteTargets()
	if err := cos.RemoveFile(ctMeta.FQN()); err != nil {
		return err
	}

	request := newIntraReq(reqDel, nil, lom.Bck()).NewPack(g.smm)
	o := transport.AllocSend()
	o.Hdr = transport.ObjHdr{ObjName: lom.ObjName, Opaque: request, Opcode: reqDel}
	o.Hdr.Bck.Copy(lom.Bucket())
	o.SentCB = c.ctSendCallback
	c.parent.IncPending()
	return c.parent.mgr.req().Send(o, nil, nodes...)
}

// Sends object replicas to targets that must have replicas after the client
// uploads the main replica
func (c *putJogger) createCopies(ctx *encodeCtx) error {
	// generate a list of target to send the replica (all excluding this one)
	nodes := make([]string, 0, len(ctx.targets))
	for _, tgt := range ctx.targets {
		nodes = append(nodes, tgt.ID())
	}

	// broadcast the replica to the targets
	src := &dataSource{
		reader:   ctx.lh,
		size:     ctx.lom.Lsize(),
		metadata: ctx.md,
		reqType:  reqPut,
	}
	return c.parent.writeRemote(nodes, ctx.lom, src, nil)
}

// generateSlicesToMemory gets FQN to the original file and encodes it into EC slices
// writers are slices created by EC encoding process(memory is allocated)
func generateSlicesToMemory(ctx *encodeCtx) error {
	var (
		cksumType = ctx.lom.CksumType()
		initSize  = min(ctx.sliceSize, cos.MiB)
		writers   = make([]io.Writer, ctx.paritySlices)
	)
	for i := range ctx.paritySlices {
		writer := g.pmm.NewSGL(initSize)
		ctx.slices[i+ctx.dataSlices] = &slice{obj: writer}
		writers[i] = writer
	}
	return finalizeSlices(ctx, writers, cksumType)
}

// `size` is always ctx.lom.Lsize(); parameter here only for unit tests
func initializeSlices(ctx *encodeCtx, size int64) {
	ctx.sliceSize = SliceSize(size, ctx.dataSlices)
	ctx.padSize = ctx.sliceSize*int64(ctx.dataSlices) - size
	debug.Assert(ctx.padSize >= 0)
	ctx.slices = make([]*slice, ctx.dataSlices+ctx.paritySlices)

	// readers are slices of original object(no memory allocated)
	sizeLeft := size
	for i := range ctx.dataSlices {
		var (
			reader cos.ReadOpenCloser
			offset = int64(i) * ctx.sliceSize
		)
		if sizeLeft < ctx.sliceSize {
			reader = cos.NewSectionHandle(ctx.lh, offset, sizeLeft, ctx.padSize)
		} else {
			reader = cos.NewSectionHandle(ctx.lh, offset, ctx.sliceSize, 0)
		}
		ctx.slices[i] = &slice{reader: reader}
		sizeLeft -= ctx.sliceSize
	}
}

func finalizeSlices(ctx *encodeCtx, writers []io.Writer, cksumType string) error {
	stream, err := reedsolomon.NewStreamC(ctx.dataSlices, ctx.paritySlices, true, true)
	if err != nil {
		return err
	}

	// Encode parity while checksumming all slices in the same pass.
	// Keep wrappers local so the disk path can close its original files.
	var (
		readers      = make([]io.Reader, ctx.dataSlices)
		dataCksums   = make([]*cos.CksumHashSize, ctx.dataSlices)
		parityCksums []*cos.CksumHash
	)
	for i := range ctx.dataSlices {
		readers[i] = ctx.slices[i].reader
		dataCksums[i] = &cos.CksumHashSize{}
		dataCksums[i].Init(cksumType)
		readers[i] = io.TeeReader(readers[i], dataCksums[i])
	}
	if cksumType != cos.ChecksumNone {
		parityCksums = make([]*cos.CksumHash, len(writers))
		wrapped := make([]io.Writer, len(writers))
		for i, w := range writers {
			parityCksums[i] = cos.NewCksumHash(cksumType)
			wrapped[i] = cos.NewWriterMulti(w, parityCksums[i].H)
		}
		writers = wrapped
	}
	if err := stream.Encode(readers, writers); err != nil {
		return err
	}

	// reedsolomon only cross-checks shard sizes against each other (ErrShardSize);
	// with ctx.dataSlices == 1 there is nothing to compare against,
	// and a short read (io.ErrUnexpectedEOF) would otherwise yield a corruption
	for i, cksum := range dataCksums {
		if cksum.Size != ctx.sliceSize {
			return fmt.Errorf("%w: data slice %d hashed %d bytes, expected %d",
				io.ErrUnexpectedEOF, i, cksum.Size, ctx.sliceSize)
		}
	}

	if cksumType == cos.ChecksumNone {
		return nil
	}

	for i, cksum := range dataCksums {
		cksum.Finalize()
		ctx.slices[i].cksum = cksum.Clone()
	}
	for i, cksum := range parityCksums {
		cksum.Finalize()
		ctx.slices[i+ctx.dataSlices].cksum = cksum.Clone()
	}
	return nil
}

// generateSlicesToDisk gets FQN to the original file and encodes it into EC slices
func generateSlicesToDisk(ctx *encodeCtx) error {
	writers := make([]io.Writer, ctx.paritySlices)

	defer func() {
		for _, wr := range writers {
			if wr == nil {
				continue
			}
			// writer can be only *os.File within this function
			f := wr.(*os.File)
			cos.Close(f)
		}
	}()

	cksumType := ctx.lom.CksumType()
	for i := range ctx.paritySlices {
		workFQN := ctx.lom.GenFQN(fs.WorkCT, fmt.Sprintf("ec-write-%d", i))
		writer, err := ctx.lom.CreateSlice(workFQN)
		if err != nil {
			return err
		}
		ctx.slices[i+ctx.dataSlices] = &slice{writer: writer, workFQN: workFQN}
		writers[i] = writer
	}

	return finalizeSlices(ctx, writers, cksumType)
}

func (c *putJogger) sendSlice(ctx *encodeCtx, data *slice, node *meta.Snode, idx int) error {
	// Reopen the slice's reader, because it was read to the end by erasure
	// encoding while calculating parity slices.
	reader, err := ctx.slices[idx].reopenReader()
	if err != nil {
		data.release()
		return err
	}

	mcopy := &Metadata{}
	cos.CopyStruct(mcopy, ctx.md)
	mcopy.SliceID = idx + 1
	mcopy.ObjVersion = ctx.lom.Version()
	if ctx.slices[idx].cksum != nil {
		mcopy.CksumType, mcopy.CksumValue = ctx.slices[idx].cksum.Get()
	}

	src := &dataSource{
		reader:   reader,
		size:     ctx.sliceSize,
		obj:      data,
		metadata: mcopy,
		isSlice:  true,
		reqType:  reqPut,
	}
	sentCB := func(hdr *transport.ObjHdr, _ io.ReadCloser, _ any, err error) {
		if data != nil {
			data.release()
		}
		if err != nil {
			nlog.Errorln("failed to send", hdr.Cname(), "[", err, "]")
		}
	}

	return c.parent.writeRemote([]string{node.ID()}, ctx.lom, src, sentCB)
}

// Copies the constructed EC slices to remote targets.
func (c *putJogger) sendSlices(ctx *encodeCtx) (err error) {
	// load the data slices from original object and construct parity ones
	if c.toDisk {
		err = generateSlicesToDisk(ctx)
	} else {
		err = generateSlicesToMemory(ctx)
	}

	if err != nil {
		return err
	}

	// `ctx.lh` is owned by the shared dataSlice and released once per data slice
	debug.Assert(len(ctx.targets) >= ctx.dataSlices, "targets ", len(ctx.targets), " < data slices ", ctx.dataSlices)

	dataSlice := &slice{refCnt: *atomic.NewInt32(int32(ctx.dataSlices)), obj: ctx.lh}
	// If the slice is data one - no immediate cleanup is required because this
	// slice is just a section reader of the entire file.
	var copyErr error
	for i, tgt := range ctx.targets {
		var sl *slice
		// Each data slice is a section reader of the replica, so the memory is
		// freed only after the last data slice is sent. Parity slices allocate memory,
		// so the counter is set to 1, to free immediately after send.
		if i < ctx.dataSlices {
			sl = dataSlice
		} else {
			sl = &slice{refCnt: *atomic.NewInt32(1), obj: ctx.slices[i].obj, workFQN: ctx.slices[i].workFQN}
		}
		if err := c.sendSlice(ctx, sl, tgt, i); err != nil {
			copyErr = err
		}
	}

	if copyErr != nil {
		nlog.Errorf("Error while copying (data=%d, parity=%d) for %q: %v",
			ctx.dataSlices, ctx.paritySlices, ctx.lom.ObjName, copyErr)
		err = errSliceSendFailed
	} else if cmn.Rom.V(4, cos.ModEC) {
		nlog.Infof("EC created (data=%d, parity=%d) for %q",
			ctx.dataSlices, ctx.paritySlices, ctx.lom.ObjName)
	}

	return err
}
