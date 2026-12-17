// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"io"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
)

const ftcg = "Warning: failed to cold-GET"

// keep client write error to tell it apart from backend read error
type cwriter struct {
	w   io.Writer
	err error
}

func (cw *cwriter) Write(b []byte) (n int, err error) {
	n, err = cw.w.Write(b)
	if err != nil {
		cw.err = err
	}
	return n, err
}

// stats and redundancy (compare w/ goi.txfini)
func (goi *getOI) _fini(revert string, fullSize, txSize int64) error {
	lom := goi.lom
	if revert != "" {
		if err := cos.RemoveFile(revert); err != nil {
			nlog.InfoDepth(1, ftcg, "(rm-revert)", lom, err)
		}
	}

	// make copies and slices (async)
	if err := ec.ECM.EncodeObject(lom, nil); err != nil && err != ec.ErrorECDisabled {
		nlog.InfoDepth(1, ftcg, "(ec)", lom, err)
	}
	goi.t.putMirror(lom)

	// load
	if err := lom.Load(true /*cache it*/, true /*locked*/); err != nil {
		goi.lom.Unlock(true)
		nlog.InfoDepth(1, ftcg, "(load)", lom, err) // (unlikely)
		return cmn.ErrGetTxBenign
	}
	debug.AssertFunc(func() bool { return lom.Lsize() == fullSize })
	goi.lom.Unlock(true)

	// regular get stats
	goi.stats(txSize)
	return nil
}

func (goi *getOI) _cleanup(revert string, lmfh io.Closer, buf []byte, slab *memsys.Slab, err error, tag string) {
	if lmfh != nil {
		lmfh.Close()
	}
	if slab != nil {
		slab.Free(buf)
	}
	if err == nil {
		goi.lom.Unlock(true)
		return
	}

	if isErrGetTxSevere(err) {
		goi.isIOErr = true
	}

	lom := goi.lom
	cname := lom.Cname()
	if errV := lom.RemoveMain(); errV != nil {
		nlog.Warningln("failed to remove work-main", cname, errV)
	}
	if revert != "" {
		if errV := lom.RenameToMain(revert); errV != nil {
			nlog.Warningln("failed to revert", cname, errV)
		} else {
			nlog.Infoln("reverted", cname)
		}
	}
	lom.Unlock(true)

	s := err.Error()
	if cos.IsClientGone(err) {
		s = "[client gone]" // EPIPE, et al.
	}
	nlog.InfoDepth(1, ftcg, tag, cname, "err:", s)
}

// NOTE:
// Streaming cold GET feature (`feat.StreamingColdGET`) puts response header on the wire _prior_
// to finalizing in-cluster object. Use it at your own risk.
// (under wlock)
func (goi *getOI) coldStream(res *core.GetReaderResult, v *s3.Validators) error {
	var (
		t, lom = goi.t, goi.lom
		revert string
	)
	if goi.verchanged {
		revert = lom.GenFQN(fs.WorkCT, fs.WorkfileColdget)
		if err := lom.RenameMainTo(revert); err != nil {
			nlog.Errorln("failed to rename prev. version - proceeding anyway", lom.FQN, "=>", revert)
			revert = ""
		}
	}
	lmfh, err := lom.Create()
	if err != nil {
		cmn.CloseRemote(res.R, lom, 4, cos.ModAIS)
		goi._cleanup(revert, nil, nil, nil, err, "(fcreate)")
		return err
	}

	// read remote, write local, transmit --

	var (
		written   int64
		buf, slab = t.gmm.AllocSize(_txsize(res.Size))
		cksum     = cos.NewCksumHash(lom.CksumConf().Type)
		cw        = &cwriter{w: goi.w}
		mw        = cos.NewWriterMulti(cw, lmfh, cksum.H)
		whdr      = goi.w.Header()
	)

	// response header (same as warm GET)
	if v != nil {
		v.FillMissing(lom)
	}
	goi.setwhdr(whdr, nil /*cksum*/, res.Size, v)

	written, err = cos.CopyBuffer(mw, res.R, buf)
	cmn.CloseRemote(res.R, lom, 4, cos.ModAIS)

	if err != nil {
		if cw.err != nil && goi.isClientGone(cw.err) {
			goi.txerr = txerrClientGone // see target.getObject for disconnect accounting
		}
		goi._cleanup(revert, lmfh, buf, slab, err, "(rr/wl)")
		return cmn.ErrGetTxBenign
	}
	if written != res.Size {
		errTx := goi._txerr(nil, lom.FQN, written, res.Size, true /*committed*/)
		debug.AssertFunc(func() bool { return isErrGetTxSevere(errTx) }, errTx)
		goi._cleanup(revert, lmfh, buf, slab, errTx, "(rr/wl)")
		return errTx
	}

	if lom.IsFeatureSet(feat.FsyncPUT) {
		// fsync (flush)
		if err = lmfh.Sync(); err != nil {
			const act = "(fsync)"
			errTx := newErrGetTxSevere(err, lom, act)
			goi._cleanup(revert, lmfh, buf, slab, errTx, act)
			return errTx
		}
	}

	err = lmfh.Close()
	lmfh = nil
	if err != nil {
		const act = "(fclose)"
		errTx := newErrGetTxSevere(err, lom, act)
		goi._cleanup(revert, lmfh, buf, slab, errTx, act)
		return errTx
	}

	// lom (main replica)
	lom.SetSize(written)
	cksum.Finalize()
	lom.SetCksum(&cksum.Cksum)
	if lom.HasCopies() {
		if err := lom.DelAllCopies(); err != nil {
			nlog.Errorln(err)
		}
	}
	if err = lom.PersistMain(false /*isChunked*/); err != nil {
		const act = "(persist)"
		errTx := newErrGetTxSevere(err, lom, act)
		goi._cleanup(revert, lmfh, buf, slab, errTx, act)
		return errTx
	}

	slab.Free(buf)

	return goi._fini(revert, res.Size, written)
}
