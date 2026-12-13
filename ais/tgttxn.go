// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ext/etl"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/nl"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"
	"github.com/NVIDIA/aistore/xact/xs"

	onexxh "github.com/OneOfOne/xxhash"
	jsoniter "github.com/json-iterator/go"
)

// Target-side 2PC ("/v1/txn") overview
//
// This source implements the target half of AIS 2-phase commit used for bucket-
// and cluster-wide control-plane operations (create/destroy bucket, set props,
// rename, copy/transform, EC encode, inventory, etc.).
//
// 1) Lifecycle
//   Begin2PC:
//     - Validate request and acquire any required bucket NLP lock(s)
//       (exclusive Lock or shared RLock; sometimes multiple buckets).
//     - Create a txn object and call t.txns.begin(txn, nlps...).
//       IMPORTANT: after txns.begin succeeds, txns owns the locks and is solely
//       responsible for unlocking them via txns.term()/txns.wait()/GC abort.
//       Pre-begin failures (e.g., xreg.Renew* error) must unlock locally.
//   Commit2PC:
//     - Locate txn via t.txns.find(TxnUUID).
//     - Either:
//       (a) wait for metasync convergence: t.txns.wait(txn, netwTO, hostTO)
//           which blocks until commitAfter rendezvous marks txn as done;
//           wait() calls txns.term(..., Commit|Abort) internally,
//           releasing NLP locks; OR
//       (b) do not wait: explicitly call t.txns.term(TxnUUID, Commit2PC)
//           (release locks immediately at commit time).
//     - Start the long-running xaction (if any) after the transaction is closed.
//       NLP locks are intended to protect 2PC coordination / metadata convergence,
//       not to be held for the entire duration of the xaction.
//   Abort2PC:
//     - Always call t.txns.term(TxnUUID, Abort2PC). This unlocks NLP locks and,
//       for some txn types, additionally signals the associated xaction via TxnAbort.
//
// 2) Locking model
//   - Bucket NLP locks protect the 2PC coordination window only:
//       * metadata validation
//       * metasync convergence
//       * commit decision
//   - NLP locks are NOT held for the duration of the resulting xaction.
//     Long-running work (copy, EC encode, inventory, etc.) is protected by
//     xaction-level coexistence rules (xreg.LimitedCoexistence), not by NLP.
//
// 3) Cleanup
//   - the main `txnHandler` performs "cleanup on error" (actTxnCleanup)
//     only when the current request handler returns an error.
//     On success, txnHandler returns immediately, so successful actions MUST
//     close their transaction explicitly (term) or via wait().
//   - If Begin2PC passed NLP locks into txns.begin, and Commit2PC neither calls
//     txns.wait() nor txns.term(), the txn stays in txns.m and bucket NLP lock(s)
//     remain held until GC aborts the orphan. This can block subsequent operations
//     (e.g., eviction/destroy that needs an exclusive lock) and cause timeouts.
//   - Housekeeper GC may eventually abort and unlock orphaned txns, but relying on
//     it is incorrect: it is a safety net, not the normal completion path.

const actTxnCleanup = "cleanup" // in addition to (apc.Begin2PC, ...)

// context structure to gather all (or most) of the relevant state in one place
// (compare with txnCln)
type txnSrv struct {
	t          *target
	msg        *actMsgExt
	bck        *meta.Bck // aka bckFrom
	bckTo      *meta.Bck
	query      url.Values
	uuid       string
	phase      string
	senderName string
	senderID   string
	timeout    struct {
		netw time.Duration
		host time.Duration
	}
}

// TODO: return xaction ID (xid) where applicable

// verb /v1/txn
func (t *target) txnHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		cmn.WriteErr405(w, r, http.MethodPost)
		return
	}
	msg, err := t.readAisMsg(w, r)
	if err != nil {
		return
	}
	xactRecord := xact.Table[msg.Action]
	onlyPrimary := xactRecord.Metasync
	if !t.ensureIntraControl(w, r, nil /*smap*/, onlyPrimary) {
		return
	}
	apiItems, err := t.parseURL(w, r, apc.URLPathTxn.L, 0, true)
	if err != nil {
		return
	}

	var bucket, phase string
	switch len(apiItems) {
	case 1: // Global transaction.
		phase = apiItems[0]
	case 2: // Bucket-based transaction.
		bucket, phase = apiItems[0], apiItems[1]
	default:
		t.writeErrURL(w, r)
		return
	}

	if err := apc.Validate2PC(phase); err != nil {
		debug.AssertNoErr(err)
		t.writeErr(w, r, err)
		return
	}

	c := &txnSrv{t: t, msg: msg, phase: phase}
	if err := c.init(r, bucket); err != nil {
		t.writeErr(w, r, err)
		return
	}

	var xid string
	switch msg.Action {
	case apc.ActCreateBck, apc.ActAddRemoteBck:
		err = t.createBucket(c)
	case apc.ActMakeNCopies:
		xid, err = t.makeNCopies(c)
	case apc.ActSetBprops, apc.ActResetBprops:
		xid, err = t.setBprops(c)
	case apc.ActMoveBck:
		xid, err = t.renameBucket(c)
	case apc.ActCopyBck, apc.ActETLBck:
		// TODO: remove redundant unmarshal and validateETL calls in both begin and commit phases.
		// In the commit phase, messages should already be validated and ready for use.
		var (
			tcbmsg    = &apc.TCBMsg{}
			disableDM bool
		)
		if err := cos.MorphMarshal(c.msg.Value, tcbmsg); err != nil {
			t.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, t.si, msg.Action, c.msg.Value, err)
			return
		}
		if msg.Action == apc.ActETLBck {
			if disableDM, err = isDisableDM(tcbmsg); err != nil {
				t.writeErr(w, r, err, http.StatusNotFound)
				return
			}
		}
		xid, err = t.tcb(c, tcbmsg, disableDM)
	case apc.ActCopyObjects, apc.ActETLObjects:
		var (
			tcomsg    = &cmn.TCOMsg{}
			disableDM bool
		)
		if err := cos.MorphMarshal(c.msg.Value, tcomsg); err != nil {
			t.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, t.si, msg.Action, c.msg.Value, err)
			return
		}
		if msg.Action == apc.ActETLObjects {
			if disableDM, err = isDisableDM(&tcomsg.TCBMsg); err != nil {
				t.writeErr(w, r, err, http.StatusNotFound)
				return
			}
		}
		xid, err = t.tcobjs(c, tcomsg, disableDM)
	case apc.ActECEncode:
		xid, err = t.ecEncode(c)
	case apc.ActArchive:
		xid, err = t.createArchMultiObj(c)
	case apc.ActStartMaintenance, apc.ActStopMaintenance, apc.ActDecommissionNode, apc.ActShutdownNode:
		err = t.checkRebCoexistence(c)
	case apc.ActDestroyBck, apc.ActEvictRemoteBck:
		err = t.destroyBucket(c)
	case apc.ActPromote:
		hdr := w.Header()
		xid, err = t.promote(c, hdr)
	case apc.ActCreateNBI:
		xid, err = t.createNBI(c)
	case apc.ActETLInline:
		hdr := w.Header()
		xid, err = t.initETL(c, hdr)
	default:
		t.writeErrAct(w, r, msg.Action)
	}
	if err == nil {
		if xid != "" {
			w.Header().Set(apc.HdrXactionID, xid)
		}
		return // ---------------------->
	}

	// cleanup on error
	t.txns.term(c.uuid, actTxnCleanup)

	if cmn.IsErrCapExceeded(err) {
		cs := t.oos(cmn.GCO.Get())
		t.writeErrStatusf(w, r, http.StatusInsufficientStorage, "%s: %v", cs.String(), err)
	} else {
		t.writeErr(w, r, err)
	}
}

//
// createBucket
//

func (t *target) createBucket(c *txnSrv) error {
	switch c.phase {
	case apc.Begin2PC:
		txn := newTxnCreateBucket(c)
		if err := t.txns.begin(txn); err != nil {
			return err
		}
		if c.msg.Action == apc.ActCreateBck && c.bck.IsRemote() {
			if c.msg.Value != nil {
				if err := cos.MorphMarshal(c.msg.Value, &c.bck.Props); err != nil {
					return fmt.Errorf(cmn.FmtErrMorphUnmarshal, t, c.msg.Action, c.msg.Value, err)
				}
			}
			if _, err := t.Backend(c.bck).CreateBucket(c.bck); err != nil {
				return err
			}
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := t._commitCreateDestroy(c); err != nil {
			return err
		}
	}
	return nil
}

func (t *target) _commitCreateDestroy(c *txnSrv) (err error) {
	txn, err := t.txns.find(c.uuid)
	if err != nil {
		return err
	}
	// wait for newBMD w/timeout
	if err = t.txns.wait(txn, c.timeout.netw, c.timeout.host); err != nil {
		err = cmn.NewErrFailedTo(t, "commit", txn, err)
	}

	// start and immdiately finish xaction with a singular purpose:
	// to have a record in xreg (via `ais show job`): name and timestamp only
	// (compare with httpbckdelete/ActEvictRemoteBck)
	if c.msg.Action == apc.ActEvictRemoteBck {
		xid := c.uuid
		debug.AssertFunc(func() bool { return strings.HasPrefix(xid, xact.PrefixEvictRemoveID) }, xid)
		_ = xreg.RenewEvictDelete(xid, apc.ActEvictRemoteBck, c.bck, nil)
	}

	return err
}

//
// makeNCopies
//

func (t *target) makeNCopies(c *txnSrv) (string, error) {
	switch c.phase {
	case apc.Begin2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		curCopies, newCopies, err := t.validateMakeNCopies(c.bck, c.msg)
		if err != nil {
			return "", err
		}
		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return "", err
		}
		nlp := newBckNLP(c.bck)
		if !nlp.TryLock(c.timeout.netw / 2) {
			return "", cmn.NewErrBusy("bucket", c.bck.Cname(""))
		}
		txn := newTxnMakeNCopies(c, curCopies, newCopies)
		if err := t.txns.begin(txn, nlp); err != nil {
			return "", err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		copies, err := _parseNCopies(c.msg.Value)
		debug.AssertNoErr(err)
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return "", err
		}
		txnMnc := txn.(*txnMakeNCopies)
		debug.Assert(txnMnc.newCopies == copies)

		// wait for newBMD w/timeout
		if err = t.txns.wait(txn, c.timeout.netw, c.timeout.host); err != nil {
			return "", cmn.NewErrFailedTo(t, "commit", txn, err)
		}

		// do the work in xaction
		rns := xreg.RenewBckMakeNCopies(c.bck, c.uuid, "mnc-actmnc", int(copies))
		if rns.Err != nil {
			return "", fmt.Errorf("%s %s: %v", t, txn, rns.Err)
		}
		xctn := rns.Entry.Get()
		flt := xreg.Flt{Kind: apc.ActPutCopies, Bck: c.bck}
		xreg.DoAbort(&flt, errors.New("make-n-copies"))
		c.addNotif(xctn) // notify upon completion
		xact.GoRunW(xctn)

		return xctn.ID(), nil
	}
	return "", nil
}

func (t *target) validateMakeNCopies(bck *meta.Bck, msg *actMsgExt) (curCopies, newCopies int64, err error) {
	curCopies = bck.Props.Mirror.Copies
	newCopies, err = _parseNCopies(msg.Value)
	if err == nil {
		err = fs.ValidateNCopies(t.si.Name(), int(newCopies))
	}
	// (consider adding "force" option similar to CopyBckMsg.Force)
	if err == nil {
		err = xreg.LimitedCoexistence(t.si, bck, msg.Action)
	}
	if err != nil {
		return
	}
	// don't allow increasing num-copies when used cap is above high wm (let alone OOS)
	if bck.Props.Mirror.Copies < newCopies {
		cs := fs.Cap()
		err = cs.Err()
	}
	return
}

//
// setBprops
//

func (t *target) setBprops(c *txnSrv) (string, error) {
	switch c.phase {
	case apc.Begin2PC:
		nlp := newBckNLP(c.bck)
		if !nlp.TryLock(c.timeout.netw / 2) {
			return "", cmn.NewErrBusy("bucket", c.bck.Cname(""))
		}

		if err := c.bck.Init(t.owner.bmd); err != nil {
			nlp.Unlock()
			return "", err
		}
		var (
			nprops *cmn.Bprops
			err    error
		)
		if nprops, err = t.validateNprops(c.bck, c.msg); err != nil {
			nlp.Unlock()
			return "", err
		}
		if nprops.Chunks.NeedsRechunk(&c.bck.Props.Chunks) {
			// TODO: prepare and register rechunk here (as TCB does), store it on txnSetBucketProps,
			// and abort it with the transaction. Commit currently creates the xaction after BMD becomes
			// authoritative, so a failure can leave updated props without a queryable job.
			if err := t.checkRechunk(c.bck); err != nil {
				nlp.Unlock()
				return "", err
			}
		}
		txn := newTxnSetBucketProps(c, nprops)
		if err := t.txns.begin(txn, nlp); err != nil {
			return "", err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		var xid string
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return "", err
		}
		txnSetBprops := txn.(*txnSetBucketProps)
		bprops, nprops := txnSetBprops.bprops, txnSetBprops.nprops
		// wait for newBMD w/timeout
		if err = t.txns.wait(txn, c.timeout.netw, c.timeout.host); err != nil {
			return "", cmn.NewErrFailedTo(t, "commit", txn, err)
		}
		// re-init: new BMD may have arrived after the above (rechunk, re-mirror, and re-EC start with c.bck.Props)
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		if _reMirror(bprops, nprops) {
			n := int(nprops.Mirror.Copies)
			rns := xreg.RenewBckMakeNCopies(c.bck, c.uuid, "mnc-setprops", n)
			if rns.Err != nil {
				return "", fmt.Errorf("%s %s: %v", t, txn, rns.Err)
			}
			xctn := rns.Entry.Get()
			flt := xreg.Flt{Kind: apc.ActPutCopies, Bck: c.bck}
			xreg.DoAbort(&flt, errors.New("re-mirror"))
			c.addNotif(xctn) // notify upon completion
			xact.GoRunW(xctn)
			xid = xctn.ID()
		}
		if _, reec := _reEC(bprops, nprops, c.bck, nil /*smap*/); reec {
			flt := xreg.Flt{Kind: apc.ActECEncode, Bck: c.bck}
			xreg.DoAbort(&flt, errors.New("re-ec"))

			// checkAndRecover always false (compare w/ ecEncode below)
			rns := xreg.RenewECEncode(c.bck, c.uuid, apc.Commit2PC, false /*check & recover missing/corrupted*/)
			if rns.Err != nil {
				return "", rns.Err
			}
			xctn := rns.Entry.Get()
			c.addNotif(xctn) // ditto
			xact.GoRunW(xctn)

			if xid == "" {
				xid = xctn.ID()
			} else {
				xid = "" // not supporting multiple..
			}
		}
		if nprops.Chunks.NeedsRechunk(&bprops.Chunks) {
			// (unlikely)
			if c.bck.Props.Chunks.ChunkedFrom() != nprops.Chunks.ChunkedFrom() {
				return "", cmn.NewErrBusy(apc.ActRechunk, c.bck.Cname(""), "chunking threshold changed after commit")
			}
			return t.runRechunk(c.uuid, c.bck, &apc.RechunkMsg{ContinueOnError: true, MonolithicOnly: true})
		}
		return xid, nil
	}
	return "", nil
}

func (t *target) validateNprops(bck *meta.Bck, msg *actMsgExt) (nprops *cmn.Bprops, err error) {
	var (
		body = cos.MustMarshal(msg.Value)
		cs   = fs.Cap()
	)
	nprops = &cmn.Bprops{}
	if err = jsoniter.Unmarshal(body, nprops); err != nil {
		err = fmt.Errorf(cmn.FmtErrUnmarshal, t, "new bucket props", cos.BHead(body), err)
		return
	}
	err = cs.Err()
	if nprops.Mirror.Enabled {
		mpathCount := fs.NumAvail()
		if int(nprops.Mirror.Copies) > mpathCount {
			err = fmt.Errorf(fmtErrInsuffMpaths1, t, mpathCount, bck, nprops.Mirror.Copies)
			return
		}
		if nprops.Mirror.Copies < bck.Props.Mirror.Copies {
			err = nil
		}
	}
	if !nprops.EC.Enabled && bck.Props.EC.Enabled {
		err = nil
	}
	if nprops.LRU.Enabled && !bck.Props.LRU.Enabled {
		err = nil
	}
	return
}

//
// renameBucket
//

func (t *target) renameBucket(c *txnSrv) (string, error) {
	switch c.phase {
	case apc.Begin2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		bckFrom, bckTo := c.bck, c.bckTo
		if err := t.validateBckRenTxn(bckFrom, bckTo, c.msg); err != nil {
			return "", err
		}
		nlpFrom := newBckNLP(bckFrom)
		nlpTo := newBckNLP(bckTo)
		if !nlpFrom.TryLock(c.timeout.netw / 4) {
			return "", cmn.NewErrBusy("bucket", bckFrom.Cname(""))
		}
		if !nlpTo.TryLock(c.timeout.netw / 4) {
			nlpFrom.Unlock()
			return "", cmn.NewErrBusy("bucket", bckTo.Cname(""))
		}
		rns := xreg.RenewBckRename(bckFrom, bckTo, c.uuid, apc.Begin2PC)
		if rns.Err != nil {
			nlpFrom.Unlock()
			nlpTo.Unlock()
			return "", rns.Err
		}
		xctn := rns.Entry.Get()
		xbmv, ok := xctn.(*xs.BckRename)
		debug.Assert(ok)
		txn := newTxnRenameBucket(c, xbmv)
		if err := t.txns.begin(txn, nlpFrom, nlpTo); err != nil {
			nlpFrom.Unlock()
			nlpTo.Unlock()
			return "", err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return "", err
		}
		txnRenB := txn.(*txnRenameBucket)
		// wait for newBMD w/timeout
		if err = t.txns.wait(txn, c.timeout.netw, c.timeout.host); err != nil {
			return "", cmn.NewErrFailedTo(t, "commit", txn, err)
		}

		custom := txnRenB.xbmv.Args()
		if custom.Phase != apc.Begin2PC {
			err = fmt.Errorf("%s: %s is already running", t, txnRenB.xbmv) // never here
			nlog.Errorln(err)
			return "", err
		}
		custom.Phase = apc.Commit2PC

		rns := xreg.RenewBckRename(txnRenB.xbmv.Args().BckFrom, txnRenB.xbmv.Args().BckTo, c.uuid, apc.Commit2PC)
		if rns.Err != nil {
			nlog.Errorf("%s: %s %v", t, txn, rns.Err)
			return "", rns.Err // must not happen at commit time
		}
		xctn := rns.Entry.Get()
		debug.AssertFunc(func() bool { return xctn.ID() == txnRenB.xbmv.ID() })

		c.addNotif(xctn) // notify upon completion
		xact.GoRunW(xctn)
		return xctn.ID(), nil
	}
	return "", nil
}

func (t *target) validateBckRenTxn(bckFrom, bckTo *meta.Bck, msg *actMsgExt) error {
	cs := fs.Cap()
	if err := cs.Err(); err != nil {
		return err
	}
	if err := xreg.LimitedCoexistence(t.si, bckFrom, msg.Action, bckTo); err != nil {
		return err
	}
	bmd := t.owner.bmd.get()
	if _, present := bmd.Get(bckFrom); !present {
		return cmn.NewErrAisBckNotFound(bckFrom.Bucket())
	}
	if _, present := bmd.Get(bckTo); present {
		return cmn.NewErrBckAlreadyExists(bckTo.Bucket())
	}
	avail := fs.GetAvail()
	for _, mi := range avail {
		path := mi.MakePathCT(bckTo.Bucket(), fs.ObjCT)
		if err := cos.Stat(path); err != nil {
			if !cos.IsNotExist(err) {
				return err
			}
			continue
		}
		if names, empty, err := fs.IsDirEmpty(path); err != nil {
			return err
		} else if !empty {
			return fmt.Errorf("directory %q already exists and is not empty (%v...)", path, names)
		}
	}
	return nil
}

// common for both bucket copy and bucket transform - does the heavy lifting
func (t *target) tcb(c *txnSrv, msg *apc.TCBMsg, disableDM bool) (string, error) {
	switch c.phase {
	case apc.Begin2PC:
		var (
			bckTo   = c.bckTo
			bckFrom = c.bck // from
		)
		if err := bckFrom.Init(t.owner.bmd); err != nil {
			return "", err
		}
		// destination does not have to exist but must have a valid name
		if err := bckTo.Init(t.owner.bmd); err != nil {
			if err = bckTo.Validate(); err != nil {
				return "", err
			}
		}
		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return "", err
		}
		if err := xreg.LimitedCoexistence(t.si, bckFrom, c.msg.Action); err != nil {
			if !msg.Force {
				return "", err
			}
			nlog.Errorf("%s: %v - %q is \"forced\", proceeding anyway", t, err, c.msg.Action)
		}
		bmd := t.owner.bmd.get()
		if _, present := bmd.Get(bckFrom); !present {
			return "", cmn.NewErrAisBckNotFound(bckFrom.Bucket())
		}
		if err := t._tcbBegin(c, msg, disableDM); err != nil {
			return "", err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return "", err
		}
		txnTcb := txn.(*txnTCB)

		if c.query.Get(apc.QparamWaitMetasync) != "" {
			if err = t.txns.wait(txn, c.timeout.netw, c.timeout.host); err != nil {
				txnTcb.xtcb.TxnAbort(err)
				return "", cmn.NewErrFailedTo(t, "commit", txn, err)
			}
		} else {
			t.txns.term(c.uuid, apc.Commit2PC)
		}

		custom := txnTcb.xtcb.Args()
		if custom.Phase != apc.Begin2PC {
			err = fmt.Errorf("%s: %s is already running", t, txnTcb) // never here
			nlog.Errorln(err)
			return "", err
		}
		custom.Phase = apc.Commit2PC
		rns := xreg.RenewTCB(c.uuid, c.msg.Action /*kind*/, txnTcb.xtcb.Args())
		if rns.Err != nil {
			if !cmn.IsErrXactUsePrev(rns.Err) {
				txnTcb.xtcb.TxnAbort(rns.Err)
				nlog.Errorf("%s: %s %v", t, txn, rns.Err)
			}
			return "", rns.Err
		}
		xctn := rns.Entry.Get()
		xid := xctn.ID()
		debug.AssertFunc(func() bool { return xid == txnTcb.xtcb.ID() })
		c.addNotif(xctn) // notify upon completion
		xact.GoRunW(xctn)
		return xid, nil
	}
	return "", nil
}

func (t *target) _tcbBegin(c *txnSrv, msg *apc.TCBMsg, disableDM bool) error {
	var (
		bckTo, bckFrom = c.bckTo, c.bck
		nlpFrom        = newBckNLP(bckFrom)
		nlpTo          core.NLP
	)
	if !nlpFrom.TryRLock(c.timeout.netw / 4) {
		return cmn.NewErrBusy("bucket", bckFrom.Cname(""))
	}
	if !msg.DryRun && !bckFrom.Equal(bckTo, true /*same BID*/, true) {
		nlpTo = newBckNLP(bckTo)
		if !nlpTo.TryLock(c.timeout.netw / 4) {
			nlpFrom.Unlock()
			return cmn.NewErrBusy("bucket", bckTo.Cname(""))
		}
	}
	custom := &xreg.TCBArgs{
		Phase:     apc.Begin2PC,
		BckFrom:   bckFrom,
		BckTo:     bckTo,
		Msg:       msg,
		DisableDM: disableDM, // for now, disable data mover only if the ETL doesn't support direct PUT
	}
	rns := xreg.RenewTCB(c.uuid, c.msg.Action /*kind*/, custom)
	if err := rns.Err; err != nil {
		nlog.Errorf("%s: %q %+v %v", t, c.uuid, msg, rns.Err)
		nlpFrom.Unlock()
		if nlpTo != nil {
			nlpTo.Unlock()
		}
		return err
	}

	var (
		xctn = rns.Entry.Get()
		xtcb = xctn.(*xs.XactTCB)
		txn  = newTxnTCB(c, xtcb)
		nlps = []core.NLP{nlpFrom}
	)
	if nlpTo != nil {
		nlps = append(nlps, nlpTo)
	}
	return t.txns.begin(txn, nlps...)
}

// Two IDs:
// - TxnUUID: transaction (txn) ID
// - xid: xaction ID (will have "tco-" prefix)
func (t *target) tcobjs(c *txnSrv, msg *cmn.TCOMsg, disableDM bool) (xid string, _ error) {
	switch c.phase {
	case apc.Begin2PC:
		var (
			bckTo   = c.bckTo
			bckFrom = c.bck // from
		)
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return xid, err
		}
		// validate
		if err := bckTo.Validate(); err != nil {
			return xid, err
		}
		if err := bckFrom.Validate(); err != nil {
			return xid, err
		}
		if err := xact.ValidateNumWorkers(msg.NumWorkers); err != nil {
			return xid, err
		}
		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return xid, err
		}
		if err := xreg.LimitedCoexistence(t.si, bckFrom, c.msg.Action); err != nil {
			return xid, err
		}
		bmd := t.owner.bmd.get()
		if _, present := bmd.Get(bckFrom); !present {
			return xid, cmn.NewErrAisBckNotFound(bckFrom.Bucket())
		}
		ptime, err := c.ptime()
		if err != nil {
			return xid, err
		}
		// begin
		custom := &xreg.TCOArgs{BckFrom: bckFrom, BckTo: bckTo, Msg: &msg.TCOMsg, DisableDM: disableDM}
		rns := xreg.RenewTCObjs(c.msg.Action /*kind*/, custom, ptime)
		if rns.Err != nil {
			nlog.Errorf("%s: %q %+v %v", t, c.uuid, c.msg, rns.Err)
			return xid, rns.Err
		}
		xctn := rns.Entry.Get()
		xid = xctn.ID()

		if rns.IsNew() {
			xact.GoRunW(xctn)
		}
		xtco := xctn.(*xs.XactTCO)

		debug.Assert(msg.TxnUUID == "" || msg.TxnUUID == c.uuid) // (ref050724)
		msg.TxnUUID = c.uuid
		txn := newTxnTCObjs(c, bckFrom, xtco, msg)
		if err := t.txns.begin(txn); err != nil {
			return xid, err
		}
		if err := xtco.BeginMsg(msg); err != nil {
			t.txns.term(c.uuid, apc.Abort2PC)
			return xid, err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return xid, err
		}
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return xid, err
		}
		txnTco := txn.(*txnTCObjs)
		var done bool
		if c.query.Get(apc.QparamWaitMetasync) != "" {
			if err = t.txns.wait(txn, c.timeout.netw, c.timeout.host); err != nil {
				return "", cmn.NewErrFailedTo(t, "commit", txn, err)
			}
			done = true
		}

		txnTco.xtco.ContMsg(txnTco.msg)
		xid = txnTco.xtco.ID()
		if !done {
			t.txns.term(c.uuid, apc.Commit2PC)
		}
	}
	return xid, nil
}

//
// ecEncode
//

func (t *target) ecEncode(c *txnSrv) (string, error) {
	switch c.phase {
	case apc.Begin2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		if err := t.validateECEncode(c.bck, c.msg); err != nil {
			return "", err
		}
		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return "", err
		}
		nlp := newBckNLP(c.bck)

		if !nlp.TryLock(c.timeout.netw / 4) {
			return "", cmn.NewErrBusy("bucket", c.bck.Cname(""))
		}
		txn := newTxnECEncode(c, c.bck)
		if err := t.txns.begin(txn, nlp); err != nil {
			return "", err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return "", err
		}
		// wait for newBMD w/timeout
		if err = t.txns.wait(txn, c.timeout.netw, c.timeout.host); err != nil {
			return "", cmn.NewErrFailedTo(t, "commit", txn, err)
		}
		checkAndRecover := c.msg.Name == apc.ActEcRecover
		rns := xreg.RenewECEncode(c.bck, c.uuid, apc.Commit2PC, checkAndRecover /*missing/corrupted slices, etc.*/)
		if rns.Err != nil {
			nlog.Errorf("%s: %s %v", t, txn, rns.Err)
			return "", rns.Err
		}
		xctn := rns.Entry.Get()
		c.addNotif(xctn) // notify upon completion
		xact.GoRunW(xctn)

		return xctn.ID(), rns.Err
	}
	return "", nil
}

func (t *target) validateECEncode(bck *meta.Bck, msg *actMsgExt) error {
	cs := fs.Cap()
	if err := cs.Err(); err != nil {
		return err
	}
	return xreg.LimitedCoexistence(t.si, bck, msg.Action)
}

//
// createArchMultiObj
//

func (t *target) createArchMultiObj(c *txnSrv) (string /*xaction uuid*/, error) {
	var xid string
	switch c.phase {
	case apc.Begin2PC:
		var (
			bckTo   = c.bckTo
			bckFrom = c.bck
		)
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return xid, err
		}
		if err := bckTo.Validate(); err != nil {
			return xid, err
		}
		if !bckFrom.Equal(bckTo, false /*same BID*/, false) {
			if err := bckFrom.Validate(); err != nil {
				return xid, err
			}
		}
		archMsg := &cmn.ArchiveBckMsg{}
		if err := cos.MorphMarshal(c.msg.Value, archMsg); err != nil {
			return xid, fmt.Errorf(cmn.FmtErrMorphUnmarshal, t, c.msg.Action, c.msg.Value, err)
		}
		mime, err := archive.Mime(archMsg.Mime, archMsg.ArchName)
		if err != nil {
			return xid, err
		}
		archMsg.Mime = mime // set it for xarch

		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return xid, err
		}

		ptime, err := c.ptime()
		if err != nil {
			return xid, err
		}

		rns := xreg.RenewPutArchive(bckFrom, bckTo, ptime)
		if rns.Err != nil {
			nlog.Errorf("%s: %q %+v %v", t, c.uuid, archMsg, rns.Err)
			return xid, rns.Err
		}
		xctn := rns.Entry.Get()
		xid = xctn.ID()

		if rns.IsNew() {
			xact.GoRunW(xctn)
		}

		xarch := xctn.(*xs.XactArch)
		// finalize the message and begin local transaction
		archMsg.TxnUUID = c.uuid
		archMsg.FromBckName = bckFrom.Name
		archlom := core.AllocLOM(archMsg.ArchName)
		if err := xarch.BeginMsg(archMsg, archlom); err != nil {
			core.FreeLOM(archlom)
			xarch.TxnAbort(c.uuid, err)
			return "", err
		}
		txn := newTxnArchMultiObj(c, bckFrom, xarch, archMsg)
		if err := t.txns.begin(txn); err != nil {
			return xid, err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return xid, err
		}
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return xid, err
		}
		txnArch := txn.(*txnArchMultiObj)
		txnArch.xarch.DoMsg(txnArch.msg)
		xid = txnArch.xarch.ID()
		t.txns.term(c.uuid, apc.Commit2PC)
	}
	return xid, nil
}

//
// distributed preflight before a node lifecycle action triggers global rebalance
//

func (t *target) checkRebCoexistence(c *txnSrv) error {
	if c.phase != apc.Begin2PC {
		return fmt.Errorf("%s: expecting begin phase, got %q", t, c.phase)
	}
	return xreg.LimitedCoexistence(t.si, nil, c.msg.Action)
}

//
// destroy ais:// bucket | _completely_ evict remote bucket
//

func (t *target) destroyBucket(c *txnSrv) error {
	switch c.phase {
	case apc.Begin2PC:
		nlp := newBckNLP(c.bck)
		if !nlp.TryLock(c.timeout.netw / 2) {
			return cmn.NewErrBusy("bucket", c.bck.Cname(""))
		}
		txn := newTxnBckBase(c.bck)
		txn.fillFromCtx(c)
		if err := t.txns.begin(txn, nlp); err != nil {
			return err
		}
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := t._commitCreateDestroy(c); err != nil {
			return err
		}
	}
	return nil
}

//
// promote: files to objects
//

func (t *target) promote(c *txnSrv, hdr http.Header) (string, error) {
	switch c.phase {
	case apc.Begin2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return "", err
		}
		prmMsg := &apc.PromoteArgs{}
		if err := cos.MorphMarshal(c.msg.Value, prmMsg); err != nil {
			err = fmt.Errorf(cmn.FmtErrMorphUnmarshal, t, c.msg.Action, c.msg.Value, err)
			return "", err
		}
		srcFQN, err := apc.ValidatePromote(c.msg.Name, prmMsg)
		if err != nil {
			return "", err
		}
		prmMsg.SrcFQN = srcFQN
		srcRoot, err := os.OpenRoot(apc.PromoteRoot)
		if err != nil {
			return "", fmt.Errorf("%s: cannot open promote root %q: %w", t, apc.PromoteRoot, err)
		}
		defer srcRoot.Close()
		finfo, err := fs.StatNoSymlinks(srcRoot, srcFQN)
		if err != nil {
			return "", err
		}
		if !finfo.IsDir() {
			if !finfo.Mode().IsRegular() {
				return "", apc.NewErrInvalidPromoteSource(srcFQN, "not a regular file")
			}
			txn := newTxnPromote(c, prmMsg, []string{srcFQN}, "" /*dirFQN*/, 1)
			if err := t.txns.begin(txn); err != nil {
				return "", err
			}
			hdr.Set(apc.HdrPromoteNamesNum, "1")
			return "", nil
		}

		// directory
		fqns, totalN, cksumVal, err := prmScan(prmMsg, srcRoot)
		if err != nil {
			return "", err
		}
		if totalN == 0 {
			return "", fmt.Errorf("%s: directory %q is empty", t, srcFQN)
		}
		txn := newTxnPromote(c, prmMsg, fqns, srcFQN /*dir*/, totalN)
		if err := t.txns.begin(txn); err != nil {
			return "", err
		}
		hdr.Set(apc.HdrPromoteNamesHash, cksumVal)
		hdr.Set(apc.HdrPromoteNamesNum, strconv.Itoa(totalN))
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	case apc.Commit2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return "", err
		}
		txnPrm, ok := txn.(*txnPromote)
		debug.Assert(ok)
		defer t.txns.term(c.uuid, apc.Commit2PC)

		if txnPrm.totalN == 0 {
			nlog.Infof("%s: nothing to do (%s)", t, txnPrm)
			return "", nil
		}
		// set by controlling proxy upon collecting and comparing all the begin-phase results
		txnPrm.fshare = c.query.Get(apc.QparamConfirmFshare) != ""

		// promote synchronously wo/ xaction;
		// (set by proxy to eliminate any ambiguity vis-a-vis `promoteNumSync` special)
		if noXact := c.query.Get(apc.QparamActNoXact) != ""; noXact {
			nlog.Infof("%s: promote synchronously %s", t, txnPrm)
			err := t.prmNumFiles(c, txnPrm, txnPrm.fshare)
			return "", err
		}

		rns := xreg.RenewPromote(c.uuid, c.bck, txnPrm.msg)
		if rns.Err != nil {
			nlog.Errorf("%s: %s %v", t, txnPrm, rns.Err)
			return "", rns.Err
		}
		xprm := rns.Entry.Get().(*xs.XactDirPromote)
		xprm.SetFshare(txnPrm.fshare)
		txnPrm.xprm = xprm

		c.addNotif(xprm) // upon completion
		xact.GoRunW(xprm)
		return xprm.ID(), nil
	}
	return "", nil
}

// scan and, optionally, auto-detect file-share
func prmScan(prmMsg *apc.PromoteArgs, srcRoot *os.Root) (fqns []string, totalN int, _ string, err error) {
	var (
		cksum      *cos.CksumHash
		autoDetect = !prmMsg.SrcIsNotFshare || !cmn.Rom.Features().IsSet(feat.DontAutoDetectFshare)
	)
	cb := func(fqn string, de fs.DirEntry) error {
		if de.IsDir() {
			return nil
		}
		if len(fqns) == 0 {
			fqns = make([]string, 0, promoteNumSync)
		}
		if len(fqns) < promoteNumSync {
			fqns = append(fqns, fqn)
		}
		totalN++
		if autoDetect {
			cksum.H.Write([]byte(fqn))
		}
		return nil
	}
	if autoDetect {
		cksum = cos.NewCksumHash(cos.ChecksumCesXxh)
	}
	err = fs.WalkRoot(srcRoot, prmMsg.SrcFQN, prmMsg.Recursive, cb)

	if err != nil || totalN == 0 || !autoDetect {
		return fqns, totalN, "", err
	}

	cksum.Finalize()
	return fqns, totalN, cksum.Value(), nil
}

// synchronously wo/ xaction
func (t *target) prmNumFiles(c *txnSrv, txnPrm *txnPromote, confirmedFshare bool) error {
	srcRoot, err := os.OpenRoot(apc.PromoteRoot)
	if err != nil {
		return err
	}
	defer srcRoot.Close()
	smap := t.owner.smap.Get()
	config := cmn.GCO.Get()
	ubuf := c.bck.MakeUname("", true /*with extra cap*/)
	for _, fqn := range txnPrm.fqns {
		objName, err := xs.PrmObjName(fqn, txnPrm.dirFQN, txnPrm.msg.ObjName)
		if err != nil {
			return err
		}
		// file share == true: promote only the part of the txnPrm.fqns that "lands" locally
		if confirmedFshare {
			uname := append(ubuf, objName...) //nolint:gocritic // reusing ubuf - intentionally not assigning
			si, err := smap.HrwObjHash2T(c.bck, onexxh.Checksum64S(uname, cos.MLCG32))
			if err != nil {
				return err
			}
			if si.ID() != t.SID() {
				continue
			}
		}
		params := core.PromoteParams{
			Bck:     c.bck,
			Config:  config,
			SrcRoot: srcRoot,
			PromoteArgs: apc.PromoteArgs{
				SrcFQN:       fqn,
				ObjName:      objName,
				OverwriteDst: txnPrm.msg.OverwriteDst,
				DeleteSrc:    txnPrm.msg.DeleteSrc,
			},
		}
		if _, err := t.Promote(&params); err != nil {
			return err
		}
	}
	return nil
}

//
// create bucket inventory
//

func (t *target) createNBI(c *txnSrv) (string, error) {
	switch c.phase {
	case apc.Begin2PC:
		if err := c.bck.Init(t.owner.bmd); err != nil {
			return "", err
		}
		if !c.bck.IsRemote() {
			return "", errRemoteOnlyNBI(c.bck)
		}

		// only one (create-inventory, bucket) at a time
		flt := xreg.Flt{Kind: apc.ActCreateNBI, Bck: c.bck}
		entry := xreg.GetRunning(&flt)
		if entry != nil {
			return "", cmn.NewErrLimitedCoexistence(t.String(), entry.Get().String(), apc.ActCreateNBI, c.bck.Cname(""))
		}

		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return "", err
		}

		// control msg
		cimsg := &apc.CreateNBIMsg{}
		if err := cos.MorphMarshal(c.msg.Value, cimsg); err != nil {
			return "", fmt.Errorf(cmn.FmtErrMorphUnmarshal, t, c.msg.Action, c.msg.Value, err)
		}
		if err := cimsg.SetValidate(); err != nil {
			return "", err
		}

		if cimsg.Name != "" {
			if err := cos.CheckAlphaPlus(cimsg.Name, "inventory name"); err != nil {
				return "", err
			}
		} else {
			cimsg.Name = c.uuid
		}
		cimsg.LsoMsg.NormalizeNameSizeDflt()

		// rlock the bucket for 2pc duration
		nlp := newBckNLP(c.bck)
		if !nlp.TryRLock(c.timeout.netw / 2) {
			return "", cmn.NewErrBusy("bucket", c.bck.Cname(""))
		}

		// NOTE 4.3 limitation: single inventory per bucket
		nbis, errN := fs.CollectNBI(c.bck.Bucket())
		if errN != nil {
			nlp.Unlock()
			nlog.Errorln("failed to collect bucket inventories:", errN)
			return "", errN
		}
		if len(nbis) > 0 && !cimsg.Force {
			const (
				hint = "(only one inventory per bucket is supported, use CLI '--force' or 'CreateNBIMsg.Force' to override)"
			)
			nlp.Unlock()
			return "", fmt.Errorf("inventory for bucket %s already exists: %v\n%s", c.bck.Cname(""), nbis.Names(), hint)
		}

		// xaction early (DM)
		rns := xreg.RenewNBI(c.bck, c.uuid, cimsg)
		if rns.Err != nil {
			nlp.Unlock()
			nlog.Errorf("%s: create %s inventory %q: %v", t, c.bck.Cname(""), cimsg.Name, rns.Err)
			return "", rns.Err
		}
		xinv := rns.Entry.Get().(*xs.XactNBI)

		txn := newTxnCreateNBI(c, cimsg, xinv)
		if err := t.txns.begin(txn, nlp); err != nil {
			xinv.Abort(err)
			return "", err
		}
	case apc.Abort2PC:
		txn, err := t.txns.find(c.uuid)
		if err == nil {
			txnInv := txn.(*txnCreateNBI)
			if xinv := txnInv.xinv; xinv != nil && xinv.ID() == c.uuid {
				xinv.Abort(nil)
			}
			t.txns.term(c.uuid, apc.Abort2PC)
		}
	case apc.Commit2PC:
		txn, err := t.txns.find(c.uuid)
		if err != nil {
			return "", err
		}
		txnInv, ok := txn.(*txnCreateNBI)
		debug.Assert(ok)

		if cmn.Rom.V(4, cos.ModAIS) {
			nlog.Infof("%s: create-inventory %s name=%q prefix=%q props=%q", t, c.bck.Cname(""), txnInv.msg.Name, txnInv.msg.Prefix, txnInv.msg.Props)
		}

		// remove existing inventories
		// TODO: a partial commit failure mixes the old and new inventory
		if txnInv.msg.Force {
			if err := rmNBI(c.msg.Action, c.bck, "" /*all*/); err != nil {
				txnInv.xinv.Abort(err)
				return "", cmn.NewErrFailedTo(t, "commit", txnInv, err) // (txnHandler cleanup)
			}
		}

		t.txns.term(c.uuid, apc.Commit2PC)

		c.addNotif(txnInv.xinv) // notify upon completion
		xact.GoRunW(txnInv.xinv)
		return c.uuid, nil
	}
	return "", nil
}

/////////
// ETL
/////////

func (t *target) initETL(c *txnSrv, hdr http.Header) (string, error) {
	var (
		initMsg etl.InitMsg
		comm    etl.Communicator
		xid     string
		err     error
	)

	if initMsg, err = etl.UnmarshalInitMsg(cos.MustMarshal(c.msg.Value)); err != nil {
		return "", err
	}

	debug.Assert(initMsg != nil)

	switch c.phase {
	case apc.Begin2PC:
		txn := newTxnETLInit(c, initMsg)
		if err := t.txns.begin(txn); err != nil {
			return "", err
		}

		cs := fs.Cap()
		if err := cs.Err(); err != nil {
			return "", err
		}

		xetl, podInfo, err := etl.Init(initMsg, c.uuid, c.msg.Name /*secret*/)
		if err != nil {
			return "", err
		}
		c.addNotif(xetl) // setup proxy notification for aborting on runtime error (captured by pod watcher)

		hdr.Set(apc.HdrETLPodInfo, cos.MustMarshalToString(podInfo)) // respond with the pod info

		return xetl.ID(), err
	case apc.Commit2PC:
		comm, err = etl.GetCommunicator(initMsg.Name())
		if err != nil {
			return "", err
		}

		xid = comm.Xact().ID()
		t.txns.term(c.uuid, apc.Commit2PC)
	case apc.Abort2PC:
		t.txns.term(c.uuid, apc.Abort2PC)
	}

	return xid, nil
}

func isDisableDM(msg *apc.TCBMsg) (bool, error) {
	// ensure the communicator is active, and determine whether to disable data mover based on the ETL's init message
	initMsg, err := etl.GetInitMsg(msg.Transform.Name)
	if err != nil {
		return false, err
	}
	return initMsg.IsDirectPut(), nil
}

////////////
// txnSrv //
////////////

func (c *txnSrv) init(r *http.Request, bucket string) (err error) {
	c.senderName = r.Header.Get(apc.HdrSenderName)
	c.senderID = r.Header.Get(apc.HdrSenderID)

	query := r.URL.Query()
	if bucket != "" {
		if c.bck, err = newBckFromQ(bucket, query, nil); err != nil {
			return err
		}
	}
	c.bckTo, err = newBckFromQuname(query, false /*required*/)
	if err != nil {
		return err
	}

	// latency = (network) +- (clock drift)
	if c.phase == apc.Begin2PC {
		if ptime := query.Get(apc.QparamUnixTime); ptime != "" {
			now := time.Now().UnixNano()
			dur := ptLatency(now, ptime, r.Header.Get(apc.HdrSenderIsPrimary))
			lim := int64(cmn.Rom.CplaneOperation()) >> 1
			if dur > lim || dur < -lim {
				nlog.Errorf("Warning: clock drift %s <-> %s(self) = %v, txn %s[%s]",
					c.senderName, c.t, time.Duration(dur), c.msg.Action, c.msg.UUID)
			}
		}
	}

	c.uuid = c.msg.UUID
	if c.uuid == "" {
		return nil
	}

	var d int64
	if tout := query.Get(apc.QparamNetwTimeout); tout != "" {
		d, err = s2UnixNano(tout)
		debug.AssertNoErr(err)
		c.timeout.netw = time.Duration(d)
	}
	if tout := query.Get(apc.QparamHostTimeout); tout != "" {
		d, err = s2UnixNano(tout)
		debug.AssertNoErr(err)
		c.timeout.host = time.Duration(d)
	}
	c.query = query // operation-specific values, if any
	return err
}

// the proxy's ptime (QparamUnixTime) is same value for all targets in one bcast
// tco and archive derive their xid from it (see xreg.GenBEID)
// NOTE: txnCln.bcast always sets it (except Abort2PC) - missing or bad value is a bug
func (c *txnSrv) ptime() (uint64, error) {
	s := c.query.Get(apc.QparamUnixTime)
	if s == "" {
		return 0, fmt.Errorf("missing %q", apc.QparamUnixTime)
	}
	ns, err := s2UnixNano(s)
	if err != nil {
		return 0, fmt.Errorf("invalid %q %q: %v", apc.QparamUnixTime, s, err)
	}
	if ns <= 0 {
		return 0, fmt.Errorf("invalid %q %q: non-positive", apc.QparamUnixTime, s)
	}
	return uint64(ns), nil
}

func (c *txnSrv) addNotif(xctn core.Xact) {
	dsts, ok := c.query[apc.QparamNotifyMe]
	if !ok {
		return
	}
	xctn.AddNotif(&xact.NotifXact{
		Base: nl.Base{When: core.UponTerm, Dsts: dsts, F: c.t.notifyTerm},
		Xact: xctn,
	})
}
