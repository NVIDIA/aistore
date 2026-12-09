// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"maps"
	"net/http"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/xact/xreg"

	jsoniter "github.com/json-iterator/go"
)

func errRemoteOnlyNBI(bck *meta.Bck) error {
	return cmn.NewErrUnsupp("create inventory for", bck.Cname("")+" (not a remote bucket)")
}

//
// proxy --------------------------------------------
//

func (p *proxy) bgetNBI(w http.ResponseWriter, r *http.Request, qbck *cmn.QueryBcks, msg *apc.ActMsg, dpq *dpq) {
	// bucket
	var bck *meta.Bck
	if qbck.IsBucket() {
		bck = meta.CloneBck((*cmn.Bck)(qbck))
		var err error
		bckArgs := allocBctx()
		{
			bckArgs.p = p
			bckArgs.w = w
			bckArgs.r = r
			bckArgs.msg = msg
			bckArgs.perms = apc.AceBckHEAD
			bckArgs.bck = bck
			bckArgs.dpq = dpq
			bckArgs.createAIS = false
		}
		bck, err = bckArgs.initAndTry()
		freeBctx(bckArgs)
		if err != nil {
			return
		}
	} else {
		// multiple buckets: same permission as list-buckets
		if err := p.checkAccess(w, r, nil, apc.AceListBuckets); err != nil {
			return
		}
		bck = (*meta.Bck)(qbck) // keep as is for subsequent bmd.Range()
	}

	// bcast
	args := allocBcArgs()
	amsg := p.newAmsg(msg, nil /*bmd*/)
	args.req = cmn.HreqArgs{
		Method: http.MethodGet,
		Path:   r.URL.Path,
		Body:   cos.MustMarshal(amsg),
		Header: http.Header{cos.HdrContentType: []string{cos.ContentJSON}},
	}
	args.req.Query = bck.AddToQuery(nil)
	results := p.bcastGroup(args)
	freeBcArgs(args)

	// merge results
	merged := make(apc.NBIInfoMap)
	for _, res := range results {
		if res.err != nil {
			err := res.toErr()
			freeBcastRes(results)
			p.writeErr(w, r, err)
			return
		}

		var infos apc.NBIInfoMap
		if err := jsoniter.Unmarshal(res.bytes, &infos); err != nil {
			freeBcastRes(results)
			p.writeErr(w, r, err)
			return
		}
		for k, info := range infos {
			existing, ok := merged[k]
			if !ok {
				merged[k] = info
				continue
			}
			existing.Size += info.Size
			existing.Ntotal += info.Ntotal
			existing.Chunks += info.Chunks

			switch {
			case info.Started == 0: // no metadata on this target
			case existing.Started == 0:
				existing.Prefix, existing.SmapVer, existing.Nat = info.Prefix, info.SmapVer, info.Nat
			default:
				debug.Assertf(existing.Prefix == info.Prefix, "nbi %q prefix mismatch: %q != %q", info.Name, existing.Prefix, info.Prefix)
			}
			if info.Started != 0 && (existing.Started == 0 || info.Started < existing.Started) {
				existing.Started = info.Started
			}
			if info.Finished > existing.Finished {
				existing.Finished = info.Finished
			}
		}
	}
	freeBcastRes(results)

	p.writeJSON(w, r, merged, msg.Action)
}

// currently, create/destroy inventory requires admin perm
func (p *proxy) destroyNBI(w http.ResponseWriter, r *http.Request, bck *meta.Bck, am actMsgRaw) {
	if name := am.msg.Name; name != "" {
		if err := cos.CheckAlphaPlus(name, "inventory name"); err != nil {
			p.writeErr(w, r, err)
			return
		}
	}
	if err := p.checkAccess(w, r, nil, apc.AceAdmin); err != nil {
		return
	}
	if p.forwardCP(w, r, am.msg, bck.Name) {
		return
	}
	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: r.Method, Path: r.URL.Path, Body: am.body}
	args.req.Query = bck.AddToQuery(nil)
	args.timeout = 2*cmn.Rom.MaxKeepalive() + cmn.Rom.CplaneOperation()
	results := p.bcastGroup(args)
	freeBcArgs(args)
	var (
		err, errNotFound error
		removed          bool
		nmiss            int
	)
	for _, res := range results {
		if res.err == nil {
			removed = true
			continue
		}
		e := res.toErr()
		if herr := cmn.AsErrHTTP(e); herr != nil && herr.TypeCode == tcodeNotFound {
			if errNotFound == nil {
				errNotFound = e
			}
			nmiss++
		} else if err == nil {
			err = e
		}
	}
	nres := len(results)
	freeBcastRes(results)
	switch {
	case nres == 0:
		smap := p.owner.smap.get()
		err = cmn.NewErrNoNodes(apc.Target, smap.CountTargets())
	case err == nil && !removed:
		err = errNotFound
	}

	if errP := p.pgcInvalidate(am.msg.Action, bck, am.msg.Name); err == nil {
		err = errP
	}
	if err != nil {
		if err == errNotFound {
			p.writeErr(w, r, err, http.StatusNotFound, Silent)
		} else {
			p.writeErr(w, r, err)
		}
		return
	}
	if nmiss > 0 {
		nlog.Warningln(am.msg.Action, "for bucket", bck.Cname(""), "[", am.msg.Name, "]:", nmiss, "of", nres, "targets had no part of the inventory")
	} else {
		nlog.Infoln(am.msg.Action, "for bucket", bck.Cname(""), "[", am.msg.Name, "]")
	}
}

//
// target ------------------------------------------------------
//

func (t *target) bgetNBI(w http.ResponseWriter, r *http.Request, qbck *cmn.QueryBcks, msg *actMsgExt, dpq *dpq) {
	// 1. specific bucket
	if qbck.IsBucket() {
		bck, err := t._resolveQbck(w, r, qbck, dpq.dontAddRemote)
		if err != nil {
			return
		}
		info, err := fs.CollectNBI(bck.Bucket())
		if err != nil {
			t.writeErr(w, r, err)
			return
		}
		if msg.Name == "" {
			t.writeJSON(w, r, info, msg.Action)
			return
		}

		// filter by inv-name
		for k, one := range info {
			if one.Name == msg.Name {
				info = apc.NBIInfoMap{k: one}
				t.writeJSON(w, r, info, msg.Action) // found
				return
			}
		}

		info = make(apc.NBIInfoMap) // not found
		t.writeJSON(w, r, info, msg.Action)
		return
	}

	// 2. all buckets matching qbck filter
	var (
		bmd      = t.owner.bmd.get()
		merged   apc.NBIInfoMap
		provider *string
		ns       *cmn.Ns
	)
	if qbck.Provider != "" {
		provider = &qbck.Provider
	}
	if !qbck.Ns.IsGlobal() {
		ns = &qbck.Ns
	}
	bmd.Range(provider, ns, func(bck *meta.Bck) bool {
		info, err := fs.CollectNBI(bck.Bucket())
		if err != nil || len(info) == 0 {
			return false
		}
		if merged == nil {
			merged = make(apc.NBIInfoMap)
		}
		if msg.Name == "" {
			maps.Copy(merged, info)
			return false
		}
		// filter by inv-name
		for k, one := range info {
			if one.Name == msg.Name {
				merged[k] = one
				break
			}
		}
		return false
	})
	if merged == nil {
		merged = make(apc.NBIInfoMap)
	}
	t.writeJSON(w, r, merged, msg.Action)
}

func (t *target) destroyNBI(w http.ResponseWriter, r *http.Request, bck *meta.Bck, msg *actMsgExt) {
	nlp := newBckNLP(bck)
	if !nlp.TryLock(cmn.Rom.MaxKeepalive()) {
		t.writeErr(w, r, cmn.NewErrBusy("bucket", bck.Cname("")))
		return
	}
	flt := xreg.Flt{Kind: apc.ActCreateNBI, Bck: bck}
	if entry := xreg.GetRunning(&flt); entry != nil {
		nlp.Unlock()
		t.writeErr(w, r, cmn.NewErrLimitedCoexistence(t.String(), entry.Get().String(), msg.Action, bck.Cname("")))
		return
	}
	err := rmNBI(msg.Action, bck, msg.Name /*invName*/)
	nlp.Unlock()
	if err != nil {
		if cos.IsNotExist(err) {
			t.writeErr(w, r, err, http.StatusNotFound, Silent)
		} else {
			t.writeErr(w, r, err)
		}
		return
	}
	nlog.Infoln(msg.Action, "for bucket", bck.Cname(""), "[", msg.Name, "]")
}

// remove all bucket inventories or the named one (one MaxKeepalive deadline for all w-locks)
func rmNBI(action string, bck *meta.Bck, invName string /*optional*/) error {
	nbis, err := fs.CollectNBI(bck.Bucket())
	if err != nil {
		return err
	}
	var (
		deadline = mono.NanoTime() + int64(cmn.Rom.MaxKeepalive())
		found    = invName == ""
	)
	for _, info := range nbis {
		if invName != "" && info.Name != invName {
			continue
		}
		found = true
		lom := &core.LOM{ObjName: bck.SysObjName(info.Name)}
		if err := lom.InitBck(meta.SysBckNBI()); err != nil {
			return err
		}
		if !lom.TryLockTimeout(true, time.Duration(deadline-mono.NanoTime())) {
			return cmn.NewErrBusy("inventory", lom.Cname(), "in use by list-objects")
		}
		err := lom.Load(false /*cache it*/, true /*locked*/)
		if err == nil {
			err = lom.RemoveObj()
		} else {
			lom.UncacheDel()
		}
		lom.Unlock(true)
		switch {
		case err == nil:
			nlog.Infoln(action, "removed inventory", info.Name, "for bucket", bck.Cname(""))
		case !cos.IsNotExist(err):
			nlog.Warningln(action, "inventory", info.Name, "for bucket", bck.Cname(""), "[", err, "]")
		}
	}
	if !found {
		// discovery skips manifests with unreadable NBI metadata
		found = hasNBI(bck, invName)
	}
	if err := fs.DestroyNBI(action, bck.Bucket(), invName); err != nil {
		return err
	}
	if !found {
		return cos.NewErrNotFoundFmt(nil, "inventory %q for bucket %s", invName, bck.Cname(""))
	}
	return nil
}

// check for a named manifest without reading its metadata
// - any error other than not-exist counts as present (no false 404)
func hasNBI(bck *meta.Bck, invName string) bool {
	debug.Assert(invName != "")
	sysBck, objName := meta.SysBckNBI().Bucket(), bck.SysObjName(invName)
	for _, mi := range fs.GetAvail() {
		if err := cos.Stat(mi.MakePathFQN(sysBck, fs.ObjCT, objName)); !cos.IsNotExist(err) {
			return true
		}
	}
	return false
}
