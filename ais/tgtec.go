// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/ec"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/xact/xreg"
)

func (t *target) ecHandler(w http.ResponseWriter, r *http.Request) {
	smap := t.owner.smap.get()
	if !t.ensureIntraControl(w, r, smap, false /* from primary */) {
		return
	}
	switch r.Method {
	case http.MethodGet:
		t.httpecget(w, r)
	case http.MethodPost:
		t.httpecpost(w, r, smap)
	default:
		cmn.WriteErr405(w, r, http.MethodPost, http.MethodGet)
	}
}

func (t *target) httpecget(w http.ResponseWriter, r *http.Request) {
	apireq := apiReqAlloc(3, apc.URLPathEC.L, false)
	apireq.bckIdx = 1
	if err := t.parseReq(w, r, apireq); err != nil {
		apiReqFree(apireq)
		return
	}
	switch apireq.items[0] {
	case ec.URLMeta:
		t.sendECMetafile(w, r, apireq.bck, apireq.items[2])
	default:
		t.writeErrURL(w, r)
	}
	apiReqFree(apireq)
}

// Returns a CT's metadata.
func (t *target) sendECMetafile(w http.ResponseWriter, r *http.Request, bck *meta.Bck, objName string) {
	if err := bck.Init(t.owner.bmd); err != nil {
		if !cmn.IsErrRemoteBckNotFound(err) { // is ais
			t.writeErr(w, r, err, 0, Silent)
			return
		}
	}
	md, err := ec.ObjectMetadata(bck, objName)
	if cos.IsNotExist(err) && fs.IsFntl(objName) {
		q := r.URL.Query()
		if key := q.Get(apc.QparamECLegacyBase); key != "" {
			gen, _ := strconv.ParseInt(q.Get(apc.QparamECGeneration), 10, 64)
			md, err = ec.LegacyMetadata(bck, objName, key, gen, r.Header.Get(apc.HdrSenderID))
		}
	}
	if err != nil {
		if cos.IsNotExist(err) {
			t.writeErr(w, r, err, http.StatusNotFound, Silent)
		} else {
			t.writeErr(w, r, err, http.StatusInternalServerError, Silent)
		}
		return
	}
	b := md.NewPack()
	w.Header().Set(cos.HdrContentLength, strconv.Itoa(len(b)))
	w.Write(b)
}

func (t *target) httpecpost(w http.ResponseWriter, r *http.Request, smap *smapX) {
	const (
		hknameEC = apc.ActCloseEC + hk.NameSuffix
	)
	items, err := t.parseURL(w, r, apc.URLPathEC.L, 1, false)
	if err != nil {
		return
	}
	action := items[0]
	switch action {
	case apc.ActEcRecover:
		query := r.URL.Query()
		objName := query.Get(apc.QparamECObject)
		if objName == "" {
			err := fmt.Errorf("%s: invalid ec-recover request: object name's empty", t)
			t.writeErr(w, r, err)
			return
		}

		lom := core.AllocLOM(objName)
		bck, err := newBckFromQuname(query, true)
		if err != nil {
			core.FreeLOM(lom)
			err := fmt.Errorf("%s: %v", t, err) // (unlikely)
			t.writeErr(w, r, err)
			return
		}
		if err := lom.InitBck(bck); err != nil {
			core.FreeLOM(lom)
			err := fmt.Errorf("%s: %w", t, err)
			t.writeErr(w, r, err)
			return
		}

		uuid := query.Get(apc.QparamUUID)
		xctn, errN := xreg.GetXact(uuid)
		switch {
		case errN != nil || xctn == nil:
			// [TODO]
			// - to be used to recover individual objects and assorted (ranges, lists of) objects
			// - requires API & CLI
			// - remove warning when done
			nlog.Warningf("%s[%s] not running - proceeding to ec-recover %s anyway..", t, apc.ActECEncode, uuid, lom)

			err := ec.ECM.Recover(lom)
			cname := lom.Cname()
			core.FreeLOM(lom)
			if err != nil {
				t.writeErr(w, r, cmn.NewErrFailedTo(t, "EC-recover", cname, err))
			}
		case !xctn.IsDone() && !xctn.IsAborted():
			xbenc, ok := xctn.(*ec.XactBckEncode)
			debug.Func(func() { debug.Assert(ok, xctn.String()) })

			// async, via j.workCh
			xbenc.RecvRecover(lom)
		default:
			nlog.Errorln(xctn.Name(), "already finished - dropping", lom.Cname())
			core.FreeLOM(lom)
		}

	case apc.ActOpenEC:
		hk.UnregIf(hknameEC, closeEc) // just in case, a no-op most of the time
		ec.ECM.EndClosePending()
		ec.ECM.OpenStreams(false /*with refc*/)
	case apc.ActCloseEC:
		if !t.ensureIntraControl(w, r, smap, true /* from primary */) {
			return
		}
		if ec.ECM.IsActive() {
			t.writeErr(w, r, errors.New("EC is active - not closing"))
			return
		}
		if ec.ECM.BeginClosePending() {
			nlog.Infoln(t.String(), "hk-postpone", action)
			hk.Reg(hknameEC, closeEc, ec.IdleStreamsTimeout)
		}
	default:
		t.writeErr(w, r, errActEc(action))
	}
}

// self-reschedule until CloseStreams _or_ hk.UnregIf (above) - whatever comes first
func closeEc(now int64) time.Duration {
	switch {
	case ec.ECM.IsActive():
		nlog.Warningln("hk-cb: EC is active - rescheduling")
		return ec.IdleStreamsTimeout

	case ec.ECM.IdleTime(now) < ec.IdleStreamsTimeout:
		nlog.Warningln("hk-cb: EC was recently active - rescheduling")
		return ec.IdleStreamsTimeout

	default:
		if !ec.ECM.CloseStreams(false) {
			nlog.Warningln("hk-cb: EC close=>active race - rescheduling")
			return ec.IdleStreamsTimeout
		}
		ec.ECM.EndClosePending()
		return hk.UnregInterval
	}
}

func errActEc(act string) error {
	return fmt.Errorf(fmtErrInvaldAction, act, []string{apc.ActOpenEC, apc.ActCloseEC})
}

func (t *target) ECRestoreReq(ct *core.CT, tsi *meta.Snode, uuid string) error {
	q := ct.Bck().NewQuery()
	ct.Bck().AddUnameToQuery(q, apc.QparamBckTo)
	q.Set(apc.QparamECObject, ct.ObjectName())
	q.Set(apc.QparamUUID, uuid)
	cargs := allocCargs()
	{
		cargs.si = tsi
		cargs.req = cmn.HreqArgs{
			Method: http.MethodPost,
			Base:   tsi.URL(cmn.NetIntraControl),
			Path:   apc.URLPathEC.Join(apc.ActEcRecover),
			Query:  q,
		}
	}
	res := t.call(cargs, t.owner.smap.get())
	freeCargs(cargs)
	err := res.toErr()
	freeCR(res)
	return err
}
