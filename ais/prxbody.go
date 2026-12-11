// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"net/http"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"

	jsoniter "github.com/json-iterator/go"
)

// proxy: read control request bodies
// - public network: limit (cmn.MaxCtrlBodySize, cmn.MaxLargeCtrlBodySize); 413 on overflow
// - intra-cluster: not limited
// - see also: limitRelayBody (prxrev)

// limit public control requests; intra-cluster requests are trusted
func (p *proxy) limitPubBody(w http.ResponseWriter, r *http.Request, maxSize int64) error {
	if r.ContentLength >= 0 && r.ContentLength <= maxSize {
		return nil
	}
	if !reqIsPub(r) {
		return nil
	}
	if err := cmn.LimitCtrlBody(w, r, maxSize); err != nil {
		p.writeErr(w, r, err)
		return err
	}
	return nil
}

// read a control body before decoding; jsoniter does not preserve reader errors
// - maxSize: public network only
func (p *proxy) readCtrlBody(w http.ResponseWriter, r *http.Request, maxSize int64) ([]byte, error) {
	if err := p.limitPubBody(w, r, maxSize); err != nil {
		return nil, err
	}
	var (
		body []byte
		err  error
	)
	if reqIsIntraCtrl(r) {
		body, err = cmn.ReadBytesIntra(r) // (e.g., cluster metadata)
	} else {
		body, err = cmn.ReadBytes(r)
	}
	if err != nil {
		p.writeErr(w, r, err)
	}
	return body, err
}

func (p *proxy) readCtrlJSON(w http.ResponseWriter, r *http.Request, out any, maxSize int64) error {
	body, err := p.readCtrlBody(w, r, maxSize)
	if err != nil {
		return err
	}
	if err := jsoniter.Unmarshal(body, out); err != nil {
		return cmn.WriteErrJSON(w, r, out, err)
	}
	return nil
}

func (p *proxy) readCtrlMsg(w http.ResponseWriter, r *http.Request, maxSize int64) (msg *apc.ActMsg, err error) {
	if !reqIsPub(r) {
		return p.readActionMsg(w, r)
	}
	msg = &apc.ActMsg{}
	err = p.readCtrlJSON(w, r, msg, maxSize)
	return
}

// (compare w/ readCtrlMsg)
func (p *proxy) readCtrlMsgRaw(w http.ResponseWriter, r *http.Request, maxSize int64) (am actMsgRaw, err error) {
	am.body, err = p.readCtrlBody(w, r, maxSize)
	if err != nil {
		return am, err
	}
	am.msg = &apc.ActMsg{}
	if err = jsoniter.Unmarshal(am.body, am.msg); err != nil {
		return am, cmn.WriteErrJSON(w, r, am.msg, err)
	}
	return am, nil
}
