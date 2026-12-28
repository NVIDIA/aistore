// Package xs contains most of the supported eXtended actions (xactions) with some
// exceptions that include certain storage services (mirror, EC) and extensions (downloader, lru).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"path/filepath"
	"strings"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
)

// common context and helper methods for object listing

type (
	lomVisitedCb func(lom *core.LOM)

	// context used to `list` objects in local filesystems
	walkInfo struct {
		smap         *meta.Smap
		msg          *apc.LsoMsg
		lomVisitedCb lomVisitedCb // A-flow: xact.Base.ObjsAdd (via xact.Base.LomAdd); R-flow: n/a
		custom       cos.StrKVs
		markerDir    string
		wanted       cos.BitFlags
	}
)

func isOK(status uint16) bool { return status == apc.LocOK }

// A-flow constructor
func newWalkInfo(msg *apc.LsoMsg, lomVisitedCb lomVisitedCb) (wi *walkInfo) {
	debug.Assert(lomVisitedCb != nil)
	wi = &walkInfo{
		smap:         core.T.Sowner().Get(),
		msg:          msg,
		lomVisitedCb: lomVisitedCb,
		wanted:       wanted(msg),
	}
	if msg.ContinuationToken != "" { // marker is always a filename
		wi.markerDir = filepath.Dir(msg.ContinuationToken)
		if wi.markerDir == "." {
			wi.markerDir = ""
		}
	}
	if msg.IsFlagSet(apc.LsDiff) {
		wi.custom = make(cos.StrKVs)
	}
	return
}

func (wi *walkInfo) lsmsg() *apc.LsoMsg { return wi.msg }

func (wi *walkInfo) processDir(fqn string) (*core.CT, error) {
	ct, err := core.NewCTFromFQN(fqn, nil)
	if err != nil {
		return nil, nil
	}

	if wi.msg.Prefix != "" && !cmn.DirHasOrIsPrefix(ct.ObjectName(), wi.msg.Prefix) {
		return nil, filepath.SkipDir
	}

	// e.g., when `markerDir` "b/c/d/" we skip directories "a/", "b/a/",
	// "b/b/" etc. but do not skip entire "b/" and "b/c/" since it is our
	// parent that we need to traverse ("b/" < "b/c/d/").
	if wi.markerDir != "" && ct.ObjectName() < wi.markerDir && !strings.HasPrefix(wi.markerDir, ct.ObjectName()) {
		return nil, filepath.SkipDir
	}

	return ct, nil
}

func (wi *walkInfo) match(objName string) bool {
	if wi.msg.Prefix != "" && !cmn.ObjHasPrefix(objName, wi.msg.Prefix) {
		return false
	}
	token := wi.msg.ContinuationToken
	if token == "" || !cmn.TokenGreaterEQ(token, objName) {
		return true
	}
	return wi.msg.IsFlagSet(apc.LsArchDir) && archAfter(objName, token)
}

// whether files of archive `archName` sort after `token` (token >= archName)
func archAfter(archName, token string) bool {
	l := len(archName)
	if len(token) <= l {
		return token == archName
	}
	return token[:l] == archName && token[l] <= '/'
}

// new entry to be added to the listed page (note: slow path)
func (wi *walkInfo) ls(lom *core.LOM, status uint16) (*cmn.LsoEnt, error) {
	en := &cmn.LsoEnt{Name: lom.ObjName, Flags: status | apc.EntryIsCached}

	if lom.IsChunked(true /*allow not loaded*/) {
		en.SetFlag(apc.EntryIsChunked)
	}

	if wi.msg.IsFlagSet(apc.LsDiff) {
		// may set en.custom and en.version
		if err := checkRemoteMD(lom, en); err != nil {
			return nil, err
		}
	}
	if wi.msg.IsFlagSet(apc.LsNameOnly) {
		return en, nil
	}

	// fill out even more of `en`
	wi.setWanted(en, lom)

	if wi.lomVisitedCb != nil {
		wi.lomVisitedCb(lom)
	}
	return en, nil
}

// NOTE: slow path if lom.Bck is remote
func checkRemoteMD(lom *core.LOM, en *cmn.LsoEnt) error {
	res := lom.CheckRemoteMD(false /*locked*/, false /*sync*/, nil /*origReq*/)

	switch {
	case res.Eq:
		debug.AssertNoErr(res.Err)
	case res.Err == nil:
		en.SetFlag(apc.EntryVerChanged)

		// expecting custom and version set
		debug.Assert(len(res.ObjAttrs.CustomMD) > 0)
		en.Custom = cmn.CustomMD2S(res.ObjAttrs.CustomMD)
		debug.Assert(res.ObjAttrs.Ver != nil)
		en.Version = *res.ObjAttrs.Ver
	case cmn.IsErrBucketLevel(res.Err):
		return res.Err
	case cos.IsNotExist(res.Err, res.ErrCode):
		en.SetFlag(apc.EntryVerRemoved)
	default:
		en.SetFlag(apc.EntryHeadFail)
	}
	return nil
}

// Performs a number of syscalls to load object metadata.
func (wi *walkInfo) callback(fqn string, de fs.DirEntry) (en *cmn.LsoEnt, err error) {
	if de.IsDir() {
		return
	}

	lom := core.AllocLOM("")
	en, err = wi._cb(lom, fqn)
	core.FreeLOM(lom)
	return en, err
}

func (wi *walkInfo) _cb(lom *core.LOM, fqn string) (*cmn.LsoEnt, error) {
	if err := lom.PreInit(fqn); err != nil {
		return nil, err
	}
	if !wi.match(lom.ObjName) {
		return nil, nil
	}
	if wi.msg.IsFlagSet(apc.LsInArchOnly) {
		if _, err := archive.Mime("", lom.ObjName); err != nil {
			return nil, nil
		}
	}
	if err := lom.PostInit(); err != nil {
		return nil, err
	}

	_, local, err := lom.HrwTarget(wi.smap)
	if err != nil {
		return nil, err
	}

	status := uint16(apc.LocOK)
	if !local {
		status = apc.LocMisplacedNode
	} else if !lom.IsHRW() {
		// preliminary - IsCopy below
		status = apc.LocMisplacedMountpath
	}

	// [shortcut]: name-only optimizes-out loading md (NOTE: won't show misplaced and copies)
	if wi.msg.IsFlagSet(apc.LsNameOnly) && !fs.IsShortFntl(lom.ObjName) && !fs.IsFntl(lom.ObjName) {
		if !isOK(status) {
			return nil, nil
		}
		return wi.ls(lom, status)
	}

	// load
	if err := lom.Load(isOK(status) /*cache it*/, false /*locked*/); err != nil {
		if cmn.IsErrBucketLevel(err) {
			return nil, err
		}
		if cmn.IsErrObjNought(err) || !isOK(status) {
			return nil, nil
		}
		return nil, err
	}
	if lom.IsLoadedUnresolvedFntl() {
		nlog.Warningln("x-list/walk: skipping", lom.Cname(), "[", cmn.NewErrFntlUnresolved(fqn), "]")
		return nil, nil
	}

	if lom.IsFntl() {
		// FIXME: revisit
		status = apc.LocOK
	}
	if local && lom.IsCopy() {
		// still may change below
		status = apc.LocIsCopy
	}
	if isOK(status) {
		return wi.ls(lom, status)
	}

	if !wi.msg.IsFlagSet(apc.LsMissing) {
		return nil, nil
	}

	// for every copy: check hrw mountpath location ("main replica")
	if local && status == apc.LocIsCopy {
		hlom := core.AllocLOM(lom.ObjName)
		if err := hlom.InitBck(lom.Bck()); err != nil {
			core.FreeLOM(hlom)
			return nil, err
		}
		debug.Assert(hlom.FQN != lom.FQN)
		err := hlom.Load(true /*cache it*/, false /*locked*/)
		core.FreeLOM(hlom)
		if err != nil {
			if cmn.IsErrBucketLevel(err) {
				return nil, err
			}
			status = apc.LocIsCopyMissingObj
		}
	}

	return wi.ls(lom, status)
}
