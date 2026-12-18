// Package core provides core metadata and in-cluster API
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package core

import (
	"path/filepath"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/fs"
)

// the logical name stays in ObjName. only the main file's FQN is shortened.
// orig_fntl records the original full path whose hash names the file.

func (lom *LOM) IsFntl() bool { return lom.md.lid.haslmfl(lmflFntl) }

// return the name used to build local paths, including mirror and derived files
func (lom *LOM) diskName() string {
	if lom.origFQN != "" {
		return filepath.Base(lom.FQN)
	}
	return lom.ObjName
}

// preserve the on-disk basename when building a path on another mountpath
func (lom *LOM) MakePathFQN(mi *fs.Mountpath, ct string) string {
	return mi.MakePathFQN(lom.Bucket(), ct, lom.diskName())
}

// physical destination, including before the first create or finalize
func (lom *LOM) MainFQN() string {
	if lom.origFQN == "" && fs.IsFntl(lom.ObjName) {
		return lom.shortFQN()
	}
	return lom.FQN
}

// a missing logical parent (or a file in its place) can mask ENAMETOOLONG
func (lom *LOM) retryFntl(err error) bool {
	return lom.origFQN == "" && (cos.IsErrFntl(err) ||
		(fs.IsFntl(lom.ObjName) && (cos.IsNotExist(err) || cos.IsErrNotDir(err))))
}

func (lom *LOM) shortFQN() string {
	return lom.mi.MakePathFQN(lom.Bucket(), fs.ObjCT, fs.ShortenFntl(lom.FQN))
}

func (lom *LOM) fixupFntl() {
	if lom.origFQN == "" && fs.IsFntl(lom.ObjName) {
		lom.origFQN, lom.FQN = lom.FQN, lom.shortFQN()
	}
}

// custom metadata may have been replaced since create, load, or finalize
func (lom *LOM) persistFntl() {
	if value, _ := lom.GetCustomKey(cmn.OrigFntl); value != lom.origFQN {
		lom.SetCustomKey(cmn.OrigFntl, lom.origFQN)
	}
	lom.setlmfl(lmflFntl)
}

// resolve a walked .x name before using it for placement, locks, or callbacks
func (lom *LOM) initFntl() error {
	md, err := lom.lmfs(false)
	if err != nil {
		return err
	}
	ofqn, ok := md.GetCustomKey(cmn.OrigFntl)
	if !ok && !md.lid.haslmfl(lmflFntl) {
		return nil // literal .x name
	}
	var parsed fs.ParsedFQN
	if !ok || fs.ShortenFntl(ofqn) != lom.ObjName || parsed.Init(ofqn) != nil ||
		parsed.ContentType != fs.ObjCT || !fs.IsFntl(parsed.ObjName) || !parsed.Bck.Equal(lom.Bucket()) {
		return cmn.NewErrFntlUnresolved(lom.FQN)
	}
	uname := lom.bck.MakeUname(parsed.ObjName)
	mi, digest, err := fs.Hrw(uname)
	if err != nil {
		return err
	}
	lom.origFQN = ofqn
	lom.ObjName = parsed.ObjName
	lom.md.uname = cos.UnsafeSptr(uname)
	lom.digest = digest
	// the short name is the hash of the long FQN (`ofqn`, checked above):
	// HRW iff both the file and `ofqn` are on the HRW mountpath
	lom.setHRW(lom.mi.Path == mi.Path && parsed.Mountpath.Path == mi.Path)
	return nil
}

// a walked file marked FNTL whose original name could not be recovered
func (lom *LOM) IsLoadedUnresolvedFntl() bool {
	return lom.IsFntl() && lom.origFQN == ""
}
