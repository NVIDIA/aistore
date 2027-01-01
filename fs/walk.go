// Package fs provides mountpath and FQN abstractions and methods to resolve/map stored content
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs

import (
	"errors"
	iofs "io/fs"
	"path/filepath"
	"strings"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"

	"github.com/karrick/godirwalk"
)

const (
	// Determines the threshold of error count which will result in halting
	// the walking operation.
	errThreshold = 1000

	// Determines the buffer size of the mpath worker queue.
	mpathQueueSize = 100
)

type (
	DirEntry interface {
		IsDir() bool
	}

	walkFunc func(fqn string, de DirEntry) error

	WalkOpts struct {
		Mi          *Mountpath
		Callback    walkFunc
		Bck         cmn.Bck
		Dir         string
		Prefix      string // sorted walk: match object names; use a trailing slash to walk a directory directly
		CTs         []string
		Sorted      bool // Ignored when using stdlib implementation (always sorted).
		IncludeDirs bool // When true, directories are sent to workCh (for heap sorting) along with files.
	}

	errCallbackWrapper struct {
		counter atomic.Int64 // (soft errors)
	}

	walkDirWrapper struct {
		ucb func(string, DirEntry) error // user-provided callback
		dir string                       // root pathname
		errCallbackWrapper
	}

	walker interface {
		walk(fqn []string, opts *WalkOpts) error
		mpathChildren(opts *WalkOpts) ([]string, error)
	}
)

// NOTE:
// ErrWalkStopped is a control-flow sentinel used to halt walking.
// Must not be wrapped (compare by `==`) and must not escape fs.walk().
var ErrWalkStopped = errors.New("fs.walk stopped")

// /////////////////////////////////
// HARDCODED TO GODIRWALK IMPLEMENTATION FOR BETTER MEMORY EFFICIENCY (15-30%)
// TO SWITCH TO STANDARD LIBRARY VERSION:
// REPLACE WITH: var useWalker walker = &stdlib{}
// IN wd.wcb() REPLACE PathErrToAction and godirwalk.Halt
// WITH PathWalkError and err
// /////////////////////////////////
var useWalker walker = &godir{}

func Walk(opts *WalkOpts) error {
	fqns, err := resolveFQNs(opts)
	if err != nil {
		return err
	}
	return useWalker.walk(fqns, opts)
}

// walk the entire bucket (opts.Bck, opts.CTs) and visit only:
// - directories on the way to (or under) `prefix`, and the files therein;
// - root-level shortened (FNTL) names - callers must check those after resolving the original name
// (compare w/ sorted WalkOpts.Prefix that matches on-disk names only)
func WalkPrefix(opts *WalkOpts, prefix string) error {
	if prefix == "" {
		return Walk(opts)
	}
	debug.Assert(opts.Prefix == "" && opts.Bck.Name != "" && len(opts.CTs) > 0)
	var (
		bdirs   = make([]string, len(opts.CTs))
		pfxs    = make([]string, len(opts.CTs))
		scoped  = *opts
		visitCb = opts.Callback
	)
	for i, ct := range opts.CTs {
		bdirs[i] = opts.Mi.MakePathCT(&opts.Bck, ct)
		pfxs[i] = bdirs[i] + string(filepath.Separator) + prefix // (not filepath.Join: keep trailing '/')
	}
	scoped.Callback = func(fqn string, de DirEntry) error {
		for i, bdir := range bdirs {
			if !strings.HasPrefix(fqn, bdir) {
				continue
			}
			if de.IsDir() {
				if !cmn.DirHasOrIsPrefix(fqn, pfxs[i]) {
					return filepath.SkipDir
				}
			} else if !strings.HasPrefix(fqn, pfxs[i]) && !IsShortFntl(fqn[len(bdir)+1:]) {
				return nil
			}
			break
		}
		return visitCb(fqn, de)
	}
	return Walk(&scoped)
}

func resolveFQNs(opts *WalkOpts) (fqns []string, err error) {
	switch {
	case opts.Dir != "":
		debug.Assert(opts.Prefix == "")
		fqns = append(fqns, opts.Dir)
	case opts.Bck.Name != "":
		debug.Assert(len(opts.CTs) > 0)
		// one bucket
		for _, ct := range opts.CTs {
			bdir := opts.Mi.MakePathCT(&opts.Bck, ct)
			if opts.Prefix != "" {
				fqns = append(fqns, _join(bdir, opts.Prefix))
			} else {
				fqns = append(fqns, bdir)
			}
		}
	default: // all buckets
		debug.Assert(len(opts.CTs) > 0)
		fqns, err = allMpathCTpaths(opts)
	}
	return
}

func _join(bdir, prefix string) string {
	// a trailing slash selects a directory; otherwise match the last component in its parent
	dir, _ := filepath.Split(prefix)
	if dir != "" {
		return bdir + cos.PathSeparator + dir
	}
	return bdir
}

func allMpathCTpaths(opts *WalkOpts) (fqns []string, err error) {
	children, erc := useWalker.mpathChildren(opts)
	if erc != nil {
		return nil, erc
	}
	if len(opts.CTs) > 1 {
		fqns = make([]string, 0, len(children)*len(opts.CTs))
	} else {
		fqns = children[:0] // optimization to reuse previously allocated slice
	}
	bck := opts.Bck
	for _, child := range children {
		bck.Name = child
		if err := bck.ValidateName(); err != nil {
			continue
		}
		for _, ct := range opts.CTs {
			bdir := opts.Mi.MakePathCT(&bck, ct)
			if opts.Prefix != "" {
				fqns = append(fqns, _join(bdir, opts.Prefix))
			} else {
				fqns = append(fqns, bdir)
			}
		}
	}
	return
}

func AllMpathBcks(opts *WalkOpts) (bcks []cmn.Bck, err error) {
	children, erc := useWalker.mpathChildren(opts)
	if erc != nil {
		return nil, erc
	}
	bck := opts.Bck
	for _, child := range children {
		bck.Name = child
		if err := bck.ValidateName(); err != nil {
			continue
		}
		bcks = append(bcks, bck)
	}
	return
}

////////////////////
// WalkDir & walkDirWrapper - non-recursive walk
////////////////////

// NOTE: using Go filepath.WalkDir
// pros: lexical deterministic order; cons: reads the entire directory
func WalkDir(dir string, ucb func(string, DirEntry) error) error {
	wd := &walkDirWrapper{dir: dir, ucb: ucb}
	return filepath.WalkDir(dir, wd.wcb)
}

// wraps around user callback to implement default error handling and skipping.
func (wd *walkDirWrapper) wcb(path string, de iofs.DirEntry, err error) error {
	if err != nil {
		// Walk and WalkDir share the same error-processing logic
		// IF USING THE STANDARD LIBRARY: REPLACE WITH PathWalkError AND err
		if path != wd.dir && wd.PathErrToAction(path, err) != godirwalk.Halt {
			err = nil
		}
		return err
	}
	if de.IsDir() && path != wd.dir {
		return filepath.SkipDir
	}
	if !de.Type().IsRegular() {
		return nil
	}
	// user callback
	return wd.ucb(path, de)
}
