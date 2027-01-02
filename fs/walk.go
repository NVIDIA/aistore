// Package fs provides mountpath and FQN abstractions and methods to resolve/map stored content
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2027 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	iofs "io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/memsys"

	"github.com/karrick/godirwalk"
)

// Walk traverses one mountpath
// - sorted walks feed WalkBck's merge in object name order ("a.json" before "a/x")
//   for list-objects and downloader. LPI uses WalkSorted on a single root.
//   WalkOpts.Prefix "a/b" also matches "a/b-1". use "a/b/" to walk the directory directly.
// - unsorted walks serve rebalance, resilver, cleanup, LRU and bucket joggers.
//   WalkPrefix starts at the bucket root to include shortened (FNTL) names.
//   callers must recheck the prefix after resolving the original object name.
//
// Walk callbacks
// - visit directories before their children. FQN and DirEntry must remain valid
//   after the callback returns (WalkBck queues both).
// - return filepath.SkipDir on a directory to prune its subtree, on a file to skip
//   the remaining siblings (used by rebalance).
// - return ErrWalkStopped unwrapped for a clean stop.
// - object-level errors are soft up to errThreshold. bucket-level errors halt the current traversal.

const errThreshold = 1000 // soft errors per walk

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
		Sorted      bool // walk in object name order
		IncludeDirs bool // include directories in the heap merge (WalkBck)
	}

	walker struct {
		cb     walkFunc
		sorted bool
		walkErrors
		walkBuffers
	}

	walkErrors struct {
		count int
	}
)

// stop Walk without returning an error (compare by equality, never wrap)
var ErrWalkStopped = errors.New("fs.walk stopped")

func Walk(opts *WalkOpts) error {
	fqns, err := resolveFQNs(opts)
	if err != nil {
		return err
	}
	w := walker{cb: opts.Callback, sorted: opts.Sorted}
	defer w.free()
	_, prefix := filepath.Split(opts.Prefix)
	for _, fqn := range fqns {
		root := filepath.Clean(fqn)
		var err1 error
		if w.sorted && prefix != "" {
			// skip the parent itself, including for non-recursive listings
			err1 = w.walkDir(root, prefix, 0)
		} else {
			err1 = w.walkRoot(root, opts.Prefix)
		}
		if err1 == nil || cos.IsNotExist(err1) {
			continue
		}
		if cmn.IsErrMpathNotFound(err1) {
			nlog.Errorln(err1) // mountpath is getting detached or disabled
			continue
		}
		if err1 == ErrWalkStopped {
			break
		}
		if cmn.IsErrAborted(err1) {
			// preserve an earlier failure
			if err == nil {
				err = err1
			}
			continue
		}
		if err1 != context.Canceled && !cmn.IsErrObjNought(err1) {
			nlog.Errorln(err1)
		}
		err = err1
	}
	return err
}

// callbacks run serially within a walk
func (we *walkErrors) skip(err error) bool {
	switch {
	case err == ErrWalkStopped, cmn.IsErrBucketLevel(err), we.count > errThreshold:
		return false
	case cmn.IsErrObjLevel(err):
		we.count++
		return true
	default:
		return false
	}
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

func (w *walker) walkRoot(root, prefix string) error {
	fi, err := os.Lstat(root)
	if err != nil {
		if prefix != "" && cos.IsErrNotDir(err) {
			return nil // e.g. prefix "a/b/" and object "a" on this mountpath
		}
		return err
	}
	if !fi.IsDir() {
		return errWalkRoot(root, prefix)
	}
	return w.visit(root, true, 0)
}

func (w *walker) visit(fqn string, isDir bool, depth int) error {
	if isDir {
		err := w.cb(fqn, os.ModeDir)
		if err == nil {
			return w.walkDir(fqn, "", depth)
		}
		if err == filepath.SkipDir || w.skip(err) {
			return nil
		}
		return err
	}
	err := w.cb(fqn, os.FileMode(0))
	if err != nil && err != filepath.SkipDir && w.skip(err) {
		return nil
	}
	return err
}

// unsorted walks visit entries as they are read. sorted walks first collect the
// names, appending '/' to directories so ordinary string sorting gives object order.
func (w *walker) walkDir(parent, prefix string, depth int) error {
	names, err := w.readDir(parent, prefix, depth)
	if err != nil {
		if err == filepath.SkipDir || w.skip(err) {
			return nil
		}
		return err
	}
	if !w.sorted {
		return nil
	}
	slices.Sort(names)
	parent = strings.TrimSuffix(parent, cos.PathSeparator)
	for _, name := range names {
		base, isDir := strings.CutSuffix(name, "/")
		// sorted walks finish reading the parent before descending, reuse buffer 0
		err := w.visit(parent+cos.PathSeparator+base, isDir, 0)
		if err == filepath.SkipDir {
			return nil // file: skip remaining siblings
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// WalkSorted walks the tree in the order of object names ("a.json" before "a/b")
func WalkSorted(root string, gOpts *godirwalk.Options) error {
	return walkSortedRoot(root, "", gOpts)
}

func walkSortedRoot(root, prefix string, gOpts *godirwalk.Options) error {
	if len(gOpts.ScratchBuffer) < godirwalk.MinimumScratchBufferSize {
		gOpts.ScratchBuffer = make([]byte, godirwalk.MinimumScratchBufferSize)
	}
	root = filepath.Clean(root)
	de, err := godirwalk.NewDirent(root)
	if err != nil {
		if prefix != "" && cos.IsErrNotDir(err) {
			return nil // a prefix component is an object on this mountpath
		}
		return err
	}
	if !de.IsDir() {
		return errWalkRoot(root, prefix)
	}
	switch err := _walkSorted(root, de, gOpts); err {
	case nil, filepath.SkipDir:
		return nil
	default:
		return err
	}
}

// prefix "abc/" and object "abc": nothing to walk; otherwise, the root must be a directory
func errWalkRoot(root, prefix string) error {
	if prefix != "" {
		return nil
	}
	return fmt.Errorf("cannot walk non-directory: %s", root)
}

func _walkSorted(fqn string, de *godirwalk.Dirent, gOpts *godirwalk.Options) error {
	if err := gOpts.Callback(fqn, de); err != nil {
		if err == filepath.SkipDir {
			return err
		}
		if gOpts.ErrorCallback(fqn, err) == godirwalk.SkipNode {
			return nil
		}
		return err
	}
	if !de.IsDir() {
		return nil
	}
	children, err := godirwalk.ReadDirents(fqn, gOpts.ScratchBuffer)
	if err != nil {
		if gOpts.ErrorCallback(fqn, err) == godirwalk.SkipNode {
			return nil
		}
		return err
	}
	return walkChildren(fqn, children, gOpts)
}

func walkChildren(fqn string, children godirwalk.Dirents, gOpts *godirwalk.Options) error {
	slices.SortFunc(children, cmpDirent)

	for _, child := range children {
		err := _walkSorted(filepath.Join(fqn, child.Name()), child, gOpts)
		switch {
		case err == nil:
		case err != filepath.SkipDir:
			return err
		case !child.IsDir():
			return nil // skip the remaining siblings
		}
	}
	return nil
}

// sort a directory as its name with a trailing '/'
func cmpDirent(a, b *godirwalk.Dirent) int {
	an, bn := a.Name(), b.Name()
	n := min(len(an), len(bn))
	if c := strings.Compare(an[:n], bn[:n]); c != 0 {
		return c
	}
	return cmp.Compare(_nextByte(an, n, a.IsDir()), _nextByte(bn, n, b.IsDir()))
}

func _nextByte(name string, n int, isDir bool) int {
	switch {
	case n < len(name):
		return int(name[n])
	case isDir:
		return '/'
	default:
		return -1
	}
}

func resolveFQNs(opts *WalkOpts) (fqns []string, err error) {
	switch {
	case opts.Dir != "":
		debug.Assert(opts.Prefix == "")
		fqns = append(fqns, opts.Dir)
	case opts.Bck.Name != "":
		debug.Assert(len(opts.CTs) > 0)
		fqns = opts.appendCTPaths(fqns, &opts.Bck)
	default: // all buckets
		debug.Assert(len(opts.CTs) > 0)
		fqns, err = allMpathCTpaths(opts)
	}
	return
}

// a trailing slash selects a directory, otherwise match the last component in its parent
func (opts *WalkOpts) appendCTPaths(fqns []string, bck *cmn.Bck) []string {
	dir, _ := filepath.Split(opts.Prefix)
	for _, ct := range opts.CTs {
		root := opts.Mi.MakePathCT(bck, ct)
		if dir != "" {
			root += cos.PathSeparator + dir
		}
		fqns = append(fqns, root)
	}
	return fqns
}

func allMpathCTpaths(opts *WalkOpts) (fqns []string, err error) {
	children, erc := mpathChildren(opts)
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
		fqns = opts.appendCTPaths(fqns, &bck)
	}
	return
}

func mpathChildren(opts *WalkOpts) (children []string, err error) {
	var (
		fqn           = opts.Mi.MakePathBck(&opts.Bck)
		scratch, slab = memsys.PageMM().AllocSize(memsys.DefaultBufSize)
	)

	children, err = godirwalk.ReadDirnames(fqn, scratch)
	slab.Free(scratch)
	if err != nil {
		if cos.IsNotExist(err) {
			err = nil
		}
		return
	}
	if opts.Sorted {
		slices.Sort(children)
	}
	return
}

func AllMpathBcks(opts *WalkOpts) (bcks []cmn.Bck, err error) {
	children, erc := mpathChildren(opts)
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

// visit regular files in lexical order, non-recursively
func WalkDir(dir string, ucb func(string, DirEntry) error) error {
	var we walkErrors
	return filepath.WalkDir(dir, func(path string, de iofs.DirEntry, err error) error {
		if err != nil {
			if path != dir && we.skip(err) {
				return nil
			}
			return err
		}
		if de.IsDir() && path != dir {
			return filepath.SkipDir
		}
		if !de.Type().IsRegular() {
			return nil
		}
		return ucb(path, de)
	})
}
