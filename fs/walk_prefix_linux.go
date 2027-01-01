// Package fs provides mountpath and FQN abstractions and methods to resolve/map stored content
/*
 * SPDX-FileCopyrightText: Copyright (c) 2027 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unsafe"

	"github.com/NVIDIA/aistore/cmn/cos"

	"github.com/karrick/godirwalk"
	"golang.org/x/sys/unix"
)

// sorted walks on Linux (compare with WalkSorted and cmpDirent)
// - "p/ab/" walks that directory directly. "p/ab" scans "p" once for "ab-1", "ab/", "ab0/", etc.
// - filter getdents64 records in the reusable scratch buffer. copy only matching names
//   and keep shortened (FNTL) names for the caller to resolve.
// - append '/' to directories so ordinary string sorting gives object order ("a.json" before "a/x").
//   strip it before calling back. os.FileMode supplies the only method we need, IsDir().
// - use d_type when available, otherwise lstat only the matches. Linux can report valid inode 0.
//
// TODO: shortened names at the bucket root aren't visited when the prefix contains '/'

// skip the parent itself, including for non-recursive listings
func (opts *WalkOpts) walkDirPrefix(parent, prefix string, gOpts *godirwalk.Options) error {
	names, err := readDirPrefix(parent, prefix, gOpts.ScratchBuffer)
	if err != nil {
		return err
	}
	return opts.walkNames(parent, names, gOpts)
}

// walk the entire directory (compare w/ WalkSorted)
func (opts *WalkOpts) walkDirSorted(root string, gOpts *godirwalk.Options) error {
	fi, err := os.Lstat(root)
	if err != nil {
		if opts.Prefix != "" && cos.IsErrNotDir(err) {
			return nil // e.g. prefix "a/b/" and object "a" on this mountpath
		}
		return err
	}
	if !fi.IsDir() {
		return errWalkRoot(root, opts.Prefix)
	}
	return opts.walkSubdir(root, gOpts)
}

// visit the directory itself and then its content
func (opts *WalkOpts) walkSubdir(fqn string, gOpts *godirwalk.Options) error {
	err := opts.Callback(fqn, os.ModeDir)
	if err == filepath.SkipDir {
		return nil
	}
	var names []string
	if err == nil {
		names, err = readDirPrefix(fqn, "", gOpts.ScratchBuffer)
	}
	if err != nil {
		if gOpts.ErrorCallback(fqn, err) == godirwalk.SkipNode {
			return nil
		}
		return err
	}
	return opts.walkNames(fqn, names, gOpts)
}

func (opts *WalkOpts) walkNames(parent string, names []string, gOpts *godirwalk.Options) error {
	slices.Sort(names)
	// parent is clean and each name is a single path component
	parent = strings.TrimSuffix(parent, "/")
	for _, name := range names {
		base, isDir := strings.CutSuffix(name, "/")
		fqn := parent + "/" + base
		if isDir {
			if err := opts.walkSubdir(fqn, gOpts); err != nil {
				return err
			}
			continue
		}
		if err := opts.Callback(fqn, os.FileMode(0)); err != nil {
			if err == filepath.SkipDir {
				return nil // skip remaining siblings
			}
			if gOpts.ErrorCallback(fqn, err) != godirwalk.SkipNode {
				return err
			}
		}
	}
	return nil
}

// filter in the caller's scratch buffer and copy only matching names (empty prefix: all)
func readDirPrefix(parent, prefix string, scratch []byte) ([]string, error) {
	fd, err := openDir(parent)
	if err != nil {
		if err == unix.ENOTDIR {
			return nil, nil
		}
		return nil, &os.PathError{Op: "open", Path: parent, Err: err}
	}
	defer unix.Close(fd)

	var names []string
	for {
		n, err := unix.ReadDirent(fd, scratch)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			if err == unix.ENOENT {
				return nil, nil // removed while reading (must've been empty)
			}
			return nil, &os.PathError{Op: "readdir", Path: parent, Err: err}
		}
		if n == 0 {
			return names, nil
		}
		names, err = appendDirPrefix(names, scratch[:n], parent, prefix)
		if err != nil {
			return nil, err
		}
	}
}

// compare w/ os.Open that also allocates os.File and tries to add each directory to the netpoller
func openDir(dir string) (fd int, err error) {
	for {
		fd, err = unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != unix.EINTR {
			return fd, err
		}
	}
}

// decode variable-length getdents64 records in place
func appendDirPrefix(names []string, buf []byte, parent, prefix string) ([]string, error) {
	const (
		offLen  = int(unsafe.Offsetof(unix.Dirent{}.Reclen))
		offType = int(unsafe.Offsetof(unix.Dirent{}.Type))
		offName = int(unsafe.Offsetof(unix.Dirent{}.Name))
	)
	for len(buf) > offName {
		size := int(binary.NativeEndian.Uint16(buf[offLen:]))
		if size <= offName || size > len(buf) {
			break
		}
		rec := buf[:size]
		name := rec[offName:]
		n := bytes.IndexByte(name, 0)
		if n < 0 {
			break
		}
		buf = buf[size:]
		name = name[:n]

		if n == 0 || string(name) == "." || string(name) == ".." {
			continue
		}
		if !bytes.HasPrefix(name, []byte(prefix)) && !IsShortFntl(cos.UnsafeS(name)) {
			continue
		}

		var isDir bool
		switch rec[offType] {
		case unix.DT_DIR:
			isDir = true
		case unix.DT_UNKNOWN:
			fi, err := os.Lstat(filepath.Join(parent, string(name)))
			if err != nil {
				if cos.IsNotExist(err) {
					continue // deleted in the interim
				}
				return nil, err
			}
			isDir = fi.IsDir()
		}
		if isDir {
			names = append(names, string(name)+"/")
		} else {
			names = append(names, string(name))
		}
	}
	if len(buf) != 0 {
		return nil, &os.PathError{Op: "readdir", Path: parent, Err: unix.EIO}
	}
	return names, nil
}
