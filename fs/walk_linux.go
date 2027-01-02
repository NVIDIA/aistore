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
	"strings"
	"unsafe"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/memsys"

	"golang.org/x/sys/unix"
)

// decode getdents64 records in place
// - sorted: filter before copying names. retain shortened (FNTL) names for the caller.
// - unsorted: construct only the FQN and visit immediately. keep each active
//   parent's unread records intact, reuse its child's buffer across siblings.
// - use d_type when available, otherwise lstat only the matches. Linux can report valid inode 0.
//
// TODO: sorted walks miss shortened names at the bucket root when the prefix contains '/'

type walkBuffers struct {
	slab *memsys.Slab
	buf  []byte   // all sorted walks and the root of unsorted walks
	sub  [][]byte // unsorted only, indexed by depth - 1
}

func (b *walkBuffers) scratch(depth int) []byte {
	if depth == 0 {
		if b.buf == nil {
			b.buf, b.slab = memsys.PageMM().AllocSize(memsys.DefaultBufSize)
		}
		return b.buf
	}
	if depth > len(b.sub) {
		b.sub = append(b.sub, b.slab.Alloc())
	}
	return b.sub[depth-1]
}

func (b *walkBuffers) free() {
	if b.slab == nil {
		return
	}
	b.slab.Free(b.buf)
	for _, buf := range b.sub {
		b.slab.Free(buf)
	}
}

func (w *walker) readDir(parent, prefix string, depth int) ([]string, error) {
	fd, err := openDir(parent)
	if err != nil {
		if err == unix.ENOTDIR && !w.strict {
			return nil, nil
		}
		return nil, &os.PathError{Op: "open", Path: parent, Err: err}
	}
	defer unix.Close(fd)

	scratch := w.scratch(depth)
	var names []string
	for {
		n, err := unix.ReadDirent(fd, scratch)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			if err == unix.ENOENT && !w.strict {
				return nil, nil // removed while reading (must've been empty)
			}
			return nil, &os.PathError{Op: "readdir", Path: parent, Err: err}
		}
		if n == 0 {
			return names, nil
		}
		names, err = w.scanBatch(names, scratch[:n], parent, prefix, depth)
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

// names and FQNs must outlive the scratch buffer
func (w *walker) scanBatch(names []string, buf []byte, parent, prefix string, depth int) ([]string, error) {
	const (
		offLen  = int(unsafe.Offsetof(unix.Dirent{}.Reclen))
		offType = int(unsafe.Offsetof(unix.Dirent{}.Type))
		offName = int(unsafe.Offsetof(unix.Dirent{}.Name))
	)
	base := strings.TrimSuffix(parent, "/")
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
		if prefix != "" && !bytes.HasPrefix(name, []byte(prefix)) && !IsShortFntl(cos.UnsafeS(name)) {
			continue
		}

		var fqn string
		if !w.sorted || rec[offType] == unix.DT_UNKNOWN {
			fqn = base + "/" + string(name)
		}
		var isDir bool
		switch rec[offType] {
		case unix.DT_DIR:
			isDir = true
		case unix.DT_UNKNOWN:
			fi, err := os.Lstat(fqn)
			if err != nil {
				if cos.IsNotExist(err) {
					continue // deleted in the interim
				}
				return nil, err
			}
			isDir = fi.IsDir()
		}
		switch {
		case !w.sorted:
			if err := w.visit(fqn, isDir, depth+1); err != nil {
				return nil, err
			}
		case isDir:
			names = append(names, string(name)+"/")
		default:
			names = append(names, string(name))
		}
	}
	if len(buf) != 0 {
		return nil, &os.PathError{Op: "readdir", Path: parent, Err: unix.EIO}
	}
	return names, nil
}
