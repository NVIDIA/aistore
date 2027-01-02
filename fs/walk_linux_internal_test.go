//go:build linux

// Package fs: internal unit tests for Linux walks
/*
 * SPDX-FileCopyrightText: Copyright (c) 2027 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"unsafe"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/tools/tassert"

	"golang.org/x/sys/unix"
)

func TestReadDirPrefix(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, ".dir")
	link := filepath.Join(parent, ".link")
	tassert.CheckFatal(t, os.Mkdir(dir, cos.PermRWXRX))
	tassert.CheckFatal(t, os.Symlink(dir, link))
	want := []string{".dir/", ".link"}
	for i := range 40 {
		name := ".file" + strconv.Itoa(i)
		want = append(want, name)
		tassert.CheckFatal(t, os.WriteFile(filepath.Join(parent, name), nil, cos.PermRWR))
	}

	// force multiple reads, then overwrite the last buffer as well
	buf := make([]byte, 128)
	w := walker{sorted: true}
	w.buf = buf
	got, err := w.readDir(parent, ".", 0)
	tassert.CheckFatal(t, err)
	clear(buf)
	slices.Sort(want)
	slices.Sort(got)
	tassert.Fatalf(t, slices.Equal(got, want), "got %q, expected %q", got, want)

	got, err = w.readDir(link, ".", 0)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(got) == 0, "followed symlink %q", link)
}

// a filesystem without d_type must only require lstat on matches
func TestDirPrefixUnknown(t *testing.T) {
	const (
		offLen  = unsafe.Offsetof(unix.Dirent{}.Reclen)
		offName = unsafe.Offsetof(unix.Dirent{}.Name)
	)
	parent := t.TempDir()
	tassert.CheckFatal(t, os.Mkdir(filepath.Join(parent, "dir"), cos.PermRWXRX))
	rec := make([]byte, 32)
	// leave d_ino zero: valid on Linux (see os/dir_unix.go)
	binary.NativeEndian.PutUint16(rec[offLen:], uint16(len(rec)))
	copy(rec[offName:], "dir")
	w := walker{sorted: true}
	got, err := w.scanBatch(nil, rec, parent, "d", 0)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, len(got) == 1 && got[0] == "dir/", "got %q", got)

	// not matching; matching but already deleted
	copy(rec[offName:], "missing")
	for _, prefix := range []string{"d", "m"} {
		got, err = w.scanBatch(got, rec, parent, prefix, 0)
		tassert.CheckFatal(t, err)
		tassert.Fatalf(t, len(got) == 1, "prefix %q: got %q", prefix, got)
	}
	got, err = w.scanBatch(got, rec[:len(rec)-1], parent, "d", 0)
	tassert.Fatalf(t, err != nil && got == nil, "partial result %q, err %v", got, err)
}

// force multiple reads at each level, retain entries after scratch reuse
func TestWalkUnsortedBuffers(t *testing.T) {
	root := t.TempDir()
	want := []string{root}
	for i := range 12 {
		dir := filepath.Join(root, strconv.Itoa(i))
		tassert.CheckFatal(t, os.Mkdir(dir, cos.PermRWXRX))
		want = append(want, dir)
		for j := range 12 {
			fqn := filepath.Join(dir, strconv.Itoa(j))
			tassert.CheckFatal(t, os.WriteFile(fqn, nil, cos.PermRWR))
			want = append(want, fqn)
		}
	}
	link := filepath.Join(root, "link")
	tassert.CheckFatal(t, os.Symlink(root, link))
	want = append(want, link)

	var got []string
	var entries []DirEntry
	w := walker{cb: func(fqn string, de DirEntry) error {
		got = append(got, fqn)
		entries = append(entries, de)
		return nil
	}}
	w.buf = make([]byte, 128)
	w.sub = [][]byte{make([]byte, 128)}
	tassert.CheckFatal(t, w.walkRoot(root, ""))
	clear(w.buf)
	clear(w.sub[0])
	for i, fqn := range got {
		wantDir := fqn == root || (filepath.Dir(fqn) == root && fqn != link)
		tassert.Fatalf(t, entries[i].IsDir() == wantDir, "invalid entry %q", fqn)
	}
	slices.Sort(want)
	slices.Sort(got)
	tassert.Fatalf(t, slices.Equal(got, want), "got %v, want %v", got, want)
}
