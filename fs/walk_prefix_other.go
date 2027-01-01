//go:build !linux

// Package fs provides mountpath and FQN abstractions and methods to resolve/map stored content
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2027 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs

import (
	"os"
	"strings"

	"github.com/NVIDIA/aistore/cmn/cos"

	"github.com/karrick/godirwalk"
)

func (*WalkOpts) walkDirPrefix(parent, prefix string, gOpts *godirwalk.Options) error {
	children, err := readDirPrefix(parent, prefix, gOpts.ScratchBuffer)
	if err != nil {
		return err
	}
	return walkChildren(parent, children, gOpts)
}

func (opts *WalkOpts) walkDirSorted(root string, gOpts *godirwalk.Options) error {
	return walkSortedRoot(root, opts.Prefix, gOpts)
}

func readDirPrefix(parent, prefix string, scratch []byte) (godirwalk.Dirents, error) {
	fi, err := os.Lstat(parent)
	if err != nil {
		if cos.IsErrNotDir(err) {
			return nil, nil
		}
		return nil, err
	}
	if !fi.IsDir() {
		return nil, nil
	}
	sc, err := godirwalk.NewScannerWithScratchBuffer(parent, scratch)
	if err != nil {
		return nil, err
	}
	var children godirwalk.Dirents
	for sc.Scan() {
		if name := sc.Name(); !strings.HasPrefix(name, prefix) && !IsShortFntl(name) {
			continue
		}
		de, err := sc.Dirent()
		if err != nil {
			_ = sc.Close()
			return nil, err
		}
		children = append(children, de)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return children, nil
}
