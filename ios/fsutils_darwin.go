// Package ios is a collection of interfaces to the local storage subsystem;
// the package includes OS-dependent implementations for those interfaces.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2027 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ios

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func DirSizeOnDisk(originalDirPath string, withNonDirPrefix bool) (size uint64, err error) {
	dirPath := originalDirPath
	if withNonDirPrefix {
		dirPath, _ = filepath.Split(originalDirPath)
	}
	dirPath = filepath.Clean(dirPath)
	err = filepath.WalkDir(dirPath, func(osPathname string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if osPathname == dirPath && !entry.IsDir() {
			return &os.PathError{Op: "walk", Path: dirPath, Err: unix.ENOTDIR}
		}
		if !entry.IsDir() && !entry.Type().IsRegular() {
			return nil
		}
		// If prefix is set we should skip all the names that do not have the prefix.
		if withNonDirPrefix && !strings.HasPrefix(osPathname, originalDirPath) {
			return nil
		}
		stat, err := entry.Info()
		if err != nil {
			return err
		}
		size += uint64(stat.Size())
		return nil
	})
	return
}

func GetFSStats(path string) (blocks, bavail uint64, bsize int64, err error) {
	var fsStats unix.Statfs_t
	fsStats, err = getFSStats(path)
	if err != nil {
		return
	}
	return fsStats.Blocks, fsStats.Bavail, int64(fsStats.Bsize), nil
}

func GetATime(osfi os.FileInfo) time.Time {
	stat := osfi.Sys().(*syscall.Stat_t)
	atime := time.Unix(stat.Atimespec.Sec, stat.Atimespec.Nsec)
	// NOTE: see https://en.wikipedia.org/wiki/Stat_(system_call)#Criticism_of_atime
	return atime
}
