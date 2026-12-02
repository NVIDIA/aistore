// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"errors"
	"io"
	"syscall"

	"github.com/NVIDIA/aistore/cmn/debug"
)

var ioErrs = [...]error{
	io.ErrShortWrite,

	syscall.EIO,       // I/O error
	syscall.ENOTDIR,   // mountpath is missing
	syscall.EBUSY,     // device or resource is busy
	syscall.ENXIO,     // no such device
	syscall.EBADF,     // bad file number
	syscall.EBADFD,    // file descriptor in bad state
	syscall.ENODEV,    // no such device
	syscall.EUCLEAN,   // (mkdir)structure needs cleaning = broken filesystem
	syscall.EROFS,     // readonly filesystem
	syscall.EDQUOT,    // quota exceeded
	syscall.ESTALE,    // stale file handle
	syscall.ENOSPC,    // no space left
	syscall.ECANCELED, // operation canceled
}

// return true for local I/O errors that warrant a filesystem health check
func IsIOError(err error) bool {
	debug.Assert(err != nil)

	if IsErrMv(err) || IsNotExist(err) {
		return false
	}

	// assorted errnos, via errors.Is
	for _, e := range ioErrs {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

func IsErrXattrNotFound(err error) bool {
	return errors.Is(err, syscall.ENODATA)
}
