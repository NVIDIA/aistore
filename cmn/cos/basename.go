// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"os"
	"path/filepath"
	"strings"
)

// See also: cmn/archive/mime.go

// e.g.: "/aaa/bbb/ccc.tar.gz" => ".tar.gz", while "/aaa/bb.b/ccctargz"  => ""
func Ext(path string) (ext string) {
	for i := len(path) - 1; i >= 0 && !os.IsPathSeparator(path[i]); i-- {
		if path[i] == '.' {
			ext = path[i:]
		}
	}
	return
}

// WebDataset convention - not to confuse with filepath.Base (!)
// * see https://github.com/webdataset/webdataset#the-webdataset-format
func WdsKey(path string) (key string) {
	key = strings.TrimSuffix(path, filepath.Ext(path))
	if key != "" && key[0] == '/' {
		key = key[1:]
	}
	return key
}
