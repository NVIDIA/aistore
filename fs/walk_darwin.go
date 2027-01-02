// Package fs provides mountpath and FQN abstractions and methods to resolve/map stored content
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2027 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs

import (
	"errors"
	"io"
	"os"
	"strings"

	"github.com/NVIDIA/aistore/cmn/cos"

	"golang.org/x/sys/unix"
)

type walkBuffers struct{}

func (*walkBuffers) free() {}

// the standard library manages the read buffer per open directory
func (w *walker) readDir(parent, prefix string, depth int) ([]string, error) {
	f, err := os.OpenFile(parent, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		if !w.strict && (cos.IsErrNotDir(err) || errors.Is(err, unix.ELOOP)) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	var names []string
	base := strings.TrimSuffix(parent, cos.PathSeparator)
	for {
		entries, err := f.ReadDir(128)
		for _, de := range entries {
			name := de.Name()
			if !w.sorted {
				if err := w.visit(base+cos.PathSeparator+name, de.IsDir(), depth+1); err != nil {
					return nil, err
				}
				continue
			}
			if !strings.HasPrefix(name, prefix) && !IsShortFntl(name) {
				continue
			}
			if de.IsDir() {
				name += "/"
			}
			names = append(names, name)
		}
		if err == io.EOF {
			return names, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
