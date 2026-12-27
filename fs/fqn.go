// Package fs provides mountpath and FQN abstractions and methods to resolve/map stored content
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
)

// for background, see: docs/on_disk_layout.md

const (
	prefCT       = '%'
	prefProvider = '@'
	prefNsUUID   = apc.NsUUIDPrefix
	prefNsName   = apc.NsNamePrefix
)

const (
	// prefixes for workfiles created by various services
	WorkfileRemote       = "remote"         // getting object from neighbor target when rebalancing
	WorkfileColdget      = "cold"           // object GET: coldget
	WorkfilePut          = "put"            // object PUT
	WorkfileTransform    = "transform"      // ETL offline transform
	WorkfileCopy         = "copy"           // copy object
	WorkfileAppend       = "append"         // APPEND to object (as file)
	WorkfilePart         = "part"           // multipart upload: part (chunk)
	WorkfileAppendToArch = "append-to-arch" // APPEND to existing archive
	WorkfileCreateArch   = "create-arch"    // CREATE multi-object archive
	WorkfileShardIdx     = "shardidx"       // write shard index to ais://.sys-shardidx
)

type ParsedFQN struct {
	Mountpath   *Mountpath
	Bck         cmn.Bck
	ContentType string // enum: { ObjCT, WorkCT, ECSliceCT, ... }
	ObjName     string
	Digest      uint64
}

func LikelyCT(s string) bool { return len(s) == 1+contentTypeLen && s[0] == prefCT }

func ContainsCT(fqn, bname string) bool {
	i := strings.Index(fqn, cos.PathSeparator+bname+cos.PathSeparator)
	if i < 0 {
		return false
	}
	ct := fqn[i+2+len(bname):]
	before, _, ok := strings.Cut(ct, cos.PathSeparator)
	if !ok {
		return false
	}
	return LikelyCT(before)
}

///////////////
// ParsedFQN //
///////////////

func (parsed *ParsedFQN) Init(fqn string) error {
	const (
		tag = "invalid fqn"
	)
	mi, rel, err := FQN2Mpath(fqn)
	if err != nil {
		return err
	}
	parsed.Mountpath = mi

	var itemIdx, prev int
	for i := range len(rel) {
		if rel[i] != filepath.Separator {
			continue
		}

		// Use offset-based access instead of creating substring
		start, end := prev, i
		switch itemIdx {
		case 0: // backend provider
			if rel[start] != prefProvider {
				return fmt.Errorf("%s %s: bad provider %q", tag, fqn, rel[start:end])
			}
			provider := rel[start+1 : end]
			parsed.Bck.Provider = provider
			if !apc.IsProvider(provider) {
				return fmt.Errorf("%s %s: unknown provider %q", tag, fqn, provider)
			}
		case 1: // namespace or bucket name
			if end == start {
				return fmt.Errorf("%s %s: bad bucket name (or namespace)", tag, fqn)
			}

			switch rel[start] {
			case prefNsName:
				parsed.Bck.Ns = cmn.Ns{
					Name: rel[start+1 : end],
				}
				itemIdx-- // we must visit this case again
			case prefNsUUID:
				ns := rel[start+1 : end]
				idx := strings.IndexRune(ns, prefNsName)
				if idx == -1 {
					return fmt.Errorf("%s %s: bad namespace %q", tag, fqn, ns)
				}
				parsed.Bck.Ns = cmn.Ns{
					UUID: ns[:idx],
					Name: ns[idx+1:],
				}
				itemIdx-- // revisit
			default:
				parsed.Bck.Name = rel[start:end]
			}
		case 2: // content type and object name
			if rel[start] != prefCT {
				return fmt.Errorf("%s %s: bad content type %q", tag, fqn, rel[start:end])
			}

			contentType := rel[start+1 : end]
			if _, ok := CSM.m[contentType]; !ok {
				return fmt.Errorf("%s %s: bad content type %q", tag, fqn, contentType)
			}
			parsed.ContentType = contentType

			// object name
			objName := rel[i+1:]
			if objName == "" {
				return fmt.Errorf("%s %s: bad object name", tag, fqn)
			}
			parsed.ObjName = objName
			return nil
		}

		itemIdx++
		prev = i + 1
	}

	return fmt.Errorf("%s %s (idx %d, prev %d)", tag, fqn, itemIdx, prev)
}

//
// supporting helpers
//

// match FQN to mountpath and return the former and the relative path
func FQN2Mpath(fqn string) (found *Mountpath, relativePath string, err error) {
	debug.Assert(fqn != "")
	avail := GetAvail()
	if len(avail) == 0 {
		return nil, "", cmn.ErrNoMountpaths
	}
	for mpath, mi := range avail {
		l := len(mpath)
		if len(fqn) > l && fqn[0:l] == mpath && fqn[l] == filepath.Separator {
			return mi, fqn[l+1:], nil
		}
	}

	// make an extra effort to lookup in disabled
	disabled := getDisabled()
	for mpath := range disabled {
		l := len(mpath)
		if len(fqn) > l && fqn[0:l] == mpath && fqn[l] == filepath.Separator {
			return nil, "", cmn.NewErrMpathNotFound(mpath, fqn, true /*disabled*/)
		}
	}
	return nil, "", cmn.NewErrMpathNotFound("" /*mpath*/, fqn, false /*disabled*/)
}

func CleanPathErr(err error) {
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) {
		return
	}
	if pathErr.Path == "" {
		return
	}

	var parsed ParsedFQN
	if errV := parsed.Init(pathErr.Path); errV != nil {
		return
	}

	// replace
	pathErr.Path = parsed.Bck.Cname(parsed.ObjName)
	pathErr.Op = "[fs-path]"
	if cos.IsNotExist(pathErr.Err) {
		var what string
		switch parsed.ContentType {
		case ObjCT:
			what = "object"
		case WorkCT:
			what = "work file"
		case ECSliceCT:
			what = "ec slice"
		case ECMetaCT:
			what = "ec metadata"
		case ChunkCT:
			what = "chunk"
		case ChunkMetaCT:
			what = "chunk manifest"
		default:
			what = fmt.Sprintf("content type '%s'(?)", parsed.ContentType)
		}
		pathErr.Err = cos.NewErrNotFound(nil, what)
	}
}
