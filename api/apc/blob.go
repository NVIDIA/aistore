// Package apc: API control messages and constants
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package apc

import (
	"fmt"
	"net/http"
	"net/textproto"
	"strconv"
	"time"

	"github.com/NVIDIA/aistore/cmn/cos"
)

const _bldl = "blob-downloader"

// blob-download workers: zero selects the default; otherwise, at least two
const (
	MinBlobWorkers = 2
	MaxBlobWorkers = 128
)

func ValidateBlobWorkers(nw int) error {
	if nw == 0 || (nw >= MinBlobWorkers && nw <= MaxBlobWorkers) {
		return nil
	}
	return fmt.Errorf("invalid number of workers %d: expecting 0 (default) or (%d..%d) range", nw, MinBlobWorkers, MaxBlobWorkers)
}

type BlobMsg struct {
	ChunkSize        int64        `json:"chunk-size"`                   // as in: chunk size
	FullSize         int64        `json:"full-size"`                    // user-specified (full) size of the object to download
	ChunkReadTimeout cos.Duration `json:"chunk-read-timeout,omitempty"` // per-attempt range-read timeout; zero selects timeout.send_file_time
	NumWorkers       int          `json:"num-workers"`                  // number of concurrent workers; auto-computed when zero (see xs/nwp.go, "media type", load.Advice)
	LatestVer        bool         `json:"latest-ver"`                   // when true and in-cluster: check with remote whether (deleted | version-changed)
}

// in re LatestVer, see also: `QparamLatestVer`, 'versioning.validate_warm_get'

// using textproto.CanonicalMIMEHeaderKey() to check presence -
// if a given key is present and is an empty string, it's an error
func (msg *BlobMsg) FromHeader(hdr http.Header) error {
	canWorkers := textproto.CanonicalMIMEHeaderKey(HdrBlobWorkers)
	valWorkers, okw := hdr[canWorkers]
	if okw {
		// single value
		nw, err := strconv.ParseInt(valWorkers[0], 10, 16)
		if err != nil {
			return fmt.Errorf("%s: failed to parse %s=%s: %w", _bldl, HdrBlobWorkers, valWorkers[0], err)
		}
		if err := ValidateBlobWorkers(int(nw)); err != nil {
			return fmt.Errorf("%s: %s: %w", _bldl, HdrBlobWorkers, err)
		}
		msg.NumWorkers = int(nw)
	}

	canChunkSz := textproto.CanonicalMIMEHeaderKey(HdrBlobChunk)
	valChunkSz, okz := hdr[canChunkSz]
	if okz {
		// single value
		chunk, err := cos.ParseSize(valChunkSz[0], "")
		if err != nil {
			return fmt.Errorf("%s: failed to parse %s=%s: %v", _bldl, HdrBlobChunk, valChunkSz[0], err)
		}
		msg.ChunkSize = chunk
	}

	canTimeout := textproto.CanonicalMIMEHeaderKey(HdrBlobReadTimeout)
	valTimeout, okt := hdr[canTimeout]
	if okt {
		// single value
		d, err := time.ParseDuration(valTimeout[0])
		if err != nil {
			return fmt.Errorf("%s: failed to parse %s=%s: %w", _bldl, HdrBlobReadTimeout, valTimeout[0], err)
		}
		if d < 0 {
			return fmt.Errorf("%s: invalid %s=%s: expecting non-negative duration", _bldl, HdrBlobReadTimeout, valTimeout[0])
		}
		msg.ChunkReadTimeout = cos.Duration(d)
	}

	return nil
}
