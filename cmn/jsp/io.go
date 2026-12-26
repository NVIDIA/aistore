// Package jsp (JSON persistence) provides utilities to store and load arbitrary
// JSON-encoded structures with optional checksumming and compression.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package jsp

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"

	onexxh "github.com/OneOfOne/xxhash"
	"github.com/pierrec/lz4/v4"
)

const (
	lz4BufferSize = lz4.Block64Kb
)

// append while encoding, then backfill the reserved checksum
type buffer []byte

func (b *buffer) Write(p []byte) (int, error) {
	*b = append(*b, p...)
	return len(p), nil
}

func (b *buffer) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(*b)-len(p)) {
		return 0, io.ErrShortWrite
	}
	return copy((*b)[off:], p), nil
}

// encode directly into a byte slice with the given initial capacity
func EncodeBytes(v any, opts Options, size int) ([]byte, error) {
	b := make(buffer, 0, size)
	if err := Encode(&b, v, opts); err != nil {
		return nil, err
	}
	return b, nil
}

func Encode(ws cos.WriterAt, v any, opts Options) error {
	var (
		zw     *lz4.Writer
		h      hash.Hash
		w      io.Writer = ws
		prefix []byte
		off    int
	)
	//
	// 1. header
	//
	if opts.Signature {
		var flags uint32
		prefix = make([]byte, prefLen, prefLen+cos.SizeXXHash64)
		copy(prefix, signature) // [ 0 - 63 ]
		l := len(signature)
		debug.Assert(l < cos.SizeofI64)
		prefix[l] = Metaver // current jsp version
		off += cos.SizeofI64

		binary.BigEndian.PutUint32(prefix[off:], opts.Metaver) // [ 64 - 95 ]
		off += cos.SizeofI32

		if opts.Compress { // [ 96 - 127 ]
			flags |= 1 << 0
		}
		if opts.Checksum {
			flags |= 1 << 1
		}
		binary.BigEndian.PutUint32(prefix[off:], flags)
		off += cos.SizeofI32
		debug.Assert(off == prefLen)
	}
	if opts.Checksum {
		prefix = append(prefix, make([]byte, cos.SizeXXHash64)...) // reserve for checksum
	}
	if len(prefix) != 0 {
		if _, err := w.Write(prefix); err != nil {
			return err
		}
	}
	if opts.Compress {
		zw = lz4.NewWriter(w)
		errN := zw.Apply(lz4.BlockSizeOption(lz4BufferSize))
		debug.AssertNoErr(errN)
		w = zw
	}
	if opts.Checksum {
		h = onexxh.New64()
		cos.Assert(h.Size() == cos.SizeXXHash64)
		w = io.MultiWriter(h, w)
	}

	//
	// 2. data
	//
	var (
		encoder      = cos.JSON.NewEncoder(w)
		errEn, errCl error
	)
	if opts.Indent {
		encoder.SetIndent("", "  ")
	}
	errEn = encoder.Encode(v)
	if zw != nil {
		errCl = zw.Close()
	}
	if errEn != nil {
		return errEn
	}
	if errCl != nil {
		return errCl
	}

	//
	// 3. checksum
	//
	if opts.Checksum {
		if _, err := ws.WriteAt(h.Sum(prefix[off:off]), int64(off)); err != nil {
			return err
		}
	}
	return nil
}

func Decode(r io.Reader, v any, opts Options, tag string) (*cos.Cksum, error) {
	if opts.Signature {
		var (
			prefix  [prefLen]byte
			metaVer uint32
		)
		if _, err := io.ReadFull(r, prefix[:]); err != nil {
			return nil, err
		}
		l := len(signature)
		debug.Assert(l < cos.SizeofI64)
		if signature != string(prefix[:l]) {
			return nil, &ErrBadSignature{tag, string(prefix[:l]), signature}
		}
		jspVer := prefix[l]
		if jspVer != Metaver {
			return nil, newErrVersion("jsp", uint32(jspVer), Metaver)
		}
		metaVer = binary.BigEndian.Uint32(prefix[cos.SizeofI64:])
		if metaVer != opts.Metaver {
			if opts.OldMetaverOk == 0 || metaVer > opts.Metaver || metaVer < opts.OldMetaverOk {
				// _not_ backward compatible
				return nil, newErrVersion(tag, metaVer, opts.Metaver)
			}
			// backward compatible
			erw := newErrVersion(tag, metaVer, opts.Metaver, opts.OldMetaverOk)
			nlog.Warningln(erw)
		}
		flags := binary.BigEndian.Uint32(prefix[cos.SizeofI64+cos.SizeofI32:])
		opts.Compress = flags&(1<<0) != 0
		opts.Checksum = flags&(1<<1) != 0
	}

	if opts.Checksum {
		return withChecksum(r, v, opts, tag)
	}
	// otherwise, decode without checksum
	if opts.Compress {
		r = lz4.NewReader(r)
	}
	if err := cos.JSON.NewDecoder(r).Decode(v); err != nil {
		return nil, err
	}

	return nil, nil
}

func withChecksum(r io.Reader, v any, opts Options, tag string) (*cos.Cksum, error) {
	var cksum [cos.SizeXXHash64]byte
	if _, err := io.ReadFull(r, cksum[:]); err != nil {
		return nil, err
	}

	expectedCksum := binary.BigEndian.Uint64(cksum[:])
	if opts.Compress {
		r = lz4.NewReader(r)
	}

	var (
		h  = onexxh.New64()
		rr = io.TeeReader(r, h)
	)
	if err := cos.JSON.NewDecoder(rr).Decode(v); err != nil {
		return nil, err
	}

	if err := drainEOL(rr); err != nil {
		return nil, err
	}

	actual := h.Sum(nil)
	actualCksum := binary.BigEndian.Uint64(actual)
	if expectedCksum != actualCksum {
		return nil, cos.NewErrMetaCksum(expectedCksum, actualCksum, tag)
	}

	return cos.NewCksum(cos.ChecksumOneXxh, hex.EncodeToString(actual)), nil
}

func drainEOL(r io.Reader) error {
	var (
		b      [1]byte
		n, err = r.Read(b[:])
	)
	debug.AssertFunc(func() bool { return err == nil || cos.IsOkEOF(err) }, err)
	if n == 0 {
		return nil
	}
	switch b[0] {
	case '\n':
		return nil
	case '\r':
		n, err = r.Read(b[:])
		debug.AssertFunc(func() bool { return err == nil || cos.IsOkEOF(err) }, err)
		if n == 0 || b[0] == '\n' {
			return nil
		}
		return fmt.Errorf("jsp: trailing garbage (%x, %b) after JSON", b[0], b[0])
	default:
		return errors.New("jsp: trailing garbage after JSON (expected optional newline)")
	}
}
