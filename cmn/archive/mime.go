// Package archive: write, read, copy, append, list primitives
// across all supported formats
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package archive

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/memsys"
)

// supported archive types (file extensions); see also archExts in cmd/cli/cli/const.go
// NOTE: when adding/removing formats - update:
//   - FileExtensions
//   - allMagics
const (
	ExtTar    = ".tar"
	ExtTgz    = ".tgz"
	ExtTarGz  = ".tar.gz"
	ExtZip    = ".zip"
	ExtTarLz4 = ".tar.lz4"
)

// compression formats - not necessarily compressed TAR
const (
	ExtGz  = ".gz"
	ExtLz4 = ".lz4"
)

const (
	sizeDetectMime = 512
)

// - here and elsewhere, mime (string) is a "." + IANA mime
// - for standard MIME types, see: cmn/cos/http_headers.go
// - references:
//   * https://en.wikipedia.org/wiki/List_of_file_signatures
//   * https://developer.mozilla.org/en-US/docs/Web/HTTP/Basics_of_HTTP/MIME_types/Common_types

type detect struct {
	mime   string // '.' + IANA mime
	sig    []byte
	offset int
}

var FileExtensions = [...]string{ExtTar, ExtTgz, ExtTarGz, ExtZip, ExtTarLz4}

// standard file signatures
var (
	magicTar  = detect{offset: 257, sig: []byte("ustar"), mime: ExtTar}
	magicGzip = detect{sig: []byte{0x1f, 0x8b}, mime: ExtTarGz}
	magicZip  = detect{sig: []byte{0x50, 0x4b}, mime: ExtZip}
	magicLz4  = detect{sig: []byte{0x04, 0x22, 0x4d, 0x18}, mime: ExtTarLz4}

	allMagics = []detect{magicTar, magicGzip, magicZip, magicLz4} // NOTE: must contain all
)

// motivation: prevent from creating archives with non-standard extensions
func Strict(mime, filename string) (m string, err error) {
	var nm string
	if mime != "" {
		if nm, err = normalize(mime); err != nil {
			return
		}
	}
	m, err = byExt(filename)
	if err != nil || mime == "" {
		return
	}
	if !eqExt(nm, m) {
		// user-defined (non-empty) MIME must correspond
		err = fmt.Errorf("mime mismatch %q vs %q", mime, m)
	}
	return
}

// .tgz and .tar.gz name the same format
func eqExt(ext1, ext2 string) bool {
	switch {
	case ext1 == ext2:
		return true
	case ext1 == ExtTarGz && ext2 == ExtTgz:
		return true
	case ext2 == ExtTarGz && ext1 == ExtTgz:
		return true
	}
	return false
}

func Mime(mime, filename string) (string, error) {
	if mime != "" {
		return normalize(mime)
	}
	return byExt(filename)
}

// e.g. MIME: "application/zip"
func normalize(mime string) (string, error) {
	lower := strings.ToLower(mime) // media types are case-insensitive
	switch {
	case strings.Contains(lower, ExtTarGz[1:]): // ExtTarGz contains ExtTar
		return ExtTarGz, nil
	case strings.Contains(lower, ExtTarLz4[1:]): // ditto
		return ExtTarLz4, nil
	default:
		// standard content types before the substring match (e.g., "application/gzip" contains "zip")
		if ext := ExtFromContentType(lower); ext != "" {
			return ext, nil
		}
		for _, ext := range FileExtensions {
			if strings.Contains(lower, ext[1:]) {
				return ext, nil
			}
		}
	}
	return "", newErrUnknownMime(mime)
}

// by filename extension
func byExt(filename string) (string, error) {
	for _, ext := range FileExtensions {
		if strings.HasSuffix(filename, ext) {
			return ext, nil
		}
	}
	return "", newErrUnknownFileExt(filename, "")
}

func MimeFile(lh cos.LomReader, smm *memsys.MMSA, mime, archname string) (m string, err error) {
	m, err = Mime(mime, archname)
	if err == nil || IsErrUnknownMime(err) {
		return
	}
	// NOTE convention: caller may pass nil `smm` _not_ to spend time (usage: listing and reading)
	if smm == nil {
		err = newErrUnknownFileExt(archname, "not reading file magic")
		return
	}

	// by magic
	buf, slab := smm.AllocSize(sizeDetectMime)
	m, err = _detect(lh, archname, m, buf)
	slab.Free(buf)

	return
}

// NOTE:
// - on purpose redundant vs the above - not to open file if can be avoided
// - convention: caller may pass nil `smm` _not_ to spend time (usage: listing and reading)
func MimeFQN(smm *memsys.MMSA, mime, archname string) (m string, err error) {
	m, err = Mime(mime, archname)
	if err == nil || IsErrUnknownMime(err) {
		return
	}
	if smm == nil {
		err = newErrUnknownFileExt(archname, "not reading file magic")
		return
	}
	fh, err := os.Open(archname)
	if err != nil {
		return "", err
	}
	buf, slab := smm.AllocSize(sizeDetectMime)
	m, err = _detect(fh, archname, m, buf)
	slab.Free(buf)
	cos.Close(fh)
	return
}

func _detect(lh cos.LomReader, archname, mime string, buf []byte) (string, error) {
	n, err := lh.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		return "", err
	}
	switch mime {
	case ExtTar:
		if n < sizeDetectMime {
			return "", newErrUnknownFileExt(archname, fmt.Sprintf(fmtErrTooShort, ExtTar, sizeDetectMime))
		}
	case ExtTarGz:
		if l := magicGzip.offset + len(magicGzip.sig) + 4; n < l {
			return "", newErrUnknownFileExt(archname, fmt.Sprintf(fmtErrTooShort, ExtTarGz, l))
		}
	case ExtTarLz4:
		if l := magicLz4.offset + len(magicLz4.sig) + 4; n < l {
			return "", newErrUnknownFileExt(archname, fmt.Sprintf(fmtErrTooShort, ExtTarLz4, l))
		}
	}
	for _, magic := range allMagics {
		if n > magic.offset && bytes.HasPrefix(buf[magic.offset:n], magic.sig) {
			return magic.mime, nil
		}
	}
	return "", fmt.Errorf("unrecognized or unsupported file format: %q", archname)
}

// inspect the first bytes of r and return a compression
// extension (ExtGz, ExtLz4);
// an empty `ext` indicates plain-text (or rather: no compression)
func DetectCompression(r io.ReaderAt) (string, error) {
	// keep a bit of head-room
	const hdrSize = 64

	var hdr [hdrSize]byte
	n, err := r.ReadAt(hdr[:], 0)
	if err != nil && err != io.EOF {
		return "", err
	}
	if n >= magicGzip.offset+len(magicGzip.sig) &&
		bytes.HasPrefix(hdr[magicGzip.offset:], magicGzip.sig) {
		return ExtGz, nil
	}
	if n >= magicLz4.offset+len(magicLz4.sig) &&
		bytes.HasPrefix(hdr[magicLz4.offset:], magicLz4.sig) {
		return ExtLz4, nil
	}
	// plain-text or unknown
	return "", nil
}

//
// to/from HTTP ContentType (while trying to respect IANA and de-facto conventions)
//

func ExtFromContentType(ct string) string {
	ct = strings.ToLower(strings.TrimSpace(ct))
	if idx := strings.IndexByte(ct, ';'); idx > 0 {
		ct = ct[:idx] // strip params
	}
	switch {
	case strings.HasPrefix(ct, "application/tar") || strings.HasPrefix(ct, cos.ContentTar):
		return ExtTar
	case strings.HasPrefix(ct, cos.ContentGzip) || strings.HasPrefix(ct, "application/x-gzip"):
		return ExtTgz
	case strings.HasPrefix(ct, "application/x-lz4") || strings.HasPrefix(ct, "application/lz4"):
		return ExtTarLz4
	case strings.HasPrefix(ct, cos.ContentZip):
		return ExtZip
	default:
		return "" // unknown or missing
	}
}

func ContentTypeFromExt(ext string) string {
	switch ext {
	case "", ExtTar:
		return cos.ContentTar // not IANA-registered
	case ExtTgz, ExtTarGz:
		return cos.ContentGzip // widely used for .tar.gz / .tgz
	case ExtTarLz4:
		return "application/x-lz4" // unofficial but conventional
	case ExtZip:
		return cos.ContentZip // IANA-registered
	default:
		return cos.ContentBinary
	}
}
