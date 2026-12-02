// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	cryptorand "crypto/rand"
	"encoding/binary"
	"math/rand/v2"

	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
)

const (
	LetterRunes = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	LenRunes    = len(LetterRunes)
	AlnumRunes  = LetterRunes + "0123456789"

	letterIdxBits = 6                    // 6 bits to represent a letter index
	letterIdxMask = 1<<letterIdxBits - 1 // All 1-bits, as many as letterIdxBits
	letterIdxMax  = 63 / letterIdxBits   // # of letter indices fitting in 63 bits
)

///////////
// crand //
///////////

type (
	// cryptorand
	crand struct{}
)

var crnd rand.Source = &crand{}

func (*crand) Uint64() uint64 {
	var buf [8]byte
	// crypto/rand uses syscalls or reads from /dev/random (or /dev/urandom) to get random bytes.
	// See https://golang.org/pkg/crypto/rand/#pkg-variables for more.
	_, err := cryptorand.Read(buf[:])
	debug.AssertNoErr(err)
	return binary.LittleEndian.Uint64(buf[:])
}

func (*crand) Seed(int64) {}

func CryptoRandS(n int) string { return RandStringWithSrc(crnd, n) }

func CryptoRandB(n int) (b []byte) {
	b = make([]byte, n)
	_, err := cryptorand.Read(b)
	debug.AssertNoErr(err)
	return
}

func CryptoRandI() uint16 {
	var buf [SizeofI16]byte
	_, err := cryptorand.Read(buf[:])
	debug.AssertNoErr(err)
	return binary.LittleEndian.Uint16(buf[:])
}

//
// misc. rand utils
//

func RandStringWithSrc(src rand.Source, n int) string {
	b := make([]byte, n)
	randBytes(src, LetterRunes, b)
	return string(b)
}

// fill `b` with symbols drawn uniformly from `abc`
// (len(abc) <= 64): 6-bit index, rejection sampling
func randBytes(src rand.Source, abc string, b []byte) {
	debug.Assert(abc != "" && len(abc) <= letterIdxMask+1, len(abc))
	l := len(abc)
	// each Uint64 provides letterIdxMax 6-bit indices
	for i, cache, remain := len(b)-1, src.Uint64(), letterIdxMax; i >= 0; {
		if remain == 0 {
			cache, remain = src.Uint64(), letterIdxMax
		}
		if idx := int(cache & letterIdxMask); idx < l {
			b[i] = abc[idx]
			i--
		}
		cache >>= letterIdxBits
		remain--
	}
}

//
// rand/v2 convenience + uniform usage
//

func NewRandSource(seed uint64) rand.Source {
	return rand.NewPCG(seed, seed)
}

func NewNowSource() rand.Source {
	seed := mono.NanoTime()
	return rand.NewPCG(uint64(seed), uint64(seed))
}

func NowRand() *rand.Rand {
	return rand.New(NewNowSource())
}
