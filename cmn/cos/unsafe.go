// Package cos provides common low-level types and utilities for all aistore projects.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"reflect"
	"unsafe"

	"github.com/NVIDIA/aistore/cmn/debug"
)

// xxhash seed
// https://en.wikipedia.org/wiki/Linear_congruential_generator
const MLCG32 = 1103515245

// assorted common constants
const (
	SizeofI64 = int(unsafe.Sizeof(uint64(0)))
	SizeofI32 = int(unsafe.Sizeof(uint32(0)))
	SizeofI16 = int(unsafe.Sizeof(uint16(0)))

	SizeXXHash64 = SizeofI64
)

// Unsafe cast (string => []byte) and ([]byte => string)
// ******* CAUTION! the result must never change *******

// cast bytes to an immutable string
func UnsafeS(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}

// cast string to immutable bytes
func UnsafeB(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// bytes to *string
func UnsafeSptr(b []byte) *string {
	return (*string)(unsafe.Pointer(&b))
}

// *string to *[]bytes
func UnsafeBptr(s *string) *[]byte {
	return (*[]byte)(unsafe.Pointer(s))
}

// shallow copy
// (see cmn/gco.Clone() for special handling)
func CopyStruct(dst, src any) {
	x := reflect.ValueOf(src)
	debug.AssertFunc(func() bool { return x.Kind() == reflect.Pointer })
	starX := x.Elem()
	y := reflect.New(starX.Type())
	starY := y.Elem()
	starY.Set(starX)
	reflect.ValueOf(dst).Elem().Set(y.Elem())
}

// whether v.Kind() supports IsNil()
func Nilable(k reflect.Kind) bool {
	switch k {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return true
	default:
		return false
	}
}

// return true if `v` is a typed nil
// holding a nil pointer of some concrete type
func IsTypedNil(v any) bool {
	if v == nil {
		return false
	}
	rv := reflect.ValueOf(v)
	return Nilable(rv.Kind()) && rv.IsNil()
}
