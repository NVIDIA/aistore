// Package cos_test: unit tests
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/ext/etl"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Errs Unwrap", func() {
	Context("when multiple ObjErrs are added", func() {
		It("should unwrap and extract all ObjErrs correctly", func() {
			testErrs := cos.NewErrs()
			testErrs.Add(&etl.ObjErr{
				ObjName: "obj0",
				Message: "err0",
				Ecode:   404,
			})
			testErrs.Add(&etl.ObjErr{
				ObjName: "obj1",
				Message: "err1",
				Ecode:   500,
			})
			testErrs.Add(&etl.ObjErr{
				ObjName: "obj2",
				Message: "err2",
				Ecode:   403,
			})

			unwrapped := testErrs.Unwrap()
			Expect(len(unwrapped)).To(Equal(3))

			for i, err := range unwrapped {
				var objErr *etl.ObjErr
				ok := errors.As(err, &objErr)
				Expect(ok).To(BeTrue(), fmt.Sprintf("entry %d should be ObjErr", i))
				Expect(objErr.ObjName).To(Equal(fmt.Sprintf("obj%d", i)))
				Expect(objErr.Message).To(Equal(fmt.Sprintf("err%d", i)))
			}
		})
	})
})

func TestValidatePath(t *testing.T) {
	valid := []string{
		"",
		"a",
		"a.b",
		".git",
		"..foo",
		"foo..",
		"a../b",
		"a/~/b",
		"a/.../b",
		"a/",
	}
	for _, path := range valid {
		if err := cos.ValidateRname(path); err != nil {
			t.Errorf("ValidateRname(%q): unexpected error: %v", path, err)
		}
	}

	invalid := []string{
		".",
		"..",
		"./a",
		"../a",
		"a/.",
		"a/..",
		"a/./b",
		"a/../b",
		"~/a",
	}
	for _, path := range invalid {
		if err := cos.ValidateRname(path); err == nil {
			t.Errorf("ValidateRname(%q): expected error", path)
		}
	}

	tests := []struct {
		name string
		err  error
		want string
	}{
		{"empty-object", cos.ValidateOname(""), `invalid object name ""`},
		{"trailing-object", cos.ValidateWname("a/"), `invalid object name "a/"`},
		{"trailing-archpath", cos.ValidateArchpath("a/"), `invalid archpath "a/"`},
		{
			"prefix-context",
			cos.ValidatePrefix(apc.BadLsoRequest, "a/.."),
			apc.BadLsoRequest + ": invalid prefix \"a/..\"",
		},
	}
	for _, tc := range tests {
		if tc.err == nil {
			t.Errorf("%s: expected error", tc.name)
		} else if got := tc.err.Error(); got != tc.want {
			t.Errorf("%s: expected %q, got %q", tc.name, tc.want, got)
		}
	}

	if err := cos.ValidateWname(""); err != nil {
		t.Errorf("ValidateWname(empty): unexpected error: %v", err)
	}
	if err := cos.ValidateArchpath(""); err != nil {
		t.Errorf("ValidateArchpath(empty): unexpected error: %v", err)
	}
}

func TestIsIOError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"eio", syscall.EIO, true},
		{"enospc", syscall.ENOSPC, true},
		{"enodev", syscall.ENODEV, true},
		{"enotdir", syscall.ENOTDIR, true},
		{"erofs", syscall.EROFS, true},
		{"short-write", io.ErrShortWrite, true},
		{"ebadmsg", syscall.EBADMSG, false},
		{"econnreset", syscall.ECONNRESET, false},
		{"epipe", syscall.EPIPE, false},
		{"enoent", syscall.ENOENT, false},
		{"eacces", syscall.EACCES, false},
		{"canceled", context.Canceled, false},
		{"rename", &cos.ErrMv{}, false},
		{"joined-eio", errors.Join(os.NewSyscallError("sendfile", syscall.EBADMSG), syscall.EIO), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			se := os.NewSyscallError("sendfile", tc.err)
			for _, err := range []error{
				tc.err,
				fmt.Errorf("wrapped: %w", tc.err),
				se,
				&os.PathError{Op: "read", Path: "object", Err: se},
				&net.OpError{Op: "readfrom", Net: "tcp", Err: se},
				errors.Join(errors.New("other"), se),
			} {
				if got := cos.IsIOError(err); got != tc.want {
					t.Errorf("IsIOError(%v) = %t, want %t", err, got, tc.want)
				}
			}
		})
	}
}

func TestIsClientGone(t *testing.T) {
	for _, err := range []error{
		syscall.EPIPE,
		syscall.ECONNRESET,
		syscall.ECONNABORTED,
		context.Canceled,
		&net.OpError{Op: "readfrom", Net: "tcp", Err: os.NewSyscallError("sendfile", syscall.EBADMSG)}, // kTLS
		&net.OpError{Op: "write", Net: "tcp", Err: os.NewSyscallError("write", syscall.EBADMSG)},       // ditto
	} {
		if !cos.IsClientGone(fmt.Errorf("wrapped: %w", err)) {
			t.Errorf("wrapped %q not classified as client-gone", err)
		}
	}
	for _, err := range []error{
		nil,
		errors.New("some other error"),
		syscall.ECONNREFUSED,
		context.DeadlineExceeded,
		syscall.EBADMSG,
		&os.PathError{Op: "read", Path: "object", Err: os.NewSyscallError("read", syscall.EBADMSG)},
		// local read error wrapped by TCPConn.ReadFrom (copy fallback)
		&net.OpError{Op: "readfrom", Net: "tcp", Err: &fs.PathError{Op: "read", Path: "object", Err: syscall.EBADMSG}},
		// EBADMSG outside net.OpError
		errors.Join(os.NewSyscallError("read", syscall.EBADMSG), &net.OpError{Op: "write", Net: "tcp", Err: errors.New("other")}),
	} {
		if cos.IsClientGone(err) {
			t.Errorf("%v incorrectly classified as client-gone", err)
		}
	}
}
