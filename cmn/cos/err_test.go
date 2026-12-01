// Package cos_test: unit tests
/*
 * Copyright (c) 2025-2026, NVIDIA CORPORATION. All rights reserved.
 */
package cos_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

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

// a real HTTP/2 client that resets the stream mid-response; the handler's write
// error must classify as client-gone
func TestIsClientGoneHTTP2(t *testing.T) {
	var (
		errCh = make(chan error, 1)
		buf   = make([]byte, 32*cos.KiB)
		rbuf  = make([]byte, len(buf))
	)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for {
			if _, err := w.Write(buf); err != nil {
				errCh <- err
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 2 {
		t.Fatalf("expected HTTP/2, got %s", resp.Proto)
	}
	if _, err := io.ReadFull(resp.Body, rbuf); err != nil {
		t.Fatal(err)
	}
	cancel() // resets the stream
	resp.Body.Close()

	select {
	case err := <-errCh:
		if !cos.IsClientGone(err) {
			t.Fatalf("HTTP/2 write error %q (%T) not classified as client-gone", err, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the handler's write error")
	}
}

func TestIsClientGone(t *testing.T) {
	for _, err := range []error{
		errors.New("http2: stream closed"),
		errors.New("client disconnected"),
		syscall.EPIPE,
		syscall.ECONNRESET,
		syscall.ECONNABORTED,
		context.Canceled,
	} {
		if !cos.IsClientGone(fmt.Errorf("wrapped: %w", err)) {
			t.Errorf("wrapped %q not classified as client-gone", err)
		}
	}
	for _, err := range []error{
		nil,
		errors.New("some other error"),
		errors.New("backend: client disconnected"),
		syscall.ECONNREFUSED,
		context.DeadlineExceeded,
	} {
		if cos.IsClientGone(err) {
			t.Errorf("%v incorrectly classified as client-gone", err)
		}
	}
}
