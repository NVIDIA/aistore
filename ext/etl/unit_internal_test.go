//go:build etl

// Package etl provides utilities to initialize and use transformation pods.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package etl

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/k8s"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/xact/xreg"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/watch"
)

//
// comm ---------------------------------------------------------------------
//

var _ = Describe("CommunicatorTest", func() {
	var (
		tmpDir            string
		comm              httpCommunicator
		transformerServer *httptest.Server
		targetServer      *httptest.Server
		proxyServer       *httptest.Server

		dataSize      = int64(50 * cos.MiB)
		transformData = make([]byte, dataSize)

		bck                      = cmn.Bck{Name: "commBck", Provider: apc.AIS, Ns: cmn.NsGlobal}
		objName                  = "commObj"
		etlTransformArgs         = "{\"from_time\":2.43,\"to_time\":3.43}"
		expectedEtlTransformArgs = ""
		paramLatestVer           = "false"
		clusterBck               = meta.NewBck(
			bck.Name, bck.Provider, bck.Ns,
			&cmn.Bprops{Cksum: cmn.CksumConf{Type: cos.ChecksumCesXxh}},
		)
		bmdMock = mock.NewBaseBownerMock(clusterBck)
	)

	BeforeEach(func() {
		// Generate random data.
		_, err := cryptorand.Read(transformData)
		Expect(err).NotTo(HaveOccurred())

		// Initialize the filesystem and directories.
		tmpDir, err = os.MkdirTemp("", "")
		Expect(err).NotTo(HaveOccurred())

		mpath := filepath.Join(tmpDir, "mpath")
		err = cos.CreateDir(mpath)
		Expect(err).NotTo(HaveOccurred())
		fs.NewTestMFS(nil)
		_, err = fs.AddTestMpath(mpath, "daeID")
		Expect(err).NotTo(HaveOccurred())

		_ = mock.NewTarget(bmdMock)
		// cluster.InitLomLocker(tMock)

		// Create an object.
		lom := &core.LOM{ObjName: objName}
		err = lom.InitBck(clusterBck)
		Expect(err).NotTo(HaveOccurred())
		err = createRandomFile(lom.FQN, dataSize)
		Expect(err).NotTo(HaveOccurred())
		lom.SetAtimeUnix(time.Now().UnixNano())
		lom.SetSize(dataSize)
		err = lom.Persist()
		Expect(err).NotTo(HaveOccurred())

		// Initialize the HTTP servers.
		transformerServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			receivedEtlTransformArgs := r.URL.Query().Get(apc.QparamETLTransformArgs)
			Expect(receivedEtlTransformArgs).To(Equal(expectedEtlTransformArgs))

			switch r.Method {
			case http.MethodGet: // hpull
				latestVer, err := cos.ParseBool(r.URL.Query().Get(apc.QparamLatestVer))
				Expect(err).NotTo(HaveOccurred())
				Expect(latestVer).To(BeFalse(), "Expected 'latestVer' parameter in hpull")

			case http.MethodPut: // hpush
				hasLatestVer := r.URL.Query().Has(apc.QparamLatestVer)
				// 'latestVer' should not be passed to ETL in hpush since targets handle synchronization during read.
				Expect(hasLatestVer).To(BeFalse(), "Unexpected 'latestVer' parameter in hpush; sync is handled by the target.")
			}

			_, err := w.Write(transformData)
			Expect(err).NotTo(HaveOccurred())
		}))
		targetServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			receivedEtlTransformArgs := r.URL.Query().Get(apc.QparamETLTransformArgs)
			ver := r.URL.Query().Get(apc.QparamLatestVer)
			val, err := cos.ParseBool(ver)
			Expect(err).NotTo(HaveOccurred())
			Expect(val).To(BeFalse())

			_, ecode, err := comm.InlineTransform(w, r, lom, &InlineTransArgs{
				LatestVer:     val,
				TransformArgs: receivedEtlTransformArgs,
				Pipeline:      nil,
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(ecode).To(Equal(0))
		}))
		proxyServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			redirectURL := targetServer.URL + r.URL.Path + "?"
			if r.URL.RawQuery != "" {
				redirectURL += r.URL.RawQuery + "&"
			}
			http.Redirect(w, r, redirectURL, http.StatusMovedPermanently)
		}))
	})

	AfterEach(func() {
		_ = os.RemoveAll(tmpDir)
		proxyServer.Close()
		transformerServer.Close()
		targetServer.Close()
	})

	tests := []string{Hpush, Hpull}

	for _, testType := range []string{"inline", "offline"} {
		for _, commType := range tests {
			It("should perform "+testType+" transformation "+commType, func() {
				msg := &ETLSpecMsg{
					InitMsgBase: InitMsgBase{
						CommTypeX:   commType,
						InitTimeout: cos.Duration(DefaultInitTimeout),
					},
				}
				xetl := &XactETL{}
				xid := cos.GenUUID()
				xetl.InitBase(context.Background(), xid, apc.ActETLInline, nil)

				switch msg.CommType() {
				case Hpush:
					pc := &pushComm{}
					pc.msg, pc.podURI, pc.xctn = msg, transformerServer.URL, xetl
					pc.client = &http.Client{}
					comm = pc
				case Hpull:
					rc := &redirectComm{}
					rc.msg, rc.podURI, rc.xctn = msg, transformerServer.URL, xetl
					rc.client = &http.Client{}
					comm = rc
				}

				switch testType {
				case "inline":
					q := url.Values{}
					q.Add(apc.QparamETLTransformArgs, etlTransformArgs)
					expectedEtlTransformArgs = etlTransformArgs

					q.Add(apc.QparamLatestVer, paramLatestVer)
					resp, err := http.Get(cos.JoinQuery(proxyServer.URL, q))
					Expect(err).NotTo(HaveOccurred())
					defer resp.Body.Close()

					b, err := cos.ReadAll(resp.Body)
					Expect(err).NotTo(HaveOccurred())
					Expect(len(b)).To(Equal(len(transformData)))
					Expect(b).To(Equal(transformData))
				case "offline":
					lom := &core.LOM{ObjName: objName}
					err := lom.InitBck(clusterBck)
					Expect(err).NotTo(HaveOccurred())

					expectedEtlTransformArgs = ""
					resp := comm.OfflineTransform(lom, false, false, nil)
					Expect(resp.Err).NotTo(HaveOccurred())
					defer resp.R.Close()

					b, err := cos.ReadAll(resp.R)
					Expect(err).NotTo(HaveOccurred())
					Expect(len(b)).To(Equal(len(transformData)))
				}
			})
		}
	}

	It("Process download job", func() {
		realURL := "https://storage.googleapis.com/minikube/iso/minikube-v0.23.0.iso.sha256"

		// Create an ETL server that downloads and returns data
		etlServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			Expect(r.Method).To(Equal(http.MethodPost))
			Expect(r.URL.Path).To(Equal("/" + apc.ETLDownload))

			origURL := r.URL.Query().Get(apc.QparamOrigURL)
			Expect(origURL).To(Equal(realURL))

			resp, err := http.Get(origURL)
			Expect(err).NotTo(HaveOccurred())
			defer resp.Body.Close()

			// Stream the data back
			w.WriteHeader(http.StatusOK)

			// buffsize based on content length
			bufSize := int64(4096)
			if resp.ContentLength > 0 && resp.ContentLength < 1024*1024 {
				bufSize = resp.ContentLength
			}
			cos.CopyBuffer(w, resp.Body, make([]byte, bufSize))
		}))
		defer etlServer.Close()

		msg := &ETLSpecMsg{
			InitMsgBase: InitMsgBase{
				CommTypeX:   Hpush,
				InitTimeout: cos.Duration(DefaultInitTimeout),
			},
		}
		pc := &pushComm{}
		pc.msg = msg
		pc.podURI = etlServer.URL
		pc.client = &http.Client{}

		// Test ProcessDownloadJob
		ctx := &ETLObjDownloadCtx{
			ObjName: "minikube.sha256",
			Link:    realURL,
			ETLArgs: "",
		}

		// Get data via ETL webserver download endpoint
		etlReader, ecode, err := pc.ProcessDownloadJob(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(ecode).To(Equal(http.StatusOK))
		Expect(etlReader).NotTo(BeNil())
		defer etlReader.Close()

		// Get same data using normal HTTP client
		directResp, err := http.Get(realURL)
		Expect(err).NotTo(HaveOccurred())
		defer directResp.Body.Close()

		// compare both paths
		etlData, err := io.ReadAll(etlReader)
		Expect(err).NotTo(HaveOccurred())

		directData, err := io.ReadAll(directResp.Body)
		Expect(err).NotTo(HaveOccurred())

		Expect(bytes.Equal(etlData, directData)).To(BeTrue())
	})

	// ---------------------------------------------------------------------------
	// doWithTimeout: timeout is fatal — no retry
	// ---------------------------------------------------------------------------
	It("doWithTimeout does not retry on timeout", func() {
		const objTimeout = 200 * time.Millisecond

		// Slow server: sleeps much longer than objTimeout, counts requests.
		var reqCount atomic.Int32
		slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reqCount.Add(1)
			time.Sleep(10 * objTimeout)
			w.WriteHeader(http.StatusOK)
		}))
		defer slow.Close()

		bc := &baseComm{client: &http.Client{Timeout: objTimeout}}
		reqArgs := &cmn.HreqArgs{Method: http.MethodPut, Base: slow.URL, Path: "/"}

		_, _, err := bc.doWithTimeout(reqArgs, nil)

		Expect(err).To(HaveOccurred())
		Expect(cos.IsErrClientTimeout(err)).To(BeTrue(), "expected timeout error, got: %v", err)
		// reqCount is the authoritative proof: exactly one attempt means no retry.
		Expect(reqCount.Load()).To(Equal(int32(1)), "server received %d requests; expected exactly 1 (no retry on timeout)", reqCount.Load())
	})

	// ---------------------------------------------------------------------------
	// retryer: connection reset is a soft error — retry up to SoftErr limit,
	// fail when exhausted. Tests bypass doWithTimeout's hardcoded Sleep so they
	// run instantly regardless of the retry count.
	// ---------------------------------------------------------------------------
	for _, tc := range []struct {
		failFirst int
		softErr   int
		wantErr   bool
	}{
		{failFirst: 1, softErr: retryConnSoftErr, wantErr: false},                   // succeeds after 1 reset
		{failFirst: 2, softErr: retryConnSoftErr, wantErr: false},                   // succeeds after 2 resets
		{failFirst: 3, softErr: retryConnSoftErr, wantErr: false},                   // beyond old limit of 3
		{failFirst: 4, softErr: retryConnSoftErr, wantErr: false},                   // beyond old limit of 3
		{failFirst: 3, softErr: 2, wantErr: true},                                   // exhausted: 3 resets > SoftErr=2
		{failFirst: retryConnSoftErr + 1, softErr: retryConnSoftErr, wantErr: true}, // exhausted: SoftErr+1 resets > SoftErr
	} {
		desc := fmt.Sprintf("failFirst=%d softErr=%d wantErr=%v", tc.failFirst, tc.softErr, tc.wantErr)
		It("retryer on connection reset: "+desc, func() {
			var reqCount atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				n := reqCount.Add(1)
				if int(n) <= tc.failFirst {
					hj, ok := w.(http.Hijacker)
					Expect(ok).To(BeTrue())
					conn, _, _ := hj.Hijack()
					conn.(*net.TCPConn).SetLinger(0) // RST instead of FIN
					conn.Close()
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			rtyr := &retryer{
				client:  &http.Client{},
				reqArgs: &cmn.HreqArgs{Method: http.MethodPut, Base: srv.URL, Path: "/"},
			}
			args := &cmn.RetryArgs{
				Call:    rtyr.call,
				IsFatal: cos.IsErrClientTimeout,
				SoftErr: tc.softErr,
				Sleep:   0, // no sleep — tests run instantly
			}
			_, err := args.Do()

			if tc.wantErr {
				Expect(err).To(HaveOccurred(), "expected exhaustion error for failFirst=%d", tc.failFirst)
				Expect(reqCount.Load()).To(Equal(int32(tc.softErr+1)),
					"expected exactly SoftErr+1=%d attempts before giving up", tc.softErr+1)
			} else {
				Expect(err).NotTo(HaveOccurred())
				Expect(reqCount.Load()).To(Equal(int32(tc.failFirst+1)),
					"expected %d total requests (first %d reset, last succeeded)", tc.failFirst+1, tc.failFirst)
			}
		})
	}

	// ---------------------------------------------------------------------------
	// retryer: ETL → AIS retry contract — 503 + `Ais-Etl-Retry-Reason:
	// direct-put-transient` is a soft error: replay the PUT against the
	// LOM-backed (replayable) body. Other 5xx status codes (or 503 without the
	// header) surface to the caller without retry.
	// ---------------------------------------------------------------------------
	mkGetBody := func(payload []byte) (getBodyFunc, *atomic.Int32) {
		var bodyCount atomic.Int32
		return func() core.ReadResp {
			bodyCount.Add(1)
			return core.ReadResp{
				R:   cos.NopOpener(io.NopCloser(bytes.NewReader(payload))),
				OAH: &cos.SimpleOAH{Size: int64(len(payload))},
			}
		}, &bodyCount
	}

	It("retryer on 503 + direct-put-transient header: retries and succeeds", func() {
		var reqCount atomic.Int32
		failFirst := 2
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n := reqCount.Add(1)
			if int(n) <= failFirst {
				w.Header().Set(apc.HdrETLRetryReason, apc.ETLRetryReasonDirectPutTransient)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		getBody, bodyCount := mkGetBody([]byte("payload"))
		rtyr := &retryer{
			client:  &http.Client{},
			reqArgs: &cmn.HreqArgs{Method: http.MethodPut, Base: srv.URL, Path: "/"},
			getBody: getBody,
		}
		args := &cmn.RetryArgs{Call: rtyr.call, SoftErr: 5, Sleep: 0}
		_, err := args.Do()

		Expect(err).NotTo(HaveOccurred())
		Expect(reqCount.Load()).To(Equal(int32(failFirst + 1)))
		// Each attempt must obtain a fresh body — proves the LOM-backed source
		// was replayed, not the original (one-shot) reader.
		Expect(bodyCount.Load()).To(Equal(int32(failFirst + 1)))
	})

	It("retryer on 503 + direct-put-transient header: exhausts soft budget", func() {
		var reqCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reqCount.Add(1)
			w.Header().Set(apc.HdrETLRetryReason, apc.ETLRetryReasonDirectPutTransient)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		getBody, _ := mkGetBody([]byte("payload"))
		rtyr := &retryer{
			client:  &http.Client{},
			reqArgs: &cmn.HreqArgs{Method: http.MethodPut, Base: srv.URL, Path: "/"},
			getBody: getBody,
		}
		args := &cmn.RetryArgs{Call: rtyr.call, SoftErr: 2, Sleep: 0}
		_, err := args.Do()

		Expect(err).To(HaveOccurred())
		Expect(reqCount.Load()).To(Equal(int32(3))) // SoftErr+1 attempts
	})

	It("retryer on 503 without retry-reason header: not retried", func() {
		var reqCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reqCount.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		getBody, _ := mkGetBody([]byte("payload"))
		rtyr := &retryer{
			client:  &http.Client{},
			reqArgs: &cmn.HreqArgs{Method: http.MethodPut, Base: srv.URL, Path: "/"},
			getBody: getBody,
		}
		args := &cmn.RetryArgs{Call: rtyr.call, SoftErr: 5, Sleep: 0}
		_, err := args.Do()

		Expect(err).NotTo(HaveOccurred(), "non-2xx with no header is a status, not a retryable error")
		Expect(rtyr.resp.StatusCode).To(Equal(http.StatusServiceUnavailable))
		Expect(reqCount.Load()).To(Equal(int32(1)))
	})

	It("retryer on 502 with retry-reason header: not retried (only 503 honored)", func() {
		var reqCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reqCount.Add(1)
			w.Header().Set(apc.HdrETLRetryReason, apc.ETLRetryReasonDirectPutTransient)
			w.WriteHeader(http.StatusBadGateway)
		}))
		defer srv.Close()

		getBody, _ := mkGetBody([]byte("payload"))
		rtyr := &retryer{
			client:  &http.Client{},
			reqArgs: &cmn.HreqArgs{Method: http.MethodPut, Base: srv.URL, Path: "/"},
			getBody: getBody,
		}
		args := &cmn.RetryArgs{Call: rtyr.call, SoftErr: 5, Sleep: 0}
		_, err := args.Do()

		Expect(err).NotTo(HaveOccurred())
		Expect(rtyr.resp.StatusCode).To(Equal(http.StatusBadGateway))
		Expect(reqCount.Load()).To(Equal(int32(1)))
	})

	// ---------------------------------------------------------------------------
	// offline transform: 204 (direct put) takes its size from `Ais-Direct-Put-Length`;
	// a missing or invalid header yields zero. Other responses keep the body size.
	// ---------------------------------------------------------------------------
	for _, commType := range []string{Hpush, Hpull} {
		for _, tc := range []struct {
			hdr    string // Ais-Direct-Put-Length ("" - not set)
			body   []byte
			status int
			size   int64 // expected
		}{
			{status: http.StatusNoContent, hdr: "12345", size: 12345},
			{status: http.StatusNoContent, hdr: "0", size: 0},
			{status: http.StatusNoContent, hdr: "", size: 0},
			{status: http.StatusNoContent, hdr: "abc", size: 0},
			{status: http.StatusNoContent, hdr: "99999999999999999999", size: 0}, // overflows int64
			{status: http.StatusNoContent, hdr: "-1", size: 0},
			{status: http.StatusOK, hdr: "12345", body: []byte("transformed"), size: int64(len("transformed"))},
		} {
			desc := fmt.Sprintf("%s: status=%d, %s=%q", commType, tc.status, apc.HdrDirectPutLength, tc.hdr)
			It("offline transform size: "+desc, func() {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if tc.hdr != "" {
						w.Header().Set(apc.HdrDirectPutLength, tc.hdr)
					}
					w.WriteHeader(tc.status)
					if len(tc.body) > 0 {
						_, err := w.Write(tc.body)
						Expect(err).NotTo(HaveOccurred())
					}
				}))
				defer srv.Close()

				msg := &ETLSpecMsg{
					InitMsgBase: InitMsgBase{
						CommTypeX:   commType,
						InitTimeout: cos.Duration(DefaultInitTimeout),
					},
				}
				xetl := &XactETL{}
				xetl.InitBase(context.Background(), cos.GenUUID(), apc.ActETLInline, nil)
				switch commType {
				case Hpush:
					pc := &pushComm{}
					pc.msg, pc.podURI, pc.xctn, pc.client = msg, srv.URL, xetl, &http.Client{}
					comm = pc
				case Hpull:
					rc := &redirectComm{}
					rc.msg, rc.podURI, rc.xctn, rc.client = msg, srv.URL, xetl, &http.Client{}
					comm = rc
				}

				lom := &core.LOM{ObjName: objName}
				Expect(lom.InitBck(clusterBck)).NotTo(HaveOccurred())
				Expect(lom.Load(false /*cache it*/, false /*locked*/)).NotTo(HaveOccurred())

				resp := comm.OfflineTransform(lom, false, false, nil)

				Expect(resp.Ecode).To(Equal(tc.status))
				Expect(resp.OAH.Lsize()).To(Equal(tc.size))
				Expect(lom.Lsize()).To(Equal(dataSize), "source object size must not change")
				if tc.status == http.StatusNoContent {
					Expect(resp.Err).To(Equal(cmn.ErrSkip))
					Expect(resp.R).To(BeNil())
					return
				}
				Expect(resp.Err).NotTo(HaveOccurred())
				b, err := cos.ReadAll(resp.R)
				resp.R.Close()
				Expect(err).NotTo(HaveOccurred())
				Expect(b).To(Equal(tc.body))
			})
		}
	}
})

// Creates a file with random content.
func createRandomFile(fileName string, size int64) error {
	b := make([]byte, size)
	if _, err := cryptorand.Read(b); err != nil {
		return err
	}
	f, err := cos.CreateFile(fileName)
	if err != nil {
		return err
	}
	defer f.Close()
	n, err := f.Write(b)
	if err != nil {
		return err
	}
	if int64(n) != size {
		return fmt.Errorf("could not write %d bytes, wrote %d bytes", size, n)
	}
	return nil
}

//
// pod watcher --------------------------------------------------------------
//

const (
	reasonFmt  = "%s-reason-%d"
	messageFmt = "%s-message-%d"
)

var _ = Describe("ETLPodWatcherTest", func() {
	var (
		mockWatcher *mockWatcher
		pw          *podWatcher
	)

	xreg.Init()
	hk.Init(false)

	BeforeEach(func() {
		// simulate the pw.start() procedure with a mocked watcher to avoid real K8s API get involved
		xctn := mock.NewXact(apc.ActETLInline)
		pw = newPodWatcher("test-pod", xctn)
		mockWatcher = newMockWatcher()
		pw.watcher = mockWatcher
		pw.stopCh = cos.NewStopCh()
		pw.podCtx, pw.podCtxCancel = context.WithCancel(context.Background())
		go pw.processEvents()
	})

	AfterEach(func() {
		if !mockWatcher.stopped {
			pw.stop(false)
		}
	})

	Context("Sequential Events", func() {
		It("Single Waiting Event", func() {
			ps := k8s.PodStatus{CtrName: "server", State: ctrWaiting, Reason: "test-reason", Message: "test-message"}
			mockWatcher.send("main", ps, 0)
			pw.stop(true)

			Expect(mockWatcher.stopped).To(BeTrue(), "mock watcher is not stopped after pw.stop() called")
			Expect(pw.podCtx.Done()).To(BeClosed(), "pw.podCtx.Done() is not closed after pw.stop() called")

			Expect(pw.GetPodStatus()).To(Equal(ps))
		})
		It("Multiple Waiting Events", func() {
			var (
				numEvents = 10
				testName  = "multiple-waiting-events"
			)
			for i := range numEvents {
				ps := k8s.PodStatus{CtrName: "server", State: ctrWaiting, Reason: fmt.Sprintf(reasonFmt, testName, i), Message: fmt.Sprintf(messageFmt, testName, i)}
				mockWatcher.send("main", ps, 0)
			}
			pw.stop(true)

			Expect(mockWatcher.stopped).To(BeTrue(), "mock watcher is not stopped after pw.stop() called")
			Expect(pw.podCtx.Done()).To(BeClosed(), "pw.podCtx.Done() is not closed after pw.stop() called")

			Expect(pw.GetPodStatus().CtrName).To(Equal("server"))
			Expect(pw.GetPodStatus().State).To(Equal(ctrWaiting))
			Expect(pw.GetPodStatus().Reason).To(Equal(fmt.Sprintf(reasonFmt, testName, numEvents-1)))
			Expect(pw.GetPodStatus().Message).To(Equal(fmt.Sprintf(messageFmt, testName, numEvents-1)))
		})
		It("Discard Unknown Events", func() {
			var (
				numEvents = 3
				testName  = "discard-unknown-events"
			)
			for i := range numEvents {
				ps := k8s.PodStatus{CtrName: "server", State: ctrWaiting, Reason: fmt.Sprintf(reasonFmt, testName, i), Message: fmt.Sprintf(messageFmt, testName, i)}
				mockWatcher.send("main", ps, 0)
			}

			// add unknown events, should all be discarded
			for range numEvents {
				mockWatcher.resultChan <- watch.Event{Object: nil}
			}
			pw.stop(true)

			Expect(mockWatcher.stopped).To(BeTrue(), "mock watcher is not stopped after pw.stop() called")
			Expect(pw.podCtx.Done()).To(BeClosed(), "pw.podCtx.Done() is not closed after pw.stop() called")

			Expect(pw.GetPodStatus().CtrName).To(Equal("server"))
			Expect(pw.GetPodStatus().State).To(Equal(ctrWaiting))
			Expect(pw.GetPodStatus().Reason).To(Equal(fmt.Sprintf(reasonFmt, testName, numEvents-1)))
			Expect(pw.GetPodStatus().Message).To(Equal(fmt.Sprintf(messageFmt, testName, numEvents-1)))
		})
	})

	Context("Graceful Termination", func() {
		It("Simple Termination", func() {
			var (
				numEvents = 3
				testName  = "simple-termination"
			)
			for i := range numEvents {
				ps := k8s.PodStatus{CtrName: "server", State: ctrWaiting, Reason: fmt.Sprintf(reasonFmt, testName, i), Message: fmt.Sprintf(messageFmt, testName, i)}
				mockWatcher.send("main", ps, 0)
			}

			for i := range numEvents {
				ps := k8s.PodStatus{CtrName: "server", State: ctrTerminated, Reason: fmt.Sprintf(reasonFmt, testName, i), Message: fmt.Sprintf(messageFmt, testName, i), ExitCode: 1}
				mockWatcher.send("main", ps, 1)
			}
			pw.stop(true)

			Expect(mockWatcher.stopped).To(BeTrue(), "mock watcher is not stopped after pw.stop() called")
			Expect(pw.podCtx.Done()).To(BeClosed(), "pw.podCtx.Done() is not closed after pw.stop() called")

			Expect(pw.GetPodStatus().CtrName).To(Equal("server"))
			Expect(pw.GetPodStatus().State).To(Equal(ctrTerminated))
			// the captured pod status should stay as the first received Terminated state event (number 0),
			// since the pod watcher goroutine exits on the first termination state change with non-zero exit code
			Expect(pw.GetPodStatus().Reason).To(Equal(fmt.Sprintf(reasonFmt, testName, 0)))
			Expect(pw.GetPodStatus().Message).To(Equal(fmt.Sprintf(messageFmt, testName, 0)))
		})
		It("Init Container Termination", func() {
			ps := k8s.PodStatus{CtrName: "server-deps", State: ctrTerminated, Reason: "init-container-termination-reason", Message: "init-container-termination-message", ExitCode: 1}
			mockWatcher.send("init", ps, 1)
			pw.stop(true)

			Expect(mockWatcher.stopped).To(BeTrue(), "mock watcher is not stopped after pw.stop() called")
			Expect(pw.podCtx.Done()).To(BeClosed(), "pw.podCtx.Done() is not closed after pw.stop() called")

			Expect(pw.GetPodStatus()).To(Equal(ps))
		})
		It("Manually Stopped without Wait", func() {
			ps := k8s.PodStatus{CtrName: "server", State: ctrTerminated, Reason: "manual-stop-reason", Message: "manual-stop-message"}
			mockWatcher.send("main", ps, 0)
			pw.stop(false) // stop without wait

			Expect(mockWatcher.stopped).To(BeTrue(), "mock watcher is not stopped after pw.stop() called")
			Expect(pw.podCtx.Done()).To(BeClosed(), "pw.podCtx.Done() is not closed after pw.stop() called")

			Expect(pw.GetPodStatus()).To(SatisfyAny(
				Equal(ps),
				Equal(k8s.PodStatus{}),
			))
		})
	})
})

/////////////////
// mockWatcher //
/////////////////

type mockWatcher struct {
	resultChan chan watch.Event
	stopped    bool
}

// interface guard
var _ watch.Interface = (*mockWatcher)(nil)

func (mw *mockWatcher) Stop() {
	mw.stopped = true
	close(mw.resultChan)
}

func (mw *mockWatcher) ResultChan() <-chan watch.Event {
	return mw.resultChan
}

func newMockWatcher() *mockWatcher {
	return &mockWatcher{
		resultChan: make(chan watch.Event, 10),
	}
}

// send a mock K8s API event response to the resultChan
func (mw *mockWatcher) send(source string, ps k8s.PodStatus, exitCode int32) {
	var cs = corev1.ContainerStatus{Name: ps.CtrName}

	// Assign the appropriate container state
	switch ps.State {
	case ctrWaiting:
		cs.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: ps.Reason, Message: ps.Message}}
	case ctrRunning:
		cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	case ctrTerminated:
		cs.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: ps.Reason, Message: ps.Message, ExitCode: exitCode}}
	default:
		Fail(fmt.Sprintf("Fail to send mock event. Unexpected container state: %q", ps.State))
	}

	// Send the event to resultChan based on source
	switch source {
	case "init":
		mw.resultChan <- watch.Event{
			Object: &corev1.Pod{
				Status: corev1.PodStatus{InitContainerStatuses: []corev1.ContainerStatus{cs}},
			},
		}
	case "main":
		mw.resultChan <- watch.Event{
			Object: &corev1.Pod{
				Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{cs}},
			},
		}
	default:
		Fail(fmt.Sprintf("Fail to send mock event. Unexpected container source: %q", source))
	}
}
