// Package dload implements functionality to download resources into AIS cluster from external source.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package dload

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/kvdb"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/hk"
)

//
// infostore ----------------------------------------------------------------
//

func TestDownloadHandoffJobLifecycle(t *testing.T) {
	previousStore := g.store
	g.store = &infoStore{dljobs: make(map[string]*dljob)}
	t.Cleanup(func() { g.store = previousStore })

	xdl := &Xact{dispatcher: &dispatcher{workCh: make(chan jobif)}}
	job := &singleDlJob{sliceDlJob: sliceDlJob{
		baseDlJob: baseDlJob{id: "handoff-lifecycle", xdl: xdl},
	}}

	// With no receiver the submission must time out. Rejection must leave
	// neither a status record nor a phantom running job in list responses.
	_, status, _ := xdl.Download(job)
	if status != http.StatusTooManyRequests {
		t.Fatalf("expected HTTP 429, got %d", status)
	}
	if _, err := g.store.getJob(job.ID()); !errors.Is(err, errJobNotFound) {
		t.Fatalf("rejected job remains in the store: %v", err)
	}
	for _, activeOnly := range []bool{false, true} {
		if jobs := g.store.getList(&request{onlyActive: activeOnly}); len(jobs) != 0 {
			t.Fatalf("rejected job remains in list (activeOnly=%t): %d jobs", activeOnly, len(jobs))
		}
	}

	// A subsequent successful handoff must retain its record, already visible
	// when the dispatcher receives the job.
	received := make(chan error, 1)
	stopReceiver := make(chan struct{})
	defer close(stopReceiver)
	store := g.store
	go func() {
		select {
		case accepted := <-xdl.dispatcher.workCh:
			_, err := store.getJob(accepted.ID())
			received <- err
		case <-stopReceiver:
		}
	}()
	resp, status, err := xdl.Download(job)
	if status != http.StatusOK || err != nil || resp != job.ID() {
		t.Fatalf("expected successful handoff, got (%v, %d, %v)", resp, status, err)
	}
	if err := <-received; err != nil {
		t.Fatalf("accepted job was not registered before handoff: %v", err)
	}
}

func TestDownloadHousekeepPreservesLiveJobs(t *testing.T) {
	driver, err := kvdb.NewBuntDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = driver.Close() })
	store := &infoStore{
		downloaderDB: newDownloadDB(driver),
		dljobs:       make(map[string]*dljob),
	}
	now := time.Now()
	for _, id := range []string{"running", "aborting", "recent", "expired"} {
		store.dljobs[id] = &dljob{id: id, startedTime: now.Add(-2 * hk.DayInterval)}
	}
	// An abort request is not completion: workers may still update this job.
	store.dljobs["aborting"].aborted.Store(true)
	store.dljobs["recent"].finishedTime.Store(now)
	store.dljobs["expired"].finishedTime.Store(now.Add(-2 * hk.DayInterval))

	store.housekeep(0)

	for _, id := range []string{"running", "aborting", "recent"} {
		if _, err := store.getJob(id); err != nil {
			t.Errorf("housekeeping removed %s job: %v", id, err)
		}
	}
	if _, err := store.getJob("expired"); !errors.Is(err, errJobNotFound) {
		t.Errorf("housekeeping retained expired job: %v", err)
	}
}

//
// xact ---------------------------------------------------------------------
//

func TestDownloadRejectedHandoff(t *testing.T) {
	// Download uses the package store. Keep this test serial and restore it
	// without starting the database or housekeeping goroutine.
	previousStore := g.store
	g.store = &infoStore{dljobs: make(map[string]*dljob)}
	t.Cleanup(func() { g.store = previousStore })

	// No receiver: the handoff must time out regardless of scheduling or
	// how many jobs the dispatcher would normally admit.
	xdl := &Xact{dispatcher: &dispatcher{workCh: make(chan jobif)}}
	job := &singleDlJob{sliceDlJob: sliceDlJob{
		baseDlJob: baseDlJob{id: "rejected-handoff", xdl: xdl},
	}}

	resp, status, err := xdl.Download(job)
	if status != http.StatusTooManyRequests {
		t.Fatalf("expected HTTP 429, got %d (response %v, error %v)", status, resp, err)
	}
	if err == nil {
		t.Fatal("rejected handoff returned a nil error; the HTTP handler would panic")
	}
	if resp != nil {
		t.Errorf("expected no success response on rejection, got %v", resp)
	}
	if !cmn.IsErrTooManyRequests(err) {
		t.Fatalf("expected a too-many-requests error, got %T: %v", err, err)
	}
}

func TestDownloadRejectedHandoffStopsThrottler(t *testing.T) {
	previousStore := g.store
	g.store = &infoStore{dljobs: make(map[string]*dljob)}
	t.Cleanup(func() { g.store = previousStore })

	xdl := &Xact{dispatcher: &dispatcher{workCh: make(chan jobif)}}
	job := &singleDlJob{sliceDlJob: sliceDlJob{
		baseDlJob: baseDlJob{id: "rejected-throttled", xdl: xdl},
	}}
	job.throt.init(Limits{BytesPerHour: 60 * 1024 * 1024}) // starts goroutine + ticker
	t.Cleanup(job.throt.stop)

	if _, status, _ := xdl.Download(job); status != http.StatusTooManyRequests {
		t.Fatalf("expected HTTP 429, got %d", status)
	}
	select {
	case <-job.throt.stopCh.Listen():
	default:
		t.Fatal("rejected handoff left the job's throttler running")
	}
}

//
// task ---------------------------------------------------------------------
//

type retryTransport struct {
	status, calls int
	failures      int // respond OK afterwards, if specified
}

func (tr *retryTransport) RoundTrip(*http.Request) (*http.Response, error) {
	tr.calls++
	status := tr.status
	if tr.failures > 0 && tr.calls > tr.failures {
		status = http.StatusOK
	}
	return &http.Response{StatusCode: status, Body: http.NoBody}, nil
}

func TestHeadLinkRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prev := g.clientH
		defer func() { g.clientH = prev }()
		for _, test := range []struct {
			tr    retryTransport
			calls int
			ok    bool
		}{
			{retryTransport{status: 503, failures: 2}, 3, true},
			{retryTransport{status: 429}, retryCnt, false},
			{retryTransport{status: 404}, 1, false},
		} {
			g.clientH = &http.Client{Transport: &test.tr}
			resp, err := headLink("http://example.org/object") //nolint:bodyclose // http.NoBody
			if (err == nil) != test.ok || (resp != nil) != test.ok || test.tr.calls != test.calls {
				t.Fatalf("%d: calls %d, err %v", test.tr.status, test.tr.calls, err)
			}
		}
	})
}

func TestDownloadLocalBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prev := g.clientH
		defer func() { g.clientH = prev }()
		tr := &retryTransport{}
		g.clientH = &http.Client{Transport: tr}
		job := &singleDlJob{}
		job.bck = meta.NewBck("test", apc.AIS, cmn.NsGlobal)
		job.timeout = time.Minute
		task := &singleTask{job: job, obj: dlObj{link: "http://example.org/object"}}
		task.init()
		defer task.cancel()

		// 250ms, 500ms, then seven 1s waits, all with jitter
		for _, status := range []int{429, 503} {
			*tr = retryTransport{status: status}
			start := time.Now()
			err := task.downloadLocal(nil)
			herr := cmn.AsErrHTTP(err)
			if herr == nil || herr.Status != status || tr.calls != retryCnt {
				t.Fatalf("%d: calls %d, err %v", status, tr.calls, err)
			}
			if d := time.Since(start); d < 7500*time.Millisecond || d > 8*time.Second {
				t.Fatalf("%d: unexpected total backoff %v", status, d)
			}
		}

		*tr = retryTransport{status: 404}
		if err := task.downloadLocal(nil); err == nil || tr.calls != 1 {
			t.Fatalf("404: calls %d, err %v", tr.calls, err)
		}

		*tr = retryTransport{status: 503}
		start := time.Now()
		time.AfterFunc(time.Millisecond, task.cancel)
		err := task.downloadLocal(nil)
		if !errors.Is(err, context.Canceled) || tr.calls != 1 || time.Since(start) != time.Millisecond {
			t.Fatalf("cancel: calls %d, elapsed %v, err %v", tr.calls, time.Since(start), err)
		}
	})
}
