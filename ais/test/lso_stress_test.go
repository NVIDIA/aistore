// Package integration_test.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package integration_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/tlog"
	"github.com/NVIDIA/aistore/xact"
)

// TestNBIListStress
//   +-- concurrent sessions: page 1 -> page 2 -> ... -> EOF
//   +-- fixed and randomized page sizes
//
// TestNBIListAbortStress
//   +-- same listing workload
//       +-- stop half the sessions by UUID at a random page
//       +-- in NBI mode, race the stop against the next page
//       +-- after stop: retry and continuation must return ErrAborted
//       +-- remaining sessions continue to EOF
//
// TestNBIListRWStress
//   +-- same listing and abort workload at lower concurrency
//   +-- GET, same-size PUT, and evict + cold GET on the same bucket
//
// All three use lsoMode. Every returned page is checked for exact ordered
// names and sizes, a stable UUID, and forward progress.

const lsoStressObjSize = 128

func TestNBIListStress(t *testing.T) {
	runLsoStress(t, false /*abort*/, false /*mixed*/)
}

func TestNBIListAbortStress(t *testing.T) {
	runLsoStress(t, true /*abort*/, false /*mixed*/)
}

func TestNBIListRWStress(t *testing.T) {
	runLsoStress(t, true /*abort*/, true /*mixed*/)
}

type lsoStress struct {
	bp              api.BaseParams
	bck             cmn.Bck
	names           []string
	msg             *apc.LsoMsg
	mode            *lsoMode
	smap            *meta.Smap
	sessions        int
	seed            uint64
	randomPageSizes bool
}

type lsoStressSession struct {
	msg          *apc.LsoMsg
	lastRequest  apc.LsoMsg
	pageSizeRand *rand.Rand
	err          error
	seen         int
	aborted      bool
}

func runLsoStress(t *testing.T, abort, mixed bool) {
	t.Helper()
	tools.CheckSkip(t, &tools.SkipTestArgs{RequiresRemoteCluster: true})
	bck := cmn.Bck{Name: "lso-stress-" + cos.GenTie(), Provider: apc.AIS, Ns: cmn.Ns{UUID: tools.RemoteCluster.UUID}}
	bp := tools.BaseAPIParams(tools.RandomProxyURL(t))
	seed := uint64(time.Now().UnixNano())

	runLsoModes(t, bck, func(t *testing.T, mode *lsoMode) {
		tools.CheckSkip(t, &tools.SkipTestArgs{Long: !mode.nbi})
		perProxy, objects, pageSize := 8, 257, int64(17)
		if !testing.Short() {
			perProxy, objects, pageSize = 64, 1025, 33
		}
		if mixed {
			perProxy = max(perProxy/4, 2)
		}
		smap := tools.GetClusterMap(t, bp.URL)
		proxies := smap.CountActivePs()
		tassert.Fatalf(t, proxies > 0, "no active proxies")
		sessions := min(perProxy*proxies, 512)
		tlog.Logfln("%d concurrent listings across %d proxies (%.1f per proxy on average), %d objects, page size %d",
			sessions, proxies, float64(sessions)/float64(proxies), objects, pageSize)

		tools.CreateBucket(t, bp.URL, bck, nil, true /*cleanup*/)
		m := ioContext{
			t: t, bck: bck, num: objects, prefix: "listed/", fileSize: lsoStressObjSize,
			fixedSize: true, skipRemoteEvict: true,
		}
		m.init(false /*bucket cleanup*/)
		m.puts()
		tassert.Fatalf(t, len(m.objNames) == objects, "seeded %d objects, expected %d", len(m.objNames), objects)
		slices.Sort(m.objNames)
		// Create the inventory before workers read the fixture's inventory map.
		mode.prepare(t, bp, bck, nil, api.ListArgs{})
		msg := &apc.LsoMsg{
			Prefix:   m.prefix,
			Props:    apc.GetPropsNameSize,
			PageSize: pageSize,
		}
		stress := lsoStress{
			bp:       bp,
			bck:      bck,
			names:    m.objNames,
			msg:      msg,
			mode:     mode,
			smap:     smap,
			sessions: sessions,
		}
		for _, tc := range []struct {
			name            string
			seed            uint64
			randomPageSizes bool
		}{
			{name: "fixed", seed: seed},
			{name: "randomized", seed: seed, randomPageSizes: true},
		} {
			name := tc.name
			if abort || tc.randomPageSizes {
				name = fmt.Sprintf("%s-seed-%d", name, tc.seed)
			}
			t.Run(name, func(t *testing.T) {
				stress.seed = tc.seed
				stress.randomPageSizes = tc.randomPageSizes
				if mixed {
					stress.runMixed(t)
				} else {
					stress.runListings(t, abort)
				}
			})
		}
	})
}

func (stress *lsoStress) runListings(t *testing.T, abort bool) {
	t.Helper()
	sessions := make([]lsoStressSession, stress.sessions)
	abortAt := make([]int, len(sessions))
	if abort {
		random := rand.New(cos.NewRandSource(stress.seed))
		for _, session := range random.Perm(len(sessions))[:len(sessions)/2] {
			abortAt[session] = 1 + random.IntN(4)
		}
		tlog.Logfln("stopping %d of %d listings after a random page (seed %d)", len(sessions)/2, len(sessions), stress.seed)
	}
	var listings sync.WaitGroup
	for i := range sessions {
		listings.Go(func() {
			session := &sessions[i]
			if stress.randomPageSizes {
				session.pageSizeRand = rand.New(cos.NewRandSource(stress.seed + uint64(i) + 1))
			}
			stress.runSession(t, session, abortAt[i])
		})
	}
	listings.Wait()

	uuids := make(cos.StrSet, len(sessions))
	owners := make(map[string]int, stress.smap.CountActivePs())
	for i := range sessions {
		session := &sessions[i]
		tassert.Fatalf(t, session.err == nil, "listing %d (%q): %v", i, session.msg.UUID, session.err)
		tassert.Fatalf(t, !uuids.Contains(session.msg.UUID), "listing %d reused UUID %q", i, session.msg.UUID)
		uuids.Set(session.msg.UUID)
		tassert.Fatalf(t, session.aborted == (abortAt[i] > 0), "listing %d: unexpected stop state", i)
		if session.aborted {
			tassert.Fatalf(t, session.seen > 0 && session.seen < len(stress.names), "listing %d stopped at %d of %d objects",
				i, session.seen, len(stress.names))
		} else {
			tassert.Fatalf(t, session.seen == len(stress.names), "listing %d ended at %d of %d objects", i, session.seen, len(stress.names))
		}
		owner, err := stress.smap.HrwProxyTask(session.msg.UUID)
		tassert.CheckFatal(t, err)
		owners[owner.ID()]++
	}
	tlog.Logfln("listing sessions by proxy: %v", owners)
}

func (stress *lsoStress) runSession(t *testing.T, session *lsoStressSession, abortAt int) {
	session.msg = stress.msg.Clone()
	for page := 1; page <= len(stress.names)+1; page++ {
		session.err = stress.listPage(t, session)
		if session.err != nil || session.msg.ContinuationToken == "" {
			return
		}
		if page == abortAt {
			session.err = stress.abortListing(t, session)
			session.aborted = session.err == nil
			return
		}
	}
	session.err = fmt.Errorf("listing exceeded %d continuation pages", len(stress.names))
}

func (stress *lsoStress) abortListing(t *testing.T, session *lsoStressSession) error {
	t.Helper()
	uuid := session.msg.UUID
	stop := &xact.ArgsMsg{ID: uuid, Kind: apc.ActList}
	if stress.mode.nbi {
		var wg sync.WaitGroup
		var stopErr error
		wg.Go(func() {
			stopErr = api.AbortXaction(stress.bp, stop)
		})
		err := stress.listPage(t, session)
		wg.Wait()
		if stopErr != nil {
			return fmt.Errorf("stop listing %s: %w", uuid, stopErr)
		}
		if err != nil && !isLsoStressAborted(err) {
			return fmt.Errorf("page concurrent with stop: %w", err)
		}
	} else if err := api.AbortXaction(stress.bp, stop); err != nil {
		return fmt.Errorf("stop listing %s: %w", uuid, err)
	}

	for _, request := range []*apc.LsoMsg{&session.lastRequest, session.msg} {
		if _, err := stress.mode.page(t, stress.bp, stress.bck, request); !isLsoStressAborted(err) {
			return fmt.Errorf("listing %s after stop (token %q, size %d): expected ErrAborted, got %v",
				uuid, request.ContinuationToken, request.PageSize, err)
		}
	}
	return nil
}

func isLsoStressAborted(err error) bool {
	herr := cmn.AsErrHTTP(err)
	return herr != nil && herr.TypeCode == "ErrAborted"
}

func (stress *lsoStress) listPage(t *testing.T, session *lsoStressSession) error {
	msg := session.msg
	if session.pageSizeRand != nil {
		half := stress.msg.PageSize / 2
		msg.PageSize = stress.msg.PageSize - half + session.pageSizeRand.Int64N(2*half+1)
	}
	uuid, token := msg.UUID, msg.ContinuationToken
	page, err := stress.mode.page(t, stress.bp, stress.bck, msg)
	if err != nil {
		return err
	}
	if page.UUID == "" || (uuid != "" && page.UUID != uuid) {
		return fmt.Errorf("invalid listing UUID %q (previous %q)", page.UUID, uuid)
	}
	if len(page.Entries) > int(msg.PageSize) || session.seen+len(page.Entries) > len(stress.names) {
		return fmt.Errorf("unexpected page of %d entries after %d objects", len(page.Entries), session.seen)
	}
	if stress.mode.nbi && page.ContinuationToken != "" && len(page.Entries) < int(msg.PageSize) {
		return fmt.Errorf("non-final NBI page has %d entries, expected %d", len(page.Entries), msg.PageSize)
	}
	if page.ContinuationToken != "" && page.ContinuationToken == token {
		return fmt.Errorf("continuation token repeated: %q", token)
	}
	for _, entry := range page.Entries {
		want := stress.names[session.seen]
		if entry.Name != want || entry.Size != lsoStressObjSize {
			return fmt.Errorf("entry %d: got %q (%d bytes), expected %q (%d bytes)",
				session.seen, entry.Name, entry.Size, want, lsoStressObjSize)
		}
		session.seen++
	}
	session.lastRequest = *msg
	session.lastRequest.UUID = page.UUID
	msg.UUID, msg.ContinuationToken = page.UUID, page.ContinuationToken
	return nil
}

func (stress *lsoStress) runMixed(t *testing.T) {
	t.Helper()
	var (
		workers sync.WaitGroup
		stop    = make(chan struct{})
		ops     = [...]string{"GET", "PUT", "evict"}
		errs    [len(ops)]error
		counts  [len(ops)]int
	)
	t.Cleanup(func() {
		close(stop)
		workers.Wait()
		for i, err := range errs {
			tassert.Errorf(t, err == nil, "%s failed: %v", ops[i], err)
		}
		tlog.Logfln("mixed workload completed %d GETs, %d PUTs and %d eviction cycles", counts[0], counts[1], counts[2])
	})
	for i, op := range ops {
		workers.Go(func() {
			// Give each operation its own keys so the expected listing stays stable.
			for idx := i; ; idx += len(ops) {
				if idx >= len(stress.names) {
					idx = i
				}
				if err := stress.mixedOp(op, stress.names[idx]); err != nil {
					errs[i] = err
					return
				}
				counts[i]++
				select {
				case <-stop:
					return
				default:
				}
			}
		})
	}
	stress.runListings(t, true /*abort*/)
}

func (stress *lsoStress) mixedOp(op, name string) error {
	switch op {
	case "PUT":
		_, err := api.PutObject(&api.PutArgs{
			BaseParams: stress.bp, Bck: stress.bck, ObjName: name, Size: lsoStressObjSize,
			Reader: readers.NewBytes(make([]byte, lsoStressObjSize)),
		})
		return err
	case "evict":
		if err := api.EvictObject(stress.bp, stress.bck, name); err != nil {
			return err
		}
		// Warm it again so the next eviction of this key always has a local copy.
	}
	_, err := api.GetObjectWithValidation(stress.bp, stress.bck, name, nil)
	return err
}
