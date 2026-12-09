// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"container/heap"
	"container/list"
	"errors"
	"fmt"
	"sync"
	"time"
	"unsafe"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/load"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/cmn/oom"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/xact"
)

// proxy page cache: [x-list UUID, target] => queued pages
// currently used by native bucket inventory listing (see lsoCtx.lsNBI)
// one pgcXact per UUID; one pgcT per target, with a separate fetched position
// the client's continuation token tracks delivered entries, not fetched entries
//
// lifecycle:
// - get:        find or create by UUID; pin before waiting on cached.mu; remove from idle list
// - first page: one buffer per active target; targets seek past the client's token/start_after
// - validate:   bucket, inventory selection, prefix, props, and flags must stay unchanged
// - retry:      same previous input token and effective page size => replay, before checking membership
// - continue:   consume queues; refill exhausted target buffers in reserved batches; merge up to the cut
// - reset:      resized retry, unexpected token, or changed targets => discard and seek from the input token
// - refill err: discard queues, replay, and partial output; reset and return the error
// - put:        account and unpin; the last request makes the listing idle or removes it if marked
// - eof:        retain the last reply (including empty replies) under the same eviction policy
// - evict:      remove the listing, including replay; wait for its last in-flight request
// - trim:       requests and HK evict idle listings in bounded passes, oldest released first
//               (after 3 × lso.idle_time, over budget, or under memory pressure)
// - post evict: rebuild at the client's token
// - terminate:  x-list stop marks the listing without waiting on cached.mu;
//               requests fail before replay, refill, and returning a page;
//               the last request removes it (targets reject the stopped UUID)
// - invalidate: terminate when the inventory is removed or replaced, or the bucket is removed
//
// internal terminology:
// - pin:          retain the listing for an lso (list-objects) request
// - cut:          minimum of each non-EOF target's highest (ie, lexicographically greatest) buffered object name
// - probe:        request a minimum-size target page to estimate bytes per entry
// - refill batch: parallel target requests admitted under one memory reservation
// - terminated:   listing marked with its cause (abort, 404, or 410) until its last lso request exits
//
// TODO:
// 1. support lookup by bucket and inventory
// 2. avoid the broadcast to all proxies
// 3. observability: consider target-global count of all in-flight requests
// 4. performance: read-ahead (background refill when plenty of memory)
// 5. housekeeping: review forced GC; optimize
// 6. stress testing
// 7. large-cluster bench
// 8. reuse pagecache for A-flow (!); update relnotes on mixed versions (see 5.3 NBI notes)

const pgcAutoPage = apc.MaxPageSizeAIS // when lsmsg.PageSize == 0

var errPgcReplaced = errors.New("replaced while listing")

// cache policy; byte limits and timers are derived at init
const (
	pgcMemDiv     = 16 // maximum share of total memory
	pgcListingDiv = 2  // keep one listing from monopolizing the cache
	pgcIdleMult   = 3
	pgcEvictPass  = 64 // bound work under the cache lock and HK
	pgcPtrSize    = int64(unsafe.Sizeof(uintptr(0)))
)

type (
	// cached pages from one target's xs.LsoXact
	pgcT struct {
		si    *meta.Snode
		pages []*cmn.LsoRes // pages[0].Entries[off:] not yet returned
		tok   string        // target's continuation token
		bytes int64         // retained page storage, excluding the pages slice
		esize int64         // largest observed average entry size, including pointers
		flags uint32
		off   int
		done  bool // no more entries
	}
	// proxy-side cache state for one x-list UUID; target-side state: xs.LsoXact
	pgcXact struct {
		smap    *smapX
		tgts    []*pgcT
		bck     cmn.Bck    // first page
		orig    apc.LsoMsg // UUID and immutable values only (see apc.LsoMsg)
		invName string     // first page's inventory selection
		bid     uint64     // first page's bucket ID
		cursor  string     // continuation token returned with the last page
		last    string     // last returned name (across pages)
		working int64      // current response while assembling a page
		prev    struct {
			token   string
			entries cmn.LsoEntries
			bytes   int64 // entry storage; pointers accounted separately
			size    int   // effective client page size
			valid   bool  // includes empty EOF replies
		}
		// protected by pgc.mu; callers pin before acquiring mu
		uuid     string
		cause    error
		idle     *list.Element
		atime    int64 // mono; refreshed on release
		charged  int64
		reserved int64 // estimated in-flight refill bytes
		lsoReqs  int   // in-flight list-objects requests, including lock waiters
		cnt      *pgcCounters
		mu       sync.Mutex
		evict    bool // remove when the last lso request releases it
	}
	pgcTunables struct {
		limit int64 // total memory / pgcMemDiv; per listing: limit / pgcListingDiv
		idle  time.Duration
		check time.Duration
		log   time.Duration // stats logging interval (log.stats_time)
		evict int
	}
	pgc struct {
		m         map[string]*pgcXact // by x-list UUID
		idle      list.List           // oldest released listing first
		tunables  pgcTunables
		bytes     int64     // last accounted retained and working bytes, including pinned listings
		reserved  int64     // estimated in-flight refill bytes
		headroom  int64     // sampled available memory above PageMM.LowWM()
		grade     load.Load // memory only
		nextCheck int64     // mono
		cost      pgcCost
		cnt       pgcCounters
		mu        sync.Mutex
	}

	// memory cost, under pgc.mu
	pgcCost struct {
		kibs float64 // retained KiB × seconds: integral of pgc.bytes over time
		peak int64   // largest pgc.bytes
		last int64   // mono; last integration
	}

	// benefit (and wasted work), outside pgc.mu
	pgcCounters struct {
		pages     atomic.Int64 // pages served, including replays
		hits      atomic.Int64 // pages served without calling targets
		tcalls    atomic.Int64 // target calls (refills)
		discarded atomic.Int64 // entries fetched and never returned (reset, removal)
		evicted   atomic.Int64 // listings removed to free memory
		expired   atomic.Int64 // idle listings removed after the idle time
		logged    cos.StatsLog[pgcStats]
	}
	pgcStats struct {
		pages, hits, tcalls, discarded int64
		evicted, expired               int64
		listings, bytes, peak, kibs    int64
	}

	pgcHeap []*pgcT
)

/////////
// pgc //
/////////

func (pt *pgcTunables) init(config *cmn.Config) {
	*pt = pgcTunables{evict: pgcEvictPass}
	pt.idle = pgcIdleMult * config.Lso.IdleTime.D()
	pt.check = config.Periodic.StatsTime.D()
	pt.log = config.Log.StatsIval()
	debug.Assert(pt.idle > 0 && pt.check > 0)
}

func (pgc *pgc) init() {
	pgc.m = make(map[string]*pgcXact, 8)
	pgc.tunables.init(cmn.GCO.Get())
	pgc.refresh(mono.NanoTime())
	hk.Reg("page-cache"+hk.NameSuffix, pgc.housekeep, pgc.interval())
}

// idle expiration is the only time-driven work: requests trim and account on their own
func (pgc *pgc) interval() time.Duration {
	return pgc.tunables.idle / 2
}

func (pgc *pgc) get(uuid string, bck *cmn.Bck) (cached *pgcXact) {
	pgc.mu.Lock()
	cached = pgc.m[uuid]
	if cached == nil {
		pgc.integrate(mono.NanoTime())
		cached = &pgcXact{uuid: uuid, bck: cmn.Bck{Name: bck.Name, Provider: bck.Provider, Ns: bck.Ns}, cnt: &pgc.cnt}
		pgc.account(cached, cached.memSize())
		pgc.m[uuid] = cached
	} else {
		pgc.unqueue(cached)
	}
	cached.lsoReqs++ // pin before waiting on cached.mu
	pgc.mu.Unlock()
	return cached
}

// release while holding cached.mu; keep evicted state reachable until its last lso request exits
func (pgc *pgc) put(cached *pgcXact, size int64) {
	pgc.mu.Lock()
	debug.Assert(pgc.m[cached.uuid] == cached && cached.lsoReqs > 0)
	now := pgc.charge(cached, size)
	cached.evict = cached.evict || size > pgc.tunables.limit/pgcListingDiv || pgc.grade == load.Critical
	cached.lsoReqs--
	cached.atime = now
	if cached.lsoReqs == 0 {
		switch {
		case cached.cause != nil:
			pgc.remove(cached)
		case cached.evict:
			pgc.cnt.evicted.Inc()
			pgc.remove(cached)
		default:
			cached.idle = pgc.idle.PushBack(cached)
		}
	}
	grade := pgc.grade
	pgc.trim(now, grade)
	// refuse new retention if a bounded eviction pass could not make room
	if pgc.over(grade) && cached.lsoReqs == 0 && pgc.m[cached.uuid] == cached {
		pgc.cnt.evicted.Inc()
		pgc.remove(cached)
	}
	pgc.mu.Unlock()
	if grade == load.Critical {
		oom.FreeToOS(true)
	}
}

// under pgc.mu; retain the last valid sample on error, with no startup fallback budget
func (pgc *pgc) refresh(now int64) {
	if now < pgc.nextCheck {
		return
	}
	var mem sys.MemStat
	if err := mem.Get(); err != nil {
		nlog.Warningln("page cache: failed to sample memory [ limit:", pgc.tunables.limit, "]:", err)
	} else {
		pgc.sample(&mem)
	}
	pgc.nextCheck = now + int64(pgc.tunables.check)
}

func (pgc *pgc) sample(mem *sys.MemStat) {
	pgc.tunables.limit = int64(mem.Total / pgcMemDiv)
	pgc.headroom = pgcHeadroom(mem, memsys.PageMM().LowWM())
	pgc.grade = load.MemNoGC(mem)
}

func pgcHeadroom(mem *sys.MemStat, lowWM uint64) int64 {
	free := min(mem.ActualFree, mem.Free+mem.BuffCache)
	if free <= lowWM {
		return 0
	}
	return int64(free - lowWM)
}

// under pgc.mu; called with cached.mu held
func (pgc *pgc) account(cached *pgcXact, size int64) {
	pgc.bytes += size - cached.charged
	pgc.cost.peak = max(pgc.cost.peak, pgc.bytes)
	cached.charged = size
}

// under pgc.mu, before changing pgc.bytes; HK may pass an older timestamp
func (pgc *pgc) integrate(now int64) {
	c := &pgc.cost
	if c.last != 0 && now > c.last {
		c.kibs += float64(pgc.bytes) * float64(now-c.last) / float64(cos.KiB*int64(time.Second))
	}
	c.last = max(c.last, now)
}

// under pgc.mu; called with cached.mu held
func (pgc *pgc) charge(cached *pgcXact, size int64) (now int64) {
	now = mono.NanoTime()
	pgc.refresh(now)
	pgc.integrate(now)
	pgc.account(cached, size)
	return now
}

func (pgc *pgc) remove(cached *pgcXact) {
	debug.Assert(cached.lsoReqs == 0 && cached.reserved == 0 && pgc.m[cached.uuid] == cached)
	pgc.unqueue(cached)
	pgc.cnt.discarded.Add(cached.pending())
	pgc.bytes -= cached.charged
	delete(pgc.m, cached.uuid)
}

// under pgc.mu
func (pgc *pgc) unqueue(cached *pgcXact) {
	if cached.idle != nil {
		pgc.idle.Remove(cached.idle)
		cached.idle = nil
	}
}

// stop by UUID or by x-list kind (compare with xreg.DoAbort)
func pgcStops(xargs *xact.ArgsMsg) bool {
	return xargs.Kind == apc.ActList || (xargs.Kind == "" && xargs.ID != "")
}

func (pgc *pgc) abort(xargs *xact.ArgsMsg) (n int) {
	if !pgcStops(xargs) {
		return 0
	}
	pgc.mu.Lock()
	if xargs.ID != "" {
		if cached := pgc.m[xargs.ID]; cached != nil && pgc.terminate(cached, errUserStop(cached)) {
			n++
		}
	} else {
		for _, cached := range pgc.m {
			if (xargs.Bck.IsEmpty() || xargs.Bck.Equal(&cached.bck)) && pgc.terminate(cached, errUserStop(cached)) {
				n++
			}
		}
	}
	pgc.mu.Unlock()
	if n > 0 {
		nlog.Infoln("page cache:", xargs.String(), "terminated", n, "listing(s)")
	}
	return n
}

// terminate the listings of a removed or replaced inventory
func (pgc *pgc) invalidate(action string, bck *cmn.Bck, invName string) {
	debug.Assert(action == apc.ActDestroyNBI || action == apc.ActCreateNBI, action)
	var n int
	pgc.mu.Lock()
	for _, cached := range pgc.m {
		if !bck.Equal(&cached.bck) {
			continue
		}
		var replaced bool
		switch action {
		case apc.ActCreateNBI:
			replaced = cached.invName == "" || cached.invName == invName
		case apc.ActDestroyNBI:
			if invName != "" && cached.invName != "" && cached.invName != invName {
				continue
			}
		}
		what := fmt.Sprintf("inventory %q", cached.invName)
		if cached.invName == "" {
			what = "inventory of " + cached.bck.Cname("")
		}
		var cause error
		if replaced {
			cause = fmt.Errorf("%s was %w (restart the listing)", what, errPgcReplaced)
		} else {
			cause = cos.NewErrNotFoundFmt(nil, "%s not found (removed while listing)", what)
		}
		if pgc.terminate(cached, cause) {
			n++
		}
	}
	pgc.mu.Unlock()
	if n > 0 {
		nlog.Infoln("page cache:", action, bck.Cname(""), "[", invName, "] terminated", n, "listing(s)")
	}
}

func (pgc *pgc) bind(cached *pgcXact, invName string, bck *meta.Bck, bo bmdOwner) (err error) {
	pgc.mu.Lock()
	cached.invName, cached.bid = invName, bck.Props.BID
	if props, present := bo.get().Get(bck); !present || props.BID != cached.bid {
		pgc.rmBck(cached)
		err = cached.cause
	}
	pgc.mu.Unlock()
	return err
}

// terminate the listings of each bucket that the new BMD removed
func (pgc *pgc) bmdChanged(bmd *bucketMD) {
	var n int
	pgc.mu.Lock()
	for _, cached := range pgc.m {
		if cached.bid == 0 {
			continue
		}
		if props, present := bmd.Get((*meta.Bck)(&cached.bck)); present && props.BID == cached.bid {
			continue
		}
		if pgc.rmBck(cached) {
			n++
		}
	}
	pgc.mu.Unlock()
	if n > 0 {
		nlog.Infoln("page cache:", bmd.String(), "terminated", n, "listing(s)")
	}
}

// under pgc.mu
func (pgc *pgc) rmBck(cached *pgcXact) bool {
	return pgc.terminate(cached, cos.NewErrNotFoundFmt(nil, "bucket %s was removed while listing", cached.bck.Cname("")))
}

func errUserStop(cached *pgcXact) error {
	return cmn.NewErrAborted(xact.Cname(apc.ActList, cached.uuid), "", cmn.ErrXactUserAbort)
}

func (pgc *pgc) terminate(cached *pgcXact, cause error) bool {
	if cached.cause != nil {
		return false
	}
	cached.cause = cause
	if cached.lsoReqs == 0 {
		pgc.integrate(mono.NanoTime())
		pgc.remove(cached)
	}
	return true
}

func (pgc *pgc) terminated(cached *pgcXact) (cause error) {
	pgc.mu.Lock()
	cause = cached.cause
	pgc.mu.Unlock()
	return cause
}

func (pgc *pgc) budget(grade load.Load) int64 {
	switch grade {
	case load.High:
		return pgc.tunables.limit / pgcListingDiv
	case load.Critical:
		return 0
	default:
		return pgc.tunables.limit
	}
}

func (pgc *pgc) over(grade load.Load) bool { return pgc.bytes+pgc.reserved > pgc.budget(grade) }

// least recently released (nil if none)
func (pgc *pgc) oldest() *pgcXact {
	if front := pgc.idle.Front(); front != nil {
		return front.Value.(*pgcXact)
	}
	return nil
}

// under pgc.mu; pinned listings never enter the idle list; return true when the pass ran out
func (pgc *pgc) trim(now int64, grade load.Load) (more bool) {
	return pgc.trimTo(now, pgc.budget(grade)-pgc.reserved)
}

func (pgc *pgc) trimTo(now, limit int64) (more bool) {
	for range pgc.tunables.evict {
		cached := pgc.oldest()
		if cached == nil {
			return false
		}
		switch {
		case cached.expired(now, pgc.tunables.idle):
			pgc.cnt.expired.Inc()
		case pgc.bytes > limit:
			pgc.cnt.evicted.Inc()
		default:
			return false
		}
		pgc.remove(cached)
	}
	return pgc.oldest() != nil
}

func (pgc *pgc) housekeep(now int64) time.Duration {
	pgc.mu.Lock() // -------------------------
	if len(pgc.m) > 0 {
		pgc.refresh(now) // (no memory sampling when there's nothing to trim)
	} else {
		pgc.grade = load.Low
		pgc.nextCheck = 0 // (refresh next time)
	}
	pgc.integrate(now)
	grade := pgc.grade
	pending := pgc.trim(now, grade)
	stats := pgc.snapshot()
	pgc.mu.Unlock() // -------------------------

	if grade == load.Critical {
		oom.FreeToOS(true)
	}
	if _, ok := pgc.cnt.logged.Due(now, pgc.tunables.log, cmn.Rom.V(5, cos.ModAIS), func() pgcStats { return stats }); ok {
		nlog.Infoln(stats.String())
	}
	if pending {
		return pgc.interval() >> 2 // backlog
	}
	return pgc.interval()
}

/////////////
// pgcXact //
/////////////

// start the listing from `token`; one pgcT per active target
func (cached *pgcXact) init(smap *smapX, token string) {
	cached.smap, cached.cursor, cached.last = smap, token, token
	cached.tgts = make([]*pgcT, 0, len(smap.Tmap))
	for _, tsi := range smap.Tmap {
		if tsi.InMaintOrDecomm() {
			continue
		}
		cached.tgts = append(cached.tgts, &pgcT{si: tsi, tok: token})
	}
}

// discard cached pages and restart from the client's last delivered token
func (cached *pgcXact) reset(smap *smapX, token string) {
	cached.drop()
	cached.init(smap, token)
}

func (cached *pgcXact) drop() {
	cached.cnt.discarded.Add(cached.pending())
	cached.prev.token, cached.prev.entries, cached.prev.bytes = "", nil, 0
	cached.prev.size, cached.prev.valid = 0, false
}

// conservative retained-size estimate; shared strings and replayed entries may be counted twice
func (cached *pgcXact) memSize() int64 {
	size := int64(unsafe.Sizeof(*cached)+unsafe.Sizeof(list.Element{})) + int64(len(cached.uuid)+len(cached.cursor)+len(cached.last)+len(cached.prev.token))
	size += int64(len(cached.orig.UUID) + len(cached.orig.Prefix) + len(cached.orig.Props) + len(cached.invName))
	size += int64(len(cached.bck.Name) + len(cached.bck.Provider) + len(cached.bck.Ns.UUID) + len(cached.bck.Ns.Name))
	size += int64(cap(cached.tgts)+cap(cached.prev.entries))*pgcPtrSize + cached.prev.bytes + cached.working
	for _, t := range cached.tgts {
		size += int64(unsafe.Sizeof(*t)) + int64(cap(t.pages))*pgcPtrSize + int64(len(t.tok)) + t.bytes
	}
	return size
}

func (cached *pgcXact) expired(now int64, idle time.Duration) bool {
	return time.Duration(now-cached.atime) > idle
}

// cached entries not yet returned
func (cached *pgcXact) pending() (n int64) {
	for _, t := range cached.tgts {
		for i, lst := range t.pages {
			n += int64(len(lst.Entries))
			if i == 0 {
				n -= int64(t.off)
			}
		}
	}
	return n
}

func pgcEntrySize(en *cmn.LsoEnt) int64 {
	return int64(unsafe.Sizeof(*en)) + int64(len(en.Name)+len(en.Checksum)+len(en.Atime)+len(en.Version)+len(en.Location)+len(en.Custom))
}

// page struct and its strings
func pgcPageHdr(uuid, token string) int64 {
	return int64(unsafe.Sizeof(cmn.LsoRes{})) + int64(len(uuid)+len(token))
}

func pgcPageBytes(lst *cmn.LsoRes) int64 {
	return pgcPageHdr(lst.UUID, lst.ContinuationToken) + int64(cap(lst.Entries))*pgcPtrSize
}

// with an empty heap: entries up to the cut have all been returned
func (cached *pgcXact) cut() (cut string, all bool) {
	all = true
	for _, t := range cached.tgts {
		if t.done {
			continue
		}
		last := t.last()
		if last == "" {
			return "", false // must call this target first
		}
		if all || last < cut {
			cut = last
		}
		all = false
	}
	return cut, all
}

// preserve flags from every response, including empty EOF pages
func (cached *pgcXact) flags() (flags uint32) {
	for _, t := range cached.tgts {
		flags |= t.flags
	}
	return flags
}

// all targets are done, nothing cached
func (cached *pgcXact) eof() bool {
	for _, t := range cached.tgts {
		if !t.done || len(t.pages) > 0 {
			return false
		}
	}
	return true
}

// exhausted target buffers; exclude targets that reached EOF
func (cached *pgcXact) exhausted() (exhausted []*pgcT) {
	for _, t := range cached.tgts {
		if !t.done && t.last() == "" {
			exhausted = append(exhausted, t)
		}
	}
	return exhausted
}

// reserve one batch of target requests while holding cached.mu; no network calls under pgc.mu
func (pgc *pgc) reserve(cached *pgcXact, tgts []*pgcT, optional bool) (count int, pageSize, reserved int64, err error) {
	size := cached.memSize()
	pgc.mu.Lock()
	debug.Assert(pgc.m[cached.uuid] == cached && cached.lsoReqs > 0)
	if cached.cause == nil {
		now := pgc.charge(cached, size)
		count, pageSize, reserved = pgc.plan(cached, tgts, now, optional)
	} else {
		err = cached.cause
	}
	pgc.mu.Unlock()
	return
}

// under pgc.mu; all sizes are estimates, reconciled after the request batch completes
func (pgc *pgc) plan(cached *pgcXact, tgts []*pgcT, now int64, optional bool) (count int, pageSize, reserved int64) {
	if optional && cached.evict {
		return 0, 0, 0
	}
	var (
		esize = int64(unsafe.Sizeof(cmn.LsoEnt{})) + pgcPtrSize
		page  = pgcPageHdr(cached.uuid, "") + pgcPtrSize
		probe bool
	)

	for _, t := range tgts {
		esize = max(esize, t.esize)
		page = max(page, pgcPageHdr(cached.uuid, t.tok)+pgcPtrSize)
		probe = probe || t.esize == 0
	}
	var (
		minimum = page + apc.MinNBIPageSize*esize
		limit   = pgc.budget(pgc.grade)
		room    = max(0, min(limit/pgcListingDiv-cached.charged-cached.reserved, pgc.headroom-pgc.reserved))
	)

	// reclaim idle state before
	pgc.trimTo(now, limit-pgc.reserved-min(room, minimum*int64(len(tgts))))
	room = max(0, min(room, limit-pgc.bytes-pgc.reserved))
	count = int(min(int64(len(tgts)), room/minimum))
	if count == 0 {
		if optional {
			return 0, 0, 0
		}
		// mandatory progress: minimum-size pages from all selected targets in parallel
		// (serializing per target costs a roundtrip each - to save a few KiB)
		count, pageSize = len(tgts), apc.MinNBIPageSize
		cached.evict = true
	} else {
		pageSize = min(int64(apc.DfltInvNamesPerChunk), (room/int64(count)-page)/esize)
		if probe {
			pageSize = apc.MinNBIPageSize
		}
	}
	reserved = int64(count) * (page + pageSize*esize)
	pgc.reserved += reserved
	cached.reserved += reserved

	return count, pageSize, reserved
}

func (pgc *pgc) release(cached *pgcXact, reserved int64) {
	size := cached.memSize()
	pgc.mu.Lock()
	pgc.integrate(mono.NanoTime())
	pgc.reserved -= reserved
	cached.reserved -= reserved
	debug.Assert(pgc.reserved >= 0 && cached.reserved >= 0)

	// growth since reservation
	pgc.headroom = max(0, pgc.headroom-max(0, size-cached.charged))
	pgc.account(cached, size)
	pgc.mu.Unlock()
}

// merge cached pages: append up to `want` entries <= cut
func (cached *pgcXact) merge(out cmn.LsoEntries, want int, cut string, all bool) cmn.LsoEntries {
	h := make(pgcHeap, 0, len(cached.tgts))
	for _, t := range cached.tgts {
		if t.head() != nil {
			h = append(h, t)
		}
	}
	heap.Init(&h)
	for len(out) < want && h.Len() > 0 {
		t := h[0]
		en := t.head()
		if !all && en.Name > cut {
			break
		}
		// skip duplicates: non-recursive listing returns the same virtual dir from multiple targets
		if en.Name != cached.last {
			prevCap := cap(out)
			out = append(out, en)
			cached.working += pgcEntrySize(en) + int64(cap(out)-prevCap)*pgcPtrSize
			cached.last = en.Name
		}
		if t.next() {
			heap.Fix(&h, 0)
		} else {
			heap.Pop(&h)
		}
	}
	return out
}

//////////
// pgcT //
//////////

func (t *pgcT) head() *cmn.LsoEnt {
	if len(t.pages) == 0 {
		return nil
	}
	return t.pages[0].Entries[t.off]
}

// last cached name ("" when nothing is cached)
func (t *pgcT) last() string {
	if len(t.pages) == 0 {
		return ""
	}
	entries := t.pages[len(t.pages)-1].Entries
	return entries[len(entries)-1].Name
}

// advance; return false when nothing is cached
func (t *pgcT) next() bool {
	t.bytes -= pgcEntrySize(t.pages[0].Entries[t.off])
	t.pages[0].Entries[t.off] = nil // out/replay own any entries that still need to live
	t.off++
	if t.off < len(t.pages[0].Entries) {
		return true
	}
	t.bytes -= pgcPageBytes(t.pages[0])
	copy(t.pages, t.pages[1:])
	t.pages[len(t.pages)-1] = nil
	t.pages = t.pages[:len(t.pages)-1]
	t.off = 0
	return len(t.pages) > 0
}

func (t *pgcT) add(lst *cmn.LsoRes) {
	t.flags |= lst.Flags
	t.tok = lst.ContinuationToken
	t.done = t.tok == ""
	if len(lst.Entries) > 0 {
		debug.AssertFunc(func() bool { return t.last() == "" || lst.Entries[0].Name > t.last() })
		size := pgcPageBytes(lst)
		for _, en := range lst.Entries {
			size += pgcEntrySize(en)
		}
		t.bytes += size
		t.esize = max(t.esize, cos.DivCeil(size, int64(len(lst.Entries))))
		t.pages = append(t.pages, lst)
	}
}

/////////////
// pgcHeap //
/////////////

func (h pgcHeap) Len() int           { return len(h) }
func (h pgcHeap) Less(i, j int) bool { return h[i].head().Name < h[j].head().Name }
func (h pgcHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (*pgcHeap) Push(any)            { debug.Assert(false) }

func (h *pgcHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return t
}

//////////////
// pgcStats //
//////////////

// under pgc.mu
func (pgc *pgc) snapshot() pgcStats {
	hits := pgc.cnt.hits.Load()
	pages := pgc.cnt.pages.Load()
	debug.Assert(hits <= pages, hits, " vs ", pages)
	return pgcStats{
		pages: pages, hits: hits, tcalls: pgc.cnt.tcalls.Load(), discarded: pgc.cnt.discarded.Load(),
		evicted: pgc.cnt.evicted.Load(), expired: pgc.cnt.expired.Load(),
		listings: int64(len(pgc.m)), bytes: pgc.bytes, peak: pgc.cost.peak, kibs: int64(pgc.cost.kibs),
	}
}

// pgcStats.String() order
var pgcStatNames = [...]string{
	"pages", "hits", "tcalls", "discarded", "evicted", "expired", "listings", "bytes", "peak", "kib-sec",
}

func (s *pgcStats) String() string {
	vals := [len(pgcStatNames)]int64{
		s.pages, s.hits, s.tcalls, s.discarded, s.evicted, s.expired, s.listings, s.bytes, s.peak, s.kibs,
	}
	return cos.StatsLine("page-cache", pgcStatNames[:], vals[:])
}
