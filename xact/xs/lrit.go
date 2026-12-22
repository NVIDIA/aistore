// Package xs is a collection of eXtended actions (xactions), including multi-object
// operations, list-objects, (cluster) rebalance and (target) resilver, ETL, and more.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xs

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/transport/bundle"
	"github.com/NVIDIA/aistore/xact"

	"github.com/tinylib/msgp/msgp"
)

// Assorted multi-object (list/range templated) xactions: evict, delete, prefetch multiple objects
//
// Supported range syntax includes:
//   1. bash-extension style: `file-{0..100}`
//   2. at-style: `file-@100`
//   3. if none of the above, fall back to just prefix matching

// TODO:
// - R-flow pagination: support all lrit jobs (evict/delete, tcobjs, archive) and create-nbi
// - DT without workers runs its own GETs between LISTs, and all other targets wait (use at least one worker)

const (
	lrpList = iota + 1
	lrpRange
	lrpPrefix
)

// error context for all list-range name/prefix validation
const badLrRequest = "bad list-range request"

// common for all list-range
type (
	// one multi-object operation work item
	lrwi interface {
		do(*core.LOM, *lrit, []byte)
	}

	// running concurrency
	lrpair struct {
		lom *core.LOM
		wi  lrwi
	}
	lrworker struct {
		lrit *lrit
	}

	// common multi-object operation context and list|range|prefix logic
	lrit struct {
		parent core.Xact
		pageR  func(core.Backend, *apc.LsoMsg, *cmn.LsoRes) (int, error) // optional remote page source
		bck    *meta.Bck
		msg    *apc.ListRange      // traverse: msg
		pt     *cos.ParsedTemplate // traverse: template
		prefix string              // traverse: bucket/prefix
		buf    []byte              // when (prealloc && no-workers)
		nwp    struct {            // nwp: num-workers parallelism (these are _not_ joggers)
			workCh   chan lrpair
			workers  []*lrworker
			chanFull cos.ChanFull
			wg       sync.WaitGroup
		}
		lsflags uint64 // traverse: assorted lsmsg flags (`LsNoRecursion`)
		lrp     int    // enum { lrpList, ... }
	}
)

type lrpages struct {
	parent  core.Xact
	bck     *meta.Bck
	config  *cmn.Config
	smap    *meta.Smap
	asmap   *meta.Smap // active targets
	streams *bundle.Streams
	recvCh  chan *cmn.LsoRes
	dt      string
	peers   meta.Nodes
	batches map[string]cmn.LsoEntries
	recvMu  sync.RWMutex
	stopCh  cos.StopCh
	startCh cos.StopCh
	started bool // DT announced startup
}

//////////
// lrit //
//////////

func (r *lrit) init(xctn core.Xact, msg *apc.ListRange, bck *meta.Bck, lsflags uint64, numWorkers, confBurst int) error {
	l := fs.NumAvail()
	if l == 0 {
		xctn.Abort(cmn.ErrNoMountpaths)
		return cmn.ErrNoMountpaths
	}
	r.parent = xctn
	r.msg = msg
	r.bck = bck
	r.lsflags = lsflags

	if msg.IsList() {
		debug.Assert(lsflags == 0, "not expecting 'lsflags' with list iterator: ", lsflags)
		r.lrp = lrpList
	} else {
		// init _range or _prefix
		if err := r._inipr(msg); err != nil {
			return err
		}
	}

	// run single-threaded
	if numWorkers == xact.NwpNone {
		return nil
	}

	// tune up: media-aware default + load-based clamping
	numWorkers, err := xact.TuneNumWorkers(r.parent.Name(), numWorkers, l)
	if err != nil {
		return err
	}
	if numWorkers == xact.NwpNone {
		return nil
	}

	// bump for large workloads when there's parallelism headroom
	if a := sys.MaxParallelism(); a > numWorkers+8 {
		var bump bool
		a <<= 1
		switch r.lrp {
		case lrpList:
			bump = len(msg.ObjNames) > a
		case lrpRange:
			bump = int(r.pt.Count()) > a
		case lrpPrefix:
			bump = true // err on that other side
		}
		if bump {
			numWorkers += 2
		}
	}

	debug.Assert(numWorkers > 0 && numWorkers < 9999, numWorkers)
	r._iniNwp(numWorkers, confBurst)
	return nil
}

func (r *lrit) _iniNwp(numWorkers, confBurst int) {
	r.nwp.workers = make([]*lrworker, 0, numWorkers)
	for range numWorkers {
		r.nwp.workers = append(r.nwp.workers, &lrworker{r})
	}

	// [burst] work channel capacity: up to 4 pending work items per
	chsize := cos.ClampInt(numWorkers*xact.NwpBurstMult, confBurst, xact.NwpBurstMax)
	r.nwp.workCh = make(chan lrpair, chsize)
	nlog.Infoln(r.parent.Name(), "workers:", numWorkers)
}

// [NOTE] treating an empty ("") or wildcard ('*') template
// as an empty prefix, to facilitate all-objects scope, e.g.:
// - "copy entire source bucket", or even
// - "archive entire bucket as a single shard" (caution!)

func (r *lrit) _inipr(msg *apc.ListRange) error {
	pt, err := cos.NewParsedTemplate(msg.Template)
	if err != nil {
		if err == cos.ErrEmptyTemplate {
			pt.Prefix = cos.EmptyMatchAll
			goto pref
		}
		return err
	}
	if err := cos.ValidatePrefix(badLrRequest, pt.Prefix); err != nil {
		nlog.Errorln(err)
		return err
	}
	if pt.IsRange() {
		// NOTE: multi-object xactions intentionally support unbounded template iteration.
		r.pt = &pt
		r.lrp = lrpRange
		return nil
	}
pref:
	debug.AssertFunc(pt.IsPrefixOnly)
	r.prefix = pt.Prefix
	r.lrp = lrpPrefix
	return nil
}

func (r *lrit) run(wi lrwi, smap *meta.Smap, prealloc bool) (err error) {
	if r.nwp.workers == nil {
		if prealloc {
			r.buf, _ = core.T.PageMM().Alloc()
		}
		goto iterate
	}
	for _, worker := range r.nwp.workers {
		var (
			buf  []byte
			slab *memsys.Slab
		)
		if prealloc {
			buf, slab = core.T.PageMM().Alloc()
		}
		r.nwp.wg.Add(1)
		go worker.run(buf, slab)
	}
iterate:
	switch r.lrp {
	case lrpList:
		err = r._list(wi, smap)
	case lrpRange:
		err = r._range(wi, smap)
	case lrpPrefix:
		err = r._prefix(wi, smap)
	}
	if err != nil {
		abortBckErr(r.parent, err)
	}
	return err
}

func (r *lrit) wait() {
	if r.nwp.workers == nil {
		if r.buf != nil {
			core.T.PageMM().Free(r.buf)
		}
		return
	}
	close(r.nwp.workCh)
	r.nwp.wg.Wait()

	// drain and free for aborted workers
	for pair := range r.nwp.workCh {
		core.FreeLOM(pair.lom)
	}
}

func (r *lrit) done() bool { return r.parent.IsAborted() || r.parent.IsDone() }

func (r *lrit) _list(wi lrwi, smap *meta.Smap) error {
	r.lrp = lrpList
	for _, objName := range r.msg.ObjNames {
		if r.done() {
			break
		}
		lom := core.AllocLOM(objName)
		done, err := r.do(lom, wi, smap)
		if err != nil {
			core.FreeLOM(lom)
			return err
		}
		if done {
			core.FreeLOM(lom)
		}
	}
	return nil
}

func (r *lrit) _range(wi lrwi, smap *meta.Smap) error {
	r.pt.InitIter()
	for objName, hasNext := r.pt.Next(); hasNext; objName, hasNext = r.pt.Next() {
		if r.done() {
			return nil
		}
		lom := core.AllocLOM(objName)
		done, err := r.do(lom, wi, smap)
		if err != nil {
			core.FreeLOM(lom)
			return err
		}
		if done {
			core.FreeLOM(lom)
		}
	}
	return nil
}

// (compare with ais/plso)
func (r *lrit) _prefix(wi lrwi, smap *meta.Smap) error {
	var (
		lst     *cmn.LsoRes
		lsmsg   = &apc.LsoMsg{Prefix: r.prefix, Props: apc.GetPropsStatus, Flags: r.lsflags | apc.LsNoDirs}
		npg     = newNpgCtx(r.bck, lsmsg, nil /*bp: see below*/)
		bremote = r.bck.IsRemote()
	)
	if err := r.bck.Init(core.T.Bowner()); err != nil {
		return err
	}
	if bremote {
		npg.bp = core.T.Backend(r.bck)
	} else {
		smap = nil // no need
	}

	var (
		page     = make(cmn.LsoEntries, 0, iniPageCap)
		nextPage = r.pageR
	)
	if nextPage == nil {
		nextPage = r.lsoPage
	} else {
		lsmsg.SetFlag(apc.LsNameOnly)
	}
	for !r.done() {
		var (
			err   error
			ecode int
		)
		if cap(page) > maxPageCap { // prevent unbounded growth
			page = make(cmn.LsoEntries, 0, apc.MaxPageSizeGlobal)
		}
		page = page[:0]

		if bremote {
			lst = &cmn.LsoRes{Entries: page}
			ecode, err = nextPage(npg.bp, lsmsg, lst)
		} else {
			npg.page.Entries = page
			err = npg.nextPageA()
			lst = &npg.page
		}
		if err != nil {
			if !r.parent.IsAborted() { // (log only the original cause)
				nlog.Errorln(r.bck.Cname(""), "failed list-objects: [", err, ecode, "]")
			}
			return err
		}

		page = lst.Entries
		for _, be := range lst.Entries {
			if !be.IsStatusOK() {
				continue
			}
			if be.IsAnyFlagSet(apc.EntryIsDir) { // always skip virtual dirs
				continue
			}
			if r.done() {
				return nil
			}
			lom := core.AllocLOM(be.Name)
			done, err := r.do(lom, wi, smap)
			if err != nil {
				core.FreeLOM(lom)
				return err
			}
			if done {
				core.FreeLOM(lom)
			}
		}
		// last page listed
		if lst.ContinuationToken == "" {
			break
		}
		// token for the next page
		lsmsg.ContinuationToken = lst.ContinuationToken
	}

	return nil
}

func (r *lrit) lsoPage(bp core.Backend, lsmsg *apc.LsoMsg, lst *cmn.LsoRes) (int, error) {
	return bp.ListObjects(r.parent.BackendCtx(), r.bck, lsmsg, lst)
}

func (r *lrit) do(lom *core.LOM, wi lrwi, smap *meta.Smap) (bool /*this lom done*/, error) {
	// names that come from users and remote
	if r.lrp != lrpPrefix || r.bck.IsRemote() {
		if err := cos.ValidateOname(lom.ObjName); err != nil {
			return false, fmt.Errorf("%s: %w", badLrRequest, err)
		}
	}
	if err := lom.InitBck(r.bck); err != nil {
		return false, err
	}
	// (smap != nil) to filter non-locals
	if smap != nil {
		tsi, local, err := lom.HrwTarget(smap)
		if err != nil {
			return false, err
		}
		if !local {
			if r.pageR != nil {
				return false, fmt.Errorf("%s: %s received %s owned by %s", r.parent.Name(), core.T.String(), lom.Cname(), tsi.StringEx())
			}
			return true, nil
		}
	}

	if r.nwp.workers == nil {
		wi.do(lom, r, r.buf)
		return true, nil
	}

	l, c := len(r.nwp.workCh), cap(r.nwp.workCh)
	r.nwp.chanFull.Check(l, c)

	// worker frees lom; on abort, the caller does
	// TODO: consider core.LIF with subsequent lif.LOM() conversion
	select {
	case r.nwp.workCh <- lrpair{lom, wi}:
		return false, nil
	case <-r.parent.ChanAbort():
		return true, nil
	}
}

//////////////
// lrworker //
//////////////

func (worker *lrworker) run(buf []byte, slab *memsys.Slab) {
	workCh := worker.lrit.nwp.workCh
	stopCh := worker.lrit.parent.ChanAbort()
outer:
	for {
		select {
		case lrpair, ok := <-workCh:
			if !ok {
				break outer
			}
			lrpair.wi.do(lrpair.lom, worker.lrit, buf)
			core.FreeLOM(lrpair.lom)
		case <-stopCh:
			break outer
		}
	}

	worker.lrit.nwp.wg.Done()
	if buf != nil {
		slab.Free(buf)
	}
}

// R-flow for list-range-prefix (lrit) jobs: remote prefix listed by a single designated target (DT)
// - DT: lists remote pages, keeps its own (HRW) names, and sends each peer only the names it owns
// - DT: sends the batches of each page before it lists the next page
// - participants: receive their batches in order; the last batch (empty token) ends the listing
// - lrit: plugs in via `pageR` (in place of backend.ListObjects)
// - two-phase startup (proxy): receivers first, DT second
// - abort on: target membership or bucket placement change, listing/send/receive errors
// - bound DT startup; backend LIST and retry keep their own timeout policy

var _ meta.Slistener = (*lrpages)(nil)

// must be called after parent's InitBase
// bck is the lrit bucket (listing and name placement)
func newLrpages(parent core.Xact, bck *meta.Bck, config *cmn.Config, smap *meta.Smap, dt string) (*lrpages, error) {
	p := &lrpages{
		parent: parent,
		bck:    bck,
		config: config,
		smap:   smap,
		dt:     dt,
		recvCh: make(chan *cmn.LsoRes, 1),
	}
	if err := p.init(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *lrpages) String() string { return "lrpages-" + p.parent.ID() }

func (p *lrpages) isDT() bool { return p.dt == core.T.SID() }

func (p *lrpages) init() error {
	p.stopCh.Init()
	p.startCh.Init()
	if err := transport.Handle(p.String(), p.recv); err != nil {
		return err
	}
	if p.isDT() {
		// open streams only to active targets (a peer without a receiver aborts the job)
		asmap := *p.smap
		asmap.Tmap = p.smap.Tmap.ActiveMap()
		p.streams = bundle.New(transport.NewIntraDataClient(), bundle.Args{
			Trname: p.String(),
			Extra: &transport.Extra{
				Config:      p.config,
				Smap:        &asmap,
				SbundleMult: 1,
				Parent:      &transport.Parent{Xact: p.parent},
			},
		})
		p.asmap = &asmap
		p.peers = make(meta.Nodes, 0, len(asmap.Tmap))
		for _, tsi := range asmap.Tmap {
			if tsi.ID() != p.dt {
				p.peers = append(p.peers, tsi)
			}
		}
		p.batches = make(map[string]cmn.LsoEntries, len(p.peers))
	}
	core.T.Sowner().Listeners().Reg(p)
	p.ListenSmapChanged()
	return nil
}

func (p *lrpages) ListenSmapChanged() {
	current := core.T.Sowner().Get()
	if !p.smap.CompareTargets(current) {
		p.parent.SetClusterAbort()
		p.parent.Abort(cmn.NewErrMembershipChange(p.parent.Name(), p.smap.StringEx(), current.StringEx()))
	}
}

func (p *lrpages) cleanup() {
	core.T.Sowner().Listeners().Unreg(p)
	p.stopCh.Close()
	if p.streams != nil {
		p.streams.Close(!p.parent.IsAborted())
	}
	if err := transport.Unhandle(p.String()); err != nil {
		nlog.Errorln(p.parent.Name(), err)
	}
	p.recvMu.Lock()
	cos.DrainAnyChan(p.recvCh)
	p.recvMu.Unlock()
	p.batches = nil
}

// lrit.pageR
func (p *lrpages) next(bp core.Backend, msg *apc.LsoMsg, page *cmn.LsoRes) (int, error) {
	if !p.isDT() {
		return 0, p.recvNext(page)
	}
	if !p.started {
		if err := p.sendStarted(); err != nil {
			return 0, err
		}
		p.started = true
	}
	msg.UUID = p.parent.ID()
	ecode, err := bp.ListObjects(p.parent.BackendCtx(), p.bck, msg, page)
	if err != nil {
		return ecode, err
	}
	return 0, p.route(page)
}

// receiver: bound startup separately from backend LIST and backpressure
func (p *lrpages) recvNext(page *cmn.LsoRes) error {
	if !p.started {
		wait := max(p.config.Client.ListObjTimeout.D(), 2*p.config.Timeout.CplaneOperation.D())
		timer := time.NewTimer(wait)
		select {
		case <-p.startCh.Listen():
			timer.Stop()
			p.started = true
		case <-p.parent.ChanAbort():
			timer.Stop()
			return p.parent.AbortErr()
		case <-timer.C:
			return fmt.Errorf("%s: timed out waiting for DT %s to start (%v)", p.parent.Name(), meta.Tname(p.dt), wait)
		}
	}
	select {
	case npage := <-p.recvCh:
		*page = *npage
		return nil
	case <-p.parent.ChanAbort():
		return p.parent.AbortErr()
	}
}

// keep own names in the page, and send the others to their owners (DT)
func (p *lrpages) route(page *cmn.LsoRes) error {
	var (
		sid  = core.T.SID()
		ubuf = p.bck.MakeUname("", true /*with extra cap*/)
		j    int
	)
	for _, en := range page.Entries {
		tsi, err := p.asmap.HrwObjUbuf2T(p.bck, ubuf, en.Name)
		if err != nil {
			return err
		}
		if tid := tsi.ID(); tid != sid {
			p.batches[tid] = append(p.batches[tid], en)
			continue
		}
		page.Entries[j] = en
		j++
	}
	clear(page.Entries[j:])
	page.Entries = page.Entries[:j]
	return p.flush(page.ContinuationToken)
}

// send the batches of one page and wait for the sends (DT)
func (p *lrpages) flush(token string) error {
	var (
		sent = make(chan error, len(p.peers))
		n    int
	)
	for _, tsi := range p.peers {
		tid := tsi.ID()
		batch := p.batches[tid]
		if len(batch) == 0 && token != "" {
			continue
		}
		page := &cmn.LsoRes{UUID: p.parent.ID(), Entries: batch, ContinuationToken: token}
		sgl, err := p.encode(page)
		if err != nil {
			return err
		}
		clear(batch)
		p.batches[tid] = batch[:0]

		o := transport.AllocSend()
		o.Hdr.Bck = p.parent.Bck().Clone()
		o.Hdr.ObjName = p.parent.Name()
		o.Hdr.ObjAttrs.Size = sgl.Len()
		o.SentCB = func(_ *transport.ObjHdr, _ io.ReadCloser, _ any, err error) {
			sgl.Free()
			if err != nil {
				p.parent.Abort(err)
			}
			sent <- err
		}
		n++
		if err := p.streams.Send(o, memsys.NewReader(sgl), tsi); err != nil {
			return err
		}
	}
	for range n {
		select {
		case err := <-sent:
			if err != nil {
				return err
			}
		case <-p.parent.ChanAbort():
			return p.parent.AbortErr()
		}
	}
	return nil
}

func (*lrpages) encode(page *cmn.LsoRes) (*memsys.SGL, error) {
	mm := core.T.PageMM()
	buf, slab := mm.AllocSize(cmn.MsgpLsoBufSize)
	sgl := mm.NewSGL(int64(page.Msgsize()))
	mw := msgp.NewWriterBuf(sgl, buf)
	err := page.EncodeMsg(mw)
	if err == nil {
		err = mw.Flush()
	}
	slab.Free(buf)
	if err != nil {
		sgl.Free()
		return nil, err
	}
	return sgl, nil
}

func (p *lrpages) sendStarted() error {
	sent := make(chan error, 1)
	o := transport.AllocSend()
	o.Hdr.Bck = p.parent.Bck().Clone()
	o.Hdr.ObjName = p.parent.Name()
	o.Hdr.Opcode = transport.OpcStarted
	o.SentCB = func(_ *transport.ObjHdr, _ io.ReadCloser, _ any, err error) {
		if err != nil {
			p.parent.Abort(err)
		}
		sent <- err
	}
	if err := p.streams.Send(o, nil); err != nil {
		return err
	}
	select {
	case err := <-sent:
		return err
	case <-p.parent.ChanAbort():
		return p.parent.AbortErr()
	}
}

func (p *lrpages) recv(hdr *transport.ObjHdr, reader io.Reader, err error) error {
	p.recvMu.RLock()
	defer func() {
		transport.DrainAndFreeReader(reader)
		p.recvMu.RUnlock()
	}()

	// stopped or aborted: drop quietly (not a receive error)
	select {
	case <-p.stopCh.Listen():
		return nil
	default:
	}
	if p.parent.IsAborted() {
		return nil
	}
	if err != nil {
		p.parent.Abort(err)
		return err
	}

	if hdr.SID == p.dt && hdr.Opcode == transport.OpcStarted {
		debug.Assert(hdr.IsHeaderOnly())
		p.startCh.Close()
		return nil
	}
	if hdr.SID != p.dt || hdr.Opcode != 0 {
		err := fmt.Errorf("%s: unexpected page from %s, opcode %d", p.parent.Name(), hdr.SID, hdr.Opcode)
		p.parent.Abort(err)
		return err
	}

	buf, slab := core.T.PageMM().AllocSize(cmn.MsgpLsoBufSize)
	page := &cmn.LsoRes{}
	err = page.DecodeMsg(msgp.NewReaderBuf(reader, buf))
	slab.Free(buf)
	if err == nil && page.UUID != p.parent.ID() {
		err = fmt.Errorf("%s: unexpected page UUID %q", p.parent.Name(), page.UUID)
	}
	if err != nil {
		if p.parent.IsAborted() {
			return nil
		}
		p.parent.Abort(err)
		return err
	}

	select {
	case p.recvCh <- page:
	case <-p.parent.ChanAbort():
	case <-p.stopCh.Listen():
	}
	return nil
}
