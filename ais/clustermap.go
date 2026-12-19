// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	ratomic "sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/cmn/k8s"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/memsys"

	jsoniter "github.com/json-iterator/go"
)

const clusterMap = "Smap"

const metasyncWaitForever time.Duration = -1

// NOTE: to access Snode, Smap and related structures, external
//       packages and HTTP clients must import aistore/cluster (and not ais)

// =====================================================================
//
// - smapX is a server-side extension of the meta.Smap
// - smapX represents AIStore cluster in terms of its member nodes and their properties
// - smapX (instance) can be obtained via smapOwner.get()
// - smapX is immutable and versioned
// - smapX versioning is monotonic and incremental
// - smapX uniquely and solely defines the current primary proxy in the AIStore cluster
//
// smapX typical update transaction:
// lock -- clone() -- modify the clone -- smapOwner.put(clone) -- unlock
//
// (*) for merges and conflict resolution, check smapX version prior to put()
//     (version check must be protected by the same critical section)
//
// =====================================================================

type (
	smapX struct {
		_sgl     *memsys.SGL // jsp-formatted
		vstr     string      // itoa(Version)
		weighted bool        // published Smap only (joinReq)
		meta.Smap
	}
	smapOwner struct {
		smap    ratomic.Pointer[smapX]
		sls     *sls
		fpath   string
		mpath   string // target's 2nd copy
		immSize int64
		mu      sync.Mutex
		// ditto
		isTarget bool
	}
	sls struct {
		listeners map[string]meta.Slistener
		postCh    chan int64
		wg        sync.WaitGroup
		mu        sync.RWMutex
		running   atomic.Bool
	}
	smapModifier struct {
		pre   func(ctx *smapModifier, clone *smapX) error
		post  func(ctx *smapModifier, clone *smapX)
		final func(ctx *smapModifier, clone *smapX)

		smap     *smapX        // pre-modification smap that the modifier clones (and modifies)
		rmdCtx   *rmdModifier  // in particular, rmd prev and cur (below)
		waitTout time.Duration // metasync wait after enqueueing: <0 unbounded, >0 bounded, 0 none (RMD wait takes precedence)

		msg         *apc.ActMsg  // action modifying smap (apc.Act*)
		nsi         *meta.Snode  // new node to be added
		osi         *meta.Snode  // node with the same ID that nsi replaced (see putNode)
		nversStr    string       // joining node's software version
		nid         string       // node ID of the candidate primary
		sid         string       // ID of the node to modify
		sids        []string     // IDs of nodes to modify as one operation
		flags       cos.BitFlags // enum cmn.Snode* to set or clear
		nver        int64        // new Smap version (cloned and modified `smap` - see above)
		status      int          // resulting http.Status*
		interrupted bool         // target reports interrupted rebalance
		restarted   bool         // target reports cold restart (powercycle)
		skipReb     bool         // skip rebalance when target added/removed
		gfn         bool         // sent start-gfn notification
	}

	smapUpdatedCB func(newSmap, oldSmap *smapX, nfl, ofl cos.BitFlags)
)

// interface guard
var (
	_ revs               = (*smapX)(nil)
	_ meta.Sowner        = (*smapOwner)(nil)
	_ meta.SmapListeners = (*sls)(nil)
)

func (ctx *smapModifier) nodeIDs() []string {
	if len(ctx.sids) > 0 {
		debug.Assert(ctx.sid == "")
		return ctx.sids
	}
	if ctx.sid != "" {
		return []string{ctx.sid}
	}
	return nil
}

// as revs
func (*smapX) tag() string       { return revsSmapTag }
func (m *smapX) version() int64  { return m.Version }
func (m *smapX) uuid() string    { return m.UUID }
func (*smapX) jit(p *proxy) revs { return p.owner.smap.get() }

func (m *smapX) sgl() *memsys.SGL {
	if m._sgl.IsNil() {
		return nil
	}
	return m._sgl
}

func (m *smapX) marshal() []byte {
	m._sgl = m._encode(0)
	return m._sgl.Bytes()
}

func (m *smapX) _encode(immSize int64) (sgl *memsys.SGL) {
	sgl = memsys.PageMM().NewSGL(immSize)
	err := jsp.Encode(sgl, m, m.JspOpts())
	debug.AssertNoErr(err)
	return
}

func (m *smapX) _free() {
	m._sgl.Free()
	m._sgl = nil
}

///////////
// smapX //
///////////

func newSmap() (smap *smapX) {
	smap = &smapX{}
	smap.init(8, 8)
	return
}

func (m *smapX) init(tsize, psize int) {
	m.Tmap = make(meta.NodeMap, tsize)
	m.Pmap = make(meta.NodeMap, psize)
}

//
// begin IC -----------
//

// executed only by primary
func (m *smapX) staffIC() (changed bool) {
	members := meta.NodeMap{m.Primary.ID(): m.Primary}
	// prefer electable proxies; within each group, retain existing members first
	for _, nonElectable := range []bool{false, true} {
		for _, existing := range []bool{true, false} {
			for pid, psi := range m.Pmap {
				if len(members) >= meta.DfltCountIC {
					break
				}
				if psi.InMaintOrDecomm() || psi.Flags.IsSet(meta.SnodeNonElectable) != nonElectable || psi.IsIC() != existing {
					continue
				}
				members[pid] = psi
			}
		}
	}
	// apply only membership changes, without clearing and re-adding retained members
	for pid, psi := range m.Pmap {
		_, selected := members[pid]
		if selected == psi.IsIC() {
			continue
		}
		if selected {
			m.setNodeFlags(pid, meta.SnodeIC)
		} else {
			m.clearNodeFlags(pid, meta.SnodeIC)
		}
		changed = true
	}
	m.Primary = m.GetProxy(m.Primary.ID())
	return changed
}

// check configured "original" and "discovery" URLs vs IC members' control,
// or pick IC members to provide alternative ones
func (m *smapX) configURLsIC(original, discovery string) (orig, disc string) {
	// Do not modify discovery once set for K8s as we expect it to be the dynamic headless service URL
	if k8s.IsK8s() && discovery != "" {
		disc = discovery
	}

	// extra effort to avoid changing existing URLs if they work
	for _, psi := range m.Pmap {
		if !m.IsIC(psi) || psi.InMaintOrDecomm() {
			continue
		}
		if orig == "" && original != "" && psi.URL(cmn.NetIntraControl) == original {
			orig = original
		} else if disc == "" && discovery != "" && psi.URL(cmn.NetIntraControl) == discovery {
			disc = discovery
		}
		if orig != "" && disc != "" {
			return orig, disc
		}
	}
	// pick alternatives
outer:
	for _, psi := range m.Pmap {
		if !m.IsIC(psi) || psi.InMaintOrDecomm() {
			continue
		}
		switch {
		case orig == "":
			orig = psi.URL(cmn.NetIntraControl)
		case disc == "":
			disc = psi.URL(cmn.NetIntraControl)
		default:
			break outer
		}
	}
	return orig, disc
}

//
// end IC -----------
//

// to be used exclusively at startup - compare with validate() below
func (m *smapX) isValid() bool {
	if m == nil {
		return false
	}
	if m.Primary == nil {
		return false
	}
	if m.isPresent(m.Primary) {
		debug.Assert(m.Primary.ID() != "")
		return m.Primary.ID() != ""
	}
	return false
}

// a stronger version of the above
//
//nolint:staticcheck // making an exception for Smap
func (m *smapX) validate() error {
	if m == nil {
		return errors.New(clusterMap + " is <nil>")
	}
	if m.version() == 0 {
		return errors.New(clusterMap + " v0")
	}
	if m.Primary == nil {
		return errors.New(clusterMap + ": primary <nil>")
	}
	if m.Primary.ID() == "" { // (received Smap may be malformed - see clupost.verify)
		return errors.New(clusterMap + ": primary with empty ID")
	}
	if !m.isPresent(m.Primary) {
		return errors.New(clusterMap + ": primary not present")
	}
	if !cos.IsValidUUID(m.UUID) {
		return fmt.Errorf(clusterMap+": invalid UUID %q", m.UUID)
	}
	return m.checkSoftVersion()
}

func (m *smapX) isPrimary(self *meta.Snode) bool {
	if !m.isValid() {
		return false
	}
	return m.Primary.ID() == self.ID()
}

func (m *smapX) isPresent(si *meta.Snode) bool {
	if si.IsProxy() {
		psi := m.GetProxy(si.ID())
		return psi != nil
	}
	tsi := m.GetTarget(si.ID())
	return tsi != nil
}

func (m *smapX) addTarget(tsi *meta.Snode) {
	if si := m.GetNode(tsi.ID()); si != nil {
		cos.Assertf(false, "FATAL: duplicate SID: new %s vs %s", tsi.StringEx(), si.StringEx())
	}
	tsi.SetName()
	tsi.InitNetNamer()
	m.Tmap[tsi.ID()] = tsi
	m.Version++
}

func (m *smapX) addProxy(psi *meta.Snode) {
	if si := m.GetNode(psi.ID()); si != nil {
		cos.Assertf(false, "FATAL: duplicate SID: new %s vs %s", psi.StringEx(), si.StringEx())
	}
	psi.SetName()
	m.Pmap[psi.ID()] = psi
	m.Version++
}

func (m *smapX) delTarget(sid string) {
	if m.GetTarget(sid) == nil {
		cos.Assertf(false, "FATAL: target %q is not in: %s", sid, m.pp())
	}
	delete(m.Tmap, sid)
	m.Version++
}

func (m *smapX) delProxy(pid string) {
	if m.GetProxy(pid) == nil {
		cos.Assertf(false, "FATAL: proxy %q is not in: %s", pid, m.pp())
	}
	delete(m.Pmap, pid)
	m.Version++
}

// add or replace the node; return the replaced one (same ID), if any
func (m *smapX) putNode(nsi *meta.Snode, flags cos.BitFlags) (old *meta.Snode) {
	id := nsi.ID()
	nsi.Flags = flags
	if nsi.IsProxy() {
		if old = m.GetProxy(id); old != nil {
			m.delProxy(id)
		}
		m.addProxy(nsi)
	} else {
		debug.AssertFunc(func() bool { return nsi.IsTarget() })
		if old = m.GetTarget(id); old != nil { // ditto
			nsi.Placement = old.Placement // primary-assigned
			m.delTarget(id)
		} else {
			nsi.Placement = nil // new target: the caller assigns (see clupost.placementWeight)
		}
		m.addTarget(nsi)
	}
	return old
}

func (m *smapX) clone() *smapX {
	dst := &smapX{}
	cos.CopyStruct(dst, m)
	debug.Assert(dst.vstr == m.vstr)
	dst.init(m.CountTargets(), m.CountProxies())
	for id, v := range m.Tmap {
		dst.Tmap[id] = v.Clone()
	}
	for id, v := range m.Pmap {
		dst.Pmap[id] = v.Clone()
	}
	dst.Primary = dst.GetProxy(m.Primary.ID())
	dst._sgl = nil
	return dst
}

func (m *smapX) merge(dst *smapX, override bool) (added int, err error) {
	for id, si := range m.Tmap {
		err = dst.handleDuplicateNode(si, override)
		if err != nil {
			return
		}
		if _, ok := dst.Tmap[id]; !ok {
			if _, ok = dst.Pmap[id]; !ok {
				dst.Tmap[id] = si
				added++
			}
		}
	}
	for id, si := range m.Pmap {
		err = dst.handleDuplicateNode(si, override)
		if err != nil {
			return
		}
		if _, ok := dst.Pmap[id]; !ok {
			if _, ok = dst.Tmap[id]; !ok {
				dst.Pmap[id] = si
				added++
			}
		}
	}
	if m.UUID != "" && dst.UUID == "" {
		dst.UUID = m.UUID
		dst.CreationTime = m.CreationTime
	}
	return
}

// detect duplicate URL and/or IP
// if `del` is true delete the old one so that the sender can update Snode
func (m *smapX) handleDuplicateNode(nsi *meta.Snode, del bool) (err error) {
	var osi *meta.Snode
	if osi, err = m.IsDupNet(nsi); err == nil {
		return
	}
	if !del {
		return
	}
	// TODO: more diligence in determining old-ness
	nlog.Errorf("%v: removing old (?) %s from the current %s and future Smaps", err, osi, m)
	err = nil
	if osi.IsProxy() {
		m.delProxy(osi.ID())
	} else {
		m.delTarget(osi.ID())
	}
	return
}

func (m *smapX) validateUUID(si *meta.Snode, newSmap *smapX, sender string, code cieCode) (err error) {
	if m == nil || newSmap == nil || newSmap.Version == 0 {
		return
	}
	if !cos.IsValidUUID(m.UUID) || !cos.IsValidUUID(newSmap.UUID) {
		return
	}
	if m.UUID == newSmap.UUID {
		return
	}
	// cluster integrity error (cie)
	if sender == "" {
		sender = "???"
	}
	s := fmt.Sprintf("%s: Smaps have different UUIDs: local [%s, %s] vs from [%s, %s]",
		ciError(code), si, m.StringEx(), sender, newSmap.StringEx())
	err = &errSmapUUIDDiffer{s}
	return
}

func (m *smapX) pp() string {
	s, _ := jsoniter.MarshalIndent(m, "", " ")
	return string(s)
}

func (m *smapX) _applyFlags(si *meta.Snode, newFlags cos.BitFlags) {
	si.Flags = newFlags
	if si.IsTarget() {
		m.Tmap[si.ID()] = si
	} else {
		m.Pmap[si.ID()] = si
	}
	m.Version++
}

// Must be called under lock
func (m *smapX) setNodeFlags(sid string, flags cos.BitFlags) {
	si := m.GetNode(sid)
	newFlags := si.Flags.Set(flags)
	if flags.IsAnySet(meta.SnodeMaintDecomm) {
		newFlags = newFlags.Clear(meta.SnodeIC)
	}
	m._applyFlags(si, newFlags)
}

// Must be called under lock
func (m *smapX) clearNodeFlags(id string, flags cos.BitFlags) {
	si := m.GetNode(id)
	m._applyFlags(si, si.Flags.Clear(flags))
}

// restore primary-assigned flags and weights; keep fresh endpoints and keys
func (m *smapX) mergeNodeProps(from *smapX) (clone *smapX) {
	clone = m
	all := []meta.NodeMap{from.Tmap, from.Pmap}
	for _, mm := range all {
		for _, osi := range mm {
			nsi := m.GetNode(osi.ID())
			if nsi == nil {
				continue
			}
			weighted := osi.PlacementWeight() > 0 // otherwise, keep the requested weight (if any)
			if osi.Flags == nsi.Flags && (!weighted || osi.PlacementWeight() == nsi.PlacementWeight()) {
				continue
			}
			if clone == m {
				clone = m.clone()
			}
			nsi = clone.GetNode(osi.ID())
			nsi.Flags = osi.Flags
			if weighted {
				nsi.Placement = osi.Placement
			}
			if nsi.IsTarget() {
				clone.Tmap[nsi.ID()] = nsi
			} else {
				clone.Pmap[nsi.ID()] = nsi
			}
		}
	}
	return clone
}

///////////////
// smapOwner //
///////////////

func newSmapOwner(config *cmn.Config, isTarget bool) *smapOwner {
	return &smapOwner{
		sls:      newSmapListeners(),
		fpath:    filepath.Join(config.ConfigDir, fname.Smap),
		isTarget: isTarget,
	}
}

// Load the main (ConfigDir) replica.
// NOTE:
// - when the main replica loads we ignore the backup outright - not compared, not merged;
// - this is intentional; compare with the respective BMD logic
func (r *smapOwner) load(smap *smapX) (fromPath string, err error) {
	_, err = jsp.LoadMeta(r.fpath, smap)
	if err == nil {
		if smap.version() != 0 && smap.isValid() && cos.IsValidUUID(smap.UUID) {
			return r.fpath, nil
		}
		err = fmt.Errorf("unexpected: persistent %s is invalid", smap)
	}

	// try backup
	if fromPath = r.loadBackup(smap, err); fromPath != "" {
		return fromPath, nil
	}
	if cos.IsNotExist(err) {
		return "", nil // likely: keep starting up with no Smap
	}
	return "", err
}

// (target only) recover from the mountpath backup when the ConfigDir copy cannot be loaded:
// - scan all available mountpaths: the HRW-selected location may have changed since the last write
// - missing, unreadable, and invalid copies are tolerated
// - among valid copies with the same cluster UUID, the highest version wins
// - conflicting UUIDs constitute a fatal cluster-integrity error
func (r *smapOwner) loadBackup(smap *smapX, prevErr error) (fromPath string) {
	if !r.isTarget {
		return ""
	}
	var (
		maxv   *smapX
		mpath  string
		cnt    int
		anyErr bool
	)
	for _, mi := range fs.GetAvail() {
		fpath := filepath.Join(mi.Path, fname.Smap)
		cand, err := _loadSmap(fpath)
		if err != nil {
			if !cos.IsNotExist(err) {
				nlog.Errorln("failed to load Smap backup from", fpath, "err:", err)
				anyErr = true
			}
			continue
		}
		cnt++
		if maxv == nil {
			maxv, mpath = cand, mi.Path
			continue
		}
		if cand.UUID != maxv.UUID {
			if cand.UUID != maxv.UUID {
				cos.ExitLogf("%s: Smap backups have different UUIDs: [%s from %q] vs [%s from %q]",
					ciError(cieSmapBackupUUID), maxv.StringEx(), filepath.Join(mpath, fname.Smap), cand.StringEx(), fpath)
			}
			return ""
		}
		if cand.version() > maxv.version() {
			maxv, mpath = cand, mi.Path
		}
	}
	if maxv == nil {
		return ""
	}
	if cnt > 1 {
		nlog.Warningln("multiple Smap backups:", cnt, "- taking", maxv.String(), "from", mpath)
	} else if !anyErr {
		// remember the location iff it is the sole copy;
		// otherwise, leave r.mpath empty so the next store performs a full sweep
		r.mpath = mpath
	}
	*smap = *maxv
	nlog.Warningln("loaded Smap backup copy:", smap.StringEx(),
		"from", mpath, "after failing to load it from", r.fpath, "[", prevErr, "]")
	return filepath.Join(mpath, fname.Smap)
}

func _loadSmap(fpath string) (*smapX, error) {
	smap := newSmap()
	if _, err := jsp.LoadMeta(fpath, smap); err != nil {
		return nil, err
	}
	if smap.version() == 0 || !smap.isValid() || !cos.IsValidUUID(smap.UUID) {
		return nil, fmt.Errorf("invalid %s", smap)
	}
	return smap, nil
}

func (r *smapOwner) Get() *meta.Smap               { return &r.get().Smap }
func (r *smapOwner) Listeners() meta.SmapListeners { return r.sls }

//
// private
//

// put new smap version
func (r *smapOwner) put(smap *smapX) {
	// residual (in-memory) initialization
	smap.InitDigests()
	smap.vstr = strconv.FormatInt(smap.Version, 10)

	for _, psi := range smap.Pmap {
		psi.SetName()
	}
	smap.weighted = false
	for _, tsi := range smap.Tmap {
		if tsi.Placement != nil {
			smap.weighted = true
		}
		tsi.SetName()
		tsi.InitNetNamer()
	}

	// put and notify
	r.smap.Store(smap)
	r.sls.notify(smap.version())
}

func (r *smapOwner) get() *smapX { return r.smap.Load() }

func (r *smapOwner) synchronize(si *meta.Snode, newSmap *smapX, payload msPayload, cb smapUpdatedCB) error {
	if err := newSmap.validate(); err != nil {
		debug.Assertf(false, "%s: %s is invalid: %v", si, newSmap, err)
		return err
	}

	var (
		ofl, nfl cos.BitFlags
		ofs, nfs string
	)
	r.mu.Lock()
	smap := r.get()
	if smap != nil && smap.UUID == newSmap.UUID && newSmap.Version >= smap.Version && smap.higherSoftVersion(newSmap) {
		r.mu.Unlock()
		return fmt.Errorf("%s: cannot lower cluster software version from %q to %q", si, smap.SoftVersion, newSmap.SoftVersion)
	}
	if nsi := newSmap.GetNode(si.ID()); nsi != nil && si.Flags != nsi.Flags {
		ofl, nfl = si.Flags, nsi.Flags
		ofs, nfs = si.Fl2S(), nsi.Fl2S()
		si.Flags = nsi.Flags
	}
	if smap != nil {
		curVer, newVer := smap.Version, newSmap.version()
		if newVer <= curVer {
			if newSmap.UUID == smap.UUID && newSmap.higherSoftVersion(smap) {
				r.mu.Unlock()
				return fmt.Errorf("%s: cannot install software level %s from %s over %s", si, newSmap.SoftVersion, newSmap, smap)
			}
			var err error
			if newVer < curVer {
				// considered benign in most cases
				err = newErrDowngrade(si, smap.String(), newSmap.String())
			}
			r.mu.Unlock()
			return err
		}
	}

	if err := r.save(r.fpath, newSmap, payload); err != nil {
		r.mu.Unlock()
		return err
	}
	r.storeBackup(newSmap, payload) // best-effort 2nd copy
	r.put(newSmap)

	r.mu.Unlock()

	if ofl != nfl {
		nlog.Infof("%s flags: from %s to %s", si, ofs, nfs)
	}
	cb(newSmap, smap, nfl, ofl)

	return nil
}

func (r *smapOwner) persist(newSmap *smapX) error {
	return r.save(r.fpath, newSmap, nil)
}

// reuse the metasync bytes for both copies (under the Smap lock)
func (r *smapOwner) save(fpath string, newSmap *smapX, payload msPayload) error {
	if b := payload[revsSmapTag]; b != nil {
		if err := jsp.SaveMeta(fpath, newSmap, cos.NewBuffer(b)); err == nil {
			return nil
		}
	}
	sgl := newSmap._sgl
	if sgl == nil {
		sgl = newSmap._encode(r.immSize)
		r.immSize = max(r.immSize, sgl.Len())
		defer sgl.Free()
	}
	return jsp.SaveMeta(fpath, newSmap, sgl)
}

// executes under lock
func (r *smapOwner) prepost(ctx *smapModifier) (clone *smapX, err error) {
	ctx.smap = r.get()
	clone = ctx.smap.clone()
	if err = ctx.pre(ctx, clone); err != nil {
		return
	}
	clone._sgl = clone._encode(r.immSize)
	r.immSize = max(r.immSize, clone._sgl.Len())
	if err := r.persist(clone); err != nil {
		clone._free()
		return nil, cmn.NewErrFailedTo(nil, "persist", clone, err)
	}
	ctx.nver = clone.version()
	if ctx.final == nil {
		clone._free()
	}
	r.put(clone)
	if ctx.post != nil {
		ctx.post(ctx, clone)
	}
	return
}

func (r *smapOwner) modify(ctx *smapModifier) error {
	r.mu.Lock()
	clone, err := r.prepost(ctx)
	r.mu.Unlock()
	if err != nil {
		return err
	}
	if ctx.final != nil {
		ctx.final(ctx, clone)
	}
	return nil
}

// (target only) second copy on a single HRW-selected mountpath
// - best-effort: no error propagation, never fatal
// - seed, not a replica: contributes UUID + peer URLs at startup, never authoritative
// - caller must hold r.mu
func (r *smapOwner) storeBackup(smap *smapX, payload msPayload) {
	if !r.isTarget {
		return
	}
	mi, _, err := fs.Hrw(cos.UnsafeB(fname.Smap))
	if err != nil {
		return // no mountpaths
	}
	if err := r.save(filepath.Join(mi.Path, fname.Smap), smap, payload); err != nil {
		nlog.Errorln("failed to backup", smap.String(), "=>", mi.String(), "err:", err)
		return
	}

	// track last-used mpath <= smap
	if r.mpath == "" {
		// first backup(?)
		for _, omi := range fs.GetAvail() {
			if omi.Path != mi.Path {
				cos.RemoveFile(filepath.Join(omi.Path, fname.Smap))
			}
		}
	} else if r.mpath != mi.Path { // moved
		cos.RemoveFile(filepath.Join(r.mpath, fname.Smap))
	}
	r.mpath = mi.Path
}

/////////
// sls //
/////////

func newSmapListeners() *sls {
	sls := &sls{
		listeners: make(map[string]meta.Slistener, 16),
		postCh:    make(chan int64, dfltControlChanCap),
	}
	return sls
}

func (sls *sls) run() {
	// drain
	for len(sls.postCh) > 0 {
		<-sls.postCh
	}
	sls.wg.Done()
	sls.running.Store(true)
	for ver := range sls.postCh {
		if ver == -1 {
			break
		}
		sls.mu.RLock()
		for _, l := range sls.listeners {
			// NOTE: Reg() or Unreg() from inside ListenSmapChanged() callback
			// may cause a trivial deadlock
			l.ListenSmapChanged()
		}
		sls.mu.RUnlock()
	}
	// drain
	for len(sls.postCh) > 0 {
		<-sls.postCh
	}
}

func (sls *sls) Reg(sl meta.Slistener) {
	cos.Assert(sl.String() != "")
	sls.mu.Lock()
	_, ok := sls.listeners[sl.String()]
	debug.Assert(!ok)
	sls.listeners[sl.String()] = sl
	if len(sls.listeners) == 1 {
		sls.wg.Add(1)
		go sls.run()
		sls.wg.Wait()
	}
	sls.mu.Unlock()
}

func (sls *sls) Unreg(sl meta.Slistener) {
	sls.mu.Lock()
	_, ok := sls.listeners[sl.String()]
	cos.Assert(ok)
	delete(sls.listeners, sl.String())
	if len(sls.listeners) == 0 {
		sls.running.Store(false)
		sls.postCh <- -1
	}
	sls.mu.Unlock()
}

func (sls *sls) notify(ver int64) {
	debug.Assert(ver >= 0)
	if !sls.running.Load() {
		return
	}
	sls.postCh <- ver
	if l, c := len(sls.postCh), cap(sls.postCh); l > c/2 {
		nlog.ErrorDepth(1, cos.ErrWorkChanFull, l, c, "Smap version:", ver) // unlikely
	}
}
