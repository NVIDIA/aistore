// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2021-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/cmn/nlog"
)

type (
	globalConfig struct {
		encoded []byte // immutable JSP encoding
		cmn.ClusterConfig
	}
	configOwner struct {
		globalFpath    string
		immSize        int
		diskRLOnDemand atomic.Bool // persisted global config, before daemon overrides
		sync.Mutex
	}

	configModifier struct {
		pre   func(ctx *configModifier, clone *globalConfig) (updated bool, err error)
		final func(ctx *configModifier, clone *globalConfig)

		oldConfig *cmn.Config
		toUpdate  *cmn.ConfigToSet
		msg       *apc.ActMsg
		query     url.Values
		hdr       http.Header
		wait      bool
		lockSmap  bool // serialize the version check and config update with joins
	}
)

// interface guard
var _ revs = (*globalConfig)(nil)

// as revs
func (*globalConfig) tag() string           { return revsConfTag }
func (config *globalConfig) version() int64 { return config.Version }
func (config *globalConfig) uuid() string   { return config.UUID }
func (*globalConfig) jit(p *proxy) revs     { g, _ := p.owner.config.get(); return g }

// keep the local shared secret within the same cluster only.
// force-join forwards the original smapvote to other nodes.
func (config *globalConfig) smapVoteConfig(local *cmn.Config) *cmn.ClusterConfig {
	sig, prev := config.Auth.Signature, local.Auth.Signature
	if config.UUID != local.UUID || sig == nil || sig.Key != "" || !sig.IsHMAC() ||
		prev == nil || prev.Key == "" || !prev.IsHMAC() {
		return &config.ClusterConfig
	}
	clone, s := config.ClusterConfig, *sig
	s.Key = prev.Key
	clone.Auth.Signature = &s
	return &clone
}

func (config *globalConfig) marshal() []byte {
	if config.encoded != nil {
		return config.encoded
	}
	b, err := config._encode(0)
	cos.AssertNoErr(err)
	return b
}

func (config *globalConfig) _encode(immSize int) ([]byte, error) {
	sparse := *config
	sparse.ClusterConfig.PruneOmittables()
	return jsp.EncodeBytes(&sparse, config.JspOpts(), immSize)
}

// Invariant: cluster config is sparse at rest and on the wire (see PruneOmittables),
// and fully materialized in memory. _decode, _loadMeta, and _loadPlain below are the
// read-side counterparts of _encode above: every globalConfig handed to a caller must
// pass through one of the three.
// NOTE: _encode prunes a private copy; hydration, conversely, is in-place.

func (config *globalConfig) _decode(r io.Reader, tag string) error {
	if _, err := jsp.Decode(r, config, config.JspOpts(), tag); err != nil {
		return err
	}
	return config.ClusterConfig.HydrateOmittables()
}

func (config *globalConfig) _loadMeta(fpath string) error {
	if _, err := jsp.LoadMeta(fpath, config); err != nil {
		return err
	}
	return config.ClusterConfig.HydrateOmittables()
}

func (config *globalConfig) _loadPlain(fpath string) error {
	if _, err := jsp.Load(fpath, config, jsp.Plain()); err != nil {
		return err
	}
	return config.ClusterConfig.HydrateOmittables()
}

/////////////////
// configOwner //
/////////////////

func rlBackendOnDemand(rl *cmn.RateLimitConf) bool {
	return rl != nil && rl.Backend.OnDemand
}

// nil if omitted, false to disable on-demand rate limiting
func rlBackendOnDemandUpdate(update *cmn.ConfigToSet) *bool {
	if rl := update.RateLimit; rl != nil && rl.Backend != nil {
		return rl.Backend.OnDemand
	}
	return nil
}

func newConfigOwner(config *cmn.Config) (co *configOwner) {
	co = &configOwner{}
	co.globalFpath = filepath.Join(config.ConfigDir, fname.GlobalConfig)
	saved, err := co.get()
	co.diskRLOnDemand.Store(err != nil || (saved != nil && rlBackendOnDemand(saved.RateLimit)))
	return
}

// NOTE:
// iff user ever executed transient config updates this loaded
// from disk version will differ from in-memory cmn.GCO.Get()
// (with respect to those in-memory only updated values)
// See also:
// - api.SetClusterConfig
// - apc.QparamTransient
func (co *configOwner) get() (clone *globalConfig, err error) {
	clone = &globalConfig{}
	if err = clone._loadMeta(co.globalFpath); err == nil {
		return clone, nil
	}
	if cos.IsNotExist(err) {
		err = nil
	} else {
		nlog.Errorf("failed to load global config from %s: %v", co.globalFpath, err)
	}
	return nil, err
}

func (*configOwner) version() int64 { return cmn.GCO.Get().Version }

// is called under co.lock
func (co *configOwner) _runPre(ctx *configModifier) (clone *globalConfig, err error) {
	clone, err = co.get()
	if err != nil {
		return nil, err
	}
	if clone == nil {
		// missing config - try to load initial plain-text
		clone = &globalConfig{}
		if err = clone._loadPlain(cmn.GCO.GetInitialGconfPath()); err != nil { // must exist
			return clone, err
		}
	}

	var updated bool
	if updated, err = ctx.pre(ctx, clone); err != nil || !updated {
		return nil, err
	}

	clone.Version++
	clone.LastUpdated = time.Now().String()
	ctx.oldConfig = cmn.GCO.Get()
	if err := cmn.GCO.Update(&clone.ClusterConfig); err != nil {
		return nil, err
	}

	clone.encoded, err = clone._encode(co.immSize)
	if err != nil {
		return nil, err
	}
	if err = co.persist(clone, nil); err != nil {
		return nil, cmn.NewErrFailedTo(nil, "persist", clone, err)
	}
	return clone, nil
}

// lock order: Smap -> config; release before metasync
func (p *proxy) modifyConfig(ctx *configModifier) (config *globalConfig, err error) {
	co := p.owner.config
	if ctx.lockSmap {
		p.owner.smap.mu.Lock()
	}
	co.Lock()
	config, err = co._runPre(ctx)
	co.Unlock()
	if ctx.lockSmap {
		p.owner.smap.mu.Unlock()
	}
	if err != nil || config == nil {
		return config, err
	}
	if ctx.final != nil {
		ctx.final(ctx, config)
	}
	return config, nil
}

func (co *configOwner) persist(clone *globalConfig, payload msPayload) (err error) {
	defer func() {
		if err == nil {
			co.diskRLOnDemand.Store(rlBackendOnDemand(clone.RateLimit))
		}
	}()
	if co.persistBytes(payload, co.globalFpath) {
		return nil
	}

	b := clone.encoded
	if b == nil {
		b, err = clone._encode(co.immSize)
		if err != nil {
			return err
		}
	}
	co.immSize = min(cap(b), 2*len(b))
	return jsp.SaveMeta(co.globalFpath, clone, cos.NewBuffer(b))
}

func (*configOwner) persistBytes(payload msPayload, globalFpath string) (done bool) {
	if payload == nil {
		return
	}
	confValue := payload[revsConfTag]
	if confValue == nil {
		return
	}
	var (
		config globalConfig
		wto    = cos.NewBuffer(confValue)
	)
	err := jsp.SaveMeta(globalFpath, &config, wto)
	done = err == nil
	return
}

// must be called under config-owner lock
func setConfig(toUpdate *cmn.ConfigToSet, transient bool) error {
	clone := cmn.GCO.Clone()
	if err := setConfigInMem(toUpdate, clone, apc.Daemon, transient); err != nil {
		return err
	}

	override := cmn.GCO.GetOverride()
	if override == nil {
		override = toUpdate
	} else {
		override.Merge(toUpdate)
	}
	if !transient {
		if err := cmn.SaveOverrideConfig(clone.ConfigDir, override); err != nil {
			return err
		}
	}

	cmn.GCO.Put(clone)
	cmn.GCO.PutOverride(override)
	return nil
}

func setConfigInMem(toUpdate *cmn.ConfigToSet, config *cmn.Config, asType string, transient bool) error {
	return config.UpdateClusterConfig(toUpdate, asType, cmn.CopyPropsOpts{Transient: transient})
}

func (co *configOwner) resetDaemonConfig() (err error) {
	co.Lock()
	oldConfig := cmn.GCO.Get()
	config, err := co.get()
	if err != nil || config == nil {
		co.Unlock()
		nlog.Infof("Warning: reset config %s: %v", oldConfig, err)
		return err
	}
	cmn.GCO.PutOverride(nil)
	err = cos.RemoveFile(filepath.Join(oldConfig.ConfigDir, fname.OverrideConfig))
	if err != nil {
		co.Unlock()
		return
	}
	cmn.GCO.Update(&config.ClusterConfig)
	co.Unlock()
	return
}
