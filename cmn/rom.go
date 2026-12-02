// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import (
	"time"

	"github.com/NVIDIA/aistore/cmn/feat"
)

// read-mostly and most often used config values: assigned at startup and updated
// when cluster config changes to reduce the number of GCO.Get() calls

type readMostly struct {
	timeout struct {
		cplane    time.Duration // Config.Timeout.CplaneOperation
		keepalive time.Duration // MaxKeepalive
		ecstreams time.Duration // EcStreams
		sendfile  time.Duration // SendFile
		rxtimeout time.Duration // Transport.RxTimeout or derived (see TransportConf.rxTimeout)
	}
	statsTime          time.Duration // Config.Periodic.StatsTime
	features           feat.Flags
	level, modules     int
	testingEnv         bool
	clientAuthRequired bool
	signVerifyEnabled  bool
	proxyMediation     bool // AuthConf.RequiresProxyMediation(): clientAuthRequired || intra_cluster.request_auth
	useHTTPS           bool
}

var Rom readMostly

func (rom *readMostly) init() {
	rom.timeout.cplane = time.Second + time.Millisecond
	rom.timeout.keepalive = 2*time.Second + time.Millisecond
	rom.timeout.ecstreams = SharedStreamsDflt
	rom.statsTime = periodStatsTimeDflt
}

// Rom.Set is the single install point for every GCO.Put: startup (LoadConfig => GCO.Put)
// and metasync (_recvCfg => ... => GCO.Put)
func (rom *readMostly) Set(cfg *ClusterConfig) {
	rom.timeout.cplane = cfg.Timeout.CplaneOperation.D()
	rom.timeout.keepalive = cfg.Timeout.MaxKeepalive.D()
	if d := cfg.Timeout.EcStreams; d != 0 {
		rom.timeout.ecstreams = d.D()
	}
	rom.timeout.sendfile = cfg.Timeout.SendFile.D()
	if t := cfg.Transport; t != nil {
		rom.timeout.rxtimeout = t.rxTimeout(rom.timeout.sendfile)
	}
	if p := cfg.Periodic; p != nil && p.StatsTime != 0 {
		rom.statsTime = p.StatsTime.D()
	}
	rom.features = cfg.Features

	rom.clientAuthRequired = cfg.Auth.ClientAuthRequired

	prev := rom.signVerifyEnabled
	rom.signVerifyEnabled = cfg.Auth.IntraRequestAuthConfigured()
	if cur := rom.signVerifyEnabled; cur != prev && onSignVerifyToggle != nil {
		onSignVerifyToggle(cur)
	}

	// derived from the two above; still - stored rather than OR-ed
	rom.proxyMediation = cfg.Auth.RequiresProxyMediation()

	rom.useHTTPS = cfg.Net.HTTP.UseHTTPS

	// pre-parse for V (below)
	rom.level, rom.modules = cfg.Log.Level.Parse()
}

func (rom *readMostly) CplaneOperation() time.Duration { return rom.timeout.cplane }
func (rom *readMostly) MaxKeepalive() time.Duration    { return rom.timeout.keepalive }
func (rom *readMostly) EcStreams() time.Duration       { return rom.timeout.ecstreams }
func (rom *readMostly) SendFile() time.Duration        { return rom.timeout.sendfile }
func (rom *readMostly) RxTimeout() time.Duration       { return rom.timeout.rxtimeout }
func (rom *readMostly) StatsTime() time.Duration       { return rom.statsTime }
func (rom *readMostly) Features() feat.Flags           { return rom.features }
func (rom *readMostly) TestingEnv() bool               { return rom.testingEnv }
func (rom *readMostly) ClientAuthRequired() bool       { return rom.clientAuthRequired }
func (rom *readMostly) SignVerifyEnabled() bool        { return rom.signVerifyEnabled }
func (rom *readMostly) RequiresProxyMediation() bool   { return rom.proxyMediation }
func (rom *readMostly) UseHTTPS() bool                 { return rom.useHTTPS }

func (rom *readMostly) V(verbosity, fl int) bool {
	return rom.level >= verbosity || rom.modules&fl != 0
}
func (rom *readMostly) SuperV(verbosity, fl int) bool {
	return rom.level >= verbosity && rom.modules&fl != 0
}
