// Package apc: API control messages and constants
/*
 * SPDX-FileCopyrightText: Copyright (c) 2021-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package apc

import (
	"fmt"

	"github.com/NVIDIA/aistore/cmn/cos"
)

// -------------------------------------------------------------
// RESTful URL path: levels l1/l2/l3
// -------------------------------------------------------------

// API version (l1)
const Version = "v1"

// API endpoints (l2)
// listener access is defined by proxy/target initRecvHandlers, not by these constants
const (
	Buckets  = "buckets"
	Objects  = "objects"
	EC       = "ec" // intra-cluster
	Daemon   = "daemon"
	Metasync = "metasync" // intra-cluster
	Health   = "health"
	Vote     = "vote" // intra-cluster
	S3       = "s3"
	ML       = "ml"

	// extensions
	Download = "download" // downloader
	Sort     = "sort"     // Deprecated: dsort is removed (stub only)
	ETL      = "etl"

	// proxy only
	Cluster = "cluster" // primary
	Tokens  = "tokens"  // auth & access
	Reverse = "reverse" // as in: reverse proxy
	Forward = "forward" // intra-cluster: client request => primary
	IC      = "ic"      // intra-cluster information center
	Notifs  = "notifs"  // intra-cluster notifications

	// target only
	ObjStream = "objstream" // intra-cluster transport streams
	Xactions  = "xactions"  // intra-cluster job execution/control
	Txn       = "txn"       // intra-cluster 2PC transactions
)

// AuthN server endpoints (l2)
const (
	Users      = "users"
	Clusters   = "clusters"
	Roles      = "roles"
	OIDCPrefix = ".well-known"
	OIDCConfig = "openid-configuration"
	JWKS       = "jwks.json"
	PubKey     = "public-key"
	Rotate     = "rotate-key"
)

// l3 ---
const (
	Voteres  = "result"
	VoteInit = "init"
	PriStop  = "primary-stopping"

	// (see the corresponding action messages above)
	Keepalive = "keepalive"
	AdminJoin = "join-by-admin" // when node is added by admin
	SelfJoin  = "autoreg"       // self-joining cluster at node startup

	// target
	Mountpaths = "mountpaths"

	// Prometheus metrics
	Metrics = "metrics"

	// downloader
	Remove = "remove"

	LoadX509 = "load-x509"

	// ETL
	ETLLogs    = "logs"
	ETLObject  = "_object"
	ETLHealth  = "health"
	ETLMetrics = "metrics"

	// ETL webserver
	ETLDownload = "download"

	// ETL proxy only
	ETLStart = Start
	ETLStop  = Stop

	// ETL target only
	ETLDetails = "details"

	// ML
	Moss = "moss"
)

// common
const (
	Init  = "init"
	Start = "start"
	Stop  = "stop"
	Abort = "abort"

	Finished = "finished"
	Progress = "progress"
)

// 2PC
const (
	Begin2PC  = "begin"
	Commit2PC = "commit"
	Abort2PC  = Abort

	Query2PC = "query"
)

type URLPath struct {
	S string
	L []string
}

func Validate2PC(phase string) error {
	if phase == Begin2PC || phase == Commit2PC || phase == Abort2PC {
		return nil
	}
	return fmt.Errorf("invalid 2PC phase %q (expecting begin|commit|abort)", phase)
}

func urlpath(words ...string) URLPath {
	return URLPath{L: words, S: cos.JoinW0(words[0], words[1:]...)}
}

// public and intra-cluster paths; methods, selectors, and actions further restrict access
// public node-control relays: see revPubWhat, revPubAction, and revPubItem in ais/prxrev.go
var (
	URLPathS3 = urlpath(S3) // URLPath{[]string{S3}, S3}

	URLPathBuckets  = urlpath(Version, Buckets)
	URLPathObjects  = urlpath(Version, Objects)
	URLPathEC       = urlpath(Version, EC)
	URLPathNotifs   = urlpath(Version, Notifs)
	URLPathTxn      = urlpath(Version, Txn)
	URLPathXactions = urlpath(Version, Xactions)
	URLPathIC       = urlpath(Version, IC)
	URLPathHealth   = urlpath(Version, Health)
	URLPathMetasync = urlpath(Version, Metasync)

	URLPathClu        = urlpath(Version, Cluster)
	URLPathCluProxy   = urlpath(Version, Cluster, Proxy)
	URLPathCluUserReg = urlpath(Version, Cluster, AdminJoin) // public admin-join
	URLPathCluAutoReg = urlpath(Version, Cluster, SelfJoin)  // node bootstrap (separate join authentication)
	URLPathCluKalive  = urlpath(Version, Cluster, Keepalive) // intra-cluster keepalive
	URLPathCluDaemon  = urlpath(Version, Cluster, Daemon)    // (internal)
	URLPathCluSetConf = urlpath(Version, Cluster, ActSetConfig)
	URLPathCluAttach  = urlpath(Version, Cluster, ActAttachRemAis)
	URLPathCluDetach  = urlpath(Version, Cluster, ActDetachRemAis)

	URLPathCluX509 = urlpath(Version, Cluster, LoadX509)

	URLPathCluBendDisable = urlpath(Version, Cluster, ActDisableBackend)
	URLPathCluBendEnable  = urlpath(Version, Cluster, ActEnableBackend)

	URLPathDae          = urlpath(Version, Daemon)
	URLPathDaeProxy     = urlpath(Version, Daemon, Proxy)           // internal primary change
	URLPathDaeSetConf   = urlpath(Version, Daemon, ActSetConfig)    // public via reverse (revPubItem)
	URLPathDaeAdminJoin = urlpath(Version, Daemon, AdminJoin)       // internal admin-join handshake
	URLPathDaeForceJoin = urlpath(Version, Daemon, ActPrimaryForce) // internal force-join phases

	URLPathDaeBendDisable = urlpath(Version, Daemon, ActDisableBackend) // internal 2PC
	URLPathDaeBendEnable  = urlpath(Version, Daemon, ActEnableBackend)  // ditto

	URLPathDaeX509 = urlpath(Version, Daemon, LoadX509) // internal; public entry point: URLPathCluX509

	// public node-control entry point; only revPub* operations may be relayed onto intra-control
	URLPathReverse    = urlpath(Version, Reverse)
	URLPathReverseDae = urlpath(Version, Reverse, Daemon)

	// intra-control: POST for bucket initialization, otherwise append the original path
	URLPathForward = urlpath(Version, Forward)

	URLPathVote        = urlpath(Version, Vote)
	URLPathVoteInit    = urlpath(Version, Vote, Init)
	URLPathVoteProxy   = urlpath(Version, Vote, Proxy)
	URLPathVoteVoteres = urlpath(Version, Vote, Voteres)
	URLPathVotePriStop = urlpath(Version, Vote, PriStop)

	URLPathDownload       = urlpath(Version, Download)
	URLPathDownloadAbort  = urlpath(Version, Download, Abort)
	URLPathDownloadRemove = urlpath(Version, Download, Remove)

	URLPathETL       = urlpath(Version, ETL)
	URLPathETLObject = urlpath(Version, ETL, ETLObject)

	URLPathTokens   = urlpath(Version, Tokens) // authn
	URLPathUsers    = urlpath(Version, Users)
	URLPathClusters = urlpath(Version, Clusters)
	URLPathRoles    = urlpath(Version, Roles)
	URLPathPubKey   = urlpath(Version, PubKey)
	URLPathOIDC     = urlpath(OIDCPrefix, OIDCConfig)
	URLPathJWKS     = urlpath(OIDCPrefix, JWKS)
	URLPathRotate   = urlpath(Version, Rotate)

	URLPathML = urlpath(Version, ML)
)

func (u URLPath) Join(words ...string) string {
	return cos.JoinWP(u.S, words...)
}
