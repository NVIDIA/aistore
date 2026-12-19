// Package apc: API constant and control messages
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package apc

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"

	jsoniter "github.com/json-iterator/go"
)

// ActMsg.Action
// includes Xaction.Kind == ActMsg.Action (when the action is asynchronous)
// public and intra-cluster callers may share an action; access is endpoint-specific
const (
	ActCreateBck   = "create-bck"  // NOTE: compare w/ ActAddRemoteBck below
	ActDestroyBck  = "destroy-bck" // destroy bucket data and metadata
	ActSetBprops   = "set-bprops"
	ActResetBprops = "reset-bprops"

	ActSummaryBck = "summary-bck"

	ActECEncode  = "ec-encode" // erasure code a bucket
	ActECGet     = "ec-get"    // read erasure coded objects
	ActECPut     = "ec-put"    // erasure code objects
	ActECRespond = "ec-resp"   // respond to other targets' EC requests

	ActCopyBck = "copy-bck"
	ActETLBck  = "etl-bck"

	ActETLInline = "etl-inline"

	ActDownload = "download"

	ActBlobDl = "blob-download"

	ActMakeNCopies = "make-n-copies"
	ActPutCopies   = "put-copies"
	ActRechunk     = "rechunk"

	ActIndexShard       = "index-shard"
	ActDemandShardIndex = "index-shard-demand"
	ActSummaryShard     = "summary-shard"

	ActRebalance = "rebalance"
	ActMoveBck   = "move-bck"

	ActResilver = "resilver"

	ActElection = "election"

	ActLRU          = "lru"
	ActStoreCleanup = "cleanup-store"

	ActEvictRemoteBck = "evict-remote-bck" // evict remote bucket's data
	ActList           = "list"
	ActLoadLomCache   = "load-lom-cache"
	ActNewPrimary     = "new-primary"
	ActPromote        = "promote"
	ActRenameObject   = "rename-obj"
	ActRevokeToken    = "revoke-token"

	// multipart upload
	ActMptUpload   = "mpt-upload"   // create a new multipart upload
	ActMptComplete = "mpt-complete" // complete a multipart upload
	ActMptAbort    = "mpt-abort"    // abort a multipart upload

	// cluster and node config/stats
	// public daemon PUT bodies: see revPubAction in ais/prxrev.go
	ActResetStats  = "reset-stats"
	ActResetConfig = "reset-config"
	ActSetConfig   = "set-config" // public node updates use the set-config path item (revPubItem)

	ActRotateLogs = "rotate-logs"

	ActReloadBackendCreds = "reload-creds"

	ActClearLcache = "clear-lcache"

	ActShutdownCluster = "shutdown" // see also: ActShutdownNode

	// multi-object (via `ListRange`)
	ActCopyObjects     = "copy-listrange"
	ActDeleteObjects   = "delete-listrange"
	ActETLObjects      = "etl-listrange"
	ActEvictObjects    = "evict-listrange"
	ActPrefetchObjects = "prefetch-listrange"
	ActArchive         = "archive" // see ArchiveMsg

	ActAttachRemAis = "attach"
	ActDetachRemAis = "detach"

	ActEnableBackend  = "enable-bend"
	ActDisableBackend = "disable-bend"

	// node maintenance & cluster membership (see also ActRmNodeUnsafe below)
	// public cluster operations; their per-node phases are intra-cluster
	ActStartMaintenance = "start-maintenance" // put into maintenance state
	ActStopMaintenance  = "stop-maintenance"  // cancel maintenance state
	ActShutdownNode     = "shutdown-node"     // shutdown node
	ActDecommissionNode = "decommission-node" // start rebalance and, when done, remove node from Smap

	ActDecommissionCluster = "decommission" // decommission all nodes in the cluster (cleanup system data)

	// intra-cluster membership events
	ActAdminJoinTarget = "admin-join-target"
	ActSelfJoinTarget  = "self-join-target"
	ActAdminJoinProxy  = "admin-join-proxy"
	ActSelfJoinProxy   = "self-join-proxy"
	ActKeepaliveUpdate = "keepalive-update"

	// added in 5.2
	ActSetPlacementWeights = "set-placement-weights"

	ActSetSoftVersion = "set-soft-version"

	// IC (intra-cluster)
	ActListenToNotif     = "watch-xaction"
	ActMergeOwnershipTbl = "ic-merge-own-tbl"
	ActRegGlobalXaction  = "reg-global-xaction"

	// advanced usage
	ActCheckLock = "check-lock"

	// api/ml.go; x-moss
	ActGetBatch = "get-batch"

	// native bucket inventory
	ActCreateNBI  = "create-inventory"
	ActDestroyNBI = "destroy-inventory"
	ActShowNBI    = "show-inventory"
)

const (
	// public mountpath operations via /v1/reverse/daemon/mountpaths
	// path-item allowance: see revPubItem in ais/prxrev.go
	ActMountpathAttach  = "attach-mp"
	ActMountpathEnable  = "enable-mp"
	ActMountpathDetach  = "detach-mp"
	ActMountpathDisable = "disable-mp"

	ActMountpathRescan = "rescan-mp"
	ActMountpathFSHC   = "fshc-mp"

	// Actions on xactions
	ActXactStop  = Stop
	ActXactStart = Start
)

// intra-cluster actions (internal use)
// excluded from public /v1/reverse/daemon
const (
	ActAddRemoteBck = "add-remote-bck"         // add to BMD existing remote bucket, usually on the fly
	ActHeadBckWith  = "head-bck-with-bprops"   // HEAD(cloud bucket) with one-shot bprops (such as `extra.aws.profile` et al.)
	ActRmNodeUnsafe = "rm-unsafe"              // primary => the node to be removed
	ActStartGFN     = "start-gfn"              // get-from-neighbor
	ActStopGFN      = "stop-gfn"               // off
	ActSelfRemove   = "self-initiated-removal" // e.g., when losing last mountpath
	ActPrimaryForce = "primary-force"          // set primary with force (BEWARE! advanced usage only)
	ActBumpMetasync = "bump-metasync"          // when executing ActPrimaryForce - the final step
)

const (
	NodeMaintenance  = "maintenance"
	NodeDecommission = "decommission"
)

const (
	ActOpenEC    = "open-ec-streams"
	ActCloseEC   = "close-ec-streams"
	ActEcRecover = "recover" // check and recover missing or corrupted EC metadata and/or slices, if any
)

// ActMsg is a JSON-formatted control structures used in a majority of API calls
type (
	ActMsg struct {
		Value  any    `json:"value"`  // action-specific and optional
		Action string `json:"action"` // ActShutdown, ActRebalance, and many more (see apc/const.go)
		Name   string `json:"name"`   // action-specific info of any kind (not necessarily "name")
	}
	ActValRmNode struct {
		DaemonID          string   `json:"sid"`
		DaemonIDs         []string `json:"sids,omitempty"`
		SkipRebalance     bool     `json:"skip_rebalance"`
		RmUserData        bool     `json:"rm_user_data"`        // decommission-only
		KeepInitialConfig bool     `json:"keep_initial_config"` // ditto (to be able to restart a node from scratch)
		NoShutdown        bool     `json:"no_shutdown"`
	}
	// all target weights (v5.2)
	ActValPlacementWeights struct {
		Weights map[string]int64 `json:"weights"`
		UUID    string           `json:"uuid"`
		Version int64            `json:"version,string"`
	}
	// quoted map values (`json:",string"` does not apply to maps)
	placementWeightsWire struct {
		Weights map[string]string `json:"weights"`
		UUID    string            `json:"uuid"`
		Version int64             `json:"version,string"`
	}
)

func (v ActValPlacementWeights) MarshalJSON() ([]byte, error) {
	wire := placementWeightsWire{Weights: make(map[string]string, len(v.Weights)), UUID: v.UUID, Version: v.Version}
	for id, weight := range v.Weights {
		wire.Weights[id] = strconv.FormatInt(weight, 10)
	}
	return cos.JSON.Marshal(wire)
}

func (v *ActValPlacementWeights) UnmarshalJSON(b []byte) error {
	var wire placementWeightsWire
	if err := cos.JSON.Unmarshal(b, &wire); err != nil {
		return err
	}
	weights := make(map[string]int64, len(wire.Weights))
	for id, value := range wire.Weights {
		weight, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid placement weight %q for %s: %w", value, id, err)
		}
		weights[id] = weight
	}
	v.Weights, v.UUID, v.Version = weights, wire.UUID, wire.Version
	return nil
}

func (v *ActValRmNode) SetIDs(sids ...string) {
	debug.Assert(len(sids) > 0)
	v.DaemonID = ""
	v.DaemonIDs = sids
}

// validate and return
func (v *ActValRmNode) GetIDs() (sids []string, err error) {
	const tag = "invalid membership-change operation:"
	if v == nil {
		return nil, errors.New(tag + " empty action-value")
	}

	if v.DaemonID != "" && len(v.DaemonIDs) != 0 {
		return nil, fmt.Errorf("%s cannot specify both sid %q and sids %v", tag, v.DaemonID, v.DaemonIDs)
	}
	if len(v.DaemonIDs) > 0 {
		sids = v.DaemonIDs
	} else if v.DaemonID != "" {
		sids = []string{v.DaemonID}
	}
	if len(sids) == 0 {
		return nil, errors.New(tag + " missing node IDs")
	}
	for i, sid := range sids {
		if err := cos.ValidateDaemonID(sid); err != nil {
			return nil, err
		}
		for j := range i {
			if sids[j] == sid {
				return nil, fmt.Errorf("%s duplicated node ID %q in %v", tag, sid, sids)
			}
		}
	}
	return sids, nil
}

type (
	JoinNodeResult struct {
		DaemonID    string `json:"daemon_id"`
		RebalanceID string `json:"rebalance_id"`
	}
)

// MountpathList contains two lists:
//   - Available - list of local mountpaths available to the storage target
//   - WaitingDD - waiting for resilvering completion to be detached or disabled (moved to `Disabled`)
//   - Disabled  - list of disabled mountpaths, the mountpaths that generated
//     IO errors followed by (FSHC) health check, etc.
type (
	MountpathList struct {
		Available []string `json:"available"`
		WaitingDD []string `json:"waiting_dd"`
		Disabled  []string `json:"disabled"`
	}
)

// sysinfo
type (
	CapacityInfo struct {
		Used    uint64  `json:"fs_used,string"`
		Total   uint64  `json:"fs_capacity,string"`
		PctUsed float64 `json:"pct_fs_used"`
	}
	TSysInfo struct {
		MemCPUInfo
		CapacityInfo
	}

	// node software versions: primary's observations until published, then the Smap (see ais/soft_ver)
	SoftVersions struct {
		Nodes cos.StrKVs `json:"nodes"`           // node name => software version (empty if unknown)
		Level string     `json:"level,omitempty"` // published cluster software level (empty if not yet published)
	}

	ClusterSysInfo struct {
		Proxy  map[string]*MemCPUInfo `json:"proxy"`
		Target map[string]*TSysInfo   `json:"target"`
	}

	ClusterSysInfoRaw struct {
		Proxy  cos.JSONRawMsgs `json:"proxy"`
		Target cos.JSONRawMsgs `json:"target"`
	}
)

////////////
// ActMsg //
////////////

func (msg *ActMsg) String() string   { return msg._string(false) }
func (msg *ActMsg) StringEx() string { return msg._string(true) }

func (msg *ActMsg) _string(wval bool) string {
	s := "actm[" + msg.Action
	if msg.Name != "" {
		s += ", name=" + msg.Name
	}
	if !wval || msg.Value == nil {
		return s + "]"
	}
	vs, err := jsoniter.Marshal(msg.Value)
	if err != nil {
		s += "-<json err: " + err.Error() + ">"
		return s + "]"
	}
	s += ", val=" + strings.ReplaceAll(string(vs), ",", ", ") + "]"
	return s
}
