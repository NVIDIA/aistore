// Package cmn provides common constants, types, and utilities for AIS clients
// and AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/hk"

	jsoniter "github.com/json-iterator/go"
)

const (
	confDisabled = "Disabled" // common conf.String()
)

type (
	validator interface {
		// validate _and_ mutate live section -
		// populate zero (nil) fields with their system defaults
		// NOTE: implementation must be idempotent
		Validate() error
	}
	contextValidator interface {
		Validate(*Config) error
	}
	propsValidator interface {
		ValidateAsProps(arg ...any) error
	}
)

// Config is a single control structure (persistent and versioned)
// that contains both cluster (global) and node (local) configuration
// Naming convention for setting/getting values: (parent section json tag . child json tag)
// See also: `IterFields`, `IterFieldNameSepa`
type (
	Config struct {
		role          string `list:"omit"` // apc.Proxy | apc.Target
		LocalConfig   `json:",inline"`
		ClusterConfig `json:",inline"` // see IterFields `tagInline`
	}
)

// local config
type (
	LocalConfig struct {
		FSP       FSPConf             `json:"fspaths"`
		ConfigDir string              `json:"confdir"`
		LogDir    string              `json:"log_dir"`
		TestFSP   TestFSPConf         `json:"test_fspaths"`
		HostNet   LocalNetConfig      `json:"host_net"`
		Placement *LocalPlacementConf `json:"placement,omitempty"`
	}

	// target's preferred admission weight; the primary's existing Smap assignment takes precedence
	LocalPlacementConf struct {
		Weight int64 `json:"weight,string,omitempty"`
	}

	// ais node: (local) network config
	LocalNetConfig struct {
		Hostname             string `json:"hostname"`
		HostnameIntraControl string `json:"hostname_intra_control"`
		HostnameIntraData    string `json:"hostname_intra_data"`
		Port                 int    `json:"port,string"`               // listening port
		PortIntraControl     int    `json:"port_intra_control,string"` // --/-- for intra-cluster control
		PortIntraData        int    `json:"port_intra_data,string"`    // --/-- for intra-cluster data
		// omit
		UseIntraControl bool `json:"-"` // always true starting 5.0
		UseIntraData    bool `json:"-"`
	}

	// ais node: fspaths (a.k.a. mountpaths) and their respective (optional) labels
	FSPConf struct {
		Paths cos.StrKVs `json:"paths,omitempty" list:"readonly"`
	}

	TestFSPConf struct {
		Root     string `json:"root"`
		Count    int    `json:"count"`
		Instance int    `json:"instance"`
	}
)

// Global (cluster) configuration (the three groups).
// Updating any of the below on a per-node basis:
// - fails for (cluster-scoped) sections tagged `allow:"cluster"`
// - is at your own risk otherwise - may cause inconsistent behavior across the cluster
// See also: docs/configuration.md: "Scope, transient updates, and cross-section checks"
type (
	ClusterConfig struct {
		// optional sections: absent via ordinary serialization
		Ext     any          `json:"ext,omitempty"`              // reserved
		Tracing *TracingConf `json:"tracing,omitempty"`          // see cmn/gco fixup; build tag
		Dsort   *DsortConf   `json:"distributed_sort,omitempty"` // Deprecated: dsort is removed; accepted and dropped

		// default-omittable sections: pruned at encode time when wholly default
		WritePolicy *WritePolicyConf `json:"write_policy,omitempty"` // object metadata: (immediate | delayed | never)
		Cksum       *CksumConf       `json:"checksum,omitempty" allow:"cluster"`
		TCB         *TCBConf         `json:"tcb,omitempty" allow:"cluster"`
		TCO         *TCOConf         `json:"tco,omitempty" allow:"cluster"`
		Arch        *ArchConf        `json:"arch,omitempty" allow:"cluster"`
		Lso         *LsoConf         `json:"lso,omitempty" allow:"cluster"`
		RateLimit   *RateLimitConf   `json:"rate_limit,omitempty"`
		Keepalive   *KeepaliveConf   `json:"keepalivetracker,omitempty"` // interval vs timeout.max_keepalive: see prxclu _checkKalive
		Rebalance   *RebalanceConf   `json:"rebalance,omitempty" allow:"cluster"`
		Log         *LogConf         `json:"log,omitempty"`
		EC          *ECConf          `json:"ec,omitempty" allow:"cluster"`
		GetBatch    *GetBatchConf    `json:"get_batch,omitempty" allow:"cluster"`
		Space       *SpaceConf       `json:"space,omitempty"`
		Transport   *TransportConf   `json:"transport,omitempty" allow:"cluster"`
		Disk        *DiskConf        `json:"disk,omitempty"`
		FSHC        *FSHCConf        `json:"fshc,omitempty"`
		Chunks      *ChunksConf      `json:"chunks,omitempty" allow:"cluster"`
		LRU         *LRUConf         `json:"lru,omitempty"`
		Mirror      *MirrorConf      `json:"mirror,omitempty" allow:"cluster"`
		Periodic    *PeriodConf      `json:"periodic,omitempty" allow:"cluster"`
		Client      *ClientConf      `json:"client,omitempty"`
		Downloader  *DownloaderConf  `json:"downloader,omitempty"`

		// non-omittable value sections and metadata
		Auth        AuthConf     `json:"auth" allow:"cluster"` // see cmn/gco fixup
		Backend     BackendConf  `json:"backend" allow:"cluster"`
		UUID        string       `json:"uuid"`
		LastUpdated string       `json:"lastupdate_time"`
		Proxy       ProxyConf    `json:"proxy" allow:"cluster"`
		Net         NetConf      `json:"net" allow:"cluster"`
		Timeout     TimeoutConf  `json:"timeout"`
		Memsys      MemsysConf   `json:"memsys"`
		Features    feat.Flags   `json:"features,string" allow:"cluster"` // to flip assorted global defaults (see cmn/feat/feat and docs/feat*)
		Version     int64        `json:"config_version,string"`
		Versioning  VersionConf  `json:"versioning" allow:"cluster"`
		Resilver    ResilverConf `json:"resilver"`
	}

	// contains ClusterConfig and LocalConfig
	ConfigToSet struct {
		// ClusterConfig
		Backend     *BackendConf          `json:"backend,omitempty"`
		Mirror      *MirrorConfToSet      `json:"mirror,omitempty"`
		EC          *ECConfToSet          `json:"ec,omitempty"`
		Chunks      *ChunksConfToSet      `json:"chunks,omitempty"`
		Log         *LogConfToSet         `json:"log,omitempty"`
		Periodic    *PeriodConfToSet      `json:"periodic,omitempty"`
		Tracing     *TracingConfToSet     `json:"tracing,omitempty"`
		Timeout     *TimeoutConfToSet     `json:"timeout,omitempty"`
		Client      *ClientConfToSet      `json:"client,omitempty"`
		Space       *SpaceConfToSet       `json:"space,omitempty"`
		LRU         *LRUConfToSet         `json:"lru,omitempty"`
		Disk        *DiskConfToSet        `json:"disk,omitempty"`
		Rebalance   *RebalanceConfToSet   `json:"rebalance,omitempty"`
		Resilver    *ResilverConfToSet    `json:"resilver,omitempty"`
		Cksum       *CksumConfToSet       `json:"checksum,omitempty"`
		Versioning  *VersionConfToSet     `json:"versioning,omitempty"`
		Net         *NetConfToSet         `json:"net,omitempty"`
		FSHC        *FSHCConfToSet        `json:"fshc,omitempty"`
		Auth        *AuthConfToSet        `json:"auth,omitempty"`
		Keepalive   *KeepaliveConfToSet   `json:"keepalivetracker,omitempty"`
		Downloader  *DownloaderConfToSet  `json:"downloader,omitempty"`
		Dsort       *DsortConfToSet       `json:"distributed_sort,omitempty"`
		Transport   *TransportConfToSet   `json:"transport,omitempty"`
		Memsys      *MemsysConfToSet      `json:"memsys,omitempty"`
		TCB         *TCBConfToSet         `json:"tcb,omitempty"`
		TCO         *TCOConfToSet         `json:"tco,omitempty"`
		Arch        *ArchConfToSet        `json:"arch,omitempty"`
		Lso         *LsoConfToSet         `json:"lso,omitempty"`
		WritePolicy *WritePolicyConfToSet `json:"write_policy,omitempty"`
		Proxy       *ProxyConfToSet       `json:"proxy,omitempty"`
		RateLimit   *RateLimitConfToSet   `json:"rate_limit,omitempty"`
		Features    *feat.Flags           `json:"features,string,omitempty"`
		GetBatch    *GetBatchConfToSet    `json:"get_batch,omitempty"`

		// LocalConfig
		FSP *FSPConf `json:"fspaths,omitempty"`
	}

	BackendConf struct {
		Conf      map[string]any `json:"-"` // backend implementation-dependent (custom marshaling to populate this field)
		Providers map[string]Ns  `json:"-"` // conditional (build tag) providers set during validation (BackendConf.Validate)
	}
	BackendConfAIS map[string][]string // cluster alias -> [urls...]

	MirrorConf struct {
		Copies  int64 `json:"copies"`       // num copies
		Burst   int   `json:"burst_buffer"` // xaction channel (buffer) size
		Enabled bool  `json:"enabled"`      // enabled (to generate copies)
	}
	// MirrorConfToSet is the partial-update counterpart of MirrorConf.
	MirrorConfToSet struct {
		// Number of copies (replicas) to maintain per object.
		Copies *int64 `json:"copies,omitempty"` // +gen:optional
		// Size of the mirror xaction's input channel (buffer). Larger
		// values absorb bursty producers at the cost of memory.
		Burst *int `json:"burst_buffer,omitempty"` // +gen:optional
		// Toggles intra-cluster mirroring for the bucket.
		Enabled *bool `json:"enabled,omitempty"` // +gen:optional
	}

	ECConf struct {
		XactConf

		// ObjSizeLimit is object size threshold _separating_ intra-cluster mirroring from
		// erasure coding.
		//
		// The value 0 (zero) indicates that objects of any size
		// are to be sliced, to produce (D) data slices and (P) erasure coded parity slices.
		// On the other hand, the value -1 specifies that absolutely all objects of any size
		// must be replicated as is. In effect, the (-1) option provides data protection via
		// intra-cluster (P+1)-way replication (a.k.a. mirroring).
		//
		// In all cases, a given (D, P) configuration provides node-level redundancy,
		// whereby P nodes can be lost without incurring loss of data.
		ObjSizeLimit int64 `json:"objsize_limit"`

		// Number of data (D) slices; the value 1 will have an effect of producing
		// (P) additional full-size replicas.
		DataSlices int `json:"data_slices"`

		// Depending on the object size and `ObjSizeLimit`, the value of `ParitySlices` (or P) indicates:
		// - a number of additional parity slices (generated or _computed_ from the (D) data slices),
		// or:
		// - a number of full object replicas (copies).
		// In all cases, the same rule applies: all slices and/or all full copies are stored on different
		// storage nodes (a.k.a. targets).
		ParitySlices int `json:"parity_slices"`

		Enabled  bool `json:"enabled"`   // EC is enabled
		DiskOnly bool `json:"disk_only"` // if true, EC does not use SGL - data goes directly to drives
	}
	// ECConfToSet is the partial-update counterpart of ECConf and the
	// request body for `ec-encode`. DataSlices and ParitySlices are
	// the required inputs.
	ECConfToSet struct {
		XactConfToSet
		// Object-size threshold that separates intra-cluster mirroring
		// from erasure coding:
		//   - `0`: Slice every object into (D) data slices and
		//     (P) parity slices, regardless of size.
		//   - `-1`: Replicate all objects as-is, providing (P+1)-way
		//     mirroring instead of coding.
		//   - `>0`: Mirror objects smaller than this threshold; code
		//     objects at or above it.
		ObjSizeLimit *int64 `json:"objsize_limit,omitempty"` // +gen:optional
		// Number of data slices (D) per object. A value of 1 produces
		// (P) additional full-size replicas instead of coded slices.
		DataSlices *int `json:"data_slices,omitempty"` // +gen:optional
		// Number of parity slices (P) - or full replicas - generated per
		// object, depending on object size and ObjSizeLimit. Slices and
		// copies always land on different storage nodes.
		ParitySlices *int `json:"parity_slices,omitempty"` // +gen:optional
		// Toggles erasure coding for the bucket.
		Enabled *bool `json:"enabled,omitempty"` // +gen:optional
		// When true, bypasses the in-memory SGL and writes data directly
		// to drives.
		DiskOnly *bool `json:"disk_only,omitempty"` // +gen:optional
	}

	ChunksConf struct {
		// ObjSizeLimit is the object size threshold that triggers auto-chunking.
		//  0   : never auto-chunk;
		//  > 0 : auto-chunk using the configured ChunkSize if object size >= limit.
		//
		// ObjSizeLimit is a **soft limit** (user preference).
		//
		// Multipart uploads (MPU) always result in chunked storage using
		// the client-specified part sizes, regardless of the ObjSizeLimit and/or ChunkSize.
		ObjSizeLimit cos.SizeIEC `json:"objsize_limit"`

		// The maximum size for storing objects as single contiguous files.
		//
		// This is a **hard limit** that cannot be disabled and protects the
		// cluster from issues with extremely large monolithic objects.
		//
		// Validation:
		// - objsize_limit <= max_monolithic_size (when objsize_limit enabled)
		// - when specified (ie., non-zero) allowed range is [1GiB, 1TiB]
		//
		// See also:
		// - constants minMaxMonolithicSize and MaxMonolithicSize below.
		MaxMonolithicSize cos.SizeIEC `json:"max_monolithic_size,omitempty"`

		// Default chunk size (aka "part size") used for auto-chunking (see above);
		// 0 (zero) means default; Validate() sets it to ChunkSizeDflt (1GiB).
		ChunkSize cos.SizeIEC `json:"chunk_size,omitempty"`

		// Persist the partial manifest after every N received chunks.
		// 0 (zero) means keeping partial manifest strictly in memory for the entire
		// duration of the upload.
		CheckpointEvery int `json:"checkpoint_every,omitempty"`

		// Maximum number of concurrent range readers per cold GET, including the one
		// reading the first chunk (parallel cold GET).
		// 0 (zero) means default (ColdReadersDflt); 1 disables parallel range reads;
		// in all cases, bounded by the target-wide range-reader budget.
		ColdReaders int `json:"cold_readers,omitempty"`

		// Reserved bitwise field for future advanced behaviors (compression, GC, placement, etc.)
		Flags uint64 `json:"flags,omitempty"`
	}

	// ChunksConfToSet is the partial-update counterpart of ChunksConf.
	ChunksConfToSet struct {
		// Object-size threshold (bytes) that triggers auto-chunking:
		//   - `0`: Never auto-chunk.
		//   - `>0`: Auto-chunk using `chunk_size` when object size is
		//     at or above this threshold.
		//
		// Soft limit (user preference). Multipart uploads are always
		// stored chunked regardless of this value.
		ObjSizeLimit *cos.SizeIEC `json:"objsize_limit,omitempty"` // +gen:optional
		// Maximum size for storing objects as single contiguous files.
		// Hard limit; when set, must be at or above ObjSizeLimit and
		// within the `[1 GiB, 1 TiB]` range.
		MaxMonolithicSize *cos.SizeIEC `json:"max_monolithic_size,omitempty"` // +gen:optional
		// Default chunk size (a.k.a. "part size") used for auto-chunking.
		// `0` selects the system default (1 GiB).
		ChunkSize *cos.SizeIEC `json:"chunk_size,omitempty"` // +gen:optional
		// Persist the partial upload manifest after every N received
		// chunks. `0` keeps the partial manifest strictly in memory
		// for the duration of the upload.
		CheckpointEvery *int `json:"checkpoint_every,omitempty"` // +gen:optional
		// Maximum number of concurrent range readers per cold GET,
		// including the one reading the first chunk. `0` selects the
		// system default (4); `1` disables parallel range reads.
		// Bounded by the target-wide range-reader budget.
		ColdReaders *int `json:"cold_readers,omitempty"` // +gen:optional
		// Reserved bitwise field for future advanced behaviors
		// (compression, GC, placement, etc.).
		Flags *uint64 `json:"flags,omitempty"` // +gen:optional
	}

	LogConf struct {
		Level     cos.LogLevel `json:"level"`      // log level (aka verbosity)
		MaxSize   cos.SizeIEC  `json:"max_size"`   // exceeding this size triggers log rotation
		MaxTotal  cos.SizeIEC  `json:"max_total"`  // (sum individual log sizes); exceeding this number triggers cleanup
		FlushTime cos.Duration `json:"flush_time"` // log flush interval
		StatsTime cos.Duration `json:"stats_time"` // periodic stats logging interval; see stats package for: runner._next
		ToStderr  bool         `json:"to_stderr"`  // Log only to stderr instead of files.
	}
	LogConfToSet struct {
		Level     *cos.LogLevel `json:"level,omitempty"`
		ToStderr  *bool         `json:"to_stderr,omitempty"`
		MaxSize   *cos.SizeIEC  `json:"max_size,omitempty"`
		MaxTotal  *cos.SizeIEC  `json:"max_total,omitempty"`
		FlushTime *cos.Duration `json:"flush_time,omitempty"`
		StatsTime *cos.Duration `json:"stats_time,omitempty"`
	}

	// TracingConf defines the configuration used for the OpenTelemetry (OTEL) trace exporter.
	// It includes settings for enabling tracing, sampling ratio, exporter endpoint, and other
	// parameters necessary for distributed tracing in AIStore.
	TracingConf struct {
		ExporterEndpoint  string                `json:"exporter_endpoint"`       // gRPC exporter endpoint
		ExporterAuth      TraceExporterAuthConf `json:"exporter_auth,omitempty"` // exporter auth config
		ServiceNamePrefix string                `json:"service_name_prefix"`     // service name prefix used by trace exporter
		ExtraAttributes   map[string]string     `json:"attributes,omitempty"`    // any extra-attributes to be added to traces

		// SamplerProbabilityStr is the percentage of traces to be sampled, expressed as a float64.
		// It's stored as a string to avoid potential floating-point precision issues during json unmarshal.
		// Valid values range from 0.0 to 1.0, where 1.0 means 100% sampling.
		SamplerProbabilityStr string `json:"sampler_probability,omitempty"`
		Enabled               bool   `json:"enabled"`
		SkipVerify            bool   `json:"skip_verify"` // allow insecure exporter gRPC connection

		SamplerProbability float64 `json:"-"`
	}

	// NOTE: Updating TracingConfig requires restart.
	TracingConfToSet struct {
		ExporterEndpoint      *string                     `json:"exporter_endpoint,omitempty"`   // gRPC exporter endpoint
		ExporterAuth          *TraceExporterAuthConfToSet `json:"exporter_auth,omitempty"`       // exporter auth config
		ServiceNamePrefix     *string                     `json:"service_name_prefix,omitempty"` // service name used by trace exporter
		ExtraAttributes       map[string]string           `json:"attributes,omitempty"`          // any extra-attributes to be added to traces
		SamplerProbabilityStr *string                     `json:"sampler_probability,omitempty"` // percentage of traces to be sampled
		Enabled               *bool                       `json:"enabled,omitempty"`
		SkipVerify            *bool                       `json:"skip_verify,omitempty"` // allow insecure exporter gRPC connection
	}

	TraceExporterAuthConf struct {
		TokenHeader string `json:"token_header"` // header used to pass exporter auth token
		TokenFile   string `json:"token_file"`   // filepath from where auth token can be obtained
	}

	TraceExporterAuthConfToSet struct {
		TokenHeader *string `json:"token_header,omitempty"` // header used to pass exporter auth token
		TokenFile   *string `json:"token_file,omitempty"`   // filepath from where auth token can be obtained
	}

	// NOTE: StatsTime is one important timer - a pulse
	PeriodConf struct {
		StatsTime     cos.Duration `json:"stats_time"`      // collect and publish stats; other house-keeping
		RetrySyncTime cos.Duration `json:"retry_sync_time"` // metasync retry
		NotifTime     cos.Duration `json:"notif_time"`      // (IC notifications)
	}
	PeriodConfToSet struct {
		StatsTime     *cos.Duration `json:"stats_time,omitempty"`
		RetrySyncTime *cos.Duration `json:"retry_sync_time,omitempty"`
		NotifTime     *cos.Duration `json:"notif_time,omitempty"`
	}

	// maximum intra-cluster latencies (in the increasing order)
	TimeoutConf struct {
		// NOTE v4.6: update takes effect upon restart
		CplaneOperation cos.Duration `json:"cplane_operation"` // see also: g.client.cplane; cmn.Rom.CplaneOperation
		MaxKeepalive    cos.Duration `json:"max_keepalive"`    // see also: g.client.maxkalive, cmn.Rom.MaxKeepalive
		//
		// can be updated at runtime
		//
		MaxHostBusy   cos.Duration `json:"max_host_busy"`     // 2-phase transactions and more
		Startup       cos.Duration `json:"startup_time"`      // primary wait for joins at (primary's) startup; indirectly, cluster startup
		JoinAtStartup cos.Duration `json:"join_startup_time"` // (join cluster at startup) timeout; (2 * Startup) when zero
		SendFile      cos.Duration `json:"send_file_time"`    // global maximum for large-size data flows, including blob chunk reads
		// intra-cluster EC streams; default SharedStreamsDflt; never timeout when negative
		EcStreams cos.Duration `json:"ec_streams_time,omitempty"`
		// object metadata timeout; for training apps an approx. duration of 2 (two) epochs
		ObjectMD cos.Duration `json:"object_md,omitempty"`
		// prior to returning 409 conflict (ie., cmn.ErrBusy)
		ColdGetConflict cos.Duration `json:"cold_get_conflict,omitempty"`
	}
	TimeoutConfToSet struct {
		CplaneOperation *cos.Duration `json:"cplane_operation,omitempty"`
		MaxKeepalive    *cos.Duration `json:"max_keepalive,omitempty"`
		MaxHostBusy     *cos.Duration `json:"max_host_busy,omitempty"`
		Startup         *cos.Duration `json:"startup_time,omitempty"`
		JoinAtStartup   *cos.Duration `json:"join_startup_time,omitempty"`
		SendFile        *cos.Duration `json:"send_file_time,omitempty"`
		EcStreams       *cos.Duration `json:"ec_streams_time,omitempty"`
		ObjectMD        *cos.Duration `json:"object_md,omitempty"`
		ColdGetConflict *cos.Duration `json:"cold_get_conflict,omitempty"`
	}

	ClientConf struct {
		Timeout        cos.Duration `json:"client_timeout"`
		TimeoutLong    cos.Duration `json:"client_long_timeout"`
		ListObjTimeout cos.Duration `json:"list_timeout"`
	}
	ClientConfToSet struct {
		Timeout        *cos.Duration `json:"client_timeout,omitempty"` // readonly as far as intra-cluster
		TimeoutLong    *cos.Duration `json:"client_long_timeout,omitempty"`
		ListObjTimeout *cos.Duration `json:"list_timeout,omitempty"`
	}

	ProxyConf struct {
		PrimaryURL   string `json:"primary_url"`
		OriginalURL  string `json:"original_url"`
		DiscoveryURL string `json:"discovery_url"`
		NonElectable bool   `json:"non_electable"` // NOTE: deprecated, not used
	}
	ProxyConfToSet struct {
		PrimaryURL   *string `json:"primary_url,omitempty"`
		OriginalURL  *string `json:"original_url,omitempty"`
		DiscoveryURL *string `json:"discovery_url,omitempty"`
	}

	SpaceConf struct {
		// Storage Cleanup watermark: used capacity (%) that triggers cleanup
		// (deleted objects and buckets, extra copies, etc.)
		CleanupWM int64 `json:"cleanupwm"`

		// LowWM: used capacity low-watermark (% of total local storage capacity)
		LowWM int64 `json:"lowwm"`

		// HighWM: used capacity high-watermark (% of total local storage capacity)
		// - LRU starts evicting objects when the currently used capacity (used-cap) gets above HighWM
		// - and keeps evicting objects until the used-cap gets below LowWM
		// - while self-throttling itself in accordance with target utilization
		HighWM int64 `json:"highwm"`

		// Out-of-Space: if exceeded, the target starts failing new PUTs and keeps
		// failing them until its local used-cap gets back below HighWM (see above)
		OOS int64 `json:"out_of_space"`

		// Specifies a unit of space-cleanup processing;
		// Zero value _translates_ as a system default 32*1024 items
		BatchSize int64 `json:"batch_size,omitempty"`

		// Sets the interval of time for cleanup and GC operations to skip (or ignore)
		// any stored content with mtime or atime that fall within the interval;
		// zero value translates to the system default (dontCleanupTimeDflt).
		// See also:
		// - lru.dont_evict_time
		DontCleanupTime cos.Duration `json:"dont_cleanup_time,omitempty"`
	}
	SpaceConfToSet struct {
		CleanupWM       *int64        `json:"cleanupwm,omitempty"`
		LowWM           *int64        `json:"lowwm,omitempty"`
		HighWM          *int64        `json:"highwm,omitempty"`
		OOS             *int64        `json:"out_of_space,omitempty"`
		BatchSize       *int64        `json:"batch_size,omitempty"`
		DontCleanupTime *cos.Duration `json:"dont_cleanup_time,omitempty"`
	}

	LRUConf struct {
		// DontEvictTime denotes the period of time during which eviction of an object
		// is forbidden [atime, atime + DontEvictTime]
		DontEvictTime cos.Duration `json:"dont_evict_time"`

		// CapacityUpdTime denotes the frequency at which AIS targets update capacity (free/avail) utilization
		CapacityUpdTime cos.Duration `json:"capacity_upd_time"`

		// Specifies a unit of LRU eviction processing;
		// Zero value _translates_ as a system default 32*1024 (objects to be evicted)
		// See also:
		// - LRUConf.Validate()
		BatchSize int64 `json:"batch_size,omitempty"`

		// Enabled: LRU will only run when set to true
		Enabled bool `json:"enabled"`
	}
	// LRUConfToSet is the partial-update counterpart of LRUConf.
	LRUConfToSet struct {
		// Period after an object's access time during which eviction
		// is forbidden: `[atime, atime + dont_evict_time]`.
		DontEvictTime *cos.Duration `json:"dont_evict_time,omitempty"` // +gen:optional
		// Frequency at which targets update their free/available
		// capacity utilization numbers.
		CapacityUpdTime *cos.Duration `json:"capacity_upd_time,omitempty"` // +gen:optional
		// Unit of LRU eviction processing (objects per batch). `0`
		// selects the system default.
		BatchSize *int64 `json:"batch_size,omitempty"` // +gen:optional
		// Toggles LRU-based space reclamation for the bucket.
		Enabled *bool `json:"enabled,omitempty"` // +gen:optional
	}

	DiskConf struct {
		DiskUtilLowWM   int64        `json:"disk_util_low_wm"`  // no throttling below
		DiskUtilHighWM  int64        `json:"disk_util_high_wm"` // throttle longer when above
		DiskUtilMaxWM   int64        `json:"disk_util_max_wm"`
		IostatTimeLong  cos.Duration `json:"iostat_time_long"`
		IostatTimeShort cos.Duration `json:"iostat_time_short"`

		// Linear history window for disk utilization smoothing
		// (not to confuse with storage capacity (aka, space) utilization).
		// How it works:
		// - previously sampled disk utilizations that fall into this window
		// get then factored-in to compute the resulting "smoothed" numbers;
		// - the idea is to eliminate instantaneous short-term spikes and further use
		// the utilization stats in throttling and least-used decisions;
		// - zero value _maps_ to a system default (see below)
		// - any positive value smaller than `IostatTimeLong` disables smoothing
		// (in other words, causes to report "raw" IO utilizations)
		IostatTimeSmooth cos.Duration `json:"iostat_time_smooth,omitempty"`
	}
	DiskConfToSet struct {
		DiskUtilLowWM   *int64        `json:"disk_util_low_wm,omitempty"`
		DiskUtilHighWM  *int64        `json:"disk_util_high_wm,omitempty"`
		DiskUtilMaxWM   *int64        `json:"disk_util_max_wm,omitempty"`
		IostatTimeLong  *cos.Duration `json:"iostat_time_long,omitempty"`
		IostatTimeShort *cos.Duration `json:"iostat_time_short,omitempty"`

		// see above
		IostatTimeSmooth *cos.Duration `json:"iostat_time_smooth,omitempty"`
	}

	// NOTE:
	// In plain-text initial config, a partially specified section must
	// explicitly include `enabled`. Otherwise the omitted bool decodes as false,
	// silently disabling rebalance, which is enabled by default.
	RebalanceConf struct {
		XactConf
		DestRetryTime cos.Duration `json:"dest_retry_time"` // max wait for ACKs & neighbors to complete
		Enabled       bool         `json:"enabled"`         // true=auto-rebalance | manual rebalancing
	}
	RebalanceConfToSet struct {
		XactConfToSet
		DestRetryTime *cos.Duration `json:"dest_retry_time,omitempty"`
		Enabled       *bool         `json:"enabled,omitempty"`
	}

	ResilverConf struct {
		Enabled bool `json:"enabled"` // true=auto-resilver | manual resilvering
	}
	ResilverConfToSet struct {
		Enabled *bool `json:"enabled,omitempty"`
	}

	CksumConf struct {
		// (note that `ChecksumNone` ("none") disables checksumming)
		Type string `json:"type"`

		// validate the checksum of the object that we cold-GET
		// or download from remote location (e.g., cloud bucket)
		ValidateColdGet bool `json:"validate_cold_get"`

		// - validate in-cluster object's checksum(s);
		// - upon any of the `cos.ErrBadCksum` errors try to recover from
		//   local redundant copies, and/or EC slices, and/or remote backend if exists;
		// - if all fails, remove the object and fail the GET.
		ValidateWarmGet bool `json:"validate_warm_get"`

		// validate checksums of objects migrated or replicated within the cluster
		ValidateObjMove bool `json:"validate_obj_move"`

		// EnableReadRange: Return read range checksum otherwise return entire object checksum.
		EnableReadRange bool `json:"enable_read_range"`
	}
	// CksumConfToSet is the partial-update counterpart of CksumConf.
	CksumConfToSet struct {
		// Checksum algorithm: `"xxhash"`, `"md5"`, `"sha256"`, etc.
		// Use `"none"` to disable checksumming.
		Type *string `json:"type,omitempty"` // +gen:optional
		// Validate checksum on cold GET (the first download from the
		// remote backend).
		ValidateColdGet *bool `json:"validate_cold_get,omitempty"` // +gen:optional
		// Validate checksum on warm GET. On mismatch, recover from
		// redundant copies, EC slices, or the remote backend; fail
		// the GET if recovery is not possible.
		ValidateWarmGet *bool `json:"validate_warm_get,omitempty"` // +gen:optional
		// Validate checksums of objects migrated or replicated within
		// the cluster.
		ValidateObjMove *bool `json:"validate_obj_move,omitempty"` // +gen:optional
		// Return the range checksum for range reads. When `false`,
		// returns the whole-object checksum instead.
		EnableReadRange *bool `json:"enable_read_range,omitempty"` // +gen:optional
	}

	VersionConf struct {
		// Determines if versioning is enabled
		Enabled bool `json:"enabled"`

		// Validate remote version and, possibly, update in-cluster ("cached") copy.
		// Scenarios include (but are not limited to):
		// - warm GET
		// - prefetch bucket (*)
		// - prefetch multiple objects (see api/multiobj.go)
		// - copy bucket
		// - rebalance (object migration)
		//
		// Applies to Cloud and remote AIS buckets - generally, buckets that have remote backends
		// that in turn provide some form of object versioning.
		// (*) Xactions (ie., jobs) that read-access multiple objects (e.g., prefetch, copy-bucket)
		// may support operation-scope option to synchronize remote content (to aistore) - the option
		// not requiring changing bucket configuration.
		// See also:
		// - apc.QparamLatestVer, apc.PrefetchMsg, apc.CopyBckMsg
		ValidateWarmGet bool `json:"validate_warm_get"`

		// A stronger variant of the above that in addition entails:
		// - deleting in-cluster object if its remote ("cached") counterpart does not exist
		// See also: apc.QparamSync, apc.CopyBckMsg
		Sync bool `json:"synchronize"`
	}
	// VersionConfToSet is the partial-update counterpart of VersionConf.
	VersionConfToSet struct {
		// Toggles object versioning for the bucket.
		Enabled *bool `json:"enabled,omitempty"` // +gen:optional
		// On reads that touch remote objects (warm GET, prefetch,
		// copy-bucket, rebalance, etc.), revalidate the remote version
		// and refresh the in-cluster copy when stale.
		ValidateWarmGet *bool `json:"validate_warm_get,omitempty"` // +gen:optional
		// Stronger form of `validate_warm_get`: additionally, delete
		// in-cluster objects whose remote counterpart no longer exists.
		Sync *bool `json:"synchronize,omitempty"` // +gen:optional
	}

	// NetConf: network configuration
	// Note: restart required for changes (see ConfigRestartRequired)
	// ref: docs/networking.md
	NetConf struct {
		// layer 4
		L4 L4Conf `json:"l4"`

		HTTP HTTPConf `json:"http"`

		// cluster-wide user preference
		// when true: prefer IPv6, fall back to IPv4 if no usable v6 addresses
		// when false: use IPv4 (default)
		//
		// NOTE:
		// in the future:
		// - use LocalNetConfig to override (e.g., pub: IPv6, intra: IPv4)
		// - add a feature flag to enforce IPv6-only (and disallow IPv4 fallback)
		UseIPv6 bool `json:"use_ipv6"`
	}
	NetConfToSet struct {
		L4      *L4ConfToSet   `json:"l4,omitempty"`
		HTTP    *HTTPConfToSet `json:"http,omitempty"`
		UseIPv6 *bool          `json:"use_ipv6,omitempty"`
	}

	// L4Conf: transport layer (level 4 in ISO/OSI) configuration.
	// Applies to both IPv4 and IPv6.
	L4Conf struct {
		Proto         string `json:"proto"`           // read-only (tcp)
		SndRcvBufSize int    `json:"sndrcv_buf_size"` // SO_RCVBUF and SO_SNDBUF; see L4Conf.BufSize()
	}
	L4ConfToSet struct {
		SndRcvBufSize *int `json:"sndrcv_buf_size,omitempty"`
	}

	// TLSConf contains TLS-specific config options.
	TLSConf struct {
		Certificate   string `json:"server_crt"`      // HTTPS: X.509 certificate
		CertKey       string `json:"server_key"`      // HTTPS: X.509 key
		ClientCA      string `json:"client_ca_tls"`   // required when client_auth_tls >= VerifyClientCertIfGiven
		ClientAuthTLS int    `json:"client_auth_tls"` // tls.ClientAuthType enum
	}

	TLSConfToSet struct {
		Certificate   *string `json:"server_crt,omitempty"`
		CertKey       *string `json:"server_key,omitempty"`
		ClientCA      *string `json:"client_ca_tls,omitempty"`
		ClientAuthTLS *int    `json:"client_auth_tls,omitempty"`
	}

	HTTPConf struct {
		Proto string `json:"-"` // http or https (set depending on `UseHTTPS`)

		TLSConf       `json:",inline"` // see IterFields `tagInline`
		ServerNameTLS string           `json:"domain_tls"` // #6410

		// client-side idle connection timeouts: intra-cluster and backend/cloud
		IdleConnTimeout        cos.Duration `json:"idle_conn_time"`
		BackendIdleConnTimeout cos.Duration `json:"backend_idle_conn_time"` // added in v5.0; cloud backends (0 defaults to cmn.DefaultIdleConnTimeout)
		MaxIdleConnsPerHost    int          `json:"idle_conns_per_host"`
		MaxIdleConns           int          `json:"idle_conns"`

		// cont-d
		WriteBufferSize int  `json:"write_buffer_size"` // http.Transport.WriteBufferSize; zero defaults to 64KB (`DefaultWriteBufferSize`)
		ReadBufferSize  int  `json:"read_buffer_size"`  // http.Transport.ReadBufferSize; ditto (`DefaultReadBufferSize`)
		UseHTTPS        bool `json:"use_https"`         // use HTTPS
		SkipVerifyCrt   bool `json:"skip_verify"`       // skip X.509 cert verification (used with self-signed certs)
		Chunked         bool `json:"chunked_transfer"`  // (https://tools.ietf.org/html/rfc7230#page-36; not used since 02/23)

		// node-to-node TLS: also accept peer certificates valid for this DNS name
		// (control plane and intra-cluster relays only; see ToTLSAlt)
		AltDNSName string `json:"alt_tls_dns_name,omitempty"`

		// Optional TLS overrides for public listeners;
		// when nil or empty, public listeners use the common net.http TLS configuration.
		Pub *TLSConf `json:"pub,omitempty"`
	}
	HTTPConfToSet struct {
		*TLSConfToSet          `json:",inline"`
		ServerNameTLS          *string       `json:"domain_tls,omitempty"`
		AltDNSName             *string       `json:"alt_tls_dns_name,omitempty"`
		IdleConnTimeout        *cos.Duration `json:"idle_conn_time,omitempty"`
		BackendIdleConnTimeout *cos.Duration `json:"backend_idle_conn_time,omitempty"`
		MaxIdleConnsPerHost    *int          `json:"idle_conns_per_host,omitempty"`
		MaxIdleConns           *int          `json:"idle_conns,omitempty"`
		// cont-d
		WriteBufferSize *int          `json:"write_buffer_size,omitempty" list:"readonly"`
		ReadBufferSize  *int          `json:"read_buffer_size,omitempty" list:"readonly"`
		UseHTTPS        *bool         `json:"use_https,omitempty"`
		SkipVerifyCrt   *bool         `json:"skip_verify,omitempty"`
		Chunked         *bool         `json:"chunked_transfer,omitempty"`
		Pub             *TLSConfToSet `json:"pub,omitempty"`
	}

	// NOTE:
	// In plain-text initial config, a partially specified section must
	// explicitly include `enabled`. Otherwise the omitted bool decodes as false,
	// silently disabling FSHC, which is enabled by default.
	FSHCConf struct {
		TestFileCount int `json:"test_files"` // number of files to read/write
		// critical and unexpected errors detected during FSHC run;
		// exceeding the limit "triggers" FSHC that may, in turn, disable the corresponding mountpath
		HardErrs int `json:"error_limit"`

		// - maximum number of I/O errors during the last `IOErrTime` interval;
		// - the number does not include network error (e.g., connection reset by peer)
		//   and errors returned by remote backends;
		// - exceeding this limit is also an FSHC-trggering event; subsequently,
		//   if FSHC confirms the problem it will disable the mountpath (see above)
		IOErrs int `json:"io_err_limit,omitempty"`
		// time interval (in seconds) to accumulate soft errors;
		// the total number by the end of the interval must not exceed `IOErrs` (above)
		IOErrTime cos.Duration `json:"io_err_time,omitempty"`

		// whether FSHC is enabled (note: disabling FSHC is _not_ recommended)
		Enabled bool `json:"enabled"`
	}
	FSHCConfToSet struct {
		TestFileCount *int          `json:"test_files,omitempty"`
		HardErrs      *int          `json:"error_limit,omitempty"`
		IOErrs        *int          `json:"io_err_limit,omitempty"`
		IOErrTime     *cos.Duration `json:"io_err_time,omitempty"`
		Enabled       *bool         `json:"enabled,omitempty"`
	}

	AuthConf struct {
		// Fields for validating JWT signature
		Signature *AuthSignatureConf `json:"signature,omitempty"`
		// JWT claims to validate
		RequiredClaims *RequiredClaimsConf `json:"required_claims,omitempty"`
		// Config for OIDC behavior such as issuer public key discovery
		OIDC *OIDCConf `json:"oidc,omitempty"`

		// Config section for securing intra-cluster requests,
		// including redirects and selected control-plane traffic.
		IntraCluster *IntraClusterConf `json:"intra_cluster,omitempty"`

		// Require authentication and authorization for protected client requests.
		ClientAuthRequired bool `json:"client_auth_required"`
	}
	AuthConfToSet struct {
		ClientAuthRequired *bool                    `json:"client_auth_required,omitempty"`
		Signature          *AuthSignatureConfToSet  `json:"signature,omitempty"`
		RequiredClaims     *RequiredClaimsConfToSet `json:"required_claims,omitempty"`
		OIDC               *OIDCConfToSet           `json:"oidc,omitempty"`
		IntraCluster       *IntraClusterConfToSet   `json:"intra_cluster,omitempty"`
	}

	Censored          string
	AuthSignatureConf struct {
		Key    Censored `json:"key"`
		Method string   `json:"method"`
	}
	AuthSignatureConfToSet struct {
		Key    *string `json:"key,omitempty"`
		Method *string `json:"method,omitempty"`
	}
	RequiredClaimsConf struct {
		Aud []string `json:"aud"`
	}
	RequiredClaimsConfToSet struct {
		Aud *[]string `json:"aud,omitempty"`
	}
	OIDCConf struct {
		AllowedIssuers []string       `json:"allowed_iss"`
		IssuerCA       string         `json:"issuer_ca_bundle,omitempty"`
		JWKSCacheConf  *JWKSCacheConf `json:"jwks_cache,omitempty"`
	}
	OIDCConfToSet struct {
		AllowedIssuers *[]string           `json:"allowed_iss,omitempty"`
		IssuerCA       *string             `json:"issuer_ca_bundle,omitempty"`
		JWKSCacheConf  *JWKSCacheConfToSet `json:"jwks_cache,omitempty"`
	}
	JWKSCacheConf struct {
		MinRotationRefresh   cos.Duration `json:"min_rotation_refresh,omitempty"`   // minimum interval between JWKS cache refreshes on missing key ID (default 30s)
		MinBackgroundRefresh cos.Duration `json:"min_background_refresh,omitempty"` // minimum interval between JWKS background cache refreshes (default 15m)
	}
	JWKSCacheConfToSet struct {
		MinRotationRefresh   *cos.Duration `json:"min_rotation_refresh,omitempty" swaggertype:"primitive,string"`
		MinBackgroundRefresh *cos.Duration `json:"min_background_refresh,omitempty" swaggertype:"primitive,string"`
	}

	// IntraClusterConf controls authentication for protected intra-cluster requests.
	// The feature name is mechanism-neutral: the pre-v5.0 implementation uses
	// CSK/HMAC; the v5.x replacement is per-node Ed25519 signing.
	// NonceWindow and RotationGrace define request validation windows (TTL: deprecated, ignored).
	IntraClusterConf struct {
		NodeJoinSecretPath string `json:"node_join_secret_path"`

		// intra-cluster request signing and verification
		TTL           cos.Duration `json:"ttl,omitempty"`  // deprecated and ignored (v5.3); see NonceWindow
		NonceWindow   cos.Duration `json:"nonce_window"`   // max age and clock skew of signed timestamps (node-join, request signing), default: 1m
		RotationGrace cos.Duration `json:"rotation_grace"` // accept old+new key during rotation, default: 1m
		RequestAuth   bool         `json:"request_auth"`
	}
	IntraClusterConfToSet struct {
		NodeJoinSecretPath *string `json:"node_join_secret_path,omitempty"`

		// ditto
		TTL           *cos.Duration `json:"ttl,omitempty"`
		NonceWindow   *cos.Duration `json:"nonce_window,omitempty"`
		RotationGrace *cos.Duration `json:"rotation_grace,omitempty"`
		RequestAuth   *bool         `json:"request_auth,omitempty"`
	}

	// keepalive
	KeepaliveConf struct {
		Proxy      KeepaliveTrackerConf `json:"proxy"`       // how proxy tracks target keepalives
		Target     KeepaliveTrackerConf `json:"target"`      // how target tracks primary proxies keepalives
		NumRetries int                  `json:"num_retries"` // default: `kaNumRetriesDflt`

		// Deprecated: indirect cross-section multiplier used by KeepaliveRetryDuration.
		// Its upper range is commonly saturated by the timeout.max_keepalive cap,
		// while smaller values remain observable. Still accepted and validated.
		RetryFactor uint8 `json:"retry_factor"`
	}
	KeepaliveConfToSet struct {
		Proxy      *KeepaliveTrackerConfToSet `json:"proxy,omitempty"`
		Target     *KeepaliveTrackerConfToSet `json:"target,omitempty"`
		NumRetries *int                       `json:"num_retries,omitempty"`
		// Deprecated: see KeepaliveConf.RetryFactor
		RetryFactor *uint8 `json:"retry_factor,omitempty"`
	}
	KeepaliveTrackerConf struct {
		Name     string       `json:"name"`     // "heartbeat"
		Interval cos.Duration `json:"interval"` // keepalive interval
		Factor   uint8        `json:"factor"`   // only average
	}
	KeepaliveTrackerConfToSet struct {
		Interval *cos.Duration `json:"interval,omitempty"`
		Name     *string       `json:"name,omitempty" list:"readonly"`
		Factor   *uint8        `json:"factor,omitempty"`
	}

	DownloaderConf struct {
		Timeout cos.Duration `json:"timeout"`
	}
	DownloaderConfToSet struct {
		Timeout *cos.Duration `json:"timeout,omitempty"`
	}

	// Deprecated: dsort is removed
	// - keep the section (and its "to-set" counterpart) to load existing configs
	//   and to accept set-config from older clients; ignored otherwise
	// TODO: remove one release later
	DsortConf struct {
		DuplicatedRecords   string `json:"duplicated_records"`
		MissingShards       string `json:"missing_shards"` // cmn.SupportedReactions enum
		EKMMalformedLine    string `json:"ekm_malformed_line"`
		EKMMissingKey       string `json:"ekm_missing_key"`
		DefaultMaxMemUsage  string `json:"default_max_mem_usage"`
		DsorterMemThreshold string `json:"dsorter_mem_threshold"`
		XactConf
		CallTimeout cos.Duration `json:"call_timeout"`
	}
	DsortConfToSet struct {
		XactConfToSet
		DuplicatedRecords   *string       `json:"duplicated_records,omitempty"`
		MissingShards       *string       `json:"missing_shards,omitempty"`
		EKMMalformedLine    *string       `json:"ekm_malformed_line,omitempty"`
		EKMMissingKey       *string       `json:"ekm_missing_key,omitempty"`
		DefaultMaxMemUsage  *string       `json:"default_max_mem_usage,omitempty"`
		CallTimeout         *cos.Duration `json:"call_timeout,omitempty"`
		DsorterMemThreshold *string       `json:"dsorter_mem_threshold,omitempty"`
	}

	TransportConf struct {
		MaxHeaderSize int `json:"max_header"` // max transport header buffer (default=4K)

		// Burst controls transport send "burstiness" (SQ depth), i.e.
		// how many objects a sender may enqueue per stream without back-pressure.
		//
		// Xactions that use intra-cluster transport may increase burstiness for their own
		// data movers by setting their XactConf.Burst (work channel cap). Stream bundles
		// may then derive a per-destination stream burst from XactConf.Burst and the
		// number of active peers.
		//
		// Note: transport.burst_buffer is validated to a non-zero value (default/min).
		Burst int `json:"burst_buffer"` // num sends with no back pressure

		// two no-new-transmissions durations:
		// * IdleTeardown: sender ends an idle HTTP request (the next send starts another)
		// * QuiesceTime:  safe to terminate or transition to the next (in re: rebalance) stage
		IdleTeardown cos.Duration `json:"idle_teardown"`
		QuiesceTime  cos.Duration `json:"quiescent"`

		// RxTimeout: receive-side window for reads of a stream request (headers, PDU framing, payload) -
		// enabled by default; receive endpoints can opt out (see bundle.Extra.SkipRxTimeout)
		// - minimum transfer rate XferMinRate per read in progress (max read size: 2/3 window * XferMinRate,
		//   capped at XferMaxRenew); time between reads does not count
		// - 0 (default): derived at use, 1.5 * max(timeout.send_file_time, 2*idle_teardown + 2s) -
		//                a blocked read gets at least send_file_time, same as the backend read deadline
		//                of a remote source relayed by the sender (e.g., copying a remote bucket)
		// - otherwise:   2/3 of the value must exceed 2*idle_teardown + 2s (a healthy idle request may
		//                stay open that long before the sender ends it); below 1.5 * send_file_time,
		//                may be stricter than the backend read deadline of a relayed remote source
		// - to effectively disable, set a large value, e.g. 1h
		// see ../transport/README.md#stream-lifecycle-and-read-deadlines
		RxTimeout cos.Duration `json:"rx_timeout,omitempty"`

		// lz4
		// max uncompressed block size, one of [64K, 256K(*), 1M, 4M]
		// fastcompression.blogspot.com/2013/04/lz4-streaming-format-final.html
		LZ4BlockMaxSize  cos.SizeIEC `json:"lz4_block"`
		LZ4FrameChecksum bool        `json:"lz4_frame_checksum"`
	}
	TransportConfToSet struct {
		MaxHeaderSize    *int          `json:"max_header,omitempty"`
		Burst            *int          `json:"burst_buffer,omitempty"`
		IdleTeardown     *cos.Duration `json:"idle_teardown,omitempty"`
		QuiesceTime      *cos.Duration `json:"quiescent,omitempty"`
		RxTimeout        *cos.Duration `json:"rx_timeout,omitempty"`
		LZ4BlockMaxSize  *cos.SizeIEC  `json:"lz4_block,omitempty"`
		LZ4FrameChecksum *bool         `json:"lz4_frame_checksum,omitempty"`
	}

	// MemsysConf: restart required for changes (see ConfigRestartRequired).
	MemsysConf struct {
		MinFree        cos.SizeIEC  `json:"min_free"`
		DefaultBufSize cos.SizeIEC  `json:"default_buf"`
		SizeToGC       cos.SizeIEC  `json:"to_gc"`
		HousekeepTime  cos.Duration `json:"hk_time"`
		MinPctTotal    int          `json:"min_pct_total"`
		MinPctFree     int          `json:"min_pct_free"`
	}
	MemsysConfToSet struct {
		MinFree        *cos.SizeIEC  `json:"min_free,omitempty"`
		DefaultBufSize *cos.SizeIEC  `json:"default_buf,omitempty"`
		SizeToGC       *cos.SizeIEC  `json:"to_gc,omitempty"`
		HousekeepTime  *cos.Duration `json:"hk_time,omitempty"`
		MinPctTotal    *int          `json:"min_pct_total,omitempty"`
		MinPctFree     *int          `json:"min_pct_free,omitempty"`
	}

	// generic xaction --
	XactConf struct {
		Compression string `json:"compression"`       // enum { CompressAlways, ... } in api/apc/compression.go
		SbundleMult int    `json:"bundle_multiplier"` // stream-bundle multiplier: num streams to destination
		Burst       int    `json:"burst_buffer"`      // xaction channel (buffer) size
	}
	// XactConfToSet is the partial-update counterpart of XactConf.
	XactConfToSet struct {
		// On-wire compression policy for the xaction's data streams
		// (`"never"`, `"always"`, etc.). See `api/apc/compression.go`
		// for the full enum.
		Compression *string `json:"compression,omitempty"` // +gen:optional
		// Stream-bundle multiplier: number of parallel streams opened
		// to each destination target.
		SbundleMult *int `json:"bundle_multiplier,omitempty"` // +gen:optional
		// Size of the xaction's input channel (buffer). Larger values
		// absorb bursty producers at the cost of memory.
		Burst *int `json:"burst_buffer,omitempty"` // +gen:optional
	}

	// bucket-to-bucket copy/transform
	TCBConf      struct{ XactConf }
	TCBConfToSet struct{ XactConfToSet }

	// multi-object copy/transform
	TCOConf      struct{ XactConf }
	TCOConfToSet struct{ XactConfToSet }

	// multi-object archive (multiple objects => shard)
	ArchConf      struct{ XactConf }
	ArchConfToSet struct{ XactConfToSet }

	// list-objects (x-list)
	LsoConf struct {
		// stream bundle multiplier, et. al - the common knobs
		// included by all xactions that generate intra-cluster traffic
		//
		// Unlike TCB/TCO/Arch, list-objects defaults to a *single*
		// stream per destination (SbundleMult = 1): the traffic is control-plane-ish
		// (msgp-packed commonly 1000-entries pages), not bulk data.
		XactConf

		// Capacity of the channel that buffers object entries produced by
		// `fs.WalkBck` ahead of the caller reading the next page.
		// Larger values smooth out bursty walks at the cost of memory;
		// smaller values apply backpressure to the walker sooner.
		// Note: counts entries, not pages.
		// If 0, the system default (below) is used.
		WalkBuffer int `json:"walk_buffer"`

		// Idle timeout for the x-list demand xaction: how long a listing
		// session survives without a next-page request before it self-terminates.
		// Must exceed the client's think-time between pages, or long-running
		// paginated listings will hit `ErrGone` and restart from scratch.
		// If 0, the system default (below) is used.
		IdleTime cos.Duration `json:"idle_time"`

		// Postponed-cleanup interval: when a listing that used remote paging
		// finishes, `UnregRecv` is deferred by this duration to absorb in-flight
		// pages from peer targets. Also the minimum for `resetIdle`.
		// If 0, the system default (below) is used.
		QuiesceTime cos.Duration `json:"quiescent"`
	}
	// LsoConfToSet is the partial-update counterpart of LsoConf.
	LsoConfToSet struct {
		XactConfToSet
		WalkBuffer  *int          `json:"walk_buffer,omitempty"` // +gen:optional
		IdleTime    *cos.Duration `json:"idle_time,omitempty"`   // +gen:optional
		QuiesceTime *cos.Duration `json:"quiescent,omitempty"`   // +gen:optional
	}

	WritePolicyConf struct {
		Data apc.WritePolicy `json:"data"`
		MD   apc.WritePolicy `json:"md"`
	}
	// WritePolicyConfToSet is the partial-update counterpart of WritePolicyConf.
	WritePolicyConfToSet struct {
		// When to persist object data writes. Read-only (not yet
		// implemented).
		Data *apc.WritePolicy `json:"data,omitempty" list:"readonly"` // +gen:optional
		// When to persist object metadata writes. One of `"immediate"`,
		// `"delayed"`, or `"never"`.
		MD *apc.WritePolicy `json:"md,omitempty"` // +gen:optional
	}
)

// global config that can be used to manage:
// * adaptive rate limit vis-à-vis Cloud backend
// * rate limiting (bursty) user workloads on the front
type (
	RateLimitConf struct {
		Backend  Adaptive `json:"backend"`
		Frontend Bursty   `json:"frontend"`
	}
	// RateLimitConfToSet is the partial-update counterpart of RateLimitConf.
	RateLimitConfToSet struct {
		// Adaptive rate limit for the backend (Cloud-facing) side of
		// the bucket - handles HTTP 429/503 responses from remote
		// backends.
		Backend *AdaptiveToSet `json:"backend,omitempty"` // +gen:optional
		// Bursty rate limit for frontend (user-facing) GET, PUT, and
		// DELETE traffic.
		Frontend *BurstyToSet `json:"frontend,omitempty"` // +gen:optional
	}
	RateLimitBase struct {
		// optional per-operation MaxTokens override - a space-separated key:value list, e.g.:
		// - "put:3500"
		// - "get:5000 delete:1000"
		// optional; case-insensitive
		Verbs string `json:"per_op_max_tokens,omitempty"`
		//
		// mandatory parameters; for default values and min/max ranges, see RateLimitConf.Validate
		//
		Interval  cos.Duration `json:"interval"`
		MaxTokens int          `json:"max_tokens"`
		Enabled   bool         `json:"enabled"`
	}
	// RateLimitBaseToSet is the partial-update counterpart of
	// RateLimitBase - the common rate-limit knobs shared by Adaptive
	// and Bursty.
	RateLimitBaseToSet struct {
		// Per-operation `max_tokens` override: a space-separated,
		// case-insensitive list of `verb:value` pairs (e.g.
		// `"put:3500"` or `"get:5000 delete:1000"`). When empty, every
		// verb falls back to the top-level `max_tokens`.
		Verbs *string `json:"per_op_max_tokens,omitempty"` // +gen:optional
		// Duration of a single rate-limit window. Range `[1s, 1h]`.
		Interval *cos.Duration `json:"interval,omitempty"` // +gen:optional
		// Maximum tokens (requests) per `interval`. Must be positive.
		MaxTokens *int `json:"max_tokens,omitempty"` // +gen:optional
		// Toggles this rate limit.
		Enabled *bool `json:"enabled,omitempty"` // +gen:optional
	}

	// Adaptive rate limit (a.k.a. rate shaper):
	// usage: handle status 429 and 503 from remote backends
	// - up to max tokens (originally, `MaxTokens`) during one Interval with NumRetries and
	// - `recompute` between Intervals
	// - see cmn/cos/rate_limit
	Adaptive struct {
		RateLimitBase
		NumRetries int `json:"num_retries"`
		// activate only upon the first 429/503; mutually exclusive with Enabled (bucket-configured)
		OnDemand bool `json:"on_demand,omitempty"`
	}
	// AdaptiveToSet is the partial-update counterpart of Adaptive.
	AdaptiveToSet struct {
		RateLimitBaseToSet // NOTE: must be in the same exact order/position as above
		// Automatic retries on throttled (429) or unavailable (503)
		// responses before propagating the error. Range `[1, 10]`.
		NumRetries *int `json:"num_retries,omitempty"` // +gen:optional
		// Activate the backend limiter only upon the first 429/503.
		// Mutually exclusive with `enabled` (bucket-configured limiter).
		OnDemand *bool `json:"on_demand,omitempty"` // +gen:optional
	}

	// rate limit that fails 'too-many requests' while permitting a certain level of burstiness
	// - usage: to restrict the rate of user GET, PUT, and DELETE requests
	// - see cmn/cos/rate_limit
	Bursty struct {
		RateLimitBase
		Size int `json:"burst_size"`
	}
	// BurstyToSet is the partial-update counterpart of Bursty.
	BurstyToSet struct {
		RateLimitBaseToSet
		// Maximum burst above the steady-state `max_tokens`-per-
		// `interval` rate before the limiter returns "too many
		// requests". Must be positive and at most 50% of `max_tokens`.
		Size *int `json:"burst_size,omitempty"` // +gen:optional
	}
)

// ref:
// - https://github.com/NVIDIA/aistore/blob/main/docs/get_batch.md
// - https://github.com/NVIDIA/aistore/blob/main/docs/monitoring-get-batch.md
type (
	GetBatchConf struct {
		// stream bundle multiplier, et. al - the common knobs
		// included by all xactions that generate large amounts of intra-cluster traffic
		XactConf

		// Maximum time to wait for remote targets to send their data during
		// distributed multi-object/multi-file retrieval. When a sending target
		// fails or is slow to respond, the designated target (DT) waits up to
		// this duration before attempting recovery.
		// Longer values increase tolerance for transient slowdowns but delay
		// error detection. Shorter values fail faster but may be too aggressive.
		MaxWait cos.Duration `json:"max_wait,omitempty"`

		// Number of worker goroutines for pagecache read-ahead warming.
		// Helps reduce cold-read latency by pre-loading file data into memory.
		// Always auto-disabled under extreme system load.
		// - (-1): disabled
		// - 0:    default (currently disabled; resolves to -1)
		// - >0:   enabled with N workers
		NumWarmupWorkers int `json:"warmup_workers,omitempty"`

		// Max number of soft (recoverable) errors allowed during a single
		// GetBatch request when ContinueOnErr = true.
		// A soft error is either:
		//
		// a) missing data (404) - object or archived file doesn't exist;
		// b) remote stream-break (`ErrSBR`) - a temporary failure of a long-lived;
		//    peer-to-peer connection that gets converted into a special missing entry
		// c) timeout waiting for peer to "push" next data item (object or archived file),
		//    with subsequent recovery via direct target-to-target GET dubbed GFN
		//    (get-from-neighbor).
		//
		// Note that GFN is separately configurable (below)
		//
		// If MaxSoftErrs == 0, the system default (below) is used.
		// Once the request exceeds this limit, the target stops treating further
		// failures as recoverable and aborts the request.
		MaxSoftErrs int `json:"max_soft_errs,omitempty"`

		// Max number of GFN (get-from-neighbor) recovery attempts per work item.
		// GFN is a direct target-to-target GET request used when the normal
		// streaming path times out or fails.
		//
		// If MaxGFN == 0, the system default (below) is used.
		// Set to -1 to disable GFN entirely (fail immediately on holes).
		MaxGFN int `json:"max_gfn,omitempty"`
	}
	GetBatchConfToSet struct {
		XactConfToSet
		MaxWait          *cos.Duration `json:"max_wait,omitempty"`
		NumWarmupWorkers *int          `json:"warmup_workers,omitempty"`
		MaxSoftErrs      *int          `json:"max_soft_errs,omitempty"`
		MaxGFN           *int          `json:"max_gfn,omitempty"`
	}
)

// Default-omittable (`defaultOmittable`) sections:
// - must contain only value types (no maps, slices, pointers)
// - see PruneOmittables() that validates a shallow scratch copy (and note: section.Validate() mutates the section)
// - NOTE: when adding a new implementation below, add the section name to `expectedOmittable` in the cmn/unit_internal_test.go
type (
	defaultOmittable interface {
		validator
		defaultOmittable()
	}
)

func (*TCBConf) defaultOmittable()    {}
func (*TCOConf) defaultOmittable()    {}
func (*ArchConf) defaultOmittable()   {}
func (*LsoConf) defaultOmittable()    {}
func (*ChunksConf) defaultOmittable() {}
func (*ECConf) defaultOmittable()     {}
func (*MirrorConf) defaultOmittable() {}

func (*CksumConf) defaultOmittable()       {}
func (*DiskConf) defaultOmittable()        {}
func (*PeriodConf) defaultOmittable()      {}
func (*DownloaderConf) defaultOmittable()  {}
func (*RateLimitConf) defaultOmittable()   {}
func (*WritePolicyConf) defaultOmittable() {}

func (*LogConf) defaultOmittable()       {}
func (*SpaceConf) defaultOmittable()     {}
func (*ClientConf) defaultOmittable()    {}
func (*TransportConf) defaultOmittable() {}

func (*GetBatchConf) defaultOmittable()  {}
func (*LRUConf) defaultOmittable()       {}
func (*FSHCConf) defaultOmittable()      {}
func (*KeepaliveConf) defaultOmittable() {}
func (*RebalanceConf) defaultOmittable() {}

// assorted named fields and prefixes that require (cluster | node) restart for
// changes to take an effect; note:
// - this is NOT a "read-only" list
// - used by CLI to warn
var ConfigRestartRequired = [...]string{"memsys", "net", "tracing", "timeout.cplane_operation", "timeout.max_keepalive"}

//
// config meta-versioning & serialization
//

var (
	_ jsp.Opts = (*ClusterConfig)(nil)
	_ jsp.Opts = (*LocalConfig)(nil)
	_ jsp.Opts = (*ConfigToSet)(nil)
)

func _jspOpts() jsp.Options {
	opts := jsp.CCSign(MetaverConfig)
	opts.OldMetaverOk = 3
	return opts
}

func (*LocalConfig) JspOpts() jsp.Options   { return jsp.Plain() }
func (*ClusterConfig) JspOpts() jsp.Options { return _jspOpts() }
func (*ConfigToSet) JspOpts() jsp.Options   { return _jspOpts() }

// interface guard: config validators
var (
	_ validator = (*BackendConf)(nil)
	_ validator = (*CksumConf)(nil)
	_ validator = (*LogConf)(nil)
	_ validator = (*LRUConf)(nil)
	_ validator = (*SpaceConf)(nil)
	_ validator = (*MirrorConf)(nil)
	_ validator = (*ECConf)(nil)
	_ validator = (*ChunksConf)(nil)
	_ validator = (*VersionConf)(nil)
	_ validator = (*PeriodConf)(nil)
	_ validator = (*TimeoutConf)(nil)
	_ validator = (*ClientConf)(nil)
	_ validator = (*RebalanceConf)(nil)
	_ validator = (*ResilverConf)(nil)
	_ validator = (*NetConf)(nil)
	_ validator = (*FSHCConf)(nil)
	_ validator = (*AuthConf)(nil)
	_ validator = (*HTTPConf)(nil)
	_ validator = (*DownloaderConf)(nil)
	_ validator = (*TransportConf)(nil)
	_ validator = (*MemsysConf)(nil)
	_ validator = (*TCBConf)(nil)
	_ validator = (*TCOConf)(nil)
	_ validator = (*ArchConf)(nil)
	_ validator = (*LsoConf)(nil)
	_ validator = (*WritePolicyConf)(nil)
	_ validator = (*TracingConf)(nil)
	_ validator = (*GetBatchConf)(nil)

	_ validator = (*feat.Flags)(nil) // is called explicitly from main config validator

	_ validator = (*KeepaliveConf)(nil)
)

// interface guard: bucket-level validators-as-props
var (
	_ propsValidator = (*CksumConf)(nil)
	_ propsValidator = (*MirrorConf)(nil)
	_ propsValidator = (*ECConf)(nil)

	_ propsValidator = (*ExtraProps)(nil)
	_ propsValidator = (*feat.Flags)(nil)

	_ propsValidator = (*WritePolicyConf)(nil)
	_ propsValidator = (*RateLimitConf)(nil)
	_ propsValidator = (*ChunksConf)(nil)
	_ propsValidator = (*LRUConf)(nil)
)

// interface guard: special (un)marshaling
var (
	_ json.Marshaler   = (*BackendConf)(nil)
	_ json.Unmarshaler = (*BackendConf)(nil)
	_ json.Marshaler   = (*FSPConf)(nil)
	_ json.Unmarshaler = (*FSPConf)(nil)
)

//
// Config and its nested (Cluster | Local) -------------------------
//

// main config validator
func (c *Config) Validate() error {
	if c.ConfigDir == "" {
		return errors.New("invalid confdir value (must be non-empty)")
	}
	if c.LogDir == "" {
		return errors.New("invalid log dir value (must be non-empty)")
	}

	c.ClusterConfig.allocOmittables()

	//
	// NOTE: the following validations perform cross-sections checks - call them explicitly
	//
	if err := c.LocalConfig.HostNet.Validate(c); err != nil {
		return err
	}
	if err := c.LocalConfig.FSP.Validate(c); err != nil {
		return err
	}
	if err := c.LocalConfig.TestFSP.Validate(c); err != nil {
		return err
	}
	if c.Placement != nil {
		if c.Placement.Weight < 0 {
			return fmt.Errorf("invalid local placement.weight %d: expecting a positive weight or 0 (use the cluster mean)", c.Placement.Weight)
		}
		if c.Placement.Weight > 0 && c.role != apc.Target {
			return errors.New("local placement.weight applies only to targets")
		}
	}
	// a) features vs other features b) features and vs other config
	if err := c.Features.ValidateAsProps(c.Auth.RequiresProxyMediation()); err != nil {
		return err
	}

	// NOTE: every Validate() must be idempotent. On the update path,
	// default-omittable sections run twice: first in HydrateOmittables(),
	// then through this Config.Validate() recursion.

	opts := IterOpts{VisitAll: true}

	return IterFields(c, c.validateFld, opts)
}

func (c *Config) validateFld(_ string, field IterField) (error, bool) {
	switch v := field.Value().(type) {
	case contextValidator:
		return v.Validate(c), false
	case validator:
		return v.Validate(), false
	}
	return nil, false
}

func (c *Config) SetRole(role string) {
	debug.Assert(role == apc.Target || role == apc.Proxy)
	c.role = role
}

func (c *Config) UpdateClusterConfig(updateConf *ConfigToSet, asType string, opts CopyPropsOpts) (err error) {
	// must precede the merge below, and must hydrate (not merely allocate);
	// callers - handleOverrideConfig (startup) and gco.Update (metasync receive) -
	// operate on a freshly decoded, still-sparse cluster config
	if err = c.ClusterConfig.HydrateOmittables(); err != nil {
		return err
	}

	if err = CopyProps(updateConf, &c.ClusterConfig, asType, opts); err != nil {
		return
	}
	return c.Validate()
}

// TestingEnv returns true if config is set to a development environment
// where a single local filesystem is partitioned between all (locally running)
// targets and is used for both local and Cloud buckets
// See also: `rom.testingEnv`
func (c *Config) TestingEnv() bool {
	return c.LocalConfig.TestingEnv()
}

/////////////////
// ConfigToSet //
/////////////////

// [backward compatibility] translate pre-5.0 dotted names
// (see also: the 4 UnmarshalJSON methods under "AuthConf" below)
// TODO: remove in 5.2 or later
func _fromLegacyConfName(name string) string {
	const (
		oldPrefix = "auth.cluster_key."
		newPrefix = "auth.intra_cluster."
	)
	if name == "auth.enabled" {
		name = "auth.client_auth_required"
	} else if name == oldPrefix+"enabled" {
		name = newPrefix + "request_auth"
	} else if after, ok := strings.CutPrefix(name, oldPrefix); ok {
		name = newPrefix + after
	}
	return name
}

// FillFromQuery populates ConfigToSet from URL query values
func (ctu *ConfigToSet) FillFromQuery(query url.Values) error {
	var anyExists bool
	for key := range query {
		if key == apc.QparamTransient {
			continue
		}
		anyExists = true
		name, value := strings.ToLower(key), query.Get(key)
		if err := UpdateFieldValue(ctu, _fromLegacyConfName(name), value); err != nil {
			return err
		}
	}

	if !anyExists {
		return errors.New("no properties to update")
	}
	return nil
}

func (ctu *ConfigToSet) Merge(update *ConfigToSet) {
	mergeProps(update, ctu)
}

// FillFromKVS populates `ConfigToSet` from key value pairs of the form `key=value`
func (ctu *ConfigToSet) FillFromKVS(kvs []string) (err error) {
	const format = "failed to parse `-config_custom` flag (invalid entry: %q)"
	for _, kv := range kvs {
		name, value, found := strings.Cut(kv, "=")
		if !found {
			return fmt.Errorf(format, kv)
		}
		if err := UpdateFieldValue(ctu, _fromLegacyConfName(name), value); err != nil {
			return fmt.Errorf(format, kv)
		}
	}
	return
}

///////////////////
// ClusterConfig //
///////////////////

func (c *ClusterConfig) String() string {
	if c == nil {
		return "Conf <nil>"
	}
	return fmt.Sprintf("Conf v%d[%s]", c.Version, c.UUID)
}

/////////////////
// LocalConfig //
/////////////////

func (c *LocalConfig) TestingEnv() bool {
	return c.TestFSP.Count > 0
}

func (c *LocalConfig) AddPath(mpath string) {
	debug.AssertFunc(func() bool { return !c.TestingEnv() })
	c.FSP.Paths[mpath] = ""
}

func (c *LocalConfig) DelPath(mpath string) {
	debug.AssertFunc(func() bool { return !c.TestingEnv() })
	c.FSP.Paths.Delete(mpath)
}

//
// config sections: validation, default settings, helpers ------------------------------
//

////////////////
// PeriodConf //
////////////////

const (
	periodStatsTimeDflt     = 10 * time.Second
	periodRetrySyncTimeDflt = 2 * time.Second
	periodNotifTimeDflt     = 30 * time.Second
)

func (c *PeriodConf) Validate() error {
	if c.StatsTime == 0 {
		c.StatsTime = cos.Duration(periodStatsTimeDflt)
	}
	if c.RetrySyncTime == 0 {
		c.RetrySyncTime = cos.Duration(periodRetrySyncTimeDflt)
	}
	if c.NotifTime == 0 {
		c.NotifTime = cos.Duration(periodNotifTimeDflt)
	}
	if c.StatsTime.D() < time.Second || c.StatsTime.D() > time.Minute {
		return fmt.Errorf("invalid periodic.stats_time=%s (expected range [1s, 1m])",
			c.StatsTime)
	}
	if c.RetrySyncTime.D() < 10*time.Millisecond || c.RetrySyncTime.D() > 10*time.Second {
		return fmt.Errorf("invalid periodic.retry_sync_time=%s (expected range [10ms, 10s])",
			c.StatsTime)
	}
	if c.NotifTime.D() < time.Second || c.NotifTime.D() > time.Minute {
		return fmt.Errorf("invalid periodic.notif_time=%s (expected range [1s, 1m])",
			c.StatsTime)
	}
	return nil
}

/////////////
// LogConf //
/////////////

const (
	logLevelDflt     = cos.LogLevel("3")
	logMaxSizeDflt   = 64 * cos.MiB
	logMaxTotalDflt  = 512 * cos.MiB
	logFlushTimeDflt = time.Minute
	logStatsTimeDflt = 3 * time.Minute
	logStatsTimeMax  = 10 * time.Minute
)

func (c *LogConf) Validate() error {
	if c.Level == "" {
		c.Level = logLevelDflt
	}
	if c.MaxSize == 0 {
		c.MaxSize = logMaxSizeDflt
	}
	if c.MaxTotal == 0 {
		c.MaxTotal = logMaxTotalDflt
	}
	if c.FlushTime.D() == 0 {
		c.FlushTime = cos.Duration(logFlushTimeDflt)
	}
	if c.StatsTime.D() == 0 {
		c.StatsTime = cos.Duration(logStatsTimeDflt)
	}

	if err := c.Level.Validate(); err != nil {
		return err
	}
	if c.MaxSize < cos.KiB || c.MaxSize > cos.GiB {
		return fmt.Errorf("invalid log.max_size=%s (expected range [1KB, 1GB])", c.MaxSize)
	}
	if c.MaxTotal < cos.MiB || c.MaxTotal > 10*cos.GiB {
		return fmt.Errorf("invalid log.max_total=%s (expected range [1MB, 10GB])", c.MaxTotal)
	}
	if c.MaxSize > c.MaxTotal/2 {
		return fmt.Errorf("invalid log.max_total=%s, must be >= 2*(log.max_size=%s)", c.MaxTotal, c.MaxSize)
	}
	if d := c.FlushTime.D(); d < 0 || d > time.Hour {
		return fmt.Errorf("invalid log.flush_time=%s (expected range (0, 1h] or zero for default)", c.FlushTime)
	}
	if d := c.StatsTime.D(); d < 0 || d > logStatsTimeMax {
		return fmt.Errorf("invalid log.stats_time=%s (expected range (0, %v] or zero for default)", c.StatsTime, logStatsTimeMax)
	}
	return nil
}

////////////////
// ClientConf //
////////////////

const (
	minClientTimeout = time.Second
	maxClientTimeout = 30 * time.Minute

	clientTimeoutDflt     = 10 * time.Second
	clientTimeoutLongDflt = 5 * time.Minute
	listObjTimeoutDflt    = 5 * time.Minute
)

// sparse log interval for internal stats (see cos.StatsLog)
func (c *LogConf) StatsIval() time.Duration {
	return max(c.StatsTime.D(), cos.StatsLogMin)
}

// sparse log interval for a running job (progress and warnings)
func (c *LogConf) JobIval() time.Duration {
	return cos.ClampDuration(c.StatsTime.D()/3, cos.JobLogMin, cos.JobLogMax)
}

func (c *ClientConf) Validate() error {
	const (
		errExpectedRange = "(expected range [1s, 30m])"
	)
	// hydrate first: zero means no end-to-end timeout for http.Client
	// (see ec/getx, reb/globrun)
	if c.Timeout == 0 {
		c.Timeout = cos.Duration(clientTimeoutDflt)
	}
	if c.TimeoutLong == 0 {
		c.TimeoutLong = cos.Duration(clientTimeoutLongDflt)
	}
	if c.ListObjTimeout == 0 {
		c.ListObjTimeout = cos.Duration(listObjTimeoutDflt)
	}

	if j := c.Timeout.D(); j < minClientTimeout || j > maxClientTimeout {
		return fmt.Errorf("invalid client_timeout=%s %s", j, errExpectedRange)
	}
	if j := c.TimeoutLong.D(); j < minClientTimeout || j > maxClientTimeout {
		return fmt.Errorf("invalid client_long_timeout=%s %s", j, errExpectedRange)
	}
	if c.TimeoutLong < c.Timeout {
		return fmt.Errorf("client_long_timeout=%s cannot be less than client_timeout=%s",
			c.TimeoutLong, c.Timeout)
	}
	if j := c.ListObjTimeout.D(); j < minClientTimeout || j > maxClientTimeout {
		return fmt.Errorf("invalid list_timeout=%s %s", j, errExpectedRange)
	}
	return nil
}

/////////////////
// BackendConf //
/////////////////

func (c *BackendConf) keys() (v []string) {
	for k := range c.Conf {
		v = append(v, k)
	}
	return
}

func (c *BackendConf) UnmarshalJSON(data []byte) error {
	return jsoniter.Unmarshal(data, &c.Conf)
}

func (c *BackendConf) MarshalJSON() (data []byte, err error) {
	return cos.MustMarshal(c.Conf), nil
}

func (c *BackendConf) Validate() (err error) {
	for provider := range c.Conf {
		b := cos.MustMarshal(c.Conf[provider])
		switch provider {
		case apc.AIS:
			var aisConf BackendConfAIS
			if err := jsoniter.Unmarshal(b, &aisConf); err != nil {
				return fmt.Errorf("invalid cloud specification: %w", err)
			}
			for alias, urls := range aisConf {
				if len(urls) == 0 {
					return fmt.Errorf("no URL(s) to connect to remote AIS cluster %q", alias)
				}
			}
			c.Conf[provider] = aisConf
		case "":
			continue
		case apc.AWS, apc.Azure, apc.GCP, apc.OCI:
			c.setProvider(provider)
		case "ht":
			// TODO: remove in 5.2 or later
			delete(c.Conf, provider)
			delete(c.Providers, provider)
		default:
			return fmt.Errorf("unknown backend provider %q", provider)
		}
	}
	return nil
}

func (c *BackendConf) setProvider(provider string) {
	debug.AssertFunc(func() bool { return apc.IsCloudProvider(provider) }, provider)
	if c.Providers == nil {
		c.Providers = map[string]Ns{}
	}
	c.Providers[provider] = NsGlobal
}

func (c *BackendConf) Get(provider string) (conf any) {
	if c, ok := c.Conf[provider]; ok {
		conf = c
	}
	return
}

func (c *BackendConf) Set(provider string, newConf any) {
	if c.Conf == nil {
		c.Conf = make(map[string]any, 1)
	}
	c.Conf[provider] = newConf
}

func (c *BackendConf) EqualRemAIS(o *BackendConf, sname string) bool {
	var oldRemotes, newRemotes BackendConfAIS
	oais, oko := o.Conf[apc.AIS]
	nais, okn := c.Conf[apc.AIS]
	if !oko && !okn {
		return true
	}
	if oko != okn {
		return false
	}
	erro := cos.MorphMarshal(oais, &oldRemotes)
	errn := cos.MorphMarshal(nais, &newRemotes)
	if erro != nil || errn != nil {
		nlog.Errorf("%s: failed to unmarshal remote AIS backends: %v, %v", sname, erro, errn)
		debug.AssertNoErr(errn)
		return errn != nil // "equal" when cannot make use
	}
	if len(oldRemotes) != len(newRemotes) {
		return false
	}
	for k := range oldRemotes {
		if _, ok := newRemotes[k]; !ok {
			return false
		}
	}
	return true
}

func (c BackendConfAIS) String() (s string) {
	for a, urls := range c {
		if s != "" {
			s += "; "
		}
		s += fmt.Sprintf("[%s => %v]", a, urls)
	}
	return
}

//////////////
// DiskConf //
//////////////

const (
	iosSmoothMaxMultiplier = 10

	iosTimeLongMax  = 60 * time.Second
	iosTimeLongMin  = 2 * time.Second
	iosTimeShortMin = time.Millisecond

	iosTimeLongDflt  = 2 * time.Second
	iosTimeShortDflt = 100 * time.Millisecond

	diskUtilLowWMDflt  = 20
	diskUtilHighWMDflt = 80
	diskUtilMaxWMDflt  = 95
)

func (c *DiskConf) Validate() (err error) {
	// all-zero watermarks mean production defaults; a partially populated
	// triplet keeps failing validation below
	if c.DiskUtilLowWM == 0 && c.DiskUtilHighWM == 0 && c.DiskUtilMaxWM == 0 {
		c.DiskUtilLowWM, c.DiskUtilHighWM, c.DiskUtilMaxWM = diskUtilLowWMDflt, diskUtilHighWMDflt, diskUtilMaxWMDflt
	}
	if c.IostatTimeLong == 0 {
		c.IostatTimeLong = cos.Duration(iosTimeLongDflt)
	}
	if c.IostatTimeShort == 0 {
		c.IostatTimeShort = cos.Duration(iosTimeShortDflt)
	}
	// NOTE: IostatTimeSmooth == 0 keeps deriving from IostatTimeLong (below)
	// on the config-update path this derivation runs pre-merge (see HydrateOmittables), i.e. off the *current* iostat_time_long.
	// Updating iostat_time_long alone therefore leaves an already-derived smoothing window as-is;
	// to re-derive, set iostat_time_smooth to zero in the same api.SetConfig update

	lwm, hwm, maxwm := c.DiskUtilLowWM, c.DiskUtilHighWM, c.DiskUtilMaxWM
	if lwm <= 0 || hwm <= lwm || maxwm <= hwm || maxwm > 100 {
		return fmt.Errorf("invalid (disk_util_lwm, disk_util_hwm, disk_util_maxwm) config %+v", c)
	}
	if c.IostatTimeShort.D() < iosTimeShortMin || c.IostatTimeShort.D() > iosTimeLongMax {
		return fmt.Errorf("invalid disk.ios_time_short %v (expecting range [%v, %v])",
			c.IostatTimeShort, iosTimeShortMin, iosTimeLongMax)
	}
	if c.IostatTimeLong.D() < iosTimeLongMin || c.IostatTimeLong.D() > iosTimeLongMax {
		return fmt.Errorf("invalid disk.ios_time_long %v (expecting range [%v, %v])",
			c.IostatTimeLong, iosTimeLongMin, iosTimeLongMax)
	}
	if c.IostatTimeLong < c.IostatTimeShort {
		return fmt.Errorf("disk.ios_time_long %v shorter than disk.ios_time_short %v",
			c.IostatTimeLong, c.IostatTimeShort)
	}

	if c.IostatTimeSmooth == 0 {
		// try to come up with a sensible multiplier
		switch {
		case c.IostatTimeLong.D() >= iosTimeLongMax/2:
			c.IostatTimeSmooth = c.IostatTimeLong
		case c.IostatTimeLong.D() > 10*time.Second:
			c.IostatTimeSmooth = 2 * c.IostatTimeLong
		case c.IostatTimeLong.D() > 5*time.Second:
			c.IostatTimeSmooth = 3 * c.IostatTimeLong
		default:
			c.IostatTimeSmooth = 4 * c.IostatTimeLong
		}
		// NOTE: a small positive value is interpreted as: disable smoothing, report raw values
	} else if c.IostatTimeSmooth < 0 || c.IostatTimeSmooth > iosSmoothMaxMultiplier*c.IostatTimeLong {
		return fmt.Errorf("invalid disk.ios_time_smooth %v (must be a non-negative value <= %d*ios_time_long)",
			c.IostatTimeSmooth, iosSmoothMaxMultiplier)
	}
	return nil
}

///////////////
// SpaceConf //
///////////////

const (
	cleanupWMDflt = 65
	lowWMDflt     = 75
	highWMDflt    = 90
	oosDflt       = 95

	dontCleanupTimeDflt = 30 * time.Minute
	dontCleanupTimeMin  = 15 * time.Minute
)

// common for both SpaceConf and LRUConf
const (
	GCBatchSizeMin  = 1024
	GCBatchSizeDflt = 32 * 1024
	GCBatchSizeMax  = 512 * 1024
)

func (c *SpaceConf) Validate() error {
	if c.CleanupWM == 0 && c.LowWM == 0 && c.HighWM == 0 && c.OOS == 0 {
		c.CleanupWM, c.LowWM, c.HighWM, c.OOS = cleanupWMDflt, lowWMDflt, highWMDflt, oosDflt
	}
	if c.CleanupWM <= 0 || c.LowWM < c.CleanupWM || c.HighWM < c.LowWM || c.OOS < c.HighWM || c.OOS > 100 {
		return fmt.Errorf("invalid %s (expecting: 0 < cleanup < low < high < OOS < 100)", c)
	}

	if c.DontCleanupTime == 0 {
		c.DontCleanupTime = cos.Duration(dontCleanupTimeDflt)
	} else if c.DontCleanupTime.D() < dontCleanupTimeMin {
		return fmt.Errorf("invalid %+v (expecting: space.dont_cleanup_time >= %v)", c, dontCleanupTimeMin)
	}

	if c.BatchSize == 0 {
		c.BatchSize = GCBatchSizeDflt
	} else if n := c.BatchSize; n < GCBatchSizeMin || n > GCBatchSizeMax {
		return fmt.Errorf("invalid space.batch_size=%d (expecting range [%d - %d])", n, GCBatchSizeMin, GCBatchSizeMax)
	}
	return nil
}

func (c *SpaceConf) String() string {
	return fmt.Sprintf("space config: cleanup=%d%%, low=%d%%, high=%d%%, OOS=%d%%",
		c.CleanupWM, c.LowWM, c.HighWM, c.OOS)
}

/////////////
// LRUConf //
/////////////

const (
	capUpdTimeDflt = 10 * time.Minute
	capUpdTimeMin  = 10 * time.Second

	dontEvictTimeDflt = 2 * time.Hour
	dontEvictTimeMin  = time.Hour
)

func (c *LRUConf) String() string {
	if !c.Enabled {
		return confDisabled
	}
	return fmt.Sprintf("lru: dont_evict_time=%v, capacity_upd_time=%v, batch_size=%d", c.DontEvictTime, c.CapacityUpdTime, c.BatchSize)
}

// LRU is disabled by default
func (c *LRUConf) Validate() error {
	debug.Assert(capUpdTimeDflt >= capUpdTimeMin && dontEvictTimeDflt >= dontEvictTimeMin)
	debug.Assert(GCBatchSizeDflt >= GCBatchSizeMin && GCBatchSizeDflt <= GCBatchSizeMax)

	if c.CapacityUpdTime == 0 {
		c.CapacityUpdTime = cos.Duration(capUpdTimeDflt)
	} else if c.CapacityUpdTime.D() < capUpdTimeMin {
		return fmt.Errorf("invalid %+v (expecting: lru.capacity_upd_time >= %v)", c, capUpdTimeMin)
	}
	if c.DontEvictTime == 0 {
		c.DontEvictTime = cos.Duration(dontEvictTimeDflt)
	} else if c.DontEvictTime.D() < dontEvictTimeMin {
		return fmt.Errorf("invalid %+v (expecting: lru.dont_evict_time >= %v)", c, dontEvictTimeMin)
	}
	if c.BatchSize == 0 {
		c.BatchSize = GCBatchSizeDflt
	} else if n := c.BatchSize; n < GCBatchSizeMin || n > GCBatchSizeMax {
		return fmt.Errorf("invalid lru.batch_size=%d (expecting range [%d - %d])", n, GCBatchSizeMin, GCBatchSizeMax)
	}
	return nil
}

func (c *LRUConf) ValidateAsProps(...any) error { return c.Validate() }

///////////////
// CksumConf //
///////////////

const cksumTypeDflt = cos.ChecksumCesXxh

func (c *CksumConf) Validate() (err error) {
	if c.Type == "" {
		c.Type = cksumTypeDflt
	}
	return cos.ValidateCksumType(c.Type)
}

// NOTE: not delegating to Validate() above:
// at the cluster level an empty `type` denotes an unset section and hydrates to
// the system default; as a bucket-level override, the same empty value is a user error
func (c *CksumConf) ValidateAsProps(...any) error {
	return cos.ValidateCksumType(c.Type)
}

func (c *CksumConf) String() string {
	if c.Type == cos.ChecksumNone {
		return confDisabled
	}

	toValidate := make([]string, 0)
	add := func(val bool, name string) {
		if val {
			toValidate = append(toValidate, name)
		}
	}
	add(c.ValidateColdGet, "ColdGET")
	add(c.ValidateWarmGet, "WarmGET")
	add(c.ValidateObjMove, "ObjectMove")
	add(c.EnableReadRange, "ReadRange")

	toValidateStr := "Nothing"
	if len(toValidate) > 0 {
		toValidateStr = strings.Join(toValidate, ",")
	}

	return fmt.Sprintf("Type: %s | Validate: %s", c.Type, toValidateStr)
}

/////////////////
// VersionConf //
/////////////////

func (c *VersionConf) Validate() error {
	if !c.Enabled && c.ValidateWarmGet {
		return errors.New("versioning.validate_warm_get requires versioning to be enabled")
	}
	return nil
}

func (c *VersionConf) String() string {
	if !c.Enabled {
		return confDisabled
	}

	text := "Enabled | Validate on WarmGET: "
	if c.ValidateWarmGet {
		text += "yes"
	} else {
		text += "no"
	}

	return text
}

////////////////
// MirrorConf //
////////////////

const (
	mirrorCopiesDflt = 2
)

func (c *MirrorConf) Validate() error {
	if c.Copies == 0 {
		c.Copies = mirrorCopiesDflt
	} else if c.Copies < 2 || c.Copies > 32 {
		return fmt.Errorf("invalid mirror.copies: %d (expected value in range [2, 32] or zero for default)", c.Copies)
	}
	if c.Burst == 0 {
		c.Burst = XactBurstDflt
	} else if c.Burst < 0 {
		return fmt.Errorf("invalid mirror.burst_buffer: %v (expected a positive integer or zero for default)", c.Burst)
	}
	return nil
}

func (c *MirrorConf) ValidateAsProps(...any) error {
	if !c.Enabled {
		return nil
	}
	return c.Validate()
}

func (c *MirrorConf) String() string {
	if !c.Enabled {
		return confDisabled
	}

	return fmt.Sprintf("%d copies", c.Copies)
}

////////////
// ECConf //
////////////

const (
	ObjSizeToAlwaysReplicate = -1 // (that's when we have monolithic objects; see `ObjSizeLimit` comment above)

	ecObjSizeLimitDflt = 256 * cos.KiB
	ecDataSlicesDflt   = 2
	ecParitySlicesDflt = 2

	MinSliceCount = 1
	MaxSliceCount = 32
)

func (c *ECConf) Validate() error {
	// An empty section means production defaults. In a populated section,
	// ObjSizeLimit == 0 retains its documented meaning: EC every object.
	if *c == (ECConf{}) {
		c.ObjSizeLimit = ecObjSizeLimitDflt
	}

	if c.ObjSizeLimit < 0 && c.ObjSizeLimit != ObjSizeToAlwaysReplicate {
		return fmt.Errorf("invalid ec.objsize_limit: %d (expecting an integer greater than or equal to -1)", c.ObjSizeLimit)
	}
	if c.DataSlices == 0 {
		c.DataSlices = ecDataSlicesDflt
	} else if c.DataSlices < MinSliceCount || c.DataSlices > MaxSliceCount {
		return fmt.Errorf("invalid ec.data_slices: %d (expected value in range [%d, %d])", c.DataSlices, MinSliceCount, MaxSliceCount)
	}
	if c.ParitySlices == 0 {
		c.ParitySlices = ecParitySlicesDflt
	} else if c.ParitySlices < MinSliceCount || c.ParitySlices > MaxSliceCount {
		return fmt.Errorf("invalid ec.parity_slices: %d (expected value in range [%d, %d])", c.ParitySlices, MinSliceCount, MaxSliceCount)
	}

	return c.XactConf.Validate()
}

func (c *ECConf) ValidateAsProps(arg ...any) error {
	if !c.Enabled {
		return nil
	}
	if err := c.Validate(); err != nil {
		return err
	}
	targetCnt, ok := arg[0].(int)
	debug.Assert(ok)
	required := c.numRequiredTargets()
	if required <= targetCnt {
		return nil
	}

	s := fmt.Sprintf("EC configuration (D = %d, P = %d) requires at least %d targets (have %d)",
		c.DataSlices, c.ParitySlices, required, targetCnt)
	return NewErrNotEnoughTargets(s)
}

func (c *ECConf) String() string {
	if !c.Enabled {
		return confDisabled
	}
	objSizeLimit := c.ObjSizeLimit
	if objSizeLimit == ObjSizeToAlwaysReplicate {
		return fmt.Sprintf("no EC - always producing %d total replicas", c.ParitySlices+1)
	}
	return fmt.Sprintf("%d:%d (objsize limit %s)", c.DataSlices, c.ParitySlices, cos.IEC(objSizeLimit, 0))
}

func (c *ECConf) numRequiredTargets() int {
	if c.ObjSizeLimit == ObjSizeToAlwaysReplicate {
		return c.ParitySlices + 1
	}
	// (data slices + parity slices + 1 target for the _main_ replica)
	return c.DataSlices + c.ParitySlices + 1
}

func (c *ECConf) RequiredRestoreTargets() int {
	return c.DataSlices
}

////////////////
// ChunksConf //
////////////////

const (
	MaxMonolithicSize    = cos.TiB
	minMaxMonolithicSize = cos.GiB

	ChunkSizeMin  = 32 * cos.KiB
	ChunkSizeDflt = cos.GiB
	ChunkSizeMax  = 5 * cos.GiB

	checkpointEveryMax = 1024

	// parallel cold GET: readers per GET (see ChunksConf.ColdReaders)
	ColdReadersDflt = 4
	ColdReadersMax  = 32
)

const (
	chunksmms = "chunks.max_monolithic_size"
	chunksosl = "chunks.objsize_limit"
)

func (c *ChunksConf) AutoEnabled() bool { return c.ObjSizeLimit > 0 }

// return the configured number of cold readers, or the default
func (c *ChunksConf) NumColdReaders() int {
	if c.ColdReaders > 0 {
		return c.ColdReaders
	}
	return ColdReadersDflt
}

// compare effective chunking layouts: chunking threshold and chunk size
func (c *ChunksConf) EqualLayout(other *ChunksConf) bool {
	return c.ChunkedFrom() == other.ChunkedFrom() && c.ChunkSize == other.ChunkSize
}

// return the chunking threshold: the smallest object size stored as chunked
func (c *ChunksConf) ChunkedFrom() int64 {
	if c.AutoEnabled() {
		return int64(c.ObjSizeLimit)
	}
	return int64(c.MaxMonolithicSize) + 1
}

// return true when the (new) config requires chunking objects that the previous one stored monolithically;
// (note: raising the threshold or changing chunk size alone does not)
func (c *ChunksConf) NeedsRechunk(prev *ChunksConf) bool {
	return c.ChunkedFrom() < prev.ChunkedFrom()
}

// return the configured chunk size when the object must be chunked, zero otherwise
func (c *ChunksConf) ChunkSizeFor(size int64) int64 {
	if size > int64(c.MaxMonolithicSize) || c.AutoEnabled() && size >= int64(c.ObjSizeLimit) {
		return int64(c.ChunkSize)
	}
	return 0
}

func (c *ChunksConf) Validate() error {
	switch {
	case c.MaxMonolithicSize < 0:
		return fmt.Errorf("invalid %s: %d (expecting a non-negative integer)", chunksmms, c.MaxMonolithicSize)
	case c.MaxMonolithicSize == 0:
		c.MaxMonolithicSize = MaxMonolithicSize
	default:
		if (c.MaxMonolithicSize < minMaxMonolithicSize && !Rom.TestingEnv()) ||
			c.MaxMonolithicSize > MaxMonolithicSize {
			return fmt.Errorf("invalid %s: %d (%s) - must be in range [%s, %s]",
				chunksmms, c.MaxMonolithicSize, c.MaxMonolithicSize,
				cos.IEC(minMaxMonolithicSize, 0), cos.IEC(MaxMonolithicSize, 0))
		}
	}

	switch {
	case c.ObjSizeLimit < 0:
		return fmt.Errorf("invalid %s %d (expecting a non-negative integer)", chunksosl, c.ObjSizeLimit)
	case c.ObjSizeLimit > c.MaxMonolithicSize:
		return fmt.Errorf("invalid %s %d (%s) - cannot be greater than %s %d (%s)",
			chunksosl, c.ObjSizeLimit, c.ObjSizeLimit, chunksmms, c.MaxMonolithicSize, c.MaxMonolithicSize)
	}

	// ChunkSize is always normalized
	if c.ChunkSize == 0 {
		c.ChunkSize = ChunkSizeDflt
	} else if c.ChunkSize < ChunkSizeMin || c.ChunkSize > ChunkSizeMax {
		return fmt.Errorf("expecting chunks.chunk_size in the range [%s, %s], got %d (%s)",
			cos.IEC(ChunkSizeMin, 0), cos.IEC(ChunkSizeMax, 0), c.ChunkSize, c.ChunkSize)
	}

	if c.ColdReaders < 0 || c.ColdReaders > ColdReadersMax {
		return fmt.Errorf("chunks.cold_readers must be an integer in the range [0, %d] (got %d)", ColdReadersMax, c.ColdReaders)
	}

	// validate regardless of auto-chunking: MPU checkpoints its partial manifest either way (#a)
	if c.CheckpointEvery < 0 || c.CheckpointEvery > checkpointEveryMax {
		if c.AutoEnabled() {
			return fmt.Errorf("chunks.checkpoint_every must be an integer in the range [0, %d] (got %d)",
				checkpointEveryMax, c.CheckpointEvery)
		}
		// (silently) fix values that could be accepted (#a)
		c.CheckpointEvery = cos.ClampInt(c.CheckpointEvery, 0, checkpointEveryMax)
	}
	return nil
}

func (c *ChunksConf) ValidateAsProps(...any) error {
	return c.Validate()
}

func (c *ChunksConf) String() string {
	if !c.AutoEnabled() {
		return "auto-chunking disabled"
	}
	var checkpoint string
	switch c.CheckpointEvery {
	case 0:
		checkpoint = "checkpoint: never"
	case 1:
		checkpoint = "checkpoint: every chunk"
	default:
		checkpoint = fmt.Sprintf("checkpoint: every %d chunks", c.CheckpointEvery)
	}

	s := fmt.Sprintf("chunk-size: %s; %s; objsize-limit: %s", c.ChunkSize.String(), checkpoint, c.ObjSizeLimit.String())
	if c.ColdReaders != 0 {
		s += fmt.Sprintf("; cold-readers: %d", c.ColdReaders)
	}
	if c.Flags != 0 {
		s += fmt.Sprintf("; flags: 0x%x", c.Flags)
	}
	return s
}

/////////////////////
// WritePolicyConf //
/////////////////////

func (c *WritePolicyConf) Validate() (err error) {
	// zero value denotes the default immediate policy
	if c.Data == "" {
		c.Data = apc.WriteImmediate
	}
	if c.MD == "" {
		c.MD = apc.WriteImmediate
	}
	err = c.Data.Validate()
	if err == nil {
		if !c.Data.IsImmediate() {
			return fmt.Errorf("invalid write policy for data: %q not implemented yet", c.Data)
		}
		err = c.MD.Validate()
	}
	return
}

func (c *WritePolicyConf) ValidateAsProps(...any) error { return c.Validate() }

///////////////////
// KeepaliveConf //
///////////////////

const kaName = "heartbeat" // the one and only tracker

// number of keepalive retries
// see palive.retry in re "total number of failures prior to removing"
const (
	kaNumRetriesDflt = 3
	kaNumRetriesMin  = 1
	kaNumRetriesMax  = 10
)

// Deprecated: multiplier on timeout.cplane_operation - see KeepaliveRetryDuration.
const (
	kaRetryFactorDflt = 4
	kaRetryFactorMax  = 10
)

// interval bounds and the (interval * factor) detection window
const (
	kaliveIvalDflt = 10 * time.Second
	kaliveIvalMin  = 1 * time.Second
	kaliveIvalMax  = 1 * time.Minute

	kaliveFactorDflt = 3
	kaliveFactorMax  = 10

	kaliveToutMax = 2 * time.Minute
)

// for cross-section validation (keepalivetracker.*.interval >= timeout.max_keepalive)
// see ais/prxclu _checkKalive
func (c *KeepaliveConf) Validate() error {
	if err := c.Proxy.validate("proxy"); err != nil {
		return err
	}
	if err := c.Target.validate("target"); err != nil {
		return err
	}
	if c.NumRetries == 0 {
		c.NumRetries = kaNumRetriesDflt
	} else if c.NumRetries < kaNumRetriesMin || c.NumRetries > kaNumRetriesMax {
		return fmt.Errorf("invalid keepalivetracker.num_retries %d (expecting range [%d, %d] or zero for default)",
			c.NumRetries, kaNumRetriesMin, kaNumRetriesMax)
	}
	if c.RetryFactor == 0 {
		c.RetryFactor = kaRetryFactorDflt
	} else if c.RetryFactor > kaRetryFactorMax {
		return fmt.Errorf("invalid keepalivetracker.retry_factor %d (expecting range [1, %d] or zero for default)",
			c.RetryFactor, kaRetryFactorMax)
	}
	return nil
}

// How long to sleep before re-probing a node that failed to respond.
//
// The result is capped at `timeout.max_keepalive + 1s`. With the stock 2s/5s
// timeouts, retry factors 1, 2, and >= 3 produce 2s, 4s, and 6s respectively.
// Thus smaller values remain observable, while the upper range is saturated.
func KeepaliveRetryDuration(c *Config) time.Duration {
	d := c.Timeout.CplaneOperation.D() * time.Duration(c.Keepalive.RetryFactor)
	return min(d, c.Timeout.MaxKeepalive.D()+time.Second)
}

// `tag` is "proxy" | "target" - the two (and only two) trackers
func (c *KeepaliveTrackerConf) validate(tag string) error {
	if c.Name == "" {
		c.Name = kaName
	} else if c.Name != kaName {
		return fmt.Errorf("invalid keepalivetracker.%s.name %q (expecting %q)", tag, c.Name, kaName)
	}
	if c.Interval == 0 {
		c.Interval = cos.Duration(kaliveIvalDflt)
	} else if j := c.Interval.D(); j < kaliveIvalMin || j > kaliveIvalMax {
		return fmt.Errorf("invalid keepalivetracker.%s.interval=%s (expected range [%v, %v] or zero for default)",
			tag, c.Interval, kaliveIvalMin, kaliveIvalMax)
	}
	if c.Factor == 0 {
		c.Factor = kaliveFactorDflt
	} else if c.Factor > kaliveFactorMax {
		return fmt.Errorf("invalid keepalivetracker.%s.factor=%d (expected range [1, %d] or zero for default)",
			tag, c.Factor, kaliveFactorMax)
	}
	if kwin := c.Interval.D() * time.Duration(c.Factor); kwin > kaliveToutMax {
		return fmt.Errorf("invalid keepalivetracker.%s: detection window=%v (interval * factor) exceeds %v",
			tag, kwin, kaliveToutMax)
	}
	return nil
}

/////////////
// NetConf and NetConf.HTTPConf
/////////////

const SndRcvBufAuto = -1

// kernel connection buffer sizing (via setsockopt)
func (c *L4Conf) BufSize() int {
	switch c.SndRcvBufSize {
	case SndRcvBufAuto:
		return 0 // kernel auto-tuning
	case 0:
		return DefaultSndRcvBufferSize // 128K
	default:
		return c.SndRcvBufSize
	}
}

func (c *NetConf) Validate() (err error) {
	if c.L4.Proto != "tcp" {
		return fmt.Errorf("l4.proto %q is not recognized (expecting %s)", c.L4.Proto, "tcp")
	}
	if size := c.L4.SndRcvBufSize; size < SndRcvBufAuto {
		return fmt.Errorf("invalid l4.sndrcv_buf_size %d (expecting %d for OS defaults and autotuning, 0 for AIS default, or a positive size)",
			size, SndRcvBufAuto)
	}
	c.HTTP.Proto = "http" // not validating: read-only, and can take only two values
	if c.HTTP.UseHTTPS {
		c.HTTP.Proto = "https"
	}
	return nil
}

// see also:
// - docs/idle_connections.md
// - DefaultMaxIdle* in cmn/client
// - `listen` in ais/htcommon
const (
	dfltMaxIdleConns   = 4096
	dfltMaxIdlePerHost = 128

	DfltMaxIdleTimeout = 30 * time.Second
)

func (c *HTTPConf) Validate() error {
	if c.ServerNameTLS != "" {
		return fmt.Errorf("invalid domain_tls %q: expecting empty (domain names/SANs should be set in X.509 cert)", c.ServerNameTLS)
	}
	if c.AltDNSName != "" {
		if err := validateDNSName(c.AltDNSName); err != nil {
			return fmt.Errorf("invalid alt_tls_dns_name %q: %v", c.AltDNSName, err)
		}
	}

	// note: NewClient(TransportArgs{}) defaults to: DefaultIdleConnTimeout (6s)
	if d := c.IdleConnTimeout.D(); d == 0 {
		c.IdleConnTimeout = cos.Duration(DefaultIdleConnTimeout)
	} else if d < 0 || d > DfltMaxIdleTimeout {
		return fmt.Errorf("invalid idle_conn_time %v (expecting a positive value below max = %v, or 0 for system default %v)", d, DfltMaxIdleTimeout, DefaultIdleConnTimeout)
	}
	if d := c.BackendIdleConnTimeout.D(); d == 0 {
		c.BackendIdleConnTimeout = cos.Duration(DefaultIdleConnTimeout)
	} else if d < 0 {
		return fmt.Errorf("invalid backend_idle_conn_time %v (expecting a positive value or 0 for system default %v)", d, DefaultIdleConnTimeout)
	}

	if n := c.MaxIdleConns; n < 0 || n > dfltMaxIdleConns {
		return fmt.Errorf("invalid idle_conns %d (expecting range [0 - %d])", n, dfltMaxIdleConns)
	}
	if n := min(c.MaxIdleConns, dfltMaxIdlePerHost); c.MaxIdleConnsPerHost != 0 && c.MaxIdleConnsPerHost > n {
		return fmt.Errorf("invalid idle_conns_per_host: %d (expecting range [0 - %d])", c.MaxIdleConnsPerHost, n)
	}

	// must be done before TLSConf.Validate (below)
	if c.UseHTTPS {
		const hint = " (set server_crt and server_key first, then enable use_https)"
		if c.Certificate == "" {
			return errors.New("net.http.server_crt required when use_https=true" + hint)
		}
		if c.CertKey == "" {
			return errors.New("net.http.server_key required when use_https=true" + hint)
		}
	}
	if err := c.TLSConf.Validate("net.http"); err != nil {
		return err
	}

	if c.Pub == nil {
		return nil
	}

	// pub TLS overrides: all-or-nothing section; when disabled, no stray settings
	if c.Pub.Certificate == "" && c.Pub.CertKey == "" {
		if c.Pub.ClientCA != "" || c.Pub.ClientAuthTLS != 0 {
			return errors.New("net.http.pub: client_ca_tls and/or client_auth_tls require pub server_crt and server_key")
		}
		return nil
	}
	return c.Pub.Validate("net.http.pub")
}

// used intra-clients; see related: EnvToTLS()
func (c *HTTPConf) ToTLS() TLSArgs {
	return TLSArgs{
		Certificate: c.Certificate,
		Key:         c.CertKey,
		ClientCA:    c.ClientCA,
		SkipVerify:  c.SkipVerifyCrt,
	}
}

// same as ToTLS, plus alt_tls_dns_name
// - use only for node-to-node dials that may target a node's public URL
func (c *HTTPConf) ToTLSAlt() TLSArgs {
	sargs := c.ToTLS()
	sargs.AltDNSName = c.AltDNSName
	return sargs
}

// lowercase RFC 1123 subdomain: dot-separated labels of [a-z0-9-],
// each 1..63 long, not starting or ending with '-'; 253 max total
func validateDNSName(name string) error {
	if len(name) > 253 {
		return errors.New("must be no more than 253 characters")
	}
	for label := range strings.SplitSeq(name, ".") {
		if l := len(label); l == 0 || l > 63 {
			return errors.New("each label must be 1 to 63 characters long")
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return errors.New("labels must start and end with an alphanumeric character")
		}
		for i := range len(label) {
			c := label[i]
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
				return fmt.Errorf("invalid character %q (expecting lowercase alphanumeric, '-', or '.')", c)
			}
		}
	}
	return nil
}

/////////////
// TLSConf //
/////////////

func (c *TLSConf) Enabled() bool {
	return c != nil && c.Certificate != "" && c.CertKey != ""
}

func (c *TLSConf) Validate(tag string) error {
	if (c.Certificate == "") != (c.CertKey == "") {
		return fmt.Errorf("%s: both server_crt and server_key must be set (or neither)", tag)
	}
	if c.ClientAuthTLS < int(tls.NoClientCert) || c.ClientAuthTLS > int(tls.RequireAndVerifyClientCert) {
		return fmt.Errorf("%s: invalid client_auth_tls %d (expecting range [0 - %d])",
			tag, c.ClientAuthTLS, tls.RequireAndVerifyClientCert)
	}
	if tls.ClientAuthType(c.ClientAuthTLS) >= tls.VerifyClientCertIfGiven && c.ClientCA == "" {
		return fmt.Errorf("%s: client_ca_tls required when client_auth_tls >= %d (got %d)",
			tag, int(tls.VerifyClientCertIfGiven), c.ClientAuthTLS)
	}
	return nil
}

//////////////
// FSHCConf //
//////////////

const (
	// for test_files, error_limit, and io_err_limit the system default _is_ the
	// minimum - there's no headroom below it
	fshcTestFilesMin  = 4
	fshcTestFilesDflt = fshcTestFilesMin

	fshcHardErrsMin  = 2
	fshcHardErrsDflt = fshcHardErrsMin

	ioErrsMin  = 10
	ioErrsDflt = ioErrsMin

	ioErrTimeMin  = 10 * time.Second
	ioErrTimeDflt = ioErrTimeMin
	ioErrTimeMax  = time.Minute
)

// FSHC is enabled by default
// (compare w/ RebalanceConf.Validate)
func (c *FSHCConf) Validate() error {
	if *c == (FSHCConf{}) {
		c.Enabled = true
	}

	if c.TestFileCount == 0 {
		c.TestFileCount = fshcTestFilesDflt
	} else if c.TestFileCount < fshcTestFilesMin {
		return fmt.Errorf("invalid fshc.test_files %d (expecting >= %d)", c.TestFileCount, fshcTestFilesMin)
	}
	if c.HardErrs == 0 {
		c.HardErrs = fshcHardErrsDflt
	} else if c.HardErrs < fshcHardErrsMin {
		return fmt.Errorf("invalid fshc.error_limit %d (expecting >= %d)", c.HardErrs, fshcHardErrsMin)
	}
	if c.IOErrs == 0 {
		c.IOErrs = ioErrsDflt
	} else if c.IOErrs < ioErrsMin {
		return fmt.Errorf("invalid fshc.io_err_limit %d (expecting >= %d)", c.IOErrs, ioErrsMin)
	}
	if c.IOErrTime == 0 {
		c.IOErrTime = cos.Duration(ioErrTimeDflt)
	} else if j := c.IOErrTime.D(); j < ioErrTimeMin || j > ioErrTimeMax {
		return fmt.Errorf("invalid fshc.io_err_time %v (expecting range [%v, %v])", j, ioErrTimeMin, ioErrTimeMax)
	}
	return nil
}

//////////////
// AuthConf //
//////////////

// [backward compatibility] to support pre-5.0 => 5.0 upgrades; includes the following 4 methods:
// * AuthConf.UnmarshalJSON
// * AuthConfToSet.UnmarshalJSON (e.g., 4.x Operator during rolling upgrade)
// * IntraClusterConf.UnmarshalJSON
// * IntraClusterConfToSet.UnmarshalJSON (ditto)
// See related: _fromLegacyConfName()
// TODO: remove in 5.2 or later

func (c *AuthConf) UnmarshalJSON(b []byte) error {
	type alias AuthConf

	aux := &struct {
		ClientAuthRequired *bool             `json:"client_auth_required,omitempty"`
		LegacyEnabled      *bool             `json:"enabled,omitempty"`
		LegacyCSK          *IntraClusterConf `json:"cluster_key,omitempty"`
		*alias
	}{
		alias: (*alias)(c),
	}
	if err := json.Unmarshal(b, aux); err != nil {
		return err
	}
	if aux.ClientAuthRequired != nil {
		c.ClientAuthRequired = *aux.ClientAuthRequired
	} else if aux.LegacyEnabled != nil {
		c.ClientAuthRequired = *aux.LegacyEnabled
	}
	if aux.LegacyCSK != nil && c.IntraCluster == nil {
		c.IntraCluster = aux.LegacyCSK
	}
	return nil
}

func (c *AuthConfToSet) UnmarshalJSON(b []byte) error {
	type alias AuthConfToSet

	aux := &struct {
		ClientAuthRequired *bool                  `json:"client_auth_required,omitempty"`
		LegacyEnabled      *bool                  `json:"enabled,omitempty"`
		LegacyCSK          *IntraClusterConfToSet `json:"cluster_key,omitempty"`
		*alias
	}{
		alias: (*alias)(c),
	}
	if err := json.Unmarshal(b, aux); err != nil {
		return err
	}
	if aux.ClientAuthRequired != nil {
		c.ClientAuthRequired = aux.ClientAuthRequired
	} else if aux.LegacyEnabled != nil {
		c.ClientAuthRequired = aux.LegacyEnabled
	}
	if aux.LegacyCSK != nil && c.IntraCluster == nil {
		c.IntraCluster = aux.LegacyCSK
	}
	return nil
}

func (c *IntraClusterConf) UnmarshalJSON(b []byte) error {
	type alias IntraClusterConf

	aux := &struct {
		RequestAuth   *bool `json:"request_auth,omitempty"`
		LegacyEnabled *bool `json:"enabled,omitempty"`
		*alias
	}{alias: (*alias)(c)}
	if err := json.Unmarshal(b, aux); err != nil {
		return err
	}
	if aux.RequestAuth != nil {
		c.RequestAuth = *aux.RequestAuth
	} else if aux.LegacyEnabled != nil {
		c.RequestAuth = *aux.LegacyEnabled
	}
	return nil
}

func (c *IntraClusterConfToSet) UnmarshalJSON(b []byte) error {
	type alias IntraClusterConfToSet

	aux := &struct {
		RequestAuth   *bool `json:"request_auth,omitempty"`
		LegacyEnabled *bool `json:"enabled,omitempty"`
		*alias
	}{alias: (*alias)(c)}
	if err := json.Unmarshal(b, aux); err != nil {
		return err
	}
	if aux.RequestAuth != nil {
		c.RequestAuth = aux.RequestAuth
	} else if aux.LegacyEnabled != nil {
		c.RequestAuth = aux.LegacyEnabled
	}
	return nil
}

// note: not cloning Auth.RequiredClaims.Aud etc. slices (low risk)
func (c *AuthConf) CopyTo(dst *AuthConf) {
	if c.Signature != nil {
		v := *c.Signature
		dst.Signature = &v
	}
	if c.OIDC != nil {
		v := *c.OIDC
		dst.OIDC = &v
	}
	if c.RequiredClaims != nil {
		v := *c.RequiredClaims
		dst.RequiredClaims = &v
	}
	if c.IntraCluster != nil {
		v := *c.IntraCluster
		dst.IntraCluster = &v
	}
}

func (c *AuthConf) IntraRequestAuthConfigured() bool {
	return c.IntraCluster != nil && c.IntraCluster.RequestAuth
}

// "" implies node-join authentication is not configured; the path is local to
// each node and is therefore validated at node startup, not on config update
func (c *AuthConf) NodeJoinSecretPath() string {
	if c.IntraCluster == nil {
		return ""
	}
	return c.IntraCluster.NodeJoinSecretPath
}

// max age and clock skew of signed timestamps: node-join proofs and signed intra-cluster requests;
// nil-safe for the same reason as above - `intra_cluster` is optional and normalizes to nil when omitted
func (c *AuthConf) NonceWindow() time.Duration {
	if c.IntraCluster == nil || c.IntraCluster.NonceWindow == 0 {
		return dfltNonceWindow
	}
	return c.IntraCluster.NonceWindow.D()
}

// Starting with v5.0, RequiresProxyMediation reports whether unmarked requests arriving
// directly on a target's public listener must be rejected. It returns true when either
// client authentication or intra-cluster request signing is configured.
//
// This narrows the scope of an unsafe legacy capability; it is not data-plane
// authentication. client_auth_required and intra_cluster.request_auth protect distinct
// boundaries, neither implies the other, and all four combinations are valid.
//
// Note that auth.intra_cluster.node_join_secret_path is deliberately NOT part of this.
func (c *AuthConf) RequiresProxyMediation() bool {
	return c.ClientAuthRequired || c.IntraRequestAuthConfigured()
}

func (c *AuthConf) Validate() error {
	// First validate sub-configs if defined
	if c.Signature != nil {
		if err := c.Signature.validate(); err != nil {
			return err
		}
	}
	if c.OIDC != nil {
		if err := c.OIDC.validate(); err != nil {
			return err
		}
	}
	// Method determines how the key is parsed, so use it to determine if static signature is to be used
	sigConfigured := c.Signature != nil && c.Signature.Method != ""
	// Only consider OIDC configured if it has allowed issuer URLs, validated above
	oidcConfigured := c.OIDC != nil && c.OIDC.AllowedIssConfigured()
	if c.ClientAuthRequired && !sigConfigured && !oidcConfigured {
		return errors.New("invalid auth config: must provide one of signature or OIDC config when client authentication is required")
	}
	if sigConfigured && oidcConfigured {
		return errors.New("invalid auth config: only one of signature or OIDC config should be provided")
	}
	if c.IntraCluster != nil {
		return c.IntraCluster.validate()
	}
	return nil
}

const censoredVal = "**********"

func (Censored) String() string   { return censoredVal }
func (Censored) GoString() string { return "Censored(*)" }

func (c *AuthConf) PublicClone() (out AuthConf) {
	out = *c
	// only hide shared secret, not public key
	if out.Signature != nil && !out.Signature.IsRSA() {
		sig := *out.Signature
		sig.Key = censoredVal
		out.Signature = &sig
	}
	return out
}

///////////////////////
// AuthSignatureConf //
///////////////////////

var (
	hmacNames = []string{"HMAC", "HS256", "HS384", "HS512"}
	rsaNames  = []string{"RSA", "RS256", "RS384", "RS512"}
)

func (c *AuthSignatureConf) validate() error {
	if c.Key != "" && c.Method == "" {
		return errors.New("invalid auth signature config, method is required if key provided")
	}
	if !c.IsHMAC() && !c.IsRSA() && c.Method != "" {
		return fmt.Errorf("invalid auth signature config, provided method %q must be one of: %q", c.Method, c.ValidMethods())
	}
	return nil
}

func (*AuthSignatureConf) ValidMethods() string {
	return strings.Join(slices.Concat(hmacNames, rsaNames), ",")
}

func (c *AuthSignatureConf) IsHMAC() bool {
	return slices.Contains(hmacNames, strings.ToUpper(c.Method))
}

func (c *AuthSignatureConf) IsRSA() bool {
	return slices.Contains(rsaNames, strings.ToUpper(c.Method))
}

//////////////
// OIDCConf //
//////////////

func (c *OIDCConf) AllowedIssConfigured() bool {
	return len(c.AllowedIssuers) > 0
}

func (c *OIDCConf) validate() error {
	for _, iss := range c.AllowedIssuers {
		err := ValidateIssuerURL(iss)
		if err != nil {
			return fmt.Errorf("failed to parse allowed issuer URL in auth OIDC config: %v", err)
		}
	}
	if c.JWKSCacheConf != nil {
		err := c.JWKSCacheConf.validate()
		if err != nil {
			return fmt.Errorf("failed to validate OIDC JWKS cache config: %v", err)
		}
	}
	return nil
}

func (c *OIDCConf) GetAllowedIssSet() map[string]struct{} {
	allowSet := make(map[string]struct{}, len(c.AllowedIssuers))
	for _, v := range c.AllowedIssuers {
		allowSet[v] = struct{}{}
	}
	return allowSet
}

func (c *JWKSCacheConf) validate() error {
	if c.MinBackgroundRefresh != 0 && c.MinBackgroundRefresh < cos.Duration(5*time.Minute) {
		return fmt.Errorf("invalid jwks_cache.min_background_refresh %v (must be at least 5m)", c.MinBackgroundRefresh)
	}
	if c.MinRotationRefresh != 0 && c.MinRotationRefresh < cos.Duration(time.Second) {
		return fmt.Errorf("invalid jwks_cache.min_rotation_refresh %v (must be at least 1s)", c.MinRotationRefresh)
	}
	return nil
}

// ValidateIssuerURL Parse and validate key issuer URLs used for JWKS discovery and fetching
func ValidateIssuerURL(urlString string) error {
	parsedURL, err := url.Parse(urlString)
	if err != nil {
		return fmt.Errorf("invalid URL %s: %w", urlString, err)
	}

	if parsedURL.Scheme != "https" {
		return fmt.Errorf("must use HTTPS: %s", urlString)
	}

	if parsedURL.Host == "" {
		return fmt.Errorf("must have a host: %s", urlString)
	}

	return nil
}

//////////////////////
// IntraClusterConf: intra-cluster communication security
//////////////////////

const (
	dfltIntraClusterTTL = 0 // never expire
	minIntraClusterTTL  = time.Hour

	dfltNonceWindow   = time.Minute
	minNonceWindow    = time.Second
	dfltRotationGrace = time.Minute

	maxNonceWindow   = 10 * time.Minute
	maxRotationGrace = time.Hour
)

// nonce window of signed intra-cluster requests: configured, no less than max(cplane-operation/2, minNonceWindow)
// (cross-section: clamped here rather than rejected by validation)
func SignNonceWindow(c *Config) time.Duration {
	lo := max(c.Timeout.CplaneOperation.D()>>1, minNonceWindow)
	return max(c.Auth.NonceWindow(), lo)
}

func (c *IntraClusterConf) validate() error {
	if c.RequestAuth {
		return c.validateRequestAuth()
	}
	if c.NodeJoinSecretPath != "" {
		return c.validateNonceWindow()
	}
	return nil
}

func (c *IntraClusterConf) validateRequestAuth() error {
	// TTL: deprecated and ignored (v5.3); still validated - older nodes in a mixed-version cluster do
	if d := c.TTL.D(); d != dfltIntraClusterTTL {
		nlog.Warningln("auth.intra_cluster.ttl is deprecated and ignored (signatures expire per auth.intra_cluster.nonce_window)")
		if d < 0 {
			return fmt.Errorf("invalid intra_cluster.ttl %v (expecting >= 0)", d)
		}
		if d < minIntraClusterTTL {
			return fmt.Errorf("invalid intra_cluster.ttl %v (expecting >= %v)", d, minIntraClusterTTL)
		}
	}
	if err := c.validateNonceWindow(); err != nil {
		return err
	}
	if c.RotationGrace == 0 {
		c.RotationGrace = cos.Duration(dfltRotationGrace)
	}
	if rg := c.RotationGrace.D(); rg <= 0 || rg > maxRotationGrace {
		return fmt.Errorf("invalid intra_cluster.rotation_grace %v (expecting > 0 and <= %v)", rg, maxRotationGrace)
	}

	return nil
}

func (c *IntraClusterConf) validateNonceWindow() error {
	if c.NonceWindow == 0 {
		c.NonceWindow = cos.Duration(dfltNonceWindow)
	}
	if nw := c.NonceWindow.D(); nw <= 0 || nw > maxNonceWindow {
		return fmt.Errorf("invalid intra_cluster.nonce_window %v (expecting > 0 and <= %v)", nw, maxNonceWindow)
	}
	return nil
}

/////////////
// LsoConf //
/////////////

const (
	lsoSbundleMultDflt = 1  // control-plane-ish: one stream per destination
	lsoBurstDflt       = 32 // was xact/xs/lso.go remtPageChSize (16); raised to xactBurstMin

	lsoWalkBufDflt = 128 // TODO remove xact/xs/lso.go pageChSize
	lsoWalkBufMin  = 16
	lsoWalkBufMax  = 4096

	lsoIdleDflt = 20 * time.Second // TODO: remove/replace timeout.max_host_busy
	lsoIdleMin  = 5 * time.Second
	lsoIdleMax  = 10 * time.Minute

	lsoQuiesceDflt = 5 * time.Second // TODO: remove timeout.max_keepalive
	lsoQuiesceMin  = 2 * time.Second
	lsoQuiesceMax  = time.Minute
)

func (c *LsoConf) Validate() error {
	debug.Assert(lsoQuiesceDflt < lsoIdleDflt)

	c.SbundleMult = cos.NonZero(c.SbundleMult, lsoSbundleMultDflt)
	c.Burst = cos.NonZero(c.Burst, lsoBurstDflt)

	if err := c.XactConf.Validate(); err != nil { // note: calling explicitly and _after_ c.SbundleMult
		return err
	}
	if c.WalkBuffer == 0 {
		c.WalkBuffer = lsoWalkBufDflt
	} else if c.WalkBuffer < lsoWalkBufMin || c.WalkBuffer > lsoWalkBufMax {
		return fmt.Errorf("invalid lso.walk_buffer=%d (expecting 0 for default, or range [%d, %d])",
			c.WalkBuffer, lsoWalkBufMin, lsoWalkBufMax)
	}
	if c.IdleTime == 0 {
		c.IdleTime = cos.Duration(lsoIdleDflt)
	} else if c.IdleTime.D() < lsoIdleMin || c.IdleTime.D() > lsoIdleMax {
		return fmt.Errorf("invalid lso.idle_time=%s (expecting 0 for default, or range [%v, %v])",
			c.IdleTime, lsoIdleMin, lsoIdleMax)
	}
	if c.QuiesceTime == 0 {
		c.QuiesceTime = cos.Duration(lsoQuiesceDflt)
	} else if c.QuiesceTime.D() < lsoQuiesceMin || c.QuiesceTime.D() > lsoQuiesceMax {
		return fmt.Errorf("invalid lso.quiescent=%s (expecting 0 for default, or range [%v, %v])",
			c.QuiesceTime, lsoQuiesceMin, lsoQuiesceMax)
	}
	if c.QuiesceTime >= c.IdleTime {
		return fmt.Errorf("invalid lso.quiescent=%s: must be less than lso.idle_time=%s", c.QuiesceTime, c.IdleTime)
	}
	return nil
}

////////////////////
// LocalNetConfig //
////////////////////

const HostnameListSepa = ","

// NOTE 5.0 update:
// - intra-net is mandatory and must be separate from pub-net
// - control/data may collapse: when data is omitted, it uses control, and vice versa
// - 3 physically-separate (bandwidth-isolated) networks are strongly recommended
func (c *LocalNetConfig) Validate(_ *Config) error {
	c.Hostname = strings.ReplaceAll(c.Hostname, " ", "")
	c.HostnameIntraControl = strings.ReplaceAll(c.HostnameIntraControl, " ", "")
	c.HostnameIntraData = strings.ReplaceAll(c.HostnameIntraData, " ", "")

	// 1. Validate public port.
	if _, err := ValidatePort(c.Port); err != nil {
		return fmt.Errorf("invalid %s port: %w", NetPublic, err)
	}

	// 2. Reject intra-net multi-homing
	const fmterr = "%s hostname must be a single IP/hostname, not a comma-separated list %q (multi-homing is only supported for %s)"
	if strings.Contains(c.HostnameIntraControl, HostnameListSepa) {
		return fmt.Errorf(fmterr, NetIntraControl, c.HostnameIntraControl, NetPublic)
	}
	if strings.Contains(c.HostnameIntraData, HostnameListSepa) {
		return fmt.Errorf(fmterr, NetIntraData, c.HostnameIntraData, NetPublic)
	}

	// 3. Intra-net is mandatory and must be separate from pub-net.
	//    Control/data may collapse: when data is omitted, it uses control, and vice versa.
	c.UseIntraControl, c.UseIntraData = true, false
	collapsed := false
	if c.PortIntraControl == 0 {
		if c.HostnameIntraControl != "" {
			return fmt.Errorf("%s hostname is configured but port is missing", NetIntraControl)
		}
		if c.PortIntraData == 0 {
			return fmt.Errorf("at least one port - %s or %s - must be configured; intra-cluster network must be separate from %s",
				NetIntraControl, NetIntraData, NetPublic)
		}
		c.HostnameIntraControl = c.HostnameIntraData
		c.PortIntraControl = c.PortIntraData
		collapsed = true
		nlog.Warningln(NetIntraControl, "network is not configured; using", NetIntraData)
	}
	if c.PortIntraData == 0 {
		if c.HostnameIntraData != "" {
			return fmt.Errorf("%s hostname is configured but port is missing", NetIntraData)
		}
		c.HostnameIntraData = c.HostnameIntraControl
		c.PortIntraData = c.PortIntraControl
		collapsed = true
		nlog.Warningln(NetIntraData, "network is not configured; using", NetIntraControl)
	}

	// 4. Validate intra-nets vs pub-net.
	if err := validatePubIntra(c.Hostname, c.Port, c.HostnameIntraControl, c.PortIntraControl, NetIntraControl); err != nil {
		return err
	}

	if c.HostnameIntraData != c.HostnameIntraControl || c.PortIntraData != c.PortIntraControl {
		if err := validatePubIntra(c.Hostname, c.Port, c.HostnameIntraData, c.PortIntraData, NetIntraData); err != nil {
			return err
		}
		c.UseIntraData = true
	}

	if collapsed {
		return nil
	}

	//  5. Warn intra-net sharing and note different requirements that are NOT getting met:
	//     (low bandwidth/low contention, optimized latency) vs (high bandwidth, large Tx/Rx buffers, Jumbo), respectively.
	if c.HostnameIntraControl == c.HostnameIntraData {
		if c.PortIntraControl == c.PortIntraData {
			debug.Assert(!c.UseIntraData) // per step 4 above
			if c.HostnameIntraControl != "" {
				nlog.Warningf("%s and %s share the same endpoint (%s:%d); using a single (combined) intra-cluster network",
					NetIntraControl, NetIntraData, c.HostnameIntraControl, c.PortIntraControl)
			} else {
				nlog.Warningf("%s and %s share the same endpoint on port %d; using a single (combined) intra-cluster network",
					NetIntraControl, NetIntraData, c.PortIntraControl)
			}
			return nil
		}
		if c.HostnameIntraControl != "" {
			nlog.Warningf("%s and %s share the same network %q with distinct ports: %d and %d, respectively",
				NetIntraControl, NetIntraData, c.HostnameIntraControl, c.PortIntraControl, c.PortIntraData)
		}
	}
	return nil
}

//
// LocalConfig.Validate helpers:
//

func validatePubIntra(pubHost string, pubPort int, intraHost string, intraPort int, intraNet string) error {
	if _, err := ValidatePort(intraPort); err != nil {
		return fmt.Errorf("invalid %s port: %w", intraNet, err)
	}
	if pubPort == intraPort {
		if pubHost == intraHost {
			return fmt.Errorf("%s must be separate from %s (%s:%d)", intraNet, NetPublic, pubHost, pubPort)
		}
		if addr := findOverlappingAddr(pubHost, intraHost); addr != "" {
			return fmt.Errorf("%s must be separate from %s; both share %s:%d", intraNet, NetPublic, addr, pubPort)
		}
	}
	if addr := findOverlappingAddr(pubHost, intraHost); addr != "" {
		nlog.Warningf("%s (%s:%d) and %s (%s:%d) share the same IP/host: %q", NetPublic, pubHost, pubPort, intraNet, intraHost, intraPort, addr)
	}

	return nil
}

// check if the two comma-separated IP (or hostname) address lists contain at least
// one common IP (or host)
func findOverlappingAddr(alist, blist string) (addr string) {
	if alist == "" || blist == "" {
		return ""
	}
	bset := make(cos.StrSet)
	for b := range strings.SplitSeq(blist, HostnameListSepa) {
		b = strings.TrimSpace(b)
		if b != "" {
			bset.Set(b)
		}
	}
	for a := range strings.SplitSeq(alist, HostnameListSepa) {
		a = strings.TrimSpace(a)
		if bset.Contains(a) {
			return a
		}
	}
	return ""
}

/////////////
// FSPConf //
/////////////

func (c *FSPConf) UnmarshalJSON(data []byte) error {
	c.Paths = cos.NewStrKVs(10)
	return jsoniter.Unmarshal(data, &c.Paths)
}

func (c *FSPConf) MarshalJSON() ([]byte, error) {
	return cos.MustMarshal(c.Paths), nil
}

func (c *FSPConf) Validate(contextConfig *Config) error {
	debug.Func(func() {
		debug.Assertf(slices.Contains([]string{apc.Proxy, apc.Target}, contextConfig.role),
			"unexpected node type: %q", contextConfig.role)
	})

	// Don't validate in testing environment.
	if contextConfig.TestingEnv() || contextConfig.role != apc.Target {
		return nil
	}
	if len(c.Paths) == 0 {
		return NewErrInvalidFSPathsConf(ErrNoMountpaths)
	}

	cleanMpaths := cos.NewStrKVs(len(c.Paths))
	for fspath, val := range c.Paths {
		mpath, err := ValidateMpath(fspath)
		if err != nil {
			return err
		}
		l := len(mpath)
		// disallow mountpath nesting
		for mpath2 := range cleanMpaths {
			if mpath2 == mpath {
				err := fmt.Errorf("%q (%q) is duplicated", mpath, fspath)
				return NewErrInvalidFSPathsConf(err)
			}
			if err := IsNestedMpath(mpath, l, mpath2); err != nil {
				return NewErrInvalidFSPathsConf(err)
			}
		}
		cleanMpaths[mpath] = val
	}
	c.Paths = cleanMpaths
	return nil
}

func IsNestedMpath(a string, la int, b string) (err error) {
	const fmterr = "mountpath nesting is not permitted: %q contains %q"
	lb := len(b)
	if la > lb {
		if a[0:lb] == b && a[lb] == filepath.Separator {
			err = fmt.Errorf(fmterr, a, b)
		}
	} else if la < lb {
		if b[0:la] == a && b[la] == filepath.Separator {
			err = fmt.Errorf(fmterr, b, a)
		}
	}
	return
}

/////////////////
// TestFSPConf //
/////////////////

// validate root and (NOTE: testing only) generate and fill-in counted FSP.Paths
func (c *TestFSPConf) Validate(contextConfig *Config) (err error) {
	// Don't validate in production environment.
	if !contextConfig.TestingEnv() || contextConfig.role != apc.Target {
		return nil
	}

	cleanMpath, err := ValidateMpath(c.Root)
	if err != nil {
		return err
	}
	c.Root = cleanMpath

	contextConfig.FSP.Paths = cos.NewStrKVs(c.Count)
	for i := range c.Count {
		mpath := filepath.Join(c.Root, fmt.Sprintf("mp%d", i+1))
		if c.Instance > 0 {
			mpath = filepath.Join(mpath, strconv.Itoa(c.Instance))
		}
		contextConfig.FSP.Paths[mpath] = ""
	}
	return nil
}

func (c *TestFSPConf) ValidateMpath(p string) (err error) {
	debug.Assert(c.Count > 0)
	for i := range c.Count {
		mpath := filepath.Join(c.Root, fmt.Sprintf("mp%d", i+1))
		if c.Instance > 0 {
			mpath = filepath.Join(mpath, strconv.Itoa(c.Instance))
		}
		if strings.HasPrefix(p, mpath) {
			return
		}
	}
	err = fmt.Errorf("%q does not appear to be a valid testing mountpath, where (root=%q, count=%d)",
		p, c.Root, c.Count)
	return
}

// common mountpath validation (NOTE: calls filepath.Clean() every time)

const (
	maxLenMountpath = 255
)

func ValidateMpath(mpath string) (string, error) {
	cleanMpath := filepath.Clean(mpath)

	if cleanMpath[0] != filepath.Separator {
		return mpath, NewErrInvalidMountpath(mpath, "mountpath must be an absolute path")
	}
	if cleanMpath == cos.PathSeparator {
		return "", NewErrInvalidMountpath(mpath, "root directory is not a valid mountpath")
	}
	if len(cleanMpath) > maxLenMountpath {
		return "", NewErrInvalidMountpath(mpath, "mountpath length cannot exceed "+strconv.Itoa(maxLenMountpath))
	}
	return cleanMpath, nil
}

////////////////
// MemsysConf //
////////////////

func (c *MemsysConf) Validate() (err error) {
	if c.MinFree > 0 && c.MinFree < 100*cos.MiB {
		return fmt.Errorf("invalid memsys.min_free %s (cannot be less than 100MB, optimally at least 2GB)", c.MinFree)
	}
	if c.DefaultBufSize > 128*cos.KiB {
		return fmt.Errorf("invalid memsys.default_buf %s (must be a multiple of 4KB in range [4KB, 128KB]", c.DefaultBufSize)
	}
	if c.DefaultBufSize%(4*cos.KiB) != 0 {
		return fmt.Errorf("memsys.default_buf %s must a multiple of 4KB", c.DefaultBufSize)
	}
	if c.SizeToGC > cos.TiB {
		return fmt.Errorf("invalid memsys.to_gc %s (expected range [0, 1TB))", c.SizeToGC)
	}
	if c.HousekeepTime.D() > time.Hour {
		return fmt.Errorf("invalid memsys.hk_time %s (expected range [0, 1h))", c.HousekeepTime)
	}
	if c.MinPctTotal < 0 || c.MinPctTotal > 95 {
		return fmt.Errorf("invalid memsys.min_pct_total %d%%", c.MinPctTotal)
	}
	if c.MinPctFree < 0 || c.MinPctFree > 95 {
		return fmt.Errorf("invalid memsys.min_pct_free %d%%", c.MinPctFree)
	}
	return nil
}

///////////////////
// TransportConf //
///////////////////

const (
	DfltTransportHeader = 4 * cos.KiB   // memsys.PageSize
	MaxTransportHeader  = 128 * cos.KiB // memsys.MaxPageSlabSize

	TransportBurstMin  = 256
	transportBurstDflt = 1024
	TransportBurstMax  = 4096

	DfltTransportTick         = time.Second
	DfltTransportIdleTeardown = 4 * DfltTransportTick // note: request scope
	DfltTransportQuiesce      = 10 * time.Second
	DfltTransportLZ4Block     = 256 * cos.KiB
)

// max lifetime of a healthy idle stream request (sender: idle countdown restarted by a send, plus ticks)
func (c *TransportConf) rxIdle() time.Duration { return 2*c.IdleTeardown.D() + 2*DfltTransportTick }

// receive-side window: RxTimeout or, when zero, derived (see RxTimeout)
func (c *TransportConf) rxTimeout(sendFile time.Duration) time.Duration {
	if d := c.RxTimeout.D(); d > 0 {
		return d
	}
	d := max(sendFile, c.rxIdle())
	return d + d/2
}

func (c *TransportConf) Validate() (err error) {
	if c.MaxHeaderSize == 0 {
		c.MaxHeaderSize = DfltTransportHeader
	}
	if c.Burst == 0 {
		c.Burst = transportBurstDflt
	}
	if c.IdleTeardown == 0 {
		c.IdleTeardown = cos.Duration(DfltTransportIdleTeardown)
	}
	if c.LZ4BlockMaxSize == 0 {
		c.LZ4BlockMaxSize = DfltTransportLZ4Block
	}
	// derived default: use at least 10s and twice the configured teardown interval
	// (cf. DiskConf.Validate: iostat_time_smooth off iostat_time_long)
	if c.QuiesceTime == 0 {
		c.QuiesceTime = cos.Duration(max(DfltTransportQuiesce, 2*c.IdleTeardown.D()))
	}

	// c.LZ4FrameChecksum is false by default

	// uncompressed block sizes - see github.com/pierrec/lz4
	if c.LZ4BlockMaxSize != 64*cos.KiB && c.LZ4BlockMaxSize != 256*cos.KiB &&
		c.LZ4BlockMaxSize != cos.MiB && c.LZ4BlockMaxSize != 4*cos.MiB {
		return fmt.Errorf("invalid transport.block_size %s, expecting one of: [64K, 256K, 1MB, 4MB]",
			c.LZ4BlockMaxSize)
	}
	// system-wide default; xactions that utilize intra-cluster transport may override
	// this knob for themselves but only indirectly and only by increasing
	// their respective (work channel) XactConf.Burst
	if c.Burst < TransportBurstMin || c.Burst > TransportBurstMax {
		return fmt.Errorf("invalid transport.burst_buffer %d, expecting [%d, %d] range or 0 (default)",
			c.Burst, TransportBurstMin, TransportBurstMax)
	}
	if c.MaxHeaderSize < 512 || c.MaxHeaderSize > MaxTransportHeader {
		return fmt.Errorf("invalid transport.max_header %v, expecting (0, 128KiB] range or 0 (default)", c.MaxHeaderSize)
	}
	if c.IdleTeardown.D() < DfltTransportTick {
		return fmt.Errorf("invalid transport.idle_teardown %v (expecting >= 1s)", c.IdleTeardown)
	}
	if d := c.RxTimeout.D(); d < 0 || (d > 0 && d-d/3 <= c.rxIdle()) {
		return fmt.Errorf("invalid transport.rx_timeout %v (expecting 0 (default) or 2/3 of the value > %v)", c.RxTimeout, c.rxIdle())
	}
	if c.QuiesceTime.D() < max(8*time.Second, 2*DfltTransportIdleTeardown) {
		return fmt.Errorf("invalid transport.quiescent %v (expecting >= 8s)", c.QuiesceTime)
	}
	return nil
}

//////////////
// XactConf //
//////////////

const (
	// The default burst_buffer used when unset (0). Work channel-backed xactions
	// should normally size their work queues to this value.
	XactBurstDflt = 512
	xactBurstMin  = 32
	xactBurstMax  = 10_000

	XactCompressionDflt = apc.CompressNever

	XactSbundleMultDflt = 2
	xactSbundleMultMin  = 1
	xactSbundleMultMax  = 16
)

func (c *XactConf) Validate() error {
	if c.Compression == "" {
		c.Compression = XactCompressionDflt
	}
	if !apc.IsValidCompression(c.Compression) {
		return fmt.Errorf("invalid compression: %q (expecting one of: %v)",
			c.Compression, apc.SupportedCompression)
	}

	if c.SbundleMult == 0 {
		c.SbundleMult = XactSbundleMultDflt
	} else if c.SbundleMult < xactSbundleMultMin || c.SbundleMult > xactSbundleMultMax {
		return fmt.Errorf("invalid bundle_multiplier: %v (expecting range [%d, %d] or zero for default)",
			c.SbundleMult, xactSbundleMultMin, xactSbundleMultMax)
	}

	if c.Burst == 0 {
		c.Burst = XactBurstDflt
	} else if c.Burst < xactBurstMin || c.Burst > xactBurstMax {
		return fmt.Errorf("invalid burst_buffer: %v (expecting range [%d, %d] or zero for default)",
			c.Burst, xactBurstMin, xactBurstMax)
	}
	return nil
}

/////////////////
// TimeoutConf //
/////////////////

const (
	// TODO:
	// config bloat vs specificity; consider phasing out `timeout.ec_streams_time` and
	// using `timeout.shared_streams_time` instead
	SharedStreamsEver = -time.Second
	SharedStreamsDflt = 10 * time.Minute // NOTE: must be > hk.Prune2mIval
	SharedStreamsMin  = 5 * time.Minute
	SharedStreamsNack = max(SharedStreamsMin>>1, 3*time.Minute)

	LcacheEvictMin  = 20 * time.Minute
	LcacheEvictDflt = 2 * time.Hour
	LcacheEvictMax  = 16 * time.Hour

	ColdGetConflictDflt = 5 * time.Second
	ColdGetConflictMin  = time.Second

	// and a few more hardcoded below
)

// GET deadlines - minimum transfer rate, data path in both directions:
// - write deadline: clients that stop (or nearly stop) reading (ais/tgtobj.go)
// - read deadline: remote backends that stop (or nearly stop) sending (ais/backend/rdl.go)
//
// terminology (same as docs/configuration.md, "Minimum transfer rate"):
// - window: timeout.send_file_time - time allowed to transfer the next renewal size
// - renewal size: XferRenewSize(window) bytes - each one transferred renews the deadline for another window
// - minimum transfer rate: renewal size / window = XferMinRate, until clamped
//
// e.g.: 1m => 3.75MiB (config-validated minimum except in a testing env, see TimeoutConf.Validate); 5m => 18.75MiB;
// >= ~17m => 64MiB (max; the minimum transfer rate then decreases: 64MiB/window)
const (
	XferMinRate  = 64 * cos.KiB // bytes per second
	XferMinRenew = cos.MiB      // (takes effect only below 16s - i.e., in tests)
	XferMaxRenew = 64 * cos.MiB
)

func XferRenewSize(window time.Duration) int64 {
	return cos.ClampI64(int64(window/time.Second)*XferMinRate, XferMinRenew, XferMaxRenew)
}

func (c *TimeoutConf) JoinTimeout() time.Duration {
	if c.JoinAtStartup == 0 {
		return 2 * c.Startup.D()
	}
	return c.JoinAtStartup.D()
}

// parallel cold GET: sequential cold GETs for this long after a remote 429/503
// - current heuristic: twice cold_get_conflict, clamped between 5s and max_host_busy
func (c *TimeoutConf) ColdRangeBackoff() time.Duration {
	const minBackoff = 5 * time.Second
	cgc := cos.NonZero(c.ColdGetConflict.D(), ColdGetConflictDflt)
	return cos.ClampDuration(2*cgc, minBackoff, max(c.MaxHostBusy.D(), minBackoff))
}

const minSendFileTest = 5 * time.Second // timeout.send_file_time in a testing env

func (c *TimeoutConf) Validate() error {
	debug.Assert(SharedStreamsDflt >= 2*hk.Prune2mIval)
	//
	// NOTE: starting 4.6, update takes effect upon restart
	//
	if c.CplaneOperation.D() < 10*time.Millisecond {
		return fmt.Errorf("invalid timeout.cplane_operation=%s", c.CplaneOperation)
	}
	if c.MaxKeepalive < 2*c.CplaneOperation {
		return fmt.Errorf("invalid timeout.max_keepalive=%s, must be >= 2*(cplane_operation=%s)",
			c.MaxKeepalive, c.CplaneOperation)
	}

	//
	// the rest config.Timeout knobs can be updated at runtime
	//
	if c.MaxHostBusy.D() < 10*time.Second {
		return fmt.Errorf("invalid timeout.max_host_busy=%s (cannot be less than 10s)", c.MaxHostBusy)
	}
	if c.Startup.D() < 30*time.Second {
		return fmt.Errorf("invalid timeout.startup_time=%s (cannot be less than 30s)", c.Startup)
	}
	if c.JoinAtStartup != 0 && c.JoinAtStartup < 2*c.Startup {
		return fmt.Errorf("invalid timeout.join_startup_time=%s, must be >= 2*(timeout.startup_time=%s)",
			c.JoinAtStartup, c.Startup)
	}
	if minSendFile := cos.Ternary(Rom.TestingEnv(), minSendFileTest, time.Minute); c.SendFile.D() < minSendFile {
		return fmt.Errorf("invalid timeout.send_file_time=%s (cannot be less than %v)", c.SendFile, minSendFile)
	}
	// must be greater than (2 * keepalive.interval*keepalive.factor)
	if c.EcStreams > 0 && c.EcStreams.D() < SharedStreamsMin {
		return fmt.Errorf("invalid timeout.ec_streams_time=%s (no timeout: %v; minimum: %s; default: %s)",
			c.EcStreams, SharedStreamsEver, SharedStreamsMin, SharedStreamsDflt)
	}
	if c.ObjectMD != 0 && (c.ObjectMD.D() < LcacheEvictMin || c.ObjectMD.D() > LcacheEvictMax) {
		return fmt.Errorf("invalid timeout.object_md=%s (expecting 0 (zero) for system default or [%v, %v] range)",
			c.ObjectMD, LcacheEvictMin, LcacheEvictMax)
	}
	if c.ColdGetConflict != 0 && (c.ColdGetConflict.D() < ColdGetConflictMin || c.ColdGetConflict > c.MaxHostBusy) {
		return fmt.Errorf("invalid timeout.cold_get_conflict=%s (expecting 0 (zero) for system default or [%v, max_host_busy=%v] range)",
			c.ColdGetConflict, ColdGetConflictMin, c.MaxHostBusy)
	}
	return nil
}

////////////////////
// DownloaderConf //
////////////////////

const dloadTimeoutDflt = time.Hour

func (c *DownloaderConf) Validate() error {
	if c.Timeout == 0 {
		c.Timeout = cos.Duration(dloadTimeoutDflt)
	}
	if j := c.Timeout.D(); j < time.Second || j > time.Hour {
		return fmt.Errorf("invalid downloader.timeout=%s (expected range [1s, 1h])", j)
	}
	return nil
}

///////////////////
// RebalanceConf //
///////////////////

const (
	rebalanceBurstDflt = transportBurstDflt
	rebalanceRetryDflt = 2 * time.Minute
	rebalanceRetryMax  = 10 * time.Minute

	// bounded wait for the previous generation to release its runtime slot (see reb.handoffTimeout)
	RebHandoffMin    = 16 * time.Second
	RebHandoffMax    = time.Minute
	RebHandoffMargin = 4 * time.Second
)

func (c *RebalanceConf) Validate() error {
	if *c == (RebalanceConf{}) {
		c.Enabled = true
	}
	if c.Burst == 0 {
		c.Burst = rebalanceBurstDflt
	}
	if err := c.XactConf.Validate(); err != nil {
		return err
	}
	if c.DestRetryTime == 0 {
		debug.Assert(rebalanceRetryDflt > time.Second && rebalanceRetryDflt < rebalanceRetryMax)
		c.DestRetryTime = cos.Duration(rebalanceRetryDflt)
	} else if j := c.DestRetryTime.D(); j < time.Second || j > rebalanceRetryMax {
		return fmt.Errorf("invalid rebalance.dest_retry_time=%s (expected range [1s, %s])", j, rebalanceRetryMax)
	}
	return nil
}

func (c *RebalanceConf) String() string {
	if c.Enabled {
		return "Enabled"
	}
	return confDisabled
}

func (*ResilverConf) Validate() error { return nil }

func (c *ResilverConf) String() string {
	if c.Enabled {
		return "Enabled"
	}
	return confDisabled
}

/////////////////
// TracingConf //
/////////////////

const defaultSampleProbability = 1.0

func (c *TracingConf) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.ExporterEndpoint == "" {
		return errors.New("tracing.exporter_endpoint can't be empty when tracing enabled")
	}
	if c.SamplerProbabilityStr == "" {
		c.SamplerProbability = defaultSampleProbability
	} else {
		prob, err := strconv.ParseFloat(c.SamplerProbabilityStr, 64)
		if err != nil {
			return nil
		}
		c.SamplerProbability = prob
	}
	return nil
}

// only with `oteltracing` build tag
func (tac TraceExporterAuthConf) IsEnabled() bool {
	return tac.TokenFile != "" && tac.TokenHeader != ""
}

///////////////////
// RateLimitConf: adaptive (back) and bursty (front)
///////////////////

const (
	dfltRateIval      = time.Minute
	dfltRateMaxTokens = 1000
	dfltRateRetries   = 3
	dfltRateBurst     = dfltRateMaxTokens>>1 - dfltRateMaxTokens>>3
)

func (c *RateLimitConf) Validate() error {
	const tag = "rate limit"
	// bucket-configured vs on-demand: explicitly enabled limiter takes precedence - never both
	if c.Backend.Enabled && c.Backend.OnDemand {
		return fmt.Errorf("%s: backend.enabled and backend.on_demand are mutually exclusive", tag)
	}
	{
		c.Backend.NumRetries = cos.NonZero(c.Backend.NumRetries, dfltRateRetries)
		c.Backend.Interval = cos.Duration(cos.NonZero(c.Backend.Interval.D(), dfltRateIval))
		c.Backend.MaxTokens = cos.NonZero(c.Backend.MaxTokens, dfltRateMaxTokens)
	}
	{
		c.Frontend.Size = cos.NonZero(c.Frontend.Size, dfltRateBurst)
		c.Frontend.Interval = cos.Duration(cos.NonZero(c.Frontend.Interval.D(), dfltRateIval))
		c.Frontend.MaxTokens = cos.NonZero(c.Frontend.MaxTokens, dfltRateMaxTokens)
	}

	if err := c.interval(tag, "backend.interval", c.Backend.Interval.D()); err != nil {
		return err
	}
	if err := c.interval(tag, "frontend.interval", c.Frontend.Interval.D()); err != nil {
		return err
	}
	if err := c.tokens(tag, "backend.max_tokens", c.Backend.MaxTokens); err != nil {
		return err
	}
	if err := c.tokens(tag, "frontend.max_tokens", c.Frontend.MaxTokens); err != nil {
		return err
	}

	if c.Backend.NumRetries <= 0 || c.Backend.NumRetries > cos.DfltRateMaxRetries {
		return fmt.Errorf("%s: invalid backend.num_retries %d", tag, c.Backend.NumRetries)
	}
	if c.Frontend.Size <= 0 || c.Frontend.Size > c.Frontend.MaxTokens*cos.DfltRateMaxBurstPct/100 {
		return fmt.Errorf("%s: invalid frontend.burst_size %d (expecting positive integer <= (%d%% of maxTokens %d)",
			tag, c.Frontend.Size, cos.DfltRateMaxBurstPct, c.Frontend.MaxTokens)
	}

	//
	// optional, per-operation
	//
	const name = "per_op_max_tokens"
	if err := c.verbs(tag, "backend."+name, c.Backend.Verbs); err != nil {
		return err
	}
	return c.verbs(tag, "frontend."+name, c.Frontend.Verbs)
}

func (*RateLimitConf) interval(tag, name string, value time.Duration) error {
	if value < cos.DfltRateMinIval || value > cos.DfltRateMaxIval {
		return fmt.Errorf("%s: invalid %s %v (min=%v, max=%v)", tag, name, value, cos.DfltRateMinIval, cos.DfltRateMaxIval)
	}
	return nil
}

func (*RateLimitConf) tokens(tag, name string, value int) error {
	if value <= 0 || value >= math.MaxInt32 {
		return fmt.Errorf("%s: invalid %s %d", tag, name, value)
	}
	return nil
}

func (*RateLimitConf) verbs(tag, name, value string) error {
	if value == "" {
		return nil
	}
	lst := strings.Split(value, " ")
	for i, val := range lst {
		lst[i] = strings.TrimSpace(val)
	}
	for _, s := range lst {
		kv := strings.Split(strings.ToUpper(s), ":") // upper as in: http.MethodGet, et al.
		if len(kv) != 2 {
			return fmt.Errorf("%s: invalid format %s (number of items in '%v')", tag, name, kv)
		}

		// TODO: add and enforce verbs enum ("get", "put", "delete")

		tokens, err := strconv.Atoi(strings.TrimSpace(kv[1]))
		if err != nil {
			return fmt.Errorf("%s: invalid %s (number of tokens in '%v')", tag, name, kv)
		}
		if tokens <= 0 || tokens > math.MaxInt32 {
			return fmt.Errorf("%s: invalid %s (number of tokens out of range in '%v')", tag, name, kv)
		}
	}
	return nil
}

// NOTE: separately, frontend-rate-limiter validation in `makeNewBckProps`
func (c *RateLimitConf) ValidateAsProps(...any) error { return c.Validate() }

// either bucket-configured (Enabled) or on-demand (OnDemand): ais/rlbackend handles 429/503
func (c *Adaptive) On() bool { return c.Enabled || c.OnDemand }

//////////////////
// GetBatchConf //
//////////////////

const (
	getBatchWaitDflt = 20 * time.Second
	GetBatchWaitMin  = time.Second
	getBatchWaitMax  = time.Minute

	numWarmupWorkersDisabled = -1
	numWarmupWorkersDflt     = numWarmupWorkersDisabled

	getBatchSoftErrsDflt = 8
	getBatchMaxGFN       = 5
	getBatchDisabledGFN  = -1
)

func (c *GetBatchConf) WarmupWorkers() int {
	return cos.Ternary(c.NumWarmupWorkers == numWarmupWorkersDisabled, 0, c.NumWarmupWorkers)
}

func (c *GetBatchConf) IsDisabledGFN() bool { return c.MaxGFN == getBatchDisabledGFN }

func (c *GetBatchConf) Validate() error {
	debug.Assert(numWarmupWorkersDisabled < 0 && getBatchWaitDflt > GetBatchWaitMin && GetBatchWaitMin < getBatchWaitMax)
	debug.Assert(getBatchWaitDflt <= getBatchWaitMax)

	if err := c.XactConf.Validate(); err != nil {
		return err
	}

	if c.MaxWait == 0 {
		c.MaxWait = cos.Duration(getBatchWaitDflt)
	} else if c.MaxWait.D() < GetBatchWaitMin || c.MaxWait.D() > getBatchWaitMax {
		return fmt.Errorf("invalid get_batch.max_wait=%s (must be in range [%v, %v])", c.MaxWait, GetBatchWaitMin, getBatchWaitMax)
	}
	switch c.NumWarmupWorkers {
	case numWarmupWorkersDisabled:
	case 0:
		c.NumWarmupWorkers = numWarmupWorkersDflt
	default:
		if c.NumWarmupWorkers < 0 || c.NumWarmupWorkers > 10 {
			return fmt.Errorf("invalid get_batch.warmup_workers=%d (expecting %d to disable, 0 for default, or range [1, 10])",
				c.NumWarmupWorkers, numWarmupWorkersDisabled)
		}
	}
	if c.MaxSoftErrs == 0 {
		c.MaxSoftErrs = getBatchSoftErrsDflt
	} else if c.MaxSoftErrs < 0 {
		return fmt.Errorf("invalid get_batch.max_soft_errs=%d (expecting non-negative integer)", c.MaxSoftErrs)
	}
	switch c.MaxGFN {
	case getBatchDisabledGFN:
	case 0:
		// GFN (a special-type retry) is only carried out when the error is soft in the first place;
		// secondly, `min` here is required for idempotency
		c.MaxGFN = min(getBatchMaxGFN, c.MaxSoftErrs)
	default:
		if c.MaxGFN < 0 || c.MaxGFN > c.MaxSoftErrs {
			return fmt.Errorf("invalid get_batch.max_gfn=%d (expecting %d to disable, 0 for default, or range [1, %d])",
				c.MaxGFN, getBatchDisabledGFN, c.MaxSoftErrs)
		}
	}
	return nil
}

//
// main function: is called at startup, just once
//

func LoadConfig(globalConfPath, localConfPath, daeRole string, config *Config) error {
	debug.Assert(globalConfPath != "" && localConfPath != "")
	GCO.SetInitialGconfPath(globalConfPath)

	// first, local config
	if _, err := jsp.LoadMeta(localConfPath, &config.LocalConfig); err != nil {
		return fmt.Errorf("failed to load plain-text local config %q: %v", localConfPath, err) // FATAL
	}

	nlog.SetPre(config.LogDir, daeRole)
	Rom.testingEnv = config.TestingEnv()

	// Global (aka Cluster) config
	// Normally, when the node is being deployed the very first time the last updated version
	// of the config doesn't exist.
	// In this case, we load the initial plain-text global config from the command-line/environment
	// specified `globalConfPath`.
	// Once started, the node then always relies on the last updated version stored in a binary
	// form (in accordance with the associated ClusterConfig.JspOpts()).
	globalFpath := filepath.Join(config.ConfigDir, fname.GlobalConfig)
	if _, err := jsp.LoadMeta(globalFpath, &config.ClusterConfig); err != nil {
		if !cos.IsNotExist(err) {
			if _, ok := err.(*jsp.ErrUnsupportedMetaVersion); ok {
				cos.Errorf("ERROR: "+FmtErrBackwardCompat+"\n", err)
			}
			return fmt.Errorf("failed to load global config %q: %v", globalConfPath, err)
		}

		// initial plain-text
		const itxt = "load initial global config"
		_, err = jsp.Load(globalConfPath, &config.ClusterConfig, jsp.Plain())
		if err != nil {
			return fmt.Errorf("failed to %s %q: %v", itxt, globalConfPath, err)
		}
		if !config.TestingEnv() {
			cos.Errorln("Warning:", itxt, "from", globalConfPath)
		}
		debug.Assert(config.Version == 0, config.Version)
		globalFpath = globalConfPath
	} else {
		debug.Assert(config.Version > 0 && config.UUID != "")
	}

	config.Dsort = nil // dsort is removed; see DsortConf

	// `log` is used before the override-merge and Config.Validate below
	if err := config.ClusterConfig.HydrateOmittables(); err != nil {
		return err
	}
	nlog.SetPost(config.Log.ToStderr, int64(config.Log.MaxSize))

	// read-only
	config.SetRole(daeRole)

	// override config - locally updated global defaults
	if err := handleOverrideConfig(config); err != nil {
		return err
	}

	// initialize atomic part of the config including most often used timeouts and features
	debug.Assert(onSignVerifyToggle == nil, "startup sequence: must not trigger runtime sign/verify hook")
	Rom.Set(&config.ClusterConfig)

	// create dirs
	if err := cos.CreateDir(config.LogDir); err != nil {
		return fmt.Errorf("failed to create log dir %q: %v", config.LogDir, err)
	}
	if config.TestingEnv() && daeRole == apc.Target {
		debug.Assert(config.TestFSP.Count == len(config.FSP.Paths))
		for mpath := range config.FSP.Paths {
			if err := cos.CreateDir(mpath); err != nil {
				return fmt.Errorf("failed to create %s mountpath in testing env: %v", mpath, err)
			}
		}
	}

	// log header
	nlog.Infof("log.dir: %q; l4.proto: %s; pub port: %d; verbosity: %s",
		config.LogDir, config.Net.L4.Proto, config.HostNet.Port, config.Log.Level.String())
	nlog.Infof("config: %q; stats_time: %v; authentication: %t; backends: %v",
		globalFpath, config.Periodic.StatsTime, config.Auth.ClientAuthRequired, config.Backend.keys())
	return nil
}

func handleOverrideConfig(config *Config) error {
	overrideConfig, err := loadOverrideConfig(config.ConfigDir)
	if err != nil {
		if cos.IsNotExist(err) {
			err = config.Validate() // always validate
		}
		return err
	}

	// update config with locally-stored 'OverrideConfigFname' and validate the result
	GCO.PutOverride(overrideConfig)
	if overrideConfig.FSP != nil {
		config.LocalConfig.FSP = *overrideConfig.FSP // override local config's fspaths
		overrideConfig.FSP = nil
	}
	return config.UpdateClusterConfig(overrideConfig, apc.Daemon, CopyPropsOpts{Transient: false, IgnoreScope: true})
}

func SaveOverrideConfig(configDir string, toUpdate *ConfigToSet) error {
	return jsp.SaveMeta(path.Join(configDir, fname.OverrideConfig), toUpdate, nil)
}

func loadOverrideConfig(configDir string) (toUpdate *ConfigToSet, err error) {
	toUpdate = &ConfigToSet{}
	_, err = jsp.LoadMeta(path.Join(configDir, fname.OverrideConfig), toUpdate)
	return toUpdate, err
}

func ValidateRemAlias(alias string) (err error) {
	if alias == apc.QparamWhat {
		return fmt.Errorf("cannot use %q as an alias", apc.QparamWhat)
	}
	if len(alias) < 2 {
		err = fmt.Errorf(apc.RemAIS+" alias %q is too short: must have at least 2 letters", alias)
	} else {
		err = cos.CheckAlphaPlus(alias, apc.RemAIS+" alias")
	}
	return err
}
