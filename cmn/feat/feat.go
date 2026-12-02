// Package feat: global runtime-configurable feature flags
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package feat

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
)

type Flags cos.BitFlags

// NOTE:
// - `Bucket` features are a strict subset of all `Cluster` features, and can be changed for individual buckets;
// - when making any changes, make sure to update `Cluster` and maybe the `Bucket` enum as well;
// - finally, check cmd/cli/cli/feat.go where we currently hardcode feature descriptions in the same exact order.

const (
	PropName = "features"
)

const RestartRequired = ForceContainerCPUMem | DisableKTLS

const (
	reservedBit0 = Flags(1 << iota) // bit 0 reserved since v5.1

	SkipVC                    // skip loading existing object's metadata, Version and Checksum (VC) in particular (advanced usage only)
	DontAutoDetectFshare      // do not auto-detect file share (NFS, SMB) when _promoting_ shared files to AIS
	S3APIviaRoot              // handle s3 requests via `aistore-hostname/` (default: `aistore-hostname/s3`)
	FsyncPUT                  // when finalizing PUT(object): fflush prior to (close, rename) sequence
	LZ4Block1MB               // .tar.lz4 format, lz4 compression: max uncompressed block size=1MB (default: 256K)
	LZ4FrameChecksum          // checksum lz4 frames (default: don't)
	DontAllowPassingFQNtoETL  // do not allow passing fully-qualified name of a locally stored object to (local) ETL containers
	IgnoreLimitedCoexistence  // run in presence of "limited coexistence" type conflicts (same as e.g. CopyBckMsg.Force but globally)
	S3PresignedRequest        // pass-through client-signed (presigned) S3 requests for subsequent authentication by S3
	DontOptimizeVirtualDir    // when prefix doesn't end with '/' and is a subdirectory: don't assume there are no _prefixed_ obj names
	DisableColdGET            // disable cold-GET (from remote bucket)
	StreamingColdGET          // write and transmit cold-GET content back to user in parallel, without _finalizing_ in-cluster object
	S3ReverseProxy            // intra-cluster communications: instead of regular HTTP redirects reverse-proxy S3 API calls to designated targets
	S3UsePathStyle            // use older path-style addressing (as opposed to virtual-hosted style), e.g., https://s3.amazonaws.com/BUCKET/KEY
	DontDeleteWhenRebalancing // disable lazy deletion during global rebalance: do not delete misplaced sources of the migrated objects
	DontSetControlPlaneToS    // intra-cluster control plane: use default network priority (do not set IPv4 ToS to low-latency)
	TrustCryptoSafeChecksums  // when checking whether objects are identical trust only cryptographically secure checksums
	S3ListObjectVersions      // when versioning info is requested, use ListObjectVersions API (beware: extremely slow, versioned S3 buckets only)
	EnableDetailedPromMetrics // include (bucket, xaction) Prometheus variable labels with every GET, PUT, and HEAD transaction
	ForceContainerCPUMem      // force cgroup-based CPU/mem accounting if auto-detect fails for containerized deployments (note: restart required)
	ResumeInterruptedMPU      // resume interrupted multipart uploads from persisted partial manifests
	KeepUnknownFQN            // do not delete unrecognized/invalid FQNs during space cleanup ('ais space-cleanup')
	LoadBalanceGET            // when bucket is n-way mirrored read object replica from the least-utilized mountpath
	CountObjectNotFoundStats  // count GET(object) 404 (not-found) as errors (default: don't); TODO: add Prometheus to count HEAD(object) errors
	EnableGoRuntimeMetrics    // publish selected Go runtime metrics via Prometheus
	DloadAllowPrivateEgress   // allow downloader egress to private RFC1918/ULA addresses; loopback and link-local remain blocked
	S3RedirectRebuild         // allow S3 clients that rebuild redirected requests instead of following the Location URI (forbidden when AuthN or intra-cluster signing is configured)
	DisableKTLS               // disable kernel TLS transmit offload and sendfile for HTTPS (reserved for internal use; may be redefined or removed at any time)
	S3TensorFlowQuery         // legacy TensorFlow: reinterpret '?' inside a decoded S3 object path as the start of query parameters
	DisableGetDeadline        // GET(object): disable client write and backend read deadlines (minimum transfer rate, see timeout.send_file_time)

	CountClientDisconnectStats // count GET(object) client disconnects (client gone mid-response) as errors (default: don't)
)

var Cluster = [...]string{
	"reserved", // bit 0 reserved since v5.1
	"Skip-Loading-VersionChecksum-MD",
	"Do-not-Auto-Detect-FileShare",
	"S3-API-via-Root",
	"Fsync-PUT",
	"LZ4-Block-1MB",
	"LZ4-Frame-Checksum",
	"Do-not-Allow-Passing-FQN-to-ETL",
	"Ignore-LimitedCoexistence-Conflicts",
	"S3-Presigned-Request",
	"Do-not-Optimize-Listing-Virtual-Dirs",
	"Disable-Cold-GET",
	"Streaming-Cold-GET",
	"S3-Reverse-Proxy",
	"S3-Use-Path-Style", // https://aws.amazon.com/blogs/aws/amazon-s3-path-deprecation-plan-the-rest-of-the-story
	"Do-not-Delete-When-Rebalancing",
	"Do-not-Set-Control-Plane-ToS",
	"Trust-Crypto-Safe-Checksums",
	"S3-ListObjectVersions",
	"Enable-Detailed-Prom-Metrics",
	"Force-Container-CPU-Mem",
	"Resume-Interrupted-MPU",
	"Keep-Unknown-FQN",
	"Load-Balance-GET",
	"Count-Object-NotFound-Stats",
	"Enable-Go-Runtime-Metrics",
	"Dload-Allow-Private-Egress",
	"S3-Redirect-Rebuild",
	"Disable-KTLS",
	"S3-TensorFlow-Query",
	"Disable-GET-Deadline",
	"Count-Client-Disconnect-Stats",

	// apc.ResetToken ("none") ===========
}

var Bucket = [...]string{
	"Skip-Loading-VersionChecksum-MD",
	"Fsync-PUT",
	"S3-Presigned-Request",
	"Disable-Cold-GET",
	"Streaming-Cold-GET",
	"S3-Use-Path-Style", // https://aws.amazon.com/blogs/aws/amazon-s3-path-deprecation-plan-the-rest-of-the-story
	"S3-ListObjectVersions",
	"Resume-Interrupted-MPU",
	"Count-Object-NotFound-Stats",
	"Count-Client-Disconnect-Stats",

	// apc.ResetToken ("none") ===========
}

// as cmn.Validator and cmn.PropsValidator
func (f *Flags) Validate() error {
	*f &^= reservedBit0
	if f.IsSet(DisableColdGET) && f.IsSet(StreamingColdGET) {
		return fmt.Errorf("feature flags %q and %q are mutually exclusive", DisableColdGET.name(), StreamingColdGET.name())
	}
	if f.IsSet(S3ReverseProxy) && f.IsSet(S3RedirectRebuild) {
		return fmt.Errorf("feature flags %q and %q are mutually exclusive", S3ReverseProxy.name(), S3RedirectRebuild.name())
	}
	return nil
}

// TODO: consider an alternative name, e.g. ValidateWithContext
func (f *Flags) ValidateAsProps(requiresProxyMediation ...any) error {
	if err := f.Validate(); err != nil || len(requiresProxyMediation) == 0 || !f.IsSet(S3RedirectRebuild) {
		return err
	}
	if protected := requiresProxyMediation[0].(bool); protected {
		return fmt.Errorf("feature flag %q is incompatible with configuration that requires proxy mediation", S3RedirectRebuild.name())
	}
	return nil
}

func (f Flags) IsSet(flag Flags) bool { return cos.BitFlags(f).IsSet(cos.BitFlags(flag)) }
func (f Flags) Set(flags Flags) Flags { return Flags(cos.BitFlags(f).Set(cos.BitFlags(flags))) }
func (f Flags) String() string        { return strconv.FormatUint(uint64(f), 10) }

func IsBucketScope(name string) bool {
	for i := range Bucket {
		if name == Bucket[i] {
			return true
		}
	}
	return false
}

func CSV2Feat(s string) (Flags, error) {
	if s == "" || s == apc.ResetToken {
		return 0, nil
	}
	for i := range Cluster {
		if i == 0 { // bit 0 reserved since v5.1
			continue
		}
		if s == Cluster[i] {
			return 1 << i, nil
		}
	}
	return 0, errors.New("unknown feature flag '" + s + "'")
}

func (f Flags) name() string {
	for i := range Cluster {
		if i == 0 { // bit 0 reserved since v5.1
			continue
		}
		if f&(1<<i) != 0 {
			return Cluster[i]
		}
	}
	return ""
}

func (f Flags) Names() (names []string) {
	if f == 0 {
		return names
	}
	for i := range Cluster {
		if i == 0 { // bit 0 reserved since v5.1
			continue
		}
		if f&(1<<i) != 0 {
			names = append(names, Cluster[i])
		}
	}
	return names
}

func (f Flags) ClearName(n string) Flags {
	for i := range Cluster {
		if i == 0 { // bit 0 reserved since v5.1
			continue
		}
		if Cluster[i] == n {
			of := Flags(1 << i)
			return f &^ of
		}
	}
	return f
}
