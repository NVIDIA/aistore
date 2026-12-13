// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
// This file handles CLI commands that pertain to AIS buckets.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2021-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/xact"

	jsoniter "github.com/json-iterator/go"
	"github.com/urfave/cli"
)

// --------------------- Multi-object Rule of Convenience -----------------------------
//
// For user convenience, operations that can work on multiple objects
// (prefixes, ranges, entire buckets)
// should be discoverable from both bucket and object namespaces.
//
// Implementation pattern:
// 1. Define the command in its primary namespace (usually bucket for multi-object ops)
// 2. Copy cli.Command or - better - use makeAlias() to expose it in the secondary namespace
// 3. Ensure help text is context-agnostic (avoid hardcoded command names in examples)
//
// Examples:
// - cp: bucket-primary, available in object via bucketObjCmdCopy
// - prefetch: object-primary, available in bucket via objectCmdPrefetch
// - evict: shared as bucketObjCmdEvict in both namespaces
// - archive: archive-primary, aliased in both bucket and object
//
// Motivation: help users to easily discover functionality.
// ---------------------                                  -----------------------------

const examplesBckSetProps = `
Usage examples:
- ais bucket props set BUCKET checksum.type=xxhash
- ais bucket props set BUCKET checksum.type=md5 checksum.validate_warm_get=true
- ais bucket props BUCKET checksum		# to show
- ais bucket props BUCKET checksum --json	# to show in JSON
- ais bucket props BUCKET checksum.type=md5	# 'set' is optional
- ais bucket props set BUCKET backend_bck=s3://abc
- ais bucket props set BUCKET backend_bck=none	# to reset
  (see docs/cli for details)
`

// ais create
const createBucketUsage = "" +
	"Create AIS buckets or explicitly attach remote buckets with non-default credentials/properties.\n" +
	"\tNormally, AIS auto-adds remote buckets on first access (ls/get/put): when a user references a new bucket,\n" +
	"\tAIS looks it up behind the scenes, confirms its existence and accessibility, and \"on-the-fly\" updates its\n" +
	"\tcluster-wide global (BMD) metadata containing bucket definitions, management policies, and properties.\n" +
	"\tUse this command when you need to:\n" +
	indent1 + "\t  1) create an ais:// bucket in this cluster;\n" +
	indent1 + "\t  2) create a bucket in a remote AIS cluster (e.g., 'ais://@remais/BUCKET');\n" +
	indent1 + "\t  3) set up a cloud bucket with a custom profile and/or endpoint/region;\n" +
	indent1 + "\t  4) set bucket properties before first access;\n" +
	indent1 + "\t  5) attach multiple same-name cloud buckets under different namespaces (e.g., 's3://#ns1/bucket', 's3://#ns2/bucket');\n" +
	indent1 + "\t  6) and finally, register a cloud bucket that is not (yet) accessible (advanced-usage '--skip-lookup' option).\n" +
	indent1 + "Examples:\n" +
	indent1 + "\t- ais create ais://mybucket\t- create AIS bucket 'mybucket' (must be done explicitly);\n" +
	indent1 + "\t- ais create ais://@remais/BUCKET\t- create a bucket in a remote AIS cluster referenced by the cluster's alias or UUID;\n" +
	indent1 + "\t- ais create s3://mybucket\t- add existing cloud (S3) bucket; normally AIS would auto-add it on first access;\n" +
	indent1 + "\t- ais create s3://mybucket --props='extra.aws.profile=prod extra.aws.multipart_size=333M'\t- add S3 bucket using a non-default cloud profile;\n" +
	indent1 + "\t- ais create s3://#myaccount/mybucket --props='extra.aws.profile=swift extra.aws.endpoint=$S3_ENDPOINT'\t- attach S3-compatible bucket via namespace '#myaccount';\n" +
	indent1 + "\t- ais create s3://mybucket --skip-lookup --props='extra.aws.profile=...'\t- advanced: register bucket without verifying its existence/accessibility (use with care);\n" +
	indent1 + "\t- ais create gs://mybucket --skip-lookup --props='extra.gcp.application_creds=/mnt/vault/sa.json'\t- GCS bucket with per-bucket service-account credentials."

// ais cp
//
//nolint:dupword // intentional
const copyBucketObjUsage = "Copy entire bucket, selected objects, or a single object (to select, use '--list', '--template', or '--prefix'),\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\tsingle object examples:\n" +
	indent1 + "\t- 'ais cp ais://src/obj1.tar ais://dst'\t- copy single object to the destination bucket with the same name;\n" +
	indent1 + "\t- 'ais cp ais://src/obj1.tar gs://dst/obj2.tar'\t- copy single object with a new name;\n" +
	indent1 + "\t- 'ais cp ais://src/obj1.tar gs://dst/hi%2?5ahs --encode-obj'\t- same as above with object-name encoding (to handle special symbols);\n" +
	indent1 + "\t- 'ais cp s3://src/img.jpg ais://dst/'\t- copy single Cloud object to AIS bucket;\n" +
	indent1 + "\tbucket to bucket examples:\n" +
	indent1 + "\t- 'ais cp gs://webdataset-coco ais://dst'\t- copy entire Cloud bucket;\n" +
	indent1 + "\t- 'ais cp s3://abc ais://nnn --all'\t- copy Cloud bucket that may _not_ be present in cluster (and create destination if doesn't exist);\n" +
	indent1 + "\t- 'ais cp s3://abc ais://nnn --all --num-workers 16'\t- same as above employing 16 concurrent workers;\n" +
	indent1 + "\t- 'ais cp s3://abc ais://nnn --all --num-workers 16 --prefix dir/subdir/'\t- same as above, but limit copying to a given virtual subdirectory;\n" +
	indent1 + "\t- 'ais cp s3://abc gs://xyz --all'\t- copy Cloud bucket to another Cloud.\n" +
	indent1 + "\tsimilar to prefetch:\n" +
	indent1 + "\t- 'ais cp s3://data s3://data --all'\t- copy remote source (and create namesake destination in-cluster bucket if doesn't exist).\n" +
	indent1 + "\tsynchronize with out-of-band updates:\n" +
	indent1 + "\t- 'ais cp s3://abc ais://nnn --latest'\t- copy Cloud bucket; make sure that already present in-cluster copies are updated to the latest versions;\n" +
	indent1 + "\t- 'ais cp s3://abc ais://nnn --sync'\t- same as above, but in addition delete in-cluster copies that do not exist (any longer) in the remote source.\n" +
	indent1 + "\twith template, prefix, and progress:\n" +
	indent1 + "\t- 'ais cp s3://abc ais://nnn --prepend backup/'\t- copy objects into 'backup/' virtual subdirectory in destination bucket;\n" +
	indent1 + "\t- 'ais cp ais://nnn/111 ais://mmm'\t- copy all ais://nnn objects that match prefix '111';\n" +
	indent1 + "\t- 'ais cp gs://webdataset-coco ais:/dst --template d-tokens/shard-{000000..000999}.tar.lz4'\t- copy up to 1000 objects that share the specified prefix;\n" +
	indent1 + "\t- 'ais cp gs://webdataset-coco ais:/dst --prefix d-tokens/ --progress --all'\t- show progress while copying virtual subdirectory 'd-tokens';\n" +
	indent1 + "\t- 'ais cp gs://webdataset-coco/d-tokens/ ais:/dst --progress --all'\t- same as above;\n" +
	indent1 + "\t- 'ais cp s3://abc/dir/ ais://dst --nr'\t- copy only immediate contents of 'dir/' (non-recursive)."

// ais ls (note duplicated `archExts` constant)
const listAnyUsage = "List buckets, objects in buckets, and files in (.tar, .tgz, .tar.gz, .zip, .tar.lz4)-formatted objects,\n" +
	indent1 + "e.g.:\n" +
	indent1 + "\t* ais ls \t- list all buckets in a cluster (all providers);\n" +
	indent1 + "\t* ais ls ais://abc -props name,size,copies,location \t- list objects with only these specific properties;\n" +
	indent1 + "\t* ais ls ais://abc -props all \t- list objects with all available properties;\n" +
	indent1 + "\t* ais ls ais://abc --page-size 20 --refresh 3s \t- list large bucket (20 items per page), progress every 3s;\n" +
	indent1 + "\t* ais ls ais://abc --page-size 20 --refresh 3 \t- same as above;\n" +
	indent1 + "\t* ais ls ais \t- list all ais buckets;\n" +
	indent1 + "\t* ais ls s3 \t- list all s3 buckets present in the cluster;\n" +
	indent1 + "\t* ais ls s3 --all \t- list all s3 buckets (both in-cluster and remote).\n" +
	indent1 + "list archive contents:\n" +
	indent1 + "\t* ais ls ais://abc/sample.tar --archive \t- list files inside a tar archive;\n" +
	indent1 + "\t* ais ls ais://abc --in-arch-only \t- list only the files inside all archives;\n" +
	indent1 + "list in pages (continues until '--max-pages', '--limit', Ctrl-C, or end of bucket):\n" +
	indent1 + "\t* ais ls s3://abc --paged --limit 1234000 \t- limited paged output (1234 pages), with default properties;\n" +
	indent1 + "\t* ais ls s3://abc --paged --limit 1234000 --nr \t- same as above, non-recursively (skips nested directories);\n" +
	indent1 + "with template, regex, and/or prefix:\n" +
	indent1 + "\t* ais ls gs: --regex \"^abc\" --all \t- list all accessible GCP buckets with names starting with \"abc\";\n" +
	indent1 + "\t* ais ls ais://abc --regex \"\\.md$\" --props size,checksum \t- list markdown files with size and checksum;\n" +
	indent1 + "\t* ais ls gs://abc --template images/ \t- list all objects from virtual subdirectory \"images\";\n" +
	indent1 + "\t* ais ls gs://abc --prefix images/ \t- same as above (for more examples, see '--template' below);\n" +
	indent1 + "\t* ais ls gs://abc/images/ \t- same as above.\n" +
	indent1 + "with in-cluster vs remote content comparison (diff):\n" +
	indent1 + "\t* ais ls s3://abc --check-versions         \t- for each remote object: check for identical in-cluster copy\n" +
	indent1 + "\t  →                                        \t  and show missing objects;\n" +
	indent1 + "\t* ais ls s3://abc --check-versions --cached \t- for each in-cluster object: check for identical remote copy\n" +
	indent1 + "\t  →                                        \t  and show deleted objects.\n" +
	indent1 + "with bucket inventory (fast listing from a pre-built snapshot):\n" +
	indent1 + "\t* ais ls s3://abc --inventory \t- list using native bucket inventory (NBI);\n" +
	indent1 + "\t* ais ls s3://abc --inventory --prefix images/ \t- list only objects under 'images/' prefix;\n" +
	indent1 + "\t* ais ls s3://abc --inventory --nr \t- non-recursive: show immediate files and subdirectories;\n" +
	indent1 + "\t* ais ls s3://abc --inventory --nr --prefix images/ \t- non-recursive listing under 'images/' prefix.\n" +
	indent1 + "with summary (bucket sizes and numbers of objects):\n" +
	indent1 + "\t* ais ls ais://nnn --summary --prefix=aaa/bbb \t- summarize objects matching the given prefix;\n" +
	indent1 + "\t* ais ls ais://nnn/aaa/bbb --summary \t- same as above;\n" +
	indent1 + "\t* 'ais ls ais://nnn --summary --per-target' \t- show per-target object counts, sizes, and shares;\n" +
	indent1 + "\t* ais ls az://azure-bucket --count-only \t- fastest way to count objects in a bucket;\n" +
	indent1 + "\t* ais ls s3 --summary \t- for each s3 bucket: print object count and total size;\n" +
	indent1 + "\t* ais ls s3 --summary --all \t- summary report for all s3 buckets including remote/non-present;\n" +
	indent1 + "\t* ais ls s3 --summary --all --dont-add \t- same, without adding non-present buckets to cluster metadata."

// ais bucket rechunk
const rechunkUsage = "Re-chunk bucket objects to converge them to the bucket's 'chunks' configuration.\n" +
	indent1 + "\tObjects at or above 'chunks.objsize_limit' are split into 'chunks.chunk_size' chunks; smaller objects are restored to monolithic format.\n" +
	indent1 + "\tObjects larger than 'chunks.max_monolithic_size' always remain chunked.\n" +
	indent1 + "\tUse --prefix to convert incrementally.\n" +
	indent1 + "\tBy default, rechunk operates only on in-cluster (cached) objects; use --sync-remote to also update remote backend."

// ais bucket shard-index
// Parent command groups the shard-index lifecycle.
// TODO: add shard-index rm subcommand to remove existing shard indexes.
const shardIndexUsage = "Manage shard indexes for TAR objects and fast random access into archives.\n" +
	indent1 + "\tSubcommands:\n" +
	indent1 + "\t- build\t- build a shard index for each TAR object in a bucket;\n" +
	indent1 + "\t- summary\t- summarize TAR objects and their shard-index coverage."

// ais bucket shard-index build
const shardIndexBuildUsage = "Build a shard index for each TAR object in a bucket (for fast random access into archives).\n" +
	indent1 + "\tNon-TAR objects are skipped; stale indexes (e.g., after re-upload) are automatically re-indexed.\n" +
	indent1 + "e.g.:\n" +
	indent1 + "\t- 'ais bucket shard-index build ais://nnn'\t- index all TAR objects in 'ais://nnn';\n" +
	indent1 + "\t- 'ais bucket shard-index build ais://nnn --prefix shards/'\t- only index TAR objects under 'shards/';\n" +
	indent1 + "\t- 'ais bucket shard-index build ais://nnn --num-workers 16'\t- run with 16 concurrent workers;\n" +
	indent1 + "\t- 'ais bucket shard-index build ais://nnn --skip-verify'\t- fast re-run: trust existing indexes without re-verifying;\n" +
	indent1 + "\t- 'ais bucket shard-index build ais://nnn --wait'\t- start and wait for the job to finish."

// ais bucket shard-index summary
const shardIndexSummaryUsage = "Summarize TAR objects in a bucket and their shard-index coverage.\n" +
	indent1 + "\tOnly local in-cluster objects are summarized.\n" +
	indent1 + "e.g.:\n" +
	indent1 + "\t- 'ais bucket shard-index summary ais://nnn'\t- summarize all TAR objects in 'ais://nnn';\n" +
	indent1 + "\t- 'ais bucket shard-index summary ais://nnn --prefix shards/'\t- summarize only TAR objects under 'shards/';\n" +
	indent1 + "\t- 'ais bucket shard-index summary ais://nnn/shards/'\t- same as above;\n" +
	indent1 + "\t- 'ais bucket shard-index summary ais://nnn --refresh 1s'\t- print periodic progress while summarizing."

// ais bucket ... props
const bpropsUsage = "Show, update or reset bucket properties; 'show' and 'set' are optional, e.g.:\n" +
	indent1 + "\t- 'ais bucket props ais://nnn'\t- show all properties;\n" +
	indent1 + "\t- 'ais bucket props ais://nnn chunks --json'\t- show 'chunks' section in JSON;\n" +
	indent1 + "\t- 'ais bucket props ais://nnn mirror.copies'\t- show one property;\n" +
	indent1 + "\t- 'ais bucket props ais://nnn mirror.enabled=true mirror.copies=2'\t- update (same as 'ais bucket props set');\n" +
	indent1 + "\t- 'ais bucket props reset ais://nnn'\t- reset to cluster defaults.\n" +
	nvUsageRef

const setBpropsUsage = "Update bucket properties; the command accepts both JSON-formatted input and plain name=value pairs,\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\t* ais bucket props set ais://nnn backend_bck=s3://mmm\n" +
	indent1 + "\t* ais bucket props set ais://nnn backend_bck=none\n" +
	indent1 + "\t* ais bucket props set gs://vvv versioning.validate_warm_get=false versioning.synchronize=true\n" +
	indent1 + "\t* ais bucket props set gs://vvv mirror.enabled=true mirror.copies=4 checksum.type=md5\n" +
	indent1 + "\t* ais bucket props set s3://mmm ec.enabled true ec.data_slices 6 ec.parity_slices 4 --force\n" +
	indent1 + "\t* ais bucket props set ais://nnn chunks.chunk_size=16MiB chunks.objsize_limit=50MiB\n" +
	indent1 + "\t* ais bucket props set ais://nnn extra.custom=\"owner:team-a; project:research\"\n" +
	indent1 + "\t* ais bucket props set ais://nnn access=\"GET PUT HEAD-OBJECT\" checksum.type=md5\n" +
	indent1 + "\t* ais bucket props set s3://mmm extra.aws.endpoint=\"\"\n" +
	indent1 + "\t* ais bucket props set ais://nnn '{\"mirror\":{\"enabled\":true,\"copies\":2}}'\n" +
	indent1 + "\tNotes:\n" +
	indent1 + "\t* a 'chunks' change that requires chunking monolithic objects (e.g., lowering 'chunks.objsize_limit') starts rechunk of those objects\n" +
	indent1 + "\t* for details and many more examples, see docs/cli/bucket.md\n" +
	indent1 + "\t* to show bucket properties (names and current values), use 'ais bucket show'\n" +
	indent1 + "\t* 'extra.custom' is an opaque string (up to 128 characters) for per-bucket user-defined metadata\n" +
	nvUsageRef

// ais evict
const evictUsage = "Evict one remote bucket, multiple remote buckets, or\n" +
	indent1 + "\tselected objects in a given remote bucket or buckets,\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\t- evict gs://abc\t- evict entire bucket from aistore: remove all \"cached\" gs://abc objects _and_ bucket metadata;\n" +
	indent1 + "\t- evict gs://abc --keep-md\t- same as above but keep bucket metadata;\n" +
	indent1 + "\t- evict gs:\t- evict all GCP buckets from the cluster;\n" +
	indent1 + "\t- evict --all\t- evict all remote buckets from the cluster (prompts for confirmation);\n" +
	indent1 + "\t- evict --all --keep-md\t- evict all remote buckets but keep their metadata (prompts for confirmation);\n" +
	indent1 + "\t- evict gs://abc --prefix images/\t- evict all gs://abc objects from the virtual subdirectory \"images\";\n" +
	indent1 + "\t- evict gs://abc/images/\t- same as above;\n" +
	indent1 + "\t- evict gs://abc/images/ --nr\t- same as above, but do not recurse into virtual subdirs;\n" +
	indent1 + "\t- evict gs://abc --template images/\t- same as above;\n" +
	indent1 + "\t- evict gs://abc --template \"shard-{0000..9999}.tar.lz4\"\t- evict the matching range (prefix + brace expansion);\n" +
	indent1 + "\t- evict \"gs://abc/shard-{0000..9999}.tar.lz4\"\t- same as above (notice BUCKET/TEMPLATE argument in quotes)\n" +
	indent1 + "\tNOTE: When evicting multiple buckets, --yes flag is ignored for safety reasons."

// flags
var (
	lsCmdFlags = []cli.Flag{
		allObjsOrBcksFlag,
		headObjPresentFlag,
		listCachedFlag,
		listNotCachedFlag,
		nameOnlyFlag,
		objPropsFlag,
		regexLsAnyFlag,
		templateFlag,
		listObjPrefixFlag,
		pageSizeFlag,
		pagedFlag,
		objLimitFlag,
		refreshFlag,
		showUnmatchedFlag,
		noHeaderFlag,
		noFooterFlag,
		maxPagesFlag,
		startAfterFlag,
		bckSummaryFlag,
		bsummPerTargetFlag,
		nonRecursFlag,
		noDirsFlag,
		dontHeadRemoteFlag,
		dontAddRemoteFlag,
		listArchFlag,
		listInArchOnlyFlag,
		unitsFlag,
		silentFlag,
		dontWaitFlag,
		diffFlag,
		countAndTimeFlag,
		// bucket inventory
		nbiFlag,
		nbiNameFlag,
		// alias for 'ais object show'
		encodeObjnameFlag,
		// 4.0
		chunkedColumnFlag,
	}

	bucketCmdsFlags = map[string][]cli.Flag{
		commandCreate: {
			ignoreErrorFlag,
			bucketPropsFlag,
			forceFlag,
			dontHeadRemoteFlag,
		},
		commandRemove: {
			ignoreErrorFlag,
			yesFlag,
			rmAllBucketsFlag,
		},
		commandCopy: {
			listFlag,
			templateFlag,
			numWorkersFlag,
			verbObjPrefixFlag,
			copyAllObjsFlag,
			continueOnErrorFlag,
			forceFlag,
			copyDryRunFlag,
			copyPrependFlag,
			progressFlag,
			refreshFlag,
			waitFlag,
			waitJobXactFinishedFlag,
			latestVerFlag,
			syncFlag,
			nonRecursFlag, // (embedded prefix dopOLTP)
			nonverboseFlag,
		},
		commandRename: {
			waitFlag,
			waitJobXactFinishedFlag,
			nonverboseFlag,
			dontHeadRemoteFlag,
		},
		commandEvict: append(
			listRangeProgressWaitFlags,
			keepMDFlag,
			verbObjPrefixFlag, // to disambiguate bucket/prefix vs bucket/objName
			dryRunFlag,
			nonRecursFlag, // (embedded prefix dopOLTP)
			verboseFlag,   // NIY
			nonverboseFlag,
			dontHeadRemoteFlag,
			evictAllBucketsFlag,
			yesFlag,
		),
		// 'set' falls back to showing properties: include show flags
		cmdSetBprops: {
			forceFlag,
			jsonFlag,
			compactPropFlag,
			noHeaderFlag,
		},
		// 'ais bucket props' (show or set; see bpropsHandler)
		cmdProps: {
			forceFlag,
			jsonFlag,
			compactPropFlag,
			noHeaderFlag,
			addRemoteFlag,
		},
		cmdResetBprops: {},

		cmdLRU: {
			enableFlag,
			disableFlag,
		},
		commandRechunk: {
			verbObjPrefixFlag,
			syncRemoteFlag,
			continueOnErrorFlag,
			yesFlag,
			waitFlag,
			waitJobXactFinishedFlag,
		},
		cmdShardIndexBuild: {
			verbObjPrefixFlag,
			nonRecursFlag, // TODO: wire into shard-index build handler (non-recursive prefix walk)
			numWorkersFlag,
			skipVerifyFlag,
			shardIdxCacheFlag,
			waitFlag,
			waitJobXactFinishedFlag,
			nonverboseFlag,
		},
		cmdSummary: {
			verbObjPrefixFlag,
			refreshFlag,
			unitsFlag,
			dontWaitFlag,
			noHeaderFlag,
		},
	}
)

// commands
var (
	bucketsObjectsCmdList = cli.Command{
		Name:         commandList,
		Usage:        listAnyUsage,
		ArgsUsage:    lsAnyCommandArgument,
		Flags:        sortFlags(lsCmdFlags),
		Action:       listAnyHandler,
		BashComplete: bucketCompletions(bcmplop{}),
	}

	bucketCmdLRU = cli.Command{
		Name:         cmdLRU,
		Usage:        "Show bucket's LRU configuration; enable or disable LRU eviction",
		ArgsUsage:    optionalBucketArgument,
		Flags:        sortFlags(bucketCmdsFlags[cmdLRU]),
		Action:       lruBucketHandler,
		BashComplete: bucketCompletions(bcmplop{}),
	}
	bucketObjCmdEvict = cli.Command{
		Name:         commandEvict,
		Usage:        evictUsage,
		ArgsUsage:    "BUCKET[/OBJECT_NAME or /TEMPLATE] [BUCKET[/OBJECT_NAME or /TEMPLATE] ...] | --all",
		Flags:        sortFlags(bucketCmdsFlags[commandEvict]),
		Action:       evictHandler,
		BashComplete: bucketCompletions(bcmplop{multiple: true}),
	}
	bucketObjCmdCopy = cli.Command{
		Name:         commandCopy,
		Usage:        copyBucketObjUsage,
		ArgsUsage:    bucketObjectSrcArgument + " " + bucketDstArgument,
		Flags:        sortFlags(bucketCmdsFlags[commandCopy]),
		Action:       copyBucketHandler,
		BashComplete: manyBucketsCompletions([]cli.BashCompleteFunc{}, 0),
	}
	bucketCmdRename = cli.Command{
		Name:         commandRename,
		Usage:        "Rename (move) ais bucket",
		ArgsUsage:    bucketArgument + " " + bucketNewArgument,
		Flags:        sortFlags(bucketCmdsFlags[commandRename]),
		Action:       mvBucketHandler,
		BashComplete: manyBucketsCompletions([]cli.BashCompleteFunc{}, 0),
	}
	bucketCmdSetProps = cli.Command{
		Name:      cmdSetBprops,
		Usage:     setBpropsUsage,
		ArgsUsage: bucketPropsArgument,
		Flags:     sortFlags(bucketCmdsFlags[cmdSetBprops]),
		Action:    setPropsHandler,
		BashComplete: bucketCompletions(
			bcmplop{additionalCompletions: []cli.BashCompleteFunc{bpropCompletions}},
		),
	}
	shardIndexBuildCmd = cli.Command{
		Name:         cmdShardIndexBuild,
		Usage:        shardIndexBuildUsage,
		ArgsUsage:    bucketArgument,
		Flags:        sortFlags(bucketCmdsFlags[cmdShardIndexBuild]),
		Action:       shardIndexBuildHandler,
		BashComplete: bucketCompletions(bcmplop{}),
	}

	bucketCmd = cli.Command{
		Name:  commandBucket,
		Usage: "Create and destroy buckets, list bucket's content, show existing buckets and their properties",
		Subcommands: []cli.Command{
			bucketsObjectsCmdList,
			showCmdStgSummary,
			scrubCmd,
			bucketCmdLRU,
			bucketObjCmdEvict,
			objectCmdPrefetch,
			{
				Name:      apc.ActRechunk,
				Usage:     rechunkUsage,
				ArgsUsage: bucketArgument,
				Flags:     sortFlags(bucketCmdsFlags[apc.ActRechunk]),
				Action:    rechunkBucketHandler,
			},
			{
				Name:  commandShardIndex,
				Usage: shardIndexUsage,
				Subcommands: []cli.Command{
					shardIndexBuildCmd,
					{
						Name:         cmdSummary,
						Usage:        shardIndexSummaryUsage,
						ArgsUsage:    bucketArgument + " [JOB_ID]",
						Flags:        sortFlags(bucketCmdsFlags[cmdSummary]),
						Action:       shardIndexSummaryHandler,
						BashComplete: bucketCompletions(bcmplop{}),
					},
				},
			},
			makeAlias(&showCmdBucket, &mkaliasOpts{newName: commandShow}),
			{
				Name:      commandCreate,
				Usage:     createBucketUsage,
				ArgsUsage: bucketsArgument,
				Flags:     sortFlags(bucketCmdsFlags[commandCreate]),
				Action:    createBucketHandler,
			},
			bucketObjCmdCopy,
			makeAlias(&archBucketCmd, &mkaliasOpts{
				newName:  commandArch,
				aliasFor: joinCommandWords(commandArch, commandBucket),
				replace:  cos.StrKVs{joinCommandWords(commandArch, commandBucket): joinCommandWords(commandBucket, commandArch)},
			}),
			makeAlias(&bckCmdETL, &mkaliasOpts{
				newName:  commandETL,
				aliasFor: joinCommandWords(commandETL, commandBucket),
				replace:  cos.StrKVs{joinCommandWords(commandETL, commandBucket): joinCommandWords(commandBucket, commandETL)},
			}),
			bucketCmdRename,
			{
				Name:      commandRemove,
				Usage:     "Remove AIS buckets; use '--all' to remove all AIS buckets, '--yes' to skip confirmation",
				ArgsUsage: "BUCKET [BUCKET...] | --all",
				Flags:     sortFlags(bucketCmdsFlags[commandRemove]),
				Action:    removeBucketHandler,
				BashComplete: bucketCompletions(bcmplop{
					multiple: true, provider: apc.AIS,
				}),
			},
			{
				Name:         cmdProps,
				Usage:        bpropsUsage,
				ArgsUsage:    bpropsArgument,
				Flags:        sortFlags(bucketCmdsFlags[cmdProps]),
				Action:       bpropsHandler,
				BashComplete: bpropsCmdCompletions,
				Subcommands: []cli.Command{
					bucketCmdSetProps,
					{
						Name:      cmdResetBprops,
						Usage:     "Reset bucket properties",
						ArgsUsage: bucketPropsArgument,
						Flags:     sortFlags(bucketCmdsFlags[cmdResetBprops]),
						Action:    resetPropsHandler,
						BashComplete: bucketCompletions(
							bcmplop{additionalCompletions: []cli.BashCompleteFunc{bpropCompletions}},
						),
					},
					makeAlias(&showCmdBucket, &mkaliasOpts{newName: commandShow}),
				},
			},
		},
	}
)

//
// createBucketHandler
//

func createBucketHandler(c *cli.Context) error {
	var props *cmn.BpropsToSet
	if flagIsSet(c, bucketPropsFlag) {
		propSingleBck, _, err := _parseBprops(c)
		if err != nil {
			return err
		}
		props = propSingleBck
		props.Force = flagIsSet(c, forceFlag)
	}
	buckets, err := bucketsFromArgsOrEnv(c)
	if err != nil {
		return err
	}
	dontHeadRemote := flagIsSet(c, dontHeadRemoteFlag)
	for _, bck := range buckets {
		if err := createBucket(c, bck, props, dontHeadRemote); err != nil {
			return err
		}
	}
	return nil
}

//
// mvBucketHandler
//

func mvBucketHandler(c *cli.Context) error {
	bckFrom, bckTo, _, _, err := parseFromToURIs(c, bucketArgument, bucketNewArgument, 0 /*shift*/, false, false /*optional src, dst oname*/)
	if err != nil {
		return err
	}
	if bckFrom.Equal(&bckTo) {
		return incorrectUsageMsg(c, errFmtSameBucket, commandRename, bckTo.Cname(""))
	}
	return mvBucket(c, bckFrom, bckTo)
}

//
// removeBucketHandler
//

func removeBucketHandler(c *cli.Context) error {
	if flagIsSet(c, rmAllBucketsFlag) {
		return removeAllBuckets(c)
	}
	return removeSpecificBuckets(c)
}

func removeAllBuckets(c *cli.Context) error {
	if c.NArg() > 0 {
		return incorrectUsageMsg(c, "cannot specify bucket name(s) with --all flag")
	}

	// Only AIS buckets can be removed
	qbck := cmn.QueryBcks{Provider: apc.AIS}
	bcks, err := api.ListBuckets(apiBP, qbck, apc.FltExists)
	if err != nil {
		return V(err)
	}

	if len(bcks) == 0 {
		fmt.Fprintln(c.App.Writer, "No AIS buckets to remove")
		return nil
	}

	// --yes flag is ignored for safety reasons
	if flagIsSet(c, yesFlag) {
		actionWarn(c, "The --yes flag is ignored when removing all buckets for safety reasons")
	}

	// Always require phrase confirmation for --all operations, even with --yes flag
	if !_confirmRemoval(c, bcks) {
		return nil
	}

	return _destroyAllBuckets(c, bcks)
}

func removeSpecificBuckets(c *cli.Context) error {
	buckets, err := bucketsFromArgsOrEnv(c)
	if err != nil {
		return err
	}

	bck, err := destroyBuckets(c, buckets)
	if err == nil {
		return nil
	}

	if herr := cmn.AsErrHTTP(err); herr != nil && herr.TypeCode == "ErrUnsupp" {
		return fmt.Errorf("%v\n(Tip: did you want to evict '%s' from aistore?)", err, bck.Cname(""))
	}
	return err
}

func _confirmRemoval(c *cli.Context, bcks cmn.Bcks) bool {
	// Show bucket list
	fmt.Fprintf(c.App.Writer, "Found %d AIS bucket(s) to remove:\n", len(bcks))

	for _, bck := range bcks {
		fmt.Fprintf(c.App.Writer, "  - %s\n", bck.Cname(""))
	}

	warning := "This action cannot be undone"
	prompt := "This operation will PERMANENTLY DELETE all listed buckets and their data"
	return confirmWithPhrase(c, "DELETE", prompt, warning)
}

// destroyBucket contains the core logic for destroying a single bucket
func destroyBucket(c *cli.Context, bck cmn.Bck) error {
	err := api.DestroyBucket(apiBP, bck)
	if err == nil {
		fmt.Fprintf(c.App.Writer, "%q destroyed\n", bck.Cname(""))
		return nil
	}
	if cmn.IsStatusNotFound(err) {
		err := &errDoesNotExist{what: "bucket", name: bck.Cname("")}
		if !flagIsSet(c, ignoreErrorFlag) {
			return err
		}
		fmt.Fprintln(c.App.ErrWriter, err)
		return nil
	}
	return err
}

// _destroyAllBuckets removes all buckets without individual confirmations
func _destroyAllBuckets(c *cli.Context, buckets []cmn.Bck) error {
	for i := range buckets {
		bck := buckets[i]
		if err := destroyBucket(c, bck); err != nil {
			return err
		}
	}
	return nil
}

//
// rechunkBucketHandler
//

func rechunkBucketHandler(c *cli.Context) error {
	if c.NArg() == 0 {
		return incorrectUsageMsg(c, "missing bucket name")
	}

	bck, objName, err := parseBckObjURI(c, c.Args().Get(0), true /*optObjName*/)
	if err != nil {
		return err
	}

	prefix, err := parseBckObjPrefix(c, objName)
	if err != nil {
		return err
	}

	// Start rechunk
	syncRemote := flagIsSet(c, syncRemoteFlag)
	if syncRemote && !bck.IsRemote() {
		return fmt.Errorf("--sync-remote flag only applies to buckets with remote backend (have %s)", bck.Cname(""))
	}
	if !flagIsSet(c, yesFlag) {
		props, err := headBucket(bck, false /* don't add */)
		if err != nil {
			return err
		}
		fmt.Fprint(c.App.Writer, "Rechunk configuration:\n")
		fmt.Fprintf(c.App.Writer, "\tchunk_size:\t%s\n", cos.ToSizeIEC(int64(props.Chunks.ChunkSize), 0))
		fmt.Fprintf(c.App.Writer, "\tobjsize_limit:\t%s%s\n", cos.ToSizeIEC(int64(props.Chunks.ObjSizeLimit), 0),
			cos.Ternary(!props.Chunks.AutoEnabled(), " (chunking disabled)", ""))
		if !confirm(c, "Proceed with these values?") {
			return errors.New("operation canceled")
		}
	}
	msg := &apc.RechunkMsg{
		Prefix:          prefix,
		SyncRemote:      syncRemote,
		ContinueOnError: flagIsSet(c, continueOnErrorFlag),
	}
	xid, err := api.RechunkBucket(apiBP, bck, msg)
	if err != nil {
		return V(err)
	}

	// Prepare message
	_, xname := xact.GetKindName(apc.ActRechunk)
	text := fmt.Sprintf("%s: %s", xact.Cname(xname, xid), bck.Cname(""))
	if prefix != "" {
		text += fmt.Sprintf(" (prefix: %q)", prefix)
	}

	// Check wait flags
	if !flagIsSet(c, waitFlag) && !flagIsSet(c, waitJobXactFinishedFlag) {
		actionDone(c, text+". "+toMonitorMsg(c, xid, ""))
		return nil
	}
	return waitJob(c, xname, xid, bck)
}

//
// shardIndexBuildHandler: 'ais bucket shard-index build BUCKET'
//

func shardIndexBuildHandler(c *cli.Context) error {
	if c.NArg() == 0 {
		return incorrectUsageMsg(c, "missing bucket name")
	}

	bck, objName, err := parseBckObjURI(c, c.Args().Get(0), true /*optObjName*/)
	if err != nil {
		return err
	}

	prefix, err := parseBckObjPrefix(c, objName)
	if err != nil {
		return err
	}

	msg := &apc.IndexShardMsg{
		Prefix:     prefix,
		NumWorkers: parseIntFlag(c, numWorkersFlag),
		SkipVerify: flagIsSet(c, skipVerifyFlag),
		Cache:      flagIsSet(c, shardIdxCacheFlag),
	}
	xid, err := api.IndexBucketShards(apiBP, bck, msg)
	if err != nil {
		return V(err)
	}

	_, xname := xact.GetKindName(apc.ActIndexShard)
	if flagIsSet(c, waitFlag) || flagIsSet(c, waitJobXactFinishedFlag) {
		return waitJob(c, xname, xid, bck)
	}
	if flagIsSet(c, nonverboseFlag) {
		fmt.Fprintln(c.App.Writer, xid)
		return nil
	}
	text := fmt.Sprintf("%s: %s", xact.Cname(xname, xid), bck.Cname(""))
	if prefix != "" {
		text += fmt.Sprintf(" (prefix: %q)", prefix)
	}
	actionDone(c, text+". "+toMonitorMsg(c, xid, ""))
	return nil
}

//
// resetPropsHandler
//

func resetPropsHandler(c *cli.Context) error {
	bck, err := parseBckURI(c, c.Args().Get(0), false)
	if err != nil {
		return err
	}
	xid, err := api.ResetBucketProps(apiBP, bck)
	if err != nil {
		return V(err)
	}
	actionDone(c, "Bucket props successfully reset to cluster defaults")
	if xid != "" {
		actionDonef(c, "Started job %s. %s", xid, toMonitorMsg(c, xid, ""))
	}
	return nil
}

//
// lruBucketHandler
//

func lruBucketHandler(c *cli.Context) error {
	bck, err := parseBckURI(c, c.Args().Get(0), false)
	if err != nil {
		return err
	}
	var p *cmn.Bprops
	if p, err = headBucket(bck, true /* don't add */); err != nil {
		return err
	}
	defProps, err := defaultBckProps(bck)
	if err != nil {
		return err
	}
	if flagIsSet(c, enableFlag) {
		return toggleLRU(c, bck, p, true)
	}
	if flagIsSet(c, disableFlag) {
		return toggleLRU(c, bck, p, false)
	}
	return headBckTable(c, p, defProps, "lru")
}

func toggleLRU(c *cli.Context, bck cmn.Bck, p *cmn.Bprops, toggle bool) (err error) {
	const fmts = "Bucket %q: LRU is already %s, nothing to do\n"
	if toggle && p.LRU.Enabled {
		fmt.Fprintf(c.App.Writer, fmts, bck.Cname(""), "enabled")
		return
	}
	if !toggle && !p.LRU.Enabled {
		fmt.Fprintf(c.App.Writer, fmts, bck.Cname(""), "disabled")
		return
	}
	toggledProps, err := cmn.NewBpropsToSet(cos.StrKVs{"lru.enabled": strconv.FormatBool(toggle)})
	if err != nil {
		return
	}
	return updateBckProps(c, bck, p, toggledProps)
}

// show or update bucket properties, with 'show' and 'set' optional:
// - bucket alone, or bucket and a single property name or section: show
// - otherwise: set (same as 'ais bucket props set')
// - run the selected subcommand: unlike this (parent) command, subcommands accept flags after arguments
func bpropsHandler(c *cli.Context) error {
	var (
		flags = bucketCmdsFlags[cmdProps]
		args  = make([]string, 0, c.NArg())
	)
	for _, arg := range c.Args() {
		if !isCmdFlag(flags, arg) {
			args = append(args, arg)
		}
	}
	sub, subFlags := cmdSetBprops, bucketCmdsFlags[cmdSetBprops]
	if len(args) <= 1 || (len(args) == 2 && nvEqual(args[1]) < 0 && !isJSON(args[1])) {
		sub, subFlags = commandShow, showCmdsFlags[cmdBucket]
	}
	// flags given before arguments were consumed by this command: pass on those the subcommand defines
	rerun := []string{c.App.Name, sub}
	for _, f := range flags {
		if flagIsSet(c, f) && slices.Contains(subFlags, f) {
			rerun = append(rerun, flagPrefix+fl1n(f.GetName()))
		}
	}
	return c.App.Run(append(rerun, c.Args()...))
}

// whether arg is one of the given (boolean) flags
func isCmdFlag(flags []cli.Flag, arg string) bool {
	if !strings.HasPrefix(arg, "-") {
		return false
	}
	name := strings.TrimLeft(arg, "-")
	for _, f := range flags {
		if slices.Contains(splitCsv(f.GetName()), name) {
			return true
		}
	}
	return false
}

//
// setPropsHandler
//

func setPropsHandler(c *cli.Context) error {
	var (
		currBprops *cmn.Bprops
		nvs        cos.StrKVs       // user specified
		newBprops  *cmn.BpropsToSet // API structure to set
	)

	bck, err := parseBckURI(c, c.Args().Get(0), false)
	if err != nil {
		return err
	}
	if currBprops, err = headBucket(bck, false /* don't add */); err != nil {
		return err
	}
	newBprops, nvs, err = _parseBprops(c)
	if err == nil {
		newBprops.Force = flagIsSet(c, forceFlag)
		err = updateBckProps(c, bck, currBprops, newBprops)
		if err != nil {
			return err
		}
		// feature flags: show all w/ descriptions
		if _, ok := nvs[featureFlagsJname]; ok && newBprops.Features != nil {
			err = printFeatVerbose(c, *newBprops.Features, true /*bucket scope*/)
		}
		return err
	}

	// [usability] try to help
	var (
		section = c.Args().Get(1)
		isValid bool
	)
	if section != "" {
		opts := cmn.IterOpts{OnlyRead: true}
		cmn.IterFields(&cmn.BpropsToSet{}, func(tag string, _ cmn.IterField) (e error, f bool) {
			if strings.Contains(tag, section) {
				isValid = true
			}
			return
		}, opts)
	}
	if section == "" || isValid {
		if errV := showBucketProps(c); errV == nil {
			return nil
		}
	}

	return fmt.Errorf("%v%s", err, examplesBckSetProps)
}

func updateBckProps(c *cli.Context, bck cmn.Bck, currBprops *cmn.Bprops, updateProps *cmn.BpropsToSet) error {
	// apply updated props
	allNewBprops := currBprops.Clone()
	allNewBprops.Apply(updateProps)

	// check for changes
	if allNewBprops.Equal(currBprops) {
		displayPropsEqMsg(c, bck)
		return nil
	}

	// do
	xid, err := api.SetBucketProps(apiBP, bck, updateProps)
	if err != nil {
		if herr, ok := err.(*cmn.ErrHTTP); ok && herr.Status == http.StatusNotFound {
			return herr
		}
		helpMsg := fmt.Sprintf("To show bucket properties, run '%s %s %s %s'",
			cliName, commandShow, cmdBucket, bck.Cname(""))
		return newAdditionalInfoError(err, helpMsg)
	}

	_showDiff(c, currBprops, allNewBprops)

	actionDone(c, "\nBucket props successfully updated.")
	if xid != "" {
		actionDonef(c, "Started job %s. %s", xid, toMonitorMsg(c, xid, ""))
	}
	return nil
}

func _showDiff(c *cli.Context, currBprops, newBprops *cmn.Bprops) {
	var (
		newPropList  = bckPropList(newBprops, true)
		origPropList = bckPropList(currBprops, true)
	)
	for _, np := range newPropList {
		var found bool
		for _, op := range origPropList {
			if np.Name != op.Name {
				continue
			}
			found = true
			if np.Value != op.Value {
				fmt.Fprintf(c.App.Writer, "%q set to: %q (was: %q)\n", np.Name, _clearFmt(np.Value), _clearFmt(op.Value))
			}
		}
		if !found && np.Value != "" {
			fmt.Fprintf(c.App.Writer, "%q set to: %q (was: n/a)\n", np.Name, _clearFmt(np.Value))
		}
	}

	// feature flags: show all w/ descriptions
	if len(newPropList) == 1 && newPropList[0].Name == featureFlagsJname {
		err := printFeatVerbose(c, newBprops.Features, true /*bucket scope*/)
		debug.AssertNoErr(err)
	}
}

func _parseBprops(c *cli.Context) (props *cmn.BpropsToSet, nvs cos.StrKVs, err error) {
	propArgs := c.Args().Tail()

	if c.Command.Name == commandCreate {
		inputProps := parseStrFlag(c, bucketPropsFlag)
		if isJSON(inputProps) {
			err := jsoniter.Unmarshal([]byte(inputProps), &props)
			return props, nil, err
		}
		propArgs = splitNVArgs(inputProps)
	}

	if len(propArgs) == 1 && isJSON(propArgs[0]) {
		err := jsoniter.Unmarshal([]byte(propArgs[0]), &props)
		return props, nil, err
	}

	if len(propArgs) == 0 {
		return nil, nil, missingArgumentsError(c, "property name=value pairs")
	}

	// command line => key/val pairs
	nvs, err = makeBckPropPairs(propArgs)
	if err != nil {
		return nil, nil, err
	}
	if err = reformatBackendProps(c, nvs); err != nil {
		return nil, nvs, err
	}

	// key/val pairs => cmn.BpropsToSet
	props, err = cmn.NewBpropsToSet(nvs)
	return props, nvs, err
}

func displayPropsEqMsg(c *cli.Context, bck cmn.Bck) {
	args := c.Args().Tail()
	if len(args) == 1 && !isJSON(args[0]) {
		fmt.Fprintf(c.App.Writer, "Bucket %q: property %q, nothing to do\n", bck.Cname(""), args[0])
		return
	}
	fmt.Fprintf(c.App.Writer, "Bucket %q already has the same values of props, nothing to do\n", bck.Cname(""))
}

// in particular, clear feature formatting (see _toStr() in utils.go)
func _clearFmt(v string) string {
	if v == "" {
		return v
	}
	if !strings.Contains(v, "\n") && !strings.Contains(v, "\t") {
		return v
	}
	nv := strings.ReplaceAll(v, "\n", "")
	return strings.ReplaceAll(nv, "\t", "")
}

//
// listAnyHandler (buckets and objects)
//

func listAnyHandler(c *cli.Context) error {
	if flagIsSet(c, bsummPerTargetFlag) {
		if !flagIsSet(c, bckSummaryFlag) {
			return incorrectUsageMsg(c, "%s requires %s", qflprn(bsummPerTargetFlag), qflprn(bckSummaryFlag))
		}
		if c.NArg() > 1 {
			return incorrectUsageMsg(c, "", c.Args()[1:])
		}
		for _, flag := range c.Command.Flags {
			if !flagIsSet(c, flag) || fl1n(flag.GetName()) == bckSummaryFlag.Name || fl1n(flag.GetName()) == fl1n(noFooterFlag.Name) {
				continue
			}
			if !slices.ContainsFunc(storageSummFlags, func(f cli.Flag) bool { return fl1n(f.GetName()) == fl1n(flag.GetName()) }) {
				return incorrectUsageMsg(c, "%s is not supported with %s", qflprn(flag), qflprn(bsummPerTargetFlag))
			}
		}
		return summaryStorageHandler(c)
	}
	var (
		opts = cmn.ParseURIOpts{IsQuery: true}
		uri  = c.Args().Get(0)
	)
	uri = preparseBckObjURI(uri)
	bck, objName, err := cmn.ParseBckObjectURI(uri, opts) // `ais ls` with no args - is Ok

	if err != nil {
		if errV := errBucketNameInvalid(c, uri, err); errV != nil {
			return errV
		}
		// (e.g. 'ais ls object ais://blah ...')
		if cmn.IsErrEmptyProvider(err) {
			uri = c.Args().Get(1)
			var err2 error
			actionWarnf(c, "word %q is misplaced, see 'ais ls --help' for details", c.Args().Get(0))
			bck, objName, err2 = cmn.ParseBckObjectURI(uri, opts)
			if err2 == nil {
				goto proceed
			}
		}
		return err
	}
proceed:
	listArch := flagIsSet(c, listArchFlag) || flagIsSet(c, listInArchOnlyFlag)
	switch {
	case objName != "" && flagIsSet(c, diffFlag):
		// --diff forces default case (see below)
		prefix := objName
		return listObjects(c, bck, prefix, listArch, true /*print empty*/)

	case objName != "":
		// (1) list archive, or
		// (2) show (as in: HEAD) specified object, or
		// (3) show part of a bucket that matches prefix = objName, or
		// (4) summarize part of a bucket that --/--
		if listArch {
			// (1)
			return listArchHandler(c)
		}
		if _, err := headBucket(bck, true /* don't add */); err != nil {
			return err
		}
		notfound, err := showObjProps(c, bck, objName, true /*silent*/)
		if err == nil {
			// (2)
			if _, errV := archive.Mime("", objName); errV == nil {
				fmt.Fprintf(c.App.Writer, "\n('ais ls %s %s' to list archived contents, %s for details)\n",
					bck.Cname(objName), flprn(listArchFlag), qflprn(cli.HelpFlag))
			}
		} else if notfound {
			if !flagIsSet(c, bckSummaryFlag) {
				// (3)
				prefix := objName
				if errV := listObjects(c, bck, prefix, false /*list arch*/, false /*print empty*/); errV == nil {
					return nil
				}
			} else if !flagIsSet(c, listObjPrefixFlag) { // summarize buckets w/ prefix embedded; TODO: warn --all
				// (4)
				lsb, err := _newLsbCtx(c)
				if err != nil {
					return err
				}
				lsb.prefix = objName
				if lsb.all && (bck.Provider != apc.AIS || !bck.Ns.IsGlobal()) {
					lsb.countRemote(c)
				}
				_ = listBckTable(c, cmn.QueryBcks(bck), cmn.Bcks{bck}, lsb)
				return nil
			}
		}
		return err

	case flagIsSet(c, bckSummaryFlag): // summarize buckets
		lsb, err := _newLsbCtx(c)
		if err != nil {
			return err
		}
		if lsb.all && (bck.Provider != apc.AIS || !bck.Ns.IsGlobal()) {
			lsb.countRemote(c)
		}
		if bck.Name != "" {
			_ = listBckTable(c, cmn.QueryBcks(bck), cmn.Bcks{bck}, lsb)
			return nil
		}
		return listOrSummBuckets(c, cmn.QueryBcks(bck), lsb)

	case bck.Name == "": // list buckets
		lsb, err := _newLsbCtx(c)
		if err != nil {
			return err
		}
		return listOrSummBuckets(c, cmn.QueryBcks(bck), lsb)

	default: // list objects
		prefix := parseStrFlag(c, listObjPrefixFlag)
		return listObjects(c, bck, prefix, listArch, true /*print empty*/)
	}
}

////////////
// lsbCtx //
////////////

type lsbCtx struct {
	regexStr        string
	regex           *regexp.Regexp
	prefix          string
	fltPresence     int
	countRemoteObjs bool
	all             bool
}

func _newLsbCtx(c *cli.Context) (lsb lsbCtx, _ error) {
	if lsb.regexStr = parseStrFlag(c, regexLsAnyFlag); lsb.regexStr != "" {
		regex, err := regexp.Compile(lsb.regexStr)
		if err != nil {
			return lsb, err
		}
		lsb.regex = regex
	}
	lsb.all = flagIsSet(c, allObjsOrBcksFlag)
	lsb.fltPresence = apc.FltPresent
	if lsb.all {
		lsb.fltPresence = apc.FltExists
	}
	return lsb, nil
}

func (lsb *lsbCtx) countRemote(c *cli.Context) {
	lsb.countRemoteObjs = true
	const (
		warn = "counting and sizing remote objects may take considerable time\n"
		tip1 = "(tip: run 'ais storage summary' or use '--regex' to refine the selection)\n"
		tip2 = "(tip: use '--refresh DURATION' to show progress, '--help' for details)\n"
	)
	switch {
	case !flagIsSet(c, refreshFlag):
		actionWarn(c, warn+tip2)
	case lsb.regex == nil:
		actionWarn(c, warn+tip1)
	default:
		actionWarn(c, warn)
	}
}
