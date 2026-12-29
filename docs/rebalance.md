## Global Rebalance

Global rebalance is the cluster-wide process of moving objects to their **proper** storage targets after a topology change.

In AIStore, object placement is not arbitrary and is not tracked via a central directory. Instead, every object has a uniquely defined destination computed from the current cluster state. When that state changes, some objects acquire a new correct location. Global rebalance is the decentralized background process that brings the cluster into agreement with the new placement.

Global rebalance is one of the core AIS mechanisms that makes it possible to grow or shrink a cluster, return nodes to service, and perform maintenance without taking the cluster offline.

**Table of Contents**

* [Placement: HRW and the three inputs](#placement-hrw-and-the-three-inputs)
* [What triggers global rebalance](#what-triggers-global-rebalance)
* [How global rebalance works](#how-global-rebalance-works)
* [Serving reads during migration](#serving-reads-during-migration)
* [Control and monitoring](#control-and-monitoring)
* [CLI: usage examples](#cli-usage-examples)
* [Starting rebalance administratively](#starting-rebalance-administratively)
* [Cleanup mode](#cleanup-mode)
  * [Batched peer verification](#batched-peer-verification)
  * [Safe removal of object copies](#safe-removal-of-object-copies)
  * [Storage cleanup during rebalance](#storage-cleanup-during-rebalance)
  * [Monitoring](#monitoring)
  * [Forced cleanup](#forced-cleanup)
* [Rebalance vs. resilver](#rebalance-vs-resilver)
* [Performance considerations](#performance-considerations)

## Placement: HRW and the three inputs

AIStore uses a variant of **highest random weight (HRW)**, also known as rendezvous hashing, to determine object placement.

At the cluster level, the destination target for an object is uniquely determined by the following three inputs:

* the current **cluster map**
* the fully qualified **bucket**, including provider and namespace
* the **object name**

This is the key to understanding rebalance.

When the cluster map changes, the HRW result may change as well. For some subset of objects, a different target becomes the correct owner. Those are the objects that must be moved.

AIS uses the same general idea internally as well. Within a storage target, object placement across local disks is also HRW-based, except that instead of the cluster map AIS uses the set of local [`mountpaths`](/docs/terminology.md#mountpath).

## What triggers global rebalance

Global rebalance is triggered by changes that affect cluster-wide target placement.

Typical examples include:

* a storage target joining the cluster
* a storage target leaving the cluster
* putting a target into maintenance
* decommissioning a target
* bringing a target back into active service

A useful rule of thumb is:

> if a topology change can alter the destination for stored objects, it can trigger global rebalance.

When a single target is added to or removed from a cluster of `N` targets, the fraction of objects that move is typically on the order of `1/N`, though the exact amount always depends on the topology and the current object distribution.

For additional background on maintenance, shutdown, and decommission workflows, see [Node lifecycle: maintenance, shutdown, decommission](/docs/lifecycle_node.md).

## How global rebalance works

Global rebalance is fully decentralized.

At a high level:

1. The current primary proxy creates the next version of the cluster map.
2. The new map is distributed cluster-wide so that all nodes converge on the same version.
3. Each storage target starts traversing its locally stored objects.
4. For every object, the target recomputes the correct destination under the new map.
5. If the local target is no longer the correct owner, the object is sent directly to the proper target.
6. The process completes when all participating targets finish migrating the objects that no longer belong locally.

The steps above describe regular, data-moving rebalance. Cleanup mode, described below, reuses the rebalance lifecycle but does not migrate object payloads.

A few points are worth emphasizing:

* there is no central data-movement coordinator that decides ownership object by object
* each target independently evaluates the objects it currently stores
* object migration is performed via AIS intra-cluster transfers
* when provisioned, rebalance traffic can use separate intra-cluster networking

This design keeps rebalancing scalable and avoids turning the primary into a data path bottleneck.

## Serving reads during migration

Global rebalance does **not** require cluster downtime.

During migration, incoming reads may target objects that have not yet moved, or are in the middle of being moved. AIS handles this transparently.

In particular, the target that must own an object according to the **new** cluster map can internally locate a neighbor that still has the object and retrieve it on demand. This internal flow is often described as **get-from-neighbor**.

As a result:

* applications do not need to stop I/O while rebalance is running
* object movement remains transparent to clients
* the cluster can continue converging toward the new placement while still serving reads

## Control and monitoring

Global rebalance is controlled and monitored via:

* native HTTP-based APIs
* the [Go API](https://github.com/NVIDIA/aistore/tree/main/api)
* the [Python SDK](https://github.com/NVIDIA/aistore/tree/main/python/aistore/sdk)
* the [Command Line Interface (CLI)](/docs/cli.md)

Operationally, administrators typically care about three things:

* whether automated rebalance is enabled
* whether a rebalance is currently running
* how much data each target has sent and received, or removed in cleanup mode

Like other long-running AIS activities, rebalance is tracked as a cluster job and can be inspected while in progress.

Two kinds of per-object failures are counted without aborting global rebalance; the job's control message (`ais show job rebalance`) shows them when non-zero: `err-read` for objects the sender failed to read, and `err-ecmd` for failures to broadcast EC metadata on the receiving target. Other failures - for example, failing to send an object to its new target - abort the rebalance.

## CLI: usage examples

### Show current rebalance configuration

```console
$ ais config cluster rebalance --json
{
    "rebalance": {
        "burst_buffer": 1024,
        "dest_retry_time": "2m",
        "enabled": true,
        "compression": "never",
        "bundle_multiplier": 2
    }
}
```

> **Note**: As elsewhere in the documentation, `http://localhost:8080` in the examples below denotes a [local playground](https://github.com/NVIDIA/aistore/blob/main/docs/getting_started.md#local-playground) endpoint and should be understood as a placeholder for an arbitrary [AIS endpoint (`AIS_ENDPOINT`)](/docs/terminology.md#endpoint).

> Likewise, target names such as `t[kOHt8086]` are example node identifiers from a test cluster; production deployments will use their own node names, addresses, and ports.

### Trigger rebalance by putting a target into maintenance

First, populate a bucket:

```console
$ MODE=debug make aisloader
Building aisloader... done.

$ aisloader -bucket=ais://nnn -pctput=100 -duration=3m -numworkers=4 -maxsize 1k -minsize 1k -cleanup=false -quiet
Runtime configuration:
{
   "proxy": "http://localhost:8080",
   "bucket": "ais://nnn",
   "duration": "3m0s",
   "# workers": 4,
   "stats interval": "10s",
   "% PUT": 100,
   "minimum object size (bytes)": 1024,
   "maximum object size (bytes)": 1024,
   "name-getter": "random non-unique",
   "reader-type": "sg",
   "cleanup": false
}

Time      OP    Count                   Size (Total)            Latency (min, avg, max)                 Throughput (Avg)        Errors (Total)
10:13:34  PUT   105,552 (105,552 4 0)   103.1MiB (103.1MiB)     260.466µs  356.374µs  7.007ms           10.31MiB/s (10.31MiB/s) -
10:13:44  PUT   99,826 (205,378 4 0)    97.5MiB (200.6MiB)      269.811µs  369.751µs  185.490ms         9.75MiB/s (10.03MiB/s)  -
10:13:54  PUT   100,580 (305,958 4 0)   98.2MiB (298.8MiB)      268.668µs  366.325µs  136.984ms         9.82MiB/s (9.96MiB/s)   -
10:14:04  PUT   97,292 (403,250 4 0)    95.0MiB (393.8MiB)      269.781µs  377.38µs   203.156ms         9.50MiB/s (9.84MiB/s)   -
10:14:14  PUT   93,186 (496,436 4 0)    91.0MiB (484.8MiB)      267.808µs  394.835µs  155.001ms         9.10MiB/s (9.70MiB/s)   -
^C
```

Verify the object count before rebalance:

```console
$ ais ls ais://nnn --count-only
Listed 504,797 names in 1.69s
```

Put one target into maintenance. This changes the active target set and starts global rebalance:

```console
$ ais cluster add-remove-nodes start-maintenance t[kOHt8086] --yes
Started rebalance "g1" (to monitor, run 'ais show rebalance').
t[kOHt8086] is now in maintenance mode
```

Monitor rebalance progress:

```console
$ ais show rebalance --refresh 30
REB ID   NODE       OBJECTS RECV   SIZE RECV   OBJECTS SENT   SIZE SENT   START      END   STATE
g1       lJjt8082   33404          32.62MiB    0              0B          10:14:56   -     Running
g1       nZDt8085   33108          32.33MiB    0              0B          10:14:56   -     Running
g1       pAXt8084   34088          33.29MiB    0              0B          10:14:56   -     Running
g1       saLt8081   33434          32.65MiB    0              0B          10:14:56   -     Running
g1       yCut8083   33726          32.94MiB    0              0B          10:14:56   -     Running
```

In this example, the target placed into maintenance is the one draining data, while the remaining active targets receive it.

Verify the object count after rebalance:

```console
$ ais ls ais://nnn --count-only
Listed 504,797 names in 1.7s
```

The identical counts before and after rebalance show that the cluster converged to the new placement without losing objects.

## Starting rebalance administratively

Global rebalance normally starts automatically - triggered by a topology change that alters object placement. It can also be started administratively, on demand.

Like a few other AIS xactions, rebalance is directly startable from the CLI:

```console
$ ais start <TAB-TAB>
blob-download		ec-encode		move-bck		resilver
cleanup			etl			prefetch		shard-index
copy-bck		lru			rebalance		warm-up-metadata
download		mirror			rechunk
```

The `rebalance` command also supports (advanced-usage) bucket-scoped operation and related synchronization/versioning options:

> Bucket scope is advanced usage and generally should be avoided unless you know exactly why a partial, bucket-level rebalance is appropriate. Generally, the cluster should be allowed to rebalance globally.

```console
$ ais start rebalance --help
NAME:
   ais start rebalance - Rebalance ais cluster

USAGE:
   ais start rebalance [BUCKET[/PREFIX]] [command options]

OPTIONS:
   cleanup    Remove local copies of misplaced objects - monolithic and chunked (non-EC);
              fails if rebalance is running; incompatible with '--latest' and '--sync'
   force,f    With '--cleanup': also remove local misplaced copies that fail the safe identity check against copies
              at their expected locations; will not run concurrently with active rebalance/resilver
              (caution: advanced usage only)
   latest     Check in-cluster metadata and, possibly, GET, download, prefetch, or otherwise copy the latest object version
              from the associated remote bucket;
              the option provides operation-level control over object versioning (and version synchronization)
              without the need to change the corresponding bucket configuration: 'versioning.validate_warm_get';
              see also:
                - 'ais show bucket BUCKET versioning'
                - 'ais bucket props set BUCKET versioning'
                - 'ais ls --check-versions'
              supported commands include:
                - 'ais cp', 'ais prefetch', 'ais get', 'ais start rebalance'
   prefix     Select virtual directories or objects with names starting with the specified prefix, e.g.:
              '--prefix a/b/c'   - matches names 'a/b/c/d', 'a/b/cdef', and similar;
              '--prefix a/b/c/'  - only matches objects from the virtual directory a/b/c/
   sync       Fully synchronize in-cluster content of a given remote bucket with its (Cloud or remote AIS) source;
              the option is, effectively, a stronger variant of the '--latest' (option):
              in addition to bringing existing in-cluster objects in-sync with their respective out-of-band updates (if any)
              it also entails removing in-cluster objects that are no longer present remotely;
              like '--latest', this option provides operation-level control over synchronization
              without requiring to change the corresponding bucket configuration: 'versioning.synchronize';
              see also:
                - 'ais show bucket BUCKET versioning'
                - 'ais bucket props set BUCKET versioning'
                - 'ais start rebalance'
                - 'ais ls --check-versions'
   help, h    Show help
```

For cleanup mode, see the next section.

## Cleanup mode

Rebalance can also run in **cleanup mode**:

```console
$ ais start rebalance --cleanup
```

Cleanup mode is an administrative maintenance operation. It reuses the rebalance lifecycle and monitoring machinery, but it does **not** migrate object payloads between targets.

### Why cleanup mode was introduced

Versions 4.4 and earlier tracked every migrated object with per-object acknowledgments from destination to source, and used those acknowledgments to delete the source copy once placement was confirmed at the destination. That implicit reclamation mechanism did not scale to clusters and buckets with billions of objects and was removed.

As a result, regular rebalance no longer reclaims source-side copies implicitly. After a topology change converges, the cluster may continue to hold local copies of objects that now belong to a different target. These copies are not lost data and they do not affect correctness, but they do consume local capacity until something reclaims them.

Cleanup mode is the explicit, operator-driven replacement: a separate verified pass - rebalance retracing its own steps - that discovers misplaced local copies and removes only those that the proper owner already has.

For broader cleanup, use [`ais storage cleanup`](/docs/cli/storage.md#storage-cleanup)
(alias `ais space-cleanup`). It also handles old work files, orphaned chunks,
partial manifests and extra local copies.

### How cleanup mode operates

Each target walks its local mountpaths and looks for object copies that no longer belong on that target according to the current cluster map. For every local object, AIS recomputes the expected location. If the local target is already the expected owner, the object is skipped.

For a misplaced copy, cleanup snapshots the local object, releases the lock and asks
the HRW owner to compare object attributes. Before removal it takes the local write
lock, reloads the object and rechecks the snapshot. Busy or changed objects stay.

See [Safe removal of object copies](#safe-removal-of-object-copies) for the
conditions under which a peer's reply can still be used.

### Default behavior is conservative

By default, cleanup mode:

* removes only local misplaced copies
* skips objects that already belong on the local target
* skips EC buckets entirely
* skips registered mirror replicas encountered on non-HRW mountpaths
* keeps objects that cannot be verified at their expected location
* keeps copies when the owner's comparison reports a mismatch
* does not run concurrently with active rebalance or resilver

Cleanup mode is useful after operational workflows such as maintenance, rolling upgrades, or recovery procedures where misplaced local copies may remain and an administrator wants to reclaim local capacity without running a full data-moving rebalance.

Cleanup mode can be bucket-scoped and prefix-scoped, similarly to administrative rebalance. It is incompatible with `--latest` and `--sync`.

### Batched peer verification

Starting with v5.2, both rebalance cleanup and [space cleanup](/docs/cli/storage.md#storage-cleanup) group misplaced copies by owner and verify them with head-batch requests: up to 64 objects per request by default, with multiple requests in flight. This replaces one HEAD request per object. When a peer does not support head-batch, the sender falls back to individual HEAD requests for that batch.

The default removal policy is unchanged: missing, divergent, busy, and unanswered copies remain on disk. Rebalance cleanup's explicit `--force` permits removal of a divergent copy only after confirming that the owner has an object under that identity; see [Forced cleanup](#forced-cleanup). Space cleanup's `--keep-misplaced` retains misplaced copies even when the owner confirms them.

A peer under critical memory or CPU load returns HTTP 429, and those local copies stay for a later run. At critical load on the sender, capacity determines the policy: above `space.highwm`, the sender waits and throttles; at or below it, full batches may be dropped, leaving their copies for a later run. A change in the target set also stops verification against the old target set.

The head-batch request size is separate from `space.batch_size`, which controls batches of local removals during space cleanup.

### Safe removal of object copies

**Never remove the last usable copy.** Both rebalance cleanup and storage cleanup
must identify the copy that will remain. If a check is inconclusive, keep the
candidate for a later run, even when space is tight.

The table describes the conditions for safe duplicate removal. Neither job verifies
all of them today: see the limits of peer verification below and, for storage cleanup,
its [known gaps](/space/README.md#known-gaps). Costs are per candidate unless stated
otherwise and exclude the initial walk and removal. A single metadata load can satisfy
several checks.

| Concurrent operation or failure | Required before removal | Cost |
| --- | --- | --- |
| Job aborted or superseded | Discard pending removals from the old run. | One abort check per candidate |
| Bucket deleted and re-created | Match the original bucket ID and logical object name. Resolve shortened filenames first. | Bucket lookup and name comparison |
| Membership, weights or bucket policy changed | The [placement decision](#storage-cleanup-during-rebalance) must remain valid through removal. Discard stale replies. | O(1) for unchanged Smap and bucket metadata versions, O(targets) to recompute HRW |
| Owner busy, unreachable or missing the object | Require a positive reply from the owner. Release the local lock during peer I/O. | One request per batch (up to 64 objects by default), one HEAD per object on fallback |
| Concurrent PUT or metadata update | Preserve content, version and user metadata. Keep divergent copies by default. | O(metadata size) to compare stored attributes |
| Metadata awaiting writeback | Preserve dirty in-memory metadata. A missing on-disk attribute alone cannot establish that a copy is invalid. | Local metadata cache lookup |
| Incomplete chunked object on the owner | Require a guarantee that all chunks are present at their recorded sizes. The first chunk alone is insufficient. | O(1) if finalizing the object guarantees completeness and subsequent operations preserve it, otherwise O(chunks) metadata checks |
| Multipart upload replacing the object | Remove only files belonging to the verified completed object. Preserve the replacement upload. | One manifest read and O(chunks) work for the completed object |
| Resilver or mirror update | For a local extra copy, verify the main object on its current HRW mountpath and exclude registered replicas. | Local metadata load and replica lookup |
| Local overwrite or path reuse | Take the object write lock, reload and compare with the snapshot. Skip busy or changed objects. Hold the lock through removal. | One nonblocking lock attempt and one local metadata load if acquired |

**Limits of peer verification.** The head-batch comparison uses selected
attributes, including available checksums and backend version identifiers.
It omits native AIS version numbers and arbitrary user metadata. The local
version check compares the source with its own earlier snapshot. A peer match
alone cannot establish all the conditions above, including chunk completeness.

In the absence of a mismatch, a trusted checksum or an ETag can suffice on its
own. Otherwise, `CheckEq` requires two independently counted matches. Equal
sizes do not count, so equal size and CRC32C alone are insufficient. With no
comparable attributes (for example, an `ais://` object with `checksum.type=none`
and no ETag or backend metadata), cleanup keeps the copy by default.

**Cost at scale.** Batching reduces network round trips. The owner still checks
each candidate. Recomputing payload checksums would require reading every byte
and is outside the scope of cleanup.

### Storage cleanup during rebalance

Global rebalance typically starts when a target joins or leaves the active set.
Whatever the trigger, a new data-moving rebalance preempts any running
rebalance, including one in cleanup mode. The old run must discard its pending
removals and release its run slot before the new one proceeds.

Rebalance cleanup removes a copy as soon as it processes the owner's reply. For batched
replies, it first rechecks that the job is not aborted and the target set is the same.

A separate `ais storage cleanup` job queues confirmed copies and removes them later,
up to `space.batch_size` at a time. By default, AIS refuses to start it administratively
while rebalance or resilver is running. A rebalance can, however, start during storage
cleanup. A target under space pressure can also start cleanup automatically during
rebalance.

**Why the order matters.** Consider two targets with identical copies.

1. B owns the object. A queues its copy for removal after B confirms a match.
2. B leaves the cluster. A becomes the owner, and rebalance finishes without
   changing A's copy.
3. If A acts on B's old reply, it may delete the only copy left in the cluster.

Both targets can also stay online. If a [change in placement weights](/docs/placement.md#setting-weights)
makes A the owner, B may reclaim its copy after verifying A's. Acting on B's
earlier reply would then delete the last copy.

Storage cleanup checks for a running rebalance once per batch of peer-confirmed
copies. Even checking before every removal would miss a rebalance that has
already finished. A's local metadata still matches its original snapshot.

**Under space pressure.** Aborting the entire walk would also stop cleanup from
reclaiming old work files just when a target exceeds `space.highwm` or runs out
of space. The goal is to let cleanup continue work it can verify independently
and defer any removal for which it cannot establish [safe placement](#safe-removal-of-object-copies).
The same safety requirements apply at every watermark.

For a planned placement change, finish storage cleanup first or start it with
`--keep-misplaced` to retain misplaced copies for a later pass.

> Note: `--keep-misplaced` applies only to the requested cleanup job. Automatically triggered OOS cleanup runs without this flag.

### Monitoring

Cleanup mode can be monitored with the usual rebalance commands:

```console
$ ais show rebalance
$ ais show job
```

When cleanup mode is running or has completed, reported counters describe objects removed and bytes reclaimed rather than objects sent and received.

For verification counters, use `ais show job rebalance --all` or, for space cleanup, `ais show job cleanup-store --all`. Head-batch counters appear in the job's control message:

| Counter | Meaning |
|---|---|
| `hdb-batches` | batch requests sent |
| `hdb-fellback` | objects verified with individual HEAD requests: single-object groups, or a peer that does not support head-batch |
| `hdb-peer-busy` | objects in batches that the peer rejected with HTTP 429 |
| `hdb-unanswered` | objects with no successful answer from the peer |
| `hdb-dropped` | objects not verified because a batch was dropped or the job was aborted |
| `hdb-smap-changed` | objects not verified because the target set changed |
| `hdb-throttled` | objects in groups that reached the sender at critical load (then dropped or delayed, depending on `space.highwm`) |
| `hdb-waited` | full groups that waited because all senders were busy |
| `hdb-partial` | non-full groups sent at the end of the run |

Only `hdb-batches` is always shown; the other counters appear when non-zero.

These counters help explain why a completed cleanup can leave misplaced copies behind. Copies that remain can be checked again in a later cleanup run.

### Example: cleanup after returning a target to service

The following abbreviated example shows a three-target cluster where `t[VCft8081]` has been returned from maintenance. Regular rebalance `g23` first moves objects according to the updated cluster map. Cleanup rebalance `g24` then removes leftover misplaced local copies from the other targets.

```console
$ ais show job
rebalance[g23] (ctl: t[gsCt8083]:<fin-streams> trav:2s post-trav:2s fin:1m2s fin-streams:5s)
NODE             ID      KIND            TX OBJECTS      TX BYTES        RX OBJECTS      RX BYTES        START           END     STATE
gsCt8083         g23     rebalance       107663          107.61MiB       -               -               17:13:55        -       Running
------------------------------------------------------------------------
rebalance[g24] (ctl:
  flags:cleanup; t[gsCt8083]:cleanup visits=12678 loads=12678 removed=12678
  flags:cleanup; t[vTnt8082]:cleanup visits=12605 loads=12605 removed=12605
)
```

Note that `t[VCft8081]` does not appear in the cleanup output. Having just returned to service under the current cluster map, it holds no misplaced copies - every local object is HRW-correct from its perspective. Only the targets that had to send data during `g23` carry misplaced leftovers.

Cleanup-specific rebalance output reports objects removed and bytes reclaimed:

```console
$ ais show rebalance
REB ID   NODE       REMOVED OBJECTS   REMOVED BYTES   START      END   STATE
g24      gsCt8083   12678             12.38MiB        17:15:16   -     Running
g24      vTnt8082   12605             12.31MiB        17:15:16   -     Running
g24: 25283 objects removed (total size 24.7MiB)
```

### Forced cleanup

The `--force` option is valid only with cleanup mode:

```console
$ ais start rebalance --cleanup --force
```

By default, cleanup keeps a misplaced copy when the owner's comparison reports a
mismatch. For example, a concurrent PUT can leave the two targets with different
versions of the same object.

`--force` treats the HRW owner's copy as authoritative. Use it only when you have
established that the divergent local copy is the one to discard. The owner must
still confirm that it has the object, and the local write lock and snapshot
recheck still apply.

## Rebalance vs. resilver

Both rebalance and resilver restore HRW-based placement, but they do so at different scopes.

Global rebalance restores placement across the **cluster**. When the active target set changes, some objects acquire a new HRW destination under the current cluster map, and AIS moves those objects **from one storage node to another**.

Resilver restores placement within a **single target**. When the local set of [`mountpaths`](/docs/terminology.md#mountpath) changes, some objects acquire a new local destination on that node, and AIS moves those objects **across mountpaths on the same target**.

In short:

> rebalance is cluster-wide and inter-target; resilver is local and intra-target.

For more on resilver, see [Resilver](/docs/resilver.md).

## Performance considerations

Rebalancing moves data in the background and competes for I/O, CPU, memory, and network resources.

As a result, during rebalance:

* response latency may increase
* aggregate throughput may decrease
* the impact may be more visible on heavily utilized clusters

The exact overhead depends on multiple factors, including:

* the amount of data that must move
* the size and shape of the topology change
* object sizes
* local disk performance
* available network bandwidth
* whether separate intra-cluster networking is provisioned

For this reason, administrators often tune rebalance behavior and may temporarily disable automated rebalance while performing planned maintenance or staged upgrades.

Cleanup mode has a different resource profile: it does not migrate object payloads, but it still walks local namespace entries, loads object metadata, performs intra-cluster verification, and removes local files. It should therefore still be treated as a background maintenance operation.
