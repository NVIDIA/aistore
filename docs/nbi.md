# Native Bucket Inventory (NBI)

Native bucket inventory (NBI) lets AIS create and serve a **local snapshot** of a remote bucket namespace.

It is designed for **very large, read-mostly buckets** - for example, training and inference datasets - where repeatedly listing the remote backend is expensive, slow, and operationally noisy.

Native bucket inventory (NBI) was introduced in [v4.3](https://github.com/NVIDIA/aistore/releases/tag/v1.4.3) and is stable.

Inventories are currently created manually: AIS does not yet provide built-in periodic refresh or automatic resynchronization.

This document occasionally references Go types and constants from the AIS codebase. For SDK usage, see the [Go API](https://github.com/NVIDIA/aistore/tree/main/api) and [Python SDK](https://github.com/NVIDIA/aistore/tree/main/python/aistore/sdk) documentation.

## Table of Contents

- [Motivation](#motivation)
- [Supported buckets](#supported-buckets)
- [Overview](#overview)
- [System bucket](#system-bucket)
- [Creating an inventory](#creating-an-inventory)
  - [Defaults and stored properties](#defaults-and-stored-properties)
- [Monitoring inventory creation](#monitoring-inventory-creation)
- [Showing inventories](#showing-inventories)
- [Listing via inventory](#listing-via-inventory)
  - [Pagination](#pagination)
  - [Start after](#start-after)
  - [How inventory-backed listing works](#how-inventory-backed-listing-works)
  - [Proxy cache lifecycle](#proxy-cache-lifecycle)
  - [Proxy cache memory](#proxy-cache-memory)
  - [Non-recursive listing](#non-recursive-listing)
- [Inventory metadata](#inventory-metadata)
- [Small buckets and empty local inventories](#small-buckets-and-empty-local-inventories)
- [Limitations and validation](#limitations-and-validation)
  - [Why creation is narrower than regular listing](#why-creation-is-narrower-than-regular-listing)
  - [Restrictions during inventory creation](#restrictions-during-inventory-creation)
  - [Restrictions during inventory-backed listing](#restrictions-during-inventory-backed-listing)
- [Examples](#examples)
- [Performance](#performance)

## Motivation

NBI replaces the older S3-specific inventory path.

Compared to that legacy approach, NBI is:

- **AIS-native**: created and consumed via AIS API, CLI, and xactions
- **backend-agnostic**: works with remote buckets generally, not only S3
- **format-independent**: does not depend on provider-generated inventory formats such as CSV, ORC, or Parquet
- **operationally simpler**: does not require provider-specific scripts or external tooling

In practice, NBI turns repeated remote listing into a two-step workflow:

1. create a reusable snapshot once
2. serve subsequent listings from that stored snapshot

## Supported buckets

NBI applies to **remote buckets** only: cloud buckets (S3, GCS, Azure, OCI), remote AIS buckets, and `ais://` buckets with a remote [backend](/docs/bucket.md#creating-backend-relationships).

Currently, an attempt to create an inventory for an in-cluster `ais://` bucket (no backend) will fail with "not a remote bucket".

The rationale is simple: NBI exists to avoid the latency and repeated backend traffic of **remote** listing. For local AIS buckets, namespace metadata is already local and served at native AIS speed, so an additional inventory layer would bring little practical benefit.

> However, NBI may in the future be amended to support `ais://` buckets as well - for instance, to support point-in-time snapshots
> The latter may still be a valid future use case; it can be added upon request.

## Overview

At a high level, NBI has two phases:

1. **create** a reusable inventory snapshot for a remote bucket
2. **list** from that snapshot instead of re-walking the remote backend

The key design point is that inventories are stored as a **flat, lexicographically ordered snapshot** of object names plus selected properties. Listing behavior is derived from that stored snapshot.

### Create path

When a user creates an inventory:

1. The proxy initiates a distributed two-phase operation across all targets.
2. During the Begin phase, each target validates the request, checks capacity, ensures that no other `create-inventory` job is running for the same bucket, and enforces the current one-inventory-per-bucket limit.
3. During Commit, if `--force` is specified, each target first removes the existing inventory for the bucket.
4. Then each target runs a `create-inventory` xaction: it lists the remote bucket, keeps only the object names that belong to it under the current cluster map, and writes them locally as inventory chunks.

> In the current implementation, all targets independently list the remote backend. A future optimization may designate a single target to list once and distribute the results.

### Listing path

When a user lists with `--inventory`, AIS serves the request from NBI.

The flow is:

1. The request arrives at the proxy as a normal list-objects operation.
2. AIS sets the `LsNBI` flag internally and switches to the inventory-backed path.
3. AIS routes the listing UUID to its owner proxy, which retains per-target buffers of cached pages.
4. The owner initially fetches from all active targets; subsequent requests refill only targets whose cached pages are exhausted.
5. The proxy merges the cached entries into sorted client pages, retaining surplus entries for later pages.

The result is a normal AIS list response, but without walking the remote backend on every call.

> S3-compatible clients may also request NBI-backed listing by sending the `Ais-Bucket-Inventory: true` header; `Ais-Inv-Name` may be used to select a specific inventory.

### Example

```console
## create
$ ais nbi create s3://training-data-v5
...

## list using the inventory
$ time ais ls s3://training-data-v5 --inventory | tail
zzy/shard-0489132.tar         128.00MiB       yes
zzy/shard-0489133.tar         128.00MiB       yes
zzz/shard-0491718.tar         128.00MiB       yes
Listed 48,017,395 names

real    0m14.238s
user    0m9.671s
sys     0m3.102s
```

The same `ais ls` without `--inventory` produces the same namespace view but re-walks the remote backend each time.

## System bucket

Inventories are stored as chunked objects in a designated **system bucket** - a special AIS bucket whose name starts with a dot (`.`).

> System buckets are AIS infrastructure and are not intended for direct user access. The dot-prefix naming convention (`.sys-*`) is reserved.
> For details on naming rules, visibility, and future plans, see [System Buckets](/docs/bucket.md#system-buckets).

The first and currently only system bucket is:

```text
ais://.sys-inventory
```

It is created automatically on the first inventory creation request. There is no need to create it manually.

When client authentication is enabled, inventory creation is subject to the [AIS permissions](/docs/auth.md#operations-with-additional-requirements), regardless of whether tokens come from AuthN or an external issuer.

```console
$ ais ls ais://.sys-inventory
NAME                                              SIZE
aws/@#/training-data-v5/inv-Tp4nR7kWx             1.28GiB

$ ais ls ais://.sys-inventory --props chunked,size
NAME                                              CHUNKED         SIZE
aws/@#/training-data-v5/inv-Tp4nR7kWx             yes             1.28GiB
```

## Creating an inventory

Use `ais nbi create` to create a native bucket inventory for a remote bucket:

```console
ais nbi create s3://my-bucket
ais nbi create gs://my-bucket --inv-name my-first-inventory
ais nbi create oci://my-bucket --prefix images/
ais nbi create ais://@remote-cluster/my-bucket --names-per-chunk 2
```

### Notes

* Inventory creation is **manual**.
* Inventory names are optional, but if specified they must be unique for the given bucket.
* When omitted, AIS generates a unique inventory name automatically (for example, `inv-Tp4nR7kWx`).
* `--force` removes any existing inventory for the bucket and then proceeds with creation.
* `--names-per-chunk` sets a target number of object names per chunk. A backend page can make a chunk larger than this target.

Internally, the control message is:

```go
type CreateNBIMsg struct {
    Name string `json:"name,omitempty"` // inventory name (optional; must be unique for a given bucket)
    LsoMsg

    // Number of object names to store in each inventory chunk.
    // Requested properties are stored alongside each name.
    // Advanced usage only - non-zero overrides system default.
    NamesPerChunk int64 `json:"names_per_chunk,omitempty"`

    // Remove all existing inventories, if any, and proceed to create the new one
    // (only one inventory per bucket is supported).
    Force bool `json:"force,omitempty"`
}
```

### Defaults and stored properties

Inventory creation validates and normalizes the embedded `LsoMsg`.

Current behavior includes:

* `continuation_token` must be empty
* `start_after` is not supported
* several list flags are rejected because they do not make sense for inventory creation
* `LsNoDirs` is always set internally

The default stored properties are:

* `name`
* `size`
* `cached`

If properties are explicitly requested, AIS still adds `cached`.

Advanced tunables:

* default `names_per_chunk`: `2 * MaxPageSizeAIS` (20K)
* minimum `names_per_chunk`: `2`
* maximum `names_per_chunk`: `64 * MaxPageSizeAIS` (640K)

## Monitoring inventory creation

Inventory creation is a distributed xaction, so it appears in regular job monitoring:

```console
$ ais show job create-inventory --all
create-inventory[inv-Tp4nR7kWx] (ctl: s3://training-data-v5, props:name,size,cached, flags:no-dirs)
NODE             ID              KIND                    BUCKET                  OBJECTS         BYTES   START           END             STATE
TnKtfgHp         inv-Tp4nR7kWx   create-inventory        s3://training-data-v5   2001384         -       02:15:07        03:01:38        Finished
VpRtorrn         inv-Tp4nR7kWx   create-inventory        s3://training-data-v5   1998017         -       02:15:07        03:02:11        Finished
WqBtywqm         inv-Tp4nR7kWx   create-inventory        s3://training-data-v5   2000891         -       02:15:07        03:01:54        Finished
...
nFYteelz         inv-Tp4nR7kWx   create-inventory        s3://training-data-v5   2001562         -       02:15:07        03:02:29        Finished
                                Total:                                          48017395        -
```

Each target stores only the subset of names that belongs to it under the current cluster map. The total is the size of the full bucket namespace captured by the inventory.

## Showing inventories

Use `ais show nbi` to inspect existing inventories.

> As with other `ais show` subcommands, `ais show nbi` is an alias for `ais nbi show`.

```console
$ ais show nbi --help
NAME:
   ais show nbi - Show bucket inventory or all matching inventories,
   e.g.:
     * ais show nbi                                         - show all inventories in the cluster;
     * ais show nbi s3:                                     - show inventories for all s3:// buckets;
     * ais show nbi s3://abc                                - show inventory details for the bucket;
     * ais show nbi s3://abc --inv-name my-first-inventory  - show specific named inventory.

USAGE:
   ais show nbi [BUCKET] [command options]

OPTIONS:
   inv-name   Bucket inventory name (optional; omit to match any inventory)
   verbose,v  Verbose output
   help, h    Show help
```

Default output shows a compact view, including object count:

```text
BUCKET  NAME  SIZE  OBJECTS  STARTED  FINISHED  PREFIX
```

Verbose output includes additional metadata:

```text
BUCKET  NAME  OBJECT  SIZE  OBJECTS  CHUNKS  TARGETS  SMAP  STARTED  FINISHED  PREFIX
```

For example:

```console
$ ais show nbi s3://training-data-v5 --verbose

BUCKET                 NAME           OBJECT                                 SIZE      OBJECTS     CHUNKS  TARGETS  SMAP  STARTED               FINISHED              PREFIX
s3://training-data-v5  inv-Tp4nR7kWx  aws/@#/training-data-v5/inv-Tp4nR7kWx  1.28GiB   48017395    101     24       v138  2026-03-18T02:15:07Z  2026-03-18T03:02:29Z  -
```

## Listing via inventory

Once an inventory has been created, use it by adding `--inventory` to a regular `ais ls` command:

```console
ais ls gs://abc --inventory
ais ls oci://abc --inventory --paged --prefix subdir
ais ls s3://abc --inventory --inv-name my-first-inventory
ais ls s3://abc --inventory --nr --prefix images/
ais ls s3://abc --inventory --start-after images/0999.jpg
```

`--inventory` now means NBI-backed listing.

This is still a normal list-objects request. The difference is that AIS sets the `LsNBI` flag internally and serves the request from pre-stored inventory chunks rather than walking the remote backend.

`--inventory` and `--cached` are mutually exclusive: `--cached` lists in-cluster objects, while `--inventory` lists a stored snapshot of the remote bucket. A request with both is rejected. See [Restrictions during inventory-backed listing](#restrictions-during-inventory-backed-listing).

In the Python SDK, the corresponding flag is [`ListObjectFlag.NBI`](https://github.com/NVIDIA/aistore/blob/main/python/aistore/sdk/list_object_flag.py).

### Pagination

The owner proxy returns the requested number of entries per page, except when fewer entries remain. For the native API, `MaxPageSizeAIS` (10,000) is the default when `PageSize=0` and the maximum for larger requests. Use the continuation token to retrieve remaining entries. S3 clients use the usual `max-keys` rules.

Target page sizes are independent of the client page size. Targets read pages sized by the proxy from inventory chunks, and the proxy retains unused entries across client pages. A client page can therefore be served entirely from the proxy cache.

Native clients must preserve the listing UUID as well as the continuation token across pages. S3 continuation tokens carry both internally.

### Start after

`start_after` (CLI `--start-after`) lists only the names that are greater than the given value, the same as a regular listing.

* `start_after` changes only the first page. Later pages continue from the continuation token.
* An S3 request uses `start-after` only if it has no continuation token. Clients can send it on every page.
* In the Python SDK, pass `start_after` with `inventory_name` (or `ListObjectFlag.NBI`).
* A non-recursive listing shows a virtual directory only if its name is greater than `start_after`. For example, `--nr --start-after images/0999.jpg` does not show `images/`. A non-recursive listing of an `ais://` bucket does the same.

### How inventory-backed listing works

When inventory-backed listing is requested, AIS serves the request from pre-stored inventory chunks on each target rather than walking the remote backend.

The flow is:

1. A list-objects-page request with `--inventory` is routed to the UUID-selected owner proxy.
2. For a new listing, the proxy captures the cluster map and creates one buffer of cached entries per active target.
3. Each target starts after the requested name (or `start_after`) and returns a locally sorted page sized by the proxy and read from inventory chunks, with its own continuation token.
4. The owner merges cached entries through the minimum cached ending name among targets that have more to send. Unused entries remain cached. Once a target has reported EOF, its buffered entries still participate in the merge, but it imposes no further ending-name boundary.
5. The proxy returns a client page and its last emitted name as the client continuation token, or an empty token at EOF. Each target retains its separate fetched position for subsequent refills.
6. Later pages consume the retained entries and refill only exhausted target buffers. Target response flags, including rebalance indications, are accumulated into client pages and replayed responses.

### Proxy cache lifecycle

The owner proxy retains one cached listing per list-objects UUID, including all target buffers and the last reply. A target's fetched position can be ahead of the client's continuation token: the client token records the last delivered name, while unread entries remain in the proxy's queues. The cache is disposable; the inventory remains on the targets.

* **Acquire:** find or create the cached listing and pin it before waiting for its listing mutex. Requests for the same UUID serialize; requests waiting for the mutex also hold a pin. A pinned listing is removed from the idle list.
* **Initialize:** capture the current cluster map and create one buffer per active target. Targets seek past the client's continuation token, or apply `start_after` for the first page. No active targets is an error.
* **Validate:** a retained listing requires the same bucket, inventory selection, prefix, properties, and flags. Invalid changes return an error without consuming or resetting the retained state.
* **Replay:** retrying the preceding request's **input token**, with the same effective page size, returns the retained reply without target calls. Only the most recent reply is retained. `PageSize=0` and `PageSize=10000` are equivalent. Replay is checked before target membership, so an exact retry can replay even after the cluster map changes.
* **Continue:** the previous reply's non-empty **output token** requests the next page. Consume queued entries, refill exhausted target buffers in reserved batches of requests, and retain unused entries. A normal continuation can change page size without resetting the target buffers.
* **Reset:** a retry with a different effective page size, an unexpected token, or a change in target membership, state, or placement weights discards unread queues and the preceding reply, then rebuilds at the request's input token. A refill failure also discards any partially assembled output, resets at that token, and returns the error; it does not return a partial page. The client can retry at the same position.
* **Release:** reconcile memory and drop the pin while still holding the listing mutex. The last request makes the listing idle, or removes it if retention was refused. A listing marked for removal stays reachable until its last in-flight request exits, so queued requests cannot create a second mutable listing for the same UUID.
* **EOF:** return an empty continuation token and retain the final reply for retries, including a valid empty reply. EOF listings follow the same idle, budget, and memory-pressure eviction policy as other listings.
* **Evict and rebuild:** eviction removes the entire cached listing, including unread queues and the replay reply. A later request with that UUID rebuilds at the client's token using the target seek path. Proxy restart or a different owner proxy likewise loses the cached state.
* **Terminate:** stopping the x-list (e.g. `ais stop list JOB_ID`) terminates the cached listing on all proxies. Queued requests, retries, and late refill results fail with the abort error, and the last in-flight request removes the listing. Targets reject a later request with that UUID while the x-list remains in their job history, including an x-list that finished on idle before the stop. A stop has no effect on a listing that is neither cached nor in the job history of the targets.
* **Terminal invalidation:** the following events terminate the affected listings on all proxies:
  * removing an NBI (404)
  * creating an NBI with `--force` (410 if the inventory name is the same or the listing names no inventory, 404 otherwise)
  * evicting the bucket, unless with `--keep-md` (404)
  * destroying the bucket (404)

  The primary runs `ais nbi rm` and `ais nbi create --force`, then invalidates the cached listings on all active proxies (other proxies forward these requests to the primary). If an active proxy does not get the invalidation, the command fails, but `ais nbi create --force` still runs the job and names it in the error. For a bucket eviction or removal, each proxy terminates the affected listings when it applies the new bucket metadata (BMD).

Idle expiration is measured from the last release; it is an eligibility threshold, not an exact removal deadline. See [Proxy cache memory](#proxy-cache-memory) for trimming and housekeeping intervals.

### Proxy cache memory

Cache retention uses estimated heap bytes for target pages, entry strings, and the preceding reply. Shared entries and strings may be counted more than once. Consumed target-cache slots release their references; the current response and retry reply retain their own references.

The per-proxy allowance is one sixteenth of container-aware total memory, with up to half available to a single listing. The cache derives its byte limit and timers in `tunables` at initialization; there is no fixed GiB ceiling. If the first memory sample fails, the retention budget stays zero until a sample succeeds: foreground requests still fetch minimum-size pages and discard cached state on release. Later sampling failures preserve the last valid sample.

Before each batch of target requests, the proxy refreshes the memory sample if `periodic.stats_time` has elapsed, then admits estimated refill bytes against the smallest of:

* Remaining proxy allowance, after accounted bytes and outstanding reservations.
* Remaining per-listing allowance, including the preceding reply and the page being assembled.
* Available memory above `PageMM.LowWM()`, after outstanding reservations. This uses the effective memory-manager watermark, including configuration and environment overrides.

Reservations are charged before starting target calls and reconciled against response storage afterward, including on errors. Available memory already reflects existing allocations, so retained bytes are not subtracted from that headroom a second time. Completed refills debit their observed growth from the sampled headroom until it is refreshed.

Targets always receive an explicit page size, capped at `DfltInvNamesPerChunk`; the inventory's actual chunk size cannot silently enlarge the response. Until the proxy has an entry-size estimate for a target, the request also carries a byte limit (the `pgb` query parameter, set only by the proxy). The target stops at the page size or at the byte limit, whichever comes first, but not before `MinNBIPageSize` (10) entries. After the first reply, the proxy retains the largest observed average entry size for each target and later requests carry only the page size. A reset starts again without an estimate. If minimum-size pages cannot fit together, the proxy splits the refill into successive batches of fewer simultaneous target requests.

Only memory load affects this policy, using `cmn/load`:

* Low or Moderate: use the full allowance, subject to available headroom.
* High: trim idle listings toward half the allowance.
* Critical: release idle listings and stop retaining completed requests.

Idle listings become eligible for expiration after three times `lso.idle_time` since their last release. Requests and housekeeping trim idle listings oldest first, at most 64 per pass; pinned listings are not removed until their last in-flight request releases them. The idle duration and sampling interval (`periodic.stats_time`) are derived at proxy initialization. Housekeeping never waits on a listing's mutex. Its normal interval is half the idle duration (30s by default). If a trimming pass reaches its limit and idle listings remain, the next interval is one quarter of normal (7.5s by default). Housekeeping samples memory only when the cache holds listings.

The owner proxy logs a summary line from housekeeping when values change, at most once per log.stats_time (3 minutes by default), or at most once per one tenth of it at verbosity 5 or higher (or with ais in log.modules):

```
page-cache[pages=15 hits=14 tcalls=6 discarded=0 evicted=0 expired=1 listings=0 bytes=0 peak=39637 kib-sec=259]
```

* `pages`: client pages served, including retried pages replayed from the cache.
* `hits`: pages served from the cache only, without target calls.
* `tcalls`: actual list requests sent to targets. For a fixed active target count, compare with `pages` × targets as the cost without the cache. The difference can be negative for short or abandoned listings.

* `discarded`: fetched entries never returned, counted on reset or removal (evicted, expired, or terminated), including partial output abandoned after a later refill fails. Dropping a retained replay copy does not count entries already returned to the client.
* `evicted`: listings removed to free memory before their idle time passed. The next page of an evicted listing calls all active targets again from the client's continuation token.
* `expired`: idle listings removed after the idle time, including EOF and abandoned listings. Listings terminated by a stop or by a terminal invalidation (see [Proxy cache lifecycle](#proxy-cache-lifecycle)) are not counted as `evicted` or `expired`.
* `listings`, `bytes`, `peak`: cached listings (active, idle, at EOF, or terminated), current and peak accounted memory.
* `kib-sec`: accounted memory integrated over time, in KiB × seconds. The increase between two samples divided by elapsed seconds gives average accounted KiB over that interval.

These are estimates, rather than hard heap limits: entry strings can exceed previous observations and response decoding allocates before the actual size is known. If even one minimum-size page cannot fit, a foreground request still makes progress: it fetches minimum-size pages from all exhausted targets in parallel and retires its state on release. The client-requested output page can also exceed the cache allowance. Background refill remains a subsequent optimization.

Each target logs the number of list-objects requests in progress, over all proxies and all listings. A request is in progress while it runs in or waits for its list-objects job. The target logs the line on a list-objects request when the values change, at most once per log.stats_time:

```
lso[inflight=0 peak=2]
```

* `inflight`: the count when the line is logged.
* `peak`: the approximate highest count in the last interval.

### Non-recursive listing

Inventory creation always stores a **flat snapshot**. Non-recursive behavior, when requested during listing, is derived later as a **view** over that flat snapshot rather than stored as a separate hierarchical inventory format.

That distinction is important:

* **creation** remains flat and recursive by design
* **listing** may still present immediate files and subdirectories only

## Inventory metadata

AIS stores metadata alongside each inventory:

```go
type NBIMeta struct {
    Prefix   string `json:"prefix,omitempty"`   // lsmsg.Prefix
    Started  int64  `json:"started,omitempty"`  // time started creating (ns)
    Finished int64  `json:"finished,omitempty"` // finished (ns)
    Ntotal   int64  `json:"ntotal,omitempty"`   // total number of names in the inventory
    SmapVer  int64  `json:"smap_ver,omitempty"` // cluster map when writing inventory
    Chunks   int32  `json:"chunks,omitempty"`   // number of chunks (manifest.Count())
    Nat      int32  `json:"nat,omitempty"`      // number of active (not in maintenance) targets
}
```

This metadata is surfaced by `ais show nbi`, especially in verbose mode.

If the metadata is corrupted, AIS removes it and the inventory stays listable. `ais show nbi` does not count the objects and chunks of a target that has no metadata.

## Small buckets and empty local inventories

When an inventory contains relatively few object names compared with the number of targets, some targets may end up with no local inventory entries.

That is expected. In such cases, a target still stores a valid local inventory object with zero size, zero chunks, and valid NBI metadata. This allows AIS to distinguish between:

* **inventory exists but is empty on this target**
* **inventory does not exist**

That distinction matters for correct EOF behavior during distributed listing.

## Limitations and validation

NBI is intentionally narrower than general remote listing.

A useful mental model is:

* **inventory creation** is a snapshot-building job
* **inventory listing** is a fast read path over that stored snapshot

Those two phases do not accept the same controls.

### Why creation is narrower than regular listing

Inventory creation is not an ad hoc `ls` request. It builds a reusable artifact that must be:

* complete within the requested scope
* deterministic for a given bucket, prefix, property set, and cluster map
* easy to store, merge, and paginate later
* represented as a flat, lexicographically ordered namespace snapshot

That is why several options that make sense for a live list request do **not** make sense during inventory generation.

### Restrictions during inventory creation

| Option / behavior                   | Description                                                                                              |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------- |
| non-empty `continuation_token`      | Inventory creation always starts from the beginning of the selected namespace.                           |
| `start_after`                       | Not supported during inventory generation.                                                               |
| `--cached` (`LsCached`)             | Not applicable. Inventory creation walks the remote bucket namespace, not only currently cached content. |
| `--not-cached` (`LsNotCached`)      | Not applicable for the same reason.                                                                      |
| `LsMissing`                         | Not supported during creation.                                                                           |
| `LsDeleted`                         | Not supported during creation.                                                                           |
| `--archive` / `LsArchDir`           | Inventory creation does not expand archive contents.                                                     |
| `LsInArchOnly`                      | Inventory creation does not expand archive contents.                                                     |
| `LsBckPresent`                      | Not applicable. Inventory creation operates on a concrete remote bucket request.                         |
| `LsDontHeadRemote`                  | Inventory creation requires normal remote-bucket validation.                                             |
| `LsDontAddRemote`                   | The bucket must participate in normal AIS metadata flow.                                                 |
| `lsWantOnlyRemoteProps`             | NBI creation stores selected inventory properties rather than exposing backend metadata only.            |
| `--non-recursive` (`LsNoRecursion`) | Inventory creation always stores a flat snapshot. Non-recursive behavior is a listing-time view.         |
| `--diff` (`LsDiff`)                 | Inventory creation is not a diff job.                                                                    |
| `LsIsS3`                            | Not applicable.                                                                                          |
| `LsNoDirs`                          | Always set internally; directories are never stored in inventory snapshots.                              |

### Restrictions during inventory-backed listing

| Option / behavior              | Description                                                                                                           |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------------- |
| `--cached` (`LsCached`)        | Not supported. `--cached` lists in-cluster objects; NBI lists a stored snapshot. Use one or the other.                |
| `--not-cached` (`LsNotCached`) | Not applicable. NBI serves a stored snapshot rather than computing "not present in cluster" against the live backend. |
| `LsMissing`                    | Not supported. Inventory listing is not a missing-copy inspection mode.                                               |
| `LsDeleted`                    | Not supported. Inventory snapshots do not currently track objects marked for deletion.                                |
| `--archive` / `LsArchDir`      | NBI lists stored object entries, not archive contents.                                                                |
| `LsInArchOnly`                 | NBI lists stored object entries, not archive contents.                                                                |
| `lsWantOnlyRemoteProps`        | NBI is not a pass-through remote-property listing path.                                                               |
| `--diff` (`LsDiff`)            | NBI does not perform remote-versus-cluster diff during listing.                                                       |

`ais nbi rm` with an inventory name fails with 404 if no active target has an inventory with that name. `ais nbi rm` fails with a conflict (409) while a `create-inventory` job runs for the same bucket. Targets that finished the job can remove their part of the inventory before the others return 409. Wait for the job to finish, then run `ais nbi rm` again.

If an inventory is removed or replaced while a listing reads it (e.g. `ais nbi create --force` or `ais nbi rm`), the listing fails (see Terminal invalidation in [Proxy cache lifecycle](#proxy-cache-lifecycle)). If the inventory is replaced, wait for the `create-inventory` job to finish, then start a new listing.

In short, NBI is optimized for fast, repeated listing of a previously captured bucket snapshot.

## Examples

### Create, inspect, and list

```console
## create an inventory for a GCS bucket
$ ais nbi create gs://imagenet --inv-name trainset-v1

## inspect
$ ais show nbi gs://imagenet --inv-name trainset-v1
$ ais show nbi gs://imagenet --inv-name trainset-v1 --verbose

## list via inventory
$ ais ls gs://imagenet --inventory --inv-name trainset-v1
$ ais ls gs://imagenet/train/ --inventory --paged --page-size 1000
$ ais ls gs://imagenet --inventory --prefix train/dogs/
$ ais ls gs://imagenet --inventory --nr --prefix train/
```

### Remote AIS bucket

```console
$ ais nbi create ais://@remote-cluster/datasets --inv-name snapshot-1
$ ais ls ais://@remote-cluster/datasets --inventory --inv-name snapshot-1
```

### Where inventories are stored

```console
$ ais ls ais://.sys-inventory
NAME                                              SIZE
aws/@#/training-data-v5/inv-Tp4nR7kWx             1.28GiB

$ ais ls ais://.sys-inventory --props chunked,size
NAME                                              CHUNKED         SIZE
aws/@#/training-data-v5/inv-Tp4nR7kWx             yes             1.28GiB
```

## Performance

A latency-vs-scale benchmark comparing NBI listing, regular AIS remote listing, and direct S3 access (`boto3`) from 1K to 80K objects is available at [`python/tests/perf/nbi/`](https://github.com/NVIDIA/aistore/blob/main/python/tests/perf/nbi/README.md).
