Package `xact` is the top-level home for AIStore eXtended Actions (a.k.a. batch jobs):
their static descriptor table, common interfaces, and shared lifecycle helpers.

An xaction is a long-running, asynchronous, batch job supported and tracked by AIS.
Examples include global rebalance, resilver, LRU eviction, bucket copy, bucket transform,
prefetch, download, EC encode, mirroring, list-objects, get-batch, and more.

See [TODO.md](TODO.md) for known gaps and follow-up work across all xactions.

## Terms

Used throughout this document, mostly in [Finishing and aborting](#finishing-and-aborting).

- **Work item**: an independently admitted request within an xaction instance,
  e.g. a TCO transaction, an archive request, or a GetBatch request.
  Finishing a work item does not finish the xaction.
- **Admission**: accepting new requests or work items. Closing admission does
  not stop receiving peer data.
- **Drain**: wait for queued and in-flight work. For a data mover (DM),
  `dm.Close(nil)` drains outbound streams and waits for peers' end-of-stream
  (FIN) acknowledgements; it does not unregister the receive endpoint.
- **Quiesce**: `Base.Quiesce` calls a callback until it returns done, timeout,
  or aborted. The callback defines completion; silence is not an
  acknowledgement from a peer.
- **Teardown**: `dm.Close` and `dm.UnregRecv` for a job-owned DM. A shared data
  mover (SDM) stays open; each user unregisters only its own receive endpoint.
- **Cleanup**: releasing work items, buffers, and other resources.
- **Owner path**: the path that performs teardown and calls `Finish` (usually
  `Run`), including the helpers and quiesce callbacks it starts and joins.

## Xaction kinds

The canonical source for supported xaction kinds is
`xact.Table`; the user-facing names are also visible via `ais show job --help`.

```text
archive             blob-download  cleanup       copy-bucket    copy-objects      create-inventory
delete-objects      download       ec-bucket     ec-get         ec-put            ec-resp
elect-primary       etl-bucket     etl-inline    etl-objects    evict-objects     evict-remote-bucket
get-batch           list           lru-eviction  mirror         prefetch-objects  promote-files
put-copies          rebalance      rechunk       rename-bucket  resilver          shard-index
shard-index-demand  shard-summary  summary       warm-up-metadata
```

## Subdirectories

- `xreg` - local xaction registry and lifecycle coordination.
- `xs` - concrete named xactions and shared implementations.
- other files in this package define common xaction descriptors, base structs,
  snapshots, statistics, notification helpers, and utility code.

For the canonical list of xaction kinds and their static properties, see
`xact.Table` in `xact/api_table.go`.

Xaction kinds are generally the `apc.Act*` constants defined under `api/apc`.

## Static descriptor table

`xact.Table` is the static source of truth for xaction kind properties.

Each entry maps an xaction kind to a `Descriptor`. The descriptor captures
properties that would otherwise be scattered across the codebase:

- display name;
- access defaults;
- scope;
- whether the kind can be started through the generic start API;
- whether it changes cluster metadata;
- whether it refreshes capacity statistics;
- whether it is rebalance or resilver itself;
- whether it conflicts with rebalance or resilver;
- whether it must be aborted by rebalance;
- whether it can idle between requests;
- whether it exposes extended statistics;
- whether registry history should be kept briefly and quietly;
- whether it reports status to IC.

The table is intentionally static. Runtime state belongs to the local registry,
xaction instances, snapshots, IC notifications, or action-specific managers.

## Xaction scope

Each descriptor has a scope:

- `ScopeG` - cluster-wide xaction.
- `ScopeB` - bucket-scoped xaction.
- `ScopeGB` - either one bucket or all buckets.
- `ScopeT` - single-target xaction.

Scope describes the natural domain of the xaction kind. It does not by itself
define how status is queried, how the xaction is started, or whether the xaction
reports to IC.

For example, resilver is target-local and therefore `ScopeT`. Rebalance is
cluster-wide. Many storage-service and multi-object operations are bucket-scoped.

## Starting xactions

`Descriptor.Startable` means the xaction can be started via the generic
`StartXaction` path.

A non-startable xaction may still be a normal xaction. It can have registry
state, snapshots, statistics, abort semantics, and status reporting. It is simply
started through a different path.

Examples of non-generic start paths include:

- bucket copy, move, and transform APIs;
- PUT-triggered EC and mirroring lifecycles;
- list-objects request handling;
- GetBatch request handling;
- action-specific managers such as download;
- periodic or resource-triggered background work.

Therefore, do not interpret `Startable == false` as "not a real xaction" or
"not visible in status." It only excludes the generic start API.

## Two-phase start

Copy, transform, rename, and archive jobs start in two phases - begin and commit - driven by the
proxy (`ais/prxtxn.go`) and executed by all targets (`ais/tgttxn.go`):

| Phase | One job per request: TCB, rename | Shared job: TCO, archive |
|---|---|---|
| begin | construct the xaction, register its receive endpoint; do not run | find the running xaction or start a new one; add a work item (WI) |
| commit | run the xaction constructed at begin | execute the WI |
| abort | `TxnAbort`: release everything and finish | `AbortWI`: remove the WI; abort the job only if no other WI has begun or committed |

Why it is done this way:

- **Endpoints are registered at begin, not at commit.** Targets commit at different times. The first one
  to run starts sending right away, and all the others must be ready to receive.
- **Commit runs the xaction constructed at begin, and never renews it.** A faster target may fail and
  abort the job on all peers before a slower target gets to commit. The registry skips aborted xactions,
  so renewing at this point would construct a second one: same ID, same endpoint name, while the first
  one still holds the endpoint.
- **Commit does not fail when the job is already aborted.** `Run` checks for the abort before opening
  streams, releases the endpoint, and finishes. The user gets the job ID, and the cause of the abort -
  by waiting for the job or showing it.
- **`TxnAbort` must finish the xaction.** There is no `Run` to do it. Otherwise, the xaction stays
  "running" forever, holds its endpoint, and prevents other jobs from starting on the same bucket
  (`xreg.LimitedCoexistence`).
- **`TxnAbort` marks the xaction aborted first.** `UnregRecv` quiesces unless the xaction is aborted, and
  the proxy (and the user) would have to wait for it.
- **`AbortWI` never tears down the job.** A shared job is already running, and `Run` is the one to release
  its resources (see [Ownership](#ownership)). Aborting the last WI only signals `Run`. The abort is not
  broadcast: the proxy aborts the WI on all targets, and peers may have other work items.

### Endpoint names

The endpoint name is derived from the xaction ID. Two xactions with the same ID cannot coexist, even
if one of them is already aborted: aborted does not mean that the endpoint is released.

A duplicate transport endpoint (`errDuplicateTrname`) is, therefore, always a bug. Do not retry, and do not
ignore it - find out why the ID was reused.

- TCB and rename: the proxy generates a new ID for each request.
- TCO and archive: each target derives the ID on its own, from the buckets, cluster metadata versions, and
  the current minute (`xreg.GenBEID`). Restarting the same job within the same minute would produce
  the same ID. `GenBEID`, therefore, checks the registry, including aborted and finished xactions, and
  then uses the exact time of the request (assigned by the proxy). The lookup must use the full ID,
  including its prefix, if any (`xact.PrefixTcoID`).
- Targets that do not have the same history - e.g., one of them failed to begin - may disagree on the ID
  upon the very next restart. The request fails with `ErrBusy`, and the one after that succeeds.

## Local registry

Each target maintains a local xaction registry.

The registry is responsible for local lifecycle coordination:

- create or renew a running xaction;
- find running xactions;
- enforce limited coexistence rules;
- abort selected xactions;
- keep recently finished xactions briefly for status/history;
- expose local snapshots.

The registry is local to each daemon. Cluster-wide status is built either by
aggregating local snapshots from targets or by using IC status for xactions that
report to IC.

## Snapshots

A snapshot, or [`core.Snap`](../core/xaction.go), is a local description of an xaction instance.

Snapshots are the general-purpose status representation for xactions registered
locally. A snapshot can include common fields such as kind, ID, bucket, start
and end time, aborted/finished state, counters, and optional extended
xaction-specific statistics.

The snaps-based model is the broadest status model: targets expose their local
snapshots, and the caller or proxy aggregates them as needed.

This model is used by generic job display paths such as `show job`, and it is
the fallback for xaction kinds that do not participate in generic IC status
reporting.

## Status and wait models

AIS has more than one status/wait model because xactions have different
lifecycles and scaling requirements.

At a high level:

- snaps-based status queries local registry snapshots;
- IC status queries status reported to Information Center proxies;
- action-specific status uses custom machinery for xactions with specialized
  managers or protocols.

The descriptor table declares which generic model is valid for a given kind.

## Snaps-based status

In the snaps-based model, each target exposes local xaction snapshots. A caller,
usually via a proxy, aggregates per-target results.

This model is general and does not require targets to proactively report status
to IC. It works for xactions that maintain local registry state, including kinds
that are not IC-tracked.

Use snaps-based status/wait when:

- `Descriptor.ICMode == ICNone`;
- the xaction has local registry state but no generic IC status path;
- the caller needs target-by-target detail;
- a CLI or API path intentionally aggregates local target snapshots;
- the xaction has no meaningful IC terminal/progress reporting contract.

`ICNone` does not mean "no status." It means "no generic IC status path."

## IC status

IC stands for Information Center.

IC is a bounded set of AIS proxies that includes the current primary. For
xactions that report to IC, targets notify IC members about terminal state
and, for some kinds, periodic progress. Clients can then query or wait on one
IC proxy instead of polling every target.

This is primarily a scalability boundary.

IC bounds the client-facing query fanout to a single proxy regardless of cluster size.
Target-side push notifications still travel from every target to each IC proxy, but the
inbound rate is bounded by xaction lifecycle events, not by client poll frequency.

Generic IC status/wait is available only when the descriptor's `ICMode` is
non-zero.

## ICMode

`Descriptor.ICMode` declares whether and how the xaction kind reports status to
IC.

Modes:

- `ICNone` - the kind does not support the generic IC status/wait path.
  Callers must use snaps-based status/wait or an action-specific status path.
- `ICUponTerm` - targets notify IC when the xaction reaches terminal state.
- `ICUponProgress` - targets periodically notify IC with progress.

`ICUponProgress` is normally used together with `ICUponTerm`: progress updates
keep IC current while the xaction is running, and terminal notification closes
the lifecycle.

Most IC-tracked xactions use `ICUponTerm`.

`ActDownload` is the current progress-reporting case: targets push periodic
progress and also finalize on terminal state.

## ICNone

`ICNone` can mean several different things depending on the xaction kind.
The related reasons fall into three categories:
* intrinsic (e.g., ScopeT)
* action-specific machinery (e.g., list-objects)
* historical scope where IC reporting could be added later (e.g., multi-object kinds that may _idle_ between requests)

Again, `ICNone` does not mean "no state" or "no status." It only means that
the generic IC status/wait APIs must not be used for that kind.

## Waiting

Waiting is status plus a completion condition.

Generic wait APIs must use the correct status model:

- IC wait is valid for IC-tracked kinds. When the caller provides kind, the client
     validates `ICMode` before issuing the request.

     > ID-only status/wait requests are also valid; in that case the server resolves
     > the xaction ID and owns the final status/error semantics.

- Snaps-based wait is valid for all xactions. The completion condition is
  chosen by the caller: `args.Finished()` for normal lifecycles,
  `args.Idle()` for demand-driven or idle-cycle xactions where "finished"
  is delayed for a separately configured idle timeout
  after useful work is done (see `xact.IdlesBeforeFinishing`).

This distinction matters because a wait path that queries IC for a non-IC
xaction can wait forever or return misleading state. Conversely, forcing every
client to poll all targets for an IC-tracked xaction defeats the scalability
benefit of IC.

For small jobs, waiting for a shared xaction to go idle can dominate the runtime.
See [Disproportionate wait times for small jobs](TODO.md#disproportionate-wait-times-for-small-jobs).

When adding a new xaction kind, define its status/wait model explicitly in
`xact.Table`.

## Idling xactions

Some xactions are demand-driven and may temporarily have no work while still
remaining alive. These kinds set `Descriptor.Idles`.

An idling xaction may transition through an idle state between requests. The
absence of current work does not necessarily mean the xaction is permanently
finished.

This affects status and IC reporting. For some idle-cycle xactions, a simple
terminal notification model is not a good fit. Those kinds should either remain
`ICNone` and use snaps-based or action-specific status, or explicitly implement
progress-based IC reporting.

Examples of idle or demand-driven categories include:

- on-demand EC/mirroring lifecycles;
- multi-object operations;
- list-objects;
- GetBatch;
- long-running background managers with intermittent work.

## Finishing and aborting

`Abort` is asynchronous and, lifecycle-wise, instantaneous: an accepted abort
marks the xaction aborted and stopping, records the cause, and signals
`ChanAbort` - all at once.

> `Abort` marks the xaction aborted, marks it stopping, records
the cause, and signals `ChanAbort`. These steps are not atomic: concurrent
observers can see intermediate state during the call.

Every xaction must still perform its own, xaction-specific cleanup. Depending
on the kind, that may include draining work items, closing streams,
unregistering receive endpoints, and releasing resources. Aborted, therefore,
does not mean exited.

In a cluster-wide job, each target runs its own instance. IC notifications
report each instance's result; they do not confirm that peer-to-peer work has
completed.

### Lifecycle

`Base` keeps the lifecycle (`eutime`) and the abort outcome (`abort.done`) separately:

| Phase | `eutime` | `RunState()` unless aborted |
|---|---|---|
| running or idle | 0 | running; idle (`DemandBase` only) |
| stopping: admission closed; drain, receive, or teardown may remain | `cos.MSB64` | running or idle |
| finishing: `Finish` in progress | `finishSentinel` | running or idle |
| finished | end time | finished |

> Similar to `Abort`, `Finish` entails several steps - it records the end time before closing `ChanAbort` and calling `onFinished` to publish notifications (and refresh capacity where configured).

Aborted takes precedence in `RunState()` in all phases, including after `Finish`.
Stopping and finishing are internal phases, not wire run-state values.

For callers:

- `IsDone()` is true from stopping on; it does not mean `Finish` has run.
- `EndTime()` is zero until finished.
- `ChanAbort()` closes on both abort and `Finish`; use `IsAborted()` or
  `AbortErr()` to tell them apart.
- `BackendCtx()` is canceled on abort and finish; it is for backend calls, not
  a lifecycle signal.
- Finished does not mean success - check `IsAborted()` or `AbortErr()` as well.

### Operations

| Method | Accepted | Effect |
|---|---|---|
| `SetStopping()` | before stopping | enter stopping; return true only to the caller that made the transition |
| `DemandBase.Stop()` | first call | mark stopping, unregister the idle hk callback, close the idle channel; do not drain or finish |
| `Base.Abort(err)` | before stopping, if not yet aborted | record the abort and its cause, mark stopping, cancel `BackendCtx`, signal `ChanAbort`; do not call `Finish` |
| `Base.AbortByOwner(err)` | before finishing, if not yet aborted | same as `Base.Abort`; owner path only |
| `Finish()` | before finishing | record end time, publish notifications, refresh capacity where configured; repeated calls have no effect |

The first accepted abort keeps its cause. `RecvAbortByOwner` also keeps the
received-abort marker, so the cause is not broadcast again.

Overrides may do more. For example, `DemandBase.Abort` calls `Finish` right
after an accepted base abort.

### Ownership

- When callbacks race to clean up, the caller that wins `SetStopping` owns the
  cleanup: it either performs it or signals `Run` to do so.
- Outside callers use the xaction's `Abort`, including any kind-specific
  override. Once stopping, `Base.Abort` rejects these calls.
- After stopping, the owner may still hit a failed close, a peer timeout, or an
  Smap change. It records the failure with `AbortByOwner` and still calls `Finish`.
- Choose by the caller's role, not by the current state: do not try `Abort`
  and fall back to `AbortByOwner`.
- Example: sentinel polls peers concurrently and joins the polls before
  returning to the owner, which then calls `Finish`. A T2T or IC handler that
  reports the same error is not on the owner path.
- Exception: archive work items call `AbortByOwner` from their own quiesce. A
  work item holds `pending`, which keeps `Run` from the idle exit; after any
  earlier abort, the call has no effect; `Run` wakes on `ChanAbort` and finishes.

### Completion by kind

| Kinds | Normal | Abort |
|---|---|---|
| finite, no peer protocol (e.g. cleanup, prefetch) | `Run` joins its work, then finishes | `Run` exits and finishes; propagation is kind-specific |
| `DemandBase.Abort` users (EC, mirroring, download); list overrides `Abort` | idle timer leads to the normal stopping path | `Finish` runs in the aborting goroutine; `Run` may still be cleaning up |
| TCB, TCO | drain outbound streams, broadcast 'done', quiesce until all peers are done, unregister, finish | sentinel callbacks use `AbortByOwner` (TCO: also a failed `dm.Close`); an outside abort of TCO before `Stop` finishes early via `DemandBase.Abort` |
| archive | stop admission, then as TCB/TCO | same as TCO |
| GetBatch (x-moss) | idle `fini` claims stopping, unregisters from SDM, cleans up, finishes | override cleans up after the base abort succeeds; `DemandBase.Abort` finishes before that cleanup |
| shard-index-demand | `onIdle` closes admission; `Run` joins workers, releases queued work, finishes | override records the abort and signals workers; `Run` cleans up and finishes |

Rebalance and resilver have their own lifecycle and stage coordination; see
[`reb`](../reb) and [`res`](../res).

For TCB, TCO, and archive, sent does not mean received: each peer must confirm that it has
finished sending. T2T 'done' control provides the confirmation; sentinel status
polling recovers a lost 'done' and detects an aborted or unresponsive peer.
Archive work items also send a per-work-item 'done' (with the number of objects sent)
to the designated target. Single-target jobs have no peers to coordinate with.

Abort propagation is kind-specific: T2T broadcast, IC abort, or a cluster
event. Keep the original cause, and do not rebroadcast a received abort.

A failed data-mover stream is also an abort path. When a receiver ends a stream
request with an error - including the Rx timeout (`transport.rx_timeout`) - the
sender's stream terminates and aborts its xaction (`dm.SetXact`). The receiver
records the error; whether it aborts right away is kind-specific: x-list and
lrit pages do; others learn of the sender's abort via T2T broadcast, sentinel
polling, or (rebalance) the abort-stage notification.
SDM (x-moss) reconnects instead; EC streams opt out of the Rx timeout (see
[TODO.md](TODO.md#ec-enable-stream-receive-deadlines)).

### Bucket-level errors

A job that depends on a given bucket aborts when this bucket - source or
destination - is gone or offline. Continue-on-error (`--cont-on-err`) does not
apply: it is only for errors that affect individual objects.

Bucket-level error is any error that satisfies `cmn.IsErrBucketLevel`:

- the bucket is not present in the BMD: destroyed or evicted;
- remote backend, or remote AIS cluster, reports that the bucket does not exist;
- remote bucket is offline (`ErrRemoteBucketOffline`): present in the BMD, but
  the target runs without the respective backend.

Connection errors and timeouts are _not_ bucket-level.

| Scope | Upon bucket-level error |
|---|---|
| one bucket, or one source and one destination | abort |
| multiple buckets (e.g. summary of all buckets) | record the error, keep going with the rest |
| GetBatch (x-moss) | per request: one shared xaction serves unrelated requests |
| cluster-level (e.g. global rebalance) | record the error, keep going with the rest |

When writing a new job:

- Check for a bucket-level error _before_ checking for "not found": a missing
  bucket is also a 404, and must not be handled as a missing object - in
  particular, not when the next step is to delete the in-cluster copy.
- Use `abortBckErr` (`xact/xs`). It aborts the job, or - when the job is already
  stopping and can no longer be aborted - records the error.
- `BckJog` and `BckJogRunner` do it for the errors returned by their callbacks:
  return the original error, or wrap it with `%w`.
- Check in the error path only.

Not every missing bucket can be recognized. S3 `HEAD(object)` returns the same
404 for a missing object and a missing bucket - see the note at
`cmn.IsErrRemoteObjNotFound`.

### Known gaps

- x-list: a late request for the next page may re-create the xaction with the same ID while the previous
  one still holds the endpoint. The resulting duplicate is reported as an abort or a late continuation
  (see `beginStreams` in `xs/lso.go`) rather than prevented.
- `Abort` checks the state and sets `abort.done` in separate steps: a concurrent
  `Finish` can publish success before the abort is recorded (compare the TODO
  in `reb/globrun.go`). `AbortByOwner` has the same window, so its callers must
  join their helpers before calling `Finish`.
- An end time does not mean all resources are released: `DemandBase.Abort`
  finishes before `Run` tears down; x-moss abort finishes before cleanup;
  archive calls `Finish` before its final work-item cleanup.
- After `DemandBase.Stop`, outside aborts are rejected. Sentinel polling
  recovers a peer abort, but not a dropped user stop.

## Rebalance and resilver coexistence

Some xactions require a stable target set. Others can safely run concurrently
with global rebalance or node-local resilver. The descriptor table captures this
with two primary flags:

- `ConflictRebRes`
- `AbortByReb`

`ConflictRebRes` means the kind must not start while rebalance or resilver is
already running. Conversely, rebalance or resilver must not start while this
kind is running.

`AbortByReb` means an in-flight instance of this kind is aborted when a new
global rebalance starts.

These flags often travel together: if a job needs a stable target set to start,
it usually needs the same stable set to finish. Exceptions are deliberate and
must be documented in `api_table.go`.

Current exception classes include:

- `AbortByReb` without `ConflictRebRes`:
  long-running or on-demand work that should not be refused merely because
  rebalance is currently running, but cannot correctly survive a topology
  change mid-flight.

- `ConflictRebRes` without `AbortByReb`:
  work where a partial result remains useful or recoverable, and aborting near
  completion would be wasteful.

## Rebalance and resilver descriptors

`Descriptor.Rebalance` and `Descriptor.Resilver` mark the xactions that are
themselves rebalance or resilver.

These flags are not generic conflict flags. They are used by registry and
coexistence logic to recognize self-conflicts and rebalance/resilver-specific
behavior.

`ActMoveBck` is rebalance-like and is marked accordingly because it moves data
between nodes as part of a bucket move.

## Stable target set

A stable target set is required when a job cannot correctly continue across a
cluster membership change.

A kind requires a stable target set if it sets either:

- `ConflictRebRes`;
- `AbortByReb`.

Xactions that open intra-cluster peer-to-peer streams generally pin those
streams to the Smap snapshot selected at construction. If the target set changes
while such a job is running, the original routing and stream assumptions may no
longer be valid.

## Metadata and capacity effects

`Descriptor.Metasync` means the xaction changes cluster metadata and must
participate in metadata synchronization semantics.

`Descriptor.RefreshCap` means capacity statistics should be refreshed on
completion.

These flags are independent of status reporting. An xaction can update metadata
or capacity while using IC status, snaps-based status, or an action-specific
status path.

## Extended statistics

`Descriptor.ExtendedStats` marks xactions that expose xaction-specific extended
statistics in addition to common snapshot fields.

Extended statistics belong to the snapshot/status representation. They do not
imply a particular status transport. They may be surfaced through snaps-based
queries, action-specific paths, or IC-backed status depending on the kind.

## Quiet logging and brief history

`Descriptor.Quiet` suppresses verbose per-state log records. `V(4, ModXs)`
overrides this suppression: verbosity level 4 or higher, or selecting the `xs`
logging module, enables these records.

`Descriptor.Brief` selects short finished-history retention for high-rate,
short-lived xactions. Entries become eligible after `hk.OldAgeXshort` (one
minute), or `hk.OldAgeXshortV` (ten minutes) at `V(4, ModXs)`, and are removed
by the approximately two-minute housekeeping pass. Remaining entries keep this cleanup armed even
without new completions; each pass uses the current verbosity.

List-objects uses both flags. GetBatch/x-moss uses `Quiet` only: it serves multiple
work items per instance and retains its finished history under the ordinary
`hk.OldAgeX` and `keepOldThreshold` policy. Neither flag limits live tracking.

## Action-specific status paths

Some xactions intentionally do not use the generic IC status path because they
have their own manager, protocol, or aggregation model.

Examples include:

- list-objects, where clients stream pages directly and generic job display uses
  snapshots;
- GetBatch/x-moss, which is proxy-coordinated and uses target-direct status;
- synchronous operations where a proxy aggregates per-target results and returns
  directly to the caller.

For these kinds, keep `ICMode == ICNone` and document the intended status path
near the descriptor entry.

## Adding a new xaction kind

When adding a new xaction kind, update `xact.Table` first.

Decide and document:

1. Scope:
   - cluster, bucket, bucket-or-global, or target-local.

2. Start path:
   - generic `StartXaction`, action-specific API, workload-triggered,
     periodic, or internal.

3. Registry behavior:
   - whether the xaction registers locally;
   - whether it can idle;
   - how long finished state should remain visible.

4. Status/wait model:
   - IC status/wait;
   - snaps-based status/wait;
   - action-specific status/wait.

5. IC reporting:
   - `ICNone`;
   - `ICUponTerm`;
   - `ICUponProgress`;
   - or a combination.

6. Rebalance/resilver coexistence:
   - whether a stable target set is required;
   - whether to refuse start during rebalance/resilver;
   - whether to abort on new rebalance.

7. Metadata and capacity effects:
   - `Metasync`;
   - `RefreshCap`.

8. Extended statistics:
   - whether common snapshot fields are enough;
   - whether `Snap.Ext` should carry action-specific data.

9. User-facing behavior:
   - CLI display;
   - wait semantics;
   - abort semantics;
   - documentation links.

If the kind has `ICMode == ICNone`, make sure generic IC status/wait callers
fail explicitly or route to the correct snaps-based or action-specific path.

## Common mistakes

Avoid treating `Startable == false` as "not visible" or "not a real xaction."

Avoid treating `ICNone` as "no status."

Avoid using generic IC wait for a kind that does not report to IC.

Avoid adding a new xaction kind without deciding how it behaves during global
rebalance and node-local resilver.

Avoid assuming that idle means finished, or that aborted means exited.

Avoid treating `IsDone()` as finished: it includes stopping.

Avoid renewing an xaction at commit: run the one constructed at begin
(see [Two-phase start](#two-phase-start)).

Avoid using `Abort` for an owner-detected failure after `DemandBase.Stop`: the
base call is rejected. Use `AbortByOwner` and leave `Finish` to the owner.

Avoid calling `AbortByOwner` from outside the owner path.

Avoid treating any 404 as a missing object: check for
[bucket-level errors](#bucket-level-errors) first.

Avoid teardown in an `Abort` override unless `Base.Abort` (or
`DemandBase.Abort`) returned true for that call. A stopping callback may
already own that cleanup.

Avoid reporting success for a peer-coordinated job when peers' receipt of
all data cannot be confirmed.

Avoid adding action-specific status machinery without documenting why generic
snaps or IC status is insufficient.

## User-facing documentation

This README is developer-facing. It describes internal xaction structure and
status models.

For user-facing commands, examples, and operational documentation, see:

- `docs/cli/job.md`
- `docs/cli/download.md`
- `docs/rebalance.md`
- `docs/batch.md`
- `docs/cli/object.md`
- `docs/storage_svcs.md`
