Track known gaps and follow-up work for the shared framework and all xactions,
including those implemented outside `xact/xs`. See the [xaction lifecycle](README.md).

## Contents

- [Remote prefix iteration: single designated target](#remote-prefix-iteration-single-designated-target-highest-priority)
- [Cluster metadata: declared per-job policy](#cluster-metadata-declared-per-job-policy)
- [On-demand adaptive rate limiter for jobs](#on-demand-adaptive-rate-limiter-for-jobs)
- [Disproportionate wait times for small jobs](#disproportionate-wait-times-for-small-jobs)
- [Data mover: finish without the receive-side quiesce](#data-mover-finish-without-the-receive-side-quiesce)
- [Out-of-band control for all xactions](#out-of-band-control-for-all-xactions)
- [EC: enable stream receive deadlines](#ec-enable-stream-receive-deadlines)
- [prune: report the source-check errors](#prune-report-the-source-check-errors)
- [Miscellaneous](#miscellaneous)

## Remote prefix iteration: single designated target (highest priority)

`lrit._prefix` (xs/lrit.go): except for prefetch's designated-target flow, every target lists the entire remote
prefix (`lsoPage`), page by page, and keeps only the names it owns (HRW).
`XactNBI.Run` (xs/create_nbi.go) also lists the remote bucket on every target before `filterKeepMine`;
the duplication is not confined to `lrit`.

- backend list traffic grows with cluster size: N targets, N times the `ListObjects` calls
- larger clusters increase throttling pressure (429 or provider-reported 503); retries follow the bucket's backend policy
- callers: prefetch, evict and delete (xs/evict.go), archive, tcobjs - all list-range-prefix jobs on remote buckets

Overhaul to an R-flow, as in list-objects (ais/plso.go `lsObjsR`; xs/lso.go):

- one designated target, `HrwTargetTask(xid)`, calls `backend.ListObjects`; listing retries stay on it alone
- all participants must agree on the request/work-item ID and Smap used to select the DT and assign names;
  a reused demand xaction can have multiple requests, so distinguish their page streams
- DT shares pages, or per-target subsets of names, with the other targets (reuse the list-objects R-flow
  machinery where possible); other targets iterate received names as they do local pages today
- initialize receivers before the DT starts publishing pages (as `lsObjsR` does); bound buffered pages,
  propagate listing errors, and distinguish an empty page with a continuation token from end of listing
- abort on DT failure or relevant target/placement changes; do not silently reassign the DT mid-listing
- unchanged: AIS buckets (`nextPageA`), explicit lists and ranges (`_list`, `_range`)

## Cluster metadata: declared per-job policy

Jobs obtain cluster metadata ad hoc via `core.T.Sowner().Get()` / `core.T.Bowner()`, without a declared
policy for when it is captured, how long it remains valid, or which changes invalidate it:

- stored snapshots: sentinel in tcb/tcobjs/archive, dpromote and lso (`r.smap`), moss (`wi.smap`)
- capture at different boundaries: `create_nbi.Run` holds one Smap through listing and finalization;
  `newNpgCtx` captures one per context; prefetch/evict pass one to `lrit.run`; nsumm selects its remote
  listing DT during construction and captures BMD when expanding a bucket query
- fresh lookups also occur inside operations (e.g., destination selection in `coi.do`, ais/tgtobj.go), so retaining
  a snapshot in the parent does not ensure that every dependent operation uses it

Existing reactions are partial and separate:

- `AbortByReb` (xact/api_table.go), enforced only when a rebalance starts (reb/globrun.go: `xreg.AbortByNewReb`)
- in-job checks at arbitrary points: `CheckSameTargets` in sentinel (tcb, tcobjs), lso, moss;
  archive per-shard quiesce (`archwi.qcb`) uses the strict `CompareTargets`
- BMD application: `_postBMD` aborts jobs on removed buckets; `_abortDisabled` aborts mirroring/EC
  when disabled (ais/tgtcp.go). These are not a general metadata-consistency policy

Unlikely events:

- relying on `AbortByReb` for metadata consistency leaves a gap when no rebalance starts (disabled,
  `--no-rebalance`, or a change that triggers none); in-job checks cover only selected paths
- no declared policy for bucket generation (BID), relevant props, or bucket placement overrides;
  a destroy/re-create can change BID even when the name is unchanged between observed BMD versions

Direction:

- declare defaults per kind in `xact.Table`: no dependency, snapshot with invalidation, or just-in-time
  metadata; specify whether the snapshot belongs to the xaction or an individual work item
- keep optional job snapshots in shared state (e.g., `xact.Base`), and work-item snapshots with the item;
  pass them to dependent operations rather than replacing every fresh lookup indiscriminately
- on Smap publication (`meta.SmapListeners` / `ListenSmapChanged`), check affected running jobs;
  a version bump alone is not grounds for abort. `CheckSameTargets` compares target membership/state
  and relative cluster placement weights, but ignores proxy-only changes, target restarts and endpoints;
  jobs depending on peer incarnation/endpoints need additional handling (`CompareTargets`)
- add corresponding checks at BMD publication: track all dependent buckets (including source and
  destination), BID and relevant props/placement overrides; unrelated bucket changes must not abort a job
- close the snapshot/registration race by rechecking after registration; schedule checks/aborts outside
  metadata locks and avoid listener registration/unregistration inside Smap callbacks
- use `ErrMembershipChange` for target/placement invalidation and a suitable bucket error for BMD changes;
  retain `AbortByReb` for rebalance-specific coexistence/resource conflicts

## On-demand adaptive rate limiter for jobs

Current behavior:

- with backend `enabled` or `on_demand`, `rlbackend` (ais/rlbackend.go) shares a per-(bucket, verb)
  `cos.AdaptRateLim` per target (`Bck.NewBackendRateLim`) and retries safely repeatable calls via
  `rlbackend.retry`, returning `ErrBackendRetry` when backend throttling exhausts retries
- `lrit.lsoPage` follows the bucket policy, with no AIS LIST retries when both modes are off
- moss's `adv.Sleep` and admission 429s concern local resource pressure; they are separate from backend throttling

Goal: one mechanism for backend throttling; retain distinct handling for other retryable failures and local load.

- make token acquisition and retry backoff cancellation-aware
- account for participating callers when dividing the budget; a single LIST DT currently receives only the per-target share

## Disproportionate wait times for small jobs

Waiting for any job that idles before finishing takes at least 8s, no matter how small the job is.
The cost comes from the common code (`xact/api*`, `xact/demand.go`, `api/xaction.go`) and applies to all
kinds with `Idles: true` in [xact.Table](api_table.go): archive, copy-objects, etl-objects, EC get, put, and
respond, put-copies, download, list, get-batch, and shard-index-demand.

With `timeout.max_keepalive=5s`, the minimum is 6s + 2s:

- [DemandBase.IsIdle](demand.go): `max(MaxKeepalive() + 1s, 4s)` since the last pending work item completed;
  grows with `timeout.max_keepalive`
- [snapsIdle.check](api_wait.go): two consecutive idle observations, `MinPollTime` (2s) apart
- [pollAny](../api/xaction.go): in addition, the interval between polls grows with the specified timeout: up to 1s for
  the default 1m, 9s for 10m, and `MaxProbingFreq` (30s) at most. A longer timeout delays the first idle observation
- [WaitForXaction](../api/xaction.go) selects the idle condition by kind: all callers pay, including CLI `--wait` and tests

E.g. local playground run (three 3-byte objects, three local targets):

| Command | Waits for | Time |
| --- | --- | --- |
| `ais archive bucket --list ... --wait` | idle | 9.0s |
| `ais cp --list ... --wait` | idle | 8.1s |
| `ais cp --list ... --timeout 10m` | idle | 11.5s |
| `ais cp BUCKET BUCKET --wait` | finished | 2.0s |

It adds up: the four waiting commands in [arc_test.in](../cmd/cli/test/arc_test.in) take 37s in total.

Correctness: the job is shared. Another request with the same source and destination buckets can extend the wait
and contribute unrelated errors.

Direction:

- wait for a specific work item by its ID (WID) rather than for the shared job to go idle; start with archive,
  copy-objects, and etl-objects. Currently, the respective APIs return only the job ID
- complete a work item only when all its participants are done; e.g., for archive: after the designated target
  accounts for all peer sends and finalizes the shard (see [XactArch.finishWI](xs/archive.go))
- kinds with no client-visible work item (EC, put-copies): consider reporting the number of pending work items in
  the snapshot, to tell "nothing to do" from "idle long enough". A zero count on one target does not prove that
  other targets have nothing in flight
- preserve per-request errors, aborts, and timeouts. An existing destination object alone does not prove that an
  overwrite succeeded
- do not shorten the idle window globally, and do not increase cluster-wide polling for large jobs

Test overlapping requests with the same source and destination, a slow peer, and a failed overwrite.
Measure separately from [data mover teardown](#data-mover-finish-without-the-receive-side-quiesce), which adds its own wait.

## Data mover: finish without the receive-side quiesce

DM receive teardown adds a quiet-period wait to successful jobs, even after sentinel coordination:

- `XactTCB.run` -> `DM.UnregRecv` -> `DM.quiesce(transport.quiescent)` (transport/bundle/dmover.go)
- `transport.quiescent` defaults to 10s (validated minimum 8s); receive activity can extend the wait
- a sentinel `QuiDone` means peers sent their completion markers, not that every data callback has finished
- observed example: copying 20 small objects takes about 13s; this fixed teardown cost also affects CLI e2e

This is not every job's total delay after its last object: tco/archive also have demand-idle and
per-transaction completion lifecycles, and single-target/no-DM paths do not incur DM receive teardown.

The receive-side quiesce cannot be skipped as is: with `bundle_multiplier` > 1, `Streams.Send` round-robins
across streams to the same destination, so a peer's `done` may arrive before its last objects on another stream.

Approach (coordinate with [out-of-band control](#out-of-band-control-for-all-xactions); counts also apply to in-stream markers):

- freeze each sender's per-destination data count after all local producers stop; send failures must
  prevent successful completion. Transport queue acceptance alone is not a delivery acknowledgment
- receiver counts completed application callbacks per sender, after consuming the payload and completing
  the write; `DM.wrapRecvData` calls `InObjsAdd` before the callback and cannot prove this
- a peer is complete only after its `done` arrives and completed counts match, including an explicit zero;
  scope counts to xaction/transaction IDs and make duplicate control delivery idempotent
- cover per-transaction completion in tco as well as whole-xaction teardown; otherwise a work item
  may be released before its last data callback finishes
- once all expected peers satisfy this rule, and local work/receives are drained: explicitly authorize
  `UnregRecv` to skip `DM.quiesce`. Track callback exit and any asynchronous finalization before freeing state
- preserve existing abort/error cleanup and the quiet-period fallback whenever successful drain is unproven;
  timeout or fail on missing peers, stream errors, or count mismatches rather than waiting forever
- validate with `bundle_multiplier` > 1, delayed data/control, duplicate markers and failed writes;
  include unknown-size ETL payloads (count completed objects, independent of their size)

Goal: remove the additional receive quiet period. Sentinel probing is typically about 1s, but other job
lifecycles and work still contribute to elapsed time. Consider a feature flag for the first release.

Not recommended: `done` on every stream (each stream is FIFO, and receive callbacks run inline:
`rxloop` -> `rxObj` -> `recv`). This requires covering every stream, including reconnects and failures,
and still draining any work deferred by callbacks; prefer a count-based protocol independent of stream layout.

## Out-of-band control for all xactions

In-stream control (`transport.OpcDone`) is replaced with T2T control
(xact/t2tctrl.go: `POST /v1/xactions/t2tctrl/{xkind}/{xid}/{wid}/{opcode}`; `SendCtrl`, `BcastCtrl`);
an in-stream 'done' from an older peer aborts the job (`abortInbandDone`).

Goal: reliable control, independent of data streams and DM. HTTP alone does not supply delivery or completion guarantees.

- today, `target.xactCtrl` (ais/tgtxact.go) dispatches kind-specific opcodes (`xact.Peer`) to x-moss, tcb, tco, and archive, aborts
  other kinds on `xact.OpcodeAbortXact` (see `xact.RecvAbortXact`), and answers `xact.OpcodeStatus`
- abort: T2T only (`xact.Base.BcastAbort`, gated by `SkipAbortBcast`) - tcb, tco, archive, and
  x-list (designated target) start a `ChanAbort` watcher in `Run` (see `bcastOnAbort`)
- sentinel progress: T2T `xact.OpcodeStatus` poll, only to the peers that did not send done (`sentinel.poll`)
- done: T2T for tcb, tco, and archive (xaction-level: `BcastCtrl`, `sentinel.recvDone`);
  archive work-item 'done' with the number of objects sent (`archwi.sendDone`, `XactArch.RecvCtrl`)
- x-list page timeout: the proxy sends one asynchronous `Abort2PC` to the designated target if its
  page call times out. peers waiting for the page can time out locally
  - best-effort, single attempt: a lost abort leaves the designated target running until `lso.idle_time`
- add opcodes as needed: done (with per-destination counts, see above)
- delivery: `SendCtrl` waits for an HTTP response; `BcastCtrl` launches asynchronous sends and only logs
  failures. Add bounded retries/acknowledgments or a receiver-side status fallback for completion
- ordering: initialize receive state before producers start; handle control arriving before xaction/work-item
  registration or after completion. Distinguish xaction and work-item IDs, validate the sender, and make
  duplicate/late delivery safe (a lost HTTP response can lead to a retry after the handler already ran)
- retain data-drain proof from the [DM item](#data-mover-finish-without-the-receive-side-quiesce);
  receiving `done` over HTTP does not establish ordering with data streams
- define capability/version gating for mixed-version clusters; remove group-1 opcodes from
  transport/header.go only after legacy use is no longer supported, updating `IsControl` and tests too

## EC: enable stream receive deadlines

EC request/response handlers (`ec/manager.go`) opt out of the default transport Rx timeout.
Their streams are shared across EC jobs and objects; a read deadline ends the stream request,
so enabling it requires checking failure attribution and subsequent shared-stream recovery.

- propagate receive/write failures to the waiting object operation, preserving the original cause;
  `XactGet.dispatchResp` records `_writerReceive` errors, but the wait completion alone does not carry that error
- handle header failures that cannot identify a bucket/object; do not abort unrelated EC jobs
- recover terminated peer streams so subsequent EC operations can proceed
- test stalled headers/payloads, partial slice/replica cleanup, waiting-operation failure, and a successful
  operation after the failure; cover both request and response streams, then remove both opt-outs

## prune: report the source-check errors

`prune.do` keeps the destination when the local `Load` or the remote `HeadCold` fails with an error
other than not-found, but does not report the error. Add it to the job, as `peerReply` does.
Add an integration test that verifies that prune removes no destination object when a peer does not answer.

## Miscellaneous

- rechunk (`xactRechunk.do`): takes the write lock for every object, including those it then skips
  (copies, monolithic staying monolithic, matching layout) - GETs block for nothing; read lock first,
  upgrade only before rewriting, reload after a failed upgrade (see in-code TODO)
- streaming (`streamingF.genBEID`, using `_tag`): xid is derived, not assigned; concurrent requests (same from, to) via different
  proxies can make targets adopt different xactions and fail with ErrBusy; mint on a designated target and
  hand out via the proxy, as get-batch does (ais/ml.go) - protocol change
- tcb, tcobjs, archive: duplicated code (TODOs in xs/tcobjs.go and at the top of xs/archive.go); consolidate, preferably together with
  the out-of-band control migration
- tcb, tcobjs `_recv`: resolve the zero-atime workaround (`lom.AtimeUnix() == 0`); `coi._dm` already copies
  source attributes, so trace the paths that omit atime before removing the receive-side fallback
- coi: direct PUT (`cmn.ErrSkip`) reports zero output bytes when the ETL returns no usable `Ais-Direct-Put-Length`
  (e.g., Go webserver with an unknown transform size), and over WebSocket, where the ack is a text message
  (`wsConnCtx.readLoop`) and `coi.do` (ais/tgtobj.go) drops the size returned by `PutWOC`
- wi_lso (`LsMissing`): any `hlom.Load` error reports `LocIsCopyMissingObj`; distinguish missing from
  unreadable/corrupt metadata. This path does not delete data, but its missing-object status can be misleading
