# Global Rebalance - Execution Flow (sketch)

Global rebalance uses a single transport name (`trname = "reb"`) for cross-target object
streaming. Because the trname is fixed, at most one DM may be registered against
the transport at any moment. This document describes how that constraint is
maintained across rebalance generations.

> Cleanup mode is a separate rebalance generation mode; it reuses the `*Reb`
lifecycle but does not open data streams. See [Cleanup mode](#cleanup-mode).
Unless explicitly stated otherwise, the lifecycle and invariants below describe
regular, data-moving rebalance generations that use DM/transport streaming.

## Lifecycle

Each global rebalance owns its data mover and binds the sender and receiver
callbacks to that generation. Peer health reads the installed generation's ID
and stage together. xreg resolves conflicts between registered jobs.
An abort makes the old job eligible for replacement in xreg while its data
mover can still be closing.

The local rebalance runtime has one slot. A migration can be canceled while
waiting for it. Its wait budget is twice the installed generation's transport
quiescence interval plus 4 seconds, clamped to 16 seconds through 1 minute.
The budget is an upper bound: the wait ends as soon as the slot is released.
When there is no installed generation to read, it uses the current config.
Cleanup returns busy if the slot is occupied. Both acquire it only after xreg
registers the job.

The installed run owns the slot through setup, traversal, and teardown.
On a streaming run, `Close` and `UnregRecv` complete before `Finish` publishes
the end time. The run releases the slot on exit, after clearing its shared
state and flags. Startup failures unregister any receiver they registered
before releasing the slot.

## Cleanup mode

Cleanup mode is a rebalance generation that reuses the `*Reb` lifecycle but does
not open data streams and does not migrate object payloads.

The motivation is scalability. A regular data-moving rebalance may temporarily
leave extra local copies while the cluster converges. Tracking every migrated
object at runtime, only to remove the old copy later, would not scale for large
clusters and buckets with millions or billions of objects.

Cleanup mode is therefore out-of-band. It performs a separate local walk,
recomputes the expected HRW owner for each object, verifies the object at that
expected location, and removes the local misplaced copy only when it is safe to
do so.

### Per-object sequence

Cleanup releases the object lock before it calls the HRW peer:

1. Take the read lock, load the object, copy its attributes, release the lock.
2. HEAD the peer. No lock is held.
3. Take the write lock, reload, compare against the copy from step 1, remove.

Step 3 covers the window that step 2 opens. If the object changed locally while
the lock was free, cleanup keeps it and counts it as `skip-changed`.
