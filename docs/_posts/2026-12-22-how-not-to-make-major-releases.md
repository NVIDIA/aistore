---
layout: post
title: "How Not to Make Major Releases"
date: Dec 22, 2026
author: Alex Aizman
categories: rolling-upgrade compatibility distributed-systems evolution
---

## Data outlives software

Our first commit is dated December 13, 2017. As of this writing, GitHub counts 46 releases. Along the way we've changed how metadata is encoded on disk, gone through four versions of the cluster configuration format, and replaced the way nodes authenticate each other.

_In motu vita_. You stop, you die. With software, it usually takes a while. But the people who deployed it a few years ago are still running it, and they expect the next release to work with everything the previous ones left behind.

Linux has lived with the same two requirements for much longer. Linus Torvalds put the second one [this way](https://lists.openwall.net/linux-kernel/2012/12/23/85): "WE DO NOT BREAK USERSPACE!" The other half of the deal is quoted less often. Inside the kernel [nothing is promised](https://www.kernel.org/doc/html/latest/process/stable-api-nonsense.html). Change any internal interface you like, as long as you also fix everything that calls it.

That's a good deal. It works for in-tree code because you can fix both ends of a call in the same patch.

Now take a system that runs on many machines. It gets upgraded one machine at a time, and it keeps working in the meantime. For a while, the old and the new run side by side and talk to each other. An internal interface suddenly has callers we cannot fix. They shipped a year ago, and they are running on the next machine.

The time-honored solution is to call it a major release, bump the number, write a long upgrade guide, and let the administrators worry about the rest. I'd like to talk about how not to do that. Or at least how to choose when it's worth breaking compatibility.

The system behind those 46 releases is [AIStore](https://github.com/NVIDIA/aistore) (AIS). It happens to be a storage system. The storage nodes keep user data (as "objects") on their own disks. One of the gateways, the _primary_, keeps track of who belongs to the cluster. That list is the _cluster map_. Replace "objects" with rows, messages, or jobs, and most of what follows still applies.

## Fast learns, slow remembers

That's [Stewart Brand](https://jods.mitpress.mit.edu/pub/issue3-brand), in _The Clock of the Long Now_. He was writing about civilizations, not clusters. But in any system that's been around long enough, different parts change at very different rates.

| What changes | Example | How often | When it is safe |
| --- | --- | --- | --- |
| API between nodes | a new way to reject a keepalive | every release | right away, if the newer side adapts to the older one |
| Cluster metadata | a new field in the cluster map | most releases | when every node can decode it |
| Public API | removing a deprecated call | now and then | after a long and well-announced deprecation period |
| On-disk format | data layout(s), metadata format | every two years, give or take | when every node supports it, and no older node can come back |

The last column is the one to read. To change a request between two nodes, we need to know who's at the other end of the connection. To add a field to cluster metadata, we need to know about every node in the cluster. To change what's on disk, we also need to know about the nodes that aren't there.

The public API is the odd one out. No protocol will tell us who's still using that call. All we can do is announce the deprecation, wait, and then wait some more.

The rest of this post is about the other three.

## Every release: talking to an older node

Nodes send keepalives (a.k.a. heartbeats) to the primary. Not long ago we taught the primary to explicitly reject one, for instance when two nodes claim the same ID. The distinction between "the primary rejected my keepalive" and "the primary is down" is fairly important if your next move is to initiate an election.

An older node doesn't recognize that particular rejection. It retries, and repeated failures can set an election in motion. So when the primary talks to an older node, it logs the problem locally and leaves the rejection out of the reply.

The newer side has to do the adapting. The older one has already shipped.

That's assuming you can tell the old from the new. In 5.1 we added support for signing requests between nodes. The bytes we sign have a format like any other, and sooner or later it'll have to change. We put a version on just about everything we store. What we sign has none.

If the sender signs one sequence of bytes and the receiver reconstructs another, the signature won't check out. The receiver can't tell a newer node from an impostor. The way out is to keep signing the old payload until we know that every node understands the new one.

All these version checks accumulate. We have a unit test that fails as soon as we raise the minimum version a node must run to join. The error message tells us which checks to delete.

## Most releases: a field that others can't read

Cluster metadata is different. There's no "other end": the primary updates the cluster map and sends the same copy to everyone.

Say the new release adds a field. What should an older node do when it sees one it doesn't know?

The popular answer is to ignore it. Suppose it does. A day later that node becomes primary, updates a single IP address in the map and distributes its own copy. The field is gone.

You could use a format that carries unknown fields along. [Protocol Buffers](https://protobuf.dev/programming-guides/proto3/#unknowns) can do that, provided you stay in the binary format. Now the field survives, but the node still acts as if it weren't there. If the field says that one machine should get twice as much data as another, two nodes looking at the same map can disagree about where to put the same object.

I chose to be strict. Since 2019, a node that finds an unknown field rejects the entire map. It is not a gentle approach, but it leaves us with one simple rule: omit the new field until every node understands it.

How do we establish that all of them do?

## Two absent nodes

AIS [scales linearly](https://docs.nvidia.com/aistore/blog/mlperf-storage-v3) as you add storage nodes. The software sets no fixed limit on how many you can have. But there is a limit to how many can fit in one picture. So let's take a toy cluster with three gateways, any of which can be primary, and four storage nodes. We're upgrading from 5.2 ("Old" in the diagram) to 5.3 ("New"). Two of the storage nodes are down.

One has a degraded disk or a silent NIC. We put it in [maintenance](https://github.com/NVIDIA/aistore/blob/main/docs/lifecycle_node.md) and shut it down.

The other lost power in the middle of the night. Nobody put it in maintenance. After repeated attempts to reach it, the primary removed it from the cluster map.

Both were running the old release when last seen.

Meanwhile, we upgrade one node after another until everything that's running is running the new release. Are we done?

[![Rolling upgrade with two absent storage nodes](/assets/how-not-to-make-major-releases.svg)](/assets/how-not-to-make-major-releases.svg)

Notice the dip in the middle graph. We hand the primary role to one of the two upgraded gateways so we can upgrade the old primary. We still have two gateways running 5.3. Why did the count drop to one?

The new primary knows its own version. A node can restart with the same ID and a different binary, so the new primary has to hear from everybody else again.

By the time we've upgraded the last running node, the count is up to five out of six. The node in maintenance is still a member. Its version is unknown, and unknown counts as too old. We could remove it. Since we intend to bring it back, we'll wait. The cluster keeps serving requests in the meantime.

A day later the repaired node boots the new release and reports to the primary. As far as the cluster map is concerned, that's everybody.

A month later somebody restores power to the other one. It boots the old release. It has the right cluster ID, a perfectly good set of disks and every reason to believe it's coming home.

## A number that never goes down

Nodes report their software versions when they join and with every keepalive. Once all the reports are in, the obvious thing to do is to find the lowest version and store it in the cluster map. Well, not exactly...

Consider the node that lost power. Before we admit it, the lowest version is the new one. Admit it, and the lowest version is the old one. Both calculations are correct. But by then we may already be using an on-disk format that the returning node can't read.

The fact that every member of the cluster can read the new format is a milestone worth recording. Once recorded, it becomes a requirement for anyone joining the cluster.

Back in our six-member cluster, the primary checks again and finds all six members running 5.3. It records 5.3 in the map as the _cluster software version_. The number survives restarts and changes of primary, and it never goes down. From then on, it doesn't describe who is in the cluster. It decides who can be.

And that's how the primary knows to turn away a node that shows up a month later. Upgrade it, and it can rejoin.

## Somebody can't wait

Look at the gap between the last step in the middle graph and the only step in the bottom one. How long is it?

That depends on how long we've already waited. Each time the primary checks and finds somebody missing or too old, it doubles the interval between checks, up to an hour.

Now suppose the power comes back during that hour instead of a month later.

Just as the old node tries to join, somebody turns on a new feature for one of the buckets. In our case it's a single boolean, `on_demand`. It tells us to slow down requests to a cloud provider, but only after the provider starts complaining. As long as it's false, we omit it. Set it to true, and it becomes a field that older nodes can't read.

Each request, taken separately, is perfectly legal. We just can't grant both. So the primary handles them under the same lock:

* If the old node joins first, turning on the feature fails. We are also back to waiting: the cluster now has a member that must be upgraded or removed.
* If the feature goes first, the old node can't join. The bucket itself now requires the new release, whatever the map says or doesn't say.

This is maybe the easiest part to overlook. Checking versions before you turn something on is only half of it - the other half is making sure the answer can't change between the check and the write.

## What if the primary dies halfway through?

Distributing the updated map takes time. Suppose the primary fails when the update has reached one storage node but not the gateway that's next in line to become primary.

> I briefly considered giving that storage node a veto. That would allow a single missed update to interfere with an otherwise successful election.

But the node already has the information the candidate needs, so it returns the cluster software version along with its vote. Even a "no" vote will do. The candidate can take the number and keep its own list of members.

> This is best effort. Suppose the only node that got the update is cut off before it can vote. The new primary can recover the number when that node rejoins, or work it out again from fresh reports. If everybody reports promptly, that usually takes about a minute. Until the number is back in the map, an older node may still slip in.

## Who decides?

Once the last binary is upgraded, who decides when to start using what's new? Every long-lived system has to answer that, and the answers differ.

| System | What changes | Who decides |
| --- | --- | --- |
| [MongoDB](https://www.mongodb.com/docs/manual/reference/command/setFeatureCompatibilityVersion/) | feature compatibility version | admin |
| [Kafka](https://kafka.apache.org/41/getting-started/upgrade/) (KRaft) | metadata version | admin |
| [CockroachDB](https://docs.cockroachlabs.com/docs/v25.4/upgrade-cockroach-version) | upgrade finalization | the cluster, unless told to wait |
| [etcd](https://etcd.io/docs/v3.6/upgrades/upgrade_3_6/) | cluster version | the cluster, once all members are upgraded |
| AIStore | cluster software version | the cluster, once all members are upgraded |

There's a good reason to leave the decision to the admin if you support downgrades. You may want to run the new binaries for a week before you give up the option of going back. AIS doesn't support downgrades, so we let the cluster decide.

You can even skip the wait for the primary's next scheduled check.

```console
$ ais cluster soft-version --force
```

All you can force is the timing of the check. If even one member is too old or its version is unknown, the answer is still no.

## Every two years or so: what's on disk

Back to the last row of the first table. The slow part, the one that remembers.

It doesn't take much to get there. When an object name is too long for the local filesystem, we give the file a short, hashed name and keep the original in its metadata. Hashes have little regard for alphabetical order, and that gets in the way when we list a bucket page by page. One fix I'm considering is to give these files a directory of their own.

Add one directory and I've changed the on-disk format.

The new code would have to find files in both places. Fair enough. But write one file in the new directory and start an older binary on the same disks. It knows how to read the file. It has no idea where to look for it.

The usual way out is to do it in two releases. The first one can read both formats and keeps writing the old one. The second starts writing the new one. We've done that, too. This past summer, getting from 4.x to 5.1 required a [stop at 5.0](https://docs.nvidia.com/aistore/blog/one-cluster-two-three). That release put public keys in the cluster map so that 5.1 could use them.

It works. Now imagine doing that just to add a directory. If you have 1,000 nodes, you get to upgrade all 1,000 twice. Even if you've never stored a single object with a long name.

The other usual way out is to call it a major release. That tells everybody to be careful. It doesn't tell the node that lost power.

With a number that never goes down, the new reader and the new writer can ship together. The writer keeps using the old format until the cluster has recorded that every member can read the new one. Once a bucket switches to the new format, the bucket itself will require the new release.

## The choices made, and the cost

* **Strict decoding.** A node rejects cluster metadata that it doesn't fully understand. The new field is omitted until everybody does.
* **Unknown is too old.** That includes the nodes in maintenance. I'd rather wait.
* **The cluster decides.** Nobody has to remember to run a command after the upgrade.
* **The number never goes down.** We don't support downgrades, and an older node has to be upgraded before it can come back.
* **One version per release.** We used to do this one feature at a time. Each feature came with its own minimum version, its own check when somebody turned it on, and its own check when a node tried to join. Now there's one way to check all the members and one place that decides who can join.

The cost is keeping track of which releases matter for compatibility. Did we change anything in this release that an older node has to understand, on the wire or on disk? If we did, the release goes on the list. It stays there until we stop supporting upgrades from anything older. That's when the unit test I mentioned tells us to clean up.

AIS 5.3 will be the first release to put all this together. We can now run mixed versions for as long as a rolling upgrade takes, and we have a way to change what's on disk without breaking existing deployments. I've wanted to be able to say this for a very long time.

As for the next major release, there will be one eventually. But only when it's time.

## P.S. If you're building a distributed system

None of this is specific to distributed storage. If you're building a large, long-lived system, here are a few things to consider.

1. Have every node report its version from the very first release. You can't add that to binaries you've already shipped.
2. Decide what happens to unknown metadata fields before you have any.
3. Meta-version intra-cluster protocols; meta-version persistent metadata.
4. Let the newer side adapt. Write a test that tells you when to stop.
5. Count the nodes that aren't there.
6. Once every member has moved forward, write it down. Don't recompute it.

## References

- [Cluster software version](https://github.com/NVIDIA/aistore/blob/main/docs/lifecycle_node.md#cluster-software-version)
- [Software compatibility and node admission](https://github.com/NVIDIA/aistore/blob/main/ais/soft_ver.go) (source)
- [Long object names](https://github.com/NVIDIA/aistore/blob/main/docs/long_names.md)
- [One Cluster, Two Perimeters, Three Networks](https://docs.nvidia.com/aistore/blog/one-cluster-two-three)
