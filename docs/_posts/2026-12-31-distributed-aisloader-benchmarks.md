---
layout: post
title: "Distributed AIStore Benchmarking on Kubernetes"
date: Dec 31, 2026
author: Kyle Trinh, Ryan Koo
categories: aistore aisloader kubernetes benchmark performance
---

A realistic AIStore (AIS) benchmark runs many clients at once, the same way a training job reads from many nodes in parallel.
Each instance of [AISLoader](https://github.com/NVIDIA/aistore/blob/main/docs/aisloader.md), our load generator, stands in for one client.

Measuring cold GETs this way is harder than it looks.
A GET is cold when the object is in a remote backend, such as AWS S3, GCS, Azure, or OCI Object Storage, but not yet in AIS, so a storage target has to fetch it first.
That is what a training job sees on its first pass over a remote dataset.
If every loader reads the whole bucket on its own, only the first read of each object is cold, and the rest are served from AIS.
With 100 identical loaders, 99 out of every 100 reads can be warm, so a cold-GET benchmark ends up measuring mostly warm reads.
Here's what that looks like in an earlier run on a larger cluster, where throughput climbs as more objects land in AIS:

![GET throughput climbing as more objects land in AIS](/assets/distributed_aisloader/overlapping_loaders_get_throughput.webp)

That shows the benefit of keeping data in-cluster, but it doesn't measure throughput when reading remote objects that aren't already in the cluster, the worst case where every GET has to go to the backend.

What started as an effort to measure cold GETs accurately grew into a general way to run reproducible, spec-driven benchmarks across multiple machines.
This post shows how we now run distributed AISLoader benchmarks on Kubernetes: describe a workload in one `config.yaml`, start it with one `argo submit`, and get back one report for all the loaders.
[Argo Workflows](https://argoproj.github.io/workflows/) handles the steps around the run, such as listing the bucket, evicting in-cluster copies, starting the loaders, and combining their results, while AISLoader itself splits the objects so no two loaders read the same one.
As an example, we run a [cold-GET benchmark](https://github.com/NVIDIA/ais-k8s/blob/main/helm/aisloader/samples/cold-get.yaml) with every GET going to the backend, then a [warm-GET benchmark](https://github.com/NVIDIA/ais-k8s/blob/main/helm/aisloader/samples/warm-get.yaml) on the same data.

---

## Table of Contents

- [Why Loaders Overlap](#why-loaders-overlap)
- [One List, Split Across Loaders](#one-list-split-across-loaders)
- [What Argo Does](#what-argo-does)
- [Example: Cold and Warm GETs](#example-cold-and-warm-gets)
- [Changing the Workload](#changing-the-workload)
- [References](#references)

---

## Why Loaders Overlap

Suppose a remote bucket holds 5 objects, named `object-001` through `object-005`, and none of them are in AIS yet.
For this example, we run two loaders, each reading the entire bucket once in random order.
Since there's no coordination, neither loader knows what the other has already read.
Suppose loader 0 requests `object-001` first.
AIS has no copy of it yet, so a storage target will fetch it from the backend and keep a copy (a _cold GET_).
When loader 1 later requests `object-001`, the target serves that copy (a _warm GET_).

[![Loader 0’s cold GET fetches object-001 from the remote bucket. Loader 1’s warm GET reads the same object from AIStore.](/assets/distributed_aisloader/independent_loaders.webp)](/assets/distributed_aisloader/independent_loaders.webp)

Both loaders eventually read every object, so about five are cold and five are warm.

For a cold-GET benchmark, the loaders need to split the bucket so that each object is read exactly once between them.

## One List, Split Across Loaders

Two AISLoader features make that possible.

First, the bucket is listed once and the names are saved as an object in AIS with [`-list-out`](https://github.com/NVIDIA/aistore/blob/main/docs/aisloader.md#writing-an-object-name-list).
Each loader then reads that same list with [`-filelist-obj`](https://github.com/NVIDIA/aistore/blob/main/docs/aisloader.md#object-name-lists).
Every loader starts from the same names, and the list can be reused across runs without listing the bucket again.

Second, with [`-split-reads`](https://github.com/NVIDIA/aistore/blob/main/docs/aisloader.md#splitting-reads-across-loaders), each loader keeps only the names where `hash(name) % loadernum == loaderid`.
This method doesn't require any coordination between loaders; every loader only needs to know its own ID and the number of loaders.
Because every loader applies the same hash to the same list, their shares never overlap; together, they cover every name in the list.

## What Argo Does

Each `argo submit` starts a new run of the [`aisloader-bench` WorkflowTemplate](https://github.com/NVIDIA/ais-k8s/tree/main/helm/aisloader), with an AISLoader `config.yaml` passed in as a parameter.

[![Argo workflow for N parallel AISLoader pods](/assets/distributed_aisloader/argo_workflow.webp)](/assets/distributed_aisloader/argo_workflow.webp)

*Dashed boxes indicate optional steps.*

For each run, Argo:

1. Validates the config with `aisloader -dry-run`.
2. Creates the benchmark bucket if needed.
3. Lists the bucket once and saves the names in AIS, if `listOut` is set.
4. Evicts in-cluster copies, if `evict=true`.
5. Starts one pod per loader on separate nodes, each with the same config and list and its own `-loaderid`.
6. Waits for every loader to finish, then combines their stats into one report in the `aggregate-stats` pod log.
7. Deletes the benchmark bucket if it created one and `cleanup` is true.

If any loader fails, the workflow fails and skips the report.

## Example: Cold and Warm GETs

This example shows how the workflow separates cold and warm runs, not how fast AIS can go.
Warm reads ran at the AIS nodes' full network bandwidth, and cold reads depend on a backend in another region.

### Setup

Our cluster ran on Oracle Cloud Infrastructure (OCI), with three AIS nodes and four client nodes for the loaders, all on the same bare-metal shape:

| Role | Nodes | Shape | CPU | Memory | Storage | Network |
| --- | ---: | --- | --- | --- | --- | --- |
| AIS | 3 | [`BM.DenseIO.E5.128`](https://docs.oracle.com/en-us/iaas/Content/Compute/References/computeshapes.htm#bm-dense) | 128 cores | 1.5 TB | 12 × 6.8 TB NVMe | 100 Gb/s |
| Loaders | 4 | [`BM.DenseIO.E5.128`](https://docs.oracle.com/en-us/iaas/Content/Compute/References/computeshapes.htm#bm-dense) | 128 cores | 1.5 TB | unused | 100 Gb/s |

The backend was an S3-compatible bucket on an NVIDIA-internal object store in a different region from the cluster, holding 526,211 objects of 8 MiB (about 4 TiB).
The three AIS nodes had about 4.5 TB of RAM combined, so much of the dataset stayed in page cache.

### Cold Run

We used four loaders with 256 workers each, and split the bucket so every object is read exactly once:

```yaml
bucket: s3://bench
loadernum: 4
numworkers: 256
pctput: 0
epochs: 1
duration: 0s
cleanup: false
split-reads: true
```

The submit command adds the run-specific parameters.
`listOut` saves the object list so later runs can reuse it, and `evict=true` removes every in-cluster copy first, so every GET has to go to the backend.
The workflow saves the object list and each loader's stats in AIS, so we create those buckets first:

```bash
ais create ais://lists ais://stats
```

Then we submit the run:

```bash
argo -n argo submit --from workflowtemplate/aisloader-bench \
    -p config="$(cat config.yaml)" \
    -p listOut=ais://lists/bench.txt \
    -p evict=true \
    -p statsPrefix=ais://stats/cold --wait
```

When the loaders finish, we are left with a report like this<sup style="line-height:0">*</sup>:

```
CONSOLIDATED RESULTS (get)

Files Processed:                 4
Total Operations:                525,575
Total Data Transferred:          4.010 TiB
Summation of all Throughputs:    9.843 GiB/s
Total Errors:                    636
```

<small><sup style="line-height:0">*</sup> Trimmed to the main lines for brevity. Errors are intermittent backend connection resets (under 0.2%).</small>

To verify that every GET went to the backend, we compared the targets' [backend counters](https://github.com/NVIDIA/aistore/blob/main/docs/monitoring-metrics.md#backend-metrics) with the number of bytes read by the loaders.
With no other traffic on the cluster, the two matched.
We also saw steady throughput for the whole run, with no climb from warm GETs.

### Warm Run

First, we prefetched the 636 objects that failed in the cold run, so every object was in AIS.
We pointed the loaders at the saved list and skipped eviction.
Since local reads are considerably faster, we also raised `epochs` to give the run a measurement window similar to the cold run's.
The rest of the config stays the same:

```yaml
filelist-obj: ais://lists/bench.txt
epochs: 5
```

With `split-reads`, each epoch still reads every object exactly once, so the loaders never compete for the same object.
Then we submit the run, this time without `listOut`:

```bash
argo -n argo submit --from workflowtemplate/aisloader-bench \
    -p config="$(cat config.yaml)" \
    -p evict=false \
    -p statsPrefix=ais://stats/warm --wait
```

The warm report looks like this<sup style="line-height:0">*</sup>:

```
CONSOLIDATED RESULTS (get)

Files Processed:                 4
Total Operations:                2,631,055
Total Data Transferred:          20.073 TiB
Summation of all Throughputs:    34.330 GiB/s
Total Errors:                    0
```

The backend counters didn't change during the warm run.

The cluster's total GET throughput shows the cold run followed by the warm run, with a short gap between them.

![Total GET throughput across the AIS nodes during the cold and warm runs](/assets/distributed_aisloader/cold_warm_get_throughput.webp)

| | Cold | Warm |
| --- | ---: | ---: |
| Throughput | 9.8 GiB/s | 34.3 GiB/s |
| Data read | 4.0 TiB | 20.1 TiB |

Warm throughput is within 2% of the three AIS nodes' combined NIC bandwidth (3 × 100 Gb/s ≈ 34.9 GiB/s).
Since much of the dataset also stayed in page cache, the warm number shows the network limit, not drive throughput.

## Changing the Workload

Cold and warm GETs are just one example.
Most [AISLoader options](https://github.com/NVIDIA/aistore/blob/main/docs/aisloader.md#yaml-configuration) can go in the config, so a new experiment is a config change, not a new setup.
Each line below is the setting to change for a different question:

```yaml
loadernum: 2        # Do more loaders increase GET throughput? (compare with 4)
pctput: 20          # How do concurrent writes affect GET latency?
get-batchsize: 32   # Does GetBatch improve read throughput?
readoff: random     # Do random offsets change GET latency? (with readlen: 64KiB)
pctmultipart: 100   # Do multipart PUTs improve write throughput? (with multipart-chunks: 8)
arch.list: true     # How fast are GETs for files inside shards?
```

Some options come with constraints of their own.
For example, `epochs` needs a read-only workload, and `readoff: random` can't be combined with a saved list.
See the [AISLoader docs](https://github.com/NVIDIA/aistore/blob/main/docs/aisloader.md#command-line-options) for each option's requirements.

Whatever the workload, the workflow runs it the same way and returns the same consolidated report.
To try it on your own cluster, see the [AISLoader workflow template](https://github.com/NVIDIA/ais-k8s/tree/main/helm/aisloader) in `ais-k8s`.

## References

- [AIStore](https://github.com/NVIDIA/aistore)
- [AIS-K8S](https://github.com/NVIDIA/ais-k8s)
- [AISLoader](https://github.com/NVIDIA/aistore/blob/main/docs/aisloader.md)
- [AISLoader Workflow Template and Installation Instructions](https://github.com/NVIDIA/ais-k8s/tree/main/helm/aisloader)
- [Argo Workflows](https://argoproj.github.io/workflows/)
- [AIS-K8S Monitoring Stack (Prometheus and Grafana)](https://github.com/NVIDIA/ais-k8s/tree/main/monitoring)
- [AIStore Backend Metrics](https://github.com/NVIDIA/aistore/blob/main/docs/monitoring-metrics.md#backend-metrics)
- [AIStore as a Fast Tier Storage Solution](https://aistore.nvidia.com/blog/2023/11/27/aistore-fast-tier)
- [Maximizing Cluster Bandwidth with AIS Multihoming](https://aistore.nvidia.com/blog/2024/02/16/multihome-bench)
