# Introduction, background, definitions

Batch operations that run asynchronously and may take seconds (minutes, hours, etc.) to execute - are called eXtended actions (xactions).

Internally, `xaction` is an abstraction at the root of the inheritance hierarchy that also contains specific user-visible jobs: `copy-bucket`, `evict-objects`, and more.

> For the most recently updated list of all supported jobs and their respective compile-time properties, see the [source](https://github.com/NVIDIA/aistore/blob/main/xact/api_table.go).

**All jobs run asynchronously, have start and stop times, and common generic statistics**

Further, each and every job kind has its own display name, access permissions, scope (bucket and/or global), and a number of boolean properties - examples including:

| Property | Description |
| --- | --- |
| `Startable` | true if user can start this job via generic jobi-start API |
| `RefreshCap` | the system must refresh capacity stats upon the job's completion |

Many kinds of jobs can be manually started via generic job API (which's in turn utilized by the `ais start` command - see next).

Notable exceptions include electing new primary and listing objects in a given bucket - in both of those cases, there's a separate, more convenient and intuitive API that does the job, so to speak.

> Job starting, stopping (i.e., aborting), and monitoring commands all have equivalent *shorter* versions. For instance `ais start download` can be expressed as `ais start download`, while `ais wait copy-bucket Z8WkHxwIrr` is the same as `ais wait Z8WkHxwIrr`.

Rest of this document covers starting, stopping, and otherwise managing job kinds and specific job instances. For [job monitoring](/docs/cli/show.md#ais-show-job), please use `ais show job` command and its numerous subcommands and options.

* [`ais show job`](/docs/cli/show.md#ais-show-job)

### See also

- [static descriptors (source code)](https://github.com/NVIDIA/aistore/blob/main/xact/api_table.go)
- [`xact` package README](https://github.com/NVIDIA/aistore/blob/main/xact/README.md).
- [`batch jobs`](/docs/batch.md)
- [CLI: `download` from any remote source](/docs/cli/download.md)
- [built-in `rebalance`](/docs/rebalance.md)

* And more:
  - [`ais etl`](/docs/cli/etl.md)
  - [`ais prefetch`](/docs/cli/object.md)
  - [`ais cp`](#copy-list-range-andor-prefix-selected-objects-or-entire-in-cluster-or-remote-buckets)
  - [multi-object operations](/docs/cli/object.md#operations-on-lists-and-ranges-and-entire-buckets)
  - [reading, writing, and listing archives](/docs/cli/object.md)
  - [copying buckets](/docs/cli/bucket.md#copy-list-range-andor-prefix-selected-objects-or-entire-in-cluster-or-remote-buckets)

# `ais job` command

Has the following static completions aka subcommands:

```console
$ ais job <TAB-TAB>
start   stop    wait    rm     show

```
and further:

```console
$ ais job --help
NAME:
   ais job - monitor, query, start/stop and manage jobs and eXtended actions (xactions)

USAGE:
   ais job command [arguments...] [command options]

COMMANDS:
   start  run batch job
   stop   terminate a single batch job or multiple jobs (press <TAB-TAB> to select, '--help' for options)
   wait   wait for a specific batch job to complete (press <TAB-TAB> to select, '--help' for options)
   rm     cleanup finished jobs
   show   show running and finished jobs ('--all' for all, or press <TAB-TAB> to select, '--help' for options)

OPTIONS:
   --help, -h  show help
```

Notice, though, that `start`, stop`, and `wait` (verbs) have shorter versions, e.g.:

* `ais start` is a built-in alias for `ais job start`, and so on.

> For all configured pre-built and user-defined aliases (aka "shortcuts"), run `ais alias` or `ais alias --help`

## Table of Contents
- [Start job](#start-job)
- [Stop job](#stop-job)
- [Show job](#show-job)
  - [Show extended statistics](#show-extended-statistics)
- [Wait for job](#wait-for-job)
- [Downloader](#downloader)

## Start job

`ais start <JOB_NAME> [arguments...]`

Start a certain job. Some jobs require additional arguments such as bucket name to execute.

Note: `job start download` has slightly different options. See its documentation for more:
* [`job start download`](download.md#start-download-job)

### Examples

#### Start cluster-wide LRU

Starts LRU xaction on all nodes

```console
$ ais start lru
Started "lru" xaction.
```
An administrator may choose to run LRU on a subset of buckets. This can be achieved by using the `--buckets` flag to provide a comma-separated list of buckets, for instance `--buckets bck1,gcp://bck2`, on which LRU needs to be performed.
Additionally, the `--force`(`-f`) option can be used to override the bucket's `lru.enabled` property.

**Note:** To ensure safety, the force flag (`-f`) only works when a list of buckets is provided.
```console
$ ais start lru --buckets ais://buck1,aws://buck2 -f
```

#### Re-chunk objects

Re-chunking converges a bucket's existing objects to the bucket's `chunks` configuration, converting objects between monolithic and chunked representations:

- Objects larger than `chunks.max_monolithic_size` are always split into chunks of `chunks.chunk_size`
- Otherwise, a positive `chunks.objsize_limit` selects chunked storage for objects at or above that threshold; smaller objects are stored as monolithic (single file)
- Setting `chunks.objsize_limit` to 0 disables automatic chunking: objects at or below `chunks.max_monolithic_size` are restored as monolithic; larger objects remain chunked

The bucket's configuration specifies its intended storage layout. Lowering the [effective chunking threshold](/docs/storage_svcs.md#storage-layout) starts rechunk automatically for eligible monolithic objects. Run the job explicitly to change the layout of existing chunked objects, convert incrementally (`--prefix`), update the remote backend (`--sync-remote`), or retry objects that failed.

**Usage:**

```console
$ ais bucket rechunk BUCKET [--prefix PREFIX] [--sync-remote] [--cont-on-err] [--wait]
```

**Flags:**
- `--prefix PREFIX` - Only rechunk objects with the specified prefix (can also be embedded in the bucket URI); useful for incremental conversion
- `--sync-remote` - Also write rechunked objects back to the remote backend (buckets with remote backend only)
- `--cont-on-err` - Continue processing after individual object failures; without it, an explicit rechunk stops at the first failure (rechunk started by a properties change always continues). Out of space aborts the job in either case
- `--wait` - Wait for the job to complete before returning
- `--timeout DURATION` - Maximum time to wait (e.g., `5m`, `1h`)
- `--yes, -y` - Assume 'yes' to all prompts (skip confirmation)

**Examples:**

Change the bucket's chunking policy and convert existing objects:

```console
$ ais bucket props set ais://mybucket chunks.chunk_size=16MiB chunks.objsize_limit=50MiB
$ ais bucket rechunk ais://mybucket
Rechunk configuration:
	chunk_size:     16MiB
	objsize_limit:  50MiB
Proceed with these values? [Y/N]: y
rechunk[aBc123]: ais://mybucket. To monitor the progress, run 'ais show job aBc123'
```

Convert incrementally, one prefix at a time:

```console
$ ais bucket rechunk ais://mybucket/images/ -y
rechunk[mNo345]: ais://mybucket (prefix: "images/"). To monitor the progress, run 'ais show job mNo345'
```

Disable chunking and restore all objects as monolithic:

```console
$ ais bucket props set ais://mybucket chunks.objsize_limit=0
$ ais bucket rechunk ais://mybucket -y --wait
Waiting for rechunk[qRs678], ais://mybucket ...
Done.
```

> **See also**: [Chunking](/docs/storage_svcs.md#chunking), [bucket properties](/docs/bucket.md), [`ais bucket props`](/docs/cli/bucket.md)

#### Build shard indexes

`ais start shard-index` (same as `ais job start shard-index`) builds a shard index for each TAR object in a bucket. It is equivalent to `ais bucket shard-index build` and accepts the same arguments and flags.

```console
$ ais start shard-index BUCKET [--prefix PREFIX] [--num-workers N] [--skip-verify] [--wait]
```

Non-TAR objects are skipped and stale indexes (e.g., after re-upload) are automatically re-indexed.

**Examples:**

```console
$ ais start shard-index ais://mybucket --prefix shards/ --wait
```

> **See also**: [`ais bucket shard-index`](/docs/cli/bucket.md#build-and-summarize-shard-indexes), [Shard Index](/docs/shard_index.md)

## Stop job

Stop a single job or multiple jobs.

```console
$ ais stop --help
NAME:
   ais stop - (alias for "job stop") terminate a single batch job or multiple jobs, e.g.:
     - 'stop tco-cysbohAGL'       - terminate a given (multi-object copy/transform) job identified by its unique ID;
     - 'stop copy-listrange'      - terminate all multi-object copies;
     - 'stop copy-objects'        - same as above (using display name);
     - 'stop list'                - stop all list-objects jobs;
     - 'stop ls'                  - same as above;
     - 'stop prefetch-listrange'  - stop all prefetch jobs;
     - 'stop prefetch'            - same as above;
     - 'stop g731 --force'        - forcefully abort global rebalance g731 (advanced usage only);
     - 'stop --all'               - terminate all running jobs
   press <TAB-TAB> to select, '--help' for more options.

USAGE:
   ais stop [NAME] [JOB_ID] [NODE_ID] [BUCKET] [command options]

OPTIONS:
   --all          all running jobs
   --regex value  regular expression to select jobs by name, kind, or description, e.g.: --regex "ec|mirror|elect"
   --force, -f    force execution of the command (caution: advanced usage only)
   --yes, -y      assume 'yes' to all questions
   --help, -h     show help
```

### Examples stopping a single job:

* `ais stop download JOB_ID`
* `ais stop JOB_ID`

### Examples stopping multiple jobs:

* `ais stop download --all`              # stop all downloads
* `ais stop copy-bucket ais://abc --all` # stop all `copy-bucket` jobs where the destination bucket is ais://abc
* `ais stop resilver t[rt2erGhbr]`       # ask target  t[rt2erGhbr] to stop resilvering

and more.

Note: `job stop download` has slightly different options. See its documentation for more:
* [`job stop download`](download.md#stop-download-job)

### More Examples

#### Stop cluster-wide LRU

Stops currently running LRU eviction.

```console
$ ais stop lru
Stopped LRU eviction.
```

## Show job

`ais show job [NAME] [JOB_ID] [NODE_ID] [BUCKET] [command options]`

```console
$ ais show job --help

NAME:
   ais show job - Show running and/or finished jobs:
     archive             blob-download  cleanup       copy-bucket    copy-objects      create-inventory
     delete-objects      download       ec-bucket     ec-get         ec-put            ec-resp
     elect-primary       etl-bucket     etl-inline    etl-objects    evict-objects     evict-remote-bucket
     get-batch           list           lru-eviction  mirror         prefetch-objects  promote-files
     put-copies          rebalance      rechunk       rename-bucket  resilver          shard-index
     shard-index-demand  shard-summary  summary       warm-up-metadata
   (use any of these names with 'ais show job' command, or try shortcuts: "evict", "prefetch", "copy", "delete", "ec")
   e.g.:
     - show job prefetch                  - show all running prefetch jobs;
     - show job copy                      - show all copying jobs (bucket-to-bucket and multi-object);
     - show job copy-objects              - show all running multi-object copies (canonical name for 'copy-listrange');
     - show job ec                        - show all erasure-coding jobs;
     - show job evict                     - show all running bucket and/or data evicting jobs;
     - show job list (or: 'show job ls')  - show all running list-objects jobs;
     - show job rechunk                   - show all running rechunk jobs;
     - show job shard-index               - show all running shard-indexing jobs;
     - show job tco-cysbohAGL             - show a specific job by its unique ID;
     filtering and limiting:
     - show job --all                        - include finished and aborted jobs (default: running only);
     - show job prefetch --top 5             - show 5 most recent prefetch jobs;
     - show job copy-objects --all --top 10  - 10 most recent multi-object copies, running or finished;
     continuous monitoring:
     - show job ls --refresh 10            - refresh every 10 seconds (until Ctrl-C);
     - show job ls --refresh 10 --count 4  - same as above, limited to 4 iterations;
     - show job prefetch --refresh 1m      - 1-minute refresh interval (until Ctrl-C).
   alternative views:
     - 'ais show rebalance'          - focused rebalance view with per-target send/receive table;
     - 'ais performance intra-data'  - live peer-to-peer RX/TX counters and sizes.

USAGE:
   ais show job [NAME] [JOB_ID] [NODE_ID] [BUCKET] [command options]

OPTIONS:
   refresh       Time interval for continuous monitoring; can be also used to update progress bar (at a given interval);
                 valid time units: ns, us (or µs), ms, s (default), m, h
   count         Used together with '--refresh' to limit the number of generated reports, e.g.:
                  '--refresh 10 --count 5' - run 5 times with 10s interval
   json,j        JSON input/output
   all           Include all jobs: running, finished, and aborted
   regex         Regular expression to select jobs by name, kind, or description, e.g.: --regex "ec|mirror|elect"
   filter        Regular expression to filter job table rows based on column values, format: "COLUMN=PATTERN", e.g.:
                 --filter "STATE=Running" - show only running jobs
                 --filter "NODE=(kXRtfPUg|jpJtCQyq)" - show jobs for specific nodes
                 --filter "BUCKET=.*ais-.*" - show jobs for buckets matching pattern
                 --filter "KIND=rebalance.*" - show only rebalance jobs
                 note: use --all to include finished jobs in any filter
   no-headers,H  Display tables without headers
   verbose,v     Show extended statistics
   units         Show statistics and/or parse command-line specified sizes using one of the following units of measurement:
                 iec - IEC format, e.g.: KiB, MiB, GiB (default)
                 si  - SI (metric) format, e.g.: KB, MB, GB
                 raw - do not convert to (or from) human-readable format
   date-time     Override the default hh:mm:ss (hours, minutes, seconds) time format - include calendar date as well
   top           Show top N most recent jobs (e.g., --top 5 to show the 5 most recent jobs)
   progress      Show progress bar(s) and progress of execution in real time; 'object get' with multiple objects: show number of objects processed
   help, h       Show help
```

You can show jobs by any combination of the optional (filtering) arguments: NAME, JOB_ID, etc..

Use `--all` option to include finished (or aborted) jobs.

As usual, press `<TAB-TAB> to select and see `--help` for details.

> `job show download` has slightly different options. See its documentation for more:
* [`job show download`](download.md#show-download-jobs-and-job-status)

### Show extended statistics

All jobs show the number of processed objects(column `OBJECTS`) and the total size of the data(column `BYTES`).
Both values are cumulative for the entire job's life-time.

Certain kinds of supported jobs provide extended statistics, including:

#### Show EC Encoding Statistics

The output contains a few extra columns:

- `ERRORS` - the total number of objects EC failed to encode
- `QUEUE` - the average length of working queue: the average number of objects waiting in the queue when a new EC encode request received. Values close to `0` mean that every object was processed immediately after the request had been received
- `AVG TIME` - the average total processing time for an object: from the moment the object is put to the working queue and to the moment the last encoded slice is sent to another target
- `ENC TIME` - the average amount of time spent on encoding an object.

The extended statistics may give a hint what is the possible bottleneck:

- high values in `QUEUE` - EC is congested and does not have time to process all incoming requests
- low values in `QUEUE` and `ENC TIME`, but high ones in `AVG TIME` may mean that the network is slow and a lot of time spent on sending the encoded slices
- low values in `QUEUE`, and `ENC TIME` close to `AVG TIME` may mean that the local hardware is overloaded: either local drives or CPUs are overloaded.

#### Show EC Restoring Statistics

Show information about EC restore requests.

The output contains a few extra columns:

- `ERRORS` - the total number of objects EC failed to restore
- `QUEUE` - the average length of working queue: the average number of objects waiting in the queue when a new EC encode request received. Values close to `0` mean that every object was processed immediately after the request had been received
- `AVG TIME` - the average total processing time for an object: from the moment the object is put to the working queue and to the moment the last encoded slice is sent to another target

### Examples using `--top` flag

Show 2 most recent list jobs:

```console
$ ais show job list --top 2
list[LIM_Ua6LV] (ctl: ais://job-top-test, props:name,size,cached)
NODE             ID              KIND    BUCKET                  OBJECTS         BYTES   START           END     STATE
ZXzt8081         LIM_Ua6LV       list    ais://job-top-test      6               36B     22:29:39        -       Running
list[q9MIgaNLO] (ctl: ais://job-top-test, props:name,size,cached)
NODE             ID              KIND    BUCKET                  OBJECTS         BYTES   START           END     STATE
ZXzt8081         q9MIgaNLO       list    ais://job-top-test      6               36B     22:29:39        -       Running
```

Show 1 most recent job of any type:

```console
$ ais show job --top 1
list[LIM_Ua6LV] (ctl: ais://job-top-test, props:name,size,cached)
NODE             ID              KIND    BUCKET                  OBJECTS         BYTES   START           END     STATE
ZXzt8081         LIM_Ua6LV       list    ais://job-top-test      6               36B     22:29:39        -       Running
```

Show 2 most recent list jobs including finished ones:

```console
$ ais show job list --all --top 2
list[LIM_Ua6LV] (ctl: ais://job-top-test, props:name,size,cached)
NODE             ID              KIND    BUCKET                  OBJECTS         BYTES   START           END     STATE
ZXzt8081         LIM_Ua6LV       list    ais://job-top-test      6               36B     22:29:39        -       Running
list[q9MIgaNLO] (ctl: ais://job-top-test, props:name,size,cached)
NODE             ID              KIND    BUCKET                  OBJECTS         BYTES   START           END     STATE
ZXzt8081         q9MIgaNLO       list    ais://job-top-test      6               36B     22:29:39        -       Running
```

### Options

| Flag | Type | Description | Default |
| --- | --- | --- | --- |
| `--json` | `bool` | Output details in JSON format | `false` |
| `--all` | `bool` | If set, additionally displays old, finished xactions | `false` |
| `--active` | `bool` | If set, displays only running xactions | `false` |
| `--verbose` `-v` | `bool` | If set, displays all xaction statistics including extended ones. If the number of xaction to display is greater than one, the flag is ignored. | `false` |

Certain extended actions have additional CLI. In particular, rebalance stats can also be displayed using the following command:

`ais show rebalance`

Display details about the most recent rebalance xaction.

| Flag | Type | Description | Default |
| --- | --- | --- | --- |
| `--refresh` | `duration` | Refresh interval - time duration between reports. The usual unit suffixes are supported and include `m` (for minutes), `s` (seconds), `ms` (milliseconds). Ctrl-C to stop monitoring. | ` ` |
| `--all` | `bool` | If set, show all rebalance xactions | `false` |

Output of this command differs from the generic xaction output.

### Examples

Default compact tabular view:

```console
$ ais show job --all
NODE             ID              KIND    BUCKET                          OBJECTS         BYTES           START           END             STATE
zXZXt8084        FXjl0NWGOU      ec-put  TESTAISBUCKET-ec-mpaths         5               4.56MiB         12-02 13:04:50  12-02 13:04:50  Aborted
```

Verbose tabular view:

```console
$ ais show job FXjl0NWGOU --verbose
PROPERTY                 VALUE
.aborted                 true
.bck                     ais://TESTAISBUCKET-ec-mpaths
.end                     12-02 13:04:50
.id                      FXjl0NWGOU
.kind                    ec-put
.start                   12-02 13:04:50
ec.delete.err.n          0
ec.delete.n              0
ec.delete.time           0s
ec.encode.err.n          0
ec.encode.n              5
ec.encode.size           4.56MiB
ec.encode.time           16.964552ms
ec.obj.process.time      17.142239ms
ec.queue.len.n           0
in.obj.n                 0
in.obj.size              0
is_idle                  true
loc.obj.n                5
loc.obj.size             4.56MiB
out.obj.n                0
out.obj.size             0
```

## Wait for job

`ais wait [NAME] [JOB_ID] [NODE_ID] [BUCKET]`

Wait for the specified job to finish.

> `job wait download` has slightly different options. See its documentation for more:
* [`job wait download`](download.md#wait-for-download-job)

### Options

```console
$ ais wait --help

NAME:
   ais wait - (alias for "job wait") wait for a specific batch job to complete (press <TAB-TAB> to select, '--help' for more options)

USAGE:
   ais wait [NAME] [JOB_ID] [NODE_ID] [BUCKET] [command options]

OPTIONS:
   --progress       Show progress bar(s) and progress of execution in real time
   --refresh value  Time interval for continuous monitoring; can be also used to update progress bar (at a given interval);
                    valid time units: ns, us (or µs), ms, s (default), m, h
   --timeout value  Maximum time to wait for a job to finish; if omitted: wait forever or until Ctrl-C;
                    valid time units: ns, us (or µs), ms, s (default), m, h
   --help, -h       Show help
```

## Downloader

`ais start download` or `ais start download`

Run the AIS [Downloader](/docs/downloader.md).
[Further reference for this command can be found here.](/docs/downloader.md)
