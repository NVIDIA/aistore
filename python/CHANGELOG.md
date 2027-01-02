# Changelog

All notable changes to the AIStore Python SDK project are documented in this file.

We structure this changelog in accordance with [Keep a Changelog](https://keepachangelog.com/) guidelines, and this project follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Compatibility changes

- **BREAKING**: Pass integer bounds and a positive integer step to `ObjectRange`.
  Omit both bounds for a prefix. Use a non-empty list or tuple of non-empty strings
  for `ObjectNames` and `Bucket.objects(obj_names=...)`. Convert other iterables to a
  list before creating the selection.
- **BREAKING**: `Bucket.list_objects()`, `list_all_objects()`, `list_objects_iter()`,
  and `list_all_objects_iter()` now pass `start_after` to the server. This enables
  S3 and Google Cloud Storage range starts and `start_after` for inventory listings (`inventory_name` or
  `ListObjectFlag.NBI`). Both require AIStore v5.3 or later. Catch `AISError`
  instead of `NotImplementedError` for unsupported providers. Iterator errors are
  raised when the first page is requested.
- **BREAKING**: `Bucket.write_dataset()` now stores a sample whose label function returns `0`
  or `""`. Return `None` to mark the label as missing: the sample is skipped by default, and
  written without that label with `skip_missing=False`. Integer labels need an attribute name
  that WebDataset can encode them under, such as `cls`. Under `label` the write fails.

### Added

- Bucket listings with `props="name,custom"` now expose `BucketEntry.custom_metadata`.
- `Client.initialize()` and `version` to fetch and cache the AIS software version.
  Initialization is idempotent and runs automatically on context entry; the client
  is closed if initialization fails during context entry.
- `ObjectGroup.prefetch()` accepts `targets` (target IDs or cluster-map `Snode`
  entries) to run the job only on the selected targets, each fetching the objects
  it owns. Requires AIStore v5.3 or later; an older cluster accepts the call but
  ignores `targets` and runs the job on all targets.
- `ListObjectFlag.IN_ARCH_ONLY` to list only the files in archives. Requires
  AIStore v5.3 or later; an older cluster ignores the flag.

### Fixed

- `ObjectRange` rejects invalid bounds instead of silently selecting the whole prefix.
  `ObjectRange.from_string()` rejects a zero step.
- `Bucket.objects()` rejects an empty prefix-only range such as `ObjectRange("")`.
- `Bucket.objects()` copies the object names so later changes to the input list
  do not change the selection.
- `str(ObjectNames(...))` returns the selected names as a string.
- `Bucket.write_dataset()` no longer treats empty secondary files and falsy labels (such as
  class `0`) as missing attributes.
- `Bucket.write_dataset()` no longer skips every sample when the primary attribute's
  `file_type` contains a dot (such as `mask.png`).
- `Object.props` and `ObjectReader.attributes` preserve commas in custom metadata values.
- `MultipartUpload.create()` clears the previous session's parts when starting a new upload.
- Build `Object.uname` with slash separators for object copies and direct reads.
- Fixed importing the Python SDK on Windows.
- `ObjectRange` accepts equal start and end indices for a single object.
- Streaming ETL direct PUT retries wait before reopening the source stream.
- Parallel reads through `Object.get_reader()` bound memory use for byte-range bookkeeping.
- Closing a decoded `Batch.get()` result releases its HTTP response before the first read.
- `BucketEntry.custom_metadata` now preserves non-UTF-8 bytes with `msgspec` 0.23.
- `ObjectFileReader.close()` releases the buffered portion of a partially read chunk.
- Fixed `Bucket.list_archive()` and `AISMultiShardStream` to skip objects that
  only share the archive name as a prefix (such as `a.tar.gz` or `a.tar-1.tar/f`).
- Fixed SDK exception pickling to preserve error types, messages, and attributes
  when errors pass between processes.
### Deprecated

- Deprecated `Client.dsort()`, all `aistore.sdk.dsort` APIs and models, and dSort
  constants in `sdk.const` and `sdk.xact_const`. They remain available for older
  servers and will be removed in a future SDK release. Creating a `Dsort` handle
  directly or via `Client.dsort()` emits `DeprecationWarning`. AIStore 5.3 removes
  dSort.

## [2.2.0] - 2026-11-12

This release adds an explicit client lifecycle (`Client.close()` and context
management), isolates HTTP sessions per process, speeds up sequential reads via
`ObjectReader.read_all()`, adds Python 3.15 support, and fixes URL parsing for
object names that contain `#` or `?`. Review the compatibility changes before
upgrading.

### Compatibility changes

- **BREAKING**: The MCP server now requires MCP Python SDK 2.x (`mcp[cli]>=2,<3`).
  Existing environments with `mcp<2` must upgrade before starting the server:
  `python -m pip install --upgrade "mcp[cli]>=2,<3"`. The core SDK is not
  affected; `mcp` is installed only with the `mcp` extra.
- `Client.get_object_from_url()` now raises `InvalidURLException` for namespaced
  URLs such as `ais://@uuid#ns/bucket/object`, which it never resolved
  correctly. Use `Client.bucket(..., namespace=...)` for buckets outside the
  global namespace.
- Custom `RetryConfig.network_retry` policies that retry on the result receive
  `bytes`, not `requests.Response`, for sequential `ObjectReader.read_all()`.

### Client lifecycle

- Added `Client.close()`, the `Client.closed` property, and context management
  (`with Client(...) as client:`). Closing releases the client's HTTP session
  and connection pools; repeated calls are harmless.
- Requests through a closed client or its bucket, object, job, and other
  handles raise the new `ClientClosedError` without retries. Handles,
  properties, and cached data remain accessible. `Cluster.is_ready()` also
  raises `ClientClosedError` instead of returning `False`.
- `Client.close()` does not wait for active requests. Finish them and close
  streaming responses before closing the client.
- Pickling or forking `SessionManager` no longer carries live sessions as the
  receiving process creates its own on first use. Each process closes only
  the session it owns.

### Data transfers

- Sequential `ObjectReader.read_all()` no longer reads the body in `requests`'
  small chunks. A body of known length is read in one call and not copied again
  when joined, which makes large reads faster and lowers peak memory usage.
- `parse_url()` and `Client.get_object_from_url()` no longer truncate object
  names at `#` or `?`. URLs for objects and archive members with these
  characters, such as `s3://bucket/shard.tar/file_#1.wav`, now resolve to the
  full name.
- Documented blob-download limits enforced by AIStore servers newer than 5.2:
  `num_workers` must be zero (the default) or at least two, and an object that
  fits in a single chunk is served by regular GET without a blob-download job.
  This applies to `BlobDownloadConfig` and `Object.blob_download()`.
- Documented that `Object.get_reader(direct=True)` and `Smap.get_target_for_object()`
  select targets with uniform HRW and do not apply target placement weights.
  Keep `direct=False` (the default) for weighted buckets.

### Packaging and integrations

- Added Python 3.15 support for the SDK, PyTorch integration, and pyaisloader,
  including the `Etl.init_class()` runtime and CI test coverage.

- With `cont_on_err=False`, `Batch.get()` raises `BatchTruncatedError` (a `RuntimeError`)
  if a TAR or ZIP archive ends before all requested entries, even when multipart metadata
  also ends early. The error occurs during iteration, after entries already received are
  yielded. Callers that collect results with `list()` must handle the error; no partial
  list is returned. With `cont_on_err=True` (the default), the shortfall is only logged.

## [2.1.0] - 2026-10-28

This release expands object streaming and blob-download controls, strengthens
object-file and parallel-download behavior, and fixes listing, ETL URL,
namespace, and PyTorch edge cases. Review the compatibility changes before
upgrading.

### Compatibility changes

- **BREAKING**: Removed `DynamicBatchSampler.__len__()` because PyTorch interprets it as the
  number of batches, not number of samples. Use `DynamicBatchSampler.num_samples()`
  instead to get the number of samples.
- `ObjectReader.raw()` now emits `DeprecationWarning` and will be removed in 3.0.
  Use `ObjectReader.stream()` and access `response.raw` instead.
- `ObjectFileWriter` now implements `io.BufferedIOBase`, allowing inherited file
  methods to work correctly. Update explicit `BufferedWriter` type checks to
  `BufferedIOBase`. Unclosed writers emit `ResourceWarning` without sending
  requests.

### Data transfers

- Added `threshold` to `BlobDownloadConfig` to select server-side blob download
  for eligible remote objects at or above a specified size. It must be a
  non-negative integer. Leaving it unset preserves explicit blob download,
  while zero uses regular GET. The existing 128 KiB server minimum still
  applies.
- Added `read_timeout` to `BlobDownloadConfig` for each backend range-read
  attempt. Unset chunk-size, worker-count, and timeout fields are omitted from
  request headers, allowing the server to apply its defaults.
- Added `ObjectReader.stream()` to return the full `requests.Response` with an
  open content stream. Close the response after reading, preferably with a
  context manager.
- `Object.get_reader()` now rejects client-side `num_workers` together with
  `archive_config`. Parallel downloads issue raw byte ranges, which the target
  cannot use to read archived content.
- Object file readers and writers now report their actual state through
  `.closed`. A writer remains open if its final flush fails, and entering an
  already closed writer raises `ValueError` before sending a request.
- Entering a write-mode `ObjectFileWriter` context no longer truncates an object
  a second time. Write mode now truncates only when the writer is created.
- `ObjectReader.as_file(max_resume=...)` now limits consecutive interruptions
  without forward progress instead of all interruptions over the file's
  lifetime.
- Reduced per-chunk bookkeeping in `ResumableStream` and avoided list/join
  overhead for `ObjectFileReader` reads satisfied by one chunk. Whole immutable
  byte buffers are reused without copying.
- `ParallelBuffer.close()` now unlinks shared memory and closes its file
  descriptor even while the caller holds a zero-copy view, such as a slice or
  `numpy.frombuffer` array. The mapping is released after the last view without
  requiring another `close()` call.
- Restored network retries for `ErrGETConflict` and `ErrObjNotFound` through
  `RetryConfig.network_retry`.

### Get-Batch

- `MultipartDecoder` now uses the earliest header terminator, preserving body
  bytes when the body contains the other supported terminator (`\n\n` or
  `\r\n\r\n`).

### PyTorch

- `AISShardReader` now preserves multi-dot extensions, preventing members such
  as `sample.left.jpg` and `sample.right.jpg` from silently overwriting each
  other.
- `AISShardReader.__len__()` now streams raw shards and counts samples without
  buffering complete shard payloads. The count matches iteration when ETL
  preserves the sample count.

### Listing, jobs, and permissions

- `ObjectGroup.list_urls(prefix=...)` now filters the returned URLs by the
  supplied prefix, matching `ObjectGroup.list_all_objects_iter()`.
- `ObjectIterator` now continues when a remote listing returns an empty page
  with a continuation token, including when filters such as `NOT_CACHED` remove
  every entry from a page.
- Error parsing now retains the namespace prefix in bucket names such as
  `ais://@uuid#ns/bucket` and `ais://@remote/bucket`, so missing and
  already-exists responses map to the correct bucket exceptions.
  `Bucket.create(exist_ok=True)` and `delete(missing_ok=True)` therefore work for
  buckets outside the global namespace; deletion also handles
  `ErrRemoteBckNotFound`.

### ETL

- `Object.get_url()` now delegates to `ETLConfig.update_qparams()`, so pipelines
  set both `etl_name` and `etl_pipeline`, and dictionary arguments are
  JSON-encoded. This fixes ETL URLs returned by `Bucket.list_urls()` and
  `ObjectGroup.list_urls()`.

## [2.0.0] - 2026-09-28

This major release unifies object metadata APIs, removes deprecated ETL
initialization, and raises the minimum Python version to 3.10. It also improves
streaming reads, upload retries, batch extraction, and PyTorch error handling.
Review the compatibility changes before upgrading from 1.x.

### Compatibility changes

- **BREAKING**: Python 3.8 and 3.9 are no longer supported due to being EOL;
  the SDK requires Python 3.10 or later. `Etl.init_class()` also drops Python 3.9;
  supported ETL runtimes are 3.10 through 3.14.
- **BREAKING**: `Object.head()` now uses the selective object HEAD API and
  returns `ObjectAttributes` instead of a header mapping. The default request
  selects only `name,size`, with presence returned automatically. Request other
  fields explicitly, for example `obj.head(props="checksum").checksum_value`,
  and use attributes such as `.size` instead of indexing response headers.
  Calls continue to refresh `Object.props_cached` with the selected metadata.
- **BREAKING**: Removed legacy object HEAD v1 behavior and the experimental
  `Object.head_v2()`, `ObjectClient.head_v2()`, and `ObjectAttributesV2` names.
  Use the corresponding `head()` method and `ObjectAttributes`.
- **BREAKING**: Removed deprecated `Etl.init_spec()`, the Kubernetes Pod-spec
  templates, `InitSpecETLArgs`, and `ETLInitMsg.spec`. Use `Etl.init()` for
  image-based ETLs or `Etl.init_class()` for Python ETL server classes.
- **BREAKING**: Custom `BaseContentIterProvider` implementations must accept
  `create_iter(offset=0, bounds=None)` and populate the supplied `StreamBounds`
  with the stream's `start` and `expected_end` positions. This replaces the
  provider-wide `expected_end_position` property; positions are now tracked
  separately for each stream.
- Removed the unused `torchdata` dependency from the PyTorch extra and
  development requirements. Applications that use it must install it directly.

### Object metadata

- Consolidated chunk information, last-modified timestamps, ETags, object
  locations, mirror information, and erasure-coding details in `ObjectAttributes`.
- Fixed `ObjectAttributes` parsing to preserve custom metadata values containing
  `=` and return an empty list when mirror-path metadata is missing.
- Added property selection to `ObjectClient.head()`, with
  `checksum,atime,version,custom` as the default. To preserve the former
  `ObjectClient.head_v2()` default selection of `name,size`, pass `props=""`.
- Fixed `ObjectGroup.list_all_objects_iter(props=...)` to pass the requested
  properties to each object's HEAD request. The default is `name,size`;
  `props=None` skips HEAD requests.

### Data transfers

- Fixed cold-GET retry size checks to request `size` through object HEAD v2
  instead of the deprecated v1 API.
- Fixed `ObjectFileReader` retries for uncached remote objects to skip bytes
  already delivered when a cold GET restarts after a stream failure or premature
  EOF. This prevents duplicate output and keeps `read(size)` within the requested
  byte count. Thanks to [@LittleYier](https://github.com/LittleYier) for the
  [original cold-GET retry fix](https://github.com/NVIDIA/aistore/commit/f055b0ed9fd9924c95643cc2c0131c5bb1beb3a2).
- Fixed `ObjectFileReader` recovery for archive selections, inline ETL output,
  and suffix ranges such as `byte_range="bytes=-500"`. These reads retry the
  original GET and discard output already delivered. The reader also handles
  HTTP 200 responses when the server ignores a resume Range header.
- Fixed position tracking for multiple `as_file()` readers sharing a content
  provider. Each stream now tracks its own start and expected end; replacing or
  restarting a stream also closes the previous iterator.
- Added `ObjectClient.can_get_at_offset()` to check whether a GET can resume at a
  byte offset. It checks archive, ETL, and range parameters and may issue a HEAD
  request to check whether the object is cached.
- Limited the number of queued range GETs during parallel downloads. On failure
  or early iterator close, pending work is canceled and requests already in
  progress finish before shared memory is released. Use a finite client timeout
  to limit waiting on stalled requests.
- Added response-length validation to parallel downloads. A response with fewer
  or more bytes than requested now fails before incomplete data is returned or
  an adjacent range's shared memory is overwritten.
- Fixed SDK network retries to rewind streamed upload bodies to their starting
  position. If a body cannot be rewound, the SDK raises `UnrewindableBodyError`
  before sending another request. This protection covers SDK network retries;
  use seekable bodies for uploads that may follow Requests-managed HTTP redirects.
- Updated SDK documentation for server-enforced blob-download limits:
  `Object.get_reader(blob_download_config=...)` uses regular GET for objects
  smaller than 128 KiB. The server rejects starting a blob-download job for a
  zero-size object requested through `Object.blob_download()`.
- Documented server validation of `ObjectGroup.prefetch(blob_threshold=...)`:
  negative thresholds are rejected; positive values below 1 MiB continue to be
  raised to 1 MiB.

### Get-Batch

- Fixed streaming TAR and ZIP extraction to set `MossOut.err_msg` for entries
  marked as failed by the server. These entries are no longer reported as
  successful empty objects.
- Fixed `Batch.add(opaque=...)` to encode binary tracking data using standard
  Base64. Streaming TAR and ZIP results now return the original tracking bytes
  in `MossOut.opaque`.
- Fixed `Batch.get(clear_batch=False)` so results awaiting iteration keep the
  original request metadata even if the batch is subsequently reordered or
  cleared by another `get()` call.
- Fixed ZIP extraction to read the correct archive member when multiple entries
  have the same name. Non-seekable multipart streams are now buffered before
  extraction, and the response is closed if buffering fails.
- Set the default TAR read buffer to 64 KiB and added
  `Batch.get(tar_buffer_size=...)` to override it for TAR extraction. The override
  must be a positive integer and requires `raw=False`.
- Removed redundant byte copies when discarding buffered multipart data and
  returning partial reads from a multipart stream.

### PyTorch

- Changed `AISBatchIterDataset` to raise by default when a batch entry reports
  an error. Set `cont_on_err=True` to log and skip failed entries; they are no
  longer yielded as empty samples.
- Reduced `DynamicBatchSampler` overhead by using Python integers for shuffled
  indices and reusing a locally cached sample size for batch-size comparisons.

### Listing, jobs, and permissions

- Changed `Bucket.list_all_objects()` to append each page to the existing result
  list without copying earlier pages. Object iteration now consumes page entries
  without shifting all remaining entries on each step.
- Updated `Cluster.list_buckets(provider="")` to accept an empty provider and
  return buckets from all providers.
- Added validation that raises `ValueError` when an object group is created with
  an empty object-name list or template.
- Changed `ObjectGroup.copy()` and `transform()` dry-run logs to print range
  templates without generating every object name.
- Fixed `Job.get_total_time()` to return `None` when a target reports Go's unset
  end timestamp (`0001-01-01T00:00:00Z`), indicating that the job is unfinished.
- Fixed AuthN role creation and updates to combine permission flags with bitwise
  OR. Repeated or overlapping flags no longer grant unintended permissions.
- Changed upload and job-wait verbosity settings to control only that call's
  messages, without enabling or disabling shared loggers. Uploads also skip
  file-size lookups when per-file INFO messages are disabled.
- Fixed SDK logger setup to add a handler when that logger has none, even if
  a parent logger already has one.

### ETL

- Fixed pipeline forwarding to preserve object names containing `#`, `?`, `%`,
  spaces, or Unicode characters in both buffered and streaming output. Encoded
  destination paths and signed query values remain intact.
- Fixed FastAPI ETL connection-pool configuration so `MAX_CONN`,
  `MAX_KEEPALIVE_CONN`, and `KEEPALIVE_EXPIRY` are applied to the HTTP transport.
- Changed `HTTPMultiThreadedServer` to reject PUT requests containing
  `Transfer-Encoding` with HTTP 501 before transformation. Previously, unsupported
  chunked input could be transformed as an empty body. Send a body with
  `Content-Length`, or use FastAPI or Flask behind a server that supports chunked
  requests for streaming pipeline input.

### dSort

- Fixed `Dsort.start(path)` to send the complete parsed JSON/YAML specification
  to the server, preserving settings such as `dry_run` and `max_mem_usage`.
- Fixed `DsortFramework` loading and serialization to use the server's
  `ekm_file_sep` key for the external key map separator.

### Packaging and integrations

- Raised the minimum versions of `requests` to 2.33.0 and `urllib3` to 2.8.0.
- Updated `xxhash` to `>=3.6.0,<5` for Python 3.14 support.
- Updated test dependencies to require `pytest>=9.1.1,<10`.
- Restricted the MCP extra to `mcp[cli]>=1.4.1,<2` to match the supported v1 API.
- Fixed the MCP `ais_object_info` tool to return structured `properties` with
  `size`, `checksum_type`, `checksum_value`, `version`, `present`, and
  `custom_metadata`. Use these field names when reading tool results.
- Replaced assertion-based Botocore redirect signature checks with explicit
  `RuntimeError` checks for unsupported method signatures. Validation now also
  runs when Python is started with `-O`.

## [1.26.0] - 2026-08-25

This release adds finer-grained batch reads, safer job lifecycle handling, ETL
inspection, and better multi-worker dataset behavior. It also includes
compatibility changes in backend support, TLS verification, and permissions;
review them before upgrading.

### Compatibility changes

- Removed the unsupported `Provider.HTTP` (`ht://`) backend.
- AuthN cluster registration now verifies AIStore TLS certificates by default.
  Deployments using self-signed or privately issued certificates must configure
  `ca_cert` or explicitly set `skip_verify=True`.
- `ACCESS_RW` no longer includes `PROMOTE`; grant `PROMOTE` or
  `ACCESS_SU` explicitly. Promote sources are restricted to
  `/var/lib/ais/promote`, without symbolic-link support.

### Get-Batch

- `Batch.add()` now honors `start` and `length`, allowing a batch request to
  retrieve a byte range from a regular or chunked object, or from a file inside
  an archive when `archpath` is set.
- String object names can supply per-item `bck` and `provider` values. Batches
  spanning multiple buckets no longer need to construct an `Object` wrapper for
  every item.
- `Batch.get()` now uses a shallow copy when snapshotting the request before
  clearing it, reducing overhead for large batches. `MossIn` request entries
  are immutable; create a new entry instead of mutating an existing one.
- TAR and ZIP extraction now rejects members whose request or response metadata
  is missing, returning a controlled error instead of leaking `IndexError`.
- The streaming multipart decoder now handles truncated input, split headers,
  mixed line endings, and response epilogues without spinning, corrupting, or
  dropping data.
- The extractor format registry is initialized once at import time, removing a
  race when batches are processed from multiple threads.

### Jobs

- Added `Job.abort()` for jobs selected by ID, kind, or both. Waiting on an
  aborted job returns `WaitResult(success=False)` with the abort error instead
  of blocking until timeout.
- Added `aistore.sdk.xact_const` with job-kind constants and helpers shared by
  job waiting logic.
- `Job.wait()` now selects the correct polling strategy for each job kind:
  cluster-wide idle for idle jobs, target snapshots for `blob-download` and
  `resilver`, and information-center status for other jobs. When only an ID is
  supplied, the SDK first resolves its kind; unknown IDs raise
  `JobInfoNotFound`.
- Idle jobs must report idle on two consecutive polls before completing, which
  avoids returning during a brief gap between work. Aborted jobs still return
  immediately, and `wait_for_idle()` and `wait_single_node()` remain available
  as explicit overrides.

### Bucket listing

- Added `start_after` to `Bucket.list_objects()`, `list_objects_iter()`,
  `list_all_objects()`, and `list_all_objects_iter()`. It starts the first page
  strictly after the supplied object name, enabling flat bucket listings to be
  resumed or divided among workers; later pages use the continuation token.
  This option supports AIS buckets only and raises `NotImplementedError` for
  cloud buckets.

### ETL

- Added `Bucket.inspect()` and `ObjectGroup.inspect()` to run an ETL transform
  in dry-run mode without writing output objects. Object-level failures use the
  same reporting path as normal ETL operations.
- ETL webservers now forward `etl_args` through every direct-put pipeline stage;
  previously only the first stage received them.
- `Etl.init_spec()` now emits `FutureWarning` and will be removed in AIStore
  v5.1. Use `Etl.init()` for image-based ETLs or `Etl.init_class()` for Python
  ETL server classes.
- Removed the obsolete `io://` communication type from ETL pod spec templates.

### PyTorch datasets

- Added `partition_sources_by_worker` to the iterable datasets. When enabled,
  each DataLoader worker lists only its assigned AIS sources instead of every
  worker repeating the same paginated listings.
- Added `colocation` to `AISBatchIterDataset`; the value is forwarded to the
  Multi-Object Streaming Service (MOSS) Get-Batch API for target-aware and
  shard-aware placement.
- `AISShardReader` now ignores extensionless files and directories when
  collating archive samples.

### Security and reliability

- Bearer tokens are no longer logged before AuthN revocation requests.
- AuthN cluster discovery now honors the configured TLS verification, CA, and
  client certificate settings when resolving the cluster UUID.
- Parallel downloads route the initial HEAD and ranged GET requests through the
  proxy, allowing redirects to be signed when intra-cluster authentication is
  enabled.
- Malformed numeric object metadata headers now produce a zero value instead of
  raising `ValueError`.

## [1.25.0] - 2026-05-20

### Added

- `AIS_SKIP_VERIFY_CRT` environment variable to disable SSL certificate
  verification (matches the Go CLI / `aisloader` naming). The legacy
  `AIS_SKIP_VERIFY` continues to work for backward compatibility. Truthy values
  are parsed via a new `parse_bool` helper in `aistore.sdk.utils` that mirrors
  Go's `cos.ParseBool` (accepts `1/t/true/y/yes/on`, case-insensitive).

### Changed

- Updated cold-GET retry delay mechanism to check write-lock status rather than object presence.
  - Added `enable_remote_head` option to `ColdGetConf` determine if size estimation should query remote backend when missing local object metadata.
- Raised default cold-GET estimated bandwidth for retry delay from 1Gbps to 10Gbps.

### Fixed

- Requests for cold-GET retry polling will now go to the SDK's configured AIS endpoint instead of modifying the target request.
  - Preserves compatibility with cluster-key redirect signing.
- ETL `FlaskServer`: stream no-FQN `hpush` PUTs in constant memory via Werkzeug
  `request.stream` (with chunked drain-on-close to keep keep-alive sockets
  clean); release upstream `hpull` GET connections through `_ResponseRawReader`;
  forward upstream HTTP error statuses as-is instead of collapsing them to 502.
- ETL `FlaskServer` joins the **ETL → AIS retry contract** (streaming no-FQN
  PUT): one-shot bail emits HTTP 503 with
  `Ais-Etl-Retry-Reason: direct-put-transient` so AIS retries against the
  replayable LOM-backed source; replayable-exhausted cases keep emitting 502.
  Matches the behavior already in `FastAPIServer` and `HTTPMultiThreadedServer`.

## [1.24.0] - 2026-05-08

### Changed

- **Retry logging**: emit the failing request's call stack at ERROR
  exactly once when retries are exhausted (tenacity
  `retry_error_callback`, replacing bare `reraise=True`); the per-attempt
  `before_sleep_log` WARNING now actually fires under the default config
  (`RetryManager` previously overwrote the configured `before_sleep` with
  its cold-get hook).

### Fixed

- **PyTorch DataLoader picklability** (Python 3.14+ POSIX, macOS, Windows,
  any explicit `spawn`/`forkserver`): made `RetryConfig`/`RetryManager`
  survive `pickle` so `AISIterDataset`/`AISMapDataset` can be sent to
  `DataLoader(num_workers > 0)` workers. The non-picklable
  `tenacity.Retrying` (lambda predicate, `before_sleep_log` closure) is
  dropped on serialize and rebuilt from `RetryConfig.default()` in the
  worker — caller-customized tenacity policy is replaced by the default
  in workers; other fields (`http_retry`, `cold_get_conf`) survive
  unchanged. Single-process usage is unaffected.
- **`ObjectFileReader` clean short-EOF recovery**: detect streams that end
  without raising but deliver fewer bytes than the GET `Content-Length`
  advertised, and resume from the last delivered byte instead of returning a
  truncated read. Recovery shares the existing broken-stream path (cached-
  presence check, `max_resume` bound, restart-from-zero on eviction).
  Detection is skipped when the response carries a non-identity
  `Content-Encoding`.
- ETL `FastAPIServer`: stream no-FQN `hpull` GETs in constant memory via the
  shared `requests.Session`, wrapped in `asyncio.to_thread` to keep the event
  loop responsive. Previously the full upstream object was buffered into memory
  before being handed to `transform_stream`.
- ETL `HTTPMultiThreadedServer`: release upstream keep-alive connections
  through response-level close on early-close, error, and client-disconnect
  paths (previously `resp.raw.close()` skipped `release_conn()` and leaked
  sockets from the urllib3 pool). Forward upstream HTTP error statuses as-is
  instead of collapsing them, and map `requests.RequestException` to HTTP 502
  (was 500) for the no-FQN `hpull` GET path.
- ETL `FastAPIServer`: stream no-FQN `hpush` PUTs in constant memory,
  mirroring the `hpull` GET change. Transient direct-put errors surface to AIS
  to retry the whole PUT (request body is one-shot).
- ETL `HTTPMultiThreadedServer`: stream no-FQN `hpush` PUTs in constant
  memory. Previously the full request body was read into a `BytesIO`
  before being handed to `transform_stream`.
- **ETL → AIS retry contract** (streaming no-FQN PUT): when the ETL bails on a
  transient direct-put failure *without* trying locally (one-shot body case),
  `FastAPIServer` and `HTTPMultiThreadedServer` now respond with HTTP 503 and
  the `Ais-Etl-Retry-Reason: direct-put-transient` header. AIS treats that pair
  as a soft error and retries the whole PUT against the replayable LOM-backed
  source. Other paths (buffered/FQN/GET, `FlaskServer`) keep emitting 502 on
  `direct_put_retries` exhaustion — they already retried locally, so AIS
  retrying on top would just be amplification.
- **ETL direct-put retry**: added exponential-backoff retry for transient connection
  errors in Flask and HTTP multi-threaded ETL servers for parity with FastAPI.
  `ConnectionRefused` is now treated as a permanent error that returns HTTP 502
  across all server types.

### Removed

- Removed legacy `aistore/client.py` compat re-export (torchdata shim for SDK > 1.04).

## [1.23.0] - 2026-03-25

### Added

- **MCP server** (experimental): initial `aistore.mcp` integration for AI agents
  (Claude, Cursor, Windsurf, etc.). Read-only tools for cluster health/info/performance,
  bucket listing/summary, object listing/metadata, job status, and ETL details/logs.
  Install via `pip install aistore[mcp]`.
- **Native Bucket Inventory (NBI)**: `Bucket.create_inventory()`,
  `Bucket.destroy_inventory()`, `Bucket.show_inventory()` for managing bucket inventories.
  `inventory_name` parameter added to `list_objects()`, `list_objects_iter()`, and
  `list_all_objects()` to list objects from an NBI snapshot.
- **Parallel download `read_all()`**: `ObjectReader.read_all()` with `num_workers`
  now returns a `ParallelBuffer` backed by `SharedMemory` — eliminates the extra
  memory copy previously required when joining chunks from the ring buffer.
- **`AISParallelMapDataset`**: new PyTorch map-style dataset optimized for
  parallel-download of large objects.
- **Cluster log retrieval**: `Cluster.get_node_log()`, `Cluster.get_node_log_archive()`,
  `Cluster.get_cluster_logs()` for fetching AIS daemon logs programmatically.
  New `LogSeverity` and `NodeFilter` enums for filtering.
- **ETL pod logs**: `Etl.logs()` returns `List[ETLNodeLogs]` with per-target ETL pod output.

### Changed

- `read_all()` moved from `ObjectReader` into each content provider as an
  `@abstractmethod` on `BaseContentIterProvider`, returning `Union[bytes, ParallelBuffer]`.
- `ParallelBuffer` and `RingBuffer` extracted into `aistore.sdk.obj.content_iterator.buffer`.

### Fixed

- `ListObjectFlag` enum synced with Go `api/apc/lsmsg.go`:
  renamed `ALL` to `MISSING`, `USE_CACHE` to `NOT_CACHED`; corrected bit position
  for `DONT_HEAD_REMOTE`; added missing flags `BCK_PRESENT`, `NO_RECURSION`,
  `DIFF`, `NO_DIRS`, `IS_S3`, `NBI`.

### Removed

- Removed deprecated methods and parameters (deprecated since v1.10.0–v1.13.0):
  - `Object.get()` — use `Object.get_reader()`
  - `Object.put_content()`, `Object.put_file()`, `Object.append_content()`, `Object.set_custom_props()` — use `Object.get_writer()` equivalents
  - `Client.fetch_object_by_url()` — use `Client.get_object_from_url()`
  - `Client` constructor `retry` (`urllib3.Retry`) parameter — use `retry_config` (`RetryConfig`)
  - `BucketList.get_entries()` — use `BucketList.entries` property

## [1.22.1] - 2026-03-12

### Added

- ETL `FastAPIServer`: manual exponential-backoff retry for streaming direct-put on transient `httpx` errors
  (`ReadError`, `ConnectError`, `RemoteProtocolError`); configurable via `AIS_DIRECT_PUT_RETRIES` (default 3).
- `ETLDirectPutTransientError`: new exception in `aistore.sdk.errors` for retryable streaming direct-put
  failures; carries the destination URL and underlying cause.

## [1.22.0] - 2026-03-11

### Added

- ETL webservers: add `transform_stream(reader, path, etl_args) -> Iterator[bytes]` as a streaming alternative to the buffered `transform()`. Subclasses override one or the other; the base class auto-detects which is implemented. Enables constant-memory transforms for workloads that produce output incrementally (e.g., multi-GB TAR archives). Supported across all three server types (FastAPI, Flask, HTTP multi-threaded) with streaming direct-put pipeline support.
- ETL `FastAPIServer`: configure `AsyncHTTPTransport` with retries to recover from transient connect errors (e.g. DNS `EAI_AGAIN`, connection reset). Tunable via `AIS_DIRECT_PUT_RETRIES` (default 3).

## [1.21.1] - 2026-03-05

### Added

- `AIS_SKIP_VERIFY` environment variable support: when set to `true`, `1`, or `yes`, SSL certificate verification is skipped automatically. Handled centrally in `SessionManager` alongside the existing `AIS_CLIENT_CA`, `AIS_CRT`, and `AIS_CRT_KEY` env vars.
- ETL webservers (`FastAPIServer`, `FlaskServer`, `HTTPMultiThreadedServer`) now read SSL/auth environment variables (`AIS_SKIP_VERIFY`, `AIS_CLIENT_CA`, `AIS_CRT`, `AIS_CRT_KEY`, `AIS_AUTHN_TOKEN`) on startup to configure outbound connections to AIS targets.
- `FastAPIServer`: stream large PUT bodies via async generator (`_iter_chunks`) to avoid single-write SSL failures on multi-gigabyte payloads. Chunk size defaults to 1 MiB and is configurable via `AIS_DIRECT_PUT_CHUNK_SIZE`.

## [1.21.0] - 2026-03-04

### Added

- ETL Webserver: `ETL_DIRECT_FQN` environment variable opt-in for direct file access. When set to `true`, `transform()` receives the object's local filesystem path as `str` instead of loading the file into the Python process's heap
  - Falls back to `bytes` automatically when no FQN is available (e.g., pipeline intermediate stages).
  — Useful for tools like `ffmpeg` that read directly from a file path.

### Changed

- Parallel download switch from `ThreadPoolExecutor` to `ProcessPoolExecutor` with shared memory ring buffer for parallel chunk fetching
- Parallel download auto-enables direct mode (bypasses proxy) to avoid redundant redirect overhead

### Fixed

- ETLServer: Raise file descriptor soft limit to match hard limit on init, fixing `[Errno 24] No file descriptors available` under high-concurrency workloads.

## [1.20.0] - 2026-02-10

### Added
- `Object.head_v2()` API for selective property retrieval (experimental)
- `ObjectAttributesV2` with chunk info (`chunk_count`, `max_chunk_size`)
- Add `Colocation` IntEnum and `colocation` parameter to `Batch` for optimization hints (`Colocation.NONE`, `Colocation.TARGET_AWARE`, `Colocation.TARGET_AND_SHARD_AWARE`)

### Changed

- Dsort integration tests are now conditionally skipped when AIStore is built without the `dsort` build tag.
  - The `/v1/sort` endpoint returns HTTP 501 (Not Implemented) in non-dsort builds.
  - This avoids false failures when running the Python SDK test suite against default AIS builds.
- Parallel download now uses `head_v2` to get optimal chunk size from server

### Fixed

- Parallel download was using 32KiB chunks instead of server-provided chunk size

## [1.19.0] - 2026-01-14

### Deprecated

- Legacy `HEAD(object)` v1 API is now deprecated.
  - Existing calls remain fully supported in 1.19.x.
  - New development should target the chunk-aware Object HEAD v2 API.
  - The v1 path is planned for removal in a future major release.

### Changed

- Sync `AccessAttr` permission constants with Go (`api/apc/access.go`):
  - `ACCESS_RW` now includes `PROMOTE`.
  - Added `ACCESS_BUCKET_ADMIN`, `CLUSTER_ACCESS_RO`, `CLUSTER_ACCESS_RW`.
  - Fixed `ACCESS_RO` to exclude `LIST_BUCKETS` (bucket-level, not cluster-level).

### Fixed

- Fixed HMAC signature mismatch (401 Unauthorized) when using HTTPS with cluster key enabled:
  - Calculate content length for all data types (bytes, strings, file-like objects) to ensure accurate headers.
  - Fix HTTPS manual redirect to avoid SSL EOF errors when sending request data.
  - Include `Content-Length` header in proxy requests for proper URL signing (previously signed with 0, causing 401 on target).

### Added

- `ParallelContentIterProvider`: A new content iterator that fetches object chunks using concurrent HTTP range-reads while yielding them in sequential order.
- `num_workers` parameter in `Object.get_reader()`: When specified, uses `ParallelContentIterProvider` for parallel downloads, improving throughput for large objects.
- `ObjectClient.get_chunk(start, end)`: Fetch a specific byte range of an object. Used for parallel chunk fetching.
- Introduced a new property `requests_list` in the Batch class to return the list of MossIn requests in the batch.

## [1.18.0] - 2025-12-05

### Changed

- Update to Pydantic v2 for all API type parsing.
- Improved type hinting with more explicit Optionals
- **IMPORTANT** - Timeout Behavior Change:
  - Default timeout changed from `(3, 20)` to `None`: When `timeout=None` (the new default), the client now checks environment variables `AIS_CONNECT_TIMEOUT` and `AIS_READ_TIMEOUT`. If not set, it falls back to `(3, 20)`.
  - To disable timeout, use `0` instead of `None`: Previously, `timeout=None` disabled timeouts. Now, use `timeout=0` or `timeout=(0, 0)` to disable all timeouts.
  - Granular timeout control: Use tuples with `0` to disable specific timeouts: `timeout=(0, 20)` disables connect timeout only, `timeout=(5, 0)` disables read timeout only.
  - Environment variables: Added support for environment variables to configure connection timeout (`AIS_CONNECT_TIMEOUT`), read timeout (`AIS_READ_TIMEOUT`), and maximum connection pool size (`AIS_MAX_CONN_POOL`). Set `AIS_CONNECT_TIMEOUT=0` or `AIS_READ_TIMEOUT=0` to disable specific timeouts via environment variables.
- All job wait methods (`Job.wait()`, `Job.wait_for_idle()`, `Job.wait_single_node()`, `Dsort.wait()`) now return unified `WaitResult` dataclass:
  - Check `result.success` to verify success of wait operation.
  - Access error details via `result.error` and completion time via `result.end_time`.
  - Wait timeouts raise `Timeout` exception with detailed debug info.

### Fixed

- `Job.wait_for_idle()` now correctly exits early when job is aborted or failed, instead of falsely timing out.

## [1.17.0] - 2025-10-16

### Added

- Introduced a new `Batch` class to handle GetBatch requests, replacing the old `BatchLoader`.
- Added support for creating batches with multiple objects.

### Changed

- FastAPI ETL Webserver: Introduced HTTP connection pooling via `httpx.Limits` to manage maximum concurrent and keep-alive connections, improving network efficiency under load.
- Transformation handling: Removed per-request thread creation and now rely on the existing executor loop for CPU-bound transforms, reducing thread overhead and overall CPU usage.
- Updated the SDK to utilize `MossIn` and `MossOut` types for better metadata handling (Match Go API 1:1).

### Fixed

- Optimize error message URL parsing regex by bounding quantifiers and removing greedy patterns.

### Removed

- Removed `BatchLoader` and `BatchRequest` classes.


## [1.16.0] - 2025-10-03

### Added

- Add multipart upload support for objects.
  - Introduce `MultipartUpload` class with `create()`, `add_part()`, `complete()`, and `abort()` methods.
  - Add `Object.multipart_upload()` method to create multipart upload sessions.

### Changed

- Move cold get retry delay logic into the tenacity `before_sleep` option and improve logging.
- Add path parameter to `direct_put` methods across all webserver.

## [1.15.2] - 2025-08-18

### Added

- Add functionality to pipeline multiple ETLs.
  - Add `>>` operator for combining multiple ETLs into a pipeline.
  - Introduce `QPARAM_ETL_PIPELINE` constant for ETL pipeline configuration and object inline transformation.
  - Add `etl_pipeline` argument to `Bucket.transform` and `ObjectGroup.transform` APIs.
- Add `pip-system-certs` to common requirements to allow `requests` to access a local certificate in the `uv` virtual environment.

### Removed

- Remove 'deserialize_class' function from ETL Webserver Utils and clean imports.
- Remove `arg_type` environment variable configuration for all ETL web servers, types, and documents; FQN path is now specified per request via query parameter.

## [1.15.1] - 2025-08-11

### Added

- Add ETL pipeline header processing and direct put handling in all ETL webservers.
- Add ETL pipeline processing in WebSocket control message of ETL FastAPI web server.

### Changed
- **BREAKING**: `BatchLoader.get_batch()` no longer takes `extractor` and `decoder` args. Instead, use `return_raw` and `decode_as_stream`.
- Support `ETLConfig.args` parameter in `Object.copy` method.

## [1.15.0] - 2025-07-15

### Added

- Add `ETLRuntimeSpec` class to formalize runtime configuration.
- Add `etl.init(image, command, …)` for simplified setup using only image and command.
- Add archive-extension constant (`EXT_TAR`).
- Add `init_class` method on the Etl client to register and initialize an ETLServer subclass.
- Add support for ETL context manager.
- Add `cont_on_err` option for bucket transform.
- Add `job_id` option to `Etl.view()` method.
- Add support for OS packages in `init_class`.
- Add `MultipartDecoder` class to allow for the parsing of multipart HTTP responses.
- Add `Object.copy()` method with support for `ETLConfig` parameter for copying/transforming a single object.
- Add `Object.copy()` method with support for `latest` and `sync` options.
- Add `BatchLoader`, `BatchRequest`, and `BatchResponseItem` classes for new GetBatch AIStore API.
- Add `ArchiveStreamExtractor` for extraction of archive contents streamed from GetBatch calls.
- Added new internal `BatchObjectRequest` and `BatchResponse` classes to represent metadata.
- Add new `parse_as_stream` field for `MultipartDecoder` allowing for on-the-fly decoding.

### Changed

- **BREAKING**: Update ObjectGroup `copy()` and `archive()` methods to return `List[str]` instead of `str` as these operations can return multiple job IDs (perform operations separately on each job ID).
- Make usage clear for ObjectReader API in `Object.get` deprecation message.
- Make usage clear for ObjectWriter API in `Object.put_content`, `Object.put_file`, `Object.append_content`, and `Object.set_custom_props` deprecation messages.
- Add `list_archive` function to Bucket class: helper method to list entries inside an archived object, with the option to include the archive itself.
- Removes ETL `init_code`.
- Extend `ETLDetails` type with a list of `ETLObjError`.
- Return transformed object size in direct put response for ETL Webservers.
- Update `ObjectReader.__iter__()` to return `Generator[bytes, None, None]`.
- Update `ObjectFileReader.close()` to call `generator.close()` to properly close underlying HTTP streams.
- Rename `Cluster.list_running_etls()` method to `Cluster.list_etls()`, introducing an optional `stage` argument for filtering ETLs by lifecycle stage.
- Rename ETL `Stopped` stage to `Aborted` for improved clarity.

## [1.14.0] - 2025-05-27

### Added

- Add serialization utilities for ETLServer subclasses.
- All APIRequestErrors including AISError and AuthNErrors will contain a field `request` containing the original request (consistent with requests library Errors)
- Added `cold_get_conf` to AISRetryConfig with configurable values for retrying when fetching remote objects.

### Changed

- Update core `RequestClient` to delay retries on `ReadTimeoutError` when waiting on AIS to fetch remote objects into cluster 
- Change default Python ETL web server port from `80` to `8000`.

## [1.13.8] - 2025-05-16

### Changed

- Improve `ObjectFileReader` logging to include the full exception details and traceback when retrying and resuming.
- Update `ObjectFileReader` resume logic to accommodate for limitation w/ the `Streaming-Cold-GET` and read range as to not cause a timeout. 
  - If the remote object is not cached, resuming via stream is not possible and reading must restart from the beginning.
- Replace `id` fields with `name` in `InitSpecETLArgs` and `InitCodeETLArgs` types to align with updated ETL init API spec.

## [1.13.8] - 2025-05-15

### Added

- Add `obj_timeout` and `init_timeout` fields in `InitETLArgs` type to align with updated API fields.
- Add `urllib3.exceptions.TimeoutError` to retry config to handle additional timeout scenarios.

### Changed

- Enhance object file logging to include the object path for better traceability.
- Refactored `ObjectFileReader` to handle additional relevant stream and connection level errors and fixed incorrect assumptions about when certain errors occur (during iteration rather than iterator instantiation).

## [1.13.7] - 2025-05-06

### Added

- Add `path` argument in WebSocket control message of ETL FastAPI web server

## [1.13.6] - 2025-05-02

### Added

- Add `compose_etl_direct_put_url` utility function to compose direct put url from the provided request header

### Changed

- Improve ETL FastAPI web server error reporting by logging the expected message type on `ValueError` during receive.
- Refactor the websocket message pattern in ETL FastAPI web server to always expect a control message as the first incoming message.
- Enhance `transform` method in ETL Webservers to accept `etl_args` for data processing.

## [1.13.5] - 2025-04-25

### Added

- Add `direct put` support in PUT and GET endpoints of all ETL web servers.
- Add `FQN` support in the websocket endpoint of ETL fastapi web server.
- Introduce `glob_id` field on `JobSnapshot` and implement `unpack()` to decode (njoggers, nworkers, chan_full) from the packed integer.

### Changed

- Adjust error handling logic to accommodate updated object naming (see [here](https://github.com/NVIDIA/aistore/blob/main/docs/unicode.md)).
- URL-encode object names when constructing the object paths for the request URLs (see [here](https://github.com/NVIDIA/aistore/blob/main/docs/unicode.md)).
- Add `direct put` support in the websocket endpoint of ETL fastapi web server.
- Remove `rebalance_id` from job JobSnapshot (not used; deprecated)
- Enhanced error handling on closing connection in the websocket endpoint of ETL fastapi web server.
- Rename `JobSnapshot` → `JobSnap` and `AggregatedJobSnapshots` → `AggregatedJobSnaps` for naming consistency

## [1.13.4] - 2025-04-16

### Changed

- **BREAKING:** Update control structure used for bucket-to-bucket copy jobs (`CopyBckMsg` => `TCBckMsg`), which is not backward compatible with cluster version 3.27 and below.

### Added

- Add support for concurrent bucket-to-bucket copy and transformation jobs using the `num_workers` parameter.
- Add support for extension re-mapping in bucket-to-bucket copy jobs using the `ext` parameter.
- Add `direct put` support in the ETL fastapi web server.

## [1.13.3] - 2025-04-11

### Added
- Add `FlaskServer` implementation for ETL transformations.

## [1.13.2] - 2025-04-10

### Changed
- Change `uvicorn` installation to `uvicorn[standard]` for `aistore[etl]` package.

## [1.13.1] - 2025-04-10

### Added
- `props_cached` returns cached properties without triggering a network call.
- Introduce extensible ETL server framework with base and web server implementations.
  - Structured project to promote clean separation between server logic and transformation logic.
  - Add abstract base class `ETLServer` defining the common interface for ETL servers.
      - Includes abstract methods: `transform`, and `start`.  
  - Implement `HTTPMultiThreadedServer`, a multi-threaded server based on `BaseHTTPRequestHandler`.
  - Implement `FastAPIServer` base class for async ETL processing.

### Changed
- `props` accessor ensures object properties are refreshed via HEAD request on every access.

### Removed
- `hrev://` ETL communication type.

## [1.13.0] - 2025-03-24

### Added

- `ResponseHandler` and implementations for AIS and AuthN, to replace static utils.
- `stage` field in `ETLInfo` to represent the ETL lifecycle stage.
- Add `details` method to retrieve detailed job snapshot information across all targets.
- Introduce and type the `AggregatedJobSnapshots` model.
- Implement `get_total_time` to compute the overall job duration.
- Implement `get_all_snapshots` to return a flat list of all job snapshots.
- Introduce `RetryConfig` to standardize HTTP and network retries.

### Changed

- Cluster map with no targets will now result in a `NoTargetError` when using direct object requests.
- `AISError` and `AuthNError` now both inherit from `APIRequestError`.
- `cluster.get_performance()` now returns raw performance data as a `dict` keyed by target IDs, rather than typed aggregator objects.
- `cluster.list_running_etls()` now excludes non-running ETL instances.
- Fix `JobStats` and `JobSnapshot` models.
- Update `pyproject.toml` to enforce a higher minimum version requirement and `common_requirements` to use the latest stable versions for testing.
- Enhanced RequestClient retry strategy for better fault tolerance:
  - Implemented full request retries for `ConnectTimeout`, `RequestsConnectionError`, `ReadTimeout`, `AISRetryableError` and `ChunkedEncodingError`, ensuring retries cover the entire request flow.
  - Optimize `urllib3.Retry` configuration to improve backoff handling.
  - Improve resilience to transient connection failures by refining retry logic.
  - Update dependencies to align with retry behavior improvements.
- Improve retry separation:
  - **HTTP Retry (urllib3.Retry):** Handles HTTP status-based retries.
  - **Network Retry (tenacity):** Manages connection failures and timeouts.
- Update `SessionManager` and `Client` to accept `RetryConfig` for better configurability.
- Allow ETL to override configured `RequestClient` timeout (for that specific ETL request).
- Fix a `NoneType` unpack error in `ObjectClient.get()` by ensuring `byte_range` defaults to `(None, None)` when not explicitly set.
- Set a default request timeout of (3, 20) seconds in AIStore Client.

### Removed

- Typed classes `ClusterPerformance`, `NodeTracker`, `DiskInfo`, `DiskInfoV322`, `NodeCapacityV322`, `NodeCapacity`, `NodeStatsV322`, `NodeStats`, `NodeThroughput`, `NodeLatency`, and `NodeCounter`.

### Deprecated

- The `retry` parameter (`urllib3.Retry`) in `aistore.sdk.Client` is now deprecated. Please use the `retry_config` parameter (`RetryConfig`) instead for configuring retry behavior.

## [1.12.2] - 2025-02-18

### Changed
- Ensure ETL args dictionaries are serialized as strings in query parameters for consistency.

## [1.12.1] - 2025-02-14

### Added

### Changed
- Update ETL argument constant from 'etl_meta' to 'etl_args'.

## [1.12.0] - 2025-02-13

### Added
- Add support for ETL transformation arguments in GET requests for inline objects.
- Introduced `ETLConfig` dataclass to encapsulate ETL-related parameters.
- Add `max_pool_size` parameter to `Client` and `SessionManager`.

### Changed
- Update `get_reader` and `get` methods to support ETLConfig, ensuring consistent handling of ETL metadata.

## [1.11.1] - 2025-02-06

### Changed

- Update project metadata and improve descriptions in `pyproject.toml`.

- Update supported ETL Python runtime versions, and set the default runtime version to Python 3.13.

## [1.11.0] - 2025-02-06

### Added

- Support for OCI (`oci://`) as remote backend.

- Support for reading objects directly from the targets (bypassing proxy and LB) via the `direct=True` parameter in `object.get_reader()`.

### Changed

- Improvements to Python SDK error handling.

- Replaced `datetime.fromisoformat` usage and custom parsing logic with `dateutil.parser.isoparse` for more consistent and robust ISO timestamp handling in `job.py`.

## [1.10.1] - 2024-12-20

### Added

- `ext` parameter in `object_group.transform(...)` enables replacing file extensions during multi-object transformations (e.g., `{"jpg": "txt"}`).

### Changed

- `ObjectFile` renamed to `ObjectFileReader` ensures naming consistency with later-introduced `ObjectFileWriter`; related errors updated accordingly (e.g., `ObjectFileMaxResumeError` → `ObjectFileReaderMaxResumeError`).

- `ContentIterator` now properly respects the associated `ObjectClient`’s existing byte-range settings, ensuring correct iteration in `ObjectReader.__iter__()` and `ObjectFile`.

### Deprecated

- `client.fetch_object_by_url` renamed to `client.get_object_by_url` to better reflect its purpose (calling `client.fetch_object_by_url` now emits a deprecation warning and will be removed in a future release).

## [1.10.0] - 2024-12-03

### Added

- `ObjectWriter` provides a structured interface akin to the `ObjectReader` class for writing objects (e.g., `put_content`, `append_content`, `set_custom_props`), instantiable via `object.get_writer`.

- `ObjectFileWriter` is a file-like writer instantiable via `ObjectWriter.as_file(...)`.

### Deprecated

- `object.get` renamed to `object.get_reader` for clarity and consistency (calling `object.get` now emits a deprecation warning and will be removed in a future release).

- `Object` write methods (`object.put_content`, `object.put_file`, `object.append_content`, `object.set_custom_props`) are now deprecated in favor of `ObjectWriter` equivalents (calling the deprecated methods now emits deprecation warnings and will be removed in a future release).

## [1.9.2] - 2024-10-25

### Changed

- `pyproject.toml` to require `pydantic>=1.10.17` and switched all references to `pydantic.v1`, ensuring compatibility with both v1 and v2 while preserving existing v1 features (see [here](https://docs.pydantic.dev/latest/migration/#using-pydantic-v1-features-in-a-v1v2-environment)).
