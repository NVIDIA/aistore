# Developing a Backend Provider

This guide is for engineers adding a remote backend provider, such as a new cloud object store, to AIStore. It draws on the OCI backend (`ais/backend/oci.go`, `ais/backend/ocimpt.go`, `ais/backend/mock_oci.go`) and on the AWS, GCP, and Azure backends beside it.

A backend is not one file. Most of the work is in common code that selects among providers with `switch` statements, and a missing case often fails silently rather than at compile time. The [switch-statement inventory](#switch-statement-inventory) lists those sites.

## Table of contents

- [Concepts](#concepts)
- [Before you start](#before-you-start)
- [Implementation checklist](#implementation-checklist)
- [Switch-statement inventory](#switch-statement-inventory)
- [Common attributes](#common-attributes)
- [Build tags and mock files](#build-tags-and-mock-files)
- [Known traps](#known-traps)
- [Validating a new backend](#validating-a-new-backend)
- [Maintaining this document](#maintaining-this-document)

## Concepts

- **Provider.** A string such as `aws`, `gcp`, `azure`, or `oci`, declared in `api/apc/provider.go`. A bucket is either native (`ais://`) or belongs to a provider.
- **`core.Backend`.** The interface every provider implements (`core/backend.go`). It has 16 methods: `Provider`, `MetricName`, `CondWrite`, `CreateBucket`, `ListBuckets`, `ListObjects`, `PutObj`, `DeleteObj`, `HeadBucket`, `HeadObj`, `GetObj`, `GetObjReader`, and four multipart methods (`StartMpt`, `PutMptPart`, `CompleteMpt`, `AbortMpt`).
- **`base`.** A shared struct in `ais/backend/common.go` that provides default method implementations. A provider embeds it and inherits defaults for anything it does not support.
- **Write-through.** A write to an AIStore bucket with a remote backend is also written to the remote, and a failed remote write rolls back the local write (`docs/terminology.md`).
- **Common code.** Everything outside `ais/backend/` that handles requests for any provider: the target, the proxy, bucket metadata, the CLI, and config.

## Before you start

1. Read `CONTRIBUTING.md` (coding style, commit messages, sign-off) and `docs/build_tags.md`.
2. Build and run a local cluster with your backend's tag, following `docs/getting_started.md` and `docs/development.md`. Pass the tag through `TAGS`, as `docs/build_tags.md` describes.
3. Read `ais/backend/aws.go` and `ais/backend/awsmpt.go` first. S3 is the most widely used reference. Then read `ais/backend/oci.go` for a more recent provider with its own multipart design.
4. Keep a list of every provider-specific decision you make. Each one maps to a row in the inventory.

## Implementation checklist

Work through these in order. Each item names the symbol to search for, so you can find every site with `rg`.

### 1. Provider identity

- [ ] In `api/apc/provider.go`, add the provider constant, its scheme constant, and its display name. Update `AllProviders`, `Providers`, `IsCloudProvider`, `ToScheme`, `NormalizeProvider`, and `DisplayProvider`.
- [ ] Decide whether the provider is a cloud provider (`IsCloudProvider`). The predicate affects validation and listing.

### 2. Backend implementation

- [ ] Create `ais/backend/<name>.go` with a `//go:build <tag>` constraint. Implement the constructor `NewX(t core.TargetPut, tstats stats.Tracker, startingUp bool) (core.Backend, error)`.
- [ ] Embed `base` and set its provider field, as the other backends do.
- [ ] Implement the 16 `core.Backend` methods. Inherit from `base` only for methods the provider does not support, and say so in a comment.
- [ ] Create `ais/backend/mock_<name>.go` with a `//go:build !<tag>` constraint. It must define the same constructor signature and return `&cmn.ErrInitBackend{Provider: apc.X}`. See [Build tags and mock files](#build-tags-and-mock-files).
- [ ] If the provider supports multipart upload, put the multipart methods in `<name>mpt.go`, as `awsmpt.go` and `azurempt.go` do.

### 3. Bucket properties and config

- [ ] Add the provider's extra properties to `ExtraProps` and `ExtraPropsToSet` in `cmn/api.go`. The two types must stay in step. Add a case to the `validate` switch in the same file.
- [ ] If the provider has per-bucket settings delivered as headers, map them in `ais/bucketmeta.go` (`bckPropsArgs.merge`).
- [ ] Add the provider to the backend-configuration checks in `cmn/config.go` (the `case` lists near lines 1700 and 1713).
- [ ] Add environment variables, if any, in `api/env/<name>.go`, and document them in `docs/environment-vars.md`.

### 4. Target wiring

- [ ] Add a case to the provider switch in `ais/target.go` (`initBuiltTagged`) so the target constructs the backend.
- [ ] Add the constructor call to both switches in `ais/tgtcp.go` (the enable-backend handler, and the second switch near line 346). Missing one of them makes `ais advanced enable-backend` fail for your provider only.
- [ ] Decide how initialization failure behaves when the backend is built but not configured. See [Known traps](#known-traps).

### 5. Listing and read path

- [ ] Add a page-size constant in `api/apc/lsmsg.go`, and a case in `MaxPageSize` in `core/meta/bck.go`. The default is 1000.
- [ ] Decide whether the provider supports parallel cold GET. `ais/tgtcrange.go` excludes OCI explicitly, and `docs/storage_svcs.md` documents the exclusion. Make and document the same decision for your provider.
- [ ] If the provider needs a bucket-kind predicate, add an `IsRemoteX` method in `core/meta/bck.go`, following `IsRemoteS3`, `IsRemoteOCI`, and `IsRemoteGCP`.

### 6. CLI

- [ ] Add the provider to URI parsing and provider lists in `cmd/cli/cli/utils.go`.
- [ ] Add shell completion for the provider's scheme in `cmd/cli/cli/completions.go`.
- [ ] Update CLI unit tests in `cmd/cli/cli/utils_internal_test.go`, which contains provider-specific cases.

### 7. Tests

- [ ] Add a case to `ais/test/object_test.go` (`TestValidateOnWarmGetRemoteBucket`) and to the other test sites that switch on provider. The inventory lists production sites only, so search `_test.go` files too.
- [ ] Add unit tests in `ais/backend/<name>_internal_test.go` covering error mapping and common attributes.
- [ ] Add integration tests behind the backend's build tag, following `ais/test/oci_conditional_integration_test.go`.

### 8. Build, lint, and docs

- [ ] Add the build tag to the build-tags list in `.golangci.yml`, to `docs/build_tags.md`, and to the `make` help text in `Makefile`.
- [ ] If the backend has integration tests, add CI jobs in `.gitlab-ci.yml`. The OCI commit added one.
- [ ] If the new tag needs them, update the dev deploy scripts (`deploy/dev/utils.sh`, `scripts/clean_deploy.sh`).
- [ ] Add the provider to `docs/providers.md` and `docs/getting_started.md`.
- [ ] If the provider needs an SDK, add it to `go.mod` and `go.sum`, ideally in its own commit.
- [ ] Run formatting and lint as described in `CONTRIBUTING.md`.

## Switch-statement inventory

These are the production sites that select among providers, as of `a2b47a853`. Test sites are not listed; the checklist covers them. Line numbers are approximate.

Each row is a maintenance point. When you add a provider, every row needs a decision, even if the decision is to leave the new provider on the default branch. A switch with a `default` branch does not fail when a case is missing. The missing provider takes the default path, so the error shows up as a behavior difference rather than a compile error.

| # | File and symbol | What it selects | Maintenance note |
|---|---|---|---|
| 1 | `api/apc/provider.go`: `IsCloudProvider`, `ToScheme`, `NormalizeProvider`, `DisplayProvider` (about 13 cases) | Cloud membership, scheme, normalized name, display name | A missed case can leave the raw string in place. Check with a CLI URI round trip. |
| 2 | `core/meta/bck.go`: `IsRemoteS3`, `IsRemoteOCI`, `IsRemoteGCP`, and others; `MaxPageSize` (5 cases) | Bucket kind and listing page size | `MaxPageSize` returns 1000 for an unlisted provider, which may exceed the provider's limit. |
| 3 | `ais/target.go`: `initBuiltTagged` (5 cases, plus one provider-specific exception) | Constructs the backend at startup | Startup fails for a built, unconfigured backend that fails to initialize. See [Known traps](#known-traps). |
| 4 | `ais/tgtcp.go`: enable-backend and a second switch (8 cases) | Constructs the backend at runtime | Each switch is separate. A missing case fails only on runtime enablement. |
| 5 | `ais/bucketmeta.go`: `bckPropsArgs.merge` (2 cases) | Maps per-bucket header values to extra properties | A missing case silently drops the header. |
| 6 | `cmn/api.go`: `validate` on extra properties (3 cases) | Validates provider-specific extra properties | A missing case skips validation. `ExtraPropsToSet` must match `ExtraProps`, or partial updates break. |
| 7 | `cmn/config.go`: backend configuration checks (2 cases) | Accepts a configured provider | A new provider cannot be configured until this is updated. |
| 8 | `ais/tgtcrange.go` (line 54): cold-GET parallelism | Excludes OCI from parallel cold GET | Not a switch, but a provider comparison that changes behavior. A new provider needs an explicit decision. |
| 9 | `cmd/cli/cli/utils.go`: URI parsing and provider lists (8 cases) | Parses `s3://`, `gs://`, `oc://`, and similar URIs | A missing case can make a valid URI resolve to the wrong provider. |
| 10 | `cmd/cli/cli/completions.go` (2 cases) | Shell completion for a scheme | Cosmetic, but easy to miss. |
| 11 | Provider code under `ais/backend/` | Error mapping, checksum keys, and `SourceObjMD` values | Local to each provider. Each provider must set `SourceObjMD` and `HdrBackendProvider`. |

**Predicates and lists.** About 36 production call sites use `apc.Providers`, `apc.IsCloudProvider`, or `apc.IsProvider`. Adding a provider to those sets updates all of them at once. It does not update the per-provider switches above.

## Common attributes

"Common attributes" are the object attributes AIStore keeps consistent across remote providers. They are defined in `cmn/objattrs.go`.

- **`supportedRemAttrs`** (`cmn/objattrs.go:62`) lists the attributes that every cloud backend should populate on HEAD and list: `VersionObjMD`, `CRC32CObjMD`, `MD5ObjMD`, `ETag`, `LastModified`, and `ContentType`. The comment on that line says "universally supported by all Cloud backends", so a provider that cannot supply one should say so.
- **`ObjAttrs._syncRemote`** copies these values from a remote HEAD into local metadata.
- **`CheckEqKeys`** (`cmn/objattrs.go`) is the subset used to decide whether a cold GET must re-read the object. A wrong key here changes when re-reads happen.
- **`ObjPin`** (`core/backend.go`) pins a range read to a version and ETag. `NewObjPin` returns nil when neither is set, and then a range read has nothing to pin against. A provider without a version should therefore set an ETag.
- **Normalization.** Each provider normalizes its own values before storing them. For S3, `awsEncodeETag` and `awsEncodeCksum` (`cmn/backend.go`) strip quotes and reject multipart ETags. The OCI backend notes the same for `If-Match` (see the ETag quoting note at the top of `ais/backend/oci.go`). Apply the same discipline to your provider's ETag and checksum formats.
- **`SourceObjMD`.** Each backend sets this custom key to its provider name on HEAD and GET, for example in `azure.go` and `oci.go`.

## Build tags and mock files

Each provider is compiled in only when its build tag is set. Common code calls the constructor (`NewX`) for every provider, so each tag needs a mock.

- The real backend is `ais/backend/<name>.go` with `//go:build <tag>`.
- The mock is `ais/backend/mock_<name>.go` with `//go:build !<tag>`. It defines `NewX` with the same signature and returns `&cmn.ErrInitBackend{Provider: apc.X}`. `mock_gcp.go` is the smallest example.
- The target recognizes `ErrInitBackend` as a backend that was not compiled in, rather than one that failed (`ais/target.go`).

**Do not copy the multipart stubs in `mock_aws.go` and `mock_oci.go`.** They define functions such as `StartMptAWS` and `StartMptOCI`. Nothing in the repository refers to them, and their signatures do not match the `core.Backend` methods they appear to mirror. `mock_azure.go` and `mock_gcp.go` have no multipart stubs. The real multipart code consists of methods on the backend type (`awsmpt.go`, `ocimpt.go`). Multipart behavior for providers that do not support it comes from the `base` defaults in `ais/backend/common.go`. Treat the `mock_aws.go` and `mock_oci.go` stubs as dead code.

## Known traps

- **Startup exception.** `initBuiltTagged` (`ais/target.go`) stops the target when a built-in backend fails to initialize and is not configured. OCI is the exception: the code marks it "temporary" and disables the backend instead. A new backend that needs credentials at construction time will hit the default branch and stop the target. Either make construction lazy, return `ErrInitBackend` when the backend is not configured, or request the same exception and document why.
- **Two enable-backend switches.** `ais/tgtcp.go` has two provider switches. Change both.
- **Silent defaults.** `MaxPageSize` and `validate` return defaults for unlisted providers, and nothing fails. Test each one with your provider's name.
- **Provider-specific exclusions.** `ais/tgtcrange.go` excludes OCI from parallel cold GET. The exclusion is documented in `docs/storage_svcs.md` but not enforced by a type. A new exclusion needs the same two updates.
- **Squashed commits.** The OCI backend landed in a commit that also contained unrelated CLI and benchmark changes (`4856ea81d`). Keep backend changes in focused commits, and use the checklist to split the work into reviewable steps.
- **Unfinished work.** The `TODO` block at the top of `ais/backend/oci.go` lists work that is still open, including bucket versioning and a tuning configuration file. Compiling does not mean a provider is complete.

## Validating a new backend

The inventory above was built by searching the source, and search can miss sites. Validate with a dry run:

1. On a throwaway branch, add a stub provider with only the identity and constructor steps from the checklist.
2. Build with its tag and without any tags.
3. Run the unit tests. Some missing cases will fail tests; others will only appear as behavior differences, so check each inventory row by hand.
4. For each inventory row, write one assertion that the new provider's behavior is the one you decided.
5. Delete the stub branch. Keep the assertions in the real change.

