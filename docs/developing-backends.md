# Developing and Maintaining Backend Providers

This guide is for engineers adding a remote backend provider to AIStore or fixing an existing one. It draws on the OCI backend (`ais/backend/oci.go`, `ais/backend/ocimpt.go`, `ais/backend/mock_oci.go`) and on the AWS, GCP, and Azure backends beside it.

A backend translates target operations into requests to a remote store. The [provider-specific code](#provider-specific-code) section shows where the rest of AIStore selects or configures the adapter.

## Table of contents

- [Concepts](#concepts)
- [Before you start](#before-you-start)
- [Fixing an existing backend](#fixing-an-existing-backend)
- [Implementation checklist](#implementation-checklist)
- [Provider-specific code](#provider-specific-code)
- [Common attributes](#common-attributes)
- [Build tags and mock files](#build-tags-and-mock-files)
- [Known traps](#known-traps)
- [Validating a backend change](#validating-a-backend-change)

## Concepts

- **Provider.** A string such as `aws`, `gcp`, `azure`, or `oci`, declared in `api/apc/provider.go`. An `ais://` bucket can use another provider through its `backend_bck` binding.
- **`core.Backend`.** The interface every provider implements (`core/backend.go`). It defines bucket discovery, listing, object metadata, reads, writes, and multipart operations.
- **`base`.** A shared struct in `ais/backend/common.go` that registers metrics and supplies defaults for bucket creation, multipart, and conditional writes.
- **Write-through.** For ordinary PUT, the target stages the object locally and calls `PutObj` on the remote before publishing the local object. See `putOI.fini` in `ais/tgtobj.go` and [Write-through](terminology.md#write-through).
- **Common code.** Everything outside `ais/backend/` that handles requests for any provider: the target, the proxy, bucket metadata, the CLI, and config.

## Before you start

1. Read `CONTRIBUTING.md` (coding style, commit messages, sign-off) and `docs/build_tags.md`.
2. Build and run a local cluster with your backend's tag, following `docs/getting_started.md` and `docs/development.md`. Pass the tag through `TAGS`, as `docs/build_tags.md` describes.
3. Read `ais/backend/aws.go` and `ais/backend/awsmpt.go` first. S3 is the most widely used reference. Then read `ais/backend/oci.go` for a more recent provider with its own multipart design.
4. Before adding a native adapter, check whether the existing [S3-compatible backend](bucket.md#aws--s3-compatible) can use the store's endpoint.

## Fixing an existing backend

Identify the API and operation first. A warm GET can serve the local copy without making a backend request. On first access to a remote bucket, the proxy can ask a target to run `HeadBucket` and then register the bucket in cluster bucket metadata (BMD). On a cold GET, `target.Backend` selects the adapter and `GetObjReader` retrieves the object. Inside the adapter, `RemoteBck()` supplies the remote bucket name and settings, including for an `ais://` bucket bound to a cloud bucket.

For a missing `Content-Type`, PUT an object with a non-default type and check the store directly. Compare that value with a warm AIStore HEAD, then evict just the object with `ais evict <bucket>/<object>`, GET it again, and check the restored metadata. This isolates an outgoing write problem, a local metadata problem, or a cold-read problem.

Reproduce the same write path. Ordinary PUT uses the provider's `PutObj`, while explicit multipart and automatic chunking use the multipart methods. A forwarded copy can carry the object's Content-Type in serialized attributes while the HTTP header describes the transfer. See `ociPutHeaders` in `ais/backend/oci.go`.

## Implementation checklist

Use this checklist when adding a provider. See [Validating a backend change](#validating-a-backend-change) for tests that exercise the wiring.

### 1. Provider identity

- [ ] In `api/apc/provider.go`, add the provider constant, its scheme constant, and its display name. Update `AllProviders`, `Providers`, `IsCloudProvider`, `ToScheme`, `NormalizeProvider`, and `DisplayProvider`.
- [ ] Decide whether the provider is a cloud provider (`IsCloudProvider`). The predicate affects validation and listing.

### 2. Backend implementation

- [ ] Create `ais/backend/<name>.go` with a `//go:build <tag>` constraint. Use `NewOCI` in `ais/backend/oci.go` as an example constructor.
- [ ] Embed `base` and set its provider field, as the other backends do.
- [ ] Satisfy `core.Backend` and add an interface assertion for the concrete type. Keep the `base` defaults for optional operations the provider does not support.
- [ ] Create `ais/backend/mock_<name>.go` with a `//go:build !<tag>` constraint and the same constructor signature. See [Build tags and mock files](#build-tags-and-mock-files).
- [ ] If the provider supports multipart upload, put the multipart methods in `<name>mpt.go`, as `awsmpt.go` and `azurempt.go` do.

### 3. Bucket properties and config

- [ ] If the provider needs bucket-specific settings, add them to `ExtraProps` and `ExtraPropsToSet` in `cmn/api.go`. Keep the two types in step and validate the settings in `ExtraProps.ValidateAsProps`.
- [ ] If the provider has per-bucket settings delivered as headers, map them in `ais/bucketmeta.go` (`bckPropsArgs.merge`).
- [ ] Add the provider to `BackendConf.Validate` in `cmn/config.go`.
- [ ] Add environment variables, if any, in `api/env/<name>.go`, and document them in `docs/environment-vars.md`.

### 4. Target wiring

- [ ] Add a case to the provider switch in `ais/target.go` (`initBuiltTagged`) so the target constructs the backend.
- [ ] Add the constructor call to `enableBackend` and the `ActReloadBackendCreds` handler in `ais/tgtcp.go`.
- [ ] Decide how initialization failure behaves when the backend is built but not configured. See [Known traps](#known-traps).

### 5. Listing and read path

- [ ] Add a page-size constant in `api/apc/lsmsg.go`, and a case in `MaxPageSize` in `core/meta/bck.go`. The default is 1000.
- [ ] Decide whether the provider supports parallel cold GET. `ais/tgtcrange.go` excludes OCI explicitly, and `docs/storage_svcs.md` documents the exclusion. Make and document the same decision for your provider.
- [ ] If the provider needs a bucket-kind predicate, add an `IsRemoteX` method in `core/meta/bck.go`, following `IsRemoteS3`, `IsRemoteOCI`, and `IsRemoteGCP`.

### 6. CLI

- [ ] Add the provider to URI parsing and provider lists in `cmd/cli/cli/utils.go`.
- [ ] Add shell completion for the provider's scheme in `cmd/cli/cli/completions.go`.
- [ ] Update the provider-specific CLI tests in `cmd/cli/cli/unit_internal_test.go`. If the Python SDK exposes the provider, update `python/aistore/sdk/provider.py`.

### 7. Tests

- [ ] Extend provider-specific integration cases for the behavior you support, such as `TestValidateOnWarmGetRemoteBucket` in `ais/test/object_test.go`.
- [ ] Add unit tests in `ais/backend/<name>_internal_test.go` covering error mapping and common attributes.
- [ ] Use the backend's build tag for tests that import its SDK, following `ais/test/oci_multipart_cleanup_integration_test.go`.

### 8. Build, lint, and docs

- [ ] Add the build tag to the build-tags list in `.golangci.yml`, to `docs/build_tags.md`, and to the `make` help text in `Makefile`.
- [ ] Build the provider in CI and run its integration tests against the store. See the OCI build and test jobs in `.gitlab-ci.yml`.
- [ ] If the new tag needs them, update the dev deploy scripts (`deploy/dev/utils.sh`, `scripts/clean_deploy.sh`).
- [ ] Add the provider to `docs/providers.md` and `docs/getting_started.md`.
- [ ] If the provider needs an SDK, add it to `go.mod` and `go.sum`, ideally in its own commit.
- [ ] Run formatting and lint as described in [`CONTRIBUTING.md`](https://github.com/NVIDIA/aistore/blob/main/CONTRIBUTING.md).

## Provider-specific code

Check the rows that apply to your change. Omitting a provider from a switch with a default branch can compile and still change behavior.

| # | File and symbol | What it selects | Maintenance note |
|---|---|---|---|
| 1 | `api/apc/provider.go` (`IsCloudProvider`, `ToScheme`, `NormalizeProvider`, `DisplayProvider`) | Cloud membership, scheme, normalized name, display name | Check with a CLI URI round trip. |
| 2 | `core/meta/bck.go` (`IsRemoteS3`, `IsRemoteOCI`, `IsRemoteGCP`, `MaxPageSize`) | Bucket kind and listing page size | `MaxPageSize` returns 1000 for an unlisted provider, which may exceed the provider's limit. |
| 3 | `ais/target.go` (`initBuiltTagged`) | Constructs the backend at startup | Check startup with a linked provider that is not configured. See [Known traps](#known-traps). |
| 4 | `ais/tgtcp.go` (`enableBackend`, `ActReloadBackendCreds`) | Constructs the backend at runtime | Test runtime enablement and credential reload separately. |
| 5 | `ais/bucketmeta.go` (`bckPropsArgs.merge`) | Maps per-bucket header values to extra properties | Check that discovered settings survive registration in BMD. |
| 6 | `cmn/api.go` (`ExtraProps.ValidateAsProps`) | Validates provider-specific extra properties | A missing case skips validation. `ExtraPropsToSet` must match `ExtraProps`, or partial updates break. |
| 7 | `cmn/config.go` (`BackendConf.Validate`) | Accepts a configured provider | A new provider cannot be configured until this is updated. |
| 8 | `ais/tgtcrange.go` (`coldReader`, `coldRangePut`) | Selects parallel cold GET | OCI uses its own segmented download path. Parallel cold GET needs a pin from the first GET. |
| 9 | `cmd/cli/cli/utils.go` | Parses `s3://`, `gs://`, `oc://`, and similar URIs | Verify canonical names and scheme aliases resolve to the intended provider. |
| 10 | `cmd/cli/cli/completions.go` | Shell completion for a scheme | Check completion with the provider's scheme. |
| 11 | Provider code under `ais/backend/` | Error mapping and metadata conversion | Check `HdrBackendProvider` on `HeadBucket` and `SourceObjMD` on object HEAD and full GET. |

## Common attributes

"Common attributes" are the object attributes AIStore keeps consistent across remote providers. They are defined in `cmn/objattrs.go`.

- **`supportedRemAttrs`** (`cmn/objattrs.go`) lists the keys AIStore reconciles from remote attributes. Populate the values the provider supplies. A listing may expose fewer fields than HEAD.
- **`ObjAttrs._syncRemote`** copies these values from a remote HEAD into local metadata.
- **`CheckEqKeys`** (`cmn/objattrs.go`) names the custom metadata keys `ObjAttrs.CheckEq` reads when comparing local and remote attributes.
- **`ObjPin`** (`core/backend.go`) carries the revision and ETag for a range read. A provider uses the field its API supports. Return a pin from the initial full GET only when it describes the returned bytes. Range workers use the supplied pin when available and leave local object metadata (LOM) alone.
- **Normalization.** Use the provider helpers in `cmn/backend.go`. For S3, `awsEncodeETag` keeps an unquoted ETag, including multipart ETags. `awsEncodeCksum` excludes multipart ETags from checksum inference.
- **`SourceObjMD`.** Each backend sets this custom key to its provider name on HEAD and GET, for example in `azure.go` and `oci.go`.

## Build tags and mock files

Each cloud provider is compiled in only when its build tag is set. The target calls each constructor in both builds, so each provider needs an untagged-build stub.

- The real backend is `ais/backend/<name>.go` with `//go:build <tag>`.
- The stub is `ais/backend/mock_<name>.go` with `//go:build !<tag>`. It defines the same constructor and returns `cmn.ErrInitBackend` for that provider. See `mock_gcp.go`.
- Reserve `ErrInitBackend` for a provider omitted from the binary.

**Do not copy the multipart stubs in `mock_aws.go` and `mock_oci.go`.** They define functions such as `StartMptAWS` and `StartMptOCI`. Nothing in the repository refers to them, and their signatures do not match the `core.Backend` methods they appear to mirror. `mock_azure.go` and `mock_gcp.go` have no multipart stubs. The real multipart code consists of methods on the backend type (`awsmpt.go`, `ocimpt.go`). Multipart behavior for providers that do not support it comes from the `base` defaults in `ais/backend/common.go`. Treat the `mock_aws.go` and `mock_oci.go` stubs as dead code.

## Known traps

- **Startup.** `initBuiltTagged` calls constructors even for unconfigured providers. A linked, unconfigured provider should allow the target to start without credentials. Defer credential-dependent setup where possible. OCI currently has an explicit startup exception.
- **Silent defaults.** Check the fallback page size in `MaxPageSize` and the provider case in `ExtraProps.ValidateAsProps`.
- **Retries.** Check `ais/rlbackend.go` and the provider's SDK retry policy. A caller using `cmn.WithNoRetry` owns the retry loop. The marker alone does not stop SDK retries. Each call must pass the SDK's per-call no-retry option when `cmn.IsNoRetry` returns true, as `awsCallOpts` does in `ais/backend/aws.go`. NOTE: a write retry requires a replayable body.


## Validating a backend change

Use a focused SDK test for request translation, response handling, or retries. `unit_cloud_internal_test.go` requires all four cloud tags. This runs the OCI multipart metadata test at the SDK boundary.

```bash
go test -tags 'debug aws azure gcp oci' ./ais/backend -run '^TestOCIStartMptMetadata$'
```

### Deploy a local playground

Follow the [local playground setup](getting_started.md#local-playground) and configure credentials for the providers you will test. Set `AIS_ENDPOINT` to the playground's proxy URL. `http://localhost:8080` is the default for a local deployment. Use the actual proxy URL if you changed the host or port. If the playground is already running, verify the endpoint with `ais show cluster` before redeploying.

For a minimal AWS playground, use one target, one proxy, and four mountpaths per target.

```bash
TAGS="aws debug" make kill cli deploy <<< $'1\n1\n4'
```

For a larger AWS and GCP playground, use six targets and six proxies, with a remote AIS cluster of three targets and two proxies.

```bash
./scripts/clean_deploy.sh --target-cnt 6 --proxy-cnt 6 --mountpath-cnt 4 \
  --deployment all --debug --aws --gcp --remote-proxy-cnt 2 --remote-target-cnt 3
```

### Run integration tests

Replace `s3://my-test-bucket` with an existing test bucket you can write to. Use `-run` to select the tests for your change and check the verbose output for the cases that ran. This example assumes your checkout has tests with `CustomMD` in their names. For instance, to exercise S3 multipart metadata, use `-run=TestStartMptMetadataRemoteS3`.

```bash
BUCKET=s3://my-test-bucket go test ./ais/test/... -v -p 1 -count 2 \
  -timeout 3h -tags=debug -failfast -shuffle=on -run=CustomMD
```

For a new provider, build with and without its tag. Check discovery and listing across multiple pages, including the empty continuation token at EOF. Verify a write, a cold read after eviction, and a warm read. For supported multipart or conditional writes, cover a failed upload or rejected overwrite alongside success.
