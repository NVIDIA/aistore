# AIStore & Amazon S3 Compatibility

**AIStore** (AIS) is a lightweight, distributed object storage system designed to scale linearly with each added storage node. It provides a uniform API across various storage backends while maintaining high performance for AI/ML and data analytics workloads.

AIS integrates with Amazon S3 on **three fronts**:

1. **Backend storage** – via the [backend provider abstraction](/docs/terminology.md#backend-provider), AIStore can be utiized to access (and cache or reliably store in-cluster) a remote cloud bucket such as `s3://my-bucket` (`aws://` is accepted as an alias). This provides seamless access to existing S3 data.

2. **Front‑end compatibility** – every gateway speaks the S3 REST API. The default endpoint is `http(s)://gw-host:port/s3`, but you can enable the `S3-API-via-Root` [feature flag](/docs/feature_flags.md) to serve requests at the cluster root (`http(s)://gw-host:port/`). The same API works uniformly across all bucket types - native `ais://`, cloud‑backed `s3://`, `gs://`, and more.

3. **Presigned request offload** – AIS can receive a presigned S3 URL, execute it, and store the resulting object in the cluster. This lets you leverage S3's authentication while using AIS for storage.

---

**Which interface should I use?**

AIS exposes a *pure* S3 surface for seamless compatibility and a *native* API for advanced, cluster‑aware workloads. The table below helps decide which path fits your scenario:

| Use the **S3 compatibility API** when you…                                                                              | Use the **native AIS API / CLI** when you…                                                                      |
| ----------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| Need drop‑in support for unmodified S3 tools & SDKs (`aws`, `boto3`, `s3cmd`, …)                                        | Want cluster‑wide batch jobs (`ais etl`, `ais prefetch`, `ais cp`, `ais archive`, …)                            |
| Rely on an existing S3‑centric workflow or third‑party app                                                              | Need fine‑grained control‑plane ops (`ais cluster`, `ais bucket props set`, node lifecycle)                     |
| Accept MD5‑based ETag semantics - even though MD5 is slower and not crypto‑secure                                         | Value AIS‑native features: virtual directories, adaptive rate‑limiting, WebSocket ETL, streaming cold‑GET, etc. |
| Accept that some S3 features (CORS, Website hosting, CloudFront) are **not** yet implemented                            | Care about advanced list-objects options (to list [shards](/docs/terminology.md#shard)), working with [remote clusters](/docs/terminology.md#unified-namespace), non-S3 buckets)                              |
| Are okay with slight performance overhead from the S3‑to‑AIS adaptation layer (MD5 hashing, XML marshaling/translation) | Want full [Prometheus](/docs/monitoring-prometheus.md) visibility with AIS‑rich metrics & labels                                                  |

---

## Table of Contents

* [Quick Start](#quick-start)
  * [aws CLI](#quick-start-with-aws-cli)
  * [s3cmd](#quick-start-with-s3cmd)
* [S3 Clients: Two Distinct Types](#s3-clients-two-distinct-types)
  * [Clients that reconstruct S3 endpoints](#clients-that-reconstruct-s3-endpoints)
  * [Feature flags: S3-Redirect-Rebuild versus S3-Reverse-Proxy](#feature-flags-s3-redirect-rebuild-versus-s3-reverse-proxy)
* [CopyObject](#copyobject)
* [Configuring Clients](#configuring-clients)
  * [Finding the AIS endpoint](#finding-the-ais-endpoint)
  * [Question marks in object names](#question-marks-in-object-names)
  * [Consecutive slashes in object names](#consecutive-slashes-in-object-names)
  * [Trailing slash in object names](#trailing-slash-in-object-names)
  * [Checksum considerations](#checksum-considerations)
  * [HTTPS vs HTTP](#https-vs-http)
* [Using s3cmd with AIS](#using-s3cmd-with-ais)
  * [Interactive `s3cmd --configure` transcript](#interactive-s3cmd---configure-transcript)
  * [Example `.s3cfg`](#example-s3cfg)
  * [Multipart uploads](#multipart-uploads-with-s3cmd)
  * [JWT authentication](#authentication-jwt-tips)
* [Supported Operations](#supported-operations)
  * [PUT / GET / HEAD](#put--get--head)
  * [Conditional writes](#conditional-writes)
  * [Conditional reads](#conditional-reads)
  * [Conditional and version-specific deletes](#conditional-and-version-specific-deletes)
  * [Range reads](#range-reads)
  * [Multipart uploads (aws CLI)](#multipart-uploads-with-aws-cli)
  * [Presigned requests](#presigned-s3-requests)
* [Use Native Bucket Inventory](#use-native-bucket-inventory)
* [Deleting nonexistent object](#deleting-nonexistent-object)
* [S3 backend: SDK retries](#s3-backend-sdk-retries)
* [Compatibility Matrix](#compatibility-matrix)
* [Boto3 Examples](#boto3-examples)
* [FAQs & Troubleshooting](#faqs--troubleshooting)
* [Further reading](#further-reading)

---

> **Environment assumption – Local playground**
>
> The CLI examples below use `localhost:8080`, which is the default endpoint when running AIS in the [local playground](/docs/getting_started.md#local-playground).
>
> For other deployment modes (including [Kubernetes Playground](/docs/getting_started.md#kubernetes-playground), Docker Compose, bare-metal cluster, or [Kubernetes for production deployments](https://github.com/NVIDIA/ais-k8s)) - replace the `host:port` with any **AIS gateway** endpoint.
>
> See [Deployment Options](/docs/getting_started.md#multiple-deployment-options) and the main project [Features](https://github.com/NVIDIA/aistore/tree/main?tab=readme-ov-file#features) list for a broader overview.

---

## Quick Start

### Quick start with `aws CLI`

```console
AWS_EP=http://localhost:8080/s3
aws --endpoint-url "$AWS_EP" s3 mb s3://demo
aws --endpoint-url "$AWS_EP" s3 cp README.md s3://demo/
aws --endpoint-url "$AWS_EP" s3 ls s3://demo
# Expected output:
# 2023-05-14 14:25     10493   s3://demo/README.md
```

### Quick start with `s3cmd`

One‑liner (HTTP):

```console
s3cmd put README.md s3://demo \
  --no-ssl \
  --host=localhost:8080/s3 \
  --host-bucket="localhost:8080/s3/%(bucket)"

# Expected output:
# upload: 'README.md' -> 's3://demo/README.md' [1 of 1]
# 10493 of 10493   100% in    0s     4.20 MB/s  done
```

> **Tip - use a cluster‑specific `.s3cfg`** so you can drop the `--host*` flags. See the [Example .s3cfg](#example-s3cfg) section below.

---

## S3 Clients: Two Distinct Types

Basic facts first:

* AIS provides an S3-compatible API - there is no need for AIS-specific S3 clients.
* All AIS clients are expected to follow standard HTTP semantics.
* In particular, any client that implements standard HTTP redirect handling is fully supported.

The last point drives the distinction between two kinds of S3 clients:

1. those that follow `307 Temporary Redirect` by resending the original request - same method, URI taken verbatim from the `Location` header;
2. and those that don't.

For the first kind, everything just works. The redirected `Location` URI carries the proxy's signature and all query parameters the designated target needs to authenticate the request.

Conforming redirect handling - see RFC 9110 [Location](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.2), [Redirection 3xx](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.4), [307 Temporary Redirect](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.4.8) -
preserves both the method and the URI as given. AIStore's signed redirects depend on exactly this behavior.

Known-good clients include:

* Python clients that drive the S3 API directly via [`urllib3`](https://pypi.org/project/urllib3) with redirect handling enabled;
* [AWS SDK for Go v2](https://github.com/aws/aws-sdk-go-v2), which follows `307` responses to the `Location` URI verbatim;
* Boto3 and other botocore-based applications using the AIStore [botocore redirect patch](https://github.com/NVIDIA/aistore/tree/main/python/aistore/botocore_patch).

### Clients that reconstruct S3 endpoints

The second kind does not follow `Location` verbatim. Following S3 service conventions rather than HTTP RFC, these clients treat the XML `<Endpoint>` element as a reusable service address and re-derive the request themselves; some additionally refuse to redirect specific methods (notably `HEAD`).

A reconstructed request drops the signed query parameters. It may also arrive directly at a storage node's public endpoint, bypassing the proxy altogether.

Either way, the receiving node cannot distinguish it from unsigned direct access. When the cluster requires proxy mediation - because AuthN or intra-cluster signing is configured - the node must reject it.
With the feature described below disabled, such requests fail with `AccessDenied` (403) or `InvalidRequest` (400).

The `S3-Redirect-Rebuild` cluster feature exists to support these clients anyway. It is a compatibility mode and an explicit security tradeoff - not an alternative signing mechanism.

When `S3-Redirect-Rebuild` is enabled:

* the XML `<Endpoint>` reverts to its legacy form - bare `host:port/s3` (otherwise, `<Endpoint>` carries the same full signed URI as `Location`);
* `HEAD(object)` is reverse-proxied to the designated target instead of redirected - HEAD responses carry no body and, hence, no `<Endpoint>` to rebuild from;
* storage nodes accept unsigned S3 requests on their public endpoints - which, accordingly, must be reachable from the clients;
* proxy mediation, and any authorization enforced exclusively by the proxy, no longer protect those requests.

Correspondingly, `S3-Redirect-Rebuild` cannot coexist with AuthN or `auth.intra_cluster`: configuration validation rejects the combination.

The feature is disabled by default. Deployments that require strict proxy mediation and authenticated intra-cluster traffic must leave it disabled and use clients that follow the HTTP `Location` URI.

### Feature flags: `S3-Redirect-Rebuild` versus `S3-Reverse-Proxy`

Another supported feature flag, `S3-Reverse-Proxy`, does exactly what its name implies: instead of redirecting an S3 request to the designated target, the AIS proxy forwards the request and relays the response.

The two flags solve the same client-compatibility problem in fundamentally different ways:

* **`S3-Redirect-Rebuild`** preserves the direct client-to-target data path, but permits reconstructed, unsigned S3 requests at target public endpoints. Proxy-enforced authentication and authorization cannot protect those requests.

Consequently, this mode cannot coexist with AuthN or intra-cluster request signing.

* **`S3-Reverse-Proxy`** preserves proxy mediation and is compatible with AuthN and intra-cluster signing.

The proxy forwards each S3 request to the designated target, stamping and signing the internal request as configured. The tradeoff is that user data flows through the proxy, forfeiting the normal direct scale-out path.

These modes have the following consequences:

1. A client that reconstructs S3 endpoints cannot use redirects against a cluster protected by AuthN or intra-cluster signing. For such clients, `S3-Reverse-Proxy` is the compatible mode.
2. When target endpoints are not reachable from S3 clients—for example, when targets are firewalled from the client network—redirect-based S3 access is unavailable. `S3-Reverse-Proxy` allows S3 clients to communicate exclusively with AIS proxies.
3. `S3-Redirect-Rebuild` and `S3-Reverse-Proxy` are alternative compatibility modes and cannot be enabled together.

| Mode                        | Supported S3 clients                       | Request path                                                | Proxy mediation                           | Client access to targets | AuthN and intra-cluster signing |
| --------------------------- | ------------------------------------------ | ----------------------------------------------------------- | ----------------------------------------- | ------------------------ | ------------------------------- |
| Standard redirect (default) | Clients that follow `Location` verbatim    | Proxy admission, then direct client <=> target              | Admission and redirect signing            | Required                 | Supported                       |
| `S3-Redirect-Rebuild`       | Conforming and endpoint-rebuilding clients | Direct client <=> target; `HEAD(object)` is reverse-proxied | Not guaranteed for reconstructed requests | Required                 | Incompatible                    |
| `S3-Reverse-Proxy`          | All supported S3 clients                   | Client <=> proxy <=> target                                 | Complete                                  | Not required             | Supported                       |

In terms of tradeoffs:

1. The default and recommended mode preserves the scalable direct data path, but requires clients that implement standard HTTP redirect semantics.
2. `S3-Redirect-Rebuild` trades proxy-enforced security for compatibility with clients that reconstruct S3 endpoints.
3. `S3-Reverse-Proxy` trades the direct scale-out data path for client compatibility, proxy mediation, and support for deployments where targets are not client-reachable.

## CopyObject

CopyObject uses the destination bucket and object in the request path and the URL-encoded source in `x-amz-copy-source`, in the form `[/]bucket/object`. Preserve the source header when following the redirect.

The proxy checks GET access to the source bucket and PUT access to the destination bucket. With `auth.intra_cluster.request_auth` enabled, the redirect signature also binds the source bucket. See [Authentication Boundaries](/docs/auth.md#authentication-boundaries) for configuration and [Upgrade Notes](/docs/relnotes/5.2.md#signed-s3-copyobject-redirects) for rolling-upgrade compatibility.

Version-specific copies (`?versionId=...` in the source header) are unsupported and return HTTP 501 (`NotImplemented`). Empty version IDs, unsupported source-header query parameters, and consecutive or trailing slashes in the source return HTTP 400 (`InvalidArgument`).

## Configuring Clients

### Finding the AIS endpoint

Choose **any** gateway's `host:port` and append `/s3`, e.g. `10.10.0.1:51080/s3`. All gateways accept reads and writes, so you can connect to any of them.

> In fact, AIS gateways are completely equivalent, [API-wise](/docs/overview.md#aistore-api).

---

### Question marks in object names

An S3 client encodes the object key `a?` as a path ending in `a%3F`. The HTTP server decodes that path before AIS handles the request, so the default S3 behavior preserves `?` as part of the key. Actual query parameters are already separate from the path.

Earlier AIS versions reinterpreted a `?` in the decoded path as the start of a query to accommodate TensorFlow clients that send parameters such as `?uuid=...` as part of an encoded object path. That workaround could instead address a different object for GET, HEAD, PUT, or DELETE. To restore it for a deployment that depends on this TensorFlow behavior, enable the cluster feature `S3-TensorFlow-Query`. It applies to all S3 requests and makes keys containing `?` ambiguous. When setting cluster features, include any other enabled feature names in the same command.

### Consecutive slashes in object names

S3 requests whose path contains consecutive slashes (`//`), including the encoded form `%2F%2F`, are rejected with HTTP 400 (`InvalidArgument`). Earlier versions silently dropped empty path components, so `a//b` and `a/b` addressed the same object. The same rule applies to the CopyObject source header.

### Trailing slash in object names

S3 requests for an object name that ends with a slash (`a/`), including the encoded form `a%2F`, are rejected with HTTP 400 (`InvalidArgument`). Earlier versions silently dropped the trailing slash, so `a/` and `a` addressed the same object. The same rule applies to the CopyObject source header.

This includes zero-size "directory marker" objects that some S3 clients create (and probe for) to represent empty directories. AIS does not need them: list objects with prefix and delimiter instead.

**Known limitation.** After you delete the last key under `p/ab0/` in an AIS bucket, a listing with `prefix=p/ab&delimiter=/` may still return `p/ab0/` in `CommonPrefixes`. To check whether any keys remain, list with `prefix=p/ab0/` and omit the delimiter.

---

### Checksum considerations

Amazon S3's `ETag` is MD5 (or a multipart hash); AIS defaults to **xxhash** for better performance. To avoid client mismatch warnings, set MD5 per bucket:

```console
ais bucket props set ais://demo checksum.type=md5      # per bucket
# OR cluster‑wide default
ais config cluster checksum.type=md5
```

Setting the checksum type to MD5 ensures compatibility with S3 clients that validate checksums, though it comes with a minor performance cost compared to xxhash.

---

### HTTPS vs HTTP

Enable TLS in `ais.json` (`net.http.use_https=true`) or pass `--no-ssl`/`--insecure` flags when using tools. By default, AIS uses HTTP, while many S3 clients expect HTTPS.

---

## Using `s3cmd` with AIS

### Interactive `s3cmd --configure` transcript

```text
$ s3cmd --configure
Enter new values or accept defaults in brackets with Enter.
Access Key: FAKEKEY
Secret Key: FakeSecret
Default Region [US]:
Use HTTPS protocol [Yes]: n
HTTP Proxy server name:
New settings:
  Access Key: FAKEKEY
  Secret Key: FAKESECRET
  Region: US
  Use HTTPS protocol: False
  HTTP Proxy server name:

Test access with supplied credentials? [Y/n] y
Please wait, attempting to list buckets...
```

During the test, **enter your AIS endpoint** when prompted:

```
Hostname: localhost:8080/s3
Bucket host: localhost:8080/s3/%(bucket)
```

```
Success. Your access key and secret key worked fine :-)
...
Save settings? [y/N] y
Configuration saved to ~/.s3cfg
```

### Example `.s3cfg`

Edit your `~/.s3cfg` file to include these lines (replace with your actual gateway endpoint):

```ini
host_base = 10.10.0.1:51080/s3
host_bucket = 10.10.0.1:51080/s3/%(bucket)
access_key = FAKEKEY
secret_key = FAKESECRET
signature_v2 = False
use_https = False
```

This configuration allows you to run `s3cmd` commands without having to specify the host parameters each time.

### Multipart uploads with s3cmd

For large files, use multipart uploads to improve reliability and performance:

```console
s3cmd put ./large.bin s3://demo --multipart-chunk-size-mb=8
```

The optimal chunk size depends on your network conditions and file size, but 8-16MB chunks work well for most cases.

### Authentication (JWT) tips

When **AIStore Authentication** is enabled, each request must include a **JWT Bearer token** in the `Authorization` header.
However, `s3cmd`’s built-in AWS signer overwrites any `--add-header` values, so you need to patch the client directly.

Edit the `sign()` method of the `S3Request` class in [`s3cmd/S3/S3.py`](https://github.com/s3tools/s3cmd/blob/master/S3/S3.py).

Add the following line to override the `Authorization` header:

```diff
$ git diff
diff --git a/S3/S3.py b/S3/S3.py
index 26c516f..1a0d5e7 100644
--- a/S3/S3.py
+++ b/S3/S3.py
@@ -199,6 +199,7 @@ class S3Request(object):
             ## Sign the data.
             self.headers = sign_request_v4(self.method_string, hostname, resource_uri, self.params,
                                           bucket_region, self.headers, self.body)
+        self.headers["Authorization"] = "Bearer <TOKEN>"
 
     def get_triplet(self):
         self.update_timestamp()
```

Replace `<token>` with your actual JWT token. This modification ensures the token is included in every request.

---

## Supported Operations

### PUT / GET / HEAD

Regular verbs work with `aws`, `s3cmd`, or the native `ais` CLI:

```console
# Using aws CLI
aws --endpoint-url "$AWS_EP" s3api put-object --bucket demo --key obj --body file.txt
aws --endpoint-url "$AWS_EP" s3api get-object --bucket demo --key obj output.txt
aws --endpoint-url "$AWS_EP" s3api head-object --bucket demo --key obj
# Output:
# {
#     "AcceptRanges": "bytes",
#     "LastModified": "Wed, 14 May 2025 14:30:22 GMT",
#     "ContentLength": 1024,
#     "ETag": "\"a1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6\"",
#     "ContentType": "text/plain"
# }

# Native AIS CLI equivalents
ais put file.txt ais://demo/obj
ais get ais://demo/obj output.txt
ais object show ais://demo/obj
```

### Conditional writes

AIStore forwards `If-Match` and `If-None-Match` on PUT and multipart completion to Amazon S3, S3-compatible endpoints, and OCI. The remote store evaluates the conditions. For a custom S3 endpoint, enforcement depends on that endpoint's support for conditional writes.

A failed precondition typically returns HTTP 412. A concurrent write can cause HTTP 409 (`ConditionalRequestConflict`).

Other buckets - GCP, Azure, remote AIS, and `ais://` buckets without a backend - ignore write conditions.

A rejected condition leaves the in-cluster copy of the object as is. If that copy is stale - the remote object was updated out of band - a read-modify-write loop through AIS keeps reading the same stale ETag, and each conditional PUT fails again. To read the current version:

- per bucket: enable `versioning.validate_warm_get` - see [Out-of-band updates](/docs/out_of_band.md#out-of-band-updates);
- per request: GET with the latest-version option - see [GET latest version](/docs/out_of_band.md#get-latest-version);
- per batch: prefetch or copy with `--latest` - see [Lesser scope](/docs/out_of_band.md#lesser-scope).

Conditional PUTs to S3 and OCI always reach the remote store, even when a native AIS PUT supplies a checksum matching the in-cluster object.

### Conditional reads

GET and HEAD evaluate `If-Match`, `If-None-Match`, `If-Modified-Since`, and `If-Unmodified-Since` against the `ETag` and `Last-Modified` of the object they return - the same values that GET and HEAD return. Evaluation follows [RFC 9110, section 13.2.2](https://www.rfc-editor.org/rfc/rfc9110#section-13.2.2), as Amazon S3 does, and takes place before any range is applied:

| Condition | Result |
| --- | --- |
| `If-Match` does not match, or (without `If-Match`) the object was modified after `If-Unmodified-Since` | 412 `PreconditionFailed` |
| `If-None-Match` matches, or (without `If-None-Match`) the object was not modified after `If-Modified-Since` | 304 Not Modified |

The same applies to GET by `partNumber`: the conditions refer to the whole object, not the part. Conditions are not evaluated for a GET that requests an inline [ETL](/docs/etl.md) transformation (`etl_name`): the transformed content has no stored `ETag` or `Last-Modified` to compare against. A cold HEAD uses the validators available from the backend. Without an `ETag`, an `If-Match` list fails and an `If-None-Match` list cannot match. Wildcards still check existence. Without `Last-Modified`, date conditions are ignored.

The object to evaluate:

- in the cluster: the in-cluster copy;
- not in the cluster (cold GET and HEAD): the remote object, as described by the metadata that the backend returns with the response;
  - when backend metadata suffices to evaluate the conditions, cold GET returns 304 or 412 without downloading the object;
  - when a condition needs a validator that the backend did not return, cold GET downloads the object first and evaluates against the in-cluster copy;
- with `versioning.validate_warm_get` or `versioning.synchronize` in the bucket (or the native `--latest` option), GET checks the remote object first: if it has changed, GET proceeds as cold GET (above); otherwise, the in-cluster copy is current.

A cold GET that requests [blob download](/docs/howto_large_cold_objects.md#boto3-and-other-s3-clients) evaluates the conditions against backend HEAD metadata before downloading; when a condition needs a validator that the backend did not return, it falls back to a regular GET. As with any blob download, the request fails with HTTP 409 when the object is being written, and the response is cut short when the remote object changes during the download.

Without these, GET does not consult the remote backend for an object in the cluster: a remote object updated out of band is not seen until the in-cluster copy is updated - see [Out-of-band updates](/docs/out_of_band.md#out-of-band-updates).

### Conditional and version-specific deletes

Not supported: AIStore returns HTTP 501 (`NotImplemented`) and does not delete anything.

- DeleteObject: `versionId`, or any of the headers `If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`, `x-amz-if-match-last-modified-time`, `x-amz-if-match-size`;
- DeleteObjects: the same headers, or any entry with `VersionId`, `ETag`, `LastModifiedTime`, or `Size` - the entire request is rejected.

### Version IDs on reads

S3 GET and HEAD with `versionId` serve an exact match from the in-cluster copy first. If that copy is absent or differs, `versioning.validate_warm_get` or `versioning.synchronize` in the bucket (or the native `--latest` option) allows AIStore to check the current backend object. A cold GET checks the version from its backend response and returns 501 without downloading the object when the version differs. A HEAD checks the version from backend HEAD metadata.

A version mismatch returns HTTP 501 (`NotImplemented`). If the backend lookup fails, AIStore returns the lookup error. Versioned reads by `partNumber` and requests signed for the backend require a matching in-cluster copy. Inline ETL with `versionId` returns 501.

Native GET and HEAD take the same `versionId` query parameter, with the same rules (Go API: `api.GetArgs.Query` and `api.HeadArgs.VersionID`). A HEAD that asks for in-cluster presence only (`presence`) returns 404 when the in-cluster version differs.

An empty, repeated, or longer than 1KiB `versionId` is rejected with 400; the same applies to the multipart `uploadId`.

### Range reads

S3 API supports byte range requests for partial object downloads:

```console
aws s3api get-object \
  --range bytes=0-99 \
  --bucket demo --key README.md \
  part.txt \
  --endpoint-url "$AWS_EP"
# Output:
# {
#     "AcceptRanges": "bytes",
#     "LastModified": "Wed, 14 May 2025 14:30:22 GMT",
#     "ContentRange": "bytes 0-99/10493",
#     "ContentLength": 100,
#     "ETag": "\"a1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6\"",
#     "ContentType": "text/plain"
# }
```

This would download only the first 100 bytes of the file.

> For an object in a remote bucket that is not yet in the cluster, AIS first fetches the entire object from the backend and then serves the range. For large objects, see [Reading large objects from remote buckets](/docs/howto_large_cold_objects.md).

---

### Multipart uploads with aws CLI

```console
# 1 - initiate
aws s3api create-multipart-upload --bucket demo --key big \
  --endpoint-url "$AWS_EP"
# Output:
# {
#     "Bucket": "demo",
#     "Key": "big",
#     "UploadId": "xu3DvVzJK"
# }

# 2 - upload parts individually
aws s3api upload-part --bucket demo --key big \
  --part-number 1 --body part1.bin \
  --upload-id "YOUR-UPLOAD-ID" \
  --endpoint-url "$AWS_EP"
# Repeat for each part, incrementing the part-number
# Output:
# {
#     "ETag": "\"a1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6\""
# }

# 3 - complete (requires a JSON file listing all parts)
aws s3api complete-multipart-upload --bucket demo --key big \
  --upload-id "YOUR-UPLOAD-ID" --multipart-upload file://parts.json \
  --endpoint-url "$AWS_EP"
```

Example `parts.json`:
```json
{
  "Parts": [
    {
      "PartNumber": 1,
      "ETag": "etag-from-upload-part-response"
    },
    {
      "PartNumber": 2,
      "ETag": "etag-from-upload-part-response"
    }
  ]
}
```

### Presigned S3 requests

Presigned URLs allow temporary access to objects without sharing credentials:

1. Enable feature:

   ```console
   ais config cluster features S3-Presigned-Request
   ```
2. Generate URL (typically done on the system with AWS credentials):

   ```console
   aws s3 presign s3://demo/README.md --endpoint-url https://s3.amazonaws.com
   # Returns a URL with authentication parameters in the query string
   ```
3. Replace the host with `AIS_ENDPOINT/s3` and add header when using path style:

   ```console
   curl -H 'ais-s3-signed-request-style: path' '<PRESIGNED_URL>' -o README.md
   ```

This allows AIS to handle the authenticated S3 request on behalf of the client.

---

## Use Native Bucket Inventory

The older S3-specific inventory integration has been removed in v4.4.

Use [native bucket inventory (NBI)](/docs/nbi.md) for fast, inventory-backed listing of large remote buckets, including (but not limited to) s3 buckets.

Note that S3-compatible clients may request NBI-backed listing via `Ais-Bucket-Inventory: true`, and optionally select a specific inventory via `Ais-Inv-Name`.

NBI-backed listing supports the `ListObjectsV2` parameters `prefix`, `start-after`, `delimiter` (`/` only), `max-keys`, and `continuation-token`. For `start-after` in a non-recursive listing, see [Start after](/docs/nbi.md#start-after).

By default, an inventory stores only the name, size, and cached status, so `ETag` is empty and `LastModified` is the time the inventory was created. To include the actual values, create the inventory with `ais nbi create --all`.

---

## Deleting nonexistent object

AIStore does not emulate S3's silent-success delete semantics. In AIS,
deleting a missing object is reported as "not found" - with a single exception:
when the bucket has an S3 backend. This does not violate HTTP idempotency:
a repeated DELETE still has the same intended effect on server state,
even though the response differs.

When the bucket does have an S3 backend and the object is missing,
we return whatever the backend gives us - which, for S3, is 204 (no error).

Apart from this single exception, returning an error on delete of a nonexistent
object is an intentional semantic choice for consistency with the rest of AIS.

---

## S3 backend: SDK retries

AIS makes at most two attempts per S3 request (the initial request and one retry), unless `max_attempts` in the AWS profile or `AWS_MAX_ATTEMPTS` sets a different positive limit. AIS rejects negative values. Each bucket can select its own profile with `extra.aws.profile`, so a named profile sets the limit per bucket. Set the profile in the AWS config file on every target.

```ini
[profile prod-account]
region = us-east-2
max_attempts = 4
```

```console
ais bucket props set s3://#prod/data extra.aws.profile=prod-account
```

When AIS retries an operation, for example with [backend rate limiting](/docs/rate_limit.md), each S3 SDK request gets one attempt regardless of `max_attempts`. See [v5.3 release notes](/docs/relnotes/5.3.md#sdk-retries).

---

## Compatibility Matrix

| S3 feature              | AIS         | s3cmd              | aws CLI                 |
| ----------------------- | ----------- | ------------------ | ----------------------- |
| Create/Destroy bucket   | ✅           | ✅ `mb/rb`        | ✅ `mb/rb`              |
| PUT / GET / HEAD object | ✅           | ✅ `put/get/info` | ✅ `cp/head`            |
| Range reads             | ✅           | —                 | ✅ `get-object --range` |
| Multipart upload        | ✅           | ✅                | ✅                      |
| Copy object             | S3 API only  | partial           | ✅                      |
| Inventory listing       | ✅           | —                 | —                       |
| Authentication          | JWT          | modified          | ✅                      |
| Presigned URLs          | ✅           | —                 | ✅                      |

> **Not yet supported**: Regions, CORS, Website hosting, CloudFront; full ACL parity (AIS uses its own ACL model).

---

## Boto3 Examples

Python applications can use [Boto3](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html) (the AWS SDK for Python) to connect to AIStore. Since AIStore implements S3 API compatibility, most standard Boto3 S3 operations work with minimal changes.

### Prerequisites

For Boto3 to work with AIStore, you need to patch Boto3's redirect handling:

```python
# Import the patch before using boto3
from aistore.botocore_patch import botocore
import boto3
```

This patch modifies Boto3's HTTP client behavior to handle AIStore's redirect-based load balancing. For details, see the [Boto3 compatibility documentation](https://docs.nvidia.com/aistore/api-reference/python/aistore/botocore_patch).

### Client Initialization

```python
client = boto3.client(
    "s3",
    region_name="us-east-1",  # Any valid region will work
    endpoint_url="http://localhost:8080/s3",  # Your AIStore endpoint
    aws_access_key_id="YOUR_ACCESS_KEY",      # Can be dummy values when
    aws_secret_access_key="YOUR_SECRET_KEY",  # AIS auth is disabled
)
```

### Basic Bucket Operations

```python
# Create a bucket
client.create_bucket(Bucket="my-bucket")

# List all buckets
response = client.list_buckets()
bucket_names = [bucket["Name"] for bucket in response["Buckets"]]
print(f"Existing buckets: {bucket_names}")

# Delete a bucket
client.delete_bucket(Bucket="my-bucket")
```

### Object Operations

```python
# Upload an object
client.put_object(
    Bucket="my-bucket",
    Key="sample.txt",
    Body="Hello, AIStore!"
)

# Download an object
response = client.get_object(Bucket="my-bucket", Key="sample.txt")
content = response["Body"].read().decode("utf-8")
print(f"Object content: {content}")

# Delete an object
client.delete_object(Bucket="my-bucket", Key="sample.txt")
```

### Multipart Upload Example

For large files, you can use multipart uploads:

```python
import boto3
from aistore.botocore_patch import botocore

# Initialize the client
client = boto3.client(
    "s3",
    region_name="us-east-1",
    endpoint_url="http://localhost:8080/s3",
    aws_access_key_id="FAKEKEY",
    aws_secret_access_key="FAKESECRET",
)

# Create a bucket if it doesn't exist
bucket_name = "multipart-demo"
try:
    client.head_bucket(Bucket=bucket_name)
except:
    client.create_bucket(Bucket=bucket_name)

# Prepare data for multipart upload
object_key = "large-file.txt"
data = "x" * 10_000_000  # 10MB of data
chunk_size = 5_000_000   # 5MB chunks
chunks = [data[i:i+chunk_size] for i in range(0, len(data), chunk_size)]

# Initiate multipart upload
response = client.create_multipart_upload(Bucket=bucket_name, Key=object_key)
upload_id = response["UploadId"]

# Upload individual parts
parts = []
for i, chunk in enumerate(chunks):
    part_num = i + 1  # Part numbers start at 1
    response = client.upload_part(
        Body=chunk,
        Bucket=bucket_name,
        Key=object_key,
        PartNumber=part_num,
        UploadId=upload_id,
    )
    parts.append({"PartNumber": part_num, "ETag": response["ETag"]})

# Complete the multipart upload
client.complete_multipart_upload(
    Bucket=bucket_name,
    Key=object_key,
    UploadId=upload_id,
    MultipartUpload={"Parts": parts}
)

# Verify upload was successful
response = client.head_object(Bucket=bucket_name, Key=object_key)
print(f"Successfully uploaded {response['ContentLength']} bytes")
```

### Large objects from remote buckets

Boto3 can request parallel (blob) download of large cold objects by adding the `Ais-Blob-Threshold` header with an event hook. See [Reading large objects from remote buckets: Boto3 and other S3 clients](/docs/howto_large_cold_objects.md#boto3-and-other-s3-clients) for the example and caveats.

---

## FAQs & Troubleshooting

| Symptom                                        | Cause & Fix                                                         |
| ---------------------------------------------- | ------------------------------------------------------------------- |
| `MD5 sum mismatch`                             | Set bucket checksum to `md5` with `ais bucket props set BUCKET checksum.type=md5` |
| `SSL certificate problem`                      | Self-signed cert ➜ use `--no-ssl` or `--insecure`                  |
| Presigned URL fails                            | Add header `ais-s3-signed-request-style: path` for path‑style URLs |
| `Authorization header missing` (s3cmd + AuthN) | Patch `S3.py` to include JWT as shown in [Authentication](#authentication-jwt-tips) |
| Upload fails with timeout                      | Try with smaller multipart chunks (e.g., `--multipart-chunk-size-mb=5`) |
| Unable to list large S3 bucket                 | Use [native bucket inventory](#use-native-bucket-inventory) to efficiently list contents |
| Boto3/TensorFlow integration issues            | See [Boto3 compatibility patch](https://docs.nvidia.com/aistore/api-reference/python/aistore/botocore_patch) for redirects |

---

## Further Reading

* [Backend Providers](/docs/terminology.md#backend-provider)
* [AIS CLI reference](/docs/cli.md)
* [Auth & ACL](/docs/auth.md)
* [Python SDK](https://github.com/NVIDIA/aistore/tree/main/python/aistore)
* [Boto3 compatibility](https://docs.nvidia.com/aistore/api-reference/python/aistore/botocore_patch)
