# Authentication and Authorization

AIStore (AIS) authenticates client requests at proxies, protects intra-cluster
requests and redirects with per-node signatures, and authenticates joining nodes
before establishing membership. These controls are configured independently.
The optional AuthN service issues client tokens; AIS can also validate compatible
JWTs from an external issuer.

| Chapter | Read it to |
|---|---|
| [I. Security model and boundaries](#i-security-model-and-boundaries) | Understand the two perimeters, trusted networks, signing, and version compatibility |
| [II. Client authentication and authorization](#ii-client-authentication-and-authorization) | Configure JWT/OIDC validation and understand access permissions |
| [III. Node admission](#iii-node-admission) | Provision join credentials and manage bootstrap trust, rollout, and recovery |
| [IV. AuthN service](#iv-authn-service) | Deploy and operate the optional first-party token issuer |

## I. Security model and boundaries

- [Authentication Boundaries](#authentication-boundaries)
- [Proxy mediation is not data-plane authentication](#proxy-mediation-is-not-data-plane-authentication)
- [Signing windows and expiry](#signing-windows-and-expiry)
- [Intra-cluster networks without request signing](#intra-cluster-networks-without-request-signing)
- [Signed request coverage](#signed-request-coverage)

Client authentication and intra-cluster request authentication are both disabled
by default. Deployments requiring authenticated access across proxies and targets
must enable both. Node admission uses a separate credential and is unprotected
when `auth.intra_cluster.node_join_secret_path` is empty; see the current
[implementation status](#implementation-status) and provisioning instructions in
chapter III.

For vulnerability reporting and deployment assumptions, see the
[security policy](https://github.com/NVIDIA/aistore/blob/main/SECURITY.md).

### Authentication Boundaries

The `auth` section controls three separate security boundaries:

| Setting | Boundary | Effect |
|---|---|---|
| `auth.client_auth_required` | Client requests reaching AIS proxies | When true, proxies authenticate (JWT/OIDC) and authorize client requests |
| `auth.intra_cluster.request_auth` | Protected node-to-node requests and redirects | When true, nodes sign and verify protected intra-cluster requests, redirects, and transport connections; direct client access to targets is rejected |
| `auth.intra_cluster.node_join_secret_path` | Node admission, including self-join and administrative join (see [Node-Join Authentication](#iii-node-admission)) | When nonempty, the primary and a joining node authenticate each other before admission |

> **v5.0 bridge:** `request_auth` and `node_join_secret_path` are accepted and persisted, but signing, verification, and node-join authentication remain inactive until v5.1; with `request_auth` set, direct client access to targets is still rejected. See [v5.0 release notes](/docs/relnotes/5.0.md).

These settings are independent. For example, an operator can pre-stage either
intra-cluster policy without requiring JWT/OIDC authentication from clients.

Targets do not validate client tokens; only proxies do. Consequently, whenever either
`auth.client_auth_required` or `auth.intra_cluster.request_auth` is set, a target rejects
direct public-listener access to buckets, objects, and the node-control API
(`GET /v1/daemon`) with 403. Node control reaches a target through the proxy's
`/v1/reverse/daemon` endpoint, which enforces `SHOW-CLUSTER` for GET and `ADMIN` for
PUT/POST/DELETE before relaying the request over intra-control.

#### Proxy mediation is not data-plane authentication

Requiring proxy mediation narrows the scope of direct target access; it does not
authenticate a redirected request. A proxy stamps each redirect with a marker - the
`pid` and `utm` query parameters - and, without intra-cluster request signing, a target
cannot distinguish that marker from one supplied by a client.

The two settings protect distinct boundaries. Their four combinations have the
following steady-state behavior:

| `client_auth_required` | `intra_cluster.request_auth` | At the proxy | At the target in v5.0 | At the target in v5.1 and later |
|---|---|---|---|---|
| `false` | `false` | Client authentication is not required | Unmarked GET/HEAD allowed[^s3-redirect-rebuild]; unsigned marker accepted | Same as v5.0 |
| `true` | `false` | Client requests are authenticated and authorized | Unmarked access rejected; unsigned marker accepted | Same as v5.0 |
| `false` | `true` | Client authentication is not required | Unmarked access rejected; marker remains unsigned during the bridge | Unmarked access rejected; signed marker verified |
| `true` | `true` | Client requests are authenticated and authorized | Unmarked access rejected; marker remains unsigned during the bridge | Unmarked access rejected; signed marker verified |

[^s3-redirect-rebuild]: With [`S3-Redirect-Rebuild`](/docs/s3compat.md#feature-flags-s3-redirect-rebuild-versus-s3-reverse-proxy), an unmarked public S3 request is accepted for any verb. Configuration validation rejects this feature whenever either setting requires proxy mediation.

A brief transition window follows both a change to `intra_cluster.request_auth` and a
node's completion of cluster startup. During this window - bounded by a few multiples
of the control-plane operation timeout - an unsigned marker is still accepted. This
allows the setting to be toggled without any downtime.

An unsigned marker is forgeable and, once present, admits object reads and mutations.
Thus, with `client_auth_required` enabled and `intra_cluster.request_auth` disabled,
authentication and authorization are enforced at the proxy, including for object
requests, but are not independently enforced at the target.

Deployments that require authenticated client access to remain enforced across
proxy-to-target redirects must enable both settings. During the v5.0 bridge, or when
intra-cluster signing cannot be enabled, target public listeners must not be exposed to
untrusted client networks.

#### Signing windows and expiry

The following settings control intra-cluster authentication windows:

- `auth.intra_cluster.nonce_window`: maximum age of a signed request, and tolerated clock skew between nodes (default 1m, maximum 10m)
  - applies to signed redirects, signed intra-cluster control requests, and transport connections;
    for these, the effective window is no less than `max(timeout.cplane_operation/2, 1s)`
  - also bounds node-join proofs (`auth.intra_cluster.node_join_secret_path`)
- `auth.intra_cluster.rotation_grace`: time to accept old and new signing keys during rotation
- `auth.intra_cluster.ttl`: deprecated in v5.3 and ignored; signatures expire per `nonce_window`

Starting in v5.3, signers carry the signing time in the signed nonce. v5.3 receivers
reject time-based nonces older than the effective window or dated beyond it. The window
covers both clock skew and delivery delay; an admitted request or stream can continue
beyond it. Requests can be replayed within the window.

Legacy counter nonces remain accepted without expiry, and pre-v5.3 receivers do not
enforce freshness. See [signed-request expiry during upgrades](relnotes/5.3.md#signed-request-expiry).

Starting in v5.1, nodes use per-node Ed25519 keys distributed through cluster metadata to
sign and verify protected intra-cluster requests. Node-join authentication is
also enforced only when `auth.intra_cluster.node_join_secret_path` is nonempty.

#### Intra-cluster networks without request signing

Client authentication does not extend to the intra-cluster networks. Without
`auth.intra_cluster.request_auth`, a node identifies the sender of an intra-cluster
request by its sender headers (ID, name, and cluster map version), and nothing
authenticates those headers. Any host that can reach a node's intra-control listener
can therefore act as a cluster member, for instance:

- distribute cluster metadata (cluster map, bucket metadata, cluster configuration)
- initiate or vote in primary elections
- change node configuration and attach or detach mountpaths

Likewise, transport streams on the intra-data network are not authenticated at
connection time.

Without request signing, the intra-control and intra-data networks must be reachable
only by cluster nodes. In Kubernetes, where the pod network is reachable from any pod
by default, restrict these ports with NetworkPolicy or equivalent.

With `auth.intra_cluster.request_auth` enabled, intra-cluster control requests and
transport connections are signed. Once startup and signing-transition grace periods
have elapsed, signatures are required for protected requests and connections, and a
sender that is not in the cluster map is rejected. Admission of new nodes is governed
separately by `auth.intra_cluster.node_join_secret_path`.

#### Signed request coverage

For the authoritative canonical request payload and outstanding coverage TODOs, see `svReq.payload` and the file-level comments in [`ais/signverify.go`](https://github.com/NVIDIA/aistore/blob/main/ais/signverify.go).

## II. Client authentication and authorization

- [General Purpose Auth Support](#general-purpose-auth-support)
- [Token Requirements](#token-requirements)
- [Authentication Flow](#authentication-flow)
- [Token Validation Configuration](#token-validation-configuration)
- [Permissions](#permissions)

AIS authenticates and authorizes client requests using [JSON Web Tokens (JWT)](https://datatracker.ietf.org/doc/html/rfc7519).
Tokens can be issued by the first-party [AuthN service](#iv-authn-service) or a
compatible external issuer. This chapter covers token validation and access permissions.

For details on configuring auth in K8s, see the [AIS K8s Operator README](https://github.com/NVIDIA/ais-k8s/blob/main/operator/README.md).

For an example of setting up Keycloak with AIS in Kubernetes, refer to the [ais-k8s Keycloak deployment guide](https://github.com/NVIDIA/ais-k8s/blob/main/docs/deploy_with_keycloak.md). The separate [AuthN service](#iv-authn-service) has not undergone a complete security audit; refer to its deployment caveat.

### General Purpose Auth Support

AIS uses JWT to both **authenticate** and **authorize** API requests.
Compatible JWTs contain all the information AIS needs to determine if a request can succeed.
Rather than authenticating a user with a role and using that role to lookup authorized actions, AIS validates the claims provided in the JWT itself.
This minimizes the latency impact of the token verification as AIS does not have to query any service to validate user access for a specific request.

While we do provide our own [authN service](#iv-authn-service), many users may prefer to use an existing or more feature-rich authentication and authorization solution.
AIS itself does not have any special requirement for the AIStore AuthN service, but only that a compatible JWT is provided for validation ([see below](#token-requirements)).
This allows for full compatibility with existing auth services.

### Token Requirements

AIS JWT tokens for authentication and authorization can be provided by **any** service.
AIS must be configured to trust tokens generated by that service and the tokens must contain the required AIS claims.
Tokens must use a supported signing method: `HS256` (HMAC) or `RS256`, `RS384`, or `RS512` (RSA).
See below for [signature verification configuration](#signature-verification).

JWT tokens for AIS must include the following standard claims to be considered valid:

- `sub` (subject): Identifies the authenticated user or service
- `exp` (expiration): NumericDate expiration time (seconds since the Unix epoch); expired tokens are rejected

The following standard claims are required depending on AIS config (see [Token Validation Configuration](#token-validation-configuration)):

- `iss` (issuer): Identifies the token issuer (only required for OIDC validation, see `auth.oidc.allowed_iss`)
- `aud` (audience): Target audience for the token, validated against `auth.required_claims.aud`

AIS uses a few extra custom claims to validate access for specific API calls.
These are subject to change as we improve AIS auth capabilities.

- `admin` -- When true, bypasses token ACL checks; bucket access properties still apply
- `clusters` -- List of AIS clusters, permission applies cluster-wide
- `buckets` -- List of buckets to access with scoped permissions

Example JWT payload; replace the subject, expiration, cluster UUID, bucket name, and permissions for your cluster:

```json
{
  "sub": "john",
  "exp": 4102444800,
  "clusters": [
    {
      "id": "abc123-cluster-uuid",
      "perm": "18446744073709551615"
    },
    {
      "id": "",
      "perm": "12288"
    }
  ],
  "buckets": [
    {
      "bck": {
        "name": "my-bucket",
        "provider": "ais",
        "namespace": {
          "uuid": "abc123-cluster-uuid",
          "name": ""
        }
      },
      "perm": "575"
    }
  ],
  "admin": false
}
```

`exp` is a numeric expiration time; ACL `perm` values are JSON strings. This payload must be signed and satisfy the configured validation requirements to form an accepted token. For OIDC lookup, also include an `iss` claim matching an allowed issuer (see [Signature Verification](#signature-verification)).

Setting `admin` to `true` bypasses token ACL checks. Bucket access properties still apply, except that an admin can always patch bucket properties and set bucket ACLs.

For the `clusters` claim, the ID must match the cluster's UUID if set.
If the cluster ID is left empty, the claim permissions will be applied to any cluster trusting the issuer.

For the `buckets` claim, the cluster ID must also be provided along with the bucket info.
Permissions attached to each of these will be valid only for that bucket.

For permissions to grant, see the [permissions reference](#permissions) and the values in [api/apc/access.go](/api/apc/access.go).
Add the bit flags together to combine permissions.

### Authentication Flow

When authentication is enabled, incoming HTTP requests are validated before processing:

1. Tokens are extracted from request headers: `Authorization: Bearer <token>` (standard) or `X-Amz-Security-Token` (AWS SDK compatibility)
1. The proxy validates the token signature using either static credentials or OIDC lookup (see [Signature Verification](#signature-verification))
1. Token claims (`subject`, `issuer`, `audience`, `expiration`) are verified according to [cluster configuration](#token-validation-configuration)
1. Custom AIS claims (`admin`, `clusters`, `buckets`) are compared against the request to validate user access to the resource specified by the API call
1. Starting in v5.1, if `auth.intra_cluster.request_auth` is set, the redirect URL is signed for targets to validate (see [Authentication Boundaries](#authentication-boundaries))

### Token Validation Configuration

Authentication is controlled via the `auth` section of the cluster configuration.
To require authentication for protected client requests, set `auth.client_auth_required` to `true`.

#### Required Claims

To set claims that must be present in all tokens, you can add them to `auth.required_claims`.
Currently, the only supported value is `auth.required_claims.aud` to verify the configured value matches the issued token audience.

#### Signature Verification

Each proxy checks its static key environment first: `AIS_AUTHN_PUBLIC_KEY`, then `AIS_AUTHN_SECRET_KEY`. These [environment variables](/docs/environment-vars.md#authn) take precedence over both `auth.signature` and OIDC key lookup. Without an environment key, AIS uses `auth.signature` when configured, otherwise OIDC lookup. Configuration validation rejects a nonempty `auth.signature.method` together with a nonempty `auth.oidc.allowed_iss` list. Static-key validation does not check the token issuer against the OIDC allow-list.

##### Static Credentials

Static credential validation uses a fixed shared secret or public key from the configured environment or cluster configuration:

- **HMAC (symmetric)**: Configure `auth.signature.method` (e.g., "HS256") and `auth.signature.key` with a shared secret
  - The same secret must be used by the token issuer to sign tokens and by AIS to verify them
  - Suitable for integration with the first-party AuthN service or controlled token issuers
- **RSA (asymmetric)**: Configure `auth.signature.method` (e.g., "RS256") and `auth.signature.key` with an RSA public key
  - AIS validates tokens using the public key; tokens are signed by the issuer using the corresponding private key
  - More secure for scenarios where the signing key cannot be safely shared with AIS

##### OIDC Lookup

OIDC validation enables dynamic public key discovery from trusted OIDC compatible providers.
To enable, configure `auth.oidc.allowed_iss` with a list of trusted issuer URLs (e.g., `["https://keycloak.svc.cluster.local:8543/realms/aistore"]`).
These URLs must use HTTPS and must exactly match the `iss` claim in tokens issued by that provider (including scheme, host, port, and path).
Optionally, configure `auth.oidc.issuer_ca_bundle` to provide custom CA certificates for issuer TLS validation.

Token verification via OIDC discovery follows this flow:

1. The AIS proxy queries each configured allowed issuer's `/.well-known/openid-configuration` endpoint
2. The discovery document returns a `jwks_uri` pointing to the issuer's public key set
3. The proxy fetches the JWKS from the `jwks_uri` and caches the keys (with automatic periodic refresh)
4. When validating a token, the proxy checks the `iss` claim against the allowed issuer list and uses the issuer's public key (identified by `kid` header) to verify the signature

See the diagram below for an example of how this flow works with the AuthN service:

![OIDC Issuer flow](images/auth/OIDC_issuer.png)

### Permissions

AIS checks the permissions carried in JWT claims, regardless of which service issued the token.
The available permissions are listed below:

| Permission        | Description                                                                                 |
|-------------------|---------------------------------------------------------------------------------------------|
| `GET`             | Read object contents.                                                                       |
| `HEAD-OBJECT`     | Read object metadata (properties).                                                          |
| `PUT`             | Write object.                                                                               |
| `APPEND`          | Append to object.                                                                           |
| `DELETE-OBJECT`   | Delete object.                                                                              |
| `MOVE-OBJECT`     | Move/rename object.                                                                         |
| `PROMOTE`         | Promote local files. See the [Promote section](#promote) below for additional requirements. |
| `UPDATE-OBJECT`   | Update object metadata.                                                                     |
| `HEAD-BUCKET`     | Read bucket metadata (properties).                                                          |
| `LIST-OBJECTS`    | List objects in a bucket.                                                                   |
| `PATCH`           | Set bucket properties.                                                                      |
| `SET-BUCKET-ACL`  | Set bucket permissions.                                                                     |
| `LIST-BUCKETS`    | List all buckets in cluster.                                                                |
| `SHOW-CLUSTER`    | View cluster information.                                                                   |
| `CREATE-BUCKET`   | Create new bucket.                                                                          |
| `DESTROY-BUCKET`  | Destroy/delete bucket.                                                                      |
| `MOVE-BUCKET`     | Move/rename bucket.                                                                         |
| `ADMIN`           | Full administrative access: all cluster operations.                                         |

The following values are provided as convenient aliases for a list of permissions:

| Alias | Permission list                                                                       |
|-------|---------------------------------------------------------------------------------------|
| `ro`  | Bucket read-only: `GET`, `HEAD-OBJECT`, `HEAD-BUCKET`, `LIST-OBJECTS`.                |
| `rw`  | Bucket read-write: `ro` + `PUT`, `APPEND`, `DELETE-OBJECT`, `MOVE-OBJECT`.            |
| `su`  | Super-user: full access to all operations.                                            |

#### Promote

Every promote source must be named by an absolute path under the hard-coded
`/var/lib/ais/promote` root on the target. A system administrator can place
local files and directories there or mount a file share beneath the root.
Symbolic links are not supported as promote sources.

`PROMOTE` permits reading supported sources beneath this administrator-managed
root. With `--delete-src`, it also permits deleting source files selected by the
request. Use read-only mounts when deletion must not be possible, and do not
allow untrusted local users to modify the root or create entries beneath it.

The AIStore API does not create mounts. Regardless of AIStore role, an API
request must name a path under `/var/lib/ais/promote`.

AIS requires a single `PROMOTE` check — from the bucket ACL, or from the cluster ACL when there is no bucket entry.
`PROMOTE` is a standalone permission, granted separately from `rw`.

| Principal                                             | Result                                        |
|-------------------------------------------------------|-----------------------------------------------|
| Superuser                                             | allowed                                       |
| Bucket ACL `PROMOTE`                                  | allowed                                       |
| No bucket ACL; Cluster ACL includes `PROMOTE`         | allowed (cluster fall-through)                |
| Bucket ACL without `PROMOTE`                          | **denied**                                    |
| Named source path outside `/var/lib/ais/promote`      | **denied** (independent of ACL)               |

#### Operations with additional requirements

Most operations require the single permission their name suggests. The following require more, or a permission that is not obvious from the table above:

| Operation | Required |
|-----------|----------|
| Reset bucket properties | `PATCH` and `SET-BUCKET-ACL` (the reset restores default access attributes) |
| Set `access` in bucket properties | `PATCH` and `SET-BUCKET-ACL` |
| Create an AIS bucket with `backend_bck`, or set or change `backend_bck` | `CREATE-BUCKET` or `PATCH` on the AIS bucket, and `rw` on the referenced remote bucket |
| Rechunk | `rw` on the bucket |
| Build shard indexes | `ro` on the bucket, and `ADMIN` (indexes are stored in a system bucket)<sup>1</sup> |
| Create bucket inventory | `LIST-OBJECTS` on the bucket, and `ADMIN` (inventories are stored in a system bucket)<sup>1</sup> |
| Show inventories across multiple buckets | `LIST-BUCKETS` |
| Summarize a named bucket | `HEAD-BUCKET` on the bucket |
| Summarize all buckets, or all buckets of a provider | `LIST-BUCKETS` and `HEAD-BUCKET` on every summarized bucket; system-bucket queries additionally require `ADMIN` |
| S3 CopyObject | `GET` on the source bucket and `PUT` on the destination bucket |
| List, query, stop, or remove download jobs | `ADMIN` (see [Downloader CLI permissions](/docs/cli/download.md#permissions)) |

<sup>1</sup> When the system bucket does not exist yet, the first such request creates it and requires cluster-level `CREATE-BUCKET` instead of `ADMIN`.

System buckets (shard indexes and NBI inventories) are excluded from multi-bucket summaries unless explicitly requested with `sys=true`, which requires `ADMIN`.

The first access to a remote bucket that is not yet in the cluster's bucket metadata is authorized before the bucket is added, using the permission of the requested operation. This applies to object requests and to bucket jobs such as prefetch, copy, transform, rechunk, n-way mirroring, erasure coding, shard indexing, and inventory.

## III. Node admission

- [Implementation Status](#implementation-status)
- [Mutual Bootstrap Authentication](#mutual-bootstrap-authentication)
- [Protected Boundary](#protected-boundary)
- [Node-Join Configuration](#node-join-configuration)
- [Credential File](#credential-file)
- [Creating a New Cluster](#creating-a-new-cluster)
- [Enabling Protection on an Existing Cluster](#enabling-protection-on-an-existing-cluster)
- [Adding, Restarting, and Administratively Joining Nodes](#adding-restarting-and-administratively-joining-nodes)
- [Kubernetes Provisioning](#kubernetes-provisioning)
- [Force-Joining Distinct Clusters](#force-joining-distinct-clusters)
- [Failure and Recovery](#failure-and-recovery)
- [Future Development](#future-development)
- [Node Admission References](#node-admission-references)

Normally, any AIStore (AIS) intra-cluster request signing assumes established cluster
membership. A sender's verifying key is obtained from the cluster map (Smap),
and the Smap itself is trusted cluster metadata.

Node join necessarily happens before those assumptions hold. A prospective
node is not yet present in the Smap, so the primary cannot use the ordinary
per-node sign/verify mechanism to establish that the node is authorized to
join. Conversely, the joining node has not yet received authenticated cluster
metadata and must not trust an arbitrary endpoint merely because it claims to
be the primary.

Node joining therefore presents a bootstrap trust problem with two independent
requirements:

1. The primary must authenticate the joining node before admitting it to the Smap.
2. The joining node must authenticate the primary before accepting cluster
   metadata and completing the join.

`auth.intra_cluster.node_join_secret_path` provides the out-of-band trust used
for this mutual authentication. The configured file contains an opaque shared
secret, which is never transmitted: each side proves possession of it over the
exchanged message rather than sending it.

The credential is used only to establish cluster membership. Once a node is
admitted and its verifying key is distributed through the Smap, ordinary
per-node signing protects subsequent intra-cluster requests.

> **Version note:** [v5.0 bridge](/docs/relnotes/5.0.md) accepts and persists `node_join_secret_path`, but does not enforce node-join authentication.
> Enforcement, along with the rest of the `auth.intra_cluster` capabilities, is enabled in v5.1 and later.

### Implementation Status

This document describes both the design, the capabilities, and the current implementation status.

| Capability | Status |
|---|---|
| Startup self-join: node proves possession to the primary | Supported |
| Startup self-join: primary proves possession to the node | Supported |
| Slow keepalive that would admit an absent node | Supported |
| Credential permission and non-empty checks; fail-closed at startup | Supported |
| Timestamp binding, bounded by `auth.intra_cluster.nonce_window` | Supported |
| Administrative join | Not implemented yet - see [Future Development](#future-development) |
| Force-join (single node or whole cluster) | Not implemented yet - registration is signed, destination metadata is not authenticated |
| Cluster UUID bound into the proof | Not implemented yet |
| Nonce / replay cache | Not implemented yet - see [Future Development](#future-development) |
| Multiple secrets per file; online rotation | Not implemented yet - the file's first line is the only secret |
| Reloading the credential without a restart | Not implemented yet |

### Mutual Bootstrap Authentication

#### The primary authenticates the joining node

Possession of a provisioned secret means that a node has been authorized
out of band and is authorized to join that cluster. Before adding an unknown
node to the Smap, the primary requires proof of possession bound to:

- the joining node's identity and the metadata it reports (both are carried in
  the signed registration body);
- the join direction; and
- the proof format and version.

The destination cluster UUID is *not* currently bound into the proof. Until it
is, a secret shared between two clusters authorizes joins in both directions -
see [Future Development](#future-development). Generate a distinct secret per
cluster; with no UUID binding this is a requirement, not defense in depth.

The Ed25519 verifying key supplied by a joining node cannot authenticate its
own admission. An untrusted node can generate a key pair as easily as a
legitimate node. The primary accepts and distributes that key only after the
bootstrap proof succeeds.

#### The joining node authenticates the primary

The reverse check is equally important. A joining node does not accept an Smap,
cluster configuration, or other cluster metadata solely because an endpoint
identifies itself as the primary. The primary must prove possession of the
secret provisioned on the joining node, over the exact response body it sends.

Only after that proof succeeds does the node accept the destination metadata
and complete the join. This check is implemented for startup self-join. It is
not yet implemented for administrative join and force-join; see
[Implementation Status](#implementation-status).

The exact HTTP headers, canonical encoding, and retry sequence are
implementation details. They are intentionally outside the configuration and
operational contract described here.

### Protected Boundary

Node-join authentication does not require proxy mediation for client traffic
and is deliberately not part of `AuthConf.RequiresProxyMediation()`.

### Node-Join Configuration

The setting belongs to the cluster-wide `auth.intra_cluster` section:

```json
{
    "auth": {
        "intra_cluster": {
            "node_join_secret_path": "/var/run/secrets/ais/node-join"
        }
    }
}
```

It can be updated with the CLI:

```console
$ ais config cluster auth.intra_cluster.node_join_secret_path /var/run/secrets/ais/node-join
```

The semantics are:

- An empty path means node-join authentication is not configured.
- A nonempty path identifies a credential file that must be locally accessible
  to the AIS node.
- The pathname is replicated as cluster configuration; the file contents remain
  local, are never persisted, sent, or replicated through AIS metadata.
- Every proxy and target resolves the configured pathname locally. The same
  pathname may refer to separately mounted copies of the same credential.
- All proxies require the credential because any eligible proxy may become the
  primary. Targets and non-primary proxies require it to authenticate a
  primary when they join or rejoin.

The pathname itself is not secret. The file and its contents must be protected
as deployment credentials.

Because the pathname is cluster-wide but the file is local, the credential can
only be validated by each node against its own filesystem. A primary accepting
`ais config cluster ...` cannot verify that the path resolves anywhere else, so
a successful configuration update is not evidence that provisioning is complete.
Verify each node, as described below.

### Credential File

The credential file contains an opaque shared secret. It does not contain the
cluster UUID, which allows Vault, a Kubernetes Secret, or another deployment
system to provision the credential before the AIS cluster exists.

For example:

```text
3b8ce35ef769159a904fe47a7d9b87ddc3e260d65c09a4a59c301f0672bbf5a2
```

Use a cryptographically random secret. A generated hexadecimal or base64url
value representing at least 256 random bits is recommended. Do not use a
password, cluster name, Kubernetes namespace, or other predictable value.

Only the first line is currently read. Its trailing newline is removed without
other trimming; any subsequent lines are ignored.

The proof is a keyed MAC over the message being authenticated:

```text
sig = base64url( HMAC-SHA256(secret, domain | 0x00 | unixTimestamp | 0x00 | body) )
```

carried in two headers:

```text
Ais-Join-Time: <unix seconds>
Ais-Join-Sig:  <base64url, unpadded>
```

with the direction fixed by the domain string:

```text
request  (node => primary)  "ais-self-join-v1"
response (primary => node)  "ais-self-join-response-v1"
```

Distinct domains prevent either directional proof from being reflected as the
other. Fields are NUL-separated in fixed order so that no two distinct inputs
produce the same MAC input; the vertical bars above are notation, the `0x00` is
literal. `body` is the exact registration or response payload, byte for byte -
the proof therefore covers the joining node's identity and everything else it
reports.

The timestamp is bound into the MAC and verified against
`auth.intra_cluster.nonce_window` (default 1m, max 10m), tolerating skew in
either direction. There is no nonce and no replay cache: an observed proof can
be replayed within the window, so protect the join exchange with TLS.

Generate a different secret for every cluster. Because the cluster UUID is not
currently bound into the proof, a secret shared between two clusters authorizes
each to produce proofs the other will accept.

Never write a secret to logs, error responses, cluster metadata, or command
output.

The file must be accessible by the AIS process and by nobody else: typically,
K8s default mode `0400` owned by the account the node runs as. A credential that is
group- or world-accessible is rejected rather than used - a permissive mode is
far more often an accident of provisioning than a deliberate choice.

### Creating a New Cluster

Do not configure `node_join_secret_path` in the initial configuration of a
brand-new cluster.

Initial formation must take place on a trusted or isolated network.

Historically the reason was that AIS generates the cluster UUID during primary
startup, after collecting initial node registrations, leaving no UUID to bind
into a proof. Since the UUID is not currently bound into the proof at all, that
particular obstacle does not apply - but initial formation remains the least
exercised path for this feature, and the admission decisions taken during
early-start registration are not covered by the node-join tests. Treat
enforcement during formation as unvalidated.

The secret file itself may be generated and mounted before cluster formation.
Leave `node_join_secret_path` empty until the cluster has formed.

After the cluster has formed:

1. Wait for initial registration to complete and verify that the cluster is
   stable.
2. Obtain the established UUID - not used by the proof today, but worth
   recording so that per-cluster secrets stay distinguishable:

```console
$ ais show cluster smap --json | grep uuid
```

or, same:

```console
$ ais show cluster | grep "Cluster Map"
```

3. Generate a unique random shared secret, unless it was provisioned earlier.
4. Provision the file at the intended pathname on every proxy and target.
5. Verify that every AIS node can access its local copy.
6. Set `auth.intra_cluster.node_join_secret_path` only after provisioning has
   completed everywhere.

This protects subsequent admissions. It does not retroactively authenticate
the nodes admitted during initial cluster formation.

Note that this section is about forming a *brand-new cluster*. A new *node*
joining an already-formed cluster is the opposite case: it must be provisioned
with the credential before it starts - see
[Adding, Restarting, and Administratively Joining Nodes](#adding-restarting-and-administratively-joining-nodes).

### Enabling Protection on an Existing Cluster

Use the following order for an existing cluster:

1. Identify the cluster and record its UUID for your own bookkeeping.
2. Generate a cryptographically random shared secret, distinct from every other
   cluster's.
3. Create a credential file containing the secret.
4. Provision the credential file on every proxy and target, including standby
   or temporarily offline nodes that are expected to return.
5. Verify the local pathname and file contents on every node.
6. Update `node_join_secret_path` through the cluster configuration API or CLI.
7. Confirm the effective configuration on all nodes.
8. Do not rely on enforcement until every node is running a version that
   supports it.

Provision first and configure second. Reversing that order can prevent a node
from rejoining after a restart and can leave a newly elected primary unable to
authenticate admissions.

### Adding, Restarting, and Administratively Joining Nodes

Before starting a new node, provision both:

- bootstrap configuration containing the same `node_join_secret_path`; and
- a credential file containing the destination cluster's shared secret.

The joining node cannot learn the pathname only from post-join cluster
configuration: it needs the credential to authenticate the primary before it
can safely accept that configuration.

A restarted member follows the same rule. Its previous Smap membership does
not replace possession of the admission credential when the primary must admit
it again or renew its ephemeral verifying key.

Administrative authorization and node authentication protect different
actors. An administrative token authorizes the operator to request an
admin-join; the shared secret authenticates the candidate node and destination
primary to each other. Administrative authorization must not substitute for
node proof.

### Kubernetes Provisioning

Kubernetes Secrets are a natural way to provision the credential without
placing it in a ConfigMap or AIS cluster metadata. A typical rollout is:

1. Form the new AIS cluster without `node_join_secret_path`, or obtain the UUID
   of an existing cluster.
2. Create a Kubernetes Secret containing the opaque credential file.
3. Project the Secret read-only into every proxy and target pod at a consistent
   pathname.
4. Wait until the Secret is mounted and readable everywhere.
5. Update the AIS cluster configuration with the mounted pathname.
6. Add, restart, or roll nodes only after the preceding steps complete.

Two Kubernetes specifics are easy to miss and both are load-bearing:

- **`defaultMode`.** A Secret volume mounts `0644` unless told otherwise. Set
  `defaultMode: 0400` explicitly; a default mount produces a credential that
  fails the permission check.
- **Do not use `subPath`.** A `subPath`-mounted file is copied once at pod
  start and never refreshed.

Kubernetes projected Secret files commonly use symlinks internally. File
validation must follow those symlinks rather than rejecting the projected file
because of its representation.

The [AIS Kubernetes operator](https://github.com/NVIDIA/ais-k8s/tree/main/operator) should preserve the same ordering: create or update
the Secret, update pod mounts, confirm availability, and only then update the
AIS cluster configuration.

### Force-Joining Distinct Clusters

> **Not yet enforced.** Force-join registrations are signed like any other
> registration, but the destination's cluster metadata is not authenticated by
> the source nodes, and the prepare phase does not preflight source credentials.
> The requirements below are the intended contract; do not rely on them as a
> control today.

When an entire source cluster joins a destination cluster with a different
UUID, every source node must be provisioned with the destination credential
before force-join begins. A file containing both clusters' secrets would allow
the source cluster to remain recoverable while its nodes prepare to authenticate
to the destination - this depends on multi-secret files, which are not yet
implemented.

The destination cluster's requirements are authoritative:

- the source primary and every source member must authenticate using the
  destination UUID and secret;
- source nodes must authenticate the destination primary before accepting its
  metadata;
- the prepare phase must detect missing or mismatched destination credentials
  before changing local Smap or cluster configuration; and
- `--force` does not bypass destination authentication.

If the destination uses a different `node_join_secret_path`, provision the
destination pathname on every source node before starting the operation.

The same requirement applies to forcing a *single* node to join a different
cluster. That path pushes cluster metadata directly at the node, so it is the
node-authenticates-the-primary requirement in its most exposed form: without a
proof, an endpoint that merely claims to be a primary can hand a node a new
Smap, BMD and cluster configuration.

### Failure and Recovery

When node-join authentication is configured, admission fails closed if the
credential file is missing, unreadable, malformed, or holds a secret that does
not match the presented proof. Error messages may identify the
pathname, UUID, or failure category, but must never include secret material.

A node with misconfigured path (inaccessible, too permissive, or empty content) - will fail to start.

An already running member does not use this credential for ordinary client or
intra-cluster traffic. Losing the file therefore does not by itself evict that
member, but it prevents future authenticated joins and may prevent the node
from returning after a restart. Every proxy must retain the credential so that
primary failover does not disable admission.

If all usable copies of the credential are lost, recovery requires an explicit
administrative decision. An authorized administrator may clear
`node_join_secret_path`, temporarily returning admission to the unprotected
mode, then provision a new credential and re-enable it. Perform this recovery
on an isolated network and audit it as a security-sensitive configuration
change. Join and force-join requests themselves never provide a hidden bypass.

### Future Development

Ordered roughly by how much each one closes a gap between this document and the
implementation. See also [Implementation Status](#implementation-status).

**Credential reload API.** The secret is read once, at node startup, and held
for the process lifetime. Changing `node_join_secret_path` through
`ais config cluster ...` persists the new pathname but has no effect until every
node restarts.

**Ordered multi-secret credential files.** First secret signs, all secrets
verify. Required for any rotation that does not stop admission, and for staging
a force-join between clusters with different secrets.

**Cluster UUID binding.** Include the destination UUID in the MAC input so that
a proof is valid only against the cluster it was made for. This restores the
property that most of this document was originally written around, and it
removes secret reuse across clusters as a cross-authorization hazard.

**Nonce and replay cache.** The timestamp bounds replay to
`auth.intra_cluster.nonce_window`; it does not prevent it. Add a verifier-chosen
nonce where the round trip allows it, plus a short-lived seen-nonce cache.

**Administrative join.** Authenticate the candidate node and the destination
primary to each other, in addition to the administrative authorization that
already gates the operation.

**Force-join.** Authenticate destination metadata before a source node applies
it, and preflight every source node's credential during the prepare phase, so
that a missing credential is detected before local cluster map or configuration
changes.

### Node Admission References

For related security boundaries, see [Authentication and Authorization](#ii-client-authentication-and-authorization).
For node lifecycle operations, see [Node Lifecycle](/docs/lifecycle_node.md).

## IV. AuthN service

- [Key Features](#key-features)
- [Typical Workflow](#typical-workflow)
- [Protocols](#protocols)
- [Getting Started](#getting-started)
- [RSA Signing](#rsa-signing)
- [OIDC Issuer](#oidc-issuer)
- [HMAC Deployment Example](#hmac-deployment-example)
- [Environment Configuration](#environment-configuration)
- [AuthN Configuration and Log](#authn-configuration-and-log)
- [How to Enable AuthN Server After Deployment](#how-to-enable-authn-server-after-deployment)
- [REST API](#rest-api)

The AIStore Authentication Server (AuthN) provides secure access to AIStore by leveraging [JSON Web Tokens (JWT)](https://datatracker.ietf.org/doc/html/rfc7519).

>  **NOTE**: AuthN is under development and has NOT gone through a complete security audit.
Please review your deployment carefully and follow [our security policy](https://github.com/NVIDIA/aistore/blob/main/SECURITY.md) to report any issues.

> **COMPATIBILITY**: Tokens issued with only the 'username' and 'expires' claims (deprecated in v4.2) will no longer pass AIS authentication in v4.3.
> New tokens will use 'sub' and 'exp' claims in place of 'username' and 'expires', respectively.

For more details:
- [Introduction to JWT](https://jwt.io/introduction/)
- [Go implementation of JSON Web Tokens](https://github.com/golang-jwt/jwt) used for AuthN.

### Key Features
- **Standalone Server**: AuthN operates *independently*, managing users and tokens separately from the AIStore cluster.
- **Secure Tokens**: AuthN supports two methods for signing issued JWTs:
  - RSA asymmetric key pairs with RS256 (Recommended)
  - HMAC symmetric key signing with HS256
- **Client Workflow**: If AuthN is enabled on a cluster, users must log in to receive a token from AuthN. This token must be included in subsequent HTTP requests to the AIS cluster. Requests without a valid token are rejected by AuthN-enabled AIS clusters.
- **OIDC Issuer Compliance**: When configured with RSA signing, AuthN implements a small subset of the OIDC spec with the capability to serve as a discoverable JWKS provider. See [OIDC Issuer](#oidc-issuer) below.

### Typical Workflow

![AuthN workflow](images/auth/authn_flow.png)

1. **User logs in**: The client sends login credentials to AuthN.
2. **Token Issuance**: AuthN issues a token to the client.
3. **Authenticated Requests**: The client includes the token in the request headers (`Authorization: Bearer <token>`) for subsequent API requests to the AIStore cluster.
4. **API Response**: The cluster processes the request and responds.

### Protocols
AuthN supports both HTTP and HTTPS protocols.
By default, AuthN starts as an HTTP server listening on port `52001`.
For HTTPS, ensure the configuration file options `server_crt` and `server_key` are correctly set to the TLS certificate and key paths.

AuthN generates tokens that are *self-sufficient*, meaning a proxy does not need to contact AuthN to check permissions.
AIStore clusters should be registered with the AuthN server.
This allows AuthN to broadcast revoked tokens to all registered clusters for immediate access restriction.

### Getting Started

In this section, we use AIStore [local playground](/docs/getting_started.md#local-playground).
This is done for demonstration purposes, as it's easy to use and reproduce.

If you already have an AIS cluster deployed and just want to add AuthN to it for authentication and access control, follow [these instructions](#how-to-enable-authn-server-after-deployment).

> **Note:** When deploying AIStore with AuthN, an `admin` user is created by default with `admin` privileges.
>
> The default password for the `admin` user **must** be set with the environment variable `AIS_AUTHN_SU_PASS`.
>
> For the list of environment variables, refer to the [Environment Configuration](#environment-configuration) section below.


Follow these steps to deploy a new local AIS cluster with AuthN enabled and RSA signing:

1. Optionally, shut down and clean up any existing [local playground](/docs/getting_started.md#local-playground) deployments and rebuild AIS CLI:
    ```sh
    make kill clean cli
    ```

2. Build AuthN and deploy an AuthN server. The following example exports the required admin password. Then it runs AuthN with an auto-generated local config at `$HOME/.config/ais/authn` (see the [deployment script](https://github.com/NVIDIA/aistore/blob/main/deploy/dev/local/authn_deploy.sh)). See [key passphrase](#private-key-passphrase) to optionally protect the private key on disk.

    ```sh
    export AIS_AUTHN_SU_PASS="adminpass"
    make authn-deploy
    ```

3. Fetch the public key from the AuthN service and export it for the AIS cluster to use:

    ```sh
    export AIS_AUTHN_PUBLIC_KEY="$(ais auth show public-key)"
    ```

4. Deploy the cluster with AuthN validation enabled:
    ```sh
    AIS_AUTHN_ENABLED=true make deploy
    ```

This will start up an AIStore cluster that trusts JWTs issued by the AuthN server.
Client token validation and intra-cluster request signing are independent; configure
both perimeters as described in [chapter I](#i-security-model-and-boundaries).

#### Initial Setup and Authentication

After deploying the cluster, you won't be able to access it without authentication:

```sh
ais show cluster
Error: token required
(Hint: log in with AuthN (i.e. 'ais auth login USER_NAME -p USER_PASS') or provide a JWT using 'AIS_AUTHN_TOKEN' or 'AIS_AUTHN_TOKEN_FILE')
```

1. **Log in as Admin**:
    ```sh
    ais auth login admin -p $AIS_AUTHN_SU_PASS
    Logged in (/root/.config/ais/cli/auth.token)
    ```

2. **View Registered Clusters**:
    ```sh
    ais auth show cluster
    CLUSTER ID  ALIAS   URLs
    ```

3. **Add Your Cluster**:
    ```sh
    ais auth add cluster mycluster $AIS_ENDPOINT
    ```

4. **Confirm Cluster Registration**:
    ```sh
    ais auth show cluster
    CLUSTER ID  ALIAS       URLs
    eTdL4YGHN   mycluster   http://localhost:8080
    ```

#### Default Roles and Permissions

AuthN automatically deploys with a superuser role `Admin` and a user account `admin` with that role assigned.
Only users with the `Admin` role can manage AuthN.
Admins have superuser permissions and can assume all other roles in the cluster.

When a cluster is registered, AuthN creates a set of default roles for that cluster:

```sh
ais auth show role
ROLE                          DESCRIPTION
Admin                         AuthN administrator
BucketOwner-mycluster         Full access to buckets in eTdL4YGHN[mycluster]
ClusterOwner-mycluster        Admin access to eTdL4YGHN[mycluster]
Guest-mycluster               Read-only access to buckets in eTdL4YGHN[mycluster]
```

#### Enable CLI Auto-Completion

Ensure that you have auto-completions enabled for the AIS CLI:
```sh
make cli-autocompletions
```

You can use `<TAB-TAB>` to view a list of possible options:
```sh
$ ais auth add role role_name <TAB-TAB>
ro               GET              DESTROY-BUCKET   PATCH            PROMOTE          APPEND           SET-BUCKET-ACL
rw               HEAD-OBJECT      MOVE-BUCKET      PUT              HEAD-BUCKET      MOVE-OBJECT      LIST-BUCKETS
su               LIST-OBJECTS     ADMIN            DELETE-OBJECT    CREATE-BUCKET    UPDATE-OBJECT    SHOW-CLUSTER
```

#### Example Workflow

1. **Create a Bucket and Add an Object**:
    ```sh
    ais bucket create ais://nnn
    "ais://nnn" created
    ais put README.md ais://nnn
    PUT "README.md" => ais://nnn/README.md
    ```

2. **Create a Role and User**:
    - Create a role that can only list buckets and objects:
        ```sh
        ais auth add role list-perm --cluster mycluster --desc "Users with this role can only list buckets and objects" LIST-OBJECTS LIST-BUCKETS
        ```
        > For a comprehensive list of permissions, see the [Permissions section](#permissions) in chapter II.
    - Add a user named `alice` with this role:
        ```sh
        ais auth add user alice -p 12345 list-perm
        ```

3. **Log in as the New User and Save the Token**:
    ```sh
    ais auth login alice -p 12345 -f /tmp/alice.token
    Logged in (/tmp/alice.token)
    ```

4. **Perform Operations with Limited Permissions**:
    - List buckets and objects:
        ```sh
        AIS_AUTHN_TOKEN_FILE=/tmp/alice.token ais ls
        AIS_AUTHN_TOKEN_FILE=/tmp/alice.token ais ls ais://nnn
        ```
    - Attempt restricted actions (which will fail due to permissions):
        ```sh
        AIS_AUTHN_TOKEN_FILE=/tmp/alice.token ais get ais://nnn/README.md -
        Error: http error code 'Forbidden', bucket "ais://nnn"
        ```

Further references:

* See [CLI auth subcommand](/docs/cli/auth.md) for all supported command line options and usage examples.

### RSA Signing

The recommended and default signing method for AuthN-issued JWTs is RS256.
This is an asymmetric signing system; the private key is managed solely by AuthN and never shared, while the public key is freely distributed.

The public key can be easily accessed in PEM format by simply running `ais auth show public-key`.
See [AIS token validation](#static-credentials) for info on configuring this for AIStore.

For dynamic public key lookup, see the [OIDC issuer](#oidc-issuer) section below.

#### Private Key Passphrase

For production use, we recommend storing the generated private key on encrypted storage, e.g. a K8s secret.
The location of generated RSA private keys can be set with `AIS_AUTHN_PRIVATE_KEY_FILE`.
Otherwise, it defaults to a location in the config directory.

If this is not available or if you want additional protection, you can also protect the private key with a passphrase.
Set `AIS_AUTHN_PRIVATE_KEY_PASS` to use a passphrase for encrypting the key.
Note that this passphrase cannot be changed without replacing the key on disk.

### OIDC Issuer

While AuthN does not implement the full OIDC spec, it provides basic [OIDC Discovery](https://openid.net/specs/openid-connect-discovery-1_0.html) and JWKS endpoints.
This allows an AIS cluster to trust tokens issued by AuthN without needing any static key details.

When configured with RSA signing, AuthN:
- Embeds a `kid` (key ID) header in every issued JWT
- Serves an OIDC discovery document at `/.well-known/openid-configuration`
- Serves the public key set at `/.well-known/jwks.json`
  - The JWKS endpoint returns a standard [JSON Web Key Set](https://datatracker.ietf.org/doc/html/rfc7517) containing the RSA public key(s).

The diagram below shows the authentication flow:

![OIDC Issuer flow](images/auth/OIDC_issuer.png)


For details on configuring AIStore for validation based on OIDC lookup, see [AIS token validation](#oidc-lookup).

#### External URL

AuthN must know its own externally reachable URL so that the OIDC discovery document and issued tokens contain the correct `issuer` value.
The `iss` claim in every token is set to this URL, and all endpoints in the discovery document are derived from it.

Set the external URL via the `AIS_AUTHN_EXTERNAL_URL` environment variable or the `net.external_url` field in `authn.json`:

```sh
export AIS_AUTHN_EXTERNAL_URL="https://authn.example.com:52001"
```

If not set, AuthN defaults to `http[s]://localhost:<port>` (with a warning logged).

> **NOTE**: In these examples we use `localhost` as the hostname for the AuthN service.
In a production deployment, this must be the hostname for the AuthN service accessible by AIStore.
This can be provided by a load balancer, Docker network, K8s service, etc.

The external URL value must match an entry in `auth.oidc.allowed_iss` on the AIS cluster for OIDC validation to succeed.

#### OIDC Deployment Example

Deploying with OIDC discovery simplifies the setup, but requires TLS for AuthN itself.

First, set up a self-signed certificate pair for `localhost` (see [Generating self-signed certificates](https.md#generating-self-signed-certificates) for a more complete example):

```shell
openssl req -x509 -newkey rsa:2048 -keyout server.key -out server.crt -days 365 -nodes \
  -subj '/CN=localhost' -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1'
```

Then deploy both AuthN and AIStore locally with AuthN provisioned as a trusted OIDC issuer:

```shell
AIS_AUTHN_SU_PASS="adminpass" \
AIS_AUTHN_USE_HTTPS=true \
AIS_SERVER_CRT=server.crt \
AIS_SERVER_KEY=server.key \
AIS_USE_HTTPS=true \
AIS_SKIP_VERIFY_CRT=true \
AIS_AUTHN_ALLOWED_ISS="https://localhost:52001" \
AIS_AUTHN_ENABLED=true \
AIS_AUTHN_DEPLOY=true \
make deploy
```

AIStore deploys before AuthN in this mode, so you can safely ignore warnings about key pre-caching failing.
Once deployment is complete, AIStore will fetch the JWKS from AuthN as needed on the first validation.

> **Note:** In this local deployment, both AuthN and the AIS cluster share the same TLS certificate (`AIS_SERVER_CRT`/`AIS_SERVER_KEY`).
> `AIS_SKIP_VERIFY_CRT=true` is set to accommodate the self-signed certificate.
> For production deployments, configure `auth.oidc.issuer_ca_bundle` instead of skipping verification.

After deployment, configure the CLI to accept the self-signed certificate and set the HTTPS endpoint:

```sh
ais config cli set cluster.skip_verify_crt true
export AIS_ENDPOINT=https://localhost:8080
export AIS_AUTHN_URL=https://localhost:52001
```

From here, follow the same [Initial Setup and Authentication](#initial-setup-and-authentication) steps to log in, register the cluster, and create roles and users.

### HMAC Deployment Example

If asymmetric keys are not a requirement for your deployment, AuthN can still be used for basic access control with a single static HMAC secret used for both signing and validation.

Set `AIS_AUTHN_SECRET_KEY` to configure this for both AuthN signing and AIStore validation.

```sh
AIS_AUTHN_ENABLED=true \
AIS_AUTHN_DEPLOY=true \
AIS_AUTHN_SU_PASS="password" \
AIS_AUTHN_SECRET_KEY="keyForSigningTokens" \
make deploy
```

> **Note:** The secret key used to validate tokens cannot be changed without restarting the cluster.

### Environment Configuration

For variables used for AIStore token validation, see [environment-vars.md](./environment-vars.md#authn).

Environment variables used by the AuthN server:

| Variable                     | Default Value               | Description                                                                                                                                                           |
|------------------------------|-----------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `AIS_AUTHN_CONF_DIR`         | `""` -- CLI option          | Set the directory used for AuthN config. Overrides the CLI `config` option.                                                                                           |
| `AIS_AUTHN_LOG_DIR`          | `AIS_AUTHN_CONF_DIR/logs/`  | Override for log directory set in config                                                                                                                              |
| `AIS_AUTHN_LOG_LEVEL`        | `3`                         | Log level, currently only parsed once on config generation and only referenced from config. Supported levels include: 3 (default), 4 (verbose), and 5 (super-verbose) |
| `AIS_AUTHN_PORT`             | `52001`                     | Port on which AuthN listens for requests                                                                                                                              |
| `AIS_AUTHN_TTL`              | `24h`                       | Token expiration time. Can be set to `0` for no expiration                                                                                                            |
| `AIS_AUTHN_USE_HTTPS`        | `false`                     | Enable HTTPS for AuthN server. If `true`, requires `AIS_SERVER_CRT` and `AIS_SERVER_KEY` to be set                                                                    |
| `AIS_AUTHN_SKIP_VERIFY_CRT`  | `false`                     | Disable certificate verification for outbound AuthN-to-AIS HTTPS requests (not recommended for production)                                                           |
| `AIS_SERVER_CRT`             | `""`                        | TLS certificate. Required when `AIS_AUTHN_USE_HTTPS` is `true`                                                                                                        |
| `AIS_SERVER_KEY`             | `""`                        | Private key for the TLS certificate (above).                                                                                                                          |
| `AIS_AUTHN_SU_NAME`          | `admin`                     | Superuser (admin) name for AuthN                                                                                                                                      |
| `AIS_AUTHN_SU_PASS`          | None -- required            | Superuser (admin) password for AuthN                                                                                                                                  |
| `AIS_AUTHN_SECRET_KEY`       | `""`                        | HMAC secret key used to sign tokens.                                                                                                                                  |
| `AIS_AUTHN_PRIVATE_KEY_FILE` | `""`                        | RSA private key file path (AuthN server)                                                                                                                              |
| `AIS_AUTHN_PRIVATE_KEY_PASS` | `""`                        | RSA private key passphrase (AuthN server, optional)                                                                                                                   |
| `AIS_AUTHN_EXTERNAL_URL`     | `http[s]://localhost:52001` | URL for AIS clusters to use when validating AuthN as allowed issuer. See [External URL](#external-url) section                                                        |

All variables can be set at AIStore cluster deployment and will override values in the config.
* More info on env vars: [api/env/authn.go](https://github.com/NVIDIA/aistore/blob/main/api/env/authn.go)

Separately, configure the following AuthN environment variables for client access:

| Name                   | Description                                                                                     |
|------------------------|-------------------------------------------------------------------------------------------------|
| `AIS_AUTHN_URL`        | Used by [CLI](/docs/cli/auth.md) to configure and query the authentication server (AuthN).      |
| `AIS_AUTHN_TOKEN_FILE` | Token file pathname; can be used to override the default `$HOME/.config/ais/cli/<fname.Token>`. |
| `AIS_AUTHN_TOKEN`      | The JWT string itself (excluding the file and JSON) -- replaces need for a token file.          |

### AuthN Configuration and Log

| File                 | Location                         |
|----------------------|----------------------------------|
| Server configuration | `$AIS_AUTHN_CONF_DIR/authn.json` |
| User database        | `$AIS_AUTHN_CONF_DIR/authn.db`   |
| Log directory        | `$AIS_LOG_DIR/authn/log/`        |

> **Note:** When AuthN is running, execute `ais auth show config` to find out the current location of all AuthN files.

### How to Enable AuthN Server After Deployment

By default, the AIStore deployment does not launch the AuthN server. To start the AuthN server manually, follow these steps:

1. **Build AuthN:**
    ```sh
    make authn
    ```

2. **Create a Configuration File:**
    - Reference [deploy/dev/local/authn_config.sh](https://github.com/NVIDIA/aistore/blob/main/deploy/dev/local/authn_config.sh) for current config generation.
    - You will need a configuration file similar to the following:
    ```json
    {
        "log": {
            "dir": "/tmp/ais/authn/log",
            "level": "3"
        },
        "net": {
            "http": {
                "port": 52001,
                "use_https": false,
                "server_crt": "",
                "server_key": ""
            }
        },
        "auth": {
            "expiration_time": "24h"
        },
        "timeout": {
            "default_timeout": "30s"
        }
    }
    ```

3. **Start the AuthN Server:**
    Start the AuthN server in a new terminal or screen session. Ensure that `authn.json` exists in the configuration directory.
    ```sh
    authn -config=<authn_config_dir>
    ```

4. **Configure AIStore Cluster to Enable Token-Based Access:**
    ```sh
    ais config cluster auth.client_auth_required true
    ```

5. **Verify Access:**
    Now, you cannot access the cluster without a token:
    ```sh
    ais ls
    Error: token required
    (Hint: log in with AuthN (i.e. 'ais auth login USER_NAME -p USER_PASS') or provide a JWT using 'AIS_AUTHN_TOKEN' or 'AIS_AUTHN_TOKEN_FILE')
    ```

6. **Log in as Admin:**
    To continue operations, log in as the admin user:
    ```sh
    ais auth login admin -p admin
    Logged in (/root/.config/ais/cli/auth.token)
    ```

7. **Register the Cluster with AuthN:**
    Register the AIStore cluster with AuthN to receive AuthN messages (e.g., revoked token list):
    ```sh
    ais auth add cluster mycluster $AIS_ENDPOINT
    ```

8. **Proceed with Cluster Operations:**
    After registering, you can proceed using your cluster with admin privileges. You can add users, set up roles, etc.

> **Note:** This example assumes that AuthN is running on the same host as the AIS cluster. If AuthN is running on a different host, you will need to specify the `AIS_AUTHN_URL` variable. For example, use `AIS_AUTHN_URL=http://10.10.1.190:52001 ais auth COMMAND`.

### REST API

#### Notation

In this section:

> `AUTHSRV` - denotes a (hostname:port) address of a deployed AuthN server (default: http://localhost:52001)

#### AuthN API Authorization

Every request to AuthN (except login) must contain an authentication token in the header:

```
Authorization: Bearer <token-issued-by-AuthN-after-login>
```

For curl, pass it as an argument: `-H 'Authorization: Bearer token'`.

#### Tokens

See the [token requirements](#token-requirements) for JWT claim requirements.
In addition to meeting these requirements, tokens must also not be in the cluster's revoked token collection.

##### Revoked Tokens

AuthN ensures that all AIS gateways (proxies) are updated with each revoked token.
When AuthN registers a new cluster, it sends the cluster the entire list of revoked tokens.
Periodically, AuthN will clean up the list and remove expired and invalid tokens.

The example workflow below demonstrates the revocation process:

- An AuthN server is deployed alongside two clusters
- `AIS Cluster 1` is registered with AuthN
- When a user revokes a token from AuthN, it is synced with all registered clusters
- `AIS Cluster 1` now rejects the previously valid token
- `AIS Cluster 2` is not registered, so does not receive any revoked token list
- Requests with the revoked token to `AIS Cluster 2` will still succeed

![Revoke token workflow](images/auth/token_revoke.png)

##### Expired Tokens

Generating a token for data access requires users to log in with a username and password.
By default, the token expiration time is set to 24 hours.
Modify `expiration_time` in the configuration file to change the default expiration time.

The maximum allowed token lifetime for a user to request can be configured with `auth.max_token_age` in the configuration file.
By default, this is set to 90 days and will disallow infinite tokens.

To issue a single token with a custom expiration time, pass an optional expiration duration in the request:

```sh
ais auth login -p password username -e 5h
```

Pass a zero value with `-e 0` to generate a token with the maximum allowed token lifetime, as configured by `auth.max_token_age`.

AuthN returns the generated token as JSON. Example: `{"token": "issued_token"}`.
The revoke token API shown below will forcefully invalidate a token before it expires.

| Operation                            | HTTP Action                  | Example                                                                                                 |
|--------------------------------------|------------------------------|---------------------------------------------------------------------------------------------------------|
| Generate a token for a user (Log in) | POST /v1/users/\<user-name\> | `curl -X POST $AUTHSRV/v1/users/<user-name> -d '{"password":"<password>"}'`                             |
| Revoke a token                       | DELETE /v1/tokens            | `curl -X DELETE $AUTHSRV/v1/tokens -d '{"token":"<issued_token>"}' -H 'Content-Type: application/json'` |

#### Clusters

When a cluster is registered, an arbitrary alias can be assigned to the cluster.
The CLI supports both the cluster's ID and the cluster's alias in commands.
The alias is used to create default roles for a newly registered cluster.
If a cluster does not have an alias, the role names contain the cluster ID.

| Operation                         | HTTP Action                        | Example                                                                                                                                                                                                      |
|-----------------------------------|------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Get a list of registered clusters | GET /v1/clusters                   | `curl -X GET $AUTHSRV/v1/clusters`                                                                                                                                                                           |
| Get a registered cluster's info   | GET /v1/clusters/cluster-id        | `curl -X GET $AUTHSRV/v1/clusters/cluster-id`                                                                                                                                                                |
| Register a cluster                | POST /v1/clusters                  | `curl -X POST $AUTHSRV/v1/clusters -d '{"id": "<cluster-id>", "alias": "<cluster-alias>", "urls": ["<http://host:port>"]}' -H 'Content-Type: application/json' -H 'Authorization: Bearer <token>'`           |
| Update a registered cluster       | PUT /v1/clusters/\<cluster-id\>    | `curl -X PUT $AUTHSRV/v1/clusters/<cluster-id> -d '{"id": "<cluster-id>", "alias": "<cluster-alias>", "urls": ["http://host:port"]}' -H 'Content-Type: application/json' -H 'Authorization: Bearer <token>'` |
| Delete a registered cluster       | DELETE /v1/clusters/\<cluster-id\> | `curl -X DELETE $AUTHSRV/v1/clusters/<cluster-id> -H 'Authorization: Bearer <token>'`                                                                                                                        |

#### Roles

| Operation               | HTTP Action                    | Example                                                                                                                                                                                                                                                                                                                                                                                              |
|-------------------------|--------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Get a list of roles     | GET  /v1/roles                 | `curl -X GET $AUTHSRV/v1/roles`                                                                                                                                                                                                                                                                                                                                                                      |
| Get a role              | GET  /v1/roles/\<role-name\>   | `curl -X GET $AUTHSRV/v1/roles/<role-name>`                                                                                                                                                                                                                                                                                                                                                          |
| Create a new role       | POST /v1/roles/                | `curl -X POST $AUTHSRV/v1/roles/ -d '{"name":"<role-name>","desc":"<role-desc>","clusters":[{"id":"<cluster-id>","perm":"<permission-number>"}],"buckets":[{"bck":{"name":"<bck-name>","provider":"<bck-provider>","namespace":{"uuid":"<namespace-id>","name":""}},"perm":"<permission-number>"}],"admin":false}' -H 'Content-Type: application/json' -H 'Authorization: Bearer <token>'`           |
| Update an existing role | PUT /v1/roles/\<role-name\>    | `curl -X PUT $AUTHSRV/v1/roles/<role-name> -d '{"name":"<role-name>","desc":"<role-desc>","clusters":[{"id":"<cluster-id>","perm":"<permission-number>"}],"buckets":[{"bck":{"name":"<bck-name>","provider":"<bck-provider>","namespace":{"uuid":"<namespace-id>","name":""}},"perm":"<permission-number>"}],"admin":false}' -H 'Content-Type: application/json' -H 'Authorization: Bearer <token>'` |
| Delete a role           | DELETE /v1/roles/\<role-name\> | `curl -X DELETE $AUTHSRV/v1/roles/<role-name> -H 'Content-Type: application/json' -H 'Authorization: Bearer <token>'`                                                                                                                                                                                                                                                                                |

#### Users

| Operation               | HTTP Action                  | Example                                                                                                                                                    |
|-------------------------|------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Get a list of users     | GET /v1/users                | `curl -X GET $AUTHSRV/v1/users -H 'Authorization: Bearer <token>'`                                                                                         |
| Get a user              | GET /v1/users/\<user-id\>    | `curl -X GET $AUTHSRV/v1/users/<user-id> -H 'Authorization: Bearer <token>'`                                                                               |
| Add a user              | POST /v1/users               | `curl -X POST $AUTHSRV/v1/users -d '{"id": "<user-id>", "password": "<password>", "roles": "[{<role-json>}]"' -H 'Authorization: Bearer <token>'`          |
| Update an existing user | PUT /v1/users/\<user-id\>    | `curl -X PUT $AUTHSRV/v1/users/<user-id> -d '{"id": "<user-id>", "password": "<password>", "roles": "[{<role-json>}]"' -H 'Authorization: Bearer <token>'` |
| Delete a user           | DELETE /v1/users/\<user-id\> | `curl -X DELETE $AUTHSRV/v1/users/<user-id>  -H 'Authorization: Bearer <token>'`                                                                           |

> Note: A user can update their own password without admin privileges by issuing `PUT /v1/users/<user-id>` with only the `password` field set, authorized with their own token. A user can also retrieve their own user info via `GET /v1/users/<user-id>` using their own token.

#### AuthN Configuration API

| Operation                  | HTTP Action    | Example                                                                                                                                                                                                                                                                                                         |
|----------------------------|----------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Get AuthN configuration    | GET /v1/daemon | `curl -X GET $AUTHSRV/v1/daemon -H 'Authorization: Bearer <token>'`                                                                                                                                                                                                                                             |
| Update AuthN configuration | PUT /v1/daemon | `curl -X PUT $AUTHSRV/v1/daemon -d '{"log":{"dir":"<log-dir>","level":"<log-level>"},"net":{"http":{"port":<port>,"use_https":false,"server_crt":"","server_key":""}},"auth":{"secret":"aBitLongSecretKey","expiration_time":"24h0m"},"timeout":{"default_timeout":"30s"}}' -H 'Authorization: Bearer <token>'` |
