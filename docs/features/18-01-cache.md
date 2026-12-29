<a id="conector-cache"></a>
# Cache connector

<a id="resumen"></a>
## Summary

`flektor-cache` is an official connector. It exposes `FLEKTOR.CACHE:OPERATION` and supports
`get`, `set`, `delete`, `exists`, `get_or_set`, atomic counters, conditional writes, batches, TTL
inspection and renewal, namespace invalidation, `cache_aside`, and content `cache` mode. It is private and
delegates KV operations to the host-injected `flektor.cache.operation.v1` capability. The Rust SDK
has an opt-in `cache-redis` feature that composes a first-party Redis implementation. Its capability
requirement uses the cache-specific versioned request and response schema digests. The connector
is operational when that provider is selected; deployments using the default route supply the
`flektor.cache.operation.v1` capability from their Host.

The cache capability declares `awaitsExternal` because provider calls wait on Redis. The worker
releases its executor slot during that call while retaining the activation's cancellation,
deadline, and fencing state.

This connector is the explicit workflow route for cache operations. Node result reuse is a separate
runtime policy at `nodes[].policies.cache`: it stores a successful node output under a scoped,
canonical key and journals hits for replay. It does not invoke `FLEKTOR.CACHE:OPERATION` and does not
replace workflows that need conditional writes, counters, batches, or namespace invalidation. The
policy uses the Host `CacheProvider`; stateless Hosts default to a per-process volatile provider,
while Redis-backed Hosts can share entries across processes.

<a id="ejemplo-de-uso"></a>
## Usage example

Example: read a key with `get` and a bounded TTL (the Host injects `flektor.cache.operation.v1`).

```json
{
  "id": "readOrderCache",
  "operation": "FLEKTOR.CACHE:OPERATION",
  "input": {
    "operation": "get",
    "key": "orders:7",
    "ttlMs": 1000
  }
}
```

Evidence: `apps/playground/src/scenarios/level_07_connectors.rs` (`cache`).

`CacheConfig` validates operation, key, provider, value, TTL, codec, inputs, keys, and produce. The
`cache` mode requires inputs (`path` or bytes) and exactly one `produce` source: value, artifact, or
capability. `cache_aside` checks keys in order and returns `hit`, `key`, `source`, and `value`; the
producer is optional on hits, fallback promotion is explicit, and `onCacheError` distinguishes a
cache failure from a miss. TTL and visible atomicity remain the provider's responsibility.
The shared data-provider contract requires invocation identity for writes and classifies failures
with stable `DATA_*` codes. `get`, `set`, `delete`, and `exists` are declared safe for
identity-based retry; composite `get_or_set`, `cache_aside`, and `cache` operations are unsafe, so
workflow validation rejects automatic retries for them. Host diagnostics omit upstream key and
value text.

<a id="redis-provider"></a>
## Redis provider (opt-in)

Bindings default to a one-hour TTL, a 30-day maximum TTL, a 1 MiB stored-value limit, 32 in-flight
commands, a 3-second connection timeout, and a 2-second command timeout. The accepted maxima are
64 MiB per stored value, 256 in-flight commands, and 30 seconds per timeout. Non-positive requested
TTLs select the binding default; larger TTLs fail with `DATA_LIMIT_EXCEEDED`. Every write uses one
atomic `SET... PX`, and `get_or_set` uses a bounded Lua transaction for a single entry. This does
not make cache publication atomic across keys or with `ExecutionStore`.

`topology` accepts `standalone` (the default) or `cluster`. `urlHandle` is the first endpoint handle;
cluster bindings may add up to seven endpoint handles in `seedUrlHandles`, for eight seeds total.
Standalone bindings reject `seedUrlHandles`. Cluster mode requires database 0. The provider bounds
the discovered topology at 64 nodes, cluster retries and per-node connection attempts at three, and
rebuilds a cluster connection after 30 seconds so idle slot maps have a bounded age. The Redis
client also refreshes slots when it handles redirects or node failures.

Redis egress authorization uses the trusted policy snapshot for the invocation, including its
organization policy. Cluster authorization applies to every announced node. The Host allow-list must
cover every node hostname and port, and each node's resolved address is pinned for the invocation. A denied node
fails with `FLEKTOR.EGRESS.DENIED` without fallback. For `rediss://`, the configured CA and the
certificate names must validate the hostnames announced by the cluster.

Redis keys use `flektor:cache:v1:{binding}:`. Short user keys have a `key:` tag; keys over 512 bytes
are replaced by a SHA-256 path. The tag keeps a short key from aliasing the hash namespace. Each
value has an internal 52-byte versioned header containing codec flags, body length, and SHA-256
digest. The provider supports the connector's none/gzip, raw/base64, and none/data codec choices,
bounds encoding and decompression, and rejects corrupted entries as misses. It evicts a corrupt value
only if the stored bytes still match what it read, so a concurrent replacement is retained. Redis
reads use Lua to check `STRLEN` before `GET`, including distinguishing a missing key from an empty,
corrupt value. `redis_v1_envelope_header_layout_is_stable` verifies the persisted v1 header fields,
length, digest, and decoding.

<a id="limitaciones-y-fuentes"></a>
## Cache operations

The Redis provider adds these bounded operations through `flektor.cache.operation.v1`:

- `increment` and `decrement` apply a positive integer delta atomically. The counter is a decimal
  integer in a separate `counter:` key namespace, limited to the exact JSON integer range. Optional
  minimum and maximum bounds reject a change without updating the counter. A TTL is applied only
  when the counter is created. With an `effectKey`, retries deduplicate for 30 days.
- `set_if_absent` stores an enveloped value only when its key is missing. `compare_and_set` stores
  only when the supplied `sha256:<hex>` digest matches the current envelope body; an empty digest
  means the key must be absent. Both return whether the write won. These guarantees are per key.
- `mget`, `mset`, and `mdelete` accept at most 256 keys and return one result per input key, in input
  order. The provider groups commands by Redis Cluster slot and pipelines each group. Entries are
  independent; a corrupt, wrong-type, oversized, or failed entry does not invalidate other results.
  A batch defaults to an 8 MiB aggregate key/value bound, configurable up to 64 MiB. Every key also
  counts against the binding's `maxInFlight` limit.
- `ttl` returns whether the key exists, its remaining milliseconds when it expires, and whether it
  expires. `touch` extends the lifetime without rewriting the value and obeys the binding TTL limit.
- A configured namespace prefixes each key with the current generation. `invalidate_namespace`
  advances that generation without scanning Redis; old entries expire under their original TTL.
  Namespace names must be allow-listed in the Redis binding, with a maximum of 64 names. Generation
  keys do not expire: keeping them prevents an old generation from being reused while entries may
  still exist. The bound limits this persistent metadata to 64 small keys per binding.
- `cache_aside` can set `negativeCacheTtlMs` to cache a missing result and `staleForMs` to retain an
  expired value while one caller refreshes it. Each window is optional, positive, and bounded by the
  binding TTL limit. Freshness, negative markers, and refresh locks remain opt-in.

Reads (`get`, `exists`, `get_counter`, `mget`, and `ttl`) and state-idempotent writes are declared
idempotent. `increment`, `decrement`, and `invalidate_namespace` use the invocation `effectKey` and
provider-side deduplication for 30 days. The provider records operation outcomes, conditional-write
conflicts, and batch sizes, labelled by binding and operation without exposing keys or values.

Existing non-namespaced v1 keys and the 52-byte `FLKCACHE` envelope are unchanged. Counters use a
separate key path; namespace generations are appended only when a namespace is requested.

<a id="limitaciones-y-fuentes"></a>
## Limitations and sources

The Redis implementation is opt-in and has no exactly-once guarantee. It supports standalone Redis
and Redis Cluster; it does not support Sentinel, replica reads, or Redis structures other than string
keys. The codec supports only none/gzip compression, raw/base64 encoding, and none/data envelopes.
The private neutral package
(`connectors/cache/Cargo.toml`) and its typed definition live in
`connectors/cache/src/{config,contract,definition,fingerprint}.rs`; the host-owned handler and its
tests live in `connectors/cache/provider/src/lib.rs`.

<a id="selección-y-metadata"></a>
## Selection and metadata

The connector validates its workflow input before crossing this host-owned boundary. Request and response examples are the linked JSON fixtures exercised by the Rust Host tests below.

**Host obligations.** See the [shared Host capability obligations](18-connectors.md#shared-host-capability-obligations) and the operation-specific limits below.

#### `flektor.cache.operation.v1`

- **Request:** operation-specific key or batch fields. Operations include ordinary key access, atomic counters, conditional writes, batches, lifetime operations, and namespace invalidation. Counter bounds, `expectedDigest`, namespace, negative-cache TTL, and stale window are optional where applicable.
- **Response:** operation-specific JSON result. Batch operations return a `results` array in input order; each entry carries `ok` and its operation result or stable error code.
- **Limits:** at most 256 batch keys; each user key is at most 65,536 bytes and batch input keys are at most 8 MiB. Redis bindings further cap batch bytes at 64 MiB, counter integers at the exact JSON integer range, TTL to 30 days, and namespace allow-lists to 64 names.
- **Errors:** `CAPABILITY_UNAVAILABLE`, `FLEKTOR.CACHE.WRITE_FAILED`, `FLEKTOR.CACHE.READ_FAILED`, and `FLEKTOR.CACHE.RESPONSE_INVALID` for malformed hit responses; host failures remain typed `OperatorError` values and must not disclose secret or payload contents.
- **Fixtures:** [request](../../connectors/cache/tests/fixtures/capability-cache-operation.request.json), [response](../../connectors/cache/tests/fixtures/capability-cache-operation.response.json).
- **Provider promotion tests:** [`connectors/cache/provider/tests/promotion.rs`](../../connectors/cache/provider/tests/promotion.rs).

## First-party release package

The private Cargo package `flektor-connector-cache-provider` builds `flektor-cache-sidecar` for the targets declared for this package in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `cache-redis`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.
