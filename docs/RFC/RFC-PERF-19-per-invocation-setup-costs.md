# RFC PERF-19: Per-invocation setup in connectors, plugins, and worker brokering

**Status:** Proposed 2026-12-05. WP3 and the WP6 redaction item were measured on 2026-12-06
([record](../analysis/measurements/2026-12-06-perf-19-wp3-wp6-microbenchmarks.md)): the decision table
digest costs 12.9 ms per call at 10,000 rules; the owner decided WP3 the same day (keep per-call
verification and raise the parsed-asset cache from 8 to 32 entries), and that change is implemented;
redaction is not material with default names, so it is closed without a change. WP1's linker (0.9 µs) and WP5's
selection step (15 µs at 256 workers) were measured the same day
([record](../analysis/measurements/2026-12-06-perf-19-wp1-wp5-linker-and-broker-select.md)) and are not
material. WP2 (CPU part), WP4, and the remaining WP6 items were measured as well
([record](../analysis/measurements/2026-12-06-perf-19-wp2-wp4-wp6-remaining.md)) and are not material.
The WP2 remote secret backend was measured on 2026-12-13
([record](../analysis/measurements/2026-12-13-perf-19-wp2-remote-secret-resolution.md)): a warm Vault
resolution costs 174 to 179 µs at p50, but connectors read secrets through the synchronous
`SecretHandleResolver`, which is preloaded in process and filled once per invocation out of process,
so no remote round trip reaches the per-query path and WP2 adds no cache. No work package remains
open. Every WP is gated on its own
microbenchmark: none of these paths dominates the B39 release cell, where a decision table call
took 0.71 ms at p50 and a validation call 0.03 ms against about 94 ms of HTTP at the time of
measurement. They can dominate other workloads: large tables, Wasm-heavy policies, SQL-heavy
workflows, or many remote workers.

**Priority:** **P2, gated.**

**Owners:** `plugins/host` (Wasm component host), `connectors/sql/provider`,
`connectors/decision-table`, `connectors/data-validation`, `transport/src/engine_service/engine_worker`
(broker), `engine/expressions/src/plan` (plan cache), `engine/runtime/src/policy` (redaction). Each
WP is reviewed by its owner.

**Source analysis:** [Performance limits on the path to release](../analysis/release-performance-bottlenecks.md)
("Costs outside the single-origin Rust test").

**Code baseline:** `60e4a581` (2026-12-05). Recheck symbols before implementation.

**Dependencies:** [PERF-06](RFC-PERF-06-plugins-connectors-and-payload-buffers.md), whose decided
exclusions 2 (Wasm component LRU) and 5 (decision table digest verification) this RFC respects;
[PERF-04](RFC-PERF-04-worker-and-per-attempt-paths.md) and its B18 `broker_select` lane;
[PERF-00](RFC-PERF-00-measurement-baseline.md) lanes; [feature 24](../features/24-versioning-compatibility-and-contracts.md)
for any change to `ResourceResolver` or a connector contract; the connector inventory and fiches for
any connector change.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), PERF-06, and the owning connector's README. Each WP is
independent: measure it, change it only if the measurement shows a material share in a stated
workload, and keep outputs, errors, limits, isolation, and secret handling identical.

## Summary

Several operators repeat setup work on every invocation that depends only on configuration or on an
immutable artifact: building a Wasm linker, resolving a database secret and parsing a DSN, hashing a
decision table asset, fingerprinting a schema, and re-encoding a worker task. Each is small in B39
but proportional to invocations, so it scales with nodes × executions.

## Evidence (verified in source, 2026-12-05)

- **Wasm.** `ComponentHost::new_with_policy_and_bindings` builds its `Config` without a pooling
  allocation strategy. On every execution, `execute_inner`
  ([`plugins/host/src/plugin_host/wasm.rs`](../../hosting/src/plugin_host/wasm.rs)) creates a
  `Store`, sets fuel and the epoch deadline, creates a `Linker`, calls
  `bindings::Extension::add_to_linker`, and calls `instantiate_async`. Compiled components are cached.
- **SQL.** On every query, `PostgresProvider::invoke_request`
  ([`connectors/sql/provider/src/postgres.rs`](../../connectors/sql/provider/src/postgres.rs)) and
  its MySQL equivalent ([`mysql.rs`](../../connectors/sql/provider/src/mysql.rs)) parse the database
  configuration and `SecretHandle`, resolve the secret, compute `sha256_hex` of the DSN, parse
  connection options, and snapshot egress to build a `PoolKey`, before `pools.get_or_create`.
- **Decision table.** `DecisionTableHandler::invoke`
  ([`connectors/decision-table/src/provider.rs`](../../connectors/decision-table/src/provider.rs))
  resolves the asset through `ResourceResolver::resolve`, which returns an owned `Value`
  ([`plugins/api/src/api/neutral/invocation.rs`](../../plugins/api/src/api/neutral/invocation.rs)),
  computes `canonical_request_digest` over it, and only then consults the 8-entry parsed-asset cache
  (`PARSED_ASSET_CACHE_CAPACITY`). PERF-06 kept the digest verification on every call as defense in
  depth.
- **Data validation.** `CompiledSchemaCache::compile`
  ([`connectors/data-validation/src/validation.rs`](../../connectors/data-validation/src/validation.rs))
  serializes the schema into a hashing writer on every call, then scans up to 128 entries under a
  mutex, comparing full schemas only when fingerprints match. The provider clones an inline schema
  before compiling.
- **Worker brokering.** `GraphNodeActivationBroker::activate_graph`
  ([`transport/src/engine_service/engine_worker/broker.rs`](../../hosting/src/transport_impl/engine_service/engine_worker/broker.rs))
  encodes the task with `serde_json::to_vec`, and `activate_once_with_intent` parses it back into a
  `Value`. Under the sessions lock it first collects every credit-stalled matching session, even
  when a worker is available, and then calls `select_worker_session`.
- **Expression plan cache.** `ExprPlanCache::get_or_compile`
  ([`engine/expressions/src/plan/cache.rs`](../../engine/core/src/expressions/plan/cache.rs)) allocates
  two `String`s for its key on every lookup, including hits, and compiles misses while holding its
  mutex.
- **Redaction lookup.** `is_sensitive_key`
  ([`engine/runtime/src/policy/redaction.rs`](../../engine/runtime/src/policy/redaction.rs)) falls
  back to a linear case-insensitive scan of the sensitive-name set for any key containing an
  uppercase ASCII byte, which includes every camelCase key.
- **HTTP metrics labels.** The HTTP provider builds the status class with `format!("{}xx", …)` and an
  owned binding label per request ([`connectors/http/provider/src/provider/mod.rs`](../../connectors/http/provider/src/provider/mod.rs)).

## Goals and non-goals

Goals:

- For each path, a measured warm per-invocation cost and, where material, a change that removes
  repeated setup.

Non-goals:

- Weakening isolation, secret rotation, digest verification, or limits.
- Caching cold paths that PERF-06 excluded.

## Decided design

### WP1. Wasm pre-linking

Measure warm execution of an identity component with `wasm_startup_benchmark`, split into linker
construction, instantiation, and the guest call. If linker construction and type checking are
material, build the `Linker` once per host and an `InstancePre` once per loaded component, and
instantiate from it per call. A new `Store` per call stays: it is the isolation, fuel, and limiter
boundary. Evaluate the pooling allocator separately, only if instantiation remains material, with
its memory reservation recorded. Tests: fuel, epoch deadline, memory limits, capability denial, and
guest failure behave as before.

### WP2. SQL pool lookup without per-query setup

Time a warm query with an in-memory and with a remote secret backend, split into setup and query.
If setup is material, cache the resolved `PoolKey` and connection options per binding and
configured DSN handle, and invalidate on secret generation change or TTL from the secrets port. If
the port cannot signal rotation, keep per-query resolution and record why. Egress authorization
stays per invocation. Tests: rotation produces a new pool, revoked secrets fail as before, and egress
denial is unchanged.

Closed, 2026-12-13, without a change. The CPU part of setup is 3.8 µs. A warm Vault resolution is
174 to 179 µs, but the SQL connector resolves through the synchronous `SecretHandleResolver`, which
the Host fills from preloaded values or an application-supplied resolver in process, and from a map
fetched once per invocation for an out-of-process plugin; no remote backend is called per query.
Caching the resolved `PoolKey` would save only the DSN parse. An application resolver that blocks on
a remote call per resolution would pay the round trip on every query; that resolver is outside the
Host.

### WP3. Decision table digest on large assets (owner decision)

Decision, 2026-12-06 (owner): keep per-call digest verification and raise the parsed-asset cache
capacity. Implemented: `PARSED_ASSET_CACHE_CAPACITY` in `connectors/decision-table/src/provider.rs`
rises from 8 to 32. Evidence: parsing costs 69 µs at 100 rules, 594 µs at 1,000, and 10.1 ms at
10,000 (738 KB; the clone of the payload is included), so a workload with more than eight distinct
pinned tables paid the parse on every call after eviction. The digest is unchanged and still costs
12.9 ms per call at 10,000 rules of the 1.7 MB measured shape; this option does not reduce it.
The Host now retains up to 32 parsed assets instead of 8; the retained size of a parsed 10,000-rule
table was not measured, so the added memory is unquantified. The 30 decision table
library tests pass, including the eviction test, which reads the constant.

Measure digest time separately from rule evaluation at 100 and 10,000 rules. If the digest is
material, two options exist, both requiring an owner decision because PERF-06 exclusion 5 chose
per-call verification:

- Keep per-call verification and raise the parsed-asset cache capacity, which removes only parsing.
- Change `ResourceResolver` to return a shared, already-verified handle with its digest (a plugin API
  contract change under feature 24), so the connector verifies the pinned digest against metadata
  without rehashing the content.

### WP4. Schema fingerprint and lookup

Only if a workload with many distinct schemas shows material validation setup: key the cache by
fingerprint in a map and avoid cloning the inline schema before lookup. Results and issues must stay
identical.

### WP5. Typed task to the broker and lazy stall scan

With the B18 `broker_select` lane at 1, 16, and 256 workers, measure encode/parse and the stall
scan. If material, pass the typed task alongside its bytes from `GraphNodeActivationBroker`, and
compute stalled sessions only when `select_worker_session` returns no worker. Credit-stall metrics,
tie order, and selection must not change.

### WP6. Small runtime lookups

Measure each with a focused microbenchmark; change only if material in a profile of a real
workload:

- Expression plan cache: look up with a borrowed key, and compile misses outside the mutex with
  per-key coalescing.
- Redaction: store sensitive names lowercased once in the compiled plan and check camelCase keys
  with one lowercase conversion instead of a linear scan. Redaction coverage must be identical on the
  existing redaction tests and a camelCase fixture.
- HTTP metrics: use static status-class labels.

## Validation

- Before and after microbenchmarks per WP on the same host and build flags.
- Each owner's crate tests, `./scripts/check.sh affected` for the changed packages, and the full check
  before closing. WP3's contract option adds the `api` and `contracts` suites.
- Connector inventory and fiche updates for any connector change.

## Compatibility and performance impact

WP1, WP2, WP4, WP5, and WP6 are internal. WP3's second option changes a plugin API trait.

## Risks and mitigations

- **Stale secrets (WP2).** Invalidation follows the secrets port; without a rotation signal there is
  no cache.
- **Shared Wasm state (WP1).** Only the linker and pre-instantiation are shared; stores are never
  reused.

## Rollback

Revert per WP.

## References

- [Release performance analysis](../analysis/release-performance-bottlenecks.md)
- [PERF-06](RFC-PERF-06-plugins-connectors-and-payload-buffers.md)
