# RFC PERF-20: Tenant flow-control state without one shared record per organization

**Status:** WP2–WP4 implemented 2026-12-13. The compact-cell validation ran on 2026-12-15
([record](../analysis/measurements/2026-12-15-perf-20-validation-compact-cells.md)): no
`EXECUTION_CONFLICT` at 100/s and no regression at 50/s. The review of the shared-count quota path
is still open because no quota was measured. WP1 was measured on the volatile store on
2026-12-12 ([record](../analysis/measurements/2026-12-12-perf-20-wp1-tenant-record-contention.md))
and on PostgreSQL on 2026-12-13, with the candidate
([record](../analysis/measurements/2026-12-13-perf-20-wp2-split-tenant-layout.md)):

- On the volatile store the split layout exhausts no retries and writes about 250 bytes per update
  at any in-flight count. With 64 workers it runs about 17 times the baseline throughput at 1,000
  in flight and about 12 times at 10,000.
- On PostgreSQL, attempts per update at 64 workers fall from 25–30 to about 3.7. A few calls per
  64-worker cell still exhaust retries on shard collisions, and throughput still falls with
  in-flight executions, which points to PostgreSQL state-store cost (PERF-18).
- An uncontended update of an empty organization is slower: about 10 µs against 3.4 µs on the
  volatile store and 4.1 ms against 2.5 ms on PostgreSQL.

WP4 is implemented as a third option, migration on first access: the first update of an
organization moves its single-entry record into the split layout in one mutation and clears it.
Old and new Hosts must not update one organization concurrently; drain quota-limited organizations
before a rolling upgrade.

Throughput still falls with in-flight executions in the split layout although each update writes
about 250 bytes: the state store reads or copies the whole scope on every mutation. That cost is
outside this RFC and is addressed by [PERF-22](RFC-PERF-22-state-store-mutation-cost.md).

**Priority:** **P2.** The compact B39 cell passes the per-pod gate at 50/s, where this RFC removes no
measured cost. It matters above that rate, for organizations with many concurrent starts on one
Host or on several Hosts sharing one state store, and for the `EXECUTION_CONFLICT` errors that reach
clients as HTTP 400.

**Owners:** `engine/adapters/src/flow_control.rs` (`StateBackedFlowControlStore`), with review from
the `engine/ports` owner for `FlowControlStorePort` and from the Host Admin owner for
`GetTenantUsage`, quota configuration, and offboarding (`hosting/src/admin.rs`,
`hosting/src/admin/offboarding.rs`).

**Source analysis:** [Tenant record conflicts and the 120-node 30-minute cell](../analysis/measurements/2026-12-05-perf-12-tenant-record-conflicts-and-120n-gate.md);
[release performance analysis](../analysis/release-performance-bottlenecks.md), decision row 2.

**Code baseline:** `577228d1` (2026-12-06). Recheck symbols before implementation.

**Dependencies:** [feature 23](../features/23-security.md) (tenant quotas, `GetTenantUsage`,
offboarding), whose observable behavior must not change; [feature 24](../features/24-versioning-compatibility-and-contracts.md)
for persisted state; [PERF-12](RFC-PERF-12-large-workflow-commit-costs.md) and the B39 container
runner for the end-to-end gate; [PERF-18](RFC-PERF-18-postgresql-durable-commit-shape.md) for the
PostgreSQL state store's statement cost.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), feature 23's tenant quota and usage sections, and
`engine/adapters/src/flow_control.rs`. Quota decisions, usage totals, idempotent admission,
offboarding preconditions, and error codes must be identical before and after. Measure each WP
against the WP1 baseline on the same host, interleaving baseline and candidate cells.

## Summary

Every execution start and every terminal transition of an organization reads, changes, and
compare-and-sets one state entry, the tenant record. The record holds the quota limits, a map of
every in-flight execution, a map of in-flight extension activations, the current starts-per-minute
window, and up to 744 hourly usage buckets. Updates serialize on its revision, and each attempt
decodes and re-encodes the whole record, so concurrent starts collide and the cost of an update grows
with the number of in-flight executions. A backoff added on 2026-12-05 reduced exhausted retries
from 7–11 to 0–1 per 10-minute cell at the compact 100/s target but cannot remove them. This RFC
splits the record so that starts and terminals of different executions touch different keys unless
a quota that needs a shared count is configured.

## Evidence (verified in source, 2026-12-06)

- **One key per organization.** `tenant_state_scope` and `tenant_state_key` map an organization to a
  single entry in namespace `flektor.flow_control`, environment `__tenant_quotas`.
  `update_tenant_record` loads it, applies a closure, and writes it with `expected_revision`; on a
  conflict it retries, up to `MAX_CAS_ATTEMPTS = 16`, then returns `CoreError::ExecutionConflict`.
- **Written whether or not quotas exist.** `admit_tenant_execution`
  ([receipt](../../engine/runtime/src/engine/lifecycle/start/receipt.rs)) and
  `release_tenant_execution` ([commit](../../engine/runtime/src/engine/commit.rs)) run for every
  execution when a flow-control store is configured. With no limits, admission still inserts the
  execution, advances the starts window, and increments a usage bucket. `admit_tenant_activation`
  and `release_tenant_activation` run only for extension-owned programs.
- **Whole-record encoding.** `TenantQuotaRecord` is decoded from JSON and re-serialized on every
  attempt, including `executions` (one entry per in-flight execution) and `usage_buckets`.
- **Failure surfaces.** A start that exhausts its retries returns `EXECUTION_CONFLICT`, which the
  transport maps to HTTP 400 with phase `validation`. A terminal release that fails is recorded
  through the store's flow-control release recovery when supported, and is retried later.
- **Readers.** `get_tenant_usage` reads the record once and derives `executions_running`,
  hourly totals, activation time, and current quota consumption. `load_tenant_quota` and
  `configure_tenant_quota` read and write `revision` and `limits`. `remove_tenant_quota_and_usage`
  refuses while `executions` or `activations` is non-empty, then clears the key.
- **Port semantics.** `StateStorePort::apply` applies several operations within one scope
  atomically; `expected_revision: Some(0)` means the key must not exist, in the volatile and
  PostgreSQL stores.
- **Measured effect.** Compact B39 at the 100/s target, CPU-bound: 7 and 11 conflicts before the
  backoff; 1 among 51,286 admitted executions after it. No cost at 50/s in an interleaved A/B.

## Goals and non-goals

Goals:

- No `EXECUTION_CONFLICT` from tenant state at the compact 100/s target when no quota needing a
  shared count is configured.
- Per-update encoding cost independent of the number of in-flight executions.
- Identical quota decisions, `GetTenantUsage` responses, idempotency, and offboarding behavior.

Non-goals:

- Approximate or eventually consistent quota enforcement. A configured
  `max_concurrent_executions`, `max_starts_per_minute`, or `max_concurrent_activations` stays exact,
  and its organization keeps a serialization point.
- Changing quota contracts, the Admin API, protobufs, or error codes. Mapping a retryable conflict to
  HTTP 409 is a separate feature 24 decision.
- Changing author-declared flow control (`FlowControlRecord`), which has its own per-scope keys.

## Decided design

### WP1. Contention and size baseline

Add a focused benchmark in `engine/adapters` that runs N concurrent workers (1, 4, 16, 64) admitting
and releasing executions for one organization against the volatile state store, with 0, 1,000, and
10,000 executions already in flight. Report updates per second, conflicts per update, attempts per
update, and bytes encoded per update. Repeat for the PostgreSQL state store with its test harness if
available. Record the result as a measurement under `docs/analysis/measurements/`.

### WP2. Split layout for organizations without shared-count quotas

Within the existing scope, replace the single entry with:

- **Config key.** `revision`, `limits`, and a layout version. Written only by
  `configure_tenant_quota` and offboarding.
- **Execution marker key per execution.** Holds `started_at` and the shard index. Admission creates
  it with `expected_revision: Some(0)`; an existing marker means a repeated admission and returns
  `Ok(None)`, as `executions.contains_key` does today. Release and abort clear it.
- **Usage shard keys.** A fixed number of shards per organization (start at 16; WP1 chooses).
  The shard is derived from the execution reference's digest, so admission and release of one
  execution use one shard. Each shard holds the hourly buckets now in `usage_buckets`, trimmed to 744
  as today, a `running` count, and its own starts count for the current minute.

**Follow-up (2026-12-16).** Activations no longer hash with their execution: parallel nodes of one
execution conflicted on one shard key, which the durable B39 lane measured as 83% of the tenant-state
transactions rolled back ([record](../analysis/measurements/2026-12-16-perf-21-durable-concurrency-limit.md)).
An activation now lives in the shard of its own key; execution release and abort read every shard to clear
the activations of the execution, and an activation written under the earlier placement is still found in
the shard of its execution.

Admission, release, and abort become one atomic mutation of two keys: the marker and its shard.
Executions in different shards do not conflict. `get_tenant_usage` reads the config key and all
shards with one `get_many`, sums buckets and `running`, and returns the same snapshot.
`remove_tenant_quota_and_usage` refuses while any shard's `running` or any activation is non-zero,
then clears every key in the scope with paged `list_keys`.

### WP3. Shared count only where a quota needs it

When the effective limits set `max_concurrent_executions` or `max_starts_per_minute`, admission also
updates a small **admission key** holding the in-flight count and the current starts window, in the
same atomic mutation as the marker and shard. Release decrements it in the same mutation. This keeps
quota enforcement exact; it serializes only organizations that configure such a quota, and the
contended entry no longer contains the per-execution map or the usage buckets.
`max_concurrent_activations` and activation markers follow the same pattern.

Changing limits with `configure_tenant_quota` must leave the admission key consistent: when a
shared-count quota is enabled for an organization with running executions, the count is
initialized from the shards' `running` sums and current-minute starts in the same mutation that
writes the config key, so the first minute after the change enforces the same count as today.

### WP4. Existing records (owner decision)

Records written in the current layout hold in-flight executions and usage history. Two options:

- **Dual read.** New Hosts read the legacy entry as one more shard for usage and running counts,
  release a legacy execution through the legacy entry when no marker exists, and stop writing it.
  Legacy usage ages out after 744 hours; the entry is cleared when it holds no executions and no
  buckets inside the retention window. Mixed-version Hosts sharing a store would enforce
  concurrency quotas on two counts, so a rolling upgrade must either drain quota-limited
  organizations or wait for the config key's layout version to be set after every Host is upgraded.
- **No migration before publication.** If the layout ships before the first SDK publication,
  follow the feature 24 precedent for pre-publication changes and document that existing state must
  be cleared.

The owner chooses one before WP2 merges.

**Implemented (2026-12-13): migration on first access.** The first update of an organization that
still has a single-entry record moves its revision, limits, in-flight executions, activations,
starts window, and usage buckets into the split layout in one mutation that also clears the
record. Reads before that update count the record as one more source. An old Host cannot release
an execution recorded only in the split layout, so a rolling upgrade must drain quota-limited
organizations or avoid old and new Hosts updating one organization at once.

## Validation

- WP1 numbers before and after on the same host.
- Existing `flow_control.rs` tests unchanged and passing, plus tests for: repeated admission of one
  execution; admission and release in different shards; exact `max_concurrent_executions` and
  `max_starts_per_minute` under 64 concurrent workers; enabling a shared-count quota with running
  executions; `GetTenantUsage` totals equal to the legacy layout's for the same event sequence; the
  offboarding precondition and full clear; and the chosen WP4 behavior.
- B39 compact cell at the 100/s target: no `EXECUTION_CONFLICT`. Interleaved 50/s cells: p99 and CPU
  per success within the repetition spread.
- `./scripts/check.sh affected flektor-adapters`, then the full check.

## Compatibility and performance impact

The persisted layout of tenant quota state changes, which is compatibility-sensitive under feature
24; WP4 governs it. No public API, protobuf, error code, or Admin response changes. Starts and
terminals without shared-count quotas write two small keys instead of one large record; an
organization with a shared-count quota writes three. `GetTenantUsage` reads the shard count plus one
key instead of one.

## Risks and mitigations

- **Lost counts.** Marker, shard, and admission key change in one atomic mutation, so a failure
  changes none of them.
- **Usage read cost.** Shards multiply the keys `GetTenantUsage` reads; WP1 bounds the shard count,
  and the read stays one `get_many`.
- **Hot shard.** Shards are chosen by execution digest, not by caller; WP1 measures the conflict rate
  at the chosen count.

## Rollback

Before WP2 ships, revert per WP. After it ships, a revert also needs the reverse of WP4: fold
markers and shards back into the legacy entry, or drain in-flight work first, because a Host on the
legacy layout would not release executions recorded as markers.

## References

- [Tenant record conflicts record](../analysis/measurements/2026-12-05-perf-12-tenant-record-conflicts-and-120n-gate.md)
- [Feature 23](../features/23-security.md)
- [PERF-12](RFC-PERF-12-large-workflow-commit-costs.md)
