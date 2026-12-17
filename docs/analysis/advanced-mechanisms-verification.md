# Advanced mechanisms verification

Reviewed on 2026-11-17 against commit `9fe9bac1efe8`. This is a scoped source check of ten runtime
mechanisms: cluster membership, in-flight migration, event ingress, business audit, secrets and
redaction, outbox backpressure, telemetry, canary deployment pins, compensation, and supply-chain
controls. It compares what each mechanism is described to guarantee with what the code and feature
guides state. No test or benchmark was run and nothing was compiled.

## Summary

The mechanisms are real and mostly match their descriptions at the level of constants, types, and
limits. The recurring gap is between a contract or a model and a delivered guarantee: a port exists
without a shipped store, three named functions share one implementation, or a model test stands in
for the production code. Where this review disagrees with a common description, the disagreement is
listed in [Where descriptions outrun the code](#where-descriptions-outrun-the-code).

## Confirmed by source

| # | Mechanism | Evidence |
| --- | --- | --- |
| 1 | Cluster membership | `DEFAULT_ENGINE_HEARTBEAT_MS = 1_000`, `DEFAULT_ENGINE_LEASE_MS = 4_000`, and `DEFAULT_ENGINE_DRAIN_MS = 30_000` in [membership.rs](../../engine/host-api/src/ports/membership.rs). Validation requires `lease_ms >= 3 * heartbeat_ms`, and a production configuration rejects a lease above four seconds. The instance ID must carry the process boot ID. |
| 2 | Durable migration | `DurableMigrator`, `DurableMigrationError::BelowBarrier`, `DurableMigrationPreview` with `diff` and `can_rollback`, and `MigrationPlanStep` and `MigrationVersionDigest` in [durable_migration.rs](../../engine/host-api/src/durable_migration.rs) and [migration.rs](../../engine/host-api/src/domain/workflow/migration.rs). |
| 3 | HTTP ingress limits | `ConstantTimeEq`, `Zeroizing`, a concurrency ceiling of 4,096, a 1 MiB default body, and a 25 MiB GitHub body in [adapter.rs](../../hosting/src/ingress_http.rs). |
| 4 | Audit limits | 64 KiB event, 128 attribute fields, nesting depth 8, HMAC-SHA-256 cursors, and the `AUDIT_EVENT_CONFLICT` and `AUDIT_CURSOR_INVALID` codes in [audit.rs](../../engine/host-api/src/ports/audit.rs). |
| 5 | Secrets and redaction | A 256-entry redaction plan cache in [redaction.rs](../../engine/runtime/src/engine/redaction.rs), `O_NOFOLLOW` in the file secret provider, and 256 KiB state and trace capture defaults. |
| 6 | Backlog pressure | `FOR UPDATE ... SKIP LOCKED` in the PostgreSQL activation and outbox queries. Warning at five minutes, admission pause at 30 minutes, and automatic resume are stated in [feature 15](../features/15-persistence-and-storage.md). |
| 7 | Telemetry | 32 shards and 4,096 sampling decisions in [sampling.rs](../../engine/runtime/src/telemetry/sampling.rs). The OTLP exporter uses `reqwest`; the telemetry crate has no OpenTelemetry SDK dependency. |
| 8 | Canary pins | `stable_bucket` hashes with SHA-256 and reduces modulo `ROLLOUT_BUCKETS = 10_000` in [deployment.rs](../../engine/host-api/src/domain/deployment.rs). `ExecutionPins` and `RolloutDecision` match their descriptions. The worker activation query in [activation.rs](../../hosting/src/storage_postgres_implementation/activation.rs) filters workers by `build_id`, so the pinned build is enforced in SQL. |
| 9 | Compensation | `DeferRunOn { Success, Failure, Cancelled }`, `DEFAULT_MAX_DEFER_FAN_OUT = 64`, and `MAX_DEFER_DEPTH = 64` in [defer.rs](../../engine/host-api/src/domain/workflow/defer.rs). |
| 10 | Supply chain | `deny.toml` sets `unknown-registry` and `unknown-git` to `deny`. [supply-chain.md](../security/supply-chain.md) describes CycloneDX SBOMs and `gh attestation verify`. |

## Where descriptions outrun the code

1. **The six outboxes.** `DurableOutboxKind` in
   [queue_observation.rs](../../engine/host-api/src/ports/queue_observation.rs) lists `Execution`,
   `Job`, `EntityCommand`, `BlobUpload`, `PromiseWake`, and `FlowControlRelease`. Event-ingress,
   signal, audit, and notification outboxes are not kinds the Host observes for admission pressure.
2. **Three redaction filters.** `redact_for_api` and `redact_for_persistence` call `redact_for_log`
   in [policy/redaction.rs](../../engine/runtime/src/policy/redaction.rs), so one plan serves all
   three. Redaction is applied at call sites and is not encryption at rest, as
   [feature 15](../features/15-persistence-and-storage.md) states. It does not guarantee that
   stored JSON holds only opaque references.
3. **Business audit availability.** The ports, schemas, idempotency key, and signed cursors exist,
   but [feature 32](../features/32-append-only-business-audit.md) says 1.0 does not ship a
   durable business-audit provider, and [feature 28](../features/28-limitations-and-absent-capabilities.md)
   lists business audit as an internal option. The contract is delivered; a durable store is not.
4. **Ingress is not a single transaction.** `DurableEventBroker::enqueue_wakes` enqueues a job and
   then settles the wake in a second call, so delivery is at least once. The design contains this:
   `persist_event_ingress` stores the wake durably first, `recover` leases unsettled wakes and
   enqueues them again, the delivery ID is a fingerprint, and the job's `transition_id` derives from
   it (`event-wake-<fingerprint>`). The unit test `recovery_requeues_a_correlated_wake_after_a_publish_crash`
   covers the gap against the in-memory store; this review did not confirm an equivalent PostgreSQL
   test. Separately, [SEC-03](../RFC/RFC-SEC-03-github-ingress-replay-and-event-binding.md) records
   that GitHub delivery and event headers are not bound by the body signature.
5. **Loom and lease expiry.** The model in
   [membership.rs](../../apps/tests/runtime-loom-tests/src/membership.rs) is a small
   reimplementation using `u8` values. It checks the intended interleaving, not the production port.
   See [concurrency and unsafe review](concurrency-and-unsafe-review.md).
6. **Migration commands.** The CLI exposes `flektorctl execution migrate plan`, `apply`, and
   `receipt`, not `migration preview`.
7. **Dependency exceptions are dated, but not all in one place.** The `xxhash-rust` license exception
   expires on 2027-05-03 (recorded in `license-policy.toml` and enforced by the license scripts;
   [supply-chain.md](../security/supply-chain.md)). `security/audit-exceptions.toml` dates the two
   `quick-xml` advisory exceptions to 2027-02-12. [deny.toml](../../deny.toml) also ignores
   `RUSTSEC-2025-0141` (`bincode`) and `RUSTSEC-2026-0440` (`astral-tokio-tar`); this review did not
   locate an expiry date for those two.
8. **Not confirmed.** The HTTP status returned under admission pause (the error code is
   `HOST_BACKLOG_PRESSURE`, classified retryable) was not traced to a status code. The table name
   `flektor_jobs` does not appear in the PostgreSQL adapter source.

## What to take from this

- Mechanisms 8 and 9 are the most directly evidenced: the pin is persisted, hashed deterministically,
  and enforced in the activation query, and the compensation limits are constants with validation.
- Mechanisms 3, 4, and 5 are weaker than their descriptions. Describe them by what is implemented:
  validated ingress with at-least-once wake delivery, audit contracts without a shipped store, and one
  redaction plan applied at call sites.
- Descriptions should cite the type or constant that enforces a claim, and name the feature guide that
  states its availability, so a reader can tell a delivered guarantee from a contract.

## Related

- [Maturity and evidence assessment](maturity-and-evidence-assessment.md)
- [Security review](security-review.md) and [workflow evolution and upgrades](workflow-evolution-and-upgrades.md)
- [Failure correctness and durability review](failure-correctness-and-durability.md)
- [AUD-00](../RFC/RFC-AUD-00-stateless-execution-audit.md) and [EVO-00](../RFC/RFC-EVO-00-execution-pins-and-engine-upgrades.md)
