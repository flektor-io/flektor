<a id="determinismo-replay-y-ejecución-durable"></a>
# Durability, replay, retries, and idempotency

See [retries and recovery](#retries-backoff-y-recuperación) and
[idempotency and side effects](#idempotencia-y-efectos-secundarios) for their execution guarantees.

<a id="resumen"></a>
## Summary

Durability means the engine retains enough control, decisions, and transitions to
rehydrate/replay an execution after a restart. It does not mean every external effect is exactly
once. Workflow transitions are deterministic; I/O, clocks, RNG, and connectors sit behind
persisted results, ports, and receipts.

The Host uses ephemeral execution by default when no persistence adapter is configured. State needed
to run steps stays in RAM while the process is active; on completion, the SDK receives the terminal
result once and the Host removes the snapshot, journal, and events. While an execution is active, it
can be queried and canceled; after completion, no state or snapshot can be queried. If the client
disconnects, the workflow continues and Flektor discards the result on completion; the client
cannot reconnect to recover it. A restart loses active executions, waits, timers, and retries; there
is no replay or durable idempotency across processes, so retrying after a crash can repeat external
effects. PostgreSQL is Flektor 0.1.0's only durable execution backend; its guarantees and limits
are described in feature 15.

The stateless profile keeps one current execution view and its terminal trace, not per-transition
events. While the execution is retained, status, result, trace, signal, pause, and cancel remain
available. Timeline pages, replay export, reset-to-point, and restart from a journal boundary return
`HISTORY_NOT_RETAINED`; use a durable Host for those operations.

<a id="cómo-funciona"></a>
## How it works

`DurableExecution` contains durable control, checkpoints, the signal inbox, and control events.
`ExecutionReplay` rebuilds a `ReplayState` from the header, snapshot, patches/events, and
checkpoints; it validates hashes, sequence, and invariants and supports forward/backward cursors.
Adapters export `ExecutionView` to replay with `ReplayRedactionPolicy`. Restart/reuse uses boundary,
prefix validation, receipts, and fingerprints; continue-as-new preserves lineage links and identity.

Typed `ExecutionView.nodes[*].status` is the in-memory authority for node status. Snapshot
serialization derives the legacy `state.statuses` projection from that map, and planner restoration
reads typed nodes directly. Unknown typed status values fail snapshot decoding; PostgreSQL reports
them with `EXECUTION_STATE_INVALID` so a corrupt status cannot be treated as pending and replayed as
runnable work.

New starts may also persist a worker deployment decision in `ExecutionPins`: deployment name,
build ID, rollout-policy revision, and stable percentage bucket. Retries, replay, and recovery read
that saved decision; changing rollout policy does not rewrite an existing execution. The optional
field is absent from older snapshots and is covered by
`execution_pins_round_trip_deployment_decisions_and_read_legacy_snapshots` in
`engine/host-api/src/domain/state/snapshot/durable.rs`.

Each durable execution also retains a complete canonical `FeatureDecisionSnapshot`. It is a
resolved admission input, not a dynamic query: retry, replay, resume, reset, restart-as-new,
children, redelivery, and failover recover exactly the same bytes and fingerprint. The initial
semantic catalog is closed and empty; the runtime does not evaluate providers or make targeting
decisions during an execution. `NodeContext` exposes only typed, read-only lookups for future
cataloged keys.

The Code module defines its command journal, invocation identity, and boundary results under
`extensions/code`. Its contract uses the shared worker stream and does not add Code types to the
Graph domain. The common runtime dispatches Code batches, persists the journal, and resumes timers,
state, and child calls with replay and fencing. `Run` commits the boundary's actual result, and
`CompletePromise` settles by its own reference with idempotent repetition. `CreateAwakeable` uses a
separate escrow boundary and retains only a durable marker; the stateless implementation is
in-memory, and a durable Host needs the PostgreSQL `promises` module, which encrypts the token. `Attach` validates an explicit
`ExecutionRef` within the same `ProductScope` and returns the reference; `GetOutput` waits for the
terminal result/error through the common scheduler and replay. Code cancellation is delegated to
the shared lifecycle and is accepted only as the final command in a batch. See
[31](31-code-extension.md) for supported commands, tests, and per-SDK scope.

<a id="reglas-para-actividades-seguras"></a>
## Rules for safe activities

- Do not derive decisions from `Instant::now`, `Uuid::new_v4`, RNG, unstable ordering, or a remote
  response during replay. Use the context, durable clock, or RNG fixed by the runtime when available.
- Persist the decision/result before advancing the controller. An external effect needs an
  idempotency key or durable confirmation; a retry may repeat it.
- Keep documents/digests, control schema, and operator version compatible with existing state.
  Changing a workflow does not rewrite results already committed.
- Do not put resolved secrets in a snapshot, journal, or error.

Durable control-event timestamps are supplied to `DurableExecution::append_control_event` by the
owning operation. Runtime paths use the time on `NodeContext`; the record type does not consult a
wall clock while building replay state. `ProtocolSession.negotiated_at` is session metadata and is
not persisted. Convenience constructors that offer `new_at`/`*_at` variants remain available for
callers outside persisted runtime paths. See [16](16-runtime.md) for lock and clock ownership, and
[25](25-testing-and-validation.md) for the source guard and deterministic timestamp test.

## Internal example: replay inspection

`ExecutionReplay` is an internal replay model, not a supported consumer API. Its implementation is
owned by `engine/runtime/src/adapters/replay/model.rs` and is exercised by that module's unit tests.

```text
ExecutionReplay::new(header, initial)
append(event)
append_from(&mut current, event)
state_at(sequence)
```

`append` rebuilds the current state from the event history and costs O(H * S), where H is the
existing event count and S is the state size. `append_from` accepts a caller-owned current state and
costs O(P + S), where P is the patch size; both verify the event's before and after hashes.

<a id="fallos-parciales-y-compatibilidad"></a>
## Partial failures and compatibility

Claims/fences, CAS, and `DurableActivationPort` prevent a stale instance from completing work.
On restart, claims, activations, and the journal are recovered according to the injected store.
The durable control migration registry supports pure steps from one version to the next; the
currently published chain is identity 1→1. This does not promise automatic migration of every
authoring definition or external provider.

The apply path is in `hosting/src/embedded_host/control/mod.rs`; the atomic store contract is in
`engine/host-api/src/ports/execution/{effects,store}.rs`; the durable implementation is in
`hosting/src/storage_postgres_implementation/execution.rs`. The Host lifecycle test is
`sdk/rust/tests/migration_live_host.rs::migration_lifecycle_uses_the_durable_live_host`, and the batch
test is `apps/playground/tests/batch_recovery_startup.rs`. PostgreSQL connection-cut and reopen evidence is
`hosting/tests/postgres/migration_apply.rs::migration_commit_persists_target_snapshot_journal_and_receipt_together`.

<a id="código-fuente-y-tests-relacionados"></a>
## Related source code and tests

- `engine/runtime/src/{transition,engine/mod,restart/mod,durable/mod}.rs`.
- `engine/host-api/src/domain/state/feature_decision.rs` and `engine/host-api/src/domain/context/node.rs`.
- `engine/runtime/src/adapters/replay/{model,redaction}.rs`.
- `engine/host-api/src/{durable_record,durable_migration,ports/worker_activation}.rs`.
- `engine/runtime/src/engine/execution/node/run.rs` and
  `hosting/src/code/{mod,code_host}.rs`, plus the packages
  `sdk/typescript/packages/code` / `sdk/typescript/packages/client/src/code.ts`.

<a id="retries-backoff-y-recuperación"></a>
## Retries, backoff, and recovery

### Summary

`RetryPolicy` is declared per node with maximum attempts, initial/maximum backoff, multiplier,
HTTP status or code filters, `retry_if`, expiration, a non-retryable list, and an exhaustion
behavior (`Fail` or `Pause`). The runtime normalizes the policy and computes the decision/backoff.

### When a step runs again

A step runs once unless it declares `retries`. With `maxAttempts` greater than one, a failure of the
operation runs again after the backoff. `retryOn` limits which failures do. When the attempts run
out, `onMaxAttempts` decides the outcome. The default, `fail`, fails the step and starts any declared
compensation. Use `pause` to wait for an operator instead.

### Internal example: retry policy model

`RetryPolicy` is a private domain type. Its owner is
`engine/host-api/src/domain/node/policies/retry.rs`; public consumers configure retries in authoring JSON or
YAML.

```text
RetryPolicy {
    max_attempts: 3,
    backoff_ms: 250,
    on_max_attempts: Pause,
}
```

The policy does not make an external effect idempotent. `@error` is available only while evaluating
`retry_if`.

<a id="ejecución-y-recuperación"></a>
### Execution and recovery

`execute/retry` uses `policy_from_node`, `normalize_policy`, `should_retry`, `backoff`,
`expiration_reached`, and error classification. The runtime persists attempt counts and history
when attempt results commit, and persists wake/schedule state through the corresponding ports. A
crash after an external effect but before its result commits can repeat that effect after recovery;
`max_attempts` does not count physical effects lost in this window. Recovery depends on commits,
claims, and the Host-injected store; it is not an in-memory `tokio::sleep`.

External connectors with a durable execution journal retain a claim when the effect's outcome is
unknown. A retry with the same invocation identity fails closed with `EXTERNAL_OUTCOME_UNCERTAIN`
instead of automatically repeating the effect. The claim has no automatic expiry or supported
reset. Before retrying under a new execution identity, the operator must inspect and reconcile the
provider state and decide whether to compensate, accept the prior effect, or start again. This
procedure is an operator responsibility; Flektor does not promise exactly-once external effects.

Cancellation/deadlines take precedence: a canceled or expired node must not keep waiting through
backoff. `RetryExpired` and `RetryNonRetryable` are terminal. A provider may mark `OperatorError`
retryable, but its adaptation to a node error must preserve that semantics.

Retry admission is based on the typed error code and configured classification, not the diagnostic
text; an empty error message does not suppress a retryable code. `retry_if` is fail-closed: an
expression evaluation error does not admit another attempt. This avoids turning a malformed or
unavailable predicate into an unbounded retry source.

### Related source code and tests

- `engine/host-api/src/domain/node/policies/retry.rs`.
- `engine/runtime/src/execute/retry/{policy,backoff,decision,execution,tests}.rs`.
- `contracts/1.0.0/retry-catalog.json`.

<a id="perfiles-y-clasificación"></a>
### Profiles and classification

Authoring 1.0 supports `retryProfiles`, and each node can select
`retry: {profile, overrides}`; an inline policy takes precedence. Retry filters can classify
`httpStatuses`, `transportKinds`, and `domainCodes`. Validation enforces attempt and multiplier
limits, and the HTTP connector requires retry safety to be declared when an operation is
authorized as idempotent by key. Sources: `engine/core/src/application/semantic`,
`engine/runtime/src/execute/retry` and `contracts/1.0.0/schemas/authoring.schema.json`.

<a id="idempotencia-y-efectos-secundarios"></a>
## Idempotency and side effects

### Summary

Flektor models request identity and conflicts, but cannot make an external provider exactly-once by
itself. A valid `IdempotencyKey` deterministically derives an execution ID; `RequestFingerprint`
binds the target, scope, input, definition hash, and profile when applicable.

<a id="api-y-garantías"></a>
### API and guarantees

`IdempotencyKey::new` rejects empty values, surrounding whitespace, and values longer than 256 bytes.
`derive_execution_id` uses SHA-256 with the `flektor.inv.v1` domain; keyless variants use a
deterministic domain and bucket for fan-out. The same key/target/scope identifies the same execution
ID; an incompatible input/fingerprint must produce `IdempotencyConflict` from the store/ingress.
When a start specifies a run ID alongside an idempotency key, the derived execution ID retains
that run ID in the stored execution reference and in result lookups.

```text
IdempotencyKey::new("payment:order-42")
IdempotencyKey::derive_execution_id("orders.pay", "tenant-a", &key)
```

`IdempotencyKey` is an internal domain API, not a public construction API for SDK consumers. Its
owner is `engine/host-api/src/domain/runtime/idempotency.rs`.

<a id="responsabilidades"></a>
### Responsibilities

The runtime/`ExecutionStore` can deduplicate starts and apply CAS/fences to transitions. The
user/connector must pass the invocation key to the remote system, design repeatable writes, and not
assume an activity will execute exactly once: retry, lease recovery, and remote connections can
invoke it again. A persisted receipt prevents repeating internal decisions; it does not undo a
request already accepted by the provider.

Use stable keys for each logical effect; do not use RNG or timestamps. Keep keys separate from
secrets and record only safe hashes/metadata. Connectors receive `Invocation.idempotency_key`, but
the engine now derives it for every node activation as `fx:v1:<base32 digest>` from the product
scope, execution ID, run ID, node ID, repeat iteration path, and retry-stable invocation identity.
Attempts and redeliveries of that activation receive the same key; a new iteration or run receives a
different key. The value is always present and is never replaced with the invocation ID by an
adapter. A provider's effect declaration identifies whether it uses the key and where it is sent.

Each operator declares `pure`, `idempotent`, `idempotent_by_key`, or `at_least_once`. Registration
rejects an `at_least_once` node with more than one attempt unless the workflow explicitly sets
`acknowledgeDuplicateEffects: true`; compensation does not grant that acknowledgement. An
`at_least_once` node without a retry policy receives a warning because recovery can still redeliver
it.

Business audit uses its own `event_key` per tenant and producer: it deduplicates the record but does
not make the append atomic with the external effect or replace the provider's idempotency key.
Record an intent before the effect, retry the provider with the same key, and record the result or
`unknown`; reconcile that state before reporting success. The payment example and webhook
redelivery test are documented in [32](32-append-only-business-audit.md).

The SDK `TestSession` can redeliver a real operator activation through `deliver_twice` and
`drop_result_once`; both calls preserve the invocation and idempotency identity. These helpers show
how the runtime retries after a lost result, but they do not model a provider's own deduplication
ledger or prove durable recovery. Test provider-side deduplication with the provider's contract
tests and a durable Host. See [25](25-testing-and-validation.md) for the test-session API and limits.

### Related source code and tests

- `engine/host-api/src/domain/runtime/idempotency.rs`.
- `engine/host-api/src/ports/execution.rs`: starts, store, and commits.
- `engine/runtime/src/engine/{execution/admission,claims,commit}.rs`.
