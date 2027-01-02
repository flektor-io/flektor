# Execution and recovery guarantees

[Guide](../README.md) · [Transport keys](../inventories/control-wire.md)

| Path | Successful observation | Interruption | Recovery boundary |
| --- | --- | --- | --- |
| Kernel | same ordered calls and output under the same tape | stop advancing, dispose | caller owns the tape and clock |
| Managed stateless | result while Host lives | closing a wait releases local interest | no durable history promise |
| Managed PostgreSQL | committed revision and immutable intent | disconnect can hide success | reconnect to same scope and store, read receipt |
| Remote | use returned execution and run | client shutdown leaves server policy intact | negotiated server capabilities apply |
| Custom | only verified guarantees may be advertised | inspect effect and ownership ledger | reject durable mode without atomic intent |

## Lifecycle and identity

Key a loader by session, organization, project, environment and exact selector. Attach a waiter
before observing the shared completion. Release listeners and timers once on each path. Last
departure may cancel the load. Session close rejects new work, drains accepted cleanup and removes
only the matching entry generation. Never lengthen workflow timeouts through wait options.
Closing a handle releases its subscription. Explicit control is required to cancel a workflow.
Use the authoritative start reply even when the caller proposed another ID. Never guess run-0.

For TypeScript definition loading, `StartOptions.definitionLoadTimeoutMs` is a per-waiter deadline
from attachment, with a default and maximum of 30,000 ms and a minimum of 1 ms. It does not alter
`StartOptions.timeoutMs`, which remains the workflow timeout sent to the runtime. Each generation
has its own non-extendable 30,000 ms ceiling from creation. A local waiter timeout yields retryable
`FLEKTOR.HOST.WORKFLOW_LOAD_FAILED`; aborting that waiter's signal yields `CANCELLED`. A retired
loader that ignores abort cannot register its late result or remove a replacement generation.
`withScope` views share one logical session lifecycle: closing any view aborts active definition
loads, drains SDK-owned waiter cleanup, and makes new starts through every view fail with
`RUNTIME_CLOSED`. A late application loader that ignores abort is not awaited by close.

For control, persist scope, execution ID, run ID, command ID, expected revision and normalized
action before sending. Align the action oneof with the typed encoder. Keep the original reason.
Reject ambiguous forms before I/O. An interrupted call after send is outcome_unknown. Query the
same receipt before retrying identical intent. A conflicting payload needs a new decision.
A missing receipt alone does not prove the operation never reached the server.

## Atomic start and external delivery

1. Validate scope, revision, fence and idempotency identity. A conflicting duplicate fails.
2. Commit state, journal, receipt and job intent in one transaction. For custom TS stores require
   both startWithJobs and commitWithJobs under the [durability contract](durability.md). Check a real
   rollback on injected failure. A method of the right name is insufficient.
3. A leased relay reads pending rows, sends a stable effect ID and records confirmation under
   the current fence. Crash before send leaves pending work. Crash after send requires destination
   deduplication or an explicit unknown outcome. Never delete intent because a start was duplicate.
4. Compare source revision, ledger, queue, destination and receipt after every forced interruption.
   Test both lost response and process restart. A late owner cannot update a reassigned row.

## Race and replay oracle

Test approval versus expiry and rejection versus cancellation with two connections. Schedule reads
before either write, then reverse the winner. Assert the persisted decision, receipt, edge, claim
and number of effective wakes. At the exact deadline an awaiting task is due (deadline <= now).
Use the same injected clock for both transitions. Recheck under the row lock before mutating. A losing timeout cannot overwrite a
committed approval. A winning expiry produces timedOut and the timed_out edge. Reconcile a crash
between commit and wake without issuing a second decision.

For each prior writer fixture save scope, schema version, selected features, pending work IDs,
expected journal and effect ledger. Upgrade a copy, replay before and after compaction and compare
logical decisions. Reset, restart and migration must preserve their distinct run identities.
Rehearse draining workers, restoring the copy and reconciling effects issued after backup.
Reject incompatible worker pins even when negotiation accepts the client digest.
