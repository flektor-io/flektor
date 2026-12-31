# Durable custom adapters

[Execution oracle](execution-guarantees.md) · [Rust model](../../../../engine/host-api/src/ports/execution/models.rs) · [TS store](../../../../sdk/typescript/packages/contracts/src/execution.ts)

19A retains Rust ExecutionJournalStore::capabilities and PersistenceCapabilities::missing().
The required flags are atomic_commit, idempotent_commit, replay, leases and outbox. Require
migration_apply separately when migration is requested. Rust StartRequest already contains
jobs. Never perform a second client enqueue. Validate the existing port authority requirements
before enabling admission. Keep volatile stores available under their existing profile.

TS capabilities() is optional today and has different flags. Add a companion type exported by
@flektor-io/sdk/runtime. Keep the old ExecutionStore unchanged. Use the existing Job and
PortCallContext types. The declared return shapes match the current RustPortAdapters calls.

```ts
interface DurableExecutionStore extends ExecutionStore {
  capabilities(): PersistenceCapabilities & {
    readonly atomicCommit: true
    readonly idempotentCommit: true
    readonly replay: true
    readonly leases: true
    readonly outbox: true
    readonly migrationApply?: boolean
  }
  startWithJobs(context: PortCallContext, request: Parameters<ExecutionStore["start"]>[1],
    jobs: readonly Job[]): ReturnType<ExecutionStore["start"]>
  commitWithJobs(context: PortCallContext, transition: Parameters<ExecutionStore["commit"]>[1],
    jobs: readonly Job[]): ReturnType<ExecutionStore["commit"]>
}
```

19B validates at runtime whenever a custom authority requests durable-production. No inference
from claims, eventDelivery, maintenance, arbitrary strings or the existence of a method alone.
Require the five flags, both atomic methods, replayEventsPage, claim, renewClaim, releaseClaim
and each method required by the selected authority inventory. Check actual supplied functions
before adding wrappers or defaults. Map the five flags to Rust by name. Require migrationApply
and the migration operations when selected. Reject a missing or conflicting authority before
start. Never replace a PostgreSQL managed authority over its auxiliary bridge. Remote providers
must advertise the same contract through a verified negotiated capability descriptor. Reject
older unknown descriptors for durable selection. Preserve stateless behavior separately.

One transaction writes state, revision, journal, command receipt and a uniquely identified intent
for every job. Both start and commit use this route even for zero jobs. Reject job-bearing batch
operations until the store supports an atomic batch with the same guarantees. On failure before
commit observe no new rows. After commit the original identity owns the pending intent. A duplicate
read returns its existing receipt. Never reinsert confirmed jobs. Dispatch through the leased relay.
Only acknowledge a matching current fence. Keep unresolved external effects for reconciliation.

19C runs the same black-box transcript against PostgreSQL and custom implementations in both
languages. Force rollback before commit, stop after commit, restart the relay, lose confirmation,
reassign and replay a stale ACK. Assert one distinct intent and one logical destination effect
when deduplication is available. A non-idempotent destination must instead surface an unknown
outcome. A passing preflight is a declaration check. Require the transaction transcript before
recording production conformance. Rollback stops new writes, drains or preserves the relay and
retains the original store and pending rows.
