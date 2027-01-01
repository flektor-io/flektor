# PostgreSQL module activation

[Configuration](../../../../sdk/rust/src/host/config.rs) · [Storage](../../../../hosting/src/storage_postgres_implementation) · [RFC 0022](../../0022-storage-modules.md)

Minimal starts with core, state and timers. Standard adds cluster, events and registry.
Use the existing module closure. Sixteen modules are connected in the source. Optional connected
modules are promises, schedules, quarantine, locks, human tasks, visibility, batch, audit, artifacts and retention.
Connected means integration exists. Check schema, port, configuration, worker and service health
separately. Preserve the previous behavior when an old document merely lists a schema module.

## Activation and client signatures

Return a scoped readiness record per module with selected, schemaReady, portsReady, active,
reasonCode and last successful probe time. Surface it in the effective configuration diagnostics
of both SDKs. Keep schema selection separate from an explicit, authorized activation request.
Require feature negotiation before sending new fields. Reject unsupported activation on old Hosts.
Never disable another replica's scope by omitting a local indexing configuration.

For 22A select visibility with and without indexing options. Write A and B, wait for the watermark,
fetch one result, write C and page again using the existing order and cursor. Assert no repeated ID,
stable ordering per query contract and explicit capped counts. Rotate with the previous key, remove
it after the overlap, then reject the expired token. Rebuild after restore and compare scoped IDs.

| Pair | Existing owner and bindings | Activation and transition | Fault and rollback |
| --- | --- | --- | --- |
| 22B/G | archive.rs, PostgresArchiveStore | Explicit policy, scoped claim, upload, restore verification, record, recheck holds and pins before prune | Lose lease or fail restore. Keep source rows and release only the matching lease. Stop new claims first. |
| 22C/H | batch_recovery.rs, PostgresBatchPreviewStore and PostgresBatchLedgerStore | Persist scope, selector and expected revisions in preview. Apply bounded pages, recording individual outcomes. | Change revision, restart after first item. Reject stale preview effects and resume from ledger. Pause admission and retain receipts. |
| 22D/I | deployment_registry.rs, PostgresDeploymentRegistry and placement.rs | Require registered build, compatible worker and policy revision. Existing runs retain pins until authorized repin. | Drain after selection. Refuse stale placement. Revert policy with a new revision without rewriting active pins. |
| 22E/J | vqueue.rs, PostgresVQueue | Validate quota and backlog bounds. Claim with a fence, reschedule under matching lease and commit ACK once. | Expire lease and reassign. Reject previous ACK. Stop dequeue and preserve scheduled work. |
| 22F/K | entities.rs, PostgresEntityStore, PostgresEntityInbox and PostgresEntityCommandOutbox | Validate registration, serialize per scoped key and commit state with receipt and command intent. | Crash after commit. Recover pending output with same identity. Drain writers and keep inbox history. |

Each first PR proves the storage and Host path behind disabled defaults. Each second PR proves
Rust and TS configuration, scoped read, allowed command, denied command and unavailable module.
Reuse existing command, receipt and administrative routes. For a missing transport route add a
feature-gated contract in its owning pair, then regenerate both clients before advertising it.
Do not change is_connected until the integrated path is callable and verified. An unavailable
module must never degrade into an in-memory authority. Test migration twice on a copy and confirm
the old reader before rollback. Use the recovery procedure in [RFC 0020](../../0020-replay-migrations.md).

## Public surface

Use a startup-only companion plan. Never add a field to the existing Postgres variant.
Rust exposes HostOptionsBuilder::module_activation(self, plan: ModuleActivation) -> Self
and TS adds optional moduleActivation to managed HostOptions. The plan is scoped to the
configured Host and serialized under moduleActivation. Use an optional object for each of
deployments, queues and entities. Omitted means disabled for those three only. Presence requires
the corresponding schema, a valid service profile and successful registration of all ports.
Validate before opening intake. A failed explicit activation fails startup and unwinds resources.
Use local configuration authority only. Remote clients can read status and issue authorized
commands but cannot activate a module by connecting. Change activation by draining and replacing
one replica at a time. No implicit deactivation or pruning of shared data.

| Key | Required configuration | Scoped client operations |
| --- | --- | --- |
| Existing retention (outside moduleActivation) | retention.archive.enabled with artifacts, S3 and business audit | session.archive() / app.archive |
| Existing batch (outside moduleActivation) | batch module and visibility for preview | reuse preview, apply, get, pause, resume and cancel |
| deployments | registered build ID and placement policy | existing admin read, setBuildState, setRolloutPolicy, executions.repin |
| queues | positive maxBacklog and maxInFlight per queue name | virtualQueues.status, virtualQueues.reschedule |
| entities | registered definition IDs and pinned versions | entities.register, entities.command, entities.receipt |

Use the existing domain request and response records where present. Expose new families as
session methods in snake_case in Rust and readonly camelCase properties in TS. Use a single
request object for each new operation. Rust async methods return Result<Response, FlektorError>
and TS returns Promise<Response>. Scope comes exclusively from the session. For the new queue
status use queue name as key and return backlog, inFlight and revision. Reschedule adds jobId,
expectedRevision, availableAt and commandId. Entity registration uses definitionId, version
and commandId. Commands add entityKey, operation, payload and expectedRevision. Receipt lookup
uses entityKey and commandId. New mutation receipts contain commandId, revision and outcome
(applied, duplicate or rejected). Signed 64-bit revisions map to bigint in TS. Use existing
timestamp and command ID codecs. Never expose a raw dequeue or inbox mutation RPC.

Expose diagnostics.modules() in both SDKs returning a list of the readiness records above,
sorted by module ID, including the ID. Report inactive reasons disabled, missing_schema,
missing_port, missing_configuration or unhealthy in that order. Omit last probe time before
first success. Require host.status.read for status, execution.bulk for batch, deployment.read
or deployment.rollout for deployment operations and execution.repin for repin. Reuse the
existing authorizer for all existing methods. For new entity and queue routes introduce
explicit scoped entity.register, entity.command, entity.receipt.read, queue.read and
queue.reschedule grants under the owning pair. Default deny and add no implicit role grants.
Use additive, negotiated Control methods for missing routes and preserve old-client behavior.

## Main regression gates

22B/G start with the existing retention configuration. Remove retention, artifacts, S3 and
business audit one at a time with archiving enabled. Require startup failure before intake.
Run the same valid policy through both clients, then compare the policy revision and read point.
Exercise export, query, get, restore, setHold, purgeBlockers, purge, policy and setPolicy
using each language's existing spelling. A hold must block purge even when acquired after the
first eligibility check. Re-read history after failed restore. Never delete the only good copy.

```rust
let archive = session.archive();
let policy = archive.policy().await?;
let history = archive.get(&execution).await?;
```

```ts
const policy = await app.archive.policy()
const history = await app.archive.get(execution)
```

22C/H use two matching executions and one outside the scope. Require visibility for preview.
Decode preview and result counters in both installed SDKs. Pause at the first durable outcome,
restart and resume. Cancel a separate run at the same boundary. Verify that no new item starts
while paused or after cancellation, completed items remain committed and retries do not double
count. Compare with the persisted ledger. Preserve the existing module selection path.

22A exercise PostgresVisibilityIndexer::run_resource with an unavailable database during
enabled_scopes_after and during projection. Classify transient connection errors before
mapping them to a generic store error. Mark readiness degraded and retry with cancellable
100 ms exponential backoff capped at 5 s, resetting after success. Preserve the last durable
watermark. Fail on invalid schema. Stop immediately on shutdown. Test with a virtual clock
and a real reconnect. Bind declared non-sensitive search attributes through typed start
metadata in both SDKs, reject undeclared keys before writing and check projected values.
Keep sensitive attributes out of the index. Check the capability matrix at each activation,
including the actual list of remaining table-only modules.

22E/J reuse existing queue admission. Do not introduce a workflow enqueue operator here.
Expiry permits redelivery with a fresh fence. Reject a late completion from the prior holder
even if the replacement has not yet acknowledged. Check quota release exactly once.
