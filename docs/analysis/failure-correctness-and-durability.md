# Failure correctness and durability review

Reviewed on 2026-11-15 as a scoped source and test review. Priorities are reviewer estimates of
impact under the stated conditions, not security severities or measured incident rates.

## Scope and failure model

This review follows durable execution start and transition commits, PostgreSQL job and control
receipts, fencing and node claims, Kafka delivery, Redis flow-control releases, PostgreSQL-backed
S3 blob references, batch recovery, workflow migration, and worker stream reconnection. It asks
what remains durable if an adapter returns an error, a lease expires, a process disappears, or a
response is lost. PostgreSQL is the only execution journal described as durable in the current
product contract; Redis is a control adapter, Kafka carries delivery, and S3 stores objects behind
PostgreSQL references. The ephemeral runtime is intentionally not crash durable.

The 2026-11-15 source review was not a live database, Redis, Kafka, or S3 fault campaign. Its
service-backed tests were inspected but not run at that time. RFC DUR-00 added follow-up,
service-backed checks on 2026-11-16: two PostgreSQL transition tests and one PostgreSQL/LocalStack
S3 relay test passed on Windows. No S3 archive-provider outage campaign or Flektor process kill was
run.

## Prioritized findings

| ID | Priority estimate | Finding | Prerequisites and scope | Evidence status |
| --- | --- | --- | --- | --- |
| FC-01 | P1 | Ordinary PostgreSQL transition commits need deterministic coverage across durable writes and lost commit acknowledgements. | PostgreSQL execution storage and a backend connection failure during commit. | `normal_transition_failure_boundaries_recover_without_duplicate_durable_effects` passed with four pre-COMMIT backend cuts and a dropped COMMIT acknowledgement; no Flektor process kill is claimed. |
| FC-02 | P2 | S3 blob upload and PostgreSQL availability require direct cross-store recovery coverage. | S3 blob storage enabled; failure after PUT and before PostgreSQL completion. | `postgres_s3_blob_recovery_reconciles_lost_put_and_failed_completion` passed against PostgreSQL and LocalStack 3.8.1, including object-integrity rejection and retry. |
| FC-03 | Contract limit | An external activity can repeat after its side effect succeeds but before its result transition commits. | PostgreSQL durable runtime; process/claim loss in that interval; any non-idempotent provider effect. | At-least-once boundary is documented and the busy-claim recovery path is integration-tested. |

### FC-01 — Crash cuts for ordinary transition commit

**Evidence.** [PostgresStorage::commit_delta](../../hosting/src/storage_postgres_implementation/execution.rs) starts a transaction, checks duplicate
transition identity, locks and validates the current revision, validates membership and claim
fences, materializes the next view, then writes the execution row, optional scoped control and
migration receipts, execution event, job outbox, visibility update, and commits. All of these
writes use the same transaction. A SQL error or backend termination before commit therefore
rolls back those writes together. The duplicate-commit lookup provides the retry path when the
caller cannot know whether a prior transition committed.

The relevant source is [infrastructure/storage/postgres/src/execution.rs, PostgresStorage::commit_delta](../../hosting/src/storage_postgres_implementation/execution.rs). The migration comparison fixture is [infrastructure/storage/postgres/tests/migration_apply.rs, migration_commit_persists_target_snapshot_journal_and_receipt_together](../../hosting/tests/postgres/migration_apply.rs).

**Failure-point matrix.**

| Point of failure | Persisted state | Recovery behavior | Existing test coverage |
| --- | --- | --- | --- |
| Start fails before its PostgreSQL transaction commits | No partial start row/event/outbox is visible from the transaction. | Retrying with the same start identity performs the normal idempotency lookup. | Start/idempotency coverage exists in the PostgreSQL conformance and Console/CLI tests; no start-write cut was identified in this review. |
| Signal is committed but its caller loses the response | The durable signal operation has either committed or rolled back; the caller cannot infer which from the lost response alone. | Retry the same signal identity and inspect its durable receipt/duplicate result. | `DurableCommandRouter::signal` delegates the accepted request to the durable store. The broad restart scenario `postgres_runtime_recovers_one_workflow_across_timer_signal_child_promise_control_and_effect` covers signals across Host restart, but no lost-response cut at signal commit was found. |
| Promise settlement commits but the wake relay or response is interrupted | Promise settlement and its wake obligation are stored atomically; a pending wake remains eligible for dispatch. | The promise relay resumes and places the waiter in the job outbox once. | `promise_settlement_is_scoped_idempotent_and_creates_a_wake_obligation_atomically` checks duplicate/conflicting settlement and one wake; `pending_promise_wake_survives_restart_and_enters_the_job_outbox_once` checks restart. Neither kills the process between commit and caller response. |
| Control command commits but the caller loses its response | The scoped control receipt and execution transition commit together through `PostgresStorage::commit_delta`; a duplicate command can be resolved by its receipt. | Retry/query by the same command identity and return the durable receipt. | `console_and_cli_share_durable_receipts_conflicts_and_authorization` checks duplicate receipt behavior; no connection-loss cut at the control commit was found. |
| Ordinary transition fails after the execution-row update but before event append | The transaction rolls back the view update and all later writes. | The old revision remains authoritative; the worker retries/replans under the current claim. | Transaction structure is source-confirmed. No ordinary-transition backend-termination fixture was found. |
| Failure after event or outbox append, before visibility append or COMMIT | The event/outbox and view update roll back together. | Same as above; a retry can use transition identity to recognize an already committed transition if COMMIT had succeeded. | No test cuts this ordinary commit at each boundary. |
| Failure during workflow migration after receipt write or journal append | Migration view, control receipt, migration receipt, event, and visibility share the commit transaction. | The previous workflow version remains active if the transaction aborts; successful retry reads the durable receipt. | PostgreSQL migration test below cuts its migration transaction at two SQL positions, but does not kill the Host process. |
| Activity process dies after external effect, before result commit | External effect may exist; execution result does not yet record it. The claim remains fenced until expiry/recovery. | A later owner may invoke the activity again; providers need an idempotency key or their own deduplication. | `postgres_killed_engine_retries_busy_redelivery_then_recovers` verifies live-claim fencing and later recovery, not a kill at `commit_delta`. |
| Kafka relay loses offset acknowledgement after semantic commit | PostgreSQL semantic transition and outbox remain committed; Kafka may redeliver. | Duplicate delivery is checked against durable transition identity; outbox/consumer resumes. | `semantic_commit_survives_lost_offset_ack_and_consumer_restart` and `duplicate_kafka_delivery_keeps_one_durable_transition_history`. |
| Redis release succeeds but PostgreSQL relay acknowledgement is lost | PostgreSQL release obligation remains leased/pending; Redis may already have applied the release. | Reclaim after lease expiry and replay the idempotent release, then acknowledge PostgreSQL. | `postgres_outbox_and_redis_release_recover_after_lost_ack` explicitly covers a lost relay acknowledgement. |
| S3 PUT succeeds but the PostgreSQL upload receipt is not completed | The content-addressed object may exist; PostgreSQL keeps the upload obligation pending. | A later lease retries the same digest-derived key, verifies/marks the object available, then completes the obligation. | Connector test `first_party_http_and_s3_run_from_verified_sidecar_artifacts` loses a PUT response; it does not exercise the PostgreSQL-backed blob upload relay. |
| Batch recovery host dies while a batch is processing | Preview/ledger state and item receipts are persisted separately from each execution transition. | A later host reauthorizes the batch and resolves items from their current revision/lease/receipt state. | `second_host_reauthorizes_and_recovers_processing_batch_without_repeating_accepted_control` and `concurrent_revision_change_and_purged_or_leased_runs_are_resolved_per_item`. |
| Worker stream reconnects with an active lease | The activation lease remains durable and is presented in the reconnect manifest. | The broker reconciles the lease and returns flow-control credit consistent with the active slot. | `reconnect_manifest_moves_active_lease_across_real_worker_streams` verifies active-lease reconnection and zero available slots. |
| Worker drain reaches its deadline with in-flight work | The drain wait returns `false`; this method does not clear execution state or leases. | The caller can observe an incomplete drain; normal claim fencing and expiry recovery remain responsible for unfinished durable work. | `WorkerHandle::drain_until` is deadline-bounded; `worker_handle_drain_timeout_and_repeated_shutdown_are_observable` checks timeout observability. No process-kill test at this shutdown boundary was found. |

The strongest exact cut fixture found during the original review was
**migration_commit_persists_target_snapshot_journal_and_receipt_together** in the PostgreSQL
migration tests. It blocks PostgreSQL at the migration-receipt and event-append writes, terminates
the database backend, and checks that the snapshot, migration event, and receipt do not persist.
The DUR-00 follow-up adds the ordinary-transition backend cuts and COMMIT-acknowledgement loss in
`normal_transition_failure_boundaries_recover_without_duplicate_durable_effects`. It still does
not kill the Flektor process. Redis has an explicit lost-ack recovery fixture; Kafka has lost-offset
ack and restart coverage. The infrastructure S3 blob relay boundary is now covered separately from
the connector PUT path.

**Impact.** A regression in write ordering or transaction ownership could expose a split
state/event/outbox. The DUR-00 fixture now exercises the PostgreSQL backend behavior at each
selected write boundary and confirms retry does not duplicate durable effects.

**Remediation.** Implemented by DUR-00. The service-gated fixture holds the database backend at the
execution update, event append, outbox append, and visibility update, terminates the backend, and
checks the old revision, event, receipts, outboxes, and visibility before retrying. A separate proxy
drops the response after COMMIT and verifies the retry returns the committed result. A Flektor
process-kill case remains outside this fixture.

**Acceptance checks.** For each cut, restart a second Host, retry the same transition identity,
then assert one revision increment, one event, one copy of each outbox item, consistent control
receipt, and matching visibility state. Also cut immediately after a successful COMMIT but before
the client receives success and assert retry returns the already-committed receipt.

### FC-02 — S3 blob relay crash boundary

**Evidence.** **S3BlobStore::put_if_absent** first registers a PostgreSQL pending-upload obligation
and payload, then calls **S3Client::put_object**, then **PostgresBlobReferenceRegistry::complete_upload**.
**S3BlobStore::upload_leases_inner** uploads each leased payload before marking that lease
complete. The relay uses a 60-second lease and batches at most 256 references. Blob hashes determine
object keys, so a retry targets the same content-addressed object. **S3Client::read_limited_body**
and its bounded retry/deadline path handle object-service responses. The DUR-00 service-backed test
now injects the lost PUT response and PostgreSQL completion failure at this boundary.

**Condition and impact.** If the S3 object write succeeds and the process or connection fails
before the PostgreSQL completion write, the pending obligation is available for later retry. The
result is a duplicate write to the same key followed by completion. The DUR-00 service-backed test
directly exercises the infrastructure blob relay and verifies this recovery path.

**Remediation.** Implemented by DUR-00. The LocalStack fixture commits PUT before dropping the
response, retries after lease expiry, fails PostgreSQL completion after a successful S3 response,
and confirms that a size or SHA-256 mismatch cannot make the reference available.

**Acceptance checks.** The retry returns one available reference with the same digest and metadata;
the upload obligation reaches zero; one object remains; a changed payload for the same digest is
rejected; and an object that fails integrity verification never becomes available.

Source: [infrastructure/objects/s3/src/blob.rs, S3BlobStore::put_if_absent and upload_leases_inner](../../hosting/src/objects_s3/blob.rs), [infrastructure/storage/postgres/src/blob_refs.rs, PostgresBlobReferenceRegistry](../../hosting/src/storage_postgres_implementation/blob_refs.rs), and [infrastructure/objects/s3/src/client.rs, S3Client::read_limited_body](../../hosting/src/objects_s3/client.rs). The nearby connector lost-response test is [apps/playground/tests/connector_activation.rs, first_party_http_and_s3_run_from_verified_sidecar_artifacts](../../apps/playground/tests/connector_activation.rs).

### FC-03 — At-least-once external activity effect

**Evidence.** Feature 09 defines at-least-once external effects and delegates effect idempotency to
providers. In **postgres_killed_engine_retries_busy_redelivery_then_recovers**, an operator inserts
a signal row and blocks before returning its result. A replacement Host does not rerun the node
while the first node claim is still live; a stale acknowledgement is rejected; after the old Host
is killed and the claim expires, recovery proceeds under a newer fence. The test protects the
fencing and recovery behavior, while the duplicate-effect interval remains part of the documented
provider contract.

**Impact.** An operation such as sending a payment or publishing to an external system may occur
twice if its provider does not deduplicate a retried invocation. This is not a claim that Flektor
commits two execution transitions.

**Remediation.** Keep stable invocation/idempotency identifiers in provider requests and document
which connector operations support remote idempotency. Add fault injection to representative
providers for “remote effect committed, response lost, retried invocation”.

**Acceptance checks.** Confirm that the provider receives the same idempotency identity after
recovery, that the remote effect is applied once where the provider promises deduplication, and
that Flektor records at most one committed transition for that revision.

Sources: [docs/features/09-deterministic-replay-and-durable-execution.md, at-least-once guarantee](../features/09-deterministic-replay-and-durable-execution.md) and [apps/playground/tests/postgres_redelivery_recovery.rs, postgres_killed_engine_retries_busy_redelivery_then_recovers](../../apps/playground/tests/postgres_redelivery_recovery.rs).

## Correct behavior verified in source

- **PostgresStorage::commit_delta** uses one SQL transaction and checks expected revision, engine
  membership epoch, resource-lock fences, node-claim fence, and duplicate transition identity
  before writing durable effects.
- **PostgresStorage::start** builds the execution start within a transaction and couples its event
  and outbox writes to that start.
- **PostgresJobOutbox::lease_pending** caps each lease request, uses row locks with SKIP LOCKED,
  quarantines invalid payloads, and records delivery attempts. The outbox is a durable queue, not an
  unbounded in-memory channel.
- **PostgresStorage::commit_delta** stores migration state and its command receipts in the same
  transaction as the journal event.
- **WorkerActivationBroker::register_with_deployment_build** reconciles a reconnect manifest before
  installing the worker session; worker slots are checked against active leases.
- The external effect guarantee is explicitly limited in feature 09. The platform does not promise
  exactly-once side effects across an arbitrary provider boundary.

## Existing coverage and overlap

The migration transaction cut is covered by the named PostgreSQL migration test. Kafka redelivery,
Redis release loss, activity claim recovery, batch reauthorization, workflow-call cascade recovery,
and long Code replay after restart each have named tests in the matrix. The DUR-00 PostgreSQL and
S3 fixtures passed on Windows; the broader service-gated matrix was not run in this review.
**RFC PERF-02** addresses history/commit cost and performance; it does not replace the DUR-00
correctness cuts. **RFC PERF-05** covers
stream-flow-control and outbox performance, not external side-effect guarantees. **RFC SEC-01** is
proposed and explicitly unimplemented; it concerns sidecar lifecycle security rather than durable
transition atomicity.

## Open owner decisions

- Should normal transition commit cuts be required in every PostgreSQL CI run, or in a scheduled
  service-backed recovery suite?
- Which S3 path is the supported durable guarantee: archive export, blob reference storage, or both?
  The tested connector PUT path is not equivalent to the infrastructure blob relay.
- Which providers have a remote idempotency contract, and what stable key should users rely on?
- What is the supported recovery policy for prolonged PostgreSQL, Redis, Kafka, or S3 outages when
  durable obligations continue to accumulate?

## Evidence and limitations

Source symbols were read in **PostgresStorage::start**, **PostgresStorage::commit_delta**,
**PostgresJobOutbox::lease_pending**, **S3BlobStore::put_if_absent**,
**S3BlobStore::upload_leases_inner**, **S3Client::read_limited_body**, and
**WorkerActivationBroker::register_with_deployment_build**. Test names and service gates were
verified in their source files. On 2026-11-16, the full `migration_apply` target passed 2 tests and
the PostgreSQL/LocalStack blob-recovery target passed 1 test on Windows. The transition fixture
terminates PostgreSQL backends, not the Flektor process. The repository-wide check stopped at the
Windows SDK assembler D17 failure; dependency-policy validation also remains pending because
`cargo-deny` is unavailable. Redis, Kafka, S3 archive, and Flektor process-kill campaigns were not
run. Recovery behavior outside the named tests remains inferred or unverified above.
