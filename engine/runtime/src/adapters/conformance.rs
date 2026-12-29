//! Shared durable execution-store conformance scenarios for the SDK `testing` feature.
//!
//! This module is compiled only for explicit conformance and test-support use, never as part of
//! the no-default-features SDK build.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use tokio::time::sleep as TimeSleep;
pub mod audit;
mod promise;
mod state;
pub use promise::assert_durable_promise_conformance;
pub use state::assert_state_store_conformance;

use crate::adapters::DurableActivationPort;
use crate::adapters::ExecutionRef;
use crate::adapters::ExecutionStore;
use crate::adapters::JobConsumer;
use crate::adapters::JobQueue;
use crate::contracts::ports::{
    ControlReceiptClaim, ControlReceiptClaimOutcome, ControlReceiptClaimRequest,
    ControlReceiptCommit, ControlReceiptIdentity, Effects, EventEnvelope, OutboxMessage,
    PublishEventIntent, TransitionDelta,
};
use crate::domain::context::{
    DefinitionHash, ExecutionContext, InvocationId, NodeContext, ProductScope, TransitionId,
};
use crate::domain::error::CoreError;
use crate::domain::state::{ExecutionView, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION};
use crate::domain::workflow::WorkflowStatus;
use chrono::Utc;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// Exercises the durable control-receipt transaction through the public store contract.
///
/// Run against a fresh execution and queue fixture. The scenario commits a control receipt and
/// external effect, retries after a simulated lost response, and replays deliveries with fencing.
/// In-process stores and PortBridge adapters use this same scenario.
pub async fn assert_control_receipt_commit_replay_conformance(
    store: &dyn ExecutionStore,
    queue: &dyn JobQueue,
    consumer: &dyn JobConsumer,
    execution: &ExecutionRef,
    initial_revision: i64,
) {
    // Arrange
    let context = NodeContext::new();
    let before = store
        .load(&context, execution)
        .await
        .expect("load initial execution")
        .expect("initial execution exists");
    assert_eq!(before.revision, initial_revision);
    let initial_journal = store
        .replay_events(&context, execution)
        .await
        .expect("replay initial journal");
    let identity = ControlReceiptIdentity {
        scope: ProductScope::new("conformance-org", "conformance-project", "test").expect("scope"),
        execution: execution.clone(),
        command_id: "adapter-conformance-pause".into(),
    };
    let request = ControlReceiptClaimRequest {
        identity: identity.clone(),
        fingerprint: format!("sha256:{}", "d".repeat(64)),
        owner_id: "adapter-conformance-host".into(),
        lease_ms: 30_000,
    };
    let claim = match store
        .claim_scoped_control_receipt(request.clone())
        .await
        .expect("claim control receipt")
    {
        ControlReceiptClaimOutcome::Claimed { claim } => claim,
        outcome => panic!("expected a new control-receipt claim, got {outcome:?}"),
    };
    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Paused;
    after.metadata.now = Some(Utc::now());
    let mut delta = TransitionDelta::from_transition(
        &before,
        &after,
        "adapter-conformance-transition",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build atomic transition");
    delta.control_receipt = Some(ControlReceiptCommit {
        claim,
        receipt_template: b"adapter-conformance-receipt".to_vec(),
    });
    let outbox_job = conformance_job(execution, "adapter-conformance-outbox", JobKind::Run);
    let outbox = OutboxMessage::publish_event(
        outbox_job,
        PublishEventIntent {
            destination: "fixture://adapter-conformance".into(),
            event_type: "adapter.conformance.outbox".into(),
            payload: json!({"committed": true}),
            key: None,
            headers: BTreeMap::new(),
            event_id: "adapter-conformance-event".into(),
            effect_key: "adapter-conformance-effect".into(),
            expires_at: Utc::now() + chrono::Duration::minutes(1),
        },
    )
    .expect("valid outbox event");
    let event = EventEnvelope {
        occurred_at: Some(Utc::now()),
        ..EventEnvelope::new("adapter.conformance.committed", Default::default())
    };

    // Act
    let duplicate_delta = delta.clone();
    let mut conflicting_delta = delta.clone();
    conflicting_delta
        .control_receipt
        .as_mut()
        .expect("receipt commit")
        .receipt_template = b"conflicting receipt".to_vec();
    let effects = Effects {
        events: vec![event],
        outbox: vec![outbox],
        ..Effects::default()
    };
    let duplicate_effects = effects.clone();
    let conflicting_effects = effects.clone();
    let committed = store
        .commit_delta(&context, delta, effects)
        .await
        .expect("commit transition, journal event, and control receipt atomically");
    let duplicate_commit = store
        .commit_delta(&context, duplicate_delta, duplicate_effects)
        .await
        .expect("retry commit after a lost response");
    let conflicting_commit = store
        .commit_delta(&context, conflicting_delta, conflicting_effects)
        .await;
    let replayed = store
        .replay_events(&context, execution)
        .await
        .expect("replay committed journal");
    let receipt = store
        .lookup_scoped_control_receipt(&identity)
        .await
        .expect("lookup committed receipt")
        .expect("committed receipt exists");
    let duplicate_claim = store
        .claim_scoped_control_receipt(request)
        .await
        .expect("repeat control-receipt claim");
    let outbox = OutboxDeliveryObservations::exercise(consumer, execution).await;
    let retry = RetryDeliveryObservations::exercise(queue, consumer, execution).await;
    let mut stale_after = committed.view.clone();
    stale_after.revision = before.revision + 1;
    stale_after.metadata.now = Some(Utc::now());
    let stale_delta = TransitionDelta::from_transition(
        &before,
        &stale_after,
        "adapter-conformance-stale-cas",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build stale compare-and-set transition");
    let stale_cas = store
        .commit_delta(&context, stale_delta, Effects::default())
        .await;

    let fencing = FencingObservations::exercise(store, &context, execution, &committed.view).await;

    // Assert
    assert!(committed.committed);
    assert!(!duplicate_commit.committed);
    assert!(matches!(
        conflicting_commit,
        Err(CoreError::ExecutionConflict)
    ));
    assert_eq!(committed.view.revision, initial_revision + 1);
    assert_eq!(committed.view.status, WorkflowStatus::Paused);
    assert_eq!(replayed.len(), initial_journal.len() + 1);
    let committed_event = replayed
        .get(initial_journal.len())
        .expect("control transition appends one journal event");
    assert_eq!(committed_event.revision, initial_revision + 1);
    assert_eq!(committed_event.after.status, WorkflowStatus::Paused);
    assert_eq!(receipt.receipt, b"adapter-conformance-receipt");
    assert_eq!(receipt.applied_revision, Some(initial_revision + 1));
    assert!(matches!(outbox.kind, JobKind::PublishEvent));
    assert_eq!(outbox.invocation_id, "adapter-conformance-outbox");
    assert!(
        outbox.no_effect_before_publish,
        "a failed publish has no external effect and is not acknowledged"
    );
    assert!(outbox.first_publish_was_new);
    assert!(
        !outbox.duplicate_publish_was_new,
        "external relay deduplicates a repeated publish"
    );
    assert!(
        outbox.stale_ack_failed,
        "a lost acknowledgement cannot ack an old lease"
    );
    assert_eq!(outbox.published_effect_count, 1);
    assert!(
        outbox.duplicate_queue_empty,
        "retrying the commit does not duplicate its outbox"
    );
    assert_eq!(retry.first_invocation_id, retry.retry_job_invocation_id);
    assert_eq!(
        retry.redelivery_invocation_id,
        retry.retry_job_invocation_id
    );
    assert!(
        retry.stale_ack_failed,
        "a retried delivery cannot be acked by its old handle"
    );
    assert!(retry.drained_empty, "ack removes the active delivery");
    assert!(matches!(
        duplicate_claim,
        ControlReceiptClaimOutcome::Existing { record }
            if record == receipt
    ));
    assert!(matches!(stale_cas, Err(CoreError::ExecutionConflict)));
    assert_eq!(fencing.stale_renewal, None);
    assert!(fencing.replacement_fence > fencing.expiring_fence);
    assert!(fencing.stale_fence_rejected, "a stale fence cannot commit");
    assert_eq!(fencing.stale_view_revision, committed.view.revision);
    assert_eq!(fencing.stale_view_status, committed.view.status);
    assert_eq!(fencing.stale_journal_len, initial_journal.len() + 1);
    assert_eq!(
        fencing.stale_last_transition_id.as_deref(),
        Some("adapter-conformance-transition")
    );
    assert!(
        fencing.stale_receipt_missing,
        "a stale fence cannot leave a scoped receipt behind"
    );
    let mut current_fence_delta = TransitionDelta::from_transition(
        &committed.view,
        &fencing.leased_after,
        "adapter-conformance-current-fence",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build current-fence transition");
    current_fence_delta.control_receipt = Some(ControlReceiptCommit {
        claim: fencing.replacement_claim,
        receipt_template: b"current receipt".to_vec(),
    });
    let current_fence = store
        .commit_delta(&context, current_fence_delta, Effects::default())
        .await;
    assert!(
        current_fence
            .expect("current fencing claim commits")
            .committed
    );
    let final_view = store
        .load(&context, execution)
        .await
        .expect("load final execution")
        .expect("final execution exists");
    assert_eq!(final_view.revision, initial_revision + 2);
    assert_eq!(final_view.status, WorkflowStatus::Succeeded);
}

struct FencingObservations {
    stale_renewal: Option<ControlReceiptClaim>,
    replacement_fence: u64,
    expiring_fence: u64,
    stale_fence_rejected: bool,
    stale_view_revision: i64,
    stale_view_status: WorkflowStatus,
    stale_journal_len: usize,
    stale_last_transition_id: Option<String>,
    stale_receipt_missing: bool,
    replacement_claim: ControlReceiptClaim,
    leased_after: ExecutionView,
}

impl FencingObservations {
    async fn exercise(
        store: &dyn ExecutionStore,
        context: &NodeContext,
        execution: &ExecutionRef,
        committed: &ExecutionView,
    ) -> FencingObservations {
        let lease_identity = ControlReceiptIdentity {
            scope: ProductScope::new("conformance-org", "conformance-project", "test")
                .expect("scope"),
            execution: execution.clone(),
            command_id: "adapter-conformance-lease".into(),
        };
        let expiring_request = ControlReceiptClaimRequest {
            identity: lease_identity.clone(),
            fingerprint: format!("sha256:{}", "e".repeat(64)),
            owner_id: "adapter-conformance-expiring-host".into(),
            lease_ms: 1,
        };
        let expiring_claim = match store
            .claim_scoped_control_receipt(expiring_request.clone())
            .await
            .expect("claim short conformance lease")
        {
            ControlReceiptClaimOutcome::Claimed { claim } => claim,
            outcome => panic!("expected an expiring claim, got {outcome:?}"),
        };
        TimeSleep(Duration::from_millis(5)).await;
        let replacement_request = ControlReceiptClaimRequest {
            owner_id: "adapter-conformance-replacement-host".into(),
            lease_ms: 30_000,
            ..expiring_request
        };
        let replacement_claim = match store
            .claim_scoped_control_receipt(replacement_request)
            .await
            .expect("reclaim expired lease")
        {
            ControlReceiptClaimOutcome::Claimed { claim } => claim,
            outcome => panic!("expected replacement claim, got {outcome:?}"),
        };
        let stale_renewal = store
            .renew_scoped_control_receipt_claim(&expiring_claim, 30_000)
            .await
            .expect("reject stale lease renewal");
        let mut leased_after = (*committed).clone();
        leased_after.revision += 1;
        leased_after.status = WorkflowStatus::Succeeded;
        leased_after.metadata.now = Some(Utc::now());
        let mut stale_fence_delta = TransitionDelta::from_transition(
            committed,
            &leased_after,
            "adapter-conformance-stale-fence",
            execution.clone(),
            None,
            None,
            None,
        )
        .expect("build stale-fence transition");
        stale_fence_delta.control_receipt = Some(ControlReceiptCommit {
            claim: expiring_claim.clone(),
            receipt_template: b"stale receipt".to_vec(),
        });
        let stale_fence_rejected = store
            .commit_delta(context, stale_fence_delta, Effects::default())
            .await
            .is_err();
        let stale_fence_view = store
            .load(context, execution)
            .await
            .expect("load after stale-fence rejection")
            .expect("execution remains present after stale-fence rejection");
        let stale_fence_journal = store
            .replay_events(context, execution)
            .await
            .expect("replay journal after stale-fence rejection");
        let stale_receipt_missing = store
            .lookup_scoped_control_receipt(&lease_identity)
            .await
            .expect("lookup receipt after stale-fence rejection")
            .is_none();
        FencingObservations {
            stale_renewal,
            replacement_fence: replacement_claim.fence,
            expiring_fence: expiring_claim.fence,
            stale_fence_rejected,
            stale_view_revision: stale_fence_view.revision,
            stale_view_status: stale_fence_view.status,
            stale_journal_len: stale_fence_journal.len(),
            stale_last_transition_id: stale_fence_journal
                .last()
                .map(|event| event.transition_id.clone()),
            stale_receipt_missing,
            replacement_claim,
            leased_after,
        }
    }
}

struct OutboxDeliveryObservations {
    kind: JobKind,
    invocation_id: InvocationId,
    no_effect_before_publish: bool,
    first_publish_was_new: bool,
    duplicate_publish_was_new: bool,
    stale_ack_failed: bool,
    published_effect_count: usize,
    duplicate_queue_empty: bool,
}

impl OutboxDeliveryObservations {
    async fn exercise(
        consumer: &dyn JobConsumer,
        execution: &ExecutionRef,
    ) -> OutboxDeliveryObservations {
        let outbox_context = job_context(execution, "adapter-conformance-outbox");
        let outbox_delivery = consumer
            .receive_batch(&outbox_context, 1)
            .await
            .expect("receive committed outbox job");
        let outbox_job = outbox_delivery
            .first()
            .expect("outbox job is durably queued");
        let outbox_kind = outbox_job.job.kind.clone();
        let outbox_invocation_id = outbox_job.job.invocation_id.clone();
        let effect_key = outbox_job.job.node.input["effectKey"]
            .as_str()
            .expect("outbox effect has a stable deduplication key")
            .to_owned();
        let mut published_effects = BTreeSet::new();
        outbox_job
            .control
            .retry(
                &outbox_context,
                &CoreError::Message {
                    message: "fixture publisher failed before publishing".into(),
                },
                Duration::ZERO,
            )
            .await
            .expect("retry failed publication without acknowledging it");
        let before_publish_delivery = consumer
            .receive_batch(&outbox_context, 1)
            .await
            .expect("redeliver event after publisher failure");
        let before_publish_job = before_publish_delivery
            .first()
            .expect("failed publication remains in the outbox");
        let no_effect_before_publish = published_effects.is_empty();
        let first_publish_was_new = published_effects.insert(effect_key.clone());
        before_publish_job
            .control
            .retry(
                &outbox_context,
                &CoreError::Message {
                    message: "fixture lost publication acknowledgement".into(),
                },
                Duration::ZERO,
            )
            .await
            .expect("retry after publish and lost acknowledgement");
        let stale_ack_failed = outbox_job.control.ack(&outbox_context).await.is_err();
        let duplicate_outbox_delivery = consumer
            .receive_batch(&outbox_context, 1)
            .await
            .expect("recover published outbox job after retry");
        let duplicate_outbox_job = duplicate_outbox_delivery
            .first()
            .expect("lost acknowledgement redelivers the outbox job");
        let duplicate_publish_was_new = published_effects.insert(
            duplicate_outbox_job.job.node.input["effectKey"]
                .as_str()
                .expect("redelivered effect keeps its identity")
                .to_owned(),
        );
        duplicate_outbox_job
            .control
            .ack(&outbox_context)
            .await
            .expect("ack recovered outbox delivery");
        let duplicate_queue_empty = consumer
            .receive_batch(&outbox_context, 1)
            .await
            .expect("check duplicate commit did not create another outbox row")
            .is_empty();

        OutboxDeliveryObservations {
            kind: outbox_kind,
            invocation_id: outbox_invocation_id,
            no_effect_before_publish,
            first_publish_was_new,
            duplicate_publish_was_new,
            stale_ack_failed,
            published_effect_count: published_effects.len(),
            duplicate_queue_empty,
        }
    }
}

struct RetryDeliveryObservations {
    retry_job_invocation_id: InvocationId,
    first_invocation_id: InvocationId,
    redelivery_invocation_id: InvocationId,
    stale_ack_failed: bool,
    drained_empty: bool,
}

impl RetryDeliveryObservations {
    async fn exercise(
        queue: &dyn JobQueue,
        consumer: &dyn JobConsumer,
        execution: &ExecutionRef,
    ) -> RetryDeliveryObservations {
        let retry_job = conformance_job(execution, "adapter-conformance-retry", JobKind::Run);
        let retry_context = job_context(execution, &retry_job.invocation_id);
        queue
            .enqueue(&retry_context, retry_job.clone())
            .await
            .expect("enqueue retry conformance job");
        let first_delivery = consumer
            .receive_batch(&retry_context, 1)
            .await
            .expect("receive initial delivery");
        let first_delivery = first_delivery
            .into_iter()
            .next()
            .expect("initial delivery exists");
        first_delivery
            .control
            .retry(
                &retry_context,
                &CoreError::Message {
                    message: "adapter conformance retry".into(),
                },
                Duration::ZERO,
            )
            .await
            .expect("retry delivery");
        let stale_ack_failed = first_delivery.control.ack(&retry_context).await.is_err();
        let redelivery = consumer
            .receive_batch(&retry_context, 1)
            .await
            .expect("receive redelivered job");
        let redelivery = redelivery
            .into_iter()
            .next()
            .expect("retry returns the job to the queue");
        redelivery
            .control
            .ack(&retry_context)
            .await
            .expect("ack current redelivery");
        let drained_empty = consumer
            .receive_batch(&retry_context, 1)
            .await
            .expect("read empty queue after ack")
            .is_empty();

        RetryDeliveryObservations {
            retry_job_invocation_id: retry_job.invocation_id,
            first_invocation_id: first_delivery.job.invocation_id,
            redelivery_invocation_id: redelivery.job.invocation_id,
            stale_ack_failed,
            drained_empty,
        }
    }
}

fn conformance_job(execution: &ExecutionRef, invocation_id: &str, kind: JobKind) -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new(invocation_id).expect("conformance invocation id"),
        namespace: "conformance".into(),
        environment: "test".into(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new(format!("transition:{invocation_id}"))
            .expect("conformance transition id"),
        node: JobNodeRef::named("adapter-conformance").expect("conformance node id"),
        kind,
    }
}

fn job_context(execution: &ExecutionRef, invocation_id: &str) -> NodeContext {
    NodeContext::new().with_execution(execution, invocation_id, &ExecutionContext::default())
}

/// Exercises every `DurableActivationPort` transition and its idempotency/fencing guarantees.
///
/// Run against a fresh authority. This mutates records using fixed `adapter-conformance-*` IDs,
/// completes and purges one activation, retains another terminal activation, and waits for a
/// short lease to expire before checking recovery. Durable providers use their own clocks, so
/// advancing Tokio's virtual clock cannot expire the lease.
pub async fn assert_durable_activation_conformance(authority: &dyn DurableActivationPort) {
    use crate::contracts::ports::{
        ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
        DurableActivationCancelRequest, DurableActivationClaimRequest, DurableActivationError,
        DurableActivationReconcileRequest, DurableActivationReleaseRequest,
        DurableActivationRenewal, DurableActivationState, SemanticCommitRequest,
        WorkerActivationReference,
    };
    use chrono::Duration as ChronoDuration;
    use std::collections::BTreeSet;

    // Arrange
    let intent = |activation_id: &str| ActivationIntent {
        activation_id: activation_id.into(),
        idempotency_key: activation_id.into(),
        task: br#"{"kind":"adapter-conformance"}"#.to_vec(),
        queue: "default".into(),
        worker_id: Some("conformance-worker".into()),
        deadline_ms: 30_000,
        correlation_id: Some(format!("correlation:{activation_id}")),
        attempt: 1,
        manifest_digest: None,
        required_capabilities: BTreeSet::new(),
        required_ports: BTreeSet::new(),
        deployment_pin: None,
    };
    let claim =
        |activation_id: &str, session_id: &str, lease_duration_ms| DurableActivationClaimRequest {
            worker_id: "conformance-worker".into(),
            worker_instance_id: "conformance-instance".into(),
            session_id: session_id.into(),
            engine_instance_id: "conformance-engine".into(),
            engine_epoch: 1,
            activation_id: Some(activation_id.into()),
            queue: "default".into(),
            available_slots: 1,
            lease_duration_ms,
        };

    // Act: idempotent enqueue, conflict detection, claim, accept, renew, and completion.
    let activation_id = "adapter-conformance-complete";
    let enqueued = authority
        .enqueue(intent(activation_id))
        .await
        .expect("enqueue activation");
    let repeated = authority
        .enqueue(intent(activation_id))
        .await
        .expect("repeat identical enqueue");
    let mut conflicting_intent = intent(activation_id);
    conflicting_intent.task = br#"{"kind":"different"}"#.to_vec();
    let conflict = authority.enqueue(conflicting_intent).await;
    let first_lease = authority
        .claim_batch(claim(activation_id, "session-first", 30_000))
        .await
        .expect("claim activation")
        .into_iter()
        .next()
        .expect("activation claimed");
    let first = first_lease.record.clone();
    let accepted = authority
        .accept(ActivationReceipt {
            activation_id: activation_id.into(),
            session_id: "session-first".into(),
            lease_token: first.lease_token.clone().expect("lease token"),
            fence: first.fence,
            accepted: true,
            error: None,
        })
        .await
        .expect("accept current lease");
    let renewed = authority
        .renew(DurableActivationRenewal {
            activation_id: activation_id.into(),
            worker_instance_id: "conformance-instance".into(),
            session_id: "session-first".into(),
            lease_token: accepted.lease_token.clone().expect("accepted lease token"),
            fence: accepted.fence,
            lease_duration_ms: 30_000,
        })
        .await
        .expect("renew current lease");
    let stale_renewal = authority
        .renew(DurableActivationRenewal {
            activation_id: activation_id.into(),
            worker_instance_id: "conformance-instance".into(),
            session_id: "session-first".into(),
            lease_token: renewed
                .record
                .lease_token
                .clone()
                .expect("renewed lease token"),
            fence: renewed.record.fence.saturating_add(1),
            lease_duration_ms: 30_000,
        })
        .await;
    let completion = ActivationCompletion {
        activation_id: activation_id.into(),
        session_id: "session-first".into(),
        lease_token: renewed
            .record
            .lease_token
            .clone()
            .expect("renewed lease token"),
        fence: renewed.record.fence,
        outcome: ActivationOutcome::Succeeded(br#"{"complete":true}"#.to_vec()),
    };
    let completed = authority
        .complete(completion.clone())
        .await
        .expect("complete activation");
    let duplicate_completion = authority
        .complete(completion)
        .await
        .expect("repeat identical completion");
    let premature_purge = authority
        .purge_terminal(ChronoDuration::zero(), 32)
        .await
        .expect("purge before semantic commit");
    let semantic_request = SemanticCommitRequest {
        activation_id: activation_id.into(),
        transition_id: "adapter-conformance-transition".into(),
        transition_revision: 2,
    };
    let semantic = authority
        .mark_semantic_committed(semantic_request.clone())
        .await
        .expect("mark semantic commit");
    let semantic_retry = authority
        .mark_semantic_committed(semantic_request)
        .await
        .expect("retry semantic commit");
    let purged_after_commit = authority
        .purge_terminal(ChronoDuration::zero(), 32)
        .await
        .expect("purge after semantic commit");

    // Act: reconnect reconciliation, stale-session rejection, cancellation, and retention.
    let reconnect_id = "adapter-conformance-reconnect";
    authority
        .enqueue(intent(reconnect_id))
        .await
        .expect("enqueue reconnect activation");
    let reconnect_lease = authority
        .claim_batch(claim(reconnect_id, "session-old", 30_000))
        .await
        .expect("claim reconnect activation")
        .into_iter()
        .next()
        .expect("reconnect activation claimed")
        .record;
    let lease_token = reconnect_lease
        .lease_token
        .clone()
        .expect("reconnect token");
    let reconciled = authority
        .reconcile(DurableActivationReconcileRequest {
            worker_id: "conformance-worker".into(),
            worker_instance_id: "conformance-instance".into(),
            session_id: "session-new".into(),
            engine_instance_id: "conformance-engine-restarted".into(),
            engine_epoch: 2,
            lease_duration_ms: 30_000,
            manifest: vec![WorkerActivationReference {
                activation_id: reconnect_id.into(),
                lease_token: lease_token.clone(),
                fence: reconnect_lease.fence,
            }],
        })
        .await
        .expect("reconcile worker session");
    let stale_session = authority
        .accept(ActivationReceipt {
            activation_id: reconnect_id.into(),
            session_id: "session-old".into(),
            lease_token: lease_token.clone(),
            fence: reconnect_lease.fence,
            accepted: true,
            error: None,
        })
        .await;
    let cancelled = authority
        .cancel(DurableActivationCancelRequest {
            activation_id: reconnect_id.into(),
            session_id: "session-new".into(),
            lease_token,
            fence: reconnect_lease.fence,
            reason: "adapter conformance cancellation".into(),
        })
        .await
        .expect("cancel reconciled activation");
    let uncommitted_terminal_purge = authority
        .purge_terminal(ChronoDuration::zero(), 32)
        .await
        .expect("retain cancelled activation before semantic commit");

    // Act: release and reclaim with a higher fence, then recover an expired lease.
    let release_id = "adapter-conformance-release";
    authority
        .enqueue(intent(release_id))
        .await
        .expect("enqueue release activation");
    let released_lease = authority
        .claim_batch(claim(release_id, "session-release", 30_000))
        .await
        .expect("claim release activation")
        .into_iter()
        .next()
        .expect("release activation claimed")
        .record;
    let released = authority
        .release(DurableActivationReleaseRequest {
            activation_id: release_id.into(),
            session_id: "session-release".into(),
            lease_token: released_lease.lease_token.clone().expect("release token"),
            fence: released_lease.fence,
        })
        .await
        .expect("release current lease");
    let reclaimed = authority
        .claim_batch(claim(release_id, "session-reclaimed", 1))
        .await
        .expect("reclaim released activation")
        .into_iter()
        .next()
        .expect("released activation reclaimed")
        .record;
    TimeSleep(Duration::from_millis(15)).await;
    let recovered = authority
        .recover_expired(32)
        .await
        .expect("recover expired activation");

    // Assert
    let conflict_matches_id = matches!(
        conflict,
        Err(DurableActivationError::DuplicateIntent { activation_id: conflict_id })
            if conflict_id == activation_id
    );
    assert_eq!(repeated, enqueued);
    assert!(conflict_matches_id);
    assert_eq!(accepted.state, DurableActivationState::Accepted);
    assert!(matches!(
        stale_renewal,
        Err(DurableActivationError::StaleFence { .. })
    ));
    assert_eq!(completed.state, DurableActivationState::Completed);
    assert_eq!(duplicate_completion, completed);
    assert_eq!(premature_purge, 0);
    assert_eq!(semantic.state, DurableActivationState::SemanticCommitted);
    assert_eq!(semantic_retry, semantic);
    assert_eq!(purged_after_commit, 1);
    assert_eq!(reconciled[0].session_id.as_deref(), Some("session-new"));
    assert!(matches!(
        stale_session,
        Err(DurableActivationError::StaleSession { .. })
    ));
    assert_eq!(cancelled.state, DurableActivationState::Cancelled);
    assert_eq!(uncommitted_terminal_purge, 0);
    assert_eq!(released.state, DurableActivationState::Pending);
    assert!(reclaimed.fence > released_lease.fence);
    assert!(recovered.iter().any(|record| {
        record.intent.activation_id == release_id
            && record.state == DurableActivationState::Pending
            && record.lease_token.is_none()
    }));
}
