use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use flektor_external_adapter_consumer::{
    CloudflareKvCandidate, ExternalActivationAuthority, ExternalJobQueue, ExternalStateStore,
};
use flektor_sdk::adapters::activation::{
    ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
    DURABLE_ACTIVATION_PORT_NAME, DurableActivationClaimRequest, DurableActivationError,
    DurableActivationPort, DurableActivationState, ErrorCode,
};
use flektor_sdk::adapters::queue::{
    ExecutionRef, Job, JobConsumer, JobKind, JobNodeRef, JobQueue,
    NORMALIZED_SCHEMA_VERSION, NodeContext, QueueControlAction, QueueControlRequest,
};
use flektor_sdk::host::ports::CoreError;
use flektor_sdk::adapters::state::{StateKey, StateScope, StateStorePort};
use flektor_sdk::{DefinitionHash, InvocationId, TransitionId};
use flektor_sdk::testing::adapters::ReferenceActivationAuthority;
use flektor_sdk::testing::conformance::{
    assert_durable_activation_conformance, assert_state_store_conformance,
};
use serde_json::json;

#[test]
fn external_consumer_types_compile_through_public_adapter_namespaces() {
    // Arrange
    let state = ExternalStateStore::new();
    let queue = ExternalJobQueue::new();
    let authority = ExternalActivationAuthority::new();

    // Act
    let _adapters = (
        &state as &dyn StateStorePort,
        &queue as &dyn JobQueue,
        &queue as &dyn JobConsumer,
        &authority as &dyn DurableActivationPort,
    );

    // Assert
    assert_eq!(DURABLE_ACTIVATION_PORT_NAME, "durableActivation");
}

#[tokio::test]
async fn external_state_store_passes_state_semantics() {
    // Arrange
    let store = ExternalStateStore::new();

    // Act
    assert_state_store_conformance(&store).await;

    // Assert
    assert!(
        store
            .get(
                &NodeContext::new(),
                &StateScope::Execution(
                    ExecutionRef::new("state-conformance-second", "run-0").expect("execution"),
                ),
                &StateKey::user("data").expect("key"),
            )
            .await
            .expect("read conformance state")
            .is_some()
    );
}

#[tokio::test]
async fn state_conformance_rejects_the_cloudflare_kv_candidate_without_cas() {
    // Arrange
    let store = Arc::new(CloudflareKvCandidate::new());
    let candidate = Arc::clone(&store);

    // Act
    let result = tokio::spawn(async move {
        assert_state_store_conformance(candidate.as_ref()).await;
    })
    .await;

    // Assert
    let failure = result.expect_err("the candidate must fail state conformance");
    assert!(failure.is_panic());
    let stale_entry = store
        .get(
            &NodeContext::new(),
            &StateScope::Execution(
                ExecutionRef::new("state-conformance-first", "run-0").expect("execution"),
            ),
            &StateKey::user("data").expect("key"),
        )
        .await
        .expect("read candidate state");
    assert_eq!(
        stale_entry.map(|entry| entry.value),
        Some(json!({"scope": "stale"}))
    );
}

#[tokio::test]
async fn external_activation_adapter_runs_shared_conformance_with_call_counters() {
    // Arrange
    let authority = ExternalActivationAuthority::new();

    // Act
    assert_durable_activation_conformance(&authority).await;

    // Assert
    assert!(authority.calls() >= 20);
}

#[tokio::test]
async fn external_queue_adapter_retries_redelivers_and_acknowledges_a_delivery() {
    // Arrange
    let queue = ExternalJobQueue::new();
    let context = NodeContext::new();
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("external-queue", "run-0").expect("execution"),
        invocation_id: InvocationId::new("invocation-1").expect("invocation id"),
        namespace: "test".into(),
        environment: "local".into(),
        enqueued_at: None,
        generation: 1,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition-1").expect("transition id"),
        node: JobNodeRef::named("external-node").expect("node id"),
        kind: JobKind::Run,
    };

    // Act
    queue.enqueue(&context, job).await.expect("enqueue job");
    let deliveries = queue
        .receive_batch(&context, 1)
        .await
        .expect("receive delivery");
    let delivery = deliveries.into_iter().next().expect("one delivery");
    let first_invocation = delivery.job.invocation_id.clone();
    delivery
        .control
        .retry(
            &context,
            &CoreError::Queue {
                reason: "temporary failure".into(),
            },
            Duration::ZERO,
        )
        .await
        .expect("retry delivery");
    let stale_ack = delivery.control.ack(&context).await;
    let redelivery = queue
        .receive_batch(&context, 1)
        .await
        .expect("receive redelivery")
        .into_iter()
        .next()
        .expect("retried delivery");
    redelivery
        .control
        .ack(&context)
        .await
        .expect("ack redelivery");
    let empty = queue
        .receive_batch(&context, 1)
        .await
        .expect("read empty queue");

    // Assert
    assert_eq!(redelivery.job.invocation_id, first_invocation);
    assert!(matches!(stale_ack, Err(CoreError::Queue { .. })));
    assert!(empty.is_empty());
}

#[tokio::test]
async fn unsupported_queue_control_keeps_its_typed_queue_error() {
    // Arrange
    let queue = ExternalJobQueue::new();

    // Act
    let result = queue
        .control(
            &NodeContext::new(),
            QueueControlRequest {
                item_id: "item-1".into(),
                expected_revision: 0,
                reason: "test".into(),
                actor: "external-consumer".into(),
                idempotency_key: "control-1".into(),
                action: QueueControlAction::Dequeue,
            },
        )
        .await;

    // Assert
    let error = result.expect_err("unsupported queue control");

    assert!(
        matches!(&error, CoreError::Queue { reason: message } if message == "queue control is not supported")
    );
    assert_eq!(ErrorCode::from(&error).as_str(), "QUEUE_FAILED");
}

#[test]
fn reference_authority_does_not_advertise_durable_reopen() {
    // Arrange
    let authority = ReferenceActivationAuthority::new();

    // Act
    let capabilities = authority.capabilities();

    // Assert
    assert!(
        !capabilities
            .iter()
            .any(|capability| capability == "durableActivation.durableReopen.v1")
    );
}

#[tokio::test]
async fn external_activation_retry_is_idempotent_and_conflicts_on_a_different_outcome() {
    // Arrange
    let authority = ExternalActivationAuthority::new();
    let intent = ActivationIntent {
        activation_id: "external-lost-response".into(),
        idempotency_key: "external-lost-response".into(),
        task: br#"{"kind":"external-test"}"#.to_vec(),
        queue: "default".into(),
        worker_id: Some("worker-1".into()),
        deadline_ms: 30_000,
        correlation_id: None,
        attempt: 1,
        manifest_digest: None,
        required_capabilities: BTreeSet::new(),
        required_ports: BTreeSet::new(),
        deployment_pin: None,
    };
    let claim = DurableActivationClaimRequest {
        worker_id: "worker-1".into(),
        worker_instance_id: "instance-1".into(),
        session_id: "session-1".into(),
        engine_instance_id: "engine-1".into(),
        engine_epoch: 1,
        activation_id: Some("external-lost-response".into()),
        queue: "default".into(),
        available_slots: 1,
        lease_duration_ms: 30_000,
    };
    let enqueued = authority.enqueue(intent).await.expect("enqueue intent");
    let leased = authority
        .claim_batch(claim)
        .await
        .expect("claim activation")
        .into_iter()
        .next()
        .expect("one lease")
        .record;
    let lease_token = leased.lease_token.clone().expect("lease token");
    authority
        .accept(ActivationReceipt {
            activation_id: enqueued.intent.activation_id.clone(),
            session_id: "session-1".into(),
            lease_token: lease_token.clone(),
            fence: leased.fence,
            accepted: true,
            error: None,
        })
        .await
        .expect("accept activation");
    let completion = ActivationCompletion {
        activation_id: enqueued.intent.activation_id,
        session_id: "session-1".into(),
        lease_token,
        fence: leased.fence,
        outcome: ActivationOutcome::Succeeded(b"committed-result".to_vec()),
    };

    // Act
    let committed = authority
        .complete(completion.clone())
        .await
        .expect("commit completion");
    let repeated = authority
        .complete(completion.clone())
        .await
        .expect("retry after lost response");
    let conflicting = authority
        .complete(ActivationCompletion {
            outcome: ActivationOutcome::Succeeded(b"different-result".to_vec()),
            ..completion
        })
        .await;

    // Assert
    assert_eq!(committed.state, DurableActivationState::Completed);
    assert_eq!(repeated, committed);
    assert!(matches!(
        conflicting,
        Err(DurableActivationError::TerminalConflict { .. })
    ));
}

#[tokio::test]
async fn reference_queue_exposes_enqueue_after_for_consumer_adapters() {
    // Arrange
    let queue = ExternalJobQueue::new();
    let context = NodeContext::new();
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("external-delay", "run-0").expect("execution"),
        invocation_id: InvocationId::new("invocation-1").expect("invocation id"),
        namespace: "test".into(),
        environment: "local".into(),
        enqueued_at: None,
        generation: 1,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition-1").expect("transition id"),
        node: JobNodeRef::named("external-node").expect("node id"),
        kind: JobKind::Run,
    };

    // Act
    let result = queue.enqueue_after(&context, job, Duration::ZERO).await;

    // Assert
    assert!(result.is_ok());
}
