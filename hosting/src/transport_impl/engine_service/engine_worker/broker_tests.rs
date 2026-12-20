use super::activation_status_changed;
use crate::contracts::ports::{
    DurableActivationStatus, RevocationList, RevocationSnapshot, RevokedSession,
    WorkerSessionRevocationPort,
};
use crate::engine_core::internal::{
    ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
    DEFAULT_ACTIVATION_LEASE_MS, DURABLE_WORKER_ACTIVATION_CAPABILITY,
    DurableActivationClaimRequest, DurableActivationError, DurableActivationLease,
    DurableActivationPort, DurableActivationReconcileRequest, DurableActivationRenewal,
    DurableActivationState, ProductScope, RolloutDecision, SemanticCommitRequest,
    WorkerActivationPort, WorkerActivationReference, WorkerHello,
};
use crate::transport_impl::engine_service::engine_worker::broker::{
    ActivationPendingReason, BrokerCommand, BrokerSession, PendingActivation,
    WorkerActivationBroker, durable_status, intent_from_request,
    worker_matches_activation as worker_matches_activation_with_task,
};
use crate::transport_impl::flektor_engine_v1;
use flektor_runtime::local::VolatileDurableActivationStore;
use flektor_runtime::local::volatile::VolatileClock;
use std::time::Duration as TimeDuration;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::advance as TimeAdvance;
use tokio::time::timeout as TimeTimeout;

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::json;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Barrier, mpsc, oneshot};
use tokio::task::yield_now;
use tokio::time::{advance, timeout};

fn intent(activation_id: &str) -> ActivationIntent {
    ActivationIntent {
        activation_id: activation_id.into(),
        idempotency_key: activation_id.into(),
        task: br##"{"workload":"test"}"##.to_vec(),
        queue: "default".into(),
        worker_id: None,
        deadline_ms: 0,
        correlation_id: None,
        attempt: 1,
        manifest_digest: None,
        required_capabilities: BTreeSet::new(),
        required_ports: BTreeSet::new(),
        deployment_pin: None,
    }
}

fn claim_request(
    activation_id: Option<&str>,
    worker_instance_id: &str,
    session_id: &str,
) -> DurableActivationClaimRequest {
    DurableActivationClaimRequest {
        worker_id: "worker-1".into(),
        worker_instance_id: worker_instance_id.into(),
        session_id: session_id.into(),
        engine_instance_id: "engine-1".into(),
        engine_epoch: 1,
        activation_id: activation_id.map(str::to_owned),
        queue: "default".into(),
        available_slots: 1,
        lease_duration_ms: DEFAULT_ACTIVATION_LEASE_MS,
    }
}

fn worker_hello(session_id: &str) -> WorkerHello {
    WorkerHello {
        worker_id: "worker-1".into(),
        build_id: "build-1".into(),
        deployment: None,
        worker_instance_id: "worker-instance-1".into(),
        session_id: session_id.into(),
        contract_digest: "sha256:contract".into(),
        capabilities: BTreeSet::from([
            "stream-activation-v1".into(),
            DURABLE_WORKER_ACTIVATION_CAPABILITY.into(),
        ]),
        available_slots: 1,
        queues: BTreeSet::from(["default".into()]),
        protocol_min: 1,
        protocol_max: 1,
        operator_manifests: vec![],
        workflow_manifests: vec![],
        ports: BTreeSet::new(),
        draining: false,
        reconnect_manifest: vec![],
    }
}

#[tokio::test]
async fn credit_stall_tracks_pending_work_until_credit_returns_or_stream_closes() {
    let broker = WorkerActivationBroker::volatile();
    assert_eq!(broker.credit_stalled_streams().await, 0);
    let mut hello = worker_hello("session-credit");
    hello.workflow_manifests = vec![json!({"id": "orders", "version": "1"})];
    let mut receiver = broker
        .register("worker-1".into(), hello)
        .await
        .expect("register worker");

    let mut first = intent("activation-first");
    first.task = br#"{"workflowId":"orders","workflowVersion":"1"}"#.to_vec();
    let first_broker = broker.clone();
    let first_task = tokio::spawn(async move { first_broker.activate_pending(first).await });
    let first_delivery = receiver.recv().await.expect("first activation");
    assert!(matches!(first_delivery, BrokerCommand::Activation(_)));

    let mut stalled = intent("activation-stalled");
    stalled.task = br#"{"workflowId":"orders","workflowVersion":"1"}"#.to_vec();
    let stalled_broker = broker.clone();
    let stalled_task = tokio::spawn(async move { stalled_broker.activate_pending(stalled).await });
    TimeTimeout(Duration::from_secs(2), async {
        while broker.credit_stalled_streams().await == 0 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("pending activation marks the zero-credit stream stalled");
    assert_eq!(broker.credit_stalled_streams().await, 1);

    broker.release("worker-1", "session-credit").await;
    let resumed_delivery = TimeTimeout(Duration::from_secs(2), receiver.recv())
        .await
        .expect("credit return wakes pending activation")
        .expect("resumed activation");
    assert!(matches!(resumed_delivery, BrokerCommand::Activation(_)));
    assert_eq!(broker.credit_stalled_streams().await, 0);

    let mut closed_stall = intent("activation-closed");
    closed_stall.task = br#"{"workflowId":"orders","workflowVersion":"1"}"#.to_vec();
    let closed_broker = broker.clone();
    let closed_task =
        tokio::spawn(async move { closed_broker.activate_pending(closed_stall).await });
    TimeTimeout(Duration::from_secs(2), async {
        while broker.credit_stalled_streams().await == 0 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("third pending activation marks the stream stalled");
    broker.unregister("worker-1", "session-credit").await;
    assert_eq!(broker.credit_stalled_streams().await, 0);

    first_task.abort();
    stalled_task.abort();
    closed_task.abort();
}

fn lease_reference(lease: &DurableActivationLease) -> WorkerActivationReference {
    WorkerActivationReference {
        activation_id: lease.record.intent.activation_id.clone(),
        lease_token: lease.record.lease_token.clone().expect("lease token"),
        fence: lease.record.fence,
    }
}

fn completion(
    lease: &DurableActivationLease,
    session_id: &str,
    result: &[u8],
) -> ActivationCompletion {
    ActivationCompletion {
        activation_id: lease.record.intent.activation_id.clone(),
        session_id: session_id.into(),
        lease_token: lease.record.lease_token.clone().expect("lease token"),
        fence: lease.record.fence,
        outcome: ActivationOutcome::Succeeded(result.to_vec()),
    }
}

fn worker_matches_activation(
    session: &BrokerSession,
    request: &flektor_engine_v1::ActivateWorkloadRequest,
    deployment_pin: Option<&RolloutDecision>,
) -> bool {
    let task = serde_json::from_slice(&request.task).ok();
    worker_matches_activation_with_task(session, request, task.as_ref(), deployment_pin)
}

#[tokio::test]
async fn concurrent_duplicate_activation_ids_register_one_waiter() {
    // Arrange
    let broker = WorkerActivationBroker::new();
    let barrier = Arc::new(Barrier::new(2));
    let first_broker = broker.clone();
    let first_barrier = Arc::clone(&barrier);
    let first = tokio::spawn(async move {
        let (sender, _receiver) = oneshot::channel();
        first_barrier.wait().await;
        first_broker
            .register_pending(
                "activation-duplicate".into(),
                PendingActivation {
                    worker_id: "worker-a".into(),
                    session_id: "session-a".into(),
                    lease_token: "lease-a".into(),
                    fence: 1,
                    sender,
                },
            )
            .await
    });
    let second_broker = broker.clone();
    let second_barrier = Arc::clone(&barrier);
    let second = tokio::spawn(async move {
        let (sender, _receiver) = oneshot::channel();
        second_barrier.wait().await;
        second_broker
            .register_pending(
                "activation-duplicate".into(),
                PendingActivation {
                    worker_id: "worker-b".into(),
                    session_id: "session-b".into(),
                    lease_token: "lease-b".into(),
                    fence: 2,
                    sender,
                },
            )
            .await
    });

    // Act
    let registered = [
        first.await.expect("first registration"),
        second.await.expect("second registration"),
    ]
    .into_iter()
    .filter(|inserted| *inserted)
    .count();

    // Assert
    assert_eq!(registered, 1);
    assert_eq!(broker.pending.lock().await.len(), 1);
}

#[tokio::test]
async fn durable_activation_enqueue_is_idempotent_and_detects_digest_conflicts() {
    let authority = VolatileDurableActivationStore::new();
    let original = intent("activation-1");

    let first = authority.enqueue(original.clone()).await.expect("enqueue");
    let duplicate = authority
        .enqueue(original)
        .await
        .expect("duplicate enqueue");
    let mut conflicting = intent("activation-1");
    conflicting.task = br##"{"workload":"different"}"##.to_vec();
    let conflict = authority.enqueue(conflicting).await;

    assert_eq!(first, duplicate);
    assert!(matches!(
        conflict,
        Err(DurableActivationError::DuplicateIntent { activation_id })
            if activation_id == "activation-1"
    ));
}

#[tokio::test]
async fn worker_activation_port_dispatches_code_tasks_through_the_common_stream() {
    let broker = Arc::new(WorkerActivationBroker::new());
    let mut hello = worker_hello("session-code");
    hello.capabilities.insert("durable-code-worker-v2".into());
    let manifest_digest = format!("sha256:{}", "a".repeat(64));
    hello.workflow_manifests.push(serde_json::json!({
        "id": "orders",
        "version": "1.0.0",
        "manifestDigest": manifest_digest,
    }));
    let mut receiver = broker
        .register("worker-1".into(), hello)
        .await
        .expect("register Code worker");
    let worker_broker = Arc::clone(&broker);
    let worker = tokio::spawn(async move {
        let Some(BrokerCommand::Activation(activation)) = receiver.recv().await else {
            panic!("common stream did not deliver the Code activation");
        };
        worker_broker
            .complete(ActivationCompletion {
                activation_id: activation.activation_id,
                session_id: "session-code".into(),
                lease_token: activation.lease_token,
                fence: activation.fence,
                outcome: ActivationOutcome::Succeeded(b"{\"ok\":true}".to_vec()),
            })
            .await
            .expect("complete common activation");
    });
    let task = serde_json::to_vec(&serde_json::json!({
        "workflowId": "orders",
        "workflowVersion": "1.0.0",
    }))
    .expect("encode Code task");
    let intent = ActivationIntent {
        activation_id: "code:sha256:activation-1".into(),
        idempotency_key: "code:sha256:activation-1".into(),
        task,
        queue: "default".into(),
        worker_id: None,
        deadline_ms: 0,
        correlation_id: Some("execution-1".into()),
        attempt: 1,
        manifest_digest: Some(manifest_digest),
        required_capabilities: BTreeSet::from(["durable-code-worker-v2".into()]),
        required_ports: BTreeSet::new(),
        deployment_pin: None,
    };

    let result =
        <WorkerActivationBroker as WorkerActivationPort>::activate(broker.as_ref(), intent)
            .await
            .expect("dispatch through common Worker stream");
    worker.await.expect("worker task");

    assert_eq!(result.activation_id, "code:sha256:activation-1");
    assert_eq!(result.delivery_attempt, 1);
    assert!(result.fence > 0);
    assert_eq!(
        result.outcome,
        ActivationOutcome::Succeeded(b"{\"ok\":true}".to_vec())
    );
}

#[tokio::test(start_paused = true)]
async fn second_host_reclaims_and_completes_after_worker_loss() {
    // Arrange
    let authority_clock = Arc::new(VolatileClock::at(Utc::now()));
    let authority = VolatileDurableActivationStore::with_clock(authority_clock.clone());
    let shared_authority: Arc<dyn DurableActivationPort> = Arc::new(authority.clone());
    let broker_a = WorkerActivationBroker::with_port(Arc::clone(&shared_authority))
        .with_engine_identity("engine-a", 1)
        .expect("Host A identity");
    let broker_b = WorkerActivationBroker::with_port(shared_authority)
        .with_engine_identity("engine-b", 1)
        .expect("Host B identity");
    let mut hello_a = worker_hello("session-a");
    hello_a.worker_id = "worker-a".into();
    hello_a.worker_instance_id = "instance-a".into();
    hello_a.workflow_manifests.push(serde_json::json!({
        "id": "orders",
        "version": "1.0.0",
    }));
    let mut hello_b = worker_hello("session-b");
    hello_b.worker_id = "worker-b".into();
    hello_b.worker_instance_id = "instance-b".into();
    hello_b.workflow_manifests.push(serde_json::json!({
        "id": "orders",
        "version": "1.0.0",
    }));
    let mut receiver_a = broker_a
        .register("worker-a".into(), hello_a)
        .await
        .expect("register worker A");
    let mut receiver_b = broker_b
        .register("worker-b".into(), hello_b)
        .await
        .expect("register worker B");
    let mut activation_intent = intent("activation-shared");
    activation_intent.task = br#"{"workflowId":"orders","workflowVersion":"1.0.0"}"#.to_vec();

    // Act
    let call_a = {
        let broker = broker_a.clone();
        let activation_intent = activation_intent.clone();
        tokio::spawn(async move { broker.activate_pending(activation_intent).await })
    };
    let Some(BrokerCommand::Activation(activation_a)) = receiver_a.recv().await else {
        panic!("Host A did not receive the activation");
    };
    broker_a.unregister("worker-a", "session-a").await;
    authority_clock.set(activation_a.lease_expires_at + ChronoDuration::milliseconds(1));
    let call_b = {
        let broker = broker_b.clone();
        tokio::spawn(async move { broker.activate_pending(activation_intent).await })
    };
    let Some(BrokerCommand::Activation(activation_b)) = receiver_b.recv().await else {
        panic!("Host B did not reclaim the activation");
    };
    let stale_completion = broker_a
        .complete(ActivationCompletion {
            activation_id: activation_a.activation_id.clone(),
            session_id: "session-a".into(),
            lease_token: activation_a.lease_token.clone(),
            fence: activation_a.fence,
            outcome: ActivationOutcome::Succeeded(b"stale".to_vec()),
        })
        .await;
    broker_b
        .complete(ActivationCompletion {
            activation_id: activation_b.activation_id.clone(),
            session_id: "session-b".into(),
            lease_token: activation_b.lease_token.clone(),
            fence: activation_b.fence,
            outcome: ActivationOutcome::Succeeded(b"result-from-b".to_vec()),
        })
        .await
        .expect("Host B completion");
    let response_b = call_b.await.expect("Host B task").expect("Host B response");
    for _ in 0..3 {
        TimeAdvance(TimeDuration::from_secs(1)).await;
        TaskYieldNow().await;
    }
    let response_a = TimeTimeout(TimeDuration::from_secs(5), call_a)
        .await
        .expect("Host A observes shared completion")
        .expect("Host A task")
        .expect("Host A response");

    // Assert
    assert!(matches!(
        stale_completion,
        Err(DurableActivationError::StaleFence { .. })
            | Err(DurableActivationError::StaleSession { .. })
    ));
    assert_eq!(activation_b.delivery_attempt, 2);
    assert_eq!(response_b.result, b"result-from-b");
    assert_eq!(response_a.result, b"result-from-b");
    assert_eq!(response_a.fence, activation_b.fence);
}

#[tokio::test]
async fn stale_stream_cleanup_cannot_remove_the_reconnected_session() {
    let broker = WorkerActivationBroker::new();
    broker
        .register("worker-1".into(), worker_hello("session-1"))
        .await
        .expect("first registration");
    broker
        .register("worker-1".into(), worker_hello("session-2"))
        .await
        .expect("reconnection");

    broker.unregister("worker-1", "session-1").await;
    let current_session = broker
        .heartbeat("worker-1", "worker-instance-1", "session-2", 1, false, &[])
        .await;
    broker.unregister("worker-1", "session-2").await;
    let removed_session = broker
        .heartbeat("worker-1", "worker-instance-1", "session-2", 1, false, &[])
        .await;

    assert!(current_session.is_ok());
    assert!(matches!(
        removed_session,
        Err(DurableActivationError::StaleSession { activation_id })
            if activation_id == "worker-1"
    ));
}

#[tokio::test]
async fn delayed_worker_snapshot_cannot_restore_reserved_activation_credit() {
    let broker = WorkerActivationBroker::new();
    broker
        .register("worker-1".into(), worker_hello("session-1"))
        .await
        .expect("worker registration");
    {
        let mut sessions = broker.sessions.lock().await;
        let session = sessions.get_mut("worker-1").expect("registered worker");
        // The broker has sent a capacity-one activation, but its frame is still
        // in transit and the worker's older snapshot has not seen it yet.
        session.in_flight = 1;
        session.hello.available_slots = 0;
    }

    broker
        .heartbeat("worker-1", "worker-instance-1", "session-1", 1, false, &[])
        .await
        .expect("accept delayed free-slot snapshot");
    let (reserved, available) = {
        let sessions = broker.sessions.lock().await;
        let session = sessions.get("worker-1").expect("registered worker");
        (session.in_flight, session.hello.available_slots)
    };
    assert_eq!((reserved, available), (1, 0));

    broker.release("worker-1", "session-1").await;
    let available_after_release = broker
        .sessions
        .lock()
        .await
        .get("worker-1")
        .expect("registered worker")
        .hello
        .available_slots;
    assert_eq!(available_after_release, 1);
}

#[tokio::test]
async fn closing_admission_rejects_registration_and_closes_sessions() {
    let broker = WorkerActivationBroker::new();
    let mut receiver = broker
        .register("worker-1".into(), worker_hello("session-1"))
        .await
        .expect("initial worker registration");

    broker.close_admission().await;
    broker.close_sessions().await;

    assert!(
        !broker
            .is_current_session("worker-1", "worker-instance-1", "session-1")
            .await
    );
    assert!(receiver.recv().await.is_none());
    assert!(
        broker
            .register("worker-1".into(), worker_hello("session-2"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn revoke_session_rejects_new_worker_operations_immediately() {
    // Arrange
    let revocations = Arc::new(RevocationList::default());
    let authority = Arc::new(VolatileDurableActivationStore::new());
    let broker =
        WorkerActivationBroker::with_port_and_revocations(authority, Arc::clone(&revocations));
    broker
        .register("worker-1".into(), worker_hello("session-1"))
        .await
        .expect("worker session registration");
    let now = Utc::now();
    revocations
        .revoke(
            RevokedSession::new("worker-1", "session-1", now + ChronoDuration::hours(24))
                .expect("revoked session"),
            0,
            now,
        )
        .expect("session revocation");

    // Act
    broker
        .invalidate_session("worker-1", "session-1")
        .await
        .expect("broker invalidation");
    let active_session = broker
        .heartbeat("worker-1", "worker-instance-1", "session-1", 1, false, &[])
        .await;
    let reconnect = broker
        .register("worker-1".into(), worker_hello("session-1"))
        .await;

    // Assert
    assert!(matches!(
        active_session,
        Err(DurableActivationError::StaleSession { .. })
    ));
    assert!(
        reconnect
            .expect_err("revoked session cannot open another stream")
            .contains("session has been revoked")
    );
}

#[tokio::test]
async fn revocation_survives_restart_only_with_restored_shared_authority() {
    // Arrange
    let now = Utc::now();
    let snapshot = RevocationSnapshot {
        revision: 1,
        entries: vec![
            RevokedSession::new("worker-1", "session-shared", now + ChronoDuration::hours(2))
                .expect("revoked session"),
        ],
    };
    let without_shared_authority =
        WorkerActivationBroker::with_port(Arc::new(VolatileDurableActivationStore::new()));
    let with_shared_authority = WorkerActivationBroker::with_port_and_revocations(
        Arc::new(VolatileDurableActivationStore::new()),
        Arc::new(RevocationList::default()),
    );
    with_shared_authority
        .restore_revocations(snapshot)
        .await
        .expect("restore shared revocation authority");

    // Act
    let volatile_session = without_shared_authority
        .register("worker-1".into(), worker_hello("session-shared"))
        .await;
    let restored_session = with_shared_authority
        .register("worker-1".into(), worker_hello("session-shared"))
        .await;

    // Assert
    assert!(volatile_session.is_ok());
    assert!(
        restored_session
            .expect_err("shared revocation survives broker restart")
            .contains("session has been revoked")
    );
}

#[tokio::test]
async fn durable_activation_completion_and_semantic_commit_are_idempotent() {
    let authority = VolatileDurableActivationStore::new();
    authority
        .enqueue(intent("activation-1"))
        .await
        .expect("enqueue");
    let lease = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-1",
            "session-1",
        ))
        .await
        .expect("claim")
        .pop()
        .expect("lease");
    let receipt = ActivationReceipt {
        activation_id: lease.record.intent.activation_id.clone(),
        session_id: "session-1".into(),
        lease_token: lease.record.lease_token.clone().expect("lease token"),
        fence: lease.record.fence,
        accepted: true,
        error: None,
    };
    let accepted = authority.accept(receipt).await.expect("accept");
    let terminal = authority
        .complete(completion(&lease, "session-1", b"{\"ok\":true}"))
        .await
        .expect("complete");
    let duplicate = authority
        .complete(completion(&lease, "session-1", b"{\"ok\":true}"))
        .await
        .expect("duplicate completion");
    let conflict = authority
        .complete(completion(&lease, "session-1", b"{\"ok\":false}"))
        .await;
    let committed = authority
        .mark_semantic_committed(SemanticCommitRequest {
            activation_id: lease.record.intent.activation_id.clone(),
            transition_id: "transition-1".into(),
            transition_revision: 4,
        })
        .await
        .expect("semantic commit");
    let duplicate_commit = authority
        .mark_semantic_committed(SemanticCommitRequest {
            activation_id: lease.record.intent.activation_id,
            transition_id: "transition-1".into(),
            transition_revision: 4,
        })
        .await
        .expect("duplicate semantic commit");

    assert_eq!(accepted.state, DurableActivationState::Accepted);
    assert_eq!(terminal.state, DurableActivationState::Completed);
    assert_eq!(terminal, duplicate);
    assert!(matches!(
        conflict,
        Err(DurableActivationError::TerminalConflict { activation_id })
            if activation_id == "activation-1"
    ));
    assert_eq!(committed.state, DurableActivationState::SemanticCommitted);
    assert_eq!(committed, duplicate_commit);
}

#[tokio::test]
async fn durable_activation_reconnect_fences_old_sessions_and_preserves_lease_attempt() {
    let authority = VolatileDurableActivationStore::new();
    authority
        .enqueue(intent("activation-1"))
        .await
        .expect("enqueue");
    let lease = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-1",
            "session-1",
        ))
        .await
        .expect("claim")
        .pop()
        .expect("lease");
    let reconciled = authority
        .reconcile(DurableActivationReconcileRequest {
            worker_id: "worker-1".into(),
            worker_instance_id: "worker-instance-2".into(),
            session_id: "session-2".into(),
            engine_instance_id: "engine-2".into(),
            engine_epoch: 2,
            lease_duration_ms: DEFAULT_ACTIVATION_LEASE_MS,
            manifest: vec![lease_reference(&lease)],
        })
        .await
        .expect("reconcile")
        .pop()
        .expect("reconciled lease");
    let stale_renewal = authority
        .renew(DurableActivationRenewal {
            activation_id: "activation-1".into(),
            worker_instance_id: "worker-instance-1".into(),
            session_id: "session-1".into(),
            lease_token: lease.record.lease_token.clone().expect("lease token"),
            fence: lease.record.fence,
            lease_duration_ms: DEFAULT_ACTIVATION_LEASE_MS,
        })
        .await;
    let completed = authority
        .complete(completion(&lease, "session-2", b"{\"ok\":true}"))
        .await
        .expect("completion after reconnect");

    assert_eq!(reconciled.session_id.as_deref(), Some("session-2"));
    assert_eq!(
        reconciled.worker_instance_id.as_deref(),
        Some("worker-instance-2")
    );
    assert_eq!(reconciled.engine_instance_id.as_deref(), Some("engine-2"));
    assert!(matches!(
        stale_renewal,
        Err(DurableActivationError::StaleSession { activation_id })
            if activation_id == "activation-1"
    ));
    assert_eq!(completed.state, DurableActivationState::Completed);
}

#[tokio::test]
async fn replacement_worker_reconciles_manifest_and_fences_the_old_stream() {
    // Arrange
    let authority = VolatileDurableActivationStore::new();
    let broker = WorkerActivationBroker::with_port(Arc::new(authority.clone()));
    let original_hello = worker_hello("session-1");
    let _old_stream = broker
        .register("worker-1".into(), original_hello.clone())
        .await
        .expect("register original worker");
    authority
        .enqueue(intent("activation-1"))
        .await
        .expect("enqueue activation");
    let lease = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-1",
            "session-1",
        ))
        .await
        .expect("claim activation")
        .pop()
        .expect("active lease");
    let mut replacement_hello = worker_hello("session-2");
    replacement_hello.worker_instance_id = "worker-instance-2".into();
    replacement_hello.reconnect_manifest = vec![lease_reference(&lease)];
    replacement_hello.available_slots = 0;

    // Act
    let _replacement_stream = broker
        .register("worker-1".into(), replacement_hello.clone())
        .await
        .expect("register replacement worker");
    let restored_capacity = {
        let sessions = broker.sessions.lock().await;
        let session = sessions.get("worker-1").expect("replacement session");
        (
            session.in_flight,
            session.hello.available_slots,
            session.max_slots,
        )
    };
    let stale_completion = authority
        .complete(completion(&lease, "session-1", b"{\"ok\":true}"))
        .await;
    let replacement_completion = authority
        .complete(completion(&lease, "session-2", b"{\"ok\":true}"))
        .await
        .expect("replacement completes reconciled lease");

    // Assert
    assert_eq!(restored_capacity, (1, 0, 1));
    assert_eq!(replacement_hello.capabilities, original_hello.capabilities);
    assert_eq!(replacement_hello.protocol_min, original_hello.protocol_min);
    assert_eq!(replacement_hello.protocol_max, original_hello.protocol_max);
    assert_eq!(
        replacement_completion.state,
        DurableActivationState::Completed
    );
    assert!(matches!(
        stale_completion,
        Err(DurableActivationError::StaleSession { activation_id })
            if activation_id == "activation-1"
    ));
}

#[tokio::test(start_paused = true)]
async fn credential_reconnect_preserves_the_in_flight_completion_waiter() {
    // Arrange
    let broker = WorkerActivationBroker::new();
    let mut original_hello = worker_hello("session-1");
    original_hello.workflow_manifests = vec![json!({ "id": "orders" })];
    let mut original = broker
        .register("worker-1".into(), original_hello.clone())
        .await
        .expect("original stream");
    let mut running = {
        let broker = broker.clone();
        tokio::spawn(async move {
            broker
                .activate(flektor_engine_v1::ActivateWorkloadRequest {
                    activation_id: "activation-renewal".into(),
                    idempotency_key: "activation-renewal".into(),
                    queue: "default".into(),
                    worker_id: "worker-1".into(),
                    task: br#"{"workflowId":"orders"}"#.to_vec(),
                    attempt: 1,
                    ..Default::default()
                })
                .await
        })
    };
    let first = tokio::select! { frame = original.recv() => frame, result = &mut running => panic!("activation failed before delivery: {result:?}") };
    let Some(BrokerCommand::Activation(activation)) = first else {
        panic!("activation")
    };
    broker
        .accept(ActivationReceipt {
            activation_id: activation.activation_id.clone(),
            session_id: "session-1".into(),
            lease_token: activation.lease_token.clone(),
            fence: activation.fence,
            accepted: true,
            error: None,
        })
        .await
        .expect("accepted");
    let mut hello = original_hello;
    hello.session_id = "session-2".into();
    hello.reconnect_manifest = vec![WorkerActivationReference {
        activation_id: activation.activation_id.clone(),
        lease_token: activation.lease_token.clone(),
        fence: activation.fence,
    }];
    hello.available_slots = 0;

    // Act
    let _renewed = broker
        .register("worker-1".into(), hello)
        .await
        .expect("credential renewal");
    advance(Duration::from_secs(2)).await;
    yield_now().await;
    broker
        .complete(ActivationCompletion {
            activation_id: activation.activation_id,
            session_id: "session-2".into(),
            lease_token: activation.lease_token,
            fence: activation.fence,
            outcome: ActivationOutcome::Succeeded(b"renewed".to_vec()),
        })
        .await
        .expect("completion");
    let result = running.await.expect("activation task");

    // Assert
    assert_eq!(
        result.expect("original caller receives completion").result,
        b"renewed"
    );
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_caller_after_credential_reconnect_cancels_the_current_session() {
    // Arrange
    let broker = WorkerActivationBroker::new();
    let mut hello = worker_hello("session-1");
    hello.workflow_manifests = vec![json!({ "id": "orders" })];
    let mut original = broker
        .register("worker-1".into(), hello.clone())
        .await
        .expect("original stream");
    let mut running = {
        let broker = broker.clone();
        tokio::spawn(async move {
            broker
                .activate(flektor_engine_v1::ActivateWorkloadRequest {
                    activation_id: "activation-cancel-renewal".into(),
                    idempotency_key: "activation-cancel-renewal".into(),
                    queue: "default".into(),
                    worker_id: "worker-1".into(),
                    task: br#"{"workflowId":"orders"}"#.to_vec(),
                    attempt: 1,
                    ..Default::default()
                })
                .await
        })
    };
    let first = tokio::select! { frame = original.recv() => frame, result = &mut running => panic!("activation failed before delivery: {result:?}") };
    let Some(BrokerCommand::Activation(activation)) = first else {
        panic!("activation")
    };
    hello.session_id = "session-2".into();
    hello.reconnect_manifest = vec![WorkerActivationReference {
        activation_id: activation.activation_id.clone(),
        lease_token: activation.lease_token.clone(),
        fence: activation.fence,
    }];
    hello.available_slots = 0;
    let mut renewed = broker
        .register("worker-1".into(), hello)
        .await
        .expect("credential renewal");

    // Act
    running.abort();
    let cancelled = running.await.expect_err("caller cancelled");
    let notice = timeout(Duration::from_secs(1), renewed.recv())
        .await
        .expect("cancellation routed")
        .expect("cancel frame");
    let status = broker
        .authority
        .activation_status(&activation.activation_id)
        .await
        .expect("status")
        .expect("record");

    // Assert
    assert!(cancelled.is_cancelled());
    assert!(
        matches!(notice, BrokerCommand::Cancel { lease_token, fence, .. } if lease_token == activation.lease_token && fence == activation.fence)
    );
    assert_eq!(status.state, DurableActivationState::Cancelled);
    assert!(broker.pending.lock().await.is_empty());
    let sessions = broker.sessions.lock().await;
    let session = sessions.get("worker-1").expect("renewed session");
    assert_eq!((session.in_flight, session.hello.available_slots), (0, 1));
}

#[tokio::test]
async fn lost_session_work_is_redelivered_with_the_same_idempotency_key() {
    // Arrange
    let authority_clock = Arc::new(VolatileClock::at(Utc::now()));
    let authority = VolatileDurableActivationStore::with_clock(authority_clock.clone());
    let original = intent("activation-1");
    authority.enqueue(original.clone()).await.expect("enqueue");
    let first = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-1",
            "session-1",
        ))
        .await
        .expect("first claim")
        .pop()
        .expect("first lease");
    authority_clock
        .set(Utc::now() + ChronoDuration::milliseconds(DEFAULT_ACTIVATION_LEASE_MS as i64 + 1));

    // Act
    let recovered = authority
        .recover_expired(1)
        .await
        .expect("recover lost session");
    let second = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-2",
            "session-2",
        ))
        .await
        .expect("redelivery claim")
        .pop()
        .expect("redelivered lease");
    let stale_completion = authority
        .complete(completion(&first, "session-1", b"{\"ok\":true}"))
        .await;

    // Assert
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].state, DurableActivationState::Pending);
    assert_eq!(
        original.idempotency_key,
        second.record.intent.idempotency_key
    );
    assert!(second.record.fence > first.record.fence);
    assert!(matches!(
        stale_completion,
        Err(DurableActivationError::StaleSession { activation_id })
            if activation_id == "activation-1"
    ));
}

#[tokio::test]
async fn durable_activation_expiration_releases_work_for_a_new_delivery_attempt() {
    let authority_clock = Arc::new(VolatileClock::at(Utc::now()));
    let authority = VolatileDurableActivationStore::with_clock(authority_clock.clone());
    authority
        .enqueue(intent("activation-1"))
        .await
        .expect("enqueue");
    let first = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-1",
            "session-1",
        ))
        .await
        .expect("first claim")
        .pop()
        .expect("first lease");
    authority_clock
        .set(Utc::now() + ChronoDuration::milliseconds(DEFAULT_ACTIVATION_LEASE_MS as i64 + 1));
    let recovered = authority.recover_expired(1).await.expect("recovery");
    let second = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-2",
            "session-2",
        ))
        .await
        .expect("second claim")
        .pop()
        .expect("second lease");

    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].state, DurableActivationState::Pending);
    assert_eq!(
        second.record.delivery_attempt,
        first.record.delivery_attempt + 1
    );
    assert!(second.record.fence > first.record.fence);
    assert_ne!(second.record.lease_token, first.record.lease_token);
}

#[tokio::test]
async fn durable_activation_purge_waits_for_semantic_commit_and_retention() {
    let authority = VolatileDurableActivationStore::new();
    authority
        .enqueue(intent("activation-1"))
        .await
        .expect("enqueue");
    let lease = authority
        .claim_batch(claim_request(
            Some("activation-1"),
            "worker-instance-1",
            "session-1",
        ))
        .await
        .expect("claim")
        .pop()
        .expect("lease");
    authority
        .complete(completion(&lease, "session-1", b"{}"))
        .await
        .expect("completion");
    assert_eq!(
        authority
            .purge_terminal(ChronoDuration::zero(), 1)
            .await
            .expect("uncommitted purge"),
        0
    );
    authority
        .mark_semantic_committed(SemanticCommitRequest {
            activation_id: "activation-1".into(),
            transition_id: "transition-1".into(),
            transition_revision: 1,
        })
        .await
        .expect("semantic commit");
    assert_eq!(
        authority
            .purge_terminal(ChronoDuration::zero(), 1)
            .await
            .expect("committed purge"),
        1
    );
}

async fn committed_activation(
    authority: &VolatileDurableActivationStore,
    activation_id: &str,
    correlation_id: &str,
) {
    authority
        .enqueue(ActivationIntent {
            correlation_id: Some(correlation_id.into()),
            ..intent(activation_id)
        })
        .await
        .expect("enqueue");
    let lease = authority
        .claim_batch(claim_request(
            Some(activation_id),
            "worker-instance-1",
            "session-1",
        ))
        .await
        .expect("claim")
        .pop()
        .expect("lease");
    authority
        .complete(completion(&lease, "session-1", b"{}"))
        .await
        .expect("completion");
    authority
        .mark_semantic_committed(SemanticCommitRequest {
            activation_id: activation_id.into(),
            transition_id: format!("transition-{activation_id}"),
            transition_revision: 1,
        })
        .await
        .expect("semantic commit");
}

#[tokio::test]
async fn volatile_broker_releases_only_committed_activations_of_the_execution() {
    // Arrange
    let broker = WorkerActivationBroker::volatile();
    let authority = broker
        .volatile_authority
        .clone()
        .expect("volatile authority");
    committed_activation(&authority, "owned-activation", "execution-owned").await;
    committed_activation(&authority, "other-activation", "execution-other").await;
    authority
        .enqueue(ActivationIntent {
            correlation_id: Some("execution-owned".into()),
            ..intent("pending-activation")
        })
        .await
        .expect("pending enqueue");

    // Act
    let released = broker
        .release_execution_activations("execution-owned")
        .await;

    // Assert
    assert_eq!(released, 1);
    assert!(authority.record("owned-activation").await.is_none());
    assert!(authority.record("other-activation").await.is_some());
    assert!(authority.record("pending-activation").await.is_some());
}

#[tokio::test]
async fn durable_broker_leaves_activation_retention_to_its_authority() {
    // Arrange
    let authority = VolatileDurableActivationStore::new();
    committed_activation(&authority, "durable-activation", "execution-durable").await;
    let broker = WorkerActivationBroker::with_port(Arc::new(authority.clone()));

    // Act
    let released = broker
        .release_execution_activations("execution-durable")
        .await;

    // Assert
    assert_eq!(released, 0);
    assert!(authority.record("durable-activation").await.is_some());
}

#[test]
fn activation_status_change_detects_a_lease_expiry_update() {
    // Arrange
    let before = DurableActivationStatus {
        state: DurableActivationState::Accepted,
        delivery_attempt: 1,
        fence: 3,
        lease_token: Some("lease-3".into()),
        lease_expires_at: Some(Utc::now() + ChronoDuration::minutes(1)),
        session_id: Some("worker-session-1".into()),
        terminal_outcome: None,
    };
    let expired = DurableActivationStatus {
        lease_expires_at: Some(Utc::now() - ChronoDuration::seconds(1)),
        ..before.clone()
    };

    // Act
    let changed = activation_status_changed(Some(&before), &expired);

    // Assert
    assert!(changed);
}

#[test]
fn activation_request_mapping_status_and_worker_selection_cover_contract_edges() {
    // Arrange
    let mut request = flektor_engine_v1::ActivateWorkloadRequest {
        activation_id: "activation-1".into(),
        idempotency_key: "activation-1".into(),
        task: br#"{"operatorKind":"text.normalize","operatorVersion":"1"}"#.to_vec(),
        queue: "default".into(),
        ..Default::default()
    };
    let (sender, _receiver) = mpsc::channel(1);
    let mut hello = worker_hello("session-1");
    hello.operator_manifests.push(serde_json::json!({
        "kind": "text.normalize",
        "version": "1",
        "manifestDigest": "sha256:manifest"
    }));
    let session = BrokerSession {
        sender,
        hello,
        max_slots: 1,
        in_flight: 0,
        deployment_build: None,
    };

    // Act
    let intent = intent_from_request(&request).expect("intent");
    let validation = intent_from_request(&flektor_engine_v1::ActivateWorkloadRequest {
        activation_id: "activation-a".into(),
        idempotency_key: "activation-b".into(),
        ..request.clone()
    });
    let missing_key = intent_from_request(&flektor_engine_v1::ActivateWorkloadRequest {
        activation_id: String::new(),
        idempotency_key: String::new(),
        ..request.clone()
    });
    let matching = worker_matches_activation(&session, &request, None);
    request.required_capabilities.push("missing".into());
    let missing_capability = worker_matches_activation(&session, &request, None);
    request.required_capabilities.clear();
    request.manifest_digest = "sha256:other".into();
    let missing_digest = worker_matches_activation(&session, &request, None);
    request.manifest_digest.clear();
    request.task = br#"not-json"#.to_vec();
    let malformed_task = worker_matches_activation(&session, &request, None);
    let statuses = [
        durable_status(DurableActivationError::Validation("bad".into())),
        durable_status(DurableActivationError::DuplicateIntent {
            activation_id: "id".into(),
        }),
        durable_status(DurableActivationError::StaleFence {
            activation_id: "id".into(),
        }),
        durable_status(DurableActivationError::NotFound {
            activation_id: "id".into(),
        }),
        durable_status(DurableActivationError::Unavailable("down".into())),
    ];

    // Assert
    assert_eq!(intent.activation_id, "activation-1");
    assert!(matches!(
        validation,
        Err(DurableActivationError::Validation(_))
    ));
    assert!(matches!(
        missing_key,
        Err(DurableActivationError::Validation(_))
    ));
    assert!(matching);
    assert!(!missing_capability);
    assert!(!missing_digest);
    assert!(malformed_task);
    assert_eq!(statuses[0].code(), tonic::Code::InvalidArgument);
    assert_eq!(statuses[1].code(), tonic::Code::AlreadyExists);
    assert_eq!(statuses[2].code(), tonic::Code::Aborted);
    assert_eq!(statuses[3].code(), tonic::Code::NotFound);
    assert_eq!(statuses[4].code(), tonic::Code::Unavailable);
}

#[test]
fn pinned_activation_requires_the_registered_immutable_worker_build() {
    // Arrange
    let mut hello = worker_hello("session-pin");
    hello.build_id = "build-a".into();
    hello.workflow_manifests.push(serde_json::json!({
        "id": "orders",
        "version": "1.0.0",
        "manifestDigest": "sha256:workflow"
    }));
    let deployment_scope = ProductScope::new("deployment-org", "orders", "prod").expect("scope");
    let build = hello
        .deployment_build(deployment_scope, Utc::now())
        .expect("registered build");
    let mut session = BrokerSession {
        sender: mpsc::channel(1).0,
        hello,
        max_slots: 1,
        in_flight: 0,
        deployment_build: Some(build.clone()),
    };
    let pin = RolloutDecision {
        deployment: build.deployment.clone(),
        build_id: build.build_id.clone(),
        policy_revision: 1,
        bucket: 0,
    };
    let request = flektor_engine_v1::ActivateWorkloadRequest {
        task: br#"{"workflowId":"orders","workflowVersion":"1.0.0"}"#.to_vec(),
        queue: "default".into(),
        ..Default::default()
    };

    // Act
    let matching = worker_matches_activation(&session, &request, Some(&pin));
    let wrong_build = RolloutDecision {
        build_id: "build-b".into(),
        ..pin.clone()
    };
    let build_mismatch = worker_matches_activation(&session, &request, Some(&wrong_build));
    session.hello.contract_digest = "sha256:other-contract".into();
    let contract_mismatch = worker_matches_activation(&session, &request, Some(&pin));
    session.hello.contract_digest = build.contract_digest.clone();
    session.hello.capabilities.insert("extra-capability".into());
    let capability_mismatch = worker_matches_activation(&session, &request, Some(&pin));
    session.hello.capabilities.remove("extra-capability");
    session.hello.workflow_manifests.push(serde_json::json!({
        "id": "payments",
        "version": "1.0.0",
        "manifestDigest": "sha256:payments"
    }));
    let workflow_mismatch = worker_matches_activation(&session, &request, Some(&pin));
    session.hello.workflow_manifests.pop();
    session.hello.protocol_max += 1;
    let protocol_mismatch = worker_matches_activation(&session, &request, Some(&pin));
    session.hello.protocol_max -= 1;
    session.deployment_build = None;
    let missing_registered_build = worker_matches_activation(&session, &request, Some(&pin));

    // Assert
    assert!(matching);
    assert!(!build_mismatch);
    assert!(!contract_mismatch);
    assert!(!capability_mismatch);
    assert!(!workflow_mismatch);
    assert!(!protocol_mismatch);
    assert!(!missing_registered_build);
}

#[tokio::test]
async fn missing_exact_worker_leaves_activation_pending_until_compatible_registration() {
    // Arrange
    let authority = VolatileDurableActivationStore::new();
    let broker = Arc::new(WorkerActivationBroker::with_port(Arc::new(
        authority.clone(),
    )));
    let mut pending_intent = intent("pending-exact-worker");
    pending_intent.task = br#"{"workflowId":"orders","workflowVersion":"1.0.0"}"#.to_vec();
    pending_intent.manifest_digest = Some("sha256:expected".into());
    pending_intent
        .required_capabilities
        .insert("orders-v1".into());
    let pending = {
        let broker = Arc::clone(&broker);
        tokio::spawn(async move { broker.activate_pending(pending_intent).await })
    };
    TimeTimeout(Duration::from_secs(5), async {
        while authority.record("pending-exact-worker").await.is_none() {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("activation is enqueued before the deadline");
    let pending_record = authority
        .record("pending-exact-worker")
        .await
        .expect("activation was durably enqueued");
    let mut incompatible_hello = worker_hello("incompatible-session");
    incompatible_hello.worker_id = "incompatible-worker".into();
    incompatible_hello.worker_instance_id = "incompatible-instance".into();
    incompatible_hello.capabilities.insert("orders-v1".into());
    incompatible_hello.workflow_manifests = vec![serde_json::json!({
        "id": "orders",
        "version": "1.0.0",
        "manifestDigest": "sha256:other"
    })];

    // Act
    let mut incompatible_receiver = broker
        .register_with_deployment_build(
            incompatible_hello.worker_id.clone(),
            incompatible_hello,
            None,
            1,
        )
        .await
        .expect("register incompatible worker");
    for _ in 0..100 {
        TaskYieldNow().await;
    }
    let mut compatible_hello = worker_hello("compatible-session");
    compatible_hello.worker_id = "compatible-worker".into();
    compatible_hello.worker_instance_id = "compatible-instance".into();
    compatible_hello.capabilities.insert("orders-v1".into());
    compatible_hello.workflow_manifests = vec![serde_json::json!({
        "id": "orders",
        "version": "1.0.0",
        "manifestDigest": "sha256:expected"
    })];
    let mut compatible_receiver = broker
        .register_with_deployment_build(
            compatible_hello.worker_id.clone(),
            compatible_hello,
            None,
            1,
        )
        .await
        .expect("register compatible worker");
    let Some(BrokerCommand::Activation(activation)) = compatible_receiver.recv().await else {
        panic!("compatible worker should receive the pending activation");
    };
    broker
        .complete(ActivationCompletion {
            activation_id: activation.activation_id.clone(),
            session_id: "compatible-session".into(),
            lease_token: activation.lease_token.clone(),
            fence: activation.fence,
            outcome: ActivationOutcome::Succeeded(b"orders result".to_vec()),
        })
        .await
        .expect("complete activation with the compatible worker");
    let response = pending.await.expect("activation task").expect("response");

    // Assert
    assert_eq!(pending_record.state, DurableActivationState::Pending);
    assert_eq!(
        pending_record.intent.manifest_digest.as_deref(),
        Some("sha256:expected")
    );
    assert!(matches!(
        incompatible_receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(activation.delivery_attempt, 1);
    assert_eq!(response.activation_id, "pending-exact-worker");
    assert_eq!(response.result, b"orders result");
    assert_eq!(
        ActivationPendingReason::from_status(
            &tonic::Status::unavailable("no admitted worker satisfies the workload"),
            true,
        ),
        ActivationPendingReason::NoCompatibleBuild
    );
    assert_eq!(
        ActivationPendingReason::NoCompatibleBuild.as_str(),
        "no_compatible_build"
    );
}
