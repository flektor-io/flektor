use futures::future::join_all as FutureJoinAll;
use std::array::from_fn as array_from_fn;
use std::collections::BTreeMap;
use std::future::pending as FuturePending;
use std::io::{Write, stdout};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::slice::from_ref as SliceFromRef;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::scope as ThreadScope;
use tokio::sync::oneshot::channel as SyncOneshotChannel;
use tokio::task::{JoinSet, yield_now as TaskYieldNow};

use super::node::VolatileNode;
use super::retained_payload::execution_payload_bytes;
use super::state::{ScopedStateEntries, StateBatch};
use crate::contracts::ports::CacheProvider;
use crate::contracts::ports::OperatorDescriptor;
use crate::contracts::ports::{
    AwakeableTokenDeliveryKey, BlobStorePort, ControlReceiptClaimOutcome,
    ControlReceiptClaimRequest, ControlReceiptCommit, ControlReceiptIdentity, ControlReceiptRecord,
    DurablePromisePort, EventPort, ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore,
    ExecutionDeliveryView, ExecutionEventIngressStore, ExecutionFlowControlStore,
    ExecutionJournalStore, ExecutionRetentionStore, HumanTaskPort, JobConsumer, JobQueue, LockPort,
    PendingGateHoldRequest, PendingGateReleaseRequest, SchedulerAdapter, StateStorePort,
};
use crate::contracts::ports::{EffectClass, EffectDeclaration};
use crate::domain::context::{
    Clock, DefinitionHash, ExecutionId, InvocationId, RunId, TransitionId,
};
use crate::domain::error::{ErrorCode, ErrorPhase};
use crate::local::settle::Settle;
use chrono::TimeZone;

use super::MAX_CONTROL_RECEIPT_RECORDS;
use super::execution::{VolatileFlowControlRelease, VolatileIdempotencyReceipt};
use crate::contracts::ports::{BuiltinRegistry, RuntimeEvent};
use crate::domain::context::ProductScope;
use crate::domain::runtime::{Idempotency, IdempotencyKey, RequestFingerprint};
use crate::domain::state::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, HumanScalarType, NamespaceStateScope,
    NodeClaim, NodeState, PendingGateScope, PendingGateState, ScalarField, StateEntry,
    StateNamespace, StateTouched, Timeline, TimelineEntry,
};
use crate::local::fault_injection::{FaultBarrier, FaultInjector};
use crate::local::volatile::{
    Arc, BTreeSet, BlobInput, ChronoDuration, CoreError, Duration, Effects, ErrorEvent,
    EventDelivery, EventDeliveryStatus, EventWaitRequest, ExecutionRef, ExecutionView,
    FencingToken, HashMap, HumanTaskCompletion, HumanTaskSpec, InvocationOutcome, Job, JobKind,
    JobNodeRef, JsonMap, LockAcquireRequest, LockAcquireResult, NORMALIZED_SCHEMA_VERSION,
    NodeClaimRelease, NodeClaimRenewal, NodeClaimRequest, NodeContext, NodeDefinition, NodeFactory,
    NodeRuntime, NodeStatus, NormalizedTransition, OperatorRegistration, OperatorRegistry,
    PromiseCombinator, PromiseRef, PromiseToken, PurgeScope, Registry, ResolvedInput, RunOutcome,
    SafePoint, ScheduleRequest, StartRequest, StateHydration, StateKey, StateMutation,
    StateOperation, StateScope, TransitionDelta, Utc, VolatileBlobStore, VolatileCache,
    VolatileClock, VolatileEventBus, VolatileExecutionStore, VolatileHumanTaskStore,
    VolatileJobQueue, VolatileLockPort, VolatilePromiseStore, VolatileRegistry, VolatileScheduler,
    VolatileStateStore, WorkflowStatus,
};
use proptest::collection::vec;
use proptest::prelude::{any, prop_assert, prop_assert_eq, proptest};
use proptest::test_runner::Config as ProptestConfig;
use serde_json::{Value, json};
use tokio::time::timeout;

fn context() -> NodeContext {
    NodeContext::new()
}

fn execution() -> ExecutionRef {
    ExecutionRef::new("support-tests", "run-0").expect("execution")
}

fn job(name: &str) -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution(),
        invocation_id: InvocationId::new(format!("inv-{name}")).expect("invocation id"),
        namespace: "tenant".into(),
        environment: "test".into(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new(format!("transition-{name}")).expect("transition id"),
        node: JobNodeRef::named(name).expect("node id"),
        kind: JobKind::Run,
    }
}

#[tokio::test]
async fn poisoned_volatile_store_lock_is_recovered_after_a_panic() {
    // Arrange
    let queue = VolatileJobQueue::new(2);
    queue.push(job("pending")).expect("job enqueued");
    let panic_result = catch_unwind(AssertUnwindSafe(|| {
        let _jobs = queue.jobs.lock().unwrap_or_else(PoisonError::into_inner);
        panic!("simulated handler panic");
    }));
    let context = context();

    // Act
    let deliveries = queue.receive_batch(&context, 1).await;

    // Assert
    assert!(panic_result.is_err());
    let deliveries = deliveries.expect("poisoned queue remains usable");
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].job.invocation_id, "inv-pending");
}

fn view() -> ExecutionView {
    serde_json::from_value(json!({
                "schema_version": 1,
                "execution": {"executionId":"support-tests","runId":"run-0"},
                "definition": {"api_version":"1.0.0","workflow":{"id":"support-tests","event_schema":{"type":"object"}},"nodes":[]},
                "event":{},"context":{},
                "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
                "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
                "state":{},"metadata":{"now":"2026-01-02T03:04:05Z","featureDecisionCatalogDigest":FEATURE_DECISION_CATALOG_DIGEST,"featureDecisionSnapshot":serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot")},"status":"running","revision":1,
                "pending_invocations":{},"timeline":[],"nodes":{}
            }))
            .expect("view")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual PERF-15 start admission lock distribution benchmark"]
async fn report_volatile_start_admission_lock_distributions() {
    fn buckets(values: &[AtomicU64; 11]) -> [u64; 11] {
        array_from_fn(|index| values[index].load(Ordering::Relaxed))
    }

    let fingerprint =
        RequestFingerprint::new(format!("sha256:{}", "d".repeat(64))).expect("request fingerprint");
    for clients in [1, 16, 64, 256] {
        for pattern in ["keyed", "keyless", "same-key", "unrelated"] {
            for payload_bytes in [1_024, 65_536] {
                for initial_jobs in [0, 1] {
                    let request_count = (clients * 2).max(16);
                    let queue = VolatileJobQueue::new(request_count + 1);
                    let store = VolatileExecutionStore::new(Some(queue));
                    let payload_view = {
                        let mut view = view();
                        view.event = Arc::new(
                            json!({"payload": "x".repeat(payload_bytes)})
                                .as_object()
                                .cloned()
                                .expect("event object"),
                        );
                        view
                    };
                    let mut starts = JoinSet::new();

                    for index in 0..request_count {
                        let group = index / 2;
                        let shared_group = pattern == "keyed";
                        let execution_id = if shared_group { group } else { index };
                        let mut request_view = payload_view.clone();
                        request_view.execution = ExecutionRef::new(
                            format!("admission-{pattern}-{clients}-{execution_id}"),
                            "run-0",
                        )
                        .expect("execution");
                        let mut request = StartRequest::new(request_view, Vec::new());
                        if initial_jobs > 0 {
                            let mut start_job = job(&format!("admission-{index}"));
                            start_job.execution = request.view.execution.clone();
                            request.jobs.push(start_job);
                        }
                        if pattern != "keyless" {
                            let key = if pattern == "same-key" {
                                "admission-one-shared-key".to_string()
                            } else if pattern == "keyed" {
                                format!("admission-key-{group}")
                            } else {
                                format!("admission-unrelated-{index}")
                            };
                            request.idempotency =
                                Idempotency::Key(IdempotencyKey::new(key).expect("key"));
                            request.fingerprint = Some(fingerprint.clone());
                        }
                        let store = store.clone();
                        starts.spawn(async move {
                            store
                                .start(&context(), request)
                                .await
                                .expect("benchmark start")
                        });
                    }

                    while starts.join_next().await.is_some() {}
                    let wait = buckets(&store.start_admission_lock_samples.wait_ns);
                    let hold = buckets(&store.start_admission_lock_samples.hold_ns);
                    writeln!(stdout().lock(), "pattern={pattern} clients={clients} payload_bytes={payload_bytes} initial_jobs={initial_jobs} wait_ns={wait:?} hold_ns={hold:?}").expect("write the benchmark row");
                }
            }
        }
    }
}

fn view_with_timeline(length: usize) -> ExecutionView {
    let mut view = view();
    view.timeline = Arc::new(Timeline::from(
        (0..length)
            .map(|index| TimelineEntry {
                node_id: format!("history-{index}"),
                ..TimelineEntry::default()
            })
            .collect::<Vec<_>>(),
    ));
    view
}

fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut value = *state;
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

#[test]
fn delta_materialization_matches_with_shared_and_unique_timeline_handles() {
    for seed in 0..1_000_u64 {
        // Arrange
        let mut state = seed;
        let history = (splitmix(&mut state) % 9) as usize;
        let appended = 1 + (splitmix(&mut state) % 5) as usize;
        let before = view_with_timeline(history);
        let mut after = before.clone();
        after.revision += 1;
        for index in 0..appended {
            after.timeline_mut().push(TimelineEntry {
                node_id: format!("appended-{index}"),
                ..TimelineEntry::default()
            });
        }
        let build_delta = || {
            TransitionDelta::from_transition(
                &before,
                &after,
                "differential",
                before.execution.clone(),
                None,
                None,
                None,
            )
            .expect("transition delta")
        };
        let held_by_a_reader = view_with_timeline(history);
        let shared_base = held_by_a_reader.clone();
        let unique_base = view_with_timeline(history);

        // Act
        let shared = build_delta()
            .materialize_owned_recoverable_move(shared_base)
            .expect("materialize with a shared timeline handle");
        let unique = build_delta()
            .materialize_owned_recoverable_move(unique_base)
            .expect("materialize with a unique timeline handle");

        // Assert
        assert_eq!(shared.timeline.len(), history + appended, "seed {seed}");
        assert_eq!(
            serde_json::to_value(&*shared.timeline).expect("shared timeline"),
            serde_json::to_value(&*unique.timeline).expect("unique timeline"),
            "seed {seed}"
        );
        assert_eq!(
            serde_json::to_value(&*shared.timeline).expect("shared timeline"),
            serde_json::to_value(&*after.timeline).expect("after timeline"),
            "seed {seed}"
        );
        assert_eq!(
            shared.timeline_boundary, unique.timeline_boundary,
            "seed {seed}"
        );
        assert_eq!(shared.revision, unique.revision, "seed {seed}");
        assert_eq!(held_by_a_reader.timeline.len(), history, "seed {seed}");
    }
}

#[test]
fn chained_delta_materialization_matches_with_and_without_live_readers() {
    for seed in 0..1_000_u64 {
        // Arrange
        let mut state = seed;
        let transitions = 1 + (splitmix(&mut state) % 12) as usize;
        let mut expected = view_with_timeline((splitmix(&mut state) % 5) as usize);
        let mut unique = expected.clone();
        let mut observed = expected.clone();
        let mut snapshots = Vec::new();

        for step in 0..transitions {
            let before = expected.clone();
            expected.revision += 1;
            for index in 0..1 + (splitmix(&mut state) % 4) as usize {
                expected.timeline_mut().push(TimelineEntry {
                    node_id: format!("step-{step}-{index}"),
                    ..TimelineEntry::default()
                });
            }
            let build_delta = || {
                TransitionDelta::from_transition(
                    &before,
                    &expected,
                    "differential",
                    before.execution.clone(),
                    None,
                    None,
                    None,
                )
                .expect("transition delta")
            };

            // Act
            snapshots.push((observed.clone(), observed.timeline.len()));
            observed = build_delta()
                .materialize_owned_recoverable_move(observed)
                .expect("materialize with a live reader");
            unique = build_delta()
                .materialize_owned_recoverable_move(unique)
                .expect("materialize without a reader");
        }

        // Assert
        let expected_timeline =
            serde_json::to_value(&*expected.timeline).expect("expected timeline");
        assert_eq!(
            serde_json::to_value(&*observed.timeline).expect("observed timeline"),
            expected_timeline,
            "seed {seed}"
        );
        assert_eq!(
            serde_json::to_value(&*unique.timeline).expect("unique timeline"),
            expected_timeline,
            "seed {seed}"
        );
        assert_eq!(observed.revision, expected.revision, "seed {seed}");
        assert_eq!(unique.revision, expected.revision, "seed {seed}");
        assert_eq!(
            observed.timeline_boundary, unique.timeline_boundary,
            "seed {seed}"
        );
        for (snapshot, length) in &snapshots {
            assert_eq!(snapshot.timeline.len(), *length, "seed {seed}");
        }
    }
}

#[tokio::test]
async fn volatile_revision_check_matches_without_loading_a_view_copy() {
    let store = VolatileExecutionStore::new(None);
    let context = context();
    let execution = execution();
    let revision = view().revision;
    store.restore_view(view()).expect("restore view");

    assert!(
        store
            .view_revision_matches(&context, &execution, revision)
            .await
            .expect("revision check")
    );
    assert!(
        !store
            .view_revision_matches(&context, &execution, revision + 1)
            .await
            .expect("different revision check")
    );
    assert_eq!(store.loads.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn volatile_delivery_view_matches_the_loaded_view_without_loading_a_copy() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let context = context();
    let execution = execution();
    store.restore_view(view()).expect("restore view");
    let missing = ExecutionRef::new("missing", "run-0").expect("missing execution");

    // Act
    let delivery = store
        .load_delivery_view(&context, &execution)
        .await
        .expect("delivery view")
        .expect("present execution");
    let absent = store
        .load_delivery_view(&context, &missing)
        .await
        .expect("missing delivery view");

    // Assert
    assert_eq!(store.loads.load(Ordering::Relaxed), 0);
    let loaded = store
        .load(&context, &execution)
        .await
        .expect("load")
        .expect("loaded view");
    let expected = ExecutionDeliveryView::from_view(&loaded).expect("expected delivery view");
    assert_eq!(delivery.status, expected.status);
    assert_eq!(delivery.deployment, expected.deployment);
    assert!(Arc::ptr_eq(&delivery.definition, &loaded.definition));
    assert!(absent.is_none());
}

fn control_identity(project_id: &str, execution_id: &str) -> ControlReceiptIdentity {
    ControlReceiptIdentity {
        scope: ProductScope::new("org", project_id, "test").expect("scope"),
        execution: ExecutionRef::new(execution_id, "run-0").expect("execution"),
        command_id: "command-1".into(),
    }
}

#[tokio::test]
async fn scoped_control_receipts_fingerprint_requests_and_fence_reclaimed_claims() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let identity = control_identity("project-a", "execution-a");
    let request = ControlReceiptClaimRequest {
        identity: identity.clone(),
        fingerprint: "sha256:first".into(),
        owner_id: "host-1".into(),
        lease_ms: 1,
    };
    // Act
    let ControlReceiptClaimOutcome::Claimed { claim: first } = store
        .claim_scoped_control_receipt(request.clone())
        .await
        .expect("claim")
    else {
        panic!("first request should own the claim");
    };

    // Assert
    assert!(matches!(
        store
            .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                fingerprint: "sha256:different".into(),
                owner_id: "host-2".into(),
                ..request.clone()
            })
            .await
            .expect("conflict lookup"),
        ControlReceiptClaimOutcome::Conflict { .. }
    ));

    let second = timeout(
        Duration::from_secs(5),
        Settle::until(|| async {
            match store
                .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                    owner_id: "host-2".into(),
                    lease_ms: 10_000,
                    ..request.clone()
                })
                .await
                .expect("reclaim")
            {
                ControlReceiptClaimOutcome::Claimed { claim } => Some(claim),
                _ => None,
            }
        }),
    )
    .await
    .expect("expired claim should be reclaimed");
    assert!(second.fence > first.fence);
    assert!(matches!(
        store.persist_scoped_control_receipt(&first, b"stale").await,
        Err(CoreError::ExecutionConflict)
    ));
    store
        .persist_scoped_control_receipt(&second, b"receipt")
        .await
        .expect("persist");
    assert_eq!(
        store
            .lookup_scoped_control_receipt(&identity)
            .await
            .expect("lookup"),
        Some(ControlReceiptRecord {
            fingerprint: "sha256:first".into(),
            receipt: b"receipt".to_vec(),
            applied_revision: None,
            applied_at: None,
        })
    );

    assert!(matches!(
        store
            .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                owner_id: "host-3".into(),
                ..request.clone()
            })
            .await
            .expect("duplicate lookup"),
        ControlReceiptClaimOutcome::Existing { .. }
    ));
    assert!(matches!(
        store
            .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                fingerprint: "sha256:different".into(),
                owner_id: "host-4".into(),
                ..request
            })
            .await
            .expect("dedupe conflict"),
        ControlReceiptClaimOutcome::Conflict { .. }
    ));
    let report = store
        .purge_execution(&context(), &identity.execution, PurgeScope::Everything)
        .await
        .expect("purge scoped receipt");
    assert_eq!(report.receipts_removed, 1);
    assert!(
        store
            .lookup_scoped_control_receipt(&identity)
            .await
            .expect("lookup purged receipt")
            .is_none()
    );
}

#[tokio::test]
async fn manual_queue_releases_delays_and_scheduled_wakes_at_authority_time() {
    // Arrange
    let start = Utc
        .timestamp_opt(1_700_000_000, 0)
        .single()
        .expect("fixed test time");
    let clock = Arc::new(VolatileClock::at(start));
    let mut context = NodeContext::new();
    context.clock = clock.clone();
    let queue = VolatileJobQueue::new_with_manual_time(4);
    let scheduler = VolatileScheduler::new(queue.clone(), Some(clock.clone()));
    queue
        .enqueue_after(&context, job("backoff"), Duration::from_secs(2))
        .await
        .expect("backoff is enqueued");
    SchedulerAdapter::schedule(
        &*scheduler,
        &context,
        None,
        ScheduleRequest {
            execution: execution(),
            invocation_id: "inv-delay".into(),
            node_id: "delay".into(),
            node: NodeDefinition {
                id: "delay".into(),
                ..NodeDefinition::default()
            },
            wake_at: start + ChronoDuration::seconds(5),
            payload: JsonMap::new(),
        },
    )
    .await
    .expect("timer wake is scheduled");

    // Act and assert: work stays suspended until its deadline.
    assert_eq!(
        queue.next_due_at(),
        Some(start + ChronoDuration::seconds(2))
    );
    assert!(
        queue
            .receive_batch(&context, 4)
            .await
            .expect("queue poll")
            .is_empty()
    );
    clock.advance_to(start + ChronoDuration::seconds(2));
    let backoff = queue
        .receive_batch(&context, 4)
        .await
        .expect("due backoff delivery");
    assert_eq!(backoff.len(), 1);
    assert_eq!(backoff[0].job.node.id, "backoff");

    clock.advance_to(start + ChronoDuration::seconds(5));
    let timer = queue
        .receive_batch(&context, 4)
        .await
        .expect("due timer delivery");
    assert_eq!(timer.len(), 1);
    assert_eq!(timer[0].job.node.id, "delay");
}

#[tokio::test]
async fn full_queue_rejects_new_start_without_creating_an_execution() {
    // Arrange
    let queue = VolatileJobQueue::new(1);
    queue.push(job("filling")).expect("queue filled");
    let store = VolatileExecutionStore::new(Some(queue.clone()));

    // Act
    let result = store
        .start(
            &context(),
            StartRequest::new(view(), vec![job("new-start")]),
        )
        .await;

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::HostQueueFull {
            queue_depth: 1,
            capacity: 1,
            waited_ms,
        }) if waited_ms >= 250
    ));
    assert_eq!(store.execution_count(), 0);
    assert_eq!(queue.pending(), 1);
}

#[tokio::test]
async fn concurrent_duplicate_starts_count_wasted_view_premeasurement() {
    let queue = VolatileJobQueue::new(1);
    queue.push(job("filling")).expect("fill queue");
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut large_view = view();
    large_view.event = Arc::new(
        json!({"payload": "x".repeat(8_192)})
            .as_object()
            .cloned()
            .expect("event object"),
    );
    let expected_wasted_bytes = execution_payload_bytes(&large_view);
    let mut starts = JoinSet::new();

    for label in ["first-start", "second-start"] {
        let store = store.clone();
        let request_view = large_view.clone();
        starts.spawn(async move {
            store
                .start(
                    &context(),
                    StartRequest::new(request_view, vec![job(label)]),
                )
                .await
                .expect("start request")
        });
    }
    TaskYieldNow().await;
    TaskYieldNow().await;

    let filling = queue
        .receive_batch(&context(), 1)
        .await
        .expect("dequeue filling job")
        .pop()
        .expect("filling delivery");
    filling
        .control
        .ack(&context())
        .await
        .expect("acknowledge filling job");

    let winner = timeout(Duration::from_secs(1), starts.join_next())
        .await
        .expect("one start creates the execution")
        .expect("winner task")
        .expect("winner start");
    assert_eq!(winner.outcome, InvocationOutcome::Created);
    assert_eq!(queue.pending(), 1);

    let queued_start = queue
        .receive_batch(&context(), 1)
        .await
        .expect("dequeue created start job")
        .pop()
        .expect("queued start job");
    queued_start
        .control
        .ack(&context())
        .await
        .expect("acknowledge created start job");

    let duplicate = timeout(Duration::from_secs(1), starts.join_next())
        .await
        .expect("duplicate start proceeds after queue capacity is released")
        .expect("duplicate task")
        .expect("duplicate start");
    assert_eq!(duplicate.outcome, InvocationOutcome::Deduplicated);
    assert_eq!(queue.pending(), 0);
    assert_eq!(
        store
            .premeasured_start_view_bytes_wasted
            .load(Ordering::Relaxed),
        expected_wasted_bytes
    );
}

#[tokio::test]
async fn retained_payload_admission_counts_views_and_jobs_and_recovers_after_purge() {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut large_view = view();
    large_view.event = Arc::new(
        json!({"payload": "x".repeat(1_024)})
            .as_object()
            .cloned()
            .unwrap(),
    );
    store.set_retained_payload_limit(Some(128));

    let rejected = store
        .start(
            &context(),
            StartRequest::new(large_view.clone(), vec![job("pending")]),
        )
        .await;

    assert!(matches!(
        rejected,
        Err(CoreError::HostMemoryPressure {
            retained_payload_bytes: 0,
            limit: 128,
        })
    ));
    assert_eq!(store.execution_count(), 0);
    assert_eq!(queue.pending(), 0);
    assert_eq!(store.retained_payload_bytes(), 0);

    store.set_retained_payload_limit(Some(4_096));
    let started = store
        .start(
            &context(),
            StartRequest::new(large_view.clone(), vec![job("pending")]),
        )
        .await
        .expect("start within retained payload limit");
    let with_queued_job = store.retained_payload_bytes();

    assert!(with_queued_job > 1_024);
    assert_eq!(queue.pending(), 1);
    let delivered = queue
        .receive_batch(&context(), 1)
        .await
        .expect("dequeue pending job")
        .pop()
        .expect("delivery");
    assert_eq!(store.retained_payload_bytes(), with_queued_job);
    delivered
        .control
        .ack(&context())
        .await
        .expect("acknowledge completed delivery");
    assert!(store.retained_payload_bytes() < with_queued_job);

    store
        .purge_execution(&context(), &started.execution, PurgeScope::Everything)
        .await
        .expect("purge retained execution");
    assert_eq!(store.retained_payload_bytes(), 0);
}

#[tokio::test]
async fn retained_payload_budget_matches_accounted_views_and_jobs_after_every_commit() {
    for seed in 0..1_000_u64 {
        // Arrange
        let mut state = seed;
        let queue = VolatileJobQueue::new(16);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let execution = execution();
        let mut start_view = view();
        start_view.event = Arc::new(
            json!({"payload": "e".repeat((splitmix(&mut state) % 512) as usize)})
                .as_object()
                .cloned()
                .expect("event object"),
        );
        start_view.nodes_mut().insert(
            "node".into(),
            NodeState {
                name: "node".into(),
                status: NodeStatus::Pending,
                ..NodeState::default()
            },
        );
        let start_jobs = (0..splitmix(&mut state) % 4)
            .map(|index| job(&format!("start-{index}")))
            .collect::<Vec<_>>();
        let start_job_count = start_jobs.len();
        let commits = 1 + (splitmix(&mut state) % 6) as usize;
        let claim = |invocation: String| NodeClaimRequest {
            execution: execution.clone(),
            node: "node".into(),
            invocation_id: invocation,
            generation: 0,
            owner_id: "owner".into(),
            engine_instance_id: Some("engine".into()),
            engine_epoch: Some(1),
            fencing_token: None,
            now: Utc
                .timestamp_opt(1_700_000_000, 0)
                .single()
                .expect("fixed test time"),
            lease_duration: Duration::from_secs(30),
        };

        // Act
        store
            .start(&context(), StartRequest::new(start_view, start_jobs))
            .await
            .expect("start");
        let (_, accounted_at_start) = store
            .accounted_view_payload_bytes(&execution)
            .expect("stored view");
        let start_job_bytes = store.retained_payload_bytes() - accounted_at_start;
        let mut observed = Vec::with_capacity(commits);
        for index in 0..commits {
            if splitmix(&mut state).is_multiple_of(2) {
                store
                    .claim(&context(), claim(format!("claim-{index}")))
                    .await
                    .expect("claim");
            }
            let (current, _) = store
                .accounted_view_payload_bytes(&execution)
                .expect("stored view");
            let mut next = current.clone();
            next.revision += 1;
            let output_name = format!("output-{}", splitmix(&mut state) % 3);
            let output_len = (splitmix(&mut state) % 2_048) as usize;
            next.nodes_mut().insert(
                output_name.clone(),
                NodeState {
                    name: output_name,
                    status: NodeStatus::Succeeded,
                    output: Arc::new(
                        json!({"value": "o".repeat(output_len)})
                            .as_object()
                            .cloned()
                            .expect("output object"),
                    ),
                    ..NodeState::default()
                },
            );
            store
                .commit(
                    &context(),
                    NormalizedTransition {
                        transition_id: format!("commit-{index}"),
                        execution: execution.clone(),
                        invocation_id: None,
                        fencing_token: None,
                        engine_instance_id: None,
                        engine_epoch: None,
                        expected_revision: current.revision,
                        view: next,
                        jobs: Vec::new(),
                        events: Vec::new(),
                        state_mutation: None,
                        value: (),
                    },
                )
                .await
                .expect("commit");
            let (stored, accounted) = store
                .accounted_view_payload_bytes(&execution)
                .expect("stored view");
            observed.push((
                store.retained_payload_bytes(),
                accounted,
                execution_payload_bytes(&stored),
            ));
        }
        store
            .claim(&context(), claim("claim-after-commits".into()))
            .await
            .expect("claim after commits");
        let deliveries = queue
            .receive_batch(&context(), 16)
            .await
            .expect("receive start jobs");
        for delivery in &deliveries {
            delivery.control.ack(&context()).await.expect("ack");
        }
        let (_, accounted_after_ack) = store
            .accounted_view_payload_bytes(&execution)
            .expect("stored view");
        let retained_after_ack = store.retained_payload_bytes();
        store
            .purge_execution(&context(), &execution, PurgeScope::Everything)
            .await
            .expect("purge");

        // Assert
        assert_eq!(deliveries.len(), start_job_count, "seed {seed}");
        assert!(start_job_count == 0 || start_job_bytes > 0, "seed {seed}");
        for (retained, accounted, recomputed) in observed {
            assert_eq!(accounted, recomputed, "seed {seed}");
            assert_eq!(retained, accounted + start_job_bytes, "seed {seed}");
        }
        assert_eq!(retained_after_ack, accounted_after_ack, "seed {seed}");
        assert_eq!(store.retained_payload_bytes(), 0, "seed {seed}");
    }
}

#[tokio::test]
async fn terminal_purge_removes_execution_bookkeeping_and_preserves_external_obligations() {
    // Arrange
    let execution = execution();
    let other_execution = ExecutionRef::new("other-execution", "run-0").expect("execution");
    let shared_state = VolatileStateStore::new();
    let shared_scope = StateScope::Namespace(NamespaceStateScope {
        namespace: "test".into(),
        environment: "local".into(),
        name: "shared".into(),
    });
    let shared_key = StateKey::user("counter").expect("shared state key");
    shared_state
        .apply(
            &context(),
            StateMutation {
                scope: shared_scope.clone(),
                operations: vec![StateOperation::Set {
                    key: shared_key.clone(),
                    value: json!(7),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("write shared state");
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    store.restore_view(view()).expect("restore execution view");
    store
        .idempotency
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(
            "request-key".into(),
            VolatileIdempotencyReceipt {
                execution: execution.clone(),
                fingerprint: RequestFingerprint::new(format!("sha256:{}", "a".repeat(64)))
                    .expect("fingerprint"),
            },
        );
    store
        .idempotency_by_execution
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(execution.clone())
        .or_default()
        .insert("request-key".into());
    store.insert_claim_for_testing(NodeClaim {
        execution: execution.clone(),
        node: "node".into(),
        invocation_id: "active-invocation".into(),
        generation: 1,
        owner_id: "worker".into(),
        engine_instance_id: Some("engine".into()),
        engine_epoch: Some(1),
        fencing_token: FencingToken(7),
        expires_at: Utc::now() + ChronoDuration::seconds(30),
    });
    let mut publish_event = job("publish-event");
    publish_event.kind = JobKind::PublishEvent;
    queue.push(job("stale-run")).expect("stale job enqueued");
    queue.push(publish_event).expect("publish event enqueued");
    let mut unrelated = job("unrelated-run");
    unrelated.execution = other_execution.clone();
    queue.push(unrelated).expect("unrelated job enqueued");
    store
        .deliveries
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(execution.clone())
        .or_default()
        .insert(
            "outbox-delivery".into(),
            EventDelivery {
                delivery_id: "outbox-delivery".into(),
                event: RuntimeEvent {
                    execution: execution.clone(),
                    ..RuntimeEvent::default()
                },
                status: EventDeliveryStatus::Pending,
                ..EventDelivery::default()
            },
        );
    store
        .deliveries
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(execution.clone())
        .or_default()
        .insert(
            "completed-outbox-delivery".into(),
            EventDelivery {
                delivery_id: "completed-outbox-delivery".into(),
                event: RuntimeEvent {
                    execution: execution.clone(),
                    ..RuntimeEvent::default()
                },
                status: EventDeliveryStatus::Delivered,
                ..EventDelivery::default()
            },
        );
    store
        .flow_control_releases
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(
            (execution.clone(), "release-pending".into()),
            VolatileFlowControlRelease {
                created_at: Utc::now(),
                leased_until: None,
                acknowledged: false,
            },
        );

    // Act
    let report = store
        .purge_execution(&context(), &execution, PurgeScope::Everything)
        .await
        .expect("purge terminal execution");

    // Assert
    assert!(
        store
            .load(&context(), &execution)
            .await
            .expect("load")
            .is_none()
    );
    assert!(
        store
            .idempotency
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
    assert!(store.claims_empty_for_testing());
    {
        let jobs = queue.jobs.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(jobs.len(), 2);
        assert!(
            jobs.iter()
                .any(|job| matches!(&job.kind, JobKind::PublishEvent))
        );
        assert!(jobs.iter().any(|job| job.execution == other_execution));
    }
    assert_eq!(store.pending_outbox(), 1);
    assert_eq!(
        store
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len(),
        1
    );
    assert_eq!(store.pending_flow_control_releases(), 1);
    assert_eq!(
        shared_state
            .get(&context(), &shared_scope, &shared_key)
            .await
            .expect("read shared state")
            .expect("shared state remains")
            .value,
        json!(7)
    );
    assert!(report.result_removed);
    assert!(report.metadata_removed);
}

#[tokio::test]
async fn terminal_purge_invalidates_old_claims_without_reusing_fencing_tokens() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let execution = execution();
    let mut claim_view = view();
    claim_view.nodes_mut().insert(
        "node".into(),
        NodeState {
            name: "node".into(),
            status: NodeStatus::Pending,
            ..NodeState::default()
        },
    );
    store
        .start(&context(), StartRequest::new(claim_view.clone(), vec![]))
        .await
        .expect("start first generation");
    let now = Utc::now();
    let first_claim = store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution.clone(),
                node: "node".into(),
                invocation_id: "invocation".into(),
                generation: 0,
                owner_id: "owner".into(),
                engine_instance_id: Some("engine".into()),
                engine_epoch: Some(1),
                fencing_token: None,
                now,
                lease_duration: Duration::from_secs(30),
            },
        )
        .await
        .expect("claim first generation")
        .expect("first claim granted");

    // Act
    store
        .purge_execution(&context(), &execution, PurgeScope::Everything)
        .await
        .expect("purge first generation");
    claim_view.execution = execution.clone();
    store
        .start(&context(), StartRequest::new(claim_view, vec![]))
        .await
        .expect("start replacement generation");
    let second_claim = store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution.clone(),
                node: "node".into(),
                invocation_id: "invocation".into(),
                generation: 0,
                owner_id: "owner".into(),
                engine_instance_id: Some("engine".into()),
                engine_epoch: Some(1),
                fencing_token: None,
                now: now + ChronoDuration::milliseconds(1),
                lease_duration: Duration::from_secs(30),
            },
        )
        .await
        .expect("claim replacement generation")
        .expect("replacement claim granted");
    store
        .release_claim(
            &context(),
            NodeClaimRelease {
                execution: execution.clone(),
                invocation_id: "invocation".into(),
                owner_id: first_claim.owner_id.clone(),
                engine_instance_id: first_claim.engine_instance_id.clone(),
                engine_epoch: first_claim.engine_epoch,
                fencing_token: first_claim.fencing_token.clone(),
            },
        )
        .await
        .expect("stale release is ignored");

    // Assert
    assert!(second_claim.fencing_token.0 > first_claim.fencing_token.0);
    assert!(
        store
            .renew_claim(
                &context(),
                NodeClaimRenewal {
                    execution,
                    invocation_id: "invocation".into(),
                    owner_id: second_claim.owner_id,
                    engine_instance_id: second_claim.engine_instance_id,
                    engine_epoch: second_claim.engine_epoch,
                    fencing_token: second_claim.fencing_token,
                    now: now + ChronoDuration::milliseconds(2),
                    lease_duration: Duration::from_secs(30),
                },
            )
            .await
            .expect("renew replacement claim")
            .is_some(),
        "stale owner must not release the current lease"
    );
}

#[tokio::test]
async fn terminal_purge_releases_an_idempotency_key_for_a_new_execution() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let key = IdempotencyKey::new("reusable-key").expect("idempotency key");
    let fingerprint =
        RequestFingerprint::new(format!("sha256:{}", "b".repeat(64))).expect("fingerprint");
    let mut first_request = StartRequest::new(view(), Vec::new());
    first_request.idempotency = Idempotency::Key(key.clone());
    first_request.fingerprint = Some(fingerprint.clone());
    let first = store
        .start(&context(), first_request)
        .await
        .expect("create first generation");
    let mut active_duplicate_view = view();
    active_duplicate_view.execution =
        ExecutionRef::new("duplicate-request", "run-0").expect("execution");
    let mut duplicate_request = StartRequest::new(active_duplicate_view, Vec::new());
    duplicate_request.idempotency = Idempotency::Key(key.clone());
    duplicate_request.fingerprint = Some(fingerprint.clone());

    // Act
    let duplicate = store
        .start(&context(), duplicate_request)
        .await
        .expect("deduplicate active generation");
    store
        .purge_execution(&context(), &first.execution, PurgeScope::Everything)
        .await
        .expect("purge first generation");
    let mut next_view = view();
    next_view.execution = ExecutionRef::new("next-generation", "run-0").expect("execution");
    let mut next_request = StartRequest::new(next_view, Vec::new());
    next_request.idempotency = Idempotency::Key(key);
    next_request.fingerprint = Some(fingerprint);
    let next = store
        .start(&context(), next_request)
        .await
        .expect("reuse key after purge");

    // Assert
    assert_eq!(duplicate.execution, first.execution);
    assert_eq!(duplicate.outcome, InvocationOutcome::Deduplicated);
    assert_eq!(next.execution.execution_id, "next-generation");
    assert_eq!(next.outcome, InvocationOutcome::Created);
    assert_eq!(
        store
            .idempotency
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len(),
        1
    );
}

#[tokio::test]
async fn start_conflicting_idempotency_fingerprint_does_not_admit_payload_or_jobs() {
    let queue = VolatileJobQueue::new(4);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let key = IdempotencyKey::new("start-conflict").expect("idempotency key");
    let first_fingerprint =
        RequestFingerprint::new(format!("sha256:{}", "e".repeat(64))).expect("fingerprint");
    let conflicting_fingerprint =
        RequestFingerprint::new(format!("sha256:{}", "f".repeat(64))).expect("fingerprint");
    let mut first_view = view();
    first_view.execution = ExecutionRef::new("first-start", "run-0").expect("execution");
    let mut first_request = StartRequest::new(first_view, vec![job("first-start")]);
    first_request.idempotency = Idempotency::Key(key.clone());
    first_request.fingerprint = Some(first_fingerprint.clone());
    let first = store
        .start(&context(), first_request)
        .await
        .expect("create first request");
    let retained_after_first = store.retained_payload_bytes();
    let queued_after_first = queue.pending();

    let mut conflicting_view = view();
    conflicting_view.execution =
        ExecutionRef::new("conflicting-start", "run-0").expect("execution");
    let mut conflicting_request =
        StartRequest::new(conflicting_view, vec![job("conflicting-start")]);
    conflicting_request.idempotency = Idempotency::Key(key);
    conflicting_request.fingerprint = Some(conflicting_fingerprint);
    let conflict = store
        .start(&context(), conflicting_request)
        .await
        .expect("return fingerprint conflict");

    assert_eq!(conflict.execution, first.execution);
    assert_eq!(
        conflict.outcome,
        InvocationOutcome::Conflict {
            existing: first_fingerprint,
        }
    );
    assert_eq!(store.execution_count(), 1);
    assert_eq!(store.retained_payload_bytes(), retained_after_first);
    assert_eq!(queue.pending(), queued_after_first);
}

#[tokio::test]
async fn repeated_terminal_purges_keep_stateless_bookkeeping_bounded() {
    // Arrange
    let queue = VolatileJobQueue::new(512);
    let store = VolatileExecutionStore::new(Some(queue.clone()));

    // Act
    for index in 0..256 {
        let execution = ExecutionRef::new(format!("stress-{index}"), "run-0").expect("execution");
        let key = format!("stress-key-{index}");
        let fingerprint =
            RequestFingerprint::new(format!("sha256:{}", "c".repeat(64))).expect("fingerprint");
        let mut execution_view = view();
        execution_view.execution = execution.clone();
        let mut request = StartRequest::new(execution_view, Vec::new());
        request.idempotency = Idempotency::Key(IdempotencyKey::new(key).expect("idempotency key"));
        request.fingerprint = Some(fingerprint);
        store
            .start(&context(), request)
            .await
            .expect("start execution");
        store
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(execution.clone(), Vec::new());
        let mut pending_job = job(&format!("stress-{index}"));
        pending_job.execution = execution.clone();
        queue.push(pending_job).expect("stress job enqueued");
        store
            .purge_execution(&context(), &execution, PurgeScope::Everything)
            .await
            .expect("purge execution");
    }

    // Assert
    assert_eq!(store.execution_count(), 0);
    assert!(
        store
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
    assert!(
        store
            .idempotency
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
    assert!(
        queue
            .jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
}

#[tokio::test]
async fn concurrent_control_receipt_claims_have_a_single_owner() {
    let store = VolatileExecutionStore::new(None);
    let identity = control_identity("project-a", "execution-a");
    let outcomes = FutureJoinAll((0..16).map(|index| {
        let store = Arc::clone(&store);
        let identity = identity.clone();
        async move {
            store
                .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                    identity,
                    fingerprint: "sha256:same".into(),
                    owner_id: format!("host-{index}"),
                    lease_ms: 10_000,
                })
                .await
                .expect("concurrent claim")
        }
    }))
    .await;
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, ControlReceiptClaimOutcome::Claimed { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, ControlReceiptClaimOutcome::InProgress { .. }))
            .count(),
        15
    );
}

#[tokio::test]
async fn cancelling_a_control_receipt_waiter_allows_the_owner_to_release_and_reclaim() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let request = ControlReceiptClaimRequest {
        identity: control_identity("project-a", "execution-a"),
        fingerprint: "sha256:same".into(),
        owner_id: "owner-1".into(),
        lease_ms: 30_000,
    };
    let ControlReceiptClaimOutcome::Claimed { claim: owner_claim } = store
        .claim_scoped_control_receipt(request.clone())
        .await
        .expect("owner claim")
    else {
        panic!("first request should own the receipt claim");
    };
    let waiter_store = Arc::clone(&store);
    let waiter_request = ControlReceiptClaimRequest {
        owner_id: "waiter-1".into(),
        ..request.clone()
    };
    let (observed_waiting, waiting_observed) = SyncOneshotChannel();
    let waiter = tokio::spawn(async move {
        let outcome = waiter_store
            .claim_scoped_control_receipt(waiter_request)
            .await
            .expect("waiter claim lookup");
        assert!(matches!(
            outcome,
            ControlReceiptClaimOutcome::InProgress { .. }
        ));
        let _ = observed_waiting.send(());
        FuturePending::<()>().await;
    });
    waiting_observed
        .await
        .expect("waiter observed active owner");

    // Act
    waiter.abort();
    let waiter_result = waiter.await;
    store
        .release_scoped_control_receipt_claim(&owner_claim)
        .await
        .expect("release cancelled owner's claim");
    let replacement = store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            owner_id: "owner-2".into(),
            ..request
        })
        .await
        .expect("replacement owner claim");

    // Assert
    assert!(
        waiter_result
            .expect_err("waiter task must be cancelled")
            .is_cancelled()
    );
    assert!(matches!(
        replacement,
        ControlReceiptClaimOutcome::Claimed { claim }
            if claim.owner_id == "owner-2" && claim.fence > owner_claim.fence
    ));
}

#[tokio::test]
async fn completed_receipt_retention_never_prunes_active_control_claims() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let active_request = ControlReceiptClaimRequest {
        identity: control_identity("project-a", "active-execution"),
        fingerprint: "sha256:active".into(),
        owner_id: "active-owner".into(),
        lease_ms: 30_000,
    };
    let ControlReceiptClaimOutcome::Claimed {
        claim: active_claim,
    } = store
        .claim_scoped_control_receipt(active_request.clone())
        .await
        .expect("active control claim")
    else {
        panic!("active request should own its claim");
    };
    for index in 0..=MAX_CONTROL_RECEIPT_RECORDS {
        let identity = control_identity("project-a", &format!("completed-{index}"));
        let ControlReceiptClaimOutcome::Claimed { claim } = store
            .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                identity,
                fingerprint: format!("sha256:completed-{index}"),
                owner_id: "completed-owner".into(),
                lease_ms: 30_000,
            })
            .await
            .expect("completed receipt claim")
        else {
            panic!("unique completed receipt should be claimable");
        };
        store
            .persist_scoped_control_receipt(&claim, b"completed receipt")
            .await
            .expect("persist completed receipt");
    }

    // Act
    let active_again = store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            owner_id: "active-waiter".into(),
            ..active_request
        })
        .await
        .expect("query active control claim");

    // Assert
    assert!(matches!(
        active_again,
        ControlReceiptClaimOutcome::InProgress { fingerprint, .. }
            if fingerprint == active_claim.fingerprint
    ));
}

#[tokio::test]
async fn control_receipt_identity_isolated_by_scope_and_execution() {
    let store = VolatileExecutionStore::new(None);
    let first = store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            identity: control_identity("project-a", "execution-a"),
            fingerprint: "sha256:same".into(),
            owner_id: "host-1".into(),
            lease_ms: 10_000,
        })
        .await
        .expect("first claim");
    let second = store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            identity: control_identity("project-b", "execution-b"),
            fingerprint: "sha256:same".into(),
            owner_id: "host-1".into(),
            lease_ms: 10_000,
        })
        .await
        .expect("isolated claim");
    assert!(matches!(first, ControlReceiptClaimOutcome::Claimed { .. }));
    assert!(matches!(second, ControlReceiptClaimOutcome::Claimed { .. }));
}

#[tokio::test]
async fn control_receipt_identity_isolated_by_each_scope_and_execution_component() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let base = control_identity("project-a", "execution-a");
    let mut changed_namespace = base.clone();
    changed_namespace.scope.project_id = "project-b".into();
    let mut changed_environment = base.clone();
    changed_environment.scope.environment = "staging".into();
    let mut changed_execution_id = base.clone();
    changed_execution_id.execution.execution_id =
        ExecutionId::new("execution-b").expect("execution id");
    let mut changed_run_id = base.clone();
    changed_run_id.execution.run_id = RunId::new("run-1").expect("run id");
    let identities = [
        base,
        changed_namespace,
        changed_environment,
        changed_execution_id,
        changed_run_id,
    ];
    let expected_claims = identities.len();

    // Act
    let outcomes = FutureJoinAll(identities.into_iter().enumerate().map(|(index, identity)| {
        let store = Arc::clone(&store);
        async move {
            store
                .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                    identity,
                    fingerprint: "sha256:same".into(),
                    owner_id: format!("owner-{index}"),
                    lease_ms: 30_000,
                })
                .await
                .expect("claim under isolated identity")
        }
    }))
    .await;

    // Assert
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, ControlReceiptClaimOutcome::Claimed { .. }))
            .count(),
        expected_claims
    );
}

#[tokio::test]
async fn control_receipt_marker_recovers_after_uncertain_atomic_commit() {
    let store = VolatileExecutionStore::new(None);
    let before = view();
    store
        .restore_view(before.clone())
        .expect("restore execution");
    let identity = control_identity("project-a", &before.execution.execution_id);
    let ControlReceiptClaimOutcome::Claimed { claim } = store
        .claim_scoped_control_receipt(ControlReceiptClaimRequest {
            identity: identity.clone(),
            fingerprint: "sha256:pause".into(),
            owner_id: "host-1".into(),
            lease_ms: 10_000,
        })
        .await
        .expect("claim receipt")
    else {
        panic!("control request should acquire its claim");
    };

    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Paused;
    let mut stale_claim = claim.clone();
    stale_claim.fence += 1;
    let mut stale_delta = TransitionDelta::from_transition(
        &before,
        &after,
        "control:pause:stale",
        before.execution.clone(),
        None,
        None,
        None,
    )
    .expect("stale transition delta");
    stale_delta.control_receipt = Some(ControlReceiptCommit {
        claim: stale_claim,
        receipt_template: b"encoded receipt".to_vec(),
    });

    assert!(matches!(
        store
            .commit_delta(&context(), stale_delta, Effects::default())
            .await,
        Err(CoreError::InvalidFencing)
    ));
    assert_eq!(
        store
            .load(&context(), &before.execution)
            .await
            .expect("load unchanged execution")
            .expect("execution")
            .revision,
        before.revision
    );
    assert!(
        store
            .replay_events(&context(), &before.execution)
            .await
            .expect("read unchanged journal")
            .is_empty()
    );

    let mut delta = TransitionDelta::from_transition(
        &before,
        &after,
        "control:pause:current",
        before.execution.clone(),
        None,
        None,
        None,
    )
    .expect("transition delta");
    delta.control_receipt = Some(ControlReceiptCommit {
        claim,
        receipt_template: b"encoded receipt".to_vec(),
    });
    let injector = FaultInjector::default();
    injector.arm_once(FaultBarrier::AfterCommitDelta);
    store.set_fault_injector(injector);
    assert!(matches!(
        store
            .commit_delta(&context(), delta, Effects::default())
            .await,
        Err(CoreError::Store { reason: message }) if message.contains("after_commit_delta")
    ));

    let receipt = store
        .lookup_scoped_control_receipt(&identity)
        .await
        .expect("lookup committed receipt")
        .expect("receipt marker");
    assert_eq!(receipt.fingerprint, "sha256:pause");
    assert_eq!(receipt.receipt, b"encoded receipt");
    assert_eq!(receipt.applied_revision, Some(after.revision));
    assert_eq!(receipt.applied_at, after.metadata.now);
    let journal = store
        .replay_events(&context(), &before.execution)
        .await
        .expect("read committed journal");
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0].revision, after.revision);
}

#[tokio::test]
async fn queue_store_blob_and_event_doubles_cover_delivery_and_persistence_paths() {
    let queue = VolatileJobQueue::new(2);
    queue
        .enqueue(&context(), job("one"))
        .await
        .expect("enqueue");
    assert_eq!(queue.pending(), 1);
    let delivery = queue
        .receive_batch(&context(), 1)
        .await
        .expect("receive")
        .pop()
        .expect("delivery");
    delivery
        .control
        .retry(
            &context(),
            &CoreError::Message {
                message: "retry".into(),
            },
            Duration::ZERO,
        )
        .await
        .expect("retry");
    let delivery = queue
        .receive_batch(&context(), 1)
        .await
        .expect("receive again")
        .pop()
        .expect("delivery");
    delivery.control.ack(&context()).await.expect("ack");
    assert!(queue.is_empty());
    queue.enqueue(&context(), job("a")).await.expect("fill");
    queue.enqueue(&context(), job("b")).await.expect("fill");
    assert!(matches!(
        queue.push(job("c")),
        Err(CoreError::HostQueueFull { .. })
    ));

    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let started = store
        .start(&context(), StartRequest::new(view(), vec![]))
        .await
        .expect("start");
    let duplicate = store
        .start(&context(), StartRequest::new(started.view.clone(), vec![]))
        .await
        .expect("duplicate");
    assert_eq!(duplicate.outcome, InvocationOutcome::Deduplicated);
    assert!(
        store
            .load(&context(), &execution())
            .await
            .expect("load")
            .is_some()
    );
    assert_eq!(
        store
            .replay_events_page(&context(), &execution(), None, 1)
            .await
            .expect("page")
            .events
            .len(),
        1
    );
    assert!(
        store
            .last_successful_execution("missing", Utc::now(), Utc::now())
            .await
            .expect("last")
            .is_none()
    );
    assert_eq!(store.sweep_outbox(&context()).await.expect("sweep"), 0);
    assert_eq!(
        store
            .compact_journal(
                &context(),
                &execution(),
                &SafePoint {
                    compactable_below: 0,
                    capabilities_lost: Vec::new(),
                    blocked_by: None,
                },
            )
            .await
            .expect("compact"),
        0
    );
    assert!(
        store
            .retention_marks(&context(), &execution())
            .await
            .expect("retention")
            .is_none()
    );
    let blob_store = VolatileBlobStore::new();
    let blob = blob_store
        .put_if_absent(
            &context(),
            BlobInput {
                bytes: b"payload".to_vec(),
                content_type: "application/json".into(),
                schema_version: 1,
            },
        )
        .await
        .expect("put");
    assert!(blob_store.contains_hash(&blob.hash));
    assert_eq!(
        blob_store.get(&context(), &blob).await.expect("get"),
        b"payload"
    );
    assert_eq!(
        blob_store
            .sweep_unreferenced(&context(), &BTreeSet::new(), Duration::ZERO)
            .await
            .expect("sweep blob"),
        1
    );
    assert!(blob_store.get(&context(), &blob).await.is_err());
    blob_store.delete(&context(), &blob).await.expect("delete");

    let queued = VolatileJobQueue::new(8);
    let scheduler = VolatileScheduler::new(queued.clone(), None);
    let scheduled_id = scheduler
        .schedule(
            &context(),
            None,
            ScheduleRequest {
                execution: execution(),
                invocation_id: "inv".into(),
                node_id: "node".into(),
                node: NodeDefinition {
                    id: "node".into(),
                    ..NodeDefinition::default()
                },
                wake_at: Utc::now(),
                payload: JsonMap::new(),
            },
        )
        .await
        .expect("schedule");
    scheduler
        .cancel(&context(), None, &scheduled_id)
        .await
        .expect("cancel schedule");
    assert_eq!(queued.len(), 1);

    let event_bus = VolatileEventBus::new(VolatileJobQueue::new(8));
    let event_request = EventWaitRequest {
        execution: execution(),
        invocation_id: "event-inv".into(),
        node_id: "node".into(),
        node: NodeDefinition {
            id: "node".into(),
            ..NodeDefinition::default()
        },
        event_name: "ready".into(),
        correlation_key: "corr".into(),
        timeout: Duration::from_secs(1),
        match_expression: None,
        payload: JsonMap::new(),
    };
    event_bus
        .register_wait(&context(), None, event_request)
        .await
        .expect("register wait");
    event_bus
        .deliver(
            &context(),
            "ready",
            "corr",
            JsonMap::from_iter([("ok".into(), json!(true))]),
        )
        .await
        .expect("deliver registered");
    let mut fallback_context = context();
    fallback_context.execution.execution = execution();
    fallback_context.execution.invocation_id = "inv-fallback".into();
    event_bus
        .deliver(&fallback_context, "other", "other", JsonMap::new())
        .await
        .expect("deliver fallback");
    event_bus
        .wait(&context(), None, "ready", "corr", Duration::ZERO)
        .await
        .expect("wait");
    event_bus
        .cancel_wait(&context(), None, "wait")
        .await
        .expect("cancel wait");
}

#[tokio::test]
async fn journal_only_purge_removes_events_and_preserves_execution_snapshot() {
    // Arrange
    let store = VolatileExecutionStore::new(None);
    let started = store
        .start(&context(), StartRequest::new(view(), vec![]))
        .await
        .expect("start execution");
    let execution = started.execution.clone();

    // Act
    let report = store
        .purge_execution(&context(), &execution, PurgeScope::JournalOnly)
        .await
        .expect("purge journal");

    // Assert
    assert_eq!(report.snapshots_removed, 0);
    assert!(!report.result_removed);
    assert!(
        store
            .load(&context(), &execution)
            .await
            .expect("load preserved snapshot")
            .is_some()
    );
    assert!(
        store
            .replay_events(&context(), &execution)
            .await
            .expect("read purged journal")
            .is_empty()
    );
}

#[tokio::test]
async fn owned_promise_settlement_requires_the_current_claim_and_replays_identically() {
    let claim_store = VolatileExecutionStore::new(None);
    let promise_store = VolatilePromiseStore::new_with_claim_store(claim_store.clone());
    let execution = execution();
    let promise = PromiseRef::new(execution.clone(), "owned").expect("promise");
    let mut context = context();
    context.execution.execution = execution.clone();
    context.execution.invocation_id = "owned-invocation".into();
    promise_store
        .create(&context, promise.clone(), None)
        .await
        .expect("create promise");
    let claim = NodeClaim {
        execution: execution.clone(),
        node: "node".into(),
        invocation_id: context.execution.invocation_id.clone(),
        generation: 0,
        owner_id: "test-engine".into(),
        engine_instance_id: Some("instance".into()),
        engine_epoch: Some(1),
        fencing_token: FencingToken::INITIAL.next(),
        expires_at: Utc::now() + ChronoDuration::seconds(30),
    };

    claim_store.insert_claim_for_testing(claim.clone());
    let first = promise_store
        .resolve_owned(&context, &claim, &promise, json!({"done": true}))
        .await
        .expect("settle with current claim");
    let replay = promise_store
        .resolve_owned(&context, &claim, &promise, json!({"done": true}))
        .await
        .expect("idempotent replay");
    let mut newer_claim = claim.clone();
    newer_claim.fencing_token = claim.fencing_token.next();
    claim_store.insert_claim_for_testing(newer_claim);
    let stale = promise_store
        .resolve_owned(&context, &claim, &promise, json!({"different": true}))
        .await;

    assert!(!first.duplicate);
    assert!(replay.duplicate);
    assert!(matches!(stale, Err(CoreError::ExecutionConflict)));
}

#[tokio::test]
async fn awakeable_escrow_is_idempotent_fenced_acknowledged_and_replay_recoverable() {
    let claim_store = VolatileExecutionStore::new(None);
    let promise_store = VolatilePromiseStore::new_with_claim_store(claim_store.clone());
    let execution = execution();
    let mut context = context();
    context.execution.execution = execution.clone();
    context.execution.invocation_id = "awakeable-invocation".into();
    let key = AwakeableTokenDeliveryKey {
        execution: execution.clone(),
        invocation_id: context.execution.invocation_id.clone(),
        command_index: 3,
    };
    let promise = PromiseRef::new(execution.clone(), "awakeable").expect("promise");
    let claim = NodeClaim {
        execution: execution.clone(),
        node: "code".into(),
        invocation_id: context.execution.invocation_id.clone(),
        generation: 0,
        owner_id: "test-engine".into(),
        engine_instance_id: Some("instance".into()),
        engine_epoch: Some(1),
        fencing_token: FencingToken::INITIAL.next(),
        expires_at: Utc::now() + ChronoDuration::seconds(30),
    };
    claim_store.insert_claim_for_testing(claim.clone());

    promise_store
        .create_awakeable_owned(
            &context,
            &claim,
            &key,
            promise.clone(),
            Some(Duration::from_secs(60)),
        )
        .await
        .expect("create escrow record");
    promise_store
        .create_awakeable_owned(
            &context,
            &claim,
            &key,
            promise,
            Some(Duration::from_secs(60)),
        )
        .await
        .expect("idempotent create");
    let first = promise_store
        .recover_awakeable_token_owned(&context, &claim, &key)
        .await
        .expect("recover token for current activation");
    promise_store
        .acknowledge_awakeable_delivery(&context, &key)
        .await
        .expect("ack after commit");
    let replay = promise_store
        .recover_awakeable_token_owned(&context, &claim, &key)
        .await
        .expect("recovery remains available after ack");
    assert_eq!(first, replay);

    let mut newer_claim = claim.clone();
    newer_claim.fencing_token = claim.fencing_token.next();
    claim_store.insert_claim_for_testing(newer_claim);
    assert!(matches!(
        promise_store
            .recover_awakeable_token_owned(&context, &claim, &key)
            .await,
        Err(CoreError::ExecutionConflict)
    ));
}

#[tokio::test]
async fn promise_human_lock_state_cache_and_mock_registry_doubles_cover_alternatives() {
    let promise_store = VolatilePromiseStore::new();
    let promise = PromiseRef::new(execution(), "promise").expect("promise");
    let (created, token) = promise_store
        .create(&context(), promise.clone(), Some(Duration::from_secs(1)))
        .await
        .expect("create");
    assert!(token.is_some());
    let (same, no_token) = promise_store
        .create(&context(), promise.clone(), None)
        .await
        .expect("duplicate create");
    assert_eq!(same.promise, created.promise);
    assert!(no_token.is_none());
    promise_store
        .await_promise(&context(), &promise, None)
        .await
        .expect("await");
    promise_store
        .resolve(&context(), &token.expect("token"), json!("value"))
        .await
        .expect("resolve");
    assert!(
        promise_store
            .peek(&context(), &promise)
            .await
            .expect("peek")
            .is_some()
    );
    let cancellable = PromiseRef::new(execution(), "cancellable").expect("cancellable");
    promise_store
        .create(&context(), cancellable.clone(), None)
        .await
        .expect("create cancellable");
    assert!(
        promise_store
            .cancel(&context(), &cancellable, "late")
            .await
            .expect("cancel")
    );
    assert!(
        promise_store
            .peek_composition(&context(), &PromiseCombinator::Promise(promise.clone()))
            .await
            .expect("composition")
            .is_none()
    );
    promise_store
        .await_composition(&context(), PromiseCombinator::Promise(promise.clone()))
        .await
        .expect("await composition");
    let rejected = PromiseRef::new(execution(), "rejected").expect("rejected promise");
    let (_, rejected_token) = promise_store
        .create(&context(), rejected, None)
        .await
        .expect("create rejected");
    promise_store
        .reject(
            &context(),
            &rejected_token.expect("rejected token"),
            ErrorEvent {
                code: ErrorCode::NodeFailed,
                phase: ErrorPhase::NodeRun,
                message: "rejected".into(),
                attempt: 1,
                behavior: None,
                next_attempt_at: None,
                details: JsonMap::new(),
            },
        )
        .await
        .expect("reject");
    assert!(
        promise_store
            .resolve(&context(), &PromiseToken::generate(), json!(null))
            .await
            .is_err()
    );

    let human_store = VolatileHumanTaskStore::new();
    let spec = HumanTaskSpec {
        task_id: "task".into(),
        title: "Task".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..HumanTaskSpec::default()
    };
    human_store
        .create_task(&context(), execution(), "node", &spec)
        .await
        .expect("create task");
    assert!(
        human_store
            .peek_task(&context(), &execution(), "task")
            .await
            .expect("peek task")
            .is_some()
    );
    human_store
        .complete_task(
            &context(),
            &execution(),
            "task",
            HumanTaskCompletion {
                input: json!({"approved": true}),
                ..HumanTaskCompletion::default()
            },
        )
        .await
        .expect("complete task");
    assert_eq!(
        human_store
            .list_tasks(&context(), &execution())
            .await
            .expect("list tasks")
            .len(),
        1
    );
    assert!(
        human_store
            .complete_task(
                &context(),
                &execution(),
                "missing",
                HumanTaskCompletion::default()
            )
            .await
            .is_err()
    );
    let expired = HumanTaskSpec {
        task_id: "expired".into(),
        title: "Expired".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..HumanTaskSpec::default()
    };
    human_store
        .create_task(&context(), execution(), "node", &expired)
        .await
        .expect("create expired");
    human_store
        .expire_task(&context(), &execution(), "expired")
        .await
        .expect("expire task");
    let cancelled = HumanTaskSpec {
        task_id: "cancelled".into(),
        title: "Cancelled".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..HumanTaskSpec::default()
    };
    human_store
        .create_task(&context(), execution(), "node", &cancelled)
        .await
        .expect("create cancelled");
    human_store
        .cancel_task(&context(), &execution(), "cancelled", "reason")
        .await
        .expect("cancel task");
    let rejected_spec = HumanTaskSpec {
        task_id: "rejected".into(),
        title: "Rejected".into(),
        form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
        ..HumanTaskSpec::default()
    };
    human_store
        .create_task(&context(), execution(), "node", &rejected_spec)
        .await
        .expect("create rejected task");
    human_store
        .reject_task(
            &context(),
            &execution(),
            "rejected",
            HumanTaskCompletion {
                reason: Some("no".into()),
                input: json!({"approved": false}),
                ..HumanTaskCompletion::default()
            },
        )
        .await
        .expect("reject task");
    human_store
        .await_task(&context(), &execution(), "task")
        .await
        .expect("await task");

    let lock = VolatileLockPort::new(VolatileJobQueue::new(2));
    let request = LockAcquireRequest {
        execution: execution(),
        invocation_id: "lock-inv".into(),
        node: NodeDefinition::default(),
        lock_key: "key".into(),
        owner_token: "owner".into(),
        ttl: Some(Duration::from_secs(1)),
        wait: None,
        expected_revision: None,
    };
    let acquired = lock
        .acquire_or_wait(&context(), request.clone())
        .await
        .expect("acquire");
    let waiting = lock
        .acquire_or_wait(&context(), request)
        .await
        .expect("wait");
    assert!(matches!(acquired, LockAcquireResult::Acquired { .. }));
    assert!(matches!(waiting, LockAcquireResult::Waiting { .. }));
    lock.release(&context(), "key", "owner", &FencingToken::INITIAL.next())
        .await
        .expect("release");
    lock.acquire_or_wait(
        &context(),
        LockAcquireRequest {
            execution: execution(),
            invocation_id: "owner-inv".into(),
            node: NodeDefinition::default(),
            lock_key: "owner-key".into(),
            owner_token: "owner".into(),
            ttl: None,
            wait: None,
            expected_revision: None,
        },
    )
    .await
    .expect("acquire owner lock");
    lock.cancel_wait(&context(), "wait")
        .await
        .expect("cancel lock wait");
    assert_eq!(
        lock.release_owner(&context(), &execution())
            .await
            .expect("release owner"),
        1
    );

    let state = VolatileStateStore::new();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("key").expect("key");
    let set = StateMutation {
        scope: scope.clone(),
        operations: vec![StateOperation::Set {
            key: key.clone(),
            value: json!({"seed": true}),
            expected_revision: None,
        }],
        fencing_token: None,
    };
    state.apply(&context(), set).await.expect("set state");
    assert!(
        state
            .get(&context(), &scope, &key)
            .await
            .expect("get state")
            .is_some()
    );
    assert!(
        state
            .fetch(&context(), &scope, &key, 1)
            .await
            .expect("fetch state")
            .is_some()
    );
    assert_eq!(
        state
            .get_many(&context(), &scope, SliceFromRef(&key))
            .await
            .expect("many state")
            .len(),
        1
    );
    assert_eq!(
        state
            .list_keys(&context(), &scope, None, 1)
            .await
            .expect("list state")
            .keys
            .len(),
        1
    );
    assert_eq!(
        state
            .load_state(&context(), &scope, StateHydration::KeysOnly)
            .await
            .expect("keys state")
            .values()
            .len(),
        0
    );
    state
        .apply(
            &context(),
            StateMutation {
                scope: scope.clone(),
                operations: vec![
                    StateOperation::Patch {
                        key: key.clone(),
                        patch: JsonMap::from_iter([("extra".into(), json!(true))]),
                        expected_revision: None,
                    },
                    StateOperation::Clear {
                        key: key.clone(),
                        expected_revision: None,
                    },
                ],
                fencing_token: None,
            },
        )
        .await
        .expect("patch clear");
    state
        .apply(
            &context(),
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: StateKey::user("clear-all").expect("clear-all key"),
                    value: json!(true),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("set clear-all state");
    state
        .apply(
            &context(),
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::ClearAll {
                    namespace: StateNamespace::User,
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("clear all");

    let cache = VolatileCache::new(None);
    assert!(!cache.exists(&context(), "key").await.expect("cache exists"));
    cache
        .set(&context(), "key", vec![1], ChronoDuration::seconds(1))
        .await
        .expect("cache set");
    assert_eq!(
        cache.get(&context(), "key").await.expect("cache get"),
        Some(vec![1])
    );
    assert!(cache.delete(&context(), "key").await.expect("cache delete"));
    assert!(
        !cache
            .delete(&context(), "key")
            .await
            .expect("cache delete absent")
    );

    let base: Arc<dyn Registry> = Arc::new(BuiltinRegistry::new());
    let registry = VolatileRegistry::new(Some(base), HashMap::new());
    assert!(registry.lookup("missing").is_none());
    assert!(!OperatorRegistry::contains_kind(&*registry, "missing"));
    assert!(registry.list_task_descriptors().is_empty());
    assert!(registry.catalog_entry("missing").is_none());
    assert!(!registry.catalog_fingerprint().is_empty());
    let registration_factory: NodeFactory = Arc::new(|| {
        Box::new(VolatileNode {
            base: None,
            mocks: HashMap::new(),
        })
    });
    registry
        .register_task(OperatorRegistration {
            descriptor: OperatorDescriptor {
                kind: "test.mock".into(),
                schema_version: 1,
                effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                ..OperatorDescriptor::default()
            },
            factory: registration_factory.clone(),
        })
        .expect("register task through base");
    registry
        .register("test.direct", registration_factory)
        .expect("register node through base");
    let delegated = registry.lookup("test.mock").expect("delegated factory")();
    assert!(delegated.spec().id.is_empty());
}

#[tokio::test]
async fn support_store_covers_claim_replay_success_and_event_delivery_lifecycles() {
    let clock = VolatileClock::default();
    let initial = clock.now();
    clock.set(initial + ChronoDuration::seconds(1));
    assert_eq!(clock.now(), initial + ChronoDuration::seconds(1));

    let queue = VolatileJobQueue::new(4);
    queue
        .enqueue_after(&context(), job("delayed"), Duration::ZERO)
        .await
        .expect("enqueue after");
    assert_eq!(
        queue
            .receive(&context())
            .await
            .expect("delivery")
            .job
            .node
            .id,
        "delayed"
    );

    let store = VolatileExecutionStore::new(Some(queue));
    let started = store
        .start(&context(), StartRequest::new(view(), vec![]))
        .await
        .expect("start");
    let mut successful = started.view.clone();
    successful.status = WorkflowStatus::Succeeded;
    successful.finished_at = Some(Utc::now());
    store.restore_view(successful).expect("successful view");
    let from = Utc::now() - ChronoDuration::minutes(1);
    let until = Utc::now() + ChronoDuration::minutes(1);
    assert!(
        store
            .last_successful_execution("support-tests", from, until)
            .await
            .expect("successful execution")
            .is_some()
    );

    let no_queue_store = VolatileExecutionStore::new(None);
    no_queue_store
        .start(&context(), StartRequest::new(view(), vec![job("no-queue")]))
        .await
        .expect("start without queue");

    let commit_store = VolatileExecutionStore::new(None);
    let commit_started = commit_store
        .start(&context(), StartRequest::new(view(), vec![]))
        .await
        .expect("commit start");
    let mut commit_view = commit_started.view.clone();
    commit_view.revision += 1;
    let committed = commit_store
        .commit(
            &context(),
            NormalizedTransition {
                transition_id: "support-transition".into(),
                execution: execution(),
                invocation_id: None,
                fencing_token: None,
                engine_instance_id: None,
                engine_epoch: None,
                expected_revision: commit_started.view.revision,
                view: commit_view,
                jobs: Vec::new(),
                events: Vec::new(),
                state_mutation: None,
                value: (),
            },
        )
        .await
        .expect("commit");
    assert!(committed.committed);
    assert_eq!(
        store
            .replay_events_page(&context(), &execution(), Some(0), 1)
            .await
            .expect("paged events")
            .events
            .len(),
        0
    );
    assert!(store.commit_batch(&context(), Vec::new()).await.is_empty());

    let mut claim_view = view();
    claim_view.nodes_mut().insert(
        "first".into(),
        NodeState {
            name: "first".into(),
            status: NodeStatus::Pending,
            ..NodeState::default()
        },
    );
    claim_view.nodes_mut().insert(
        "second".into(),
        NodeState {
            name: "second".into(),
            status: NodeStatus::Pending,
            ..NodeState::default()
        },
    );
    let claim_store = VolatileExecutionStore::new(None);
    claim_store.restore_view(claim_view).expect("claim view");
    let now = Utc::now();
    let first_claim = claim_store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution(),
                node: "first".into(),
                invocation_id: "first-invocation".into(),
                generation: 0,
                owner_id: "owner".into(),
                engine_instance_id: None,
                engine_epoch: None,
                fencing_token: None,
                now,
                lease_duration: Duration::from_secs(10),
            },
        )
        .await
        .expect("first claim")
        .expect("first claim granted");
    let second_claim = claim_store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution(),
                node: "second".into(),
                invocation_id: "second-invocation".into(),
                generation: 0,
                owner_id: "owner".into(),
                engine_instance_id: None,
                engine_epoch: None,
                fencing_token: None,
                now,
                lease_duration: Duration::from_secs(10),
            },
        )
        .await
        .expect("second claim")
        .expect("second claim granted");
    assert!(second_claim.fencing_token.0 > first_claim.fencing_token.0);
    assert!(
        claim_store
            .renew_claim(
                &context(),
                NodeClaimRenewal {
                    execution: execution(),
                    invocation_id: "second-invocation".into(),
                    owner_id: "owner".into(),
                    engine_instance_id: None,
                    engine_epoch: None,
                    fencing_token: second_claim.fencing_token.clone(),
                    now,
                    lease_duration: Duration::from_secs(20),
                },
            )
            .await
            .expect("renew")
            .is_some()
    );
    assert!(
        claim_store
            .renew_claim(
                &context(),
                NodeClaimRenewal {
                    execution: execution(),
                    invocation_id: "second-invocation".into(),
                    owner_id: "other-owner".into(),
                    engine_instance_id: None,
                    engine_epoch: None,
                    fencing_token: second_claim.fencing_token.clone(),
                    now,
                    lease_duration: Duration::from_secs(20),
                },
            )
            .await
            .expect("wrong owner")
            .is_none()
    );
    claim_store
        .release_claim(
            &context(),
            NodeClaimRelease {
                execution: execution(),
                invocation_id: "second-invocation".into(),
                owner_id: "owner".into(),
                engine_instance_id: None,
                engine_epoch: None,
                fencing_token: second_claim.fencing_token.clone(),
            },
        )
        .await
        .expect("release claim");

    let delivery_store = VolatileExecutionStore::new(None);
    delivery_store
        .enqueue_event_deliveries(
            &context(),
            vec![EventDelivery {
                delivery_id: "event-1".into(),
                event: RuntimeEvent::default(),
                ..EventDelivery::default()
            }],
        )
        .await
        .expect("enqueue event delivery");
    assert!(delivery_store.supports_event_delivery());
    let leased = delivery_store
        .lease_event_deliveries(&context(), now, Duration::from_secs(5), 1)
        .await
        .expect("lease event delivery");
    assert_eq!(leased.len(), 1);
    let mut delivered = leased[0].clone();
    delivered.status = EventDeliveryStatus::Delivered;
    delivery_store
        .settle_event_delivery(&context(), delivered)
        .await
        .expect("settle event delivery");
    let dead = EventDelivery {
        delivery_id: "event-dead".into(),
        event: RuntimeEvent::default(),
        status: EventDeliveryStatus::DeadLettered,
        ..EventDelivery::default()
    };
    delivery_store
        .settle_event_delivery(&context(), dead.clone())
        .await
        .expect("settle dead letter");
    assert_eq!(
        delivery_store
            .dead_lettered_events(&context())
            .await
            .unwrap()
            .len(),
        1
    );
    delivery_store.fail_event_delivery();
    assert!(delivery_store.supports_event_delivery());
    assert!(
        delivery_store
            .enqueue_event_deliveries(&context(), vec![dead])
            .await
            .is_err()
    );
    delivery_store.disable_event_delivery();
    assert!(!delivery_store.supports_event_delivery());

    let blobs = VolatileBlobStore::new();
    assert!(blobs.is_empty());
    assert_eq!(blobs.len(), 0);

    let empty_registry = VolatileRegistry::new(None, HashMap::new());
    assert!(
        empty_registry
            .catalog_fingerprint()
            .contains("without-base")
    );
    let registration_factory: NodeFactory = Arc::new(|| {
        Box::new(VolatileNode {
            base: None,
            mocks: HashMap::new(),
        })
    });
    let _ = registration_factory();
    assert!(
        OperatorRegistry::register_task(
            &*empty_registry,
            OperatorRegistration {
                descriptor: OperatorDescriptor::default(),
                factory: registration_factory,
            },
        )
        .is_err()
    );
    let register_factory: NodeFactory = Arc::new(|| {
        Box::new(VolatileNode {
            base: None,
            mocks: HashMap::new(),
        })
    });
    let _ = register_factory();
    assert!(Registry::register(&*empty_registry, "mock", register_factory,).is_err());
    let mock = empty_registry.lookup("mock").expect("empty mock factory")();
    assert!(mock.spec().id.is_empty());
    let mock_output = mock
        .run(
            &context(),
            ResolvedInput::default(),
            &NodeRuntime::default(),
        )
        .await
        .expect("mock fallback");
    assert!(matches!(mock_output, RunOutcome::Complete(_)));
}

#[tokio::test]
async fn pending_gate_is_durable_idempotent_and_releases_admission() {
    let store = VolatileExecutionStore::new(None);
    let mut execution_view = view();
    execution_view.metadata.namespace = "tenant".into();
    execution_view.metadata.environment = "test".into();
    execution_view.nodes_mut().insert(
        "node".into(),
        NodeState {
            name: "node".into(),
            status: NodeStatus::Pending,
            ..NodeState::default()
        },
    );
    store.restore_view(execution_view).expect("view");
    let scope = PendingGateScope::new("tenant", "test");
    let now = Utc::now();
    let wrong_scope = store
        .hold_pending_gate(
            &context(),
            PendingGateHoldRequest {
                execution: execution(),
                scope: PendingGateScope::new("other", "test"),
                gate_id: "gate-1".into(),
                reason: "cross-scope attempt".into(),
                expected_revision: 1,
                idempotency_key: "wrong-scope".into(),
                now,
            },
        )
        .await;
    assert_eq!(wrong_scope, Err(CoreError::ScopeNotFound));
    assert!(
        store
            .pending_gate(&context(), &execution())
            .await
            .expect("pending gate")
            .is_none()
    );
    let hold = store
        .hold_pending_gate(
            &context(),
            PendingGateHoldRequest {
                execution: execution(),
                scope: scope.clone(),
                gate_id: "gate-1".into(),
                reason: "awaiting operator input".into(),
                expected_revision: 1,
                idempotency_key: "hold-1".into(),
                now,
            },
        )
        .await
        .expect("hold");
    assert!(!hold.duplicate);
    assert_eq!(hold.gate.revision, 2);
    assert!(
        store
            .claim(
                &context(),
                NodeClaimRequest {
                    execution: execution(),
                    node: "node".into(),
                    invocation_id: "invocation".into(),
                    generation: 0,
                    owner_id: "owner".into(),
                    engine_instance_id: None,
                    engine_epoch: None,
                    fencing_token: None,
                    now,
                    lease_duration: Duration::from_secs(10),
                },
            )
            .await
            .is_err_and(|error| error == CoreError::PendingGateNotAdmissible)
    );

    let restored = VolatileExecutionStore::new(None);
    restored
        .restore_view(
            store
                .load(&context(), &execution())
                .await
                .expect("load")
                .expect("durable view"),
        )
        .expect("restore");
    let duplicate = restored
        .hold_pending_gate(
            &context(),
            PendingGateHoldRequest {
                execution: execution(),
                scope: scope.clone(),
                gate_id: "gate-1".into(),
                reason: "different retry text".into(),
                expected_revision: 99,
                idempotency_key: "hold-1".into(),
                now,
            },
        )
        .await
        .expect("duplicate hold");
    assert!(duplicate.duplicate);
    assert_eq!(duplicate.gate, hold.gate);

    let stale = restored
        .release_pending_gate(
            &context(),
            PendingGateReleaseRequest {
                execution: execution(),
                scope: scope.clone(),
                gate_id: "gate-1".into(),
                expected_revision: 1,
                idempotency_key: "release-stale".into(),
                now,
            },
        )
        .await;
    assert_eq!(stale, Err(CoreError::ExecutionConflict));

    let release = restored
        .release_pending_gate(
            &context(),
            PendingGateReleaseRequest {
                execution: execution(),
                scope,
                gate_id: "gate-1".into(),
                expected_revision: 2,
                idempotency_key: "release-1".into(),
                now,
            },
        )
        .await
        .expect("release");
    assert_eq!(release.gate.state, PendingGateState::Released);
    assert!(!release.duplicate);
    let admitted = restored
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution(),
                node: "node".into(),
                invocation_id: "invocation".into(),
                generation: 0,
                owner_id: "owner".into(),
                engine_instance_id: None,
                engine_epoch: None,
                fencing_token: None,
                now,
                lease_duration: Duration::from_secs(10),
            },
        )
        .await
        .expect("claim after release");
    assert!(admitted.is_some());
}

#[tokio::test]
async fn pending_gate_hold_rejects_running_execution_without_mutation() {
    let store = VolatileExecutionStore::new(None);
    let mut execution_view = view();
    execution_view.metadata.namespace = "tenant".into();
    execution_view.metadata.environment = "test".into();
    execution_view.nodes_mut().insert(
        "node".into(),
        NodeState {
            name: "node".into(),
            status: NodeStatus::Pending,
            ..NodeState::default()
        },
    );
    store.restore_view(execution_view).expect("view");
    let now = Utc::now();
    store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution(),
                node: "node".into(),
                invocation_id: "invocation".into(),
                generation: 0,
                owner_id: "owner".into(),
                engine_instance_id: None,
                engine_epoch: None,
                fencing_token: None,
                now,
                lease_duration: Duration::from_secs(10),
            },
        )
        .await
        .expect("claim")
        .expect("claim granted");
    let result = store
        .hold_pending_gate(
            &context(),
            PendingGateHoldRequest {
                execution: execution(),
                scope: PendingGateScope::new("tenant", "test"),
                gate_id: "gate-1".into(),
                reason: "should fail".into(),
                expected_revision: 1,
                idempotency_key: "hold-1".into(),
                now,
            },
        )
        .await;
    assert_eq!(result, Err(CoreError::PendingGateNotAdmissible));
    assert!(
        store
            .pending_gate(&context(), &execution())
            .await
            .expect("pending gate")
            .is_none()
    );
}

#[tokio::test]
async fn expired_engine_claim_cannot_commit_after_recovery_assigns_new_fence() {
    let store = VolatileExecutionStore::new(None);
    let mut before = view();
    before.nodes_mut().insert(
        "node".into(),
        NodeState {
            name: "node".into(),
            status: NodeStatus::Pending,
            ..NodeState::default()
        },
    );
    store.restore_view(before.clone()).expect("view");
    let first_now = chrono::DateTime::UNIX_EPOCH;
    let first = store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution(),
                node: "node".into(),
                invocation_id: "invocation".into(),
                generation: 0,
                owner_id: "engine-a".into(),
                engine_instance_id: Some("host/boot-a".into()),
                engine_epoch: Some(1),
                fencing_token: None,
                now: first_now,
                lease_duration: Duration::from_secs(4),
            },
        )
        .await
        .expect("first claim")
        .expect("first claim granted");
    let recovery_now = first_now + ChronoDuration::seconds(5);
    let second = store
        .claim(
            &context(),
            NodeClaimRequest {
                execution: execution(),
                node: "node".into(),
                invocation_id: "invocation".into(),
                generation: 0,
                owner_id: "engine-b".into(),
                engine_instance_id: Some("host/boot-b".into()),
                engine_epoch: Some(2),
                fencing_token: None,
                now: recovery_now,
                lease_duration: Duration::from_secs(4),
            },
        )
        .await
        .expect("recovered claim")
        .expect("recovered claim granted");
    assert!(second.fencing_token.0 > first.fencing_token.0);

    let mut after = before.clone();
    after.revision = before.revision + 1;
    after.metadata.now = Some(recovery_now);
    let mut stale = TransitionDelta::from_transition(
        &before,
        &after,
        "stale-transition",
        execution(),
        Some("invocation".into()),
        Some(first.fencing_token.clone()),
        None,
    )
    .expect("stale delta");
    stale.engine_instance_id = Some("host/boot-a".into());
    stale.engine_epoch = Some(1);
    assert!(matches!(
        store
            .commit_delta(&context(), stale, Effects::default())
            .await,
        Err(CoreError::InvalidFencing)
    ));

    let mut current = TransitionDelta::from_transition(
        &before,
        &after,
        "current-transition",
        execution(),
        Some("invocation".into()),
        Some(second.fencing_token.clone()),
        None,
    )
    .expect("current delta");
    current.engine_instance_id = Some("host/boot-b".into());
    current.engine_epoch = Some(2);
    assert!(
        store
            .commit_delta(&context(), current, Effects::default())
            .await
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
async fn ten_engines_claim_and_commit_ten_thousand_units_without_duplicate_fences() {
    let store = VolatileExecutionStore::new(None);
    let mut executions = Vec::with_capacity(10_000);
    for index in 0..10_000 {
        let execution =
            ExecutionRef::new("scale-tests", format!("run-{index}")).expect("execution");
        let mut unit = view();
        unit.execution = execution.clone();
        unit.metadata.execution = execution.clone();
        unit.metadata.now = Some(chrono::DateTime::UNIX_EPOCH);
        unit.nodes_mut().insert(
            "node".into(),
            NodeState {
                name: "node".into(),
                status: NodeStatus::Pending,
                ..NodeState::default()
            },
        );
        store.restore_view(unit).expect("unit");
        executions.push(execution);
    }
    let executions = Arc::new(executions);
    let mut workers = Vec::with_capacity(10);
    for engine_index in 0..10 {
        let store = store.clone();
        let executions = executions.clone();
        workers.push(tokio::spawn(async move {
            let mut claims = Vec::new();
            for execution in executions.iter() {
                let claim = store
                    .claim(
                        &context(),
                        NodeClaimRequest {
                            execution: execution.clone(),
                            node: "node".into(),
                            invocation_id: "unit".into(),
                            generation: 0,
                            owner_id: format!("engine-{engine_index}"),
                            engine_instance_id: Some(format!("host/boot-{engine_index}")),
                            engine_epoch: Some((engine_index + 1) as u64),
                            fencing_token: None,
                            now: chrono::DateTime::UNIX_EPOCH,
                            lease_duration: Duration::from_secs(4),
                        },
                    )
                    .await
                    .expect("claim");
                if let Some(claim) = claim {
                    claims.push(claim);
                }
            }
            claims
        }));
    }

    let mut claims = Vec::with_capacity(10_000);
    for worker in workers {
        claims.extend(worker.await.expect("worker"));
    }

    let mut claimed_units = BTreeSet::new();
    let mut fences = BTreeSet::new();
    let mut commits = Vec::with_capacity(10_000);
    for claim in claims {
        let unit = (
            claim.execution.execution_id.clone(),
            claim.execution.run_id.clone(),
        );
        assert!(claimed_units.insert(unit.clone()));
        assert!(fences.insert((unit.0, unit.1, claim.fencing_token.0)));
        let before = store
            .load(&context(), &claim.execution)
            .await
            .expect("load")
            .expect("claimed unit");
        let mut after = before.clone();
        after.revision += 1;
        after.nodes_mut().get_mut("node").expect("node").status = NodeStatus::Succeeded;
        let mut delta = TransitionDelta::from_transition(
            &before,
            &after,
            format!("commit:{}", claim.execution.run_id),
            claim.execution.clone(),
            Some(claim.invocation_id.clone()),
            Some(claim.fencing_token.clone()),
            None,
        )
        .expect("delta");
        delta.engine_instance_id = claim.engine_instance_id;
        delta.engine_epoch = claim.engine_epoch;
        let store = Arc::clone(&store);
        commits.push(tokio::spawn(async move {
            store
                .commit_delta(&context(), delta, Effects::default())
                .await
                .expect("commit")
                .committed
        }));
    }
    for commit in commits {
        assert!(commit.await.expect("commit task"));
    }

    assert_eq!(claimed_units.len(), 10_000);
    assert_eq!(fences.len(), 10_000);
}

#[tokio::test]
async fn volatile_state_clear_all_only_affects_the_mutation_scope() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let first_scope = StateScope::Execution(
        ExecutionRef::new("volatile-state-first", "run-0").expect("first scope"),
    );
    let second_scope = StateScope::Execution(
        ExecutionRef::new("volatile-state-second", "run-0").expect("second scope"),
    );
    let key = StateKey::user("data").expect("state key");
    for scope in [&first_scope, &second_scope] {
        store
            .apply(
                &context,
                StateMutation {
                    scope: scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: key.clone(),
                        value: json!({"scope": scope == &first_scope}),
                        expected_revision: None,
                    }],
                    fencing_token: None,
                },
            )
            .await
            .expect("set scoped state");
    }

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: first_scope.clone(),
                operations: vec![StateOperation::ClearAll {
                    namespace: StateNamespace::User,
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(result.is_ok());
    assert!(
        store
            .get(&context, &first_scope, &key)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get(&context, &second_scope, &key)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn volatile_state_set_with_stale_revision_is_rejected() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("set").expect("state key");
    store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!(1),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("seed state");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!(2),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::ExecutionConflict)));
    assert_eq!(
        store
            .get(&context, &scope, &key)
            .await
            .unwrap()
            .unwrap()
            .value,
        json!(1)
    );
}

#[tokio::test]
async fn volatile_state_patch_with_stale_revision_is_rejected() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("patch").expect("state key");
    store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!({"value": 1}),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("seed state");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Patch {
                    key: key.clone(),
                    patch: JsonMap::from_iter([("value".into(), json!(2))]),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::ExecutionConflict)));
    assert_eq!(
        store
            .get(&context, &scope, &key)
            .await
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        store
            .get(&context, &scope, &key)
            .await
            .unwrap()
            .unwrap()
            .value,
        json!({"value": 1})
    );
}

#[tokio::test]
async fn volatile_state_clear_with_stale_revision_is_rejected() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("clear").expect("state key");
    store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!(1),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("seed state");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Clear {
                    key: key.clone(),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::ExecutionConflict)));
    assert!(store.get(&context, &scope, &key).await.unwrap().is_some());
}

#[tokio::test]
async fn volatile_state_failed_batch_publishes_nothing() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let first = StateKey::user("first").expect("first key");
    let second = StateKey::user("second").expect("second key");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![
                    StateOperation::Set {
                        key: first.clone(),
                        value: json!(1),
                        expected_revision: None,
                    },
                    StateOperation::Set {
                        key: second.clone(),
                        value: json!(2),
                        expected_revision: Some(99),
                    },
                ],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::ExecutionConflict)));
    assert!(store.get(&context, &scope, &first).await.unwrap().is_none());
    assert!(
        store
            .get(&context, &scope, &second)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn volatile_state_batch_preserves_order_and_repeated_keys() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("ordered").expect("state key");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope,
                operations: vec![
                    StateOperation::Set {
                        key: key.clone(),
                        value: json!({"first": true}),
                        expected_revision: None,
                    },
                    StateOperation::Patch {
                        key: key.clone(),
                        patch: JsonMap::from_iter([("second".into(), json!(true))]),
                        expected_revision: Some(1),
                    },
                    StateOperation::Clear {
                        key: key.clone(),
                        expected_revision: Some(2),
                    },
                    StateOperation::Set {
                        key: key.clone(),
                        value: json!({"last": true}),
                        expected_revision: Some(0),
                    },
                ],
                fencing_token: None,
            },
        )
        .await
        .expect("apply ordered batch");

    // Assert
    assert_eq!(
        result.entries.get(&key).unwrap().value,
        json!({"last": true})
    );
    assert_eq!(result.entries.get(&key).unwrap().revision, 1);
}

#[tokio::test]
async fn volatile_state_clear_all_then_set_in_same_batch_keeps_later_write() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("after-clear").expect("state key");
    store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!(1),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("seed state");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope,
                operations: vec![
                    StateOperation::ClearAll {
                        namespace: StateNamespace::User,
                    },
                    StateOperation::Set {
                        key: key.clone(),
                        value: json!(2),
                        expected_revision: None,
                    },
                ],
                fencing_token: None,
            },
        )
        .await
        .expect("clear then set");

    // Assert
    assert_eq!(result.entries.get(&key).unwrap().value, json!(2));
    assert_eq!(result.entries.get(&key).unwrap().revision, 1);
}

#[tokio::test]
async fn volatile_state_patch_on_scalar_returns_domain_error_without_revision_bump() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("scalar").expect("state key");
    store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!(1),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("seed scalar");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Patch {
                    key: key.clone(),
                    patch: JsonMap::from_iter([("patched".into(), json!(true))]),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    let entry = store.get(&context, &scope, &key).await.unwrap().unwrap();
    assert_eq!(entry.value, json!(1));
    assert_eq!(entry.revision, 1);
}

#[tokio::test]
async fn volatile_state_revision_exhaustion_returns_conflict_before_publishing() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let key = StateKey::user("exhausted").expect("state key");
    store
        .entries
        .lock()
        .unwrap()
        .entry(scope.clone())
        .or_default()
        .insert(
            key.clone(),
            StateEntry {
                value: json!(1),
                revision: i64::MAX,
                updated_at: Utc::now(),
            },
        );

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!(2),
                    expected_revision: Some(i64::MAX),
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::ExecutionConflict)));
    let entry = store.get(&context, &scope, &key).await.unwrap().unwrap();
    assert_eq!(entry.value, json!(1));
    assert_eq!(entry.revision, i64::MAX);
}

#[tokio::test]
async fn volatile_state_applies_user_and_extension_namespaces() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let scope = StateScope::Execution(execution());
    let user_key = StateKey::user("user-data").expect("user key");
    let extension_key = StateKey::extension("billing", "extension-data").expect("extension key");

    // Act
    let result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![
                    StateOperation::Set {
                        key: user_key.clone(),
                        value: json!(1),
                        expected_revision: None,
                    },
                    StateOperation::Set {
                        key: extension_key.clone(),
                        value: json!(2),
                        expected_revision: None,
                    },
                ],
                fencing_token: None,
            },
        )
        .await;
    let engine_result = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: StateKey::engine("reserved").expect("engine key"),
                    value: json!(3),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(result.is_ok());
    assert!(matches!(
        engine_result,
        Err(CoreError::PolicyRejected { .. })
    ));
    assert!(
        store
            .get(&context, &scope, &user_key)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get(&context, &scope, &extension_key)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn volatile_state_operations_stay_within_their_scope() {
    // Arrange
    let store = VolatileStateStore::new();
    let context = context();
    let first = StateScope::Execution(ExecutionRef::new("scoped", "first").unwrap());
    let second = StateScope::Execution(ExecutionRef::new("scoped", "second").unwrap());
    let key = StateKey::user("value").expect("state key");
    let other = StateKey::user("other").expect("state key");
    let set = |scope: &StateScope, key: &StateKey, value: Value| StateMutation {
        scope: scope.clone(),
        operations: vec![StateOperation::Set {
            key: key.clone(),
            value,
            expected_revision: None,
        }],
        fencing_token: None,
    };
    store
        .apply(&context, set(&second, &key, json!(2)))
        .await
        .unwrap();
    store
        .apply(&context, set(&second, &other, json!(3)))
        .await
        .unwrap();

    // Act
    let committed = store
        .apply(&context, set(&first, &key, json!(1)))
        .await
        .unwrap();
    let cleared = store
        .apply(
            &context,
            StateMutation {
                scope: first.clone(),
                operations: vec![StateOperation::Clear {
                    key: key.clone(),
                    expected_revision: Some(1),
                }],
                fencing_token: None,
            },
        )
        .await
        .unwrap();
    let second_keys = store
        .list_keys(&context, &second, Some(&other), 10)
        .await
        .unwrap();
    let removed = store.remove_scope(&second);

    // Assert
    assert_eq!(committed.entries.len(), 1);
    assert_eq!(committed.entries[&key].value, json!(1));
    assert!(cleared.entries.is_empty());
    assert_eq!(store.scope_len(&first), 0);
    assert!(!store.entries.lock().unwrap().contains_key(&first));
    assert_eq!(second_keys.keys, vec![key.clone()]);
    assert_eq!(removed, 2);
    assert_eq!(store.scope_len(&second), 0);
    assert!(store.get(&context, &second, &key).await.unwrap().is_none());
}

#[test]
fn volatile_state_random_batches_match_a_reference_model() {
    proptest!(
        |(operations in vec((0u8..4, 0u8..4, any::<u8>()), 1..32))| {
            // Arrange
            let scope = StateScope::Execution(execution());
            let keys = (0..4)
                .map(|index| StateKey::user(format!("key-{index}")).expect("state key"))
                .collect::<Vec<_>>();
            let original = ScopedStateEntries::new();
            let mut batch = StateBatch::new(&scope);
            let mut expected = BTreeMap::<StateKey, (Value, i64)>::new();

            // Act
            for (kind, index, value) in operations {
                let key = &keys[usize::from(index)];
                let current_revision = expected.get(key).map_or(0, |(_, revision)| *revision);
                let operation = match kind {
                    0 => {
                        let revision = current_revision + 1;
                        let value = json!({"value": value});
                        expected.insert(key.clone(), (value.clone(), revision));
                        StateOperation::Set {
                            key: key.clone(),
                            value,
                            expected_revision: None,
                        }
                    }
                    1 => {
                        let revision = current_revision + 1;
                        let patch_value = value;
                        let mut value = expected
                            .get(key)
                            .map_or_else(|| json!({}), |(value, _)| value.clone());
                        value.as_object_mut().expect("model values are objects")
                            .insert("patch".into(), json!(patch_value));
                        expected.insert(key.clone(), (value, revision));
                        StateOperation::Patch {
                            key: key.clone(),
                            patch: JsonMap::from_iter([("patch".into(), json!(patch_value))]),
                            expected_revision: None,
                        }
                    }
                    2 => {
                        expected.remove(key);
                        StateOperation::Clear {
                            key: key.clone(),
                            expected_revision: None,
                        }
                    }
                    _ => {
                        expected.retain(|key, _| key.namespace != StateNamespace::User);
                        StateOperation::ClearAll {
                            namespace: StateNamespace::User,
                        }
                    }
                };
                batch
                    .apply(original.get(&scope), operation, Utc::now())
                    .expect("valid model operation");
            }
            let mut actual = original;
            batch.commit(&mut actual);

            // Assert
            let scope_entries = actual.get(&scope).cloned().unwrap_or_default();
            prop_assert_eq!(scope_entries.len(), expected.len());
            prop_assert_eq!(actual.contains_key(&scope), !expected.is_empty());
            for (key, (value, revision)) in expected {
                let entry = scope_entries.get(&key).expect("model entry");
                prop_assert_eq!(&entry.value, &value);
                prop_assert_eq!(entry.revision, revision);
            }
        }
    );
}

struct TouchedFixture;

impl TouchedFixture {
    const KEY_COUNT: u8 = 3;

    fn namespace(index: u8) -> StateNamespace {
        if index < Self::KEY_COUNT {
            StateNamespace::User
        } else {
            StateNamespace::Extension { id: "ext".into() }
        }
    }

    fn key(index: u8) -> StateKey {
        StateKey::new(Self::namespace(index), format!("key-{index}")).expect("state key")
    }

    fn operation(kind: u8, index: u8, value: u8) -> StateOperation {
        match kind {
            0 => StateOperation::Set {
                key: Self::key(index),
                value: json!({"value": value}),
                expected_revision: None,
            },
            1 => StateOperation::Patch {
                key: Self::key(index),
                patch: JsonMap::from_iter([("patch".into(), json!(value))]),
                expected_revision: None,
            },
            2 => StateOperation::Clear {
                key: Self::key(index),
                expected_revision: None,
            },
            _ => StateOperation::ClearAll {
                namespace: Self::namespace(index),
            },
        }
    }

    fn values(entries: &BTreeMap<StateKey, StateEntry>) -> BTreeMap<StateKey, (Value, i64)> {
        entries
            .iter()
            .map(|(key, entry)| (key.clone(), (entry.value.clone(), entry.revision)))
            .collect()
    }

    fn stored(store: &VolatileStateStore, scope: &StateScope) -> BTreeMap<StateKey, StateEntry> {
        store
            .entries
            .lock()
            .unwrap()
            .get(scope)
            .map(|entries| {
                entries
                    .iter()
                    .map(|(key, entry)| (key.clone(), entry.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[test]
fn volatile_touched_mutations_agree_with_the_full_commit() {
    proptest!(
        ProptestConfig::with_cases(1_000),
        |(batches in vec(vec((0u8..4, 0u8..6, any::<u8>()), 1..6), 1..6))| {
            // Arrange
            let scope = StateScope::Execution(execution());
            let full = VolatileStateStore::new();
            let touched_only = VolatileStateStore::new();

            for batch in batches {
                let operations = batch
                    .into_iter()
                    .map(|(kind, index, value)| TouchedFixture::operation(kind, index, value))
                    .collect::<Vec<_>>();
                let mutation = StateMutation {
                    scope: scope.clone(),
                    operations: operations.clone(),
                    fencing_token: None,
                };

                // Act
                let commit = full.apply_mutation(mutation.clone());
                let touched = touched_only.apply_touched_mutation(mutation);

                // Assert
                match (commit, touched) {
                    (Ok(commit), Ok(touched)) => {
                        let recomputed = commit
                            .entries
                            .values()
                            .map(|entry| entry.revision)
                            .max()
                            .unwrap_or(0);
                        prop_assert_eq!(commit.revision, recomputed);
                        prop_assert_eq!(touched.revision, recomputed);
                        let projected = StateTouched::from_commit(&operations, commit.clone());
                        prop_assert_eq!(
                            TouchedFixture::values(&touched.written),
                            TouchedFixture::values(&projected.written)
                        );
                        prop_assert_eq!(&touched.removed, &projected.removed);
                        prop_assert_eq!(&touched.cleared_namespaces, &projected.cleared_namespaces);
                        prop_assert_eq!(
                            TouchedFixture::values(&TouchedFixture::stored(&touched_only, &scope)),
                            TouchedFixture::values(&commit.entries)
                        );
                    }
                    (commit, touched) => prop_assert!(commit.is_err() && touched.is_err()),
                }
            }
        }
    );
}

#[test]
fn volatile_touched_revision_matches_the_entries_under_concurrent_writers() {
    // Arrange
    let store = VolatileStateStore::new();
    let scope = StateScope::Execution(execution());
    let writers = 8u8;
    let rounds = 200u8;

    // Act
    ThreadScope(|threads| {
        for writer in 0..writers {
            let store = &store;
            let scope = &scope;
            threads.spawn(move || {
                let key = StateKey::user(format!("writer-{writer}")).expect("state key");
                for round in 0..rounds {
                    let operation = if round % 5 == 4 {
                        StateOperation::Clear {
                            key: key.clone(),
                            expected_revision: None,
                        }
                    } else {
                        StateOperation::Set {
                            key: key.clone(),
                            value: json!(round),
                            expected_revision: None,
                        }
                    };
                    let touched = store
                        .apply_touched_mutation(StateMutation {
                            scope: scope.clone(),
                            operations: vec![operation],
                            fencing_token: None,
                        })
                        .expect("touched mutation succeeds");
                    assert!(touched.revision >= 0);
                }
            });
        }
    });

    // Assert
    let stored = TouchedFixture::stored(&store, &scope);
    let recomputed = stored
        .values()
        .map(|entry| entry.revision)
        .max()
        .unwrap_or(0);
    let commit = store
        .apply_mutation(StateMutation {
            scope,
            operations: Vec::new(),
            fencing_token: None,
        })
        .expect("empty mutation succeeds");
    assert_eq!(commit.revision, recomputed);
    assert_eq!(commit.entries.len(), stored.len());
}
