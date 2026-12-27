use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio::time::timeout as TimeTimeout;
use tokio_util::sync::CancellationToken;

use super::batch_recovery::BatchExecutionAuthority;
use super::schedules::ScheduleDispatcher;
use super::{DispatcherSlot, EmbeddedControlHost};
use crate::contracts::ports::{
    AuthorizationDecision, AuthorizationPort, AuthorizationRequest, BatchAction, BatchCandidate,
    BatchCommandReceipt, BatchControlCommand, BatchCursor, BatchItemCompletion, BatchItemOutcome,
    BatchLedgerConnectorKey, BatchLedgerPort, BatchPreviewItem, BatchReceipt, BatchSelector,
    BatchStartOutcome, BatchStartRequest, BatchState, BatchStoreError, BatchWorkClaim,
    BatchWorkItem, DurableScheduleDispatchPort, ScheduleDispatchLease,
    ScheduleOccurrenceDisposition, ScheduleRecord, ScheduleStatus, ScheduleTarget,
    SuccessfulScheduleExecution,
};
use crate::domain::context::{ExecutionRef, Principal, PrincipalKind, ProductScope};
use crate::domain::error::{CoreError, FlektorError};
use crate::domain::utils::Version;
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, WorkflowProgram, WorkflowRegistration,
};
use crate::engine_core::internal::{FlektorRuntime, HostBuilder, WorkflowSource};

/// Upper bound on virtual time, so a shutdown that ignores its deadline fails instead of hanging.
const GUARD: Duration = Duration::from_secs(60);
const DEADLINE: Duration = Duration::from_millis(50);

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn pass(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

struct GatedAuthorization(Arc<Gate>);

#[async_trait]
impl AuthorizationPort for GatedAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        self.0.pass().await;
        Ok(AuthorizationDecision::Allow {
            decision_id: "shutdown-test-allow".into(),
            policy_revision: "1".into(),
            granting_permission: request.permission,
        })
    }
}

#[derive(Default)]
struct RecordingLedger {
    load_gate: Option<Arc<Gate>>,
    items_gate: Option<Arc<Gate>>,
    loads: AtomicUsize,
    claims: AtomicUsize,
    marks: AtomicUsize,
    releases: AtomicUsize,
}

fn scope() -> ProductScope {
    ProductScope {
        organization_id: "org".into(),
        project_id: "project".into(),
        environment: "test".into(),
    }
}

fn principal() -> Principal {
    Principal {
        subject: "operator".into(),
        kind: PrincipalKind::User,
        on_behalf_of: None,
    }
}

fn receipt() -> BatchReceipt {
    let now = Utc::now();
    BatchReceipt {
        scope: scope(),
        principal: "operator".into(),
        batch_id: "batch".into(),
        command_id: "command".into(),
        preview_id: "preview".into(),
        preview_digest: "digest".into(),
        selector: BatchSelector::default(),
        action: BatchAction::RestartAsNew,
        state: BatchState::Running,
        total: 0,
        eligible: 0,
        restarted: 0,
        skipped: 0,
        conflicts: 0,
        ineligible: 0,
        failed: 0,
        consecutive_failures: 0,
        revision: 1,
        created_at: now,
        updated_at: now,
        deadline_at: now,
    }
}

#[async_trait]
impl BatchLedgerPort for RecordingLedger {
    async fn begin_batch(
        &self,
        _request: BatchStartRequest,
    ) -> Result<BatchStartOutcome, BatchStoreError> {
        Err(BatchStoreError::Unavailable)
    }

    async fn list_recoverable_batches(
        &self,
        now: DateTime<Utc>,
        _after: Option<BatchCursor>,
        _limit: usize,
    ) -> Result<Vec<BatchCandidate>, BatchStoreError> {
        Ok(vec![BatchCandidate {
            scope: scope(),
            batch_id: "batch".into(),
            principal: principal(),
            updated_at: now,
        }])
    }

    async fn load_batch(
        &self,
        _scope: &ProductScope,
        _batch_id: &str,
        _now: DateTime<Utc>,
    ) -> Result<Option<BatchReceipt>, BatchStoreError> {
        if self.loads.fetch_add(1, Ordering::SeqCst) == 0
            && let Some(gate) = &self.load_gate
        {
            gate.pass().await;
        }
        Ok(Some(receipt()))
    }

    async fn load_batch_by_command(
        &self,
        _scope: &ProductScope,
        _command_id: &str,
        _now: DateTime<Utc>,
    ) -> Result<Option<BatchReceipt>, BatchStoreError> {
        Err(BatchStoreError::Unavailable)
    }

    async fn load_control_receipt(
        &self,
        _scope: &ProductScope,
        _command_id: &str,
        _now: DateTime<Utc>,
    ) -> Result<Option<BatchCommandReceipt>, BatchStoreError> {
        Err(BatchStoreError::Unavailable)
    }

    async fn load_batch_page(
        &self,
        _scope: &ProductScope,
        _batch_id: &str,
        _offset: u64,
        _limit: usize,
        _now: DateTime<Utc>,
    ) -> Result<(BatchReceipt, Vec<BatchWorkItem>, Option<u64>), BatchStoreError> {
        Err(BatchStoreError::Unavailable)
    }

    async fn claim_batch(
        &self,
        _scope: &ProductScope,
        _batch_id: &str,
        _owner_id: &str,
        _lease_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchWorkClaim>, BatchStoreError> {
        self.claims.fetch_add(1, Ordering::SeqCst);
        Ok(Some(BatchWorkClaim {
            fence: 1,
            lease_expires_at: now,
        }))
    }

    async fn renew_batch_claim(
        &self,
        _scope: &ProductScope,
        _batch_id: &str,
        _owner_id: &str,
        _fence: u64,
        _lease_ms: u64,
        _now: DateTime<Utc>,
    ) -> Result<bool, BatchStoreError> {
        Ok(true)
    }

    async fn release_batch_claim(
        &self,
        _scope: &ProductScope,
        _batch_id: &str,
        _owner_id: &str,
        _fence: u64,
    ) -> Result<bool, BatchStoreError> {
        self.releases.fetch_add(1, Ordering::SeqCst);
        Ok(true)
    }

    async fn load_pending_batch_items(
        &self,
        _scope: &ProductScope,
        _batch_id: &str,
        _limit: usize,
        _now: DateTime<Utc>,
    ) -> Result<Vec<BatchWorkItem>, BatchStoreError> {
        if let Some(gate) = &self.items_gate {
            gate.pass().await;
        }
        Ok(vec![BatchWorkItem {
            ordinal: 1,
            preview: BatchPreviewItem {
                execution: ExecutionRef::new("execution", "run")
                    .expect("valid execution reference"),
                observed_revision: 1,
                eligible: false,
                reason: None,
                action: None,
                warnings: Vec::new(),
                plan_class: None,
                blocker_codes: Vec::new(),
                unblocks_at: None,
            },
            command_id: "command".into(),
            outcome: BatchItemOutcome::Pending,
            error_code: None,
            migration_receipt_id: None,
            blocker_codes: Vec::new(),
            unblocks_at: None,
        }])
    }

    async fn mark_batch_items_processing(
        &self,
        _scope: &ProductScope,
        _batch_id: &str,
        _owner_id: &str,
        _fence: u64,
        _ordinals: &[u64],
        _now: DateTime<Utc>,
    ) -> Result<(), BatchStoreError> {
        self.marks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn complete_batch_item(
        &self,
        _completion: BatchItemCompletion<'_>,
    ) -> Result<BatchReceipt, BatchStoreError> {
        Ok(receipt())
    }

    async fn control_batch(
        &self,
        _command: BatchControlCommand<'_>,
    ) -> Result<BatchCommandReceipt, BatchStoreError> {
        Err(BatchStoreError::Unavailable)
    }
}

fn host_with(
    authorization: Option<Arc<Gate>>,
    ledger: Arc<RecordingLedger>,
) -> Arc<EmbeddedControlHost> {
    let mut builder = HostBuilder::new().connector_port::<BatchLedgerConnectorKey>(ledger);
    if let Some(gate) = authorization {
        builder = builder.authorization(Arc::new(GatedAuthorization(gate)));
    }
    let host = builder.builtins_all().build().expect("host builds");
    let runtime = FlektorRuntime::from_host(host).expect("runtime");
    EmbeddedControlHost::from_runtime("t".repeat(64), runtime).expect("control host")
}

fn idle_host() -> Arc<EmbeddedControlHost> {
    EmbeddedControlHost::new("t".repeat(64)).expect("control host")
}

async fn shutdown(host: &EmbeddedControlHost, deadline: Duration) -> Result<(), String> {
    TimeTimeout(GUARD, host.shutdown(deadline))
        .await
        .expect("shutdown returns within its deadline")
}

#[tokio::test(start_paused = true)]
async fn normal_and_repeated_stop_succeed() {
    let host = host_with(
        None,
        Arc::new(RecordingLedger {
            load_gate: Some(Arc::new(Gate::default())),
            ..RecordingLedger::default()
        }),
    );

    shutdown(&host, DEADLINE).await.expect("first stop");
    shutdown(&host, DEADLINE).await.expect("repeated stop");
}

#[tokio::test(start_paused = true)]
async fn delayed_authority_keeps_the_dispatcher_owned_and_starts_no_batch() {
    let gate = Arc::new(Gate::default());
    let ledger = Arc::new(RecordingLedger::default());
    let host = host_with(Some(Arc::clone(&gate)), Arc::clone(&ledger));
    gate.entered.notified().await;

    let started_at = Instant::now();
    let first = shutdown(&host, DEADLINE)
        .await
        .expect_err("authority is slow");
    assert!(first.contains("timed out"), "{first}");
    assert!(started_at.elapsed() <= DEADLINE * 2);
    let second = shutdown(&host, DEADLINE)
        .await
        .expect_err("the dispatcher is still running");
    assert!(second.contains("timed out"), "{second}");

    gate.release.notify_one();

    shutdown(&host, DEADLINE).await.expect("dispatcher exited");
    assert_eq!(ledger.loads.load(Ordering::SeqCst), 0);
    assert_eq!(ledger.claims.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn lock_contention_is_bounded_by_the_deadline() {
    let host = idle_host();
    let reader = host.runtime.read().await;

    let started_at = Instant::now();
    let error = shutdown(&host, DEADLINE).await.expect_err("lock is held");

    assert!(error.contains("timed out"), "{error}");
    assert!(started_at.elapsed() <= DEADLINE * 2);
    drop(reader);
    shutdown(&host, DEADLINE)
        .await
        .expect("retry after release");
}

#[tokio::test(start_paused = true)]
async fn drain_lock_contention_is_bounded_by_the_deadline() {
    let host = idle_host();
    let _reader = host.runtime.read().await;

    let error = TimeTimeout(GUARD, host.drain(DEADLINE, "test"))
        .await
        .expect("drain returns within its deadline")
        .expect_err("lock is held");

    assert!(error.contains("timed out"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn panicked_dispatcher_stays_failed_on_repeated_stop() {
    let host = idle_host();
    *host.schedule_dispatch_task.lock().await =
        DispatcherSlot::Running(tokio::spawn(async { panic!("dispatcher panic") }));

    let first = shutdown(&host, DEADLINE).await.expect_err("join failed");
    let second = shutdown(&host, DEADLINE).await.expect_err("still failed");

    assert!(first.contains("failed while joining"), "{first}");
    assert_eq!(first, second);
}

#[tokio::test(start_paused = true)]
async fn panicked_terminal_monitor_stays_failed_on_repeated_stop() {
    let host = idle_host();
    host.terminal_monitor_tasks
        .lock()
        .await
        .spawn(async { panic!("monitor panic") });

    let first = shutdown(&host, DEADLINE).await.expect_err("join failed");
    let second = shutdown(&host, DEADLINE).await.expect_err("still failed");

    assert!(first.contains("failed while joining"), "{first}");
    assert_eq!(first, second);
}

fn run_batch(host: &Arc<EmbeddedControlHost>, cancellation: CancellationToken) -> JoinHandle<()> {
    let host = Arc::clone(host);
    tokio::spawn(async move {
        host.run_batch(
            BatchExecutionAuthority::from_reauthorized_principal(principal()),
            &scope(),
            "batch",
            1,
            1,
            1,
            cancellation,
        )
        .await
        .expect("batch run stops cleanly");
    })
}

#[tokio::test(start_paused = true)]
async fn cancellation_during_batch_load_claims_nothing() {
    let gate = Arc::new(Gate::default());
    let ledger = Arc::new(RecordingLedger {
        load_gate: Some(Arc::clone(&gate)),
        ..RecordingLedger::default()
    });
    let host = idle_host_with_ledger(Arc::clone(&ledger));
    let cancellation = CancellationToken::new();
    let run = run_batch(&host, cancellation.clone());
    gate.entered.notified().await;

    cancellation.cancel();
    gate.release.notify_one();
    run.await.expect("run task");

    assert_eq!(ledger.claims.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn cancellation_during_item_load_starts_no_item_and_releases_the_claim() {
    let gate = Arc::new(Gate::default());
    let ledger = Arc::new(RecordingLedger {
        items_gate: Some(Arc::clone(&gate)),
        ..RecordingLedger::default()
    });
    let host = idle_host_with_ledger(Arc::clone(&ledger));
    let cancellation = CancellationToken::new();
    let run = run_batch(&host, cancellation.clone());
    gate.entered.notified().await;

    cancellation.cancel();
    gate.release.notify_one();
    run.await.expect("run task");

    assert_eq!(ledger.marks.load(Ordering::SeqCst), 0);
    assert_eq!(ledger.releases.load(Ordering::SeqCst), 1);
}

/// A host whose ledger has no automatic dispatcher, so a test drives `run_batch` alone.
fn idle_host_with_ledger(ledger: Arc<RecordingLedger>) -> Arc<EmbeddedControlHost> {
    let mut host = idle_host();
    Arc::get_mut(&mut host)
        .expect("new host is uniquely owned")
        .batch_recovery_ledger_store = Some(ledger);
    host
}

/// Claims one due occurrence once, then blocks while the dispatcher reads the running executions.
#[derive(Default)]
struct GatedSchedule {
    gate: Gate,
    claimed: AtomicUsize,
    started: AtomicUsize,
    released: AtomicUsize,
}

#[async_trait]
impl DurableScheduleDispatchPort for GatedSchedule {
    async fn claim_schedule_occurrence(
        &self,
        _scope: &ProductScope,
        _schedule_id: &str,
        _occurrence_at: DateTime<Utc>,
        _now: DateTime<Utc>,
        _holder: &str,
        _lease_for: Duration,
    ) -> Result<Option<ScheduleDispatchLease>, CoreError> {
        Ok(None)
    }

    async fn claim_due_schedule_occurrences(
        &self,
        now: DateTime<Utc>,
        holder: &str,
        _lease_for: Duration,
        _limit: usize,
    ) -> Result<Vec<ScheduleDispatchLease>, CoreError> {
        if self.claimed.fetch_add(1, Ordering::SeqCst) > 0 {
            return Ok(Vec::new());
        }
        Ok(vec![ScheduleDispatchLease {
            schedule: ScheduleRecord {
                scope: scope(),
                schedule_id: "schedule".into(),
                workflow_id: "scheduled".into(),
                target: ScheduleTarget::Version {
                    version: "1.0.0".into(),
                },
                spec: serde_json::json!({
                    "expression": {"kind": "interval", "everyMs": 1000},
                    "timezone": "UTC",
                    "overlap": "allow",
                    "catchupWindowMs": 60000,
                    "maxBackfill": 1,
                }),
                revision: 1,
                status: ScheduleStatus::Active,
                next_run_at: Some(now),
                last_occurrence_at: None,
                created_at: now,
                updated_at: now,
            },
            occurrence_at: now,
            lease_owner: holder.into(),
            fencing_token: 1,
            lease_expires_at: now,
            buffered: false,
            admission_deferred: false,
            buffered_occurrence_at: None,
            explicit_backfill: false,
            manual_trigger_id: None,
            advance_schedule: true,
            resolved_version: None,
        }])
    }

    async fn running_schedule_executions(
        &self,
        _scope: &ProductScope,
        _schedule_id: &str,
    ) -> Result<Vec<ExecutionRef>, CoreError> {
        self.gate.pass().await;
        Ok(Vec::new())
    }

    async fn latest_succeeded_schedule_execution(
        &self,
        _scope: &ProductScope,
        _schedule_id: &str,
    ) -> Result<Option<SuccessfulScheduleExecution>, CoreError> {
        Ok(None)
    }

    async fn settle_schedule_occurrence(
        &self,
        _lease: &ScheduleDispatchLease,
        _now: DateTime<Utc>,
        _next_run_at: Option<DateTime<Utc>>,
        disposition: ScheduleOccurrenceDisposition,
    ) -> Result<(), CoreError> {
        if matches!(disposition, ScheduleOccurrenceDisposition::Started { .. }) {
            self.started.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn record_schedule_occurrence_resolution(
        &self,
        _lease: &ScheduleDispatchLease,
        resolved_version: &str,
        _now: DateTime<Utc>,
    ) -> Result<String, CoreError> {
        Ok(resolved_version.into())
    }

    async fn defer_schedule_occurrence_for_admission(
        &self,
        _lease: &ScheduleDispatchLease,
        _now: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        Ok(false)
    }

    async fn release_schedule_occurrence(
        &self,
        _lease: &ScheduleDispatchLease,
    ) -> Result<(), CoreError> {
        self.released.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

async fn register_scheduled_workflow(host: &EmbeddedControlHost) {
    let document = WorkflowSource::Json(
        serde_json::json!({
            "api_version": "1.0.0",
            "workflow": {"id": "scheduled", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "end", "input": {"done": true}}]
        })
        .to_string(),
    )
    .normalize()
    .expect("normalize the scheduled workflow");
    host.runtime
        .write()
        .await
        .register_workflow(WorkflowRegistration {
            scope: scope(),
            definition_id: "scheduled".into(),
            version: Version::new(1, 0, 0),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register the scheduled workflow");
}

#[tokio::test(start_paused = true)]
async fn delayed_schedule_read_starts_no_execution_after_cancellation() {
    let host = idle_host();
    register_scheduled_workflow(&host).await;
    let port = Arc::new(GatedSchedule::default());
    let task = ScheduleDispatcher::spawn(
        Arc::clone(&port) as Arc<dyn DurableScheduleDispatchPort>,
        Arc::downgrade(&host),
        host.background_cancel.clone(),
    )
    .expect("spawn dispatcher");
    *host.schedule_dispatch_task.lock().await = DispatcherSlot::Running(task);
    port.gate.entered.notified().await;

    shutdown(&host, DEADLINE).await.expect_err("read is slow");
    port.gate.release.notify_one();
    shutdown(&host, DEADLINE).await.expect("dispatcher exited");

    assert_eq!(port.started.load(Ordering::SeqCst), 0);
    assert_eq!(port.released.load(Ordering::SeqCst), 1);
}
