use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::Notify;
use tokio::task::{AbortHandle, JoinHandle, yield_now};
use tokio::time::timeout as TimeTimeout;
use tokio::time::{Instant, advance};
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

/// How a fake store answers the poll of its dispatcher.
#[derive(Clone, Copy, Default)]
enum Dependency {
    /// Offers work.
    #[default]
    Ready,
    Empty,
    Unavailable,
    Panics,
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
    lists: AtomicUsize,
    listing: Dependency,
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
        self.lists.fetch_add(1, Ordering::SeqCst);
        match self.listing {
            Dependency::Unavailable => return Err(BatchStoreError::Unavailable),
            Dependency::Panics => panic!("ledger panic"),
            Dependency::Empty => return Ok(Vec::new()),
            Dependency::Ready => {}
        }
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
    claiming: Dependency,
    claim_gate: Option<Gate>,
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
        let earlier = self.claimed.fetch_add(1, Ordering::SeqCst);
        match self.claiming {
            Dependency::Unavailable => {
                return Err(CoreError::Store {
                    reason: "schedule store is unavailable".into(),
                });
            }
            Dependency::Panics => panic!("schedule store panic"),
            Dependency::Empty => return Ok(Vec::new()),
            Dependency::Ready => {}
        }
        if earlier > 0 {
            return Ok(Vec::new());
        }
        if let Some(gate) = &self.claim_gate {
            gate.pass().await;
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

impl GatedSchedule {
    fn claim_gate(&self) -> &Gate {
        self.claim_gate.as_ref().expect("the claim is gated")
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

/// Longer than both dispatcher poll intervals, so a surviving task would poll again.
const SEVERAL_POLLS: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug)]
enum Dispatcher {
    Schedule,
    Recovery,
}

const DISPATCHERS: [Dispatcher; 2] = [Dispatcher::Schedule, Dispatcher::Recovery];

/// A host running one real dispatcher over a fake store, with the other one not configured.
struct Running {
    host: Arc<EmbeddedControlHost>,
    task: AbortHandle,
    ledger: Arc<RecordingLedger>,
    schedule: Arc<GatedSchedule>,
}

impl Running {
    async fn start(dispatcher: Dispatcher, dependency: Dependency) -> Self {
        let ledger = Arc::new(RecordingLedger {
            listing: dependency,
            ..RecordingLedger::default()
        });
        let schedule = Arc::new(GatedSchedule {
            claiming: dependency,
            ..GatedSchedule::default()
        });
        let host = match dispatcher {
            Dispatcher::Schedule => {
                let host = idle_host();
                start_schedule_dispatcher(&host, &schedule).await;
                host
            }
            Dispatcher::Recovery => host_with(None, Arc::clone(&ledger)),
        };
        let slot = match dispatcher {
            Dispatcher::Schedule => &host.schedule_dispatch_task,
            Dispatcher::Recovery => &host.batch_recovery_dispatch_task,
        };
        let task = match &*slot.lock().await {
            DispatcherSlot::Running(task) => task.abort_handle(),
            state => panic!("{dispatcher:?} is not running: {state:?}"),
        };
        Self {
            host,
            task,
            ledger,
            schedule,
        }
    }

    fn polls(&self) -> usize {
        self.ledger.lists.load(Ordering::SeqCst) + self.schedule.claimed.load(Ordering::SeqCst)
    }

    async fn first_poll(&self) {
        while self.polls() == 0 {
            yield_now().await;
        }
    }

    async fn assert_quiet(&self) {
        let polls = self.polls();
        advance(SEVERAL_POLLS).await;
        yield_now().await;
        assert_eq!(self.polls(), polls, "no new work after quiesce");
    }
}

async fn start_schedule_dispatcher(host: &Arc<EmbeddedControlHost>, port: &Arc<GatedSchedule>) {
    let task = ScheduleDispatcher::spawn(
        Arc::clone(port) as Arc<dyn DurableScheduleDispatchPort>,
        Arc::downgrade(host),
        host.background_cancel.clone(),
    )
    .expect("spawn dispatcher");
    *host.schedule_dispatch_task.lock().await = DispatcherSlot::Running(task);
}

#[tokio::test]
async fn a_slot_reports_each_task_outcome_on_every_join() {
    let mut absent = DispatcherSlot::Idle;
    assert!(!absent.join().await);
    assert!(matches!(absent, DispatcherSlot::Idle));

    let mut finished = DispatcherSlot::Running(tokio::spawn(async {}));
    assert!(!finished.join().await);
    assert!(!finished.join().await);
    assert!(matches!(finished, DispatcherSlot::Idle));

    let aborted_task = tokio::spawn(pending::<()>());
    aborted_task.abort();
    for task in [tokio::spawn(async { panic!("task panic") }), aborted_task] {
        let mut failed = DispatcherSlot::Running(task);
        assert!(failed.join().await);
        assert!(failed.join().await);
        assert!(matches!(failed, DispatcherSlot::Failed));
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_a_join_keeps_the_task_in_its_slot() {
    let gate = Arc::new(Gate::default());
    let release = Arc::clone(&gate);
    let mut slot = DispatcherSlot::Running(tokio::spawn(async move { release.pass().await }));

    TimeTimeout(DEADLINE, slot.join())
        .await
        .expect_err("the task is still running");
    assert!(matches!(slot, DispatcherSlot::Running(_)));

    gate.release.notify_one();
    assert!(!slot.join().await);
    assert!(matches!(slot, DispatcherSlot::Idle));
}

#[tokio::test(start_paused = true)]
async fn each_dispatcher_exits_on_stop_and_stays_stopped() {
    for dispatcher in DISPATCHERS {
        for dependency in [Dependency::Empty, Dependency::Unavailable] {
            let running = Running::start(dispatcher, dependency).await;
            running.first_poll().await;

            shutdown(&running.host, DEADLINE).await.expect("first stop");
            assert!(running.task.is_finished(), "{dispatcher:?}");
            shutdown(&running.host, DEADLINE)
                .await
                .expect("second stop");
            running.assert_quiet().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_panic_in_either_dispatcher_stays_reported() {
    for dispatcher in DISPATCHERS {
        let running = Running::start(dispatcher, Dependency::Panics).await;
        running.first_poll().await;

        for _ in 0..2 {
            let error = shutdown(&running.host, DEADLINE)
                .await
                .expect_err("join failed");
            assert!(
                error.contains("failed while joining"),
                "{dispatcher:?}: {error}"
            );
        }
        running.assert_quiet().await;
    }
}

/// Both dispatchers blocked inside their store or authority, on one Host.
struct BothBlocked {
    host: Arc<EmbeddedControlHost>,
    authority: Arc<Gate>,
    schedule: Arc<GatedSchedule>,
    ledger: Arc<RecordingLedger>,
}

impl BothBlocked {
    async fn start() -> Self {
        let authority = Arc::new(Gate::default());
        let ledger = Arc::new(RecordingLedger::default());
        let schedule = Arc::new(GatedSchedule {
            claim_gate: Some(Gate::default()),
            ..GatedSchedule::default()
        });
        let host = host_with(Some(Arc::clone(&authority)), Arc::clone(&ledger));
        authority.entered.notified().await;
        start_schedule_dispatcher(&host, &schedule).await;
        schedule.claim_gate().entered.notified().await;
        Self {
            host,
            authority,
            schedule,
            ledger,
        }
    }

    fn assert_no_new_work(&self) {
        assert_eq!(self.schedule.started.load(Ordering::SeqCst), 0);
        assert_eq!(self.schedule.released.load(Ordering::SeqCst), 1);
        assert_eq!(self.ledger.loads.load(Ordering::SeqCst), 0);
        assert_eq!(self.ledger.claims.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn both_dispatchers_share_one_deadline_and_are_joined_independently() {
    let blocked = BothBlocked::start().await;

    let started_at = Instant::now();
    let error = shutdown(&blocked.host, DEADLINE)
        .await
        .expect_err("both are slow");
    assert!(error.contains("timed out"), "{error}");
    // A serialized join, or a fresh timeout per task, would take twice the deadline or more.
    assert!(started_at.elapsed() < DEADLINE * 2);

    blocked.authority.release.notify_one();
    let error = shutdown(&blocked.host, DEADLINE)
        .await
        .expect_err("the schedule dispatcher is still running");
    assert!(error.contains("timed out"), "{error}");
    assert!(matches!(
        *blocked.host.batch_recovery_dispatch_task.lock().await,
        DispatcherSlot::Idle
    ));

    blocked.schedule.claim_gate().release.notify_one();
    shutdown(&blocked.host, DEADLINE)
        .await
        .expect("both exited");
    blocked.assert_no_new_work();
}

#[tokio::test(start_paused = true)]
async fn a_caller_that_abandons_the_stop_leaves_both_dispatchers_owned() {
    let blocked = BothBlocked::start().await;

    TimeTimeout(DEADLINE, blocked.host.shutdown(GUARD))
        .await
        .expect_err("the caller gives up before the Host deadline");
    for slot in [
        &blocked.host.schedule_dispatch_task,
        &blocked.host.batch_recovery_dispatch_task,
    ] {
        assert!(matches!(*slot.lock().await, DispatcherSlot::Running(_)));
    }

    blocked.authority.release.notify_one();
    blocked.schedule.claim_gate().release.notify_one();
    shutdown(&blocked.host, DEADLINE)
        .await
        .expect("both exited");
    blocked.assert_no_new_work();
}

#[tokio::test(start_paused = true)]
async fn a_second_stop_is_bounded_by_its_own_deadline_while_the_first_joins() {
    let blocked = BothBlocked::start().await;
    let host = Arc::clone(&blocked.host);
    let first = tokio::spawn(async move { host.shutdown(GUARD).await });
    yield_now().await;

    let error = shutdown(&blocked.host, DEADLINE)
        .await
        .expect_err("the first caller is still joining");
    assert!(error.contains("timed out"), "{error}");
    assert!(!first.is_finished());

    blocked.authority.release.notify_one();
    blocked.schedule.claim_gate().release.notify_one();
    first.await.expect("first caller").expect("both exited");
    blocked.assert_no_new_work();
}

#[tokio::test(start_paused = true)]
async fn concurrent_drain_and_shutdown_leave_the_dispatchers_owned() {
    let blocked = BothBlocked::start().await;

    let (stopped, drained) = tokio::join!(
        shutdown(&blocked.host, DEADLINE),
        TimeTimeout(GUARD, blocked.host.drain(DEADLINE, "test")),
    );
    let stopped = stopped.expect_err("both are slow");
    assert!(stopped.contains("timed out"), "{stopped}");
    // This runtime was never started, so it rejects the drain after the background join expired.
    let drained = drained
        .expect("drain returns within its deadline")
        .expect_err("an unstarted runtime cannot drain");
    assert!(drained.contains("drain failed"), "{drained}");
    for slot in [
        &blocked.host.schedule_dispatch_task,
        &blocked.host.batch_recovery_dispatch_task,
    ] {
        assert!(matches!(*slot.lock().await, DispatcherSlot::Running(_)));
    }

    blocked.authority.release.notify_one();
    blocked.schedule.claim_gate().release.notify_one();
    shutdown(&blocked.host, DEADLINE)
        .await
        .expect("both exited");
    blocked.assert_no_new_work();
}

#[tokio::test(start_paused = true)]
async fn dropping_the_host_cancels_its_dispatchers() {
    for dispatcher in DISPATCHERS {
        let running = Running::start(dispatcher, Dependency::Empty).await;
        running.first_poll().await;
        let task = running.task.clone();

        drop(running);
        while !task.is_finished() {
            yield_now().await;
        }
    }
}
