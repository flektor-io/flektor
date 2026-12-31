use crate::contracts::ports::{
    AcceptedTokens, AdminAuditPort, AdminAuthorizerPort, AuthorizationPermission,
    BatchLedgerConnectorKey, BatchLedgerPort, BatchPreviewConnectorKey, BatchPreviewPort,
    ControlReceiptIdentity, ControlReceiptRecord, DEFAULT_REPLAY_PAGE_SIZE,
    DurableActivationConnectorKey, DurableScheduleDispatchPort, EgressPolicyControlPort,
    ExecutionStore, ExecutionVisibilityQueryConnectorKey, ExecutionVisibilityQueryPort,
    HostAdminCommandsPort, HostAdminStoreConnectorKey, HostAdminStorePort, QuarantineReprocessPort,
    RequestIdentityVerifier, RevocationList, ScheduleStoreConnectorKey, ScheduleStorePort,
    ScopeGrant, TerminalWakeId, VerifiedIdentity, WorkerSessionRevocationPort,
};
use crate::core_runtime::execution::ShutdownOutcome;
#[cfg(any(test, feature = "testing"))]
use crate::core_runtime::internal::VolatileExecutionCleanup;
use crate::core_runtime::internal::{RuntimeConfigManager, redaction};
use crate::core_runtime::internal::{ServerLimitsConfig, SessionLimitsConfig};
use crate::domain::context::{ExecutionContext, NodeContext, Principal, ProductScope};
use crate::domain::error::{CoreError, ErrorOrigin, ErrorPhase, FlektorError, StructuredError};
use crate::domain::state::{ExecutionTrace, ExecutionView};
use crate::domain::utils::Version;
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, DefinitionTrustPolicy,
    DefinitionTrustRootPort, MigrationMap, ReceiptOutcome, RemoteReference, RemoteResolutionClock,
    RemoteResolutionContext, RemoteResolutionPolicy, RemoteResolveError, RemoteResolverCache,
    RemoteResolverPort, ResolvedRemote, WorkflowProgram, WorkflowRegistration,
};
use crate::engine_core::host::WorkflowCircuitBreakerControl;
use crate::engine_core::host::host_state::HostReadinessHandle;
use crate::engine_core::internal::{
    AuthoringConverter, AuthoringWorkflow, ControlScope, ExecutionRef as CoreExecutionRef,
    FlektorRuntime, FlektorRuntimeReadHandle, HostBuilder, HostLifecycleState,
    RemotePortBridgeConfig, StartOptions, WorkflowSource,
};
use chrono::Utc;
use prost::Message;
#[cfg(feature = "memory-diagnostics")]
use serde_json::json;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::Ordering as SyncAtomicOrdering;
use std::sync::{
    Arc, Mutex as StdMutex, PoisonError, RwLock as StdRwLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Notify, RwLock, watch};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout_at as TimeTimeoutAt;
use tokio_util::sync::CancellationToken;

use flektor_plugin_sdk::ConstantTimeToken;

use crate::admin::{HostAdminCommands, TenantArchiveControlPort, TenantSecretAllowlistControlPort};
#[cfg(feature = "code")]
use crate::code::CodeWorkflowManifest;
use crate::contracts::port_bridge;
use crate::contracts::port_bridge::PortBridgeTransport;
#[cfg(test)]
use crate::contracts::ports::AdminRole;
#[cfg(all(any(test, feature = "testing"), feature = "egress"))]
use crate::contracts::ports::EgressPolicy;
use crate::engine_core::internal;
use crate::protocol_impl::WorkerActivationBroker;
use crate::protocol_impl::control::{
    ArchiveControlPort, ControlError, ControlErrorCode, ControlRequestContext,
};
use crate::protocol_impl::flektor_control_v1 as pb;
use crate::protocol_impl::node_test::DraftRevisionSource;
use crate::protocol_impl::port_bridge::PortBridgeClient;
#[cfg(all(any(test, feature = "testing"), feature = "egress"))]
use crate::protocol_impl::remote_definition::HttpRemoteResolver;

#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
mod archive_access;
mod batch_recovery;
mod batch_recovery_dispatch;
mod graph_admission;
mod message_admission;
mod message_control;
mod promise_admission;
mod result_reservations;
mod schedules;
mod scope_credentials;
mod start_admission;
mod terminal_cleanup;
mod terminal_retention;
mod terminal_wakeups;
mod visibility_rate_limit;

pub use result_reservations::ResultReservationWindow;
pub use scope_credentials::ScopedControlCredential;
mod terminal_monitor;
mod visibility;
mod workflow_results;

use message_admission::MessageAdmission;
use promise_admission::PromiseCallbackRateLimiter;
use result_reservations::{ReservationStart, ResultReservations};
use start_admission::{StatelessStartAdmission, StatelessStartLease};
use terminal_monitor::TerminalResultMonitor;
use terminal_retention::TerminalRetention;
use terminal_wakeups::TerminalWakeups;
use visibility_rate_limit::VisibilityQueryRateLimiter;
use workflow_results::WorkflowResults;

const TERMINAL_RESULT_POLL_INTERVAL: Duration = Duration::from_millis(10);
const TERMINAL_PURGE_RETRY_INITIAL: Duration = Duration::from_millis(50);
const RESULT_SUBSCRIPTION_WAIT: Duration = Duration::from_secs(15);

fn trace_for_view(view: &ExecutionView, include_trace_id: bool) -> ExecutionTrace {
    let mut trace = if !ExecutionTrace::requires_output_capture(view) {
        ExecutionTrace::from_view(view)
    } else {
        let definition = redaction::definition_map(&view.definition);
        ExecutionTrace::from_view_with_output_capture(view, |value| {
            redaction::redact_for_api(value, &definition)
        })
    };
    if include_trace_id {
        trace.trace_id =
            (!view.metadata.trace_id.is_empty()).then(|| view.metadata.trace_id.clone());
    }
    trace
}

fn span_export_enabled(runtime: &FlektorRuntime) -> bool {
    let ports = runtime.host().ports();
    ports.span_sampling_enabled && ports.span_sink.is_some()
}

fn durable_error_envelope(view: &ExecutionView, status: &str) -> FlektorError {
    if status.eq_ignore_ascii_case("failed")
        && let Some(entry) = view.timeline.iter().rev().find(|entry| {
            entry.terminal_status.eq_ignore_ascii_case("failed") && entry.failure.is_some()
        })
        && let Some(failure) = entry.failure.as_ref()
    {
        let envelope =
            FlektorError::new(failure.code, ErrorPhase::NodeRun, failure.message.clone())
                .with_node(entry.node_id.clone())
                .with_details_object(Value::Object(failure.details.clone()))
                .with_contract_version(failure.contract_version);
        if let Some(code) = failure
            .details
            .get("applicationCode")
            .and_then(Value::as_str)
            .filter(|code| is_application_error_code(code))
        {
            return envelope.with_unknown_code(code.to_owned());
        }
        return envelope;
    }

    let code = match status {
        "cancelled" => "CANCELLED",
        "failed" => "INTERNAL",
        _ => "WORKFLOW_TERMINATED",
    };
    FlektorError::scoped(
        "engine",
        code,
        ErrorPhase::Dispatch,
        view.termination_error
            .as_deref()
            .unwrap_or("workflow reached a terminal state without a node failure"),
    )
}

fn is_application_error_code(code: &str) -> bool {
    let Some((namespace, code)) = code.split_once('.') else {
        return false;
    };
    namespace == "APP"
        && ErrorOrigin {
            namespace: namespace.into(),
            code: code.into(),
        }
        .is_safe()
}

fn log_terminal_cleanup_failure(phase: &'static str, error: &CoreError) {
    let safe_error = FlektorError::from_core(error, ErrorPhase::Persistence);
    tracing::warn!(
        cleanup_phase = phase,
        error_scope = %safe_error.scope,
        error_code = safe_error.code.as_str(),
        error_category = %safe_error.category,
        "terminal cleanup retry policy exhausted"
    );
}

pub(super) type ResultSessionKey = (String, String, String, String, String);

#[derive(Default)]
struct TerminalNotifications {
    waiters: StdMutex<BTreeMap<ResultSessionKey, watch::Sender<bool>>>,
}

impl TerminalNotifications {
    fn subscribe(&self, key: &ResultSessionKey) -> watch::Receiver<bool> {
        let mut waiters = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
        waiters
            .entry(key.clone())
            .or_insert_with(|| watch::channel(false).0)
            .subscribe()
    }

    fn notify(&self, key: &ResultSessionKey) {
        let sender = self
            .waiters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key);
        if let Some(sender) = sender {
            sender.send_replace(true);
        }
    }
}

pub(super) struct NodeTestSession {
    pub(super) draft_id: String,
    pub(super) expected_revision: i64,
    pub(super) node_id: String,
    pub(super) started_at: chrono::DateTime<Utc>,
    pub(super) status: Mutex<String>,
    pub(super) terminal: Mutex<Option<pb::TakeExecutionResultResponse>>,
    pub(super) result_notify: Notify,
    pub(super) cancellation: CancellationToken,
    pub(super) delivery_lost: AtomicBool,
}

#[cfg(test)]
mod terminal_notifications_tests {
    use super::{ResultSessionKey, TerminalNotifications};

    #[tokio::test]
    async fn terminal_notification_wakes_only_the_matching_execution() {
        let notifications = TerminalNotifications::default();
        let execution: ResultSessionKey = (
            "org".into(),
            "project".into(),
            "environment".into(),
            "execution".into(),
            "run".into(),
        );
        let other_execution: ResultSessionKey = (
            "org".into(),
            "project".into(),
            "environment".into(),
            "other".into(),
            "run".into(),
        );
        let mut receiver = notifications.subscribe(&execution);
        let other_receiver = notifications.subscribe(&other_execution);

        notifications.notify(&execution);

        assert!(receiver.changed().await.is_ok());
        assert!(*receiver.borrow_and_update());
        assert!(matches!(other_receiver.has_changed(), Ok(false)));

        notifications.notify(&execution);
        assert!(receiver.changed().await.is_err());
    }
}

fn result_session_key(scope: &ControlScope, execution: &CoreExecutionRef) -> ResultSessionKey {
    (
        scope.organization.clone(),
        scope.namespace.clone(),
        scope.environment.clone(),
        execution.execution_id.to_string(),
        execution.run_id.to_string(),
    )
}

fn result_session_key_for_view(view: &ExecutionView) -> ResultSessionKey {
    (
        view.metadata.scope.organization_id.clone(),
        view.metadata.scope.project_id.clone(),
        view.metadata.scope.environment.clone(),
        view.execution.execution_id.to_string(),
        view.execution.run_id.to_string(),
    )
}

/// Composition options of an [`EmbeddedControlHost`] beyond its runtime and token.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EmbeddedControlOptions {
    pub require_graph_admission: bool,
    pub disable_failed_attempt_input_capture: bool,
    pub result_reservation: ResultReservationWindow,
    pub server: ServerLimitsConfig,
    pub sessions: SessionLimitsConfig,
    pub capacity_findings: Vec<Value>,
}

/// Administrative credential, revocation, and egress bindings shared by Host commands.
#[derive(Default)]
pub struct HostAdminControlBindings {
    pub engine_accepted_tokens: Option<Arc<AcceptedTokens>>,
    pub revocations: Option<Arc<RevocationList>>,
    pub session_revoker: Option<Arc<dyn WorkerSessionRevocationPort>>,
    pub egress_control: Option<Arc<dyn EgressPolicyControlPort>>,
    pub archive_control: Option<Arc<dyn TenantArchiveControlPort>>,
    pub secret_allowlists: Option<Arc<dyn TenantSecretAllowlistControlPort>>,
}

pub struct EmbeddedControlHost {
    runtime: Arc<RwLock<FlektorRuntime>>,
    #[cfg(test)]
    runtime_read_gate: Option<Arc<RuntimeReadGate>>,
    token: ConstantTimeToken,
    scope_credentials: Arc<StdRwLock<Arc<[ScopedControlCredential]>>>,
    worker_broker: Option<Arc<WorkerActivationBroker>>,
    receipts: Arc<Mutex<BTreeMap<ControlReceiptIdentity, ControlReceiptRecord>>>,
    remote_resolver: Option<Arc<dyn RemoteResolverPort>>,
    remote_cache: Arc<RemoteResolverCache<SystemClock>>,
    remote_policy: RemoteResolutionPolicy,
    remote_trust_root: Option<Arc<dyn DefinitionTrustRootPort>>,
    remote_trust_policy: DefinitionTrustPolicy,
    node_test_source: Option<Arc<dyn DraftRevisionSource>>,
    in_memory: bool,
    stateless_start_admission: Arc<StatelessStartAdmission>,
    terminal_retention: Arc<TerminalRetention>,
    terminal_retention_window: Duration,
    terminal_retention_capacity: usize,
    host_profile: Option<(String, u32)>,
    require_graph_admission: bool,
    disable_failed_attempt_input_capture: bool,
    retain_in_memory_execution_history: AtomicBool,
    result_reservations: Arc<ResultReservations>,
    workflow_results: Arc<WorkflowResults>,
    terminal_notifications: Arc<TerminalNotifications>,
    terminal_signals_enabled: bool,
    terminal_wakeups: Arc<TerminalWakeups>,
    node_test_sessions: Arc<Mutex<BTreeMap<ResultSessionKey, Arc<NodeTestSession>>>>,
    pending_ephemeral_purges: Arc<Mutex<BTreeSet<ResultSessionKey>>>,
    failed_ephemeral_purges: Arc<Mutex<BTreeSet<ResultSessionKey>>>,
    ephemeral_idempotency_keys: Arc<Mutex<BTreeMap<ResultSessionKey, String>>>,
    background_cancel: CancellationToken,
    shutting_down: AtomicBool,
    terminal_monitor_tasks: Mutex<JoinSet<()>>,
    terminal_monitor_failed: AtomicBool,
    server: ServerLimitsConfig,
    sessions: SessionLimitsConfig,
    capacity_findings: Vec<Value>,
    runtime_config: Arc<RuntimeConfigManager>,
    message_admission: MessageAdmission,
    promise_callback_rate_limiter: PromiseCallbackRateLimiter,
    admin_store: Option<Arc<dyn HostAdminStorePort>>,
    visibility_query: Option<Arc<dyn ExecutionVisibilityQueryPort>>,
    batch_recovery_preview_store: Option<Arc<dyn BatchPreviewPort>>,
    batch_recovery_ledger_store: Option<Arc<dyn BatchLedgerPort>>,
    batch_recovery_dispatch_task: Mutex<DispatcherSlot>,
    control_identity_verifier: StdRwLock<Option<Arc<dyn RequestIdentityVerifier>>>,
    visibility_identity_verifier: Option<Arc<dyn RequestIdentityVerifier>>,
    visibility_rate_limiter: VisibilityQueryRateLimiter,
    schedule_store: Option<Arc<dyn ScheduleStorePort>>,
    schedule_dispatcher: Option<Arc<dyn DurableScheduleDispatchPort>>,
    schedule_dispatch_task: Mutex<DispatcherSlot>,
    schedule_identity_verifier: Option<Arc<dyn RequestIdentityVerifier>>,
    schedule_audit: Option<Arc<dyn AdminAuditPort>>,
    admin_identity_verifier: Option<Arc<dyn RequestIdentityVerifier>>,
    admin_audit: Option<Arc<dyn AdminAuditPort>>,
    archive_control: Option<Arc<dyn ArchiveControlPort>>,
}

#[cfg(test)]
pub(super) struct RuntimeReadGate {
    entered: Notify,
    release: Notify,
}

#[cfg(test)]
impl RuntimeReadGate {
    pub(super) fn new() -> Self {
        Self {
            entered: Notify::new(),
            release: Notify::new(),
        }
    }

    pub(super) async fn pause(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }

    pub(super) async fn wait_until_paused(&self) {
        self.entered.notified().await;
    }

    pub(super) fn resume(&self) {
        self.release.notify_one();
    }
}

/// Supervision state of one background dispatcher.
///
/// The handle stays here until the task has exited, so a caller whose deadline expired leaves the
/// task owned and a later stop observes it again. A failed join stays failed.
#[derive(Debug, Default)]
enum DispatcherSlot {
    #[default]
    Idle,
    Running(JoinHandle<()>),
    Failed,
}

impl DispatcherSlot {
    fn install(slot: &Mutex<Self>, task: JoinHandle<()>) -> Result<(), String> {
        let mut slot = slot
            .try_lock()
            .map_err(|_| "background dispatcher task slot is in use".to_owned())?;
        *slot = Self::Running(task);
        Ok(())
    }

    /// Waits for the task and reports whether it failed. Dropping the future keeps the handle.
    async fn join(&mut self) -> bool {
        if let Self::Running(task) = self {
            *self = if task.await.is_err() {
                Self::Failed
            } else {
                Self::Idle
            };
        }
        matches!(self, Self::Failed)
    }
}

struct ShutdownPreparation {
    deadline_at: TimeInstant,
    join_timed_out: bool,
    join_failed: bool,
    pending_cleanup: bool,
}

impl ShutdownPreparation {
    fn remaining(&self) -> Duration {
        self.deadline_at
            .saturating_duration_since(TimeInstant::now())
    }

    fn validate(&self) -> Result<(), String> {
        if self.join_timed_out {
            return Err("embedded host shutdown timed out waiting for background tasks".into());
        }
        if self.join_failed {
            return Err("embedded host background task failed while joining".into());
        }
        if self.pending_cleanup {
            return Err(
                "embedded host shutdown stopped with stateless terminal cleanup still pending"
                    .into(),
            );
        }
        Ok(())
    }
}

impl Drop for EmbeddedControlHost {
    fn drop(&mut self) {
        self.background_cancel.cancel();
    }
}

struct RemoteRegistrationMetadata {
    source_ref: RemoteReference,
    resolved: ResolvedRemote,
}

struct GraphRegistrationMetadata {
    workflow_id: String,
    version: String,
    digest: String,
    event_catalog_digest: String,
    migration_map: Option<MigrationMap>,
}

struct EmbeddedWatchState {
    runtime: Arc<RwLock<FlektorRuntime>>,
    execution: CoreExecutionRef,
    scope: ControlScope,
    cursor: u64,
    initial_snapshot: Option<pb::ExecutionDetail>,
    pending: VecDeque<Result<pb::ExecutionEvent, ControlError>>,
    complete: bool,
    poll_interval: Duration,
}

impl EmbeddedWatchState {
    async fn next_event(&mut self) -> Option<Result<pb::ExecutionEvent, ControlError>> {
        if let Some(snapshot) = self.initial_snapshot.take() {
            return Some(Ok(pb::ExecutionEvent {
                cursor: self.cursor,
                observed_at: Utc::now().to_rfc3339(),
                event: Some(pb::execution_event::Event::Snapshot(snapshot)),
            }));
        }
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Some(event);
            }
            if self.complete {
                return None;
            }
            let update = {
                let handle = {
                    let runtime = self.runtime.read().await;
                    runtime.read_handle()
                };
                let view = handle.load_execution(&self.execution).await;
                match view {
                    Ok(Some(view)) => {
                        let store = {
                            let runtime = self.runtime.read().await;
                            runtime.host().store().cloned()
                        };
                        match store {
                            Some(store) => {
                                let context = NodeContext::new().with_execution(
                                    &self.execution,
                                    "control-watch",
                                    &ExecutionContext::default(),
                                );
                                store
                                    .replay_events_page(
                                        &context,
                                        &self.execution,
                                        Some(self.cursor),
                                        DEFAULT_REPLAY_PAGE_SIZE,
                                    )
                                    .await
                                    .map(|page| (view, page))
                            }
                            None => Err(internal::CoreError::Store {
                                reason: "execution event store is not configured".into(),
                            }),
                        }
                    }
                    Ok(None) => Err(internal::CoreError::ExecutionNotFound),
                    Err(error) => Err(error),
                }
            };
            let (view, page) = match update {
                Ok(update) => update,
                Err(error) => {
                    self.complete = true;
                    return Some(Err(runtime_core_error(error)));
                }
            };
            if let Err(error) = ensure_scope(&view, &self.scope) {
                self.complete = true;
                return Some(Err(error));
            }
            if page
                .available_from
                .is_some_and(|available_from| self.cursor.saturating_add(1) < available_from)
            {
                self.complete = true;
                return Some(Err(ControlError::new(
                    ControlErrorCode::HistoryGap,
                    "execution watch cursor is older than the retained event history",
                )));
            }
            for event in page.events {
                if event.sequence <= self.cursor {
                    continue;
                }
                self.cursor = event.sequence;
                if let Some(entry) = event.after.timeline.last() {
                    self.pending.push_back(Ok(pb::ExecutionEvent {
                        cursor: event.sequence,
                        observed_at: event.at.to_rfc3339(),
                        event: Some(pb::execution_event::Event::Timeline(timeline_entry(
                            event.sequence,
                            entry,
                        ))),
                    }));
                }
            }
            if view.status.is_terminal() {
                self.pending.push_back(Ok(pb::ExecutionEvent {
                    cursor: self.cursor.max(view.revision.max(0) as u64),
                    observed_at: Utc::now().to_rfc3339(),
                    event: Some(pb::execution_event::Event::Terminal(pb::Terminal {
                        status: view.status.as_str().into(),
                    })),
                }));
                self.complete = true;
            }
            if let Some(event) = self.pending.pop_front() {
                return Some(event);
            }
            TimeSleep(self.poll_interval).await;
        }
    }
}

struct SystemClock;

impl RemoteResolutionClock for SystemClock {
    fn now(&self) -> Duration {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
    }
}

impl EmbeddedControlHost {
    #[cfg(any(test, feature = "testing"))]
    pub fn new(token: impl Into<String>) -> Result<Arc<Self>, String> {
        let token = token.into();
        Self::validate_token(&token)?;
        let runtime = FlektorRuntime::in_memory().map_err(|error| error.to_string())?;
        Self::from_runtime(token, runtime)
    }

    /// Builds an in-memory Control host with an immutable draft revision source.
    #[cfg(any(test, feature = "testing"))]
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: new host must be uniquely owned."
    )]
    pub fn with_node_test_draft_source<S>(
        token: impl Into<String>,
        source: S,
    ) -> Result<Arc<Self>, String>
    where
        S: DraftRevisionSource + 'static,
    {
        let mut host = Self::new(token)?;
        Arc::get_mut(&mut host)
            .expect("new host must be uniquely owned")
            .node_test_source = Some(Arc::new(source));
        Ok(host)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn with_remote_resolver<R>(
        token: impl Into<String>,
        resolver: R,
    ) -> Result<Arc<Self>, String>
    where
        R: RemoteResolverPort + 'static,
    {
        Self::with_remote_resolver_and_policy(token, resolver, RemoteResolutionPolicy::default())
    }

    #[cfg(any(test, feature = "testing"))]
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: new host must be uniquely owned."
    )]
    pub fn with_remote_resolver_and_policy<R>(
        token: impl Into<String>,
        resolver: R,
        policy: RemoteResolutionPolicy,
    ) -> Result<Arc<Self>, String>
    where
        R: RemoteResolverPort + 'static,
    {
        let mut host = Self::new(token)?;
        Arc::get_mut(&mut host)
            .expect("new host must be uniquely owned")
            .remote_resolver = Some(Arc::new(resolver));
        Arc::get_mut(&mut host)
            .expect("new host must be uniquely owned")
            .remote_policy = policy;
        Ok(host)
    }

    #[cfg(all(any(test, feature = "testing"), feature = "egress"))]
    pub fn with_http_remote_resolver(
        token: impl Into<String>,
        policy: EgressPolicy,
    ) -> Result<Arc<Self>, String> {
        let resolver = HttpRemoteResolver::with_policy(policy).map_err(|error| {
            format!("embedded HTTP remote resolver configuration failed: {error}")
        })?;
        Self::with_remote_resolver(token, resolver)
    }

    #[cfg(any(test, feature = "testing"))]
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: new host must be uniquely owned."
    )]
    pub fn with_remote_resolver_and_trust_root<R, T>(
        token: impl Into<String>,
        resolver: R,
        trust_root: T,
    ) -> Result<Arc<Self>, String>
    where
        R: RemoteResolverPort + 'static,
        T: DefinitionTrustRootPort + 'static,
    {
        let mut host = Self::with_remote_resolver(token, resolver)?;
        let state = Arc::get_mut(&mut host).expect("new host must be uniquely owned");
        state.remote_trust_root = Some(Arc::new(trust_root));
        state.remote_trust_policy = DefinitionTrustPolicy::Required;
        Ok(host)
    }

    pub async fn with_port_bridge(
        token: impl Into<String>,
        endpoint: impl Into<String>,
        bridge_token: impl Into<String>,
    ) -> Result<Arc<Self>, String> {
        let token = token.into();
        let bridge_token = bridge_token.into();
        if token.len() < 64 {
            return Err("embedded control token must contain at least 64 bytes".into());
        }
        if bridge_token.len() < 64 {
            return Err("embedded port bridge token must contain at least 64 bytes".into());
        }
        let endpoint = endpoint.into();
        if endpoint.trim().is_empty() {
            return Err("embedded port bridge endpoint must not be empty".into());
        }
        let client = PortBridgeClient::connect(endpoint.clone())
            .await
            .map_err(|_error| {
                format!(
                    "embedded port bridge connection failed: {error}",
                    error = "<redacted>"
                )
            })?
            .with_authorization(bridge_token.clone());
        let transport: Arc<dyn PortBridgeTransport> = Arc::new(client);
        let bridge_capabilities = port_bridge::validate_durable_port_bridge_with_activation(
            transport.as_ref(),
            true,
            true,
        )
        .await
        .map_err(|_error| {
            format!(
                "embedded port bridge is not ready: {error}",
                error = "<redacted>"
            )
        })?;
        let deployment_registry_enabled = bridge_capabilities
            .iter()
            .any(|capability| capability == "deploymentRegistry");
        let host = HostBuilder::new()
            .remote_port_bridge(
                RemotePortBridgeConfig::new(endpoint, 10_000)
                    .with_authorization(bridge_token)
                    .with_durable_activation_required(true)
                    .with_deployment_registry_enabled(deployment_registry_enabled)
                    .with_transport(transport),
            )
            .builtins_all()
            .build()
            .map_err(|_error| {
                format!("embedded host build failed: {error}", error = "<redacted>")
            })?;
        let runtime = FlektorRuntime::from_host(host).map_err(|error| error.to_string())?;
        Self::from_runtime(token, runtime)
    }

    #[cfg(any(test, feature = "testing"))]
    fn validate_token(token: &str) -> Result<(), String> {
        if token.len() < 64 {
            return Err("embedded control token must contain at least 64 bytes".into());
        }
        Ok(())
    }

    async fn prepare_shutdown(&self, deadline: Duration) -> ShutdownPreparation {
        let deadline_at = TimeInstant::now() + deadline;
        self.shutting_down.store(true, Ordering::Release);
        self.background_cancel.cancel();
        let monitor_join = async {
            let mut tasks = self.terminal_monitor_tasks.lock().await;
            while let Some(result) = tasks.join_next().await {
                self.record_monitor_result(&result);
            }
            self.terminal_monitor_failed.load(Ordering::Acquire)
        };
        let schedule_dispatch_join =
            async { self.schedule_dispatch_task.lock().await.join().await };
        let batch_recovery_dispatch_join =
            async { self.batch_recovery_dispatch_task.lock().await.join().await };
        let background_join = async {
            let (monitor_failed, schedule_failed, recovery_failed) = tokio::join!(
                monitor_join,
                schedule_dispatch_join,
                batch_recovery_dispatch_join
            );
            monitor_failed || schedule_failed || recovery_failed
        };
        let (mut join_timed_out, join_failed) =
            match TimeTimeoutAt(deadline_at, background_join).await {
                Ok(join_failed) => (false, join_failed),
                Err(_) => (true, false),
            };
        self.result_reservations.clear();
        self.workflow_results.close();
        let pending_cleanup =
            match TimeTimeoutAt(deadline_at, self.pending_ephemeral_purges.lock()).await {
                Ok(pending) => !pending.is_empty(),
                Err(_) => {
                    join_timed_out = true;
                    false
                }
            };
        ShutdownPreparation {
            deadline_at,
            join_timed_out,
            join_failed,
            pending_cleanup,
        }
    }

    fn record_monitor_result(&self, result: &Result<(), JoinError>) {
        if result.is_err() {
            self.terminal_monitor_failed.store(true, Ordering::Release);
        }
    }

    /// Stops the background tasks and the runtime against one absolute deadline.
    ///
    /// The deadline covers joining the tasks and acquiring the Host locks. A task that is still
    /// running when it expires stays supervised, so a later call observes its outcome.
    ///
    /// # Errors
    ///
    /// Returns a sanitized description when the deadline expires, a background task failed,
    /// terminal cleanup is still pending, or the runtime cannot shut down.
    pub async fn shutdown(&self, deadline: Duration) -> Result<(), String> {
        let preparation = self.prepare_shutdown(deadline).await;
        TimeTimeoutAt(preparation.deadline_at, self.runtime.write())
            .await
            .map_err(|_| "embedded host shutdown timed out waiting for the runtime".to_owned())?
            .shutdown(preparation.remaining())
            .await
            .map_err(|_error| {
                format!(
                    "embedded worker shutdown failed: {error}",
                    error = "<redacted>"
                )
            })?;
        preparation.validate()
    }

    pub async fn drain(&self, deadline: Duration, reason: &str) -> Result<ShutdownOutcome, String> {
        let preparation = self.prepare_shutdown(deadline).await;
        let outcome = TimeTimeoutAt(preparation.deadline_at, self.runtime.write())
            .await
            .map_err(|_| "embedded Host drain timed out waiting for the runtime".to_owned())?
            .drain(preparation.remaining(), reason, None)
            .await
            .map_err(|_error| {
                format!("embedded Host drain failed: {error}", error = "<redacted>")
            })?;
        preparation.validate()?;
        Ok(outcome)
    }

    pub fn worker_broker(&self) -> Option<Arc<WorkerActivationBroker>> {
        self.worker_broker.clone()
    }

    /// Returns the in-process structure counts used by sustained-load diagnostics.
    #[cfg(feature = "memory-diagnostics")]
    #[doc(hidden)]
    pub async fn memory_structure_snapshot(&self) -> Value {
        let runtime = {
            let runtime = self.runtime.read().await;
            runtime
                .read_handle()
                .volatile_cleanup()
                .map(|cleanup| cleanup.memory_structure_counts())
                .unwrap_or_default()
        };
        let result_reservations = self.result_reservations.len();
        let terminal_retention = self.terminal_retention.len();
        let control_receipts = self.receipts.lock().await.len();
        let node_test_sessions = self.node_test_sessions.lock().await.len();
        let pending_ephemeral_purges = self.pending_ephemeral_purges.lock().await.len();
        let failed_ephemeral_purges = self.failed_ephemeral_purges.lock().await.len();
        let ephemeral_idempotency_keys = self.ephemeral_idempotency_keys.lock().await.len();
        let terminal_monitor_tasks = self.terminal_monitor_tasks.lock().await.len();
        let worker_broker = match &self.worker_broker {
            Some(broker) => {
                let (sessions, pending_activations, credit_stalls) = broker.memory_snapshot().await;
                json!({
                    "sessions": sessions,
                    "pendingActivations": pending_activations,
                    "creditStalls": credit_stalls
                })
            }
            None => Value::Null,
        };
        json!({
            "runtime": runtime,
            "host": {
                "terminalRetention": {
                    "entries": terminal_retention,
                    "capacity": self.terminal_retention_capacity
                },
                "resultSessions": {
                    "entries": result_reservations,
                    "capacity": usize::try_from(self.sessions.max_result_sessions).unwrap_or(usize::MAX)
                },
                "controlReceipts": {
                    "entries": control_receipts,
                    "capacity": usize::try_from(self.sessions.max_control_receipts).unwrap_or(usize::MAX)
                },
                "nodeTestSessions": node_test_sessions,
                "pendingEphemeralPurges": pending_ephemeral_purges,
                "failedEphemeralPurges": failed_ephemeral_purges,
                "ephemeralIdempotencyKeys": ephemeral_idempotency_keys,
                "terminalMonitorTasks": terminal_monitor_tasks
            },
            "workerBroker": worker_broker
        })
    }

    /// Returns the volatile cleanup coordinator used by the stateless terminal monitor.
    #[cfg(any(test, feature = "testing"))]
    pub async fn volatile_cleanup(&self) -> Option<Arc<VolatileExecutionCleanup>> {
        self.runtime.read().await.read_handle().volatile_cleanup()
    }

    /// Returns manual workflow circuit-breaker operations for one product scope.
    pub async fn workflow_circuit_breaker(
        &self,
        scope: ProductScope,
    ) -> WorkflowCircuitBreakerControl {
        self.runtime.read().await.workflow_circuit_breaker(scope)
    }

    /// Retain completed execution history while an in-memory host remains alive.
    pub fn retain_in_memory_execution_history(&self) {
        self.retain_in_memory_execution_history
            .store(true, Ordering::Release);
    }

    pub fn from_runtime(token: String, runtime: FlektorRuntime) -> Result<Arc<Self>, String> {
        Self::from_runtime_with_broker(token, runtime, None)
    }

    /// Builds a Control host around a selected runtime and draft revision source.
    #[cfg(any(test, feature = "testing"))]
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: new host must be uniquely owned."
    )]
    pub fn from_runtime_with_node_test_source<S>(
        token: String,
        runtime: FlektorRuntime,
        source: S,
    ) -> Result<Arc<Self>, String>
    where
        S: DraftRevisionSource + 'static,
    {
        let mut host = Self::from_runtime_unstarted(token, runtime)?;
        Arc::get_mut(&mut host)
            .expect("new host must be uniquely owned")
            .node_test_source = Some(Arc::new(source));
        Self::start_background_dispatchers(&host)?;
        Ok(host)
    }

    pub fn from_runtime_with_broker(
        token: String,
        runtime: FlektorRuntime,
        worker_broker: Option<Arc<WorkerActivationBroker>>,
    ) -> Result<Arc<Self>, String> {
        Self::from_runtime_with_admission(token, runtime, worker_broker, false)
    }

    pub fn from_runtime_with_admission(
        token: String,
        runtime: FlektorRuntime,
        worker_broker: Option<Arc<WorkerActivationBroker>>,
        require_graph_admission: bool,
    ) -> Result<Arc<Self>, String> {
        Self::from_runtime_with_options(
            token,
            runtime,
            worker_broker,
            EmbeddedControlOptions {
                require_graph_admission,
                ..EmbeddedControlOptions::default()
            },
        )
    }

    /// Builds a Control host with explicit admission and terminal-result reservation options.
    pub fn from_runtime_with_options(
        token: String,
        runtime: FlektorRuntime,
        worker_broker: Option<Arc<WorkerActivationBroker>>,
        options: EmbeddedControlOptions,
    ) -> Result<Arc<Self>, String> {
        Self::from_runtime_with_profile(token, runtime, worker_broker, options, None)
    }

    pub fn from_runtime_with_profile(
        token: String,
        runtime: FlektorRuntime,
        worker_broker: Option<Arc<WorkerActivationBroker>>,
        options: EmbeddedControlOptions,
        host_profile: Option<(String, u32)>,
    ) -> Result<Arc<Self>, String> {
        let host = Self::from_runtime_with_profile_unstarted(
            token,
            runtime,
            worker_broker,
            options,
            host_profile,
        )?;
        Self::start_background_dispatchers(&host)?;
        Ok(host)
    }

    fn from_runtime_with_profile_unstarted(
        token: String,
        runtime: FlektorRuntime,
        worker_broker: Option<Arc<WorkerActivationBroker>>,
        options: EmbeddedControlOptions,
        host_profile: Option<(String, u32)>,
    ) -> Result<Arc<Self>, String> {
        let in_memory = runtime.is_in_memory();
        let terminal_notifications = Arc::new(TerminalNotifications::default());
        let terminal_signals_enabled = if in_memory {
            let notifications = Arc::clone(&terminal_notifications);
            runtime
                .set_terminal_callback(Arc::new(move |_context, view| {
                    notifications.notify(&result_session_key_for_view(view));
                    Ok(())
                }))
                .is_ok()
        } else {
            false
        };
        let runtime_config = runtime.runtime_config();
        let limits = runtime_config
            .try_config()
            .map_err(|error| error.to_string())?
            .limits;
        let visibility_query = runtime
            .host()
            .ports()
            .connector::<ExecutionVisibilityQueryConnectorKey>()
            .ok();
        let batch_recovery_preview_store = runtime
            .host()
            .ports()
            .connector::<BatchPreviewConnectorKey>()
            .ok();
        let batch_recovery_ledger_store = runtime
            .host()
            .ports()
            .connector::<BatchLedgerConnectorKey>()
            .ok();
        let admin_store = runtime
            .host()
            .ports()
            .connector::<HostAdminStoreConnectorKey>()
            .ok();
        let schedule_store = runtime
            .host()
            .ports()
            .connector::<ScheduleStoreConnectorKey>()
            .ok();
        let worker_broker = worker_broker
            .or_else(|| {
                runtime
                    .host()
                    .ports()
                    .connector::<DurableActivationConnectorKey>()
                    .ok()
                    .map(|authority| Arc::new(WorkerActivationBroker::with_port(authority)))
            })
            .or_else(|| in_memory.then(|| Arc::new(WorkerActivationBroker::volatile())));
        let scope_credentials = Arc::new(StdRwLock::new(Arc::from([])));
        #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
        let archive_control = runtime.host().archive().map(|archive| {
            archive.authorize_with(Arc::new(archive_access::ArchiveAccess {
                configured: runtime.host().authorization_port().cloned(),
                credentials: Arc::clone(&scope_credentials),
            }));
            archive.exporter() as Arc<dyn ArchiveControlPort>
        });
        #[cfg(not(all(flektor_host_s3, not(target_arch = "wasm32"))))]
        let archive_control: Option<Arc<dyn ArchiveControlPort>> = None;
        let host = Arc::new(Self {
            runtime: Arc::new(RwLock::new(runtime)),
            #[cfg(test)]
            runtime_read_gate: None,
            token: ConstantTimeToken::new(token),
            scope_credentials,
            worker_broker,
            receipts: Arc::new(Mutex::new(BTreeMap::new())),
            remote_resolver: None,
            remote_cache: Arc::new(RemoteResolverCache::new(SystemClock)),
            remote_policy: RemoteResolutionPolicy::default(),
            remote_trust_root: None,
            remote_trust_policy: DefinitionTrustPolicy::Optional,
            node_test_source: None,
            in_memory,
            stateless_start_admission: Arc::new(StatelessStartAdmission::default()),
            terminal_retention: Arc::new(TerminalRetention::new()),
            terminal_retention_window: Duration::from_millis(
                limits.terminal_execution_retention_ms,
            ),
            terminal_retention_capacity: limits.terminal_execution_retention_count,
            host_profile,
            require_graph_admission: options.require_graph_admission,
            disable_failed_attempt_input_capture: options.disable_failed_attempt_input_capture,
            retain_in_memory_execution_history: AtomicBool::new(false),
            workflow_results: Arc::new(WorkflowResults::new(
                options.result_reservation.duration(),
                usize::try_from(options.sessions.max_result_sessions).unwrap_or(usize::MAX),
            )),
            result_reservations: Arc::new(ResultReservations::new(
                options.result_reservation,
                usize::try_from(options.sessions.max_result_sessions).unwrap_or(usize::MAX),
            )),
            terminal_notifications,
            terminal_signals_enabled,
            terminal_wakeups: Arc::new(TerminalWakeups::default()),
            node_test_sessions: Arc::new(Mutex::new(BTreeMap::new())),
            pending_ephemeral_purges: Arc::new(Mutex::new(BTreeSet::new())),
            failed_ephemeral_purges: Arc::new(Mutex::new(BTreeSet::new())),
            ephemeral_idempotency_keys: Arc::new(Mutex::new(BTreeMap::new())),
            background_cancel: CancellationToken::new(),
            shutting_down: AtomicBool::new(false),
            terminal_monitor_tasks: Mutex::new(JoinSet::new()),
            terminal_monitor_failed: AtomicBool::new(false),
            server: options.server,
            sessions: options.sessions,
            capacity_findings: options.capacity_findings,
            runtime_config,
            message_admission: MessageAdmission::default(),
            promise_callback_rate_limiter: PromiseCallbackRateLimiter::default(),
            admin_store,
            visibility_query,
            batch_recovery_preview_store,
            batch_recovery_ledger_store,
            batch_recovery_dispatch_task: Mutex::new(DispatcherSlot::Idle),
            control_identity_verifier: StdRwLock::new(None),
            visibility_identity_verifier: None,
            visibility_rate_limiter: VisibilityQueryRateLimiter::default(),
            schedule_dispatcher: schedule_store
                .as_ref()
                .and_then(|store| store.dispatch_port()),
            schedule_store,
            schedule_dispatch_task: Mutex::new(DispatcherSlot::Idle),
            schedule_identity_verifier: None,
            schedule_audit: None,
            admin_identity_verifier: None,
            admin_audit: None,
            archive_control,
        });
        Ok(host)
    }

    fn from_runtime_unstarted(token: String, runtime: FlektorRuntime) -> Result<Arc<Self>, String> {
        Self::from_runtime_with_profile_unstarted(
            token,
            runtime,
            None,
            EmbeddedControlOptions::default(),
            None,
        )
    }

    /// Starts the background work of the durable stores that this Host has.
    fn start_background_dispatchers(host: &Arc<Self>) -> Result<(), String> {
        Self::start_schedule_dispatcher(host)?;
        Self::start_batch_recovery_dispatcher(host)
    }

    fn start_schedule_dispatcher(host: &Arc<Self>) -> Result<(), String> {
        let Some(dispatcher) = host.schedule_dispatcher.clone() else {
            return Ok(());
        };
        let task = schedules::ScheduleDispatcher::spawn(
            dispatcher,
            Arc::downgrade(host),
            host.background_cancel.clone(),
        )?;
        DispatcherSlot::install(&host.schedule_dispatch_task, task)?;
        Ok(())
    }

    fn start_batch_recovery_dispatcher(host: &Arc<Self>) -> Result<(), String> {
        let Some(ledger) = host.batch_recovery_ledger_store.clone() else {
            return Ok(());
        };
        let task = batch_recovery_dispatch::BatchDispatcher::spawn(
            ledger,
            Arc::downgrade(host),
            host.background_cancel.clone(),
        )?;
        DispatcherSlot::install(&host.batch_recovery_dispatch_task, task)?;
        Ok(())
    }

    pub fn from_runtime_with_archive_control(
        token: String,
        runtime: FlektorRuntime,
        archive_control: Arc<dyn ArchiveControlPort>,
    ) -> Result<Arc<Self>, String> {
        let mut host = Self::from_runtime_unstarted(token, runtime)?;
        let host_ref = Arc::get_mut(&mut host)
            .ok_or_else(|| "new embedded host must be uniquely owned".to_owned())?;
        host_ref.archive_control = Some(archive_control);
        Self::start_background_dispatchers(&host)?;
        Ok(host)
    }

    /// Builds a control Host with identity verification and required audit for durable admin actions.
    pub fn from_runtime_with_admin_control(
        token: String,
        runtime: FlektorRuntime,
        identity_verifier: Arc<dyn RequestIdentityVerifier>,
        audit: Arc<dyn AdminAuditPort>,
    ) -> Result<Arc<Self>, String> {
        let mut host = Self::from_runtime_unstarted(token, runtime)?;
        let host_ref = Arc::get_mut(&mut host)
            .ok_or_else(|| "new embedded host must be uniquely owned".to_owned())?;
        host_ref.admin_identity_verifier = Some(identity_verifier);
        host_ref.admin_audit = Some(audit);
        Self::start_background_dispatchers(&host)?;
        Ok(host)
    }

    pub fn from_runtime_with_schedule_control(
        token: String,
        runtime: FlektorRuntime,
        store: Arc<dyn ScheduleStorePort>,
        identity_verifier: Arc<dyn RequestIdentityVerifier>,
        audit: Option<Arc<dyn AdminAuditPort>>,
    ) -> Result<Arc<Self>, String> {
        let mut host = Self::from_runtime_unstarted(token, runtime)?;
        {
            let host_ref = Arc::get_mut(&mut host)
                .ok_or_else(|| "new embedded host must be uniquely owned".to_owned())?;
            host_ref.schedule_dispatcher = store.dispatch_port();
            host_ref.schedule_store = Some(store);
            host_ref.schedule_identity_verifier = Some(Arc::clone(&identity_verifier));
            host_ref.schedule_audit = audit.as_ref().map(Arc::clone);
            host_ref.admin_identity_verifier = Some(identity_verifier);
            host_ref.admin_audit = audit;
        }
        Self::start_background_dispatchers(&host)?;
        Ok(host)
    }

    pub fn from_runtime_with_visibility_query(
        token: String,
        runtime: FlektorRuntime,
        visibility_query: Arc<dyn ExecutionVisibilityQueryPort>,
    ) -> Result<Arc<Self>, String> {
        let mut host = Self::from_runtime_unstarted(token, runtime)?;
        let host_ref = Arc::get_mut(&mut host)
            .ok_or_else(|| "new embedded host must be uniquely owned".to_owned())?;
        host_ref.visibility_query = Some(visibility_query);
        Self::start_background_dispatchers(&host)?;
        Ok(host)
    }

    pub fn from_runtime_with_visibility_identity_verifier(
        token: String,
        runtime: FlektorRuntime,
        identity_verifier: Arc<dyn RequestIdentityVerifier>,
    ) -> Result<Arc<Self>, String> {
        let mut host = Self::from_runtime_unstarted(token, runtime)?;
        let host_ref = Arc::get_mut(&mut host)
            .ok_or_else(|| "new embedded host must be uniquely owned".to_owned())?;
        host_ref.visibility_identity_verifier = Some(identity_verifier);
        Self::start_background_dispatchers(&host)?;
        Ok(host)
    }

    pub fn admin_commands(
        &self,
        authorizer: Arc<dyn AdminAuthorizerPort>,
        audit: Option<Arc<dyn AdminAuditPort>>,
        accepted_tokens: Arc<AcceptedTokens>,
    ) -> Arc<dyn HostAdminCommandsPort> {
        self.admin_commands_with_engine_tokens(authorizer, audit, accepted_tokens, None)
    }

    pub fn admin_commands_with_engine_tokens(
        &self,
        authorizer: Arc<dyn AdminAuthorizerPort>,
        audit: Option<Arc<dyn AdminAuditPort>>,
        accepted_tokens: Arc<AcceptedTokens>,
        engine_accepted_tokens: Option<Arc<AcceptedTokens>>,
    ) -> Arc<dyn HostAdminCommandsPort> {
        let mut commands = HostAdminCommands::new(
            Arc::clone(&self.runtime),
            authorizer,
            audit,
            self.admin_store.clone(),
        )
        .with_accepted_tokens(accepted_tokens)
        .with_schedule_store(self.schedule_store.clone());
        if let Some(engine_accepted_tokens) = engine_accepted_tokens {
            commands = commands.with_engine_accepted_tokens(engine_accepted_tokens);
        }
        Arc::new(commands)
    }

    pub async fn restore_admin_session_revocations(
        &self,
        revocations: &RevocationList,
    ) -> Result<(), CoreError> {
        let Some(store) = &self.admin_store else {
            return Ok(());
        };
        let snapshot = store.load_revocation_snapshot().await?;
        revocations
            .restore(snapshot, chrono::Utc::now())
            .map_err(|_| CoreError::AdminUnavailable)
    }

    pub fn admin_commands_with_controls(
        &self,
        authorizer: Arc<dyn AdminAuthorizerPort>,
        audit: Option<Arc<dyn AdminAuditPort>>,
        accepted_tokens: Arc<AcceptedTokens>,
        bindings: HostAdminControlBindings,
    ) -> Arc<dyn HostAdminCommandsPort> {
        self.admin_commands_with_controls_and_quarantine(
            authorizer,
            audit,
            accepted_tokens,
            bindings,
            None,
        )
    }

    pub fn admin_commands_with_controls_and_quarantine(
        &self,
        authorizer: Arc<dyn AdminAuthorizerPort>,
        audit: Option<Arc<dyn AdminAuditPort>>,
        accepted_tokens: Arc<AcceptedTokens>,
        bindings: HostAdminControlBindings,
        quarantine_reprocessor: Option<Arc<dyn QuarantineReprocessPort>>,
    ) -> Arc<dyn HostAdminCommandsPort> {
        let mut commands = HostAdminCommands::new(
            Arc::clone(&self.runtime),
            authorizer,
            audit,
            self.admin_store.clone(),
        )
        .with_accepted_tokens(accepted_tokens)
        .with_schedule_store(self.schedule_store.clone());
        if let (Some(revocations), Some(session_revoker)) =
            (bindings.revocations, bindings.session_revoker)
        {
            commands = commands.with_session_revocation(revocations, session_revoker);
        }
        if let Some(engine_accepted_tokens) = bindings.engine_accepted_tokens {
            commands = commands.with_engine_accepted_tokens(engine_accepted_tokens);
        }
        if let Some(egress_control) = bindings.egress_control {
            commands = commands.with_egress_control(egress_control);
        }
        if let Some(quarantine_reprocessor) = quarantine_reprocessor {
            commands = commands.with_quarantine_reprocessor(quarantine_reprocessor);
        }
        commands = commands
            .with_archive_control(bindings.archive_control)
            .with_secret_allowlists(bindings.secret_allowlists);
        Arc::new(commands)
    }

    /// Control page ceiling of the live configuration; the startup value covers a reload in flight.
    pub(crate) fn control_page_size(&self) -> u32 {
        let limit = self
            .runtime_config
            .try_integer_at("server.maxControlPageSize")
            .unwrap_or(self.server.max_control_page_size);
        u32::try_from(limit).unwrap_or(u32::MAX)
    }

    pub fn server_limits(&self) -> ServerLimitsConfig {
        self.server
    }

    pub async fn readiness_handle(&self) -> HostReadinessHandle {
        self.runtime.read().await.host().readiness_handle()
    }

    pub fn session_limits(&self) -> SessionLimitsConfig {
        self.sessions
    }

    async fn resolve_remote_graph(
        &self,
        scope: &ControlScope,
        source_ref_json: &[u8],
    ) -> Result<(AuthoringWorkflow, String, ResolvedRemote), ControlError> {
        let reference: RemoteReference =
            serde_json::from_slice(source_ref_json).map_err(|_error| {
                ControlError::invalid(format!(
                    "source_ref_json is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
        let resolver = self.remote_resolver.as_deref().ok_or_else(|| {
            ControlError::new(
                ControlErrorCode::Unavailable,
                "remote definition resolution is not configured on this control host",
            )
        })?;
        let mut policy = self.remote_policy.clone();
        policy.policy_identity = format!(
            "{}|{}|{}",
            policy.policy_identity, scope.namespace, scope.environment
        );
        let canonicalizer = |bytes: &[u8]| {
            let document: AuthoringWorkflow =
                serde_json::from_slice(bytes).map_err(|_| RemoteResolveError::InvalidContent)?;
            canonical_document_bytes(&document).map_err(|_| RemoteResolveError::InvalidContent)
        };
        let resolution_context = RemoteResolutionContext {
            fingerprint: None,
            deadline: None,
            credential_reference: None,
        };
        let resolved = self
            .remote_cache
            .resolve_canonicalized(
                resolver,
                &reference,
                &policy,
                &resolution_context,
                &canonicalizer,
            )
            .await
            .map_err(remote_resolution_error)?;
        let document: AuthoringWorkflow =
            serde_json::from_slice(&resolved.bytes).map_err(|_error| {
                ControlError::invalid(format!(
                    "resolved workflow is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
        let converted = AuthoringConverter::convert(&document)
            .map_err(|_| ControlError::invalid("workflow authoring conversion failed"))?;
        let mut artifact = DefinitionArtifact::from_workflow_document(
            &converted,
            remote_provenance(&reference, &resolved)?,
        );
        artifact.signature = resolved.signature.clone();
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        artifact
            .verify_trust(
                &product_scope,
                self.remote_trust_policy,
                self.remote_trust_root.as_deref(),
            )
            .await
            .map_err(core_error)?;
        let digest = canonical_document_digest(&document)?;
        Ok((document, digest, resolved))
    }

    #[cfg(feature = "code")]
    async fn resolve_remote_manifest(
        &self,
        scope: &ControlScope,
        source_ref_json: &[u8],
    ) -> Result<(CodeWorkflowManifest, String, ResolvedRemote), ControlError> {
        let reference: RemoteReference =
            serde_json::from_slice(source_ref_json).map_err(|_error| {
                ControlError::invalid(format!(
                    "source_ref_json is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
        let resolver = self.remote_resolver.as_deref().ok_or_else(|| {
            ControlError::new(
                ControlErrorCode::Unavailable,
                "remote definition resolution is not configured on this control host",
            )
        })?;
        let mut policy = self.remote_policy.clone();
        policy.policy_identity = format!(
            "{}|{}|{}|code",
            policy.policy_identity, scope.namespace, scope.environment
        );
        let canonicalizer = |bytes: &[u8]| {
            let manifest: CodeWorkflowManifest =
                serde_json::from_slice(bytes).map_err(|_| RemoteResolveError::InvalidContent)?;
            serde_json::to_vec(&manifest).map_err(|_| RemoteResolveError::InvalidContent)
        };
        let resolution_context = RemoteResolutionContext {
            fingerprint: None,
            deadline: None,
            credential_reference: None,
        };
        let resolved = self
            .remote_cache
            .resolve_canonicalized(
                resolver,
                &reference,
                &policy,
                &resolution_context,
                &canonicalizer,
            )
            .await
            .map_err(remote_resolution_error)?;
        let manifest: CodeWorkflowManifest =
            serde_json::from_slice(&resolved.bytes).map_err(|_error| {
                ControlError::invalid(format!(
                    "resolved code manifest is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
        manifest.validate().map_err(core_error)?;
        let mut artifact = DefinitionArtifact::stage(
            resolved.bytes.clone(),
            remote_provenance(&reference, &resolved)?,
        );
        artifact.signature = resolved.signature.clone();
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        artifact
            .verify_trust(
                &product_scope,
                self.remote_trust_policy,
                self.remote_trust_root.as_deref(),
            )
            .await
            .map_err(core_error)?;
        Ok((manifest, artifact.digest.to_string(), resolved))
    }

    /// Replaces the in-memory credential snapshot before the Host listeners start.
    #[doc(hidden)]
    pub fn configure_scope_credentials(
        &self,
        credentials: Vec<ScopedControlCredential>,
    ) -> Result<(), String> {
        let mut current = self
            .scope_credentials
            .write()
            .map_err(|_| "scope credential lock is unavailable".to_owned())?;
        if !current.is_empty() {
            return Err("scope credentials are already configured".into());
        }
        *current = Arc::from(credentials);
        Ok(())
    }

    /// Grants every built-in role in one organization to a static test bearer.
    #[cfg(test)]
    pub(crate) fn grant_test_organization(&self, token: &str, organization: &str) {
        let grants = AdminRole::ALL
            .into_iter()
            .map(|role| ScopeGrant {
                organization: organization.into(),
                project: None,
                environment: None,
                role,
            })
            .collect();
        let credential = ScopedControlCredential::static_token(token, grants)
            .expect("test bearer accepts organization grants");
        self.configure_scope_credentials(vec![credential])
            .expect("test scope credentials are configured once");
    }

    /// Installs the verifier used to authenticate configured issuer/subject scope grants.
    #[doc(hidden)]
    pub fn configure_control_identity_verifier(
        &self,
        verifier: Arc<dyn RequestIdentityVerifier>,
    ) -> Result<(), String> {
        let mut current = self
            .control_identity_verifier
            .write()
            .map_err(|_| "control identity verifier lock is unavailable".to_owned())?;
        if current.is_some() {
            return Err("control identity verifier is already configured".into());
        }
        *current = Some(verifier);
        Ok(())
    }

    /// Verifies the bearer token of a client that has at least one scope grant.
    #[doc(hidden)]
    pub async fn verified_caller(&self, token: &str) -> Option<VerifiedIdentity> {
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {token}")),
        };
        let identity = self.verify_control_identity(&context).await.ok()?;
        self.scope_grants_for_identity(&identity)
            .is_some()
            .then_some(identity)
    }

    #[doc(hidden)]
    pub fn scope_identity_for_token(&self, token: &str) -> Option<VerifiedIdentity> {
        let credentials = self.scope_credentials.read().ok()?;
        credentials
            .iter()
            .find_map(|credential| credential.identity_for_token(token))
    }

    pub(crate) fn scope_grants_for_identity(
        &self,
        identity: &VerifiedIdentity,
    ) -> Option<Arc<[ScopeGrant]>> {
        let credentials = self.scope_credentials.read().ok()?;
        credentials
            .iter()
            .find_map(|credential| credential.grants_for_identity(identity))
    }

    pub(crate) fn scope_principal_allows(
        &self,
        principal: &Principal,
        permission: AuthorizationPermission,
        scope: &ProductScope,
    ) -> bool {
        self.scope_credentials
            .read()
            .ok()
            .is_some_and(|credentials| {
                credentials
                    .iter()
                    .any(|credential| credential.allows(principal, permission, scope))
            })
    }

    fn has_scope_bearer(&self, bearer: &str) -> bool {
        let Some(token) = bearer.strip_prefix("Bearer ") else {
            return false;
        };
        self.scope_credentials
            .read()
            .ok()
            .is_some_and(|credentials| {
                credentials
                    .iter()
                    .any(|credential| credential.accepts_token(token))
            })
    }

    fn authenticate(&self, context: &ControlRequestContext) -> Result<(), ControlError> {
        if context
            .authorization
            .as_deref()
            .is_some_and(|authorization| {
                self.token.matches_bearer(authorization) || self.has_scope_bearer(authorization)
            })
        {
            Ok(())
        } else {
            Err(ControlError::new(
                ControlErrorCode::Unauthenticated,
                "embedded control bearer token is invalid",
            ))
        }
    }

    async fn ensure_registration(
        &self,
        scope: &ControlScope,
        workflow_id: &str,
        version: &str,
        start_options: Option<&StartOptions>,
    ) -> Result<(), ControlError> {
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        {
            let runtime = self.runtime.read().await;
            if runtime.has_registered_workflow_in_scope(&product_scope, workflow_id, version) {
                return Ok(());
            }
        }
        let handle = {
            let runtime = self.runtime.read().await;
            if runtime.has_registered_workflow_in_scope(&product_scope, workflow_id, version) {
                return Ok(());
            }
            runtime.read_handle()
        };
        let registration = handle
            .lookup_workflow(&product_scope, workflow_id, version)
            .await
            .map_err(registry_error)?;
        let Some(registration) = registration else {
            let Some(start_options) = start_options else {
                return Err(ControlError::new(
                    ControlErrorCode::NotFound,
                    format!("workflow {workflow_id}@{version} is not registered"),
                ));
            };
            let version = version.parse::<Version>().map_err(core_error)?;
            let runtime = self.runtime.write().await;
            let loaded = runtime
                .load_workflow_definition(
                    &product_scope,
                    workflow_id,
                    version,
                    start_options.timeout_ms,
                    start_options.metadata.deadline_at,
                )
                .await
                .map_err(|error| ControlError::from_core(&error, ErrorPhase::Validation))?;
            if loaded.is_some() {
                return Ok(());
            }
            return Err(ControlError::new(
                ControlErrorCode::NotFound,
                format!("workflow {workflow_id}@{version} is not registered"),
            ));
        };
        let runtime = self.runtime.write().await;
        if runtime.has_registered_workflow_in_scope(&product_scope, workflow_id, version) {
            return Ok(());
        }
        if let WorkflowProgram::Graph { document } = &registration.program {
            self.check_graph_admission(&runtime, document)?;
        }
        runtime
            .cache_workflow_registration(&registration)
            .map_err(core_error)?;
        Ok(())
    }

    async fn register_graph(
        &self,
        scope: &ControlScope,
        metadata: GraphRegistrationMetadata,
        document: AuthoringWorkflow,
        remote: Option<RemoteRegistrationMetadata>,
    ) -> Result<pb::WorkflowRegistrationResponse, ControlError> {
        let GraphRegistrationMetadata {
            workflow_id,
            version: version_text,
            digest,
            event_catalog_digest,
            migration_map,
        } = metadata;
        if document.workflow.id != workflow_id {
            return Err(ControlError::invalid(
                "workflow_id does not match document.workflow.id",
            ));
        }
        let authoring_digest = canonical_document_digest(&document)?;
        if !digest.is_empty() && digest != authoring_digest {
            let error = StructuredError::new(
                "FLEKTOR.HOST.WORKFLOW_DIGEST_MISMATCH",
                "workflow definition digest does not match the loaded definition",
            )
            .with_origin("FLEKTOR.HOST", "WORKFLOW_DIGEST_MISMATCH");
            return Err(ControlError::from_core(
                &error.into_error(),
                ErrorPhase::Validation,
            ));
        }
        let document = AuthoringConverter::convert(&document)
            .map_err(|_| ControlError::invalid("workflow authoring conversion failed"))?;
        {
            let runtime = self.runtime.read().await;
            control::validate_graph_audit_capabilities(&runtime, &document)?;
            self.check_graph_admission(&runtime, &document)?;
        }
        if !event_catalog_digest.is_empty() {
            let actual = document
                .event_catalog
                .as_ref()
                .map(|snapshot| snapshot.digest.as_str())
                .unwrap_or_default();
            if actual != event_catalog_digest {
                return Err(ControlError::invalid(format!(
                    "event catalog digest does not match canonical catalog (expected {actual})"
                )));
            }
        }
        let version = Version::parse(&version_text).map_err(core_error)?;
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        let provenance = match remote.as_ref() {
            Some(remote) => remote_provenance(&remote.source_ref, &remote.resolved)?,
            None => DefinitionProvenance::local(),
        };
        let mut artifact = DefinitionArtifact::from_workflow_document(&document, provenance);
        if let Some(remote) = remote.as_ref() {
            artifact.signature = remote.resolved.signature.clone();
        }
        let registration = WorkflowRegistration {
            scope: product_scope,
            definition_id: workflow_id.clone(),
            version,
            version_tag: None,
            source_ref: remote.map(|remote| remote.source_ref),
            artifact,
            lifecycle: DefinitionLifecycle::Validated,
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map,
        };
        let handle = {
            let mut runtime = self.runtime.write().await;
            runtime
                .validate_workflow_promotion(&registration)
                .map_err(|error| ControlError::from_core(&error, ErrorPhase::Planning))?;
            runtime.read_handle()
        };
        let decision = handle
            .register_workflow(registration)
            .await
            .map_err(registry_error)?;
        let runtime = self.runtime.write().await;
        runtime
            .cache_workflow_registration(&decision.registration)
            .map_err(core_error)?;
        Ok(registration_response(
            &workflow_id,
            &decision.registration.version.to_string(),
            &authoring_digest,
            decision.outcome == ReceiptOutcome::Deduplicated,
        ))
    }

    async fn validate_graph(
        &self,
        scope: &ControlScope,
        document: AuthoringWorkflow,
    ) -> Result<pb::ValidationReportResponse, ControlError> {
        scope.validate().map_err(core_error)?;
        let document = match AuthoringConverter::convert(&document) {
            Ok(document) => document,
            Err(diagnostics) => {
                return Ok(pb::ValidationReportResponse {
                    valid: false,
                    diagnostics: diagnostics
                        .into_iter()
                        .map(|diagnostic| {
                            let message = diagnostic
                                .reference
                                .unwrap_or_else(|| diagnostic.code.clone());
                            pb::ValidationDiagnostic {
                                code: diagnostic.code,
                                message,
                                path: diagnostic.path,
                                subject: diagnostic.subject.unwrap_or_default(),
                                severity: "error".into(),
                                source: "authoring".into(),
                            }
                        })
                        .collect(),
                    structural_only: false,
                });
            }
        };
        {
            let runtime = self.runtime.read().await;
            if let Err(error) = control::validate_graph_audit_capabilities(&runtime, &document) {
                return Ok(pb::ValidationReportResponse {
                    valid: false,
                    diagnostics: vec![pb::ValidationDiagnostic {
                        code: "CAPABILITY_UNAVAILABLE".into(),
                        message: error.message,
                        path: String::new(),
                        subject: String::new(),
                        severity: "error".into(),
                        source: "engine".into(),
                    }],
                    structural_only: false,
                });
            }
        }
        let mut runtime = self.runtime.write().await;
        match runtime.validate_source(WorkflowSource::Document(document)) {
            Ok(diagnostics) => Ok(pb::ValidationReportResponse {
                valid: diagnostics.is_empty(),
                diagnostics: diagnostics
                    .into_iter()
                    .map(|diagnostic| pb::ValidationDiagnostic {
                        code: diagnostic.code.as_str().into(),
                        message: diagnostic.message,
                        path: diagnostic.selector,
                        subject: diagnostic.binding.unwrap_or_default(),
                        severity: "error".into(),
                        source: "engine".into(),
                    })
                    .collect(),
                structural_only: false,
            }),
            Err(error) => Ok(pb::ValidationReportResponse {
                valid: false,
                diagnostics: vec![pb::ValidationDiagnostic {
                    code: "invalid_workflow".into(),
                    message: error.to_string(),
                    path: String::new(),
                    subject: String::new(),
                    severity: "error".into(),
                    source: "engine".into(),
                }],
                structural_only: false,
            }),
        }
    }

    async fn start_registered(
        &self,
        scope: &ControlScope,
        workflow_id: &str,
        version: &str,
        input: Value,
        start_options: StartOptions,
    ) -> Result<RegisteredStart, ControlError> {
        self.ensure_registration(scope, workflow_id, version, Some(&start_options))
            .await?;
        let needs_serve = {
            let runtime = self.runtime.read().await;
            runtime.host().lifecycle_state() == HostLifecycleState::Built
        };
        if needs_serve {
            let mut runtime = self.runtime.write().await;
            runtime.serve().map_err(|error| {
                ControlError::new(ControlErrorCode::Unavailable, error.to_string())
            })?;
        }
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        Box::pin(start_on_handle(
            &handle,
            scope,
            workflow_id,
            version,
            input,
            start_options,
        ))
        .await
    }

    async fn view(&self, execution: &CoreExecutionRef) -> Result<ExecutionView, ControlError> {
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        handle
            .load_execution(execution)
            .await
            .map_err(core_error)?
            .ok_or_else(|| ControlError::new(ControlErrorCode::NotFound, "execution was not found"))
    }

    async fn spawn_terminal_result_monitor(
        &self,
        scope: ControlScope,
        execution: CoreExecutionRef,
        purge_terminal_record: bool,
        idempotency_key: &str,
        admission_lease: Option<StatelessStartLease>,
    ) -> Result<(), ControlError> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(ControlError::new(
                ControlErrorCode::Unavailable,
                "embedded host is shutting down",
            ));
        }
        if self.in_memory
            && !idempotency_key.is_empty()
            && (purge_terminal_record
                || !self
                    .retain_in_memory_execution_history
                    .load(SyncAtomicOrdering::Acquire))
        {
            self.ephemeral_idempotency_keys.lock().await.insert(
                result_session_key(&scope, &execution),
                idempotency_key.to_owned(),
            );
        }
        let hints = if self.in_memory {
            None
        } else {
            self.control_receipt_store()
                .await
                .and_then(|store| store.terminal_wakeups())
        };
        let monitor = TerminalResultMonitor {
            runtime: Arc::clone(&self.runtime),
            reservations: Arc::clone(&self.result_reservations),
            workflow_results: Arc::clone(&self.workflow_results),
            terminal_signal: self.terminal_signals_enabled.then(|| {
                self.terminal_notifications
                    .subscribe(&result_session_key(&scope, &execution))
            }),
            terminal_waiter: hints.is_some().then(|| {
                self.terminal_wakeups
                    .register(TerminalWakeId::for_execution(&execution))
            }),
            receipts: Arc::clone(&self.receipts),
            pending_purges: Arc::clone(&self.pending_ephemeral_purges),
            failed_purges: Arc::clone(&self.failed_ephemeral_purges),
            purge_idempotency_keys: Arc::clone(&self.ephemeral_idempotency_keys),
            worker_broker: self.worker_broker.clone(),
            retention: (self.in_memory
                && !self
                    .retain_in_memory_execution_history
                    .load(SyncAtomicOrdering::Acquire))
            .then(|| Arc::clone(&self.terminal_retention)),
            retention_window: self.terminal_retention_window,
            retention_capacity: self.terminal_retention_capacity,
            cancellation: self.background_cancel.clone(),
            scope,
            execution,
            admission_lease,
            purge_terminal_record,
            max_failures: self.sessions.terminal_monitor.max_failures,
            retry_initial: Duration::from_millis(self.sessions.terminal_monitor.retry_initial_ms),
            retry_max: Duration::from_millis(self.sessions.terminal_monitor.retry_max_ms),
        };
        let mut tasks = self.terminal_monitor_tasks.lock().await;
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(ControlError::new(
                ControlErrorCode::Unavailable,
                "embedded host is shutting down",
            ));
        }
        while let Some(result) = tasks.try_join_next() {
            self.record_monitor_result(&result);
        }
        if let Some(hints) = hints
            && self.terminal_wakeups.claim_listener()
        {
            let wakeups = Arc::clone(&self.terminal_wakeups);
            let cancellation = self.background_cancel.clone();
            tasks.spawn(async move {
                tokio::select! {
                    () = cancellation.cancelled() => {}
                    () = wakeups.forward(hints) => {}
                }
            });
        }
        tasks.spawn(monitor.run());
        Ok(())
    }

    async fn control_receipt_store(&self) -> Option<Arc<dyn ExecutionStore>> {
        let runtime = self.runtime.read().await;
        runtime.read_handle().execution_store()
    }

    async fn decode_control_receipt(
        &self,
        bytes: &[u8],
    ) -> Result<pb::CommandReceipt, ControlError> {
        pb::CommandReceipt::decode(bytes).map_err(|error| {
            ControlError::new(
                ControlErrorCode::Internal,
                format!("durable control receipt is invalid: {error}"),
            )
        })
    }
}

/// Execution of an accepted start.
struct RegisteredStart {
    execution: CoreExecutionRef,
    /// False when an earlier start with the same identity created it.
    created: bool,
}

async fn start_on_handle(
    runtime: &FlektorRuntimeReadHandle,
    scope: &ControlScope,
    workflow_id: &str,
    version: &str,
    input: Value,
    mut start_options: StartOptions,
) -> Result<RegisteredStart, ControlError> {
    let context = Value::Object(Map::from_iter([
        ("namespace".into(), Value::String(scope.namespace.clone())),
        (
            "environment".into(),
            Value::String(scope.environment.clone()),
        ),
    ]));
    start_options.metadata.workflow_id = workflow_id.to_string();
    start_options.metadata.version = version.to_string();
    start_options.metadata.scope =
        ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
            .map_err(core_error)?;
    start_options.metadata.namespace = scope.namespace.clone();
    start_options.metadata.environment = scope.environment.clone();
    let (handle, created) = runtime
        .start_versioned_with_outcome(workflow_id, version, input, context, start_options)
        .await
        .map_err(|error| ControlError::from_core(&error, ErrorPhase::Validation))?;
    let execution = handle.execution.ok_or_else(|| {
        ControlError::new(
            ControlErrorCode::Internal,
            "durable runtime did not return an execution reference",
        )
    })?;
    Ok(RegisteredStart { execution, created })
}

mod conversion;
use conversion::*;

mod control;
mod node_test;
#[cfg(test)]
use control::restart_receipt;

#[cfg(test)]
#[path = "embedded_host_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "embedded_host/shutdown_tests.rs"]
mod shutdown_tests;
