use flektor_contracts::domain::workflow::SourceBinding;
use serde::Serialize;
use serde_json::Value;

use flektor_contracts::ports::{
    VisibilityCount, VisibilityFilter, VisibilityQuery, VisibilityQueryPage,
};

use super::{
    CaptureSettings, ControlAction, ControlReceipt, ControlRequest, EffectiveConfig, ExecutionPage,
    ExecutionRef, ExecutionSnapshot, Flektor, FlektorConnection, FlektorError, HostStatus,
    HostStatusWithCluster, HostStatusWithExecutionAudit, HostStatusWithRuntimeSafety,
    MessageOptions, Migrations, NodeTestHandle, NodeTestOptions, PendingGateReceipt, PendingStatus,
    PromiseError, PromiseReceipt, PromiseRef, PromiseView, QueryOptions, ReplayExport, Schedules,
    Scope, TimelinePage, Worker, WorkflowRegistration, WorkflowRegistrationSource,
};
use flektor_contracts::domain::state::HumanTaskView;

/// Workflow registration operations borrowed from a session.
#[non_exhaustive]
pub struct Workflows<'a> {
    _worker: &'a Worker,
}

impl<'a> Workflows<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { _worker: worker }
    }

    /// Registers a workflow definition with the connected Host.
    pub async fn register<D: WorkflowRegistrationSource>(
        &self,
        definition: D,
    ) -> Result<WorkflowRegistration, FlektorError> {
        self._worker.register(definition).await
    }

    /// Returns workflow schedules operations for this session.
    pub fn schedules(&self) -> Schedules<'a> {
        Schedules::new(self._worker)
    }
}

/// Execution inspection and control operations borrowed from a session.
#[non_exhaustive]
pub struct Executions<'a> {
    pub(super) _worker: &'a Worker,
}

#[non_exhaustive]
/// Batch execution operations borrowed from a session.
pub struct BatchOperations<'a> {
    pub(super) worker: &'a Worker,
}

impl<'a> BatchOperations<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { worker }
    }
}

impl<'a> Executions<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { _worker: worker }
    }

    /// Returns execution migration operations for this session.
    pub fn migrations(&self) -> Migrations<'a> {
        Migrations::new(self._worker)
    }

    /// Re-pins an execution to its currently selected workflow definition.
    pub async fn repin(
        &self,
        execution: ExecutionRef,
        expected_revision: i64,
        command_id: impl Into<String>,
    ) -> Result<ControlReceipt, FlektorError> {
        self._worker
            .repin_execution(
                execution,
                expected_revision,
                command_id.into(),
                "SDK requested execution re-pin",
            )
            .await
    }

    /// Returns batch execution operations for this session.
    pub fn batch(&self) -> BatchOperations<'a> {
        BatchOperations::new(self._worker)
    }

    /// Lists executions using a serialized query request.
    pub async fn list(&self, request: Value) -> Result<ExecutionPage, FlektorError> {
        self._worker.list_executions(request).await
    }

    /// Searches executions using typed visibility filters and ordering.
    pub async fn search(
        &self,
        query: VisibilityQuery,
    ) -> Result<VisibilityQueryPage, FlektorError> {
        self._worker.query_executions(query).await
    }

    /// Counts executions matching a typed visibility filter.
    pub async fn count(&self, filter: VisibilityFilter) -> Result<VisibilityCount, FlektorError> {
        self._worker.count_executions(filter).await
    }

    /// Fetches the current snapshot of an execution.
    pub async fn get(&self, execution: ExecutionRef) -> Result<ExecutionSnapshot, FlektorError> {
        self._worker.get_execution(execution).await
    }

    /// Returns every human task of an execution, whatever its state, ordered by task ID. Complete,
    /// reject, or cancel an awaiting task through a control action.
    pub async fn human_tasks(
        &self,
        execution: ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, FlektorError> {
        self._worker.list_human_tasks(execution).await
    }

    /// Returns the pending status of an execution.
    pub async fn pending_status(
        &self,
        execution: ExecutionRef,
    ) -> Result<PendingStatus, FlektorError> {
        self._worker.pending_status(execution).await
    }

    /// Places a named gate on a pending execution.
    pub async fn hold_pending_gate(
        &self,
        execution: ExecutionRef,
        gate_id: impl Into<String>,
        reason: impl Into<String>,
        expected_revision: i64,
        idempotency_key: impl Into<String>,
    ) -> Result<PendingGateReceipt, FlektorError> {
        self._worker
            .hold_pending_gate(
                execution,
                gate_id,
                reason,
                expected_revision,
                idempotency_key,
            )
            .await
    }

    /// Releases a named gate from a pending execution.
    pub async fn release_pending_gate(
        &self,
        execution: ExecutionRef,
        gate_id: impl Into<String>,
        expected_revision: i64,
        idempotency_key: impl Into<String>,
    ) -> Result<PendingGateReceipt, FlektorError> {
        self._worker
            .release_pending_gate(execution, gate_id, expected_revision, idempotency_key)
            .await
    }

    /// Fetches an execution timeline page.
    pub async fn timeline(&self, request: Value) -> Result<TimelinePage, FlektorError> {
        self._worker.timeline(request).await
    }

    /// Fetches the execution trace payload.
    pub async fn trace(&self, execution: ExecutionRef) -> Result<Value, FlektorError> {
        self._worker.execution_trace(execution).await
    }

    /// Updates output capture settings for an execution.
    pub async fn set_capture(
        &self,
        execution: ExecutionRef,
        outputs_enabled: bool,
        expected_revision: i64,
        command_id: impl Into<String>,
    ) -> Result<CaptureSettings, FlektorError> {
        self._worker
            .set_capture(execution, outputs_enabled, expected_revision, command_id)
            .await
    }

    /// Explains whether an execution or node is ready to proceed.
    pub async fn explain_readiness(
        &self,
        execution: ExecutionRef,
        node: Option<&str>,
    ) -> Result<Value, FlektorError> {
        self._worker.explain_readiness(execution, node).await
    }

    /// Applies a typed execution control action.
    pub async fn control(
        &self,
        execution: ExecutionRef,
        action: ControlAction,
        reason: impl Into<String>,
        command_id: impl Into<String>,
        expected_revision: i64,
    ) -> Result<ControlReceipt, FlektorError> {
        self._worker
            .control_typed(execution, action, reason, command_id, expected_revision)
            .await
    }

    /// Submits a control request using its serialized action payload.
    pub async fn control_request(
        &self,
        execution: ExecutionRef,
        request: ControlRequest,
    ) -> Result<ControlReceipt, FlektorError> {
        self._worker.control(execution, request).await
    }

    /// Fetches the result recorded for a control command.
    pub async fn control_receipt(
        &self,
        execution: ExecutionRef,
        command_id: impl Into<String>,
    ) -> Result<ControlReceipt, FlektorError> {
        self._worker.control_receipt(execution, command_id).await
    }

    /// Exports the replay history for an execution.
    pub async fn export_replay(
        &self,
        execution: ExecutionRef,
    ) -> Result<ReplayExport, FlektorError> {
        self._worker.export_replay(execution).await
    }

    /// Previews restarting an execution as a new execution.
    pub async fn preview_restart(&self, request: Value) -> Result<Value, FlektorError> {
        self._worker.preview_restart(request).await
    }

    /// Restarts an execution as a new execution using a serialized request.
    pub async fn restart_as_new(&self, request: Value) -> Result<Value, FlektorError> {
        self._worker.restart_as_new(request).await
    }

    /// Previews resetting an execution to an earlier point.
    pub async fn preview_reset(&self, request: Value) -> Result<Value, FlektorError> {
        self._worker.preview_reset(request).await
    }

    /// Resets an execution to a selected point using a serialized request.
    pub async fn reset_to_point(&self, request: Value) -> Result<Value, FlektorError> {
        self._worker.reset_to_point(request).await
    }
}

/// Event publication operations borrowed from a session.
#[non_exhaustive]
pub struct Events<'a> {
    _worker: &'a Worker,
}

impl<'a> Events<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { _worker: worker }
    }

    /// Publishes an event using a serialized publication request.
    pub async fn publish(&self, request: Value) -> Result<Value, FlektorError> {
        self._worker.publish_event(request).await
    }

    /// Registers the source binding that receives events from ingress routes and brokers.
    pub async fn register_source_binding(
        &self,
        binding: SourceBinding,
    ) -> Result<Value, FlektorError> {
        self._worker.register_source_binding(binding).await
    }

    /// Returns promise operations for this session.
    pub fn promises(&self) -> PromiseOperations<'a> {
        PromiseOperations {
            _worker: self._worker,
        }
    }
}

#[non_exhaustive]
/// Resolves, rejects, and queries workflow promises through a session.
pub struct PromiseOperations<'a> {
    _worker: &'a Worker,
}

impl PromiseOperations<'_> {
    /// Resolves a promise with a serializable value.
    pub async fn resolve<T: Serialize>(
        &self,
        token: &str,
        value: &T,
        options: MessageOptions,
    ) -> Result<PromiseReceipt, FlektorError> {
        self._worker
            .settle_promise(token, Some(value), None, &options)
            .await
    }

    /// Rejects a promise with a typed error.
    pub async fn reject(
        &self,
        token: &str,
        error: &PromiseError,
        options: MessageOptions,
    ) -> Result<PromiseReceipt, FlektorError> {
        self._worker
            .settle_promise::<Value>(token, None, Some(error), &options)
            .await
    }

    /// Fetches the current view of a promise.
    pub async fn get(
        &self,
        promise: &PromiseRef,
        options: QueryOptions,
    ) -> Result<PromiseView, FlektorError> {
        self._worker.get_promise(promise, &options).await
    }
}

/// Activation operations borrowed from a session.
#[non_exhaustive]
pub struct Activations<'a> {
    session: &'a Flektor,
    scope: Scope,
}

impl<'a> Activations<'a> {
    pub(super) fn new(session: &'a Flektor, scope: Scope) -> Self {
        Self { session, scope }
    }

    /// Returns the managed session connection for configuring an external worker.
    pub fn connection(&self) -> Option<FlektorConnection> {
        self.session
            .connection()
            .map(|connection| connection.with_scope(self.scope.clone()))
    }
}

/// Plugin operations borrowed from a session.
#[non_exhaustive]
pub struct Plugins<'a> {
    _worker: &'a Worker,
}

impl<'a> Plugins<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { _worker: worker }
    }
}

/// Engine and workflow diagnostic operations borrowed from a session.
#[non_exhaustive]
pub struct Diagnostics<'a> {
    _worker: &'a Worker,
}

impl<'a> Diagnostics<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { _worker: worker }
    }

    /// Returns the health report from the connected engine.
    pub async fn health(&self) -> Result<Value, FlektorError> {
        self._worker.health().await
    }

    /// Lists capabilities supported by the connected engine.
    pub async fn capabilities(&self) -> Result<Value, FlektorError> {
        self._worker.capabilities().await
    }

    /// Negotiates a set of required capabilities with the engine.
    pub async fn negotiate(&self, required: &[String]) -> Result<Value, FlektorError> {
        self._worker.negotiate(required).await
    }

    /// Returns general engine and Host information.
    pub async fn info(&self) -> Result<Value, FlektorError> {
        self._worker.info().await
    }

    /// Returns the effective runtime configuration.
    pub async fn effective_config(&self) -> Result<EffectiveConfig, FlektorError> {
        self._worker.effective_config().await
    }

    /// Returns status for the connected Host.
    pub async fn host_status(&self) -> Result<HostStatus, FlektorError> {
        self._worker.host_status().await
    }

    /// Returns Host status with execution-audit details.
    pub async fn host_status_with_execution_audit(
        &self,
    ) -> Result<HostStatusWithExecutionAudit, FlektorError> {
        self._worker.host_status_with_execution_audit().await
    }

    /// Fetches Host-local status and the optional aggregated cluster inventory.
    pub async fn host_status_with_cluster(&self) -> Result<HostStatusWithCluster, FlektorError> {
        self._worker.host_status_with_cluster().await
    }

    /// Returns Host status with runtime-safety details.
    pub async fn host_status_with_runtime_safety(
        &self,
    ) -> Result<HostStatusWithRuntimeSafety, FlektorError> {
        self._worker.host_status_with_runtime_safety().await
    }

    /// Starts an operator test using a serialized request.
    pub async fn start_node_test(&self, request: Value) -> Result<Value, FlektorError> {
        self._worker.start_node_test(request).await
    }

    /// Starts an operator test and returns a handle for its progress.
    pub async fn start_node_test_handle(
        &self,
        options: NodeTestOptions,
    ) -> Result<NodeTestHandle, FlektorError> {
        self._worker.start_node_test_handle(options).await
    }

    /// Evaluates multiple policies in one request.
    pub async fn evaluate_policy_batch(&self, request: Value) -> Result<Value, FlektorError> {
        self._worker.evaluate_policy_batch(request).await
    }
}
