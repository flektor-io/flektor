use crate::telemetry::Metrics;

use crate::application::plan as planner;
use crate::application::plan::CompiledWorkflow as PlannedWorkflow;
use crate::application::plan::ScheduledNode;
use crate::application::plan::{
    KernelTransition, NodeCompletion, TransitionInput, TransitionKernel,
};
use crate::contracts::platform::MonotonicInstant;
use crate::domain::error::CoreError;
use crate::domain::error::{FailureBehavior, NodeFailure};
use crate::domain::node::VariablePatch;
use crate::domain::state::JobKind;
use crate::domain::state::StateMapExt;
use crate::domain::state::{
    AttemptRecord, ErrorAttribution, ErrorEvent, ExecutionView, Job, NodeState,
    STATE_HISTORY_LIMIT_WARNING, TimelineEntry,
};
use crate::domain::state::{SagaOp, SagaStack};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::NodeStatus;
use crate::domain::workflow::{
    AttemptStatus, EventKind, SkipReason, TraceCaptureSelection, WorkflowStatus,
};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::engine::core::{RuntimeTimelineExt, RuntimeViewExt};
use crate::engine::execution::serialized_json_size;
use crate::engine::saga;
use crate::engine::{STATE_CLAIMS, STATE_SAGA, STATE_STATUSES};

#[derive(Clone, Debug)]
pub(crate) struct CompletionOutcome {
    pub node_id: String,
    pub output: JsonMap,
    pub error: Option<String>,
    pub scheduling_batch_index: i32,
    pub matched_trigger_rule_index: i32,
    pub matched_trigger: JsonMap,
    pub finished_at: DateTime<Utc>,
    pub pause_requested: bool,
    pub terminate_requested: bool,
    pub variables: VariablePatch,
    pub skip_reason: Option<SkipReason>,
}

impl CompletionOutcome {
    pub(crate) fn apply(
        self,
        current: &ExecutionView,
        compiled: &Arc<PlannedWorkflow>,
        mut planner_options: planner::Options,
    ) -> Result<PureTransition, CoreError> {
        planner_options.config.clone_from(current.config.as_ref());
        planner_options.execution = current.metadata.clone();
        let mut current_planner = planner::Planner::resume_from_timeline(
            compiled,
            Arc::clone(&current.event),
            Arc::clone(&current.context),
            planner_options,
            &current.timeline,
        )?;

        let restore_started = MonotonicInstant::now();
        current_planner.restore_sharing_outputs(&current.nodes, (*current.variables).clone());
        Metrics::restore_observed(restore_started.elapsed());
        current_planner.restore_skip_reasons(current.nodes.iter().filter_map(|(name, node)| {
            (node.status == NodeStatus::Skipped)
                .then(|| {
                    node.skip_reason
                        .clone()
                        .map(|reason| (name.clone(), reason))
                })
                .flatten()
        }));
        let mut kernel = TransitionKernel::new(current_planner)
            .with_changed_outputs_only()
            .without_statuses();

        let completion = TransitionInput::at_completion(NodeCompletion {
            node_id: self.node_id.clone(),
            output: self.output,
            error: self.error,
            scheduling_batch_index: self.scheduling_batch_index,
            matched_trigger_rule_index: self.matched_trigger_rule_index,
            matched_trigger: self.matched_trigger,
            finished_at: self.finished_at,
            variables: self.variables,
        });
        let transition = if let Some(reason) = self.skip_reason {
            kernel.apply_running_skip(completion, reason)?
        } else {
            kernel.apply(completion)?
        };
        let mut ready = transition.ready.clone();
        let mut status = transition.terminal_status;
        if current.status == WorkflowStatus::Compensating {
            status = WorkflowStatus::Compensating;
        }
        if self.pause_requested {
            ready.clear();
            status = WorkflowStatus::Paused;
        } else if self.terminate_requested {
            ready.clear();
            status = WorkflowStatus::Failed;
        }

        let mut saga_stack = current.state.saga_stack();
        saga_stack.apply(&transition.saga_ops, self.finished_at);
        let (status, compensating) = advance_saga(
            &mut saga_stack,
            &mut kernel,
            &mut ready,
            status,
            transition.blocked_by_failure,
            self.pause_requested,
            self.finished_at,
        );

        Ok(PureTransition {
            kernel,
            transition,
            ready,
            saga: saga_stack,
            status,
            compensating,
        })
    }
}

pub(crate) struct PureTransition {
    pub kernel: TransitionKernel,
    pub transition: KernelTransition,
    pub ready: Vec<ScheduledNode>,
    pub saga: SagaStack,
    pub status: WorkflowStatus,
    pub compensating: Option<String>,
}

pub(crate) fn advance_saga(
    stack: &mut SagaStack,
    kernel: &mut TransitionKernel,
    ready: &mut Vec<ScheduledNode>,
    mut status: WorkflowStatus,
    blocked_by_failure: bool,
    paused: bool,
    at: DateTime<Utc>,
) -> (WorkflowStatus, Option<String>) {
    if paused {
        return (status, None);
    }
    let mut compensating = None;
    match saga::next_action(stack, status, blocked_by_failure) {
        saga::SagaAction::Compensate { node } => {
            if let Some(scheduled) = kernel.planner_mut().schedule_compensation(&node) {
                stack.apply(&[SagaOp::MarkCompensating { node: node.clone() }], at);
                ready.push(scheduled);
                status = WorkflowStatus::Compensating;
                compensating = Some(node);
            } else {
                stack.apply(
                    &[SagaOp::MarkFailed {
                        node,
                        error: "compensation node is missing from the definition".into(),
                    }],
                    at,
                );
                status = WorkflowStatus::Failed;
            }
        }
        saga::SagaAction::Settle { status: settled } => status = settled,
        saga::SagaAction::None => {}
    }
    (status, compensating)
}

pub(crate) fn enqueue_compensation_jobs(
    jobs: &mut [Job],
    compensating: Option<&str>,
    execution_id: &str,
    saga_node: &str,
) {
    let Some(node) = compensating else {
        return;
    };
    if let Some(job) = jobs.last_mut() {
        job.kind = JobKind::Compensate {
            for_node: node.to_string(),
        };
        job.node.input = saga::with_idempotency_key(&job.node.input, execution_id, saga_node);
    }
}

pub(crate) struct PersistSnapshotInput<'a> {
    pub(crate) current: &'a ExecutionView,
    pub(crate) job: &'a Job,
    pub(crate) kernel: &'a TransitionKernel,
    pub(crate) transition: &'a KernelTransition,
    pub(crate) saga: &'a SagaStack,
    pub(crate) ready: &'a [ScheduledNode],
    pub(crate) compensating: Option<&'a str>,
    pub(crate) pending: BTreeMap<String, String>,
    pub(crate) status: WorkflowStatus,
    pub(crate) output: JsonMap,
    pub(crate) run_err: Option<String>,
    pub(crate) attempts: i32,
    pub(crate) max_attempts: i32,
    pub(crate) attempt_history: &'a [AttemptRecord],
    pub(crate) failure: Option<NodeFailure>,
    pub(crate) finished_at: DateTime<Utc>,
    pub(crate) history_warning: bool,
}

impl PersistSnapshotInput<'_> {
    /// Builds the snapshot that commits the transition.
    pub(crate) fn into_snapshot(self) -> ExecutionView {
        let Self {
            current,
            job,
            kernel,
            transition,
            saga,
            ready,
            compensating,
            pending,
            status,
            output,
            run_err,
            attempts,
            max_attempts,
            attempt_history,
            failure,
            finished_at,
            history_warning,
        } = self;
        let mut snapshot = (*current).clone();
        snapshot.variables = kernel.planner().variables().into();
        snapshot.timeline_mut().append_node_starts(
            ready,
            finished_at,
            current.timeline.next_scheduling_batch_index(),
        );

        Self::sync_stored_statuses(&mut snapshot.state, kernel.planner());
        snapshot.state.insert(
            STATE_SAGA.into(),
            serde_json::to_value(saga).unwrap_or(Value::Array(Vec::new())),
        );
        snapshot.state.insert(
            STATE_CLAIMS.into(),
            current.claims_without(&job.invocation_id),
        );
        snapshot.status = status;
        if let Some(failure) = &failure
            && let FailureBehavior::Pause { reason } = &failure.behavior
        {
            snapshot.control.pause_requested = true;
            snapshot.control.pause_reason.clone_from(reason);
        }
        snapshot.pending_invocations = pending;
        snapshot.revision = current.revision + 1;
        let held_for_job = transition
            .held_output
            .as_ref()
            .filter(|(node, _)| node == job.node.id.as_ref())
            .map(|(_, output)| output.clone());
        snapshot.nodes_mut().insert(
            job.node.id.to_string(),
            NodeState {
                name: job.node.id.to_string(),
                status: transition.node_status,
                output: held_for_job
                    .is_some()
                    .then(JsonMap::new)
                    .unwrap_or(output)
                    .into(),
                held_output: held_for_job,
                error: run_err.unwrap_or_default(),
                attempts,
                max_attempts,
                attempt_history: attempt_history.to_vec(),
                retry_deadline_at: None,
                skip_reason: kernel.planner().skip_reason(&job.node.id).cloned(),
                repeat_state: current.repeat_state(&job.node.id).cloned(),
                provenance: None,
                started_at: current.node_start_time(&job.node.id).unwrap_or(finished_at),
                finished_at,
            },
        );
        if let Some((name, held_output)) = &transition.held_output
            && name != job.node.id.as_ref()
        {
            let node = snapshot
                .nodes_mut()
                .entry(name.clone())
                .or_insert_with(|| NodeState {
                    name: name.clone(),
                    ..NodeState::default()
                });
            node.output = JsonMap::new().into();
            node.held_output = Some(held_output.clone());
            node.status = NodeStatus::Succeeded;
        }
        let activity = job.node.as_node_def().operation.to_string();
        let identity = TimelineIdentity {
            execution_id: &current.execution.execution_id,
            revision: current.revision + 1,
            activity: &activity,
        };
        let mut update = SnapshotUpdate {
            snapshot: &mut snapshot,
            node_id: &job.node.id,
            finished_at,
        };
        update.register_ready_nodes(ready);
        let planner = kernel.planner();
        update.sync_node_statuses(planner.changed_statuses());
        if let Some((name, _)) = &transition.held_output {
            update.sync_node_statuses(planner.status(name).map(|status| (name.as_str(), status)));
        }
        update.sync_node_outputs(&transition.outputs, |name| planner.status(name));
        update.register_skipped_nodes(kernel.planner());
        update.push_retrying_events(attempt_history, &identity);
        update
            .snapshot
            .timeline_mut()
            .extend(transition.timeline_delta.clone());
        update
            .snapshot
            .store_unstarted_failures(&job.node.id, &transition.timeline_delta);
        update.apply_timeline_tail(transition, failure, &identity, attempts, compensating);
        if history_warning {
            update
                .snapshot
                .state
                .insert(STATE_HISTORY_LIMIT_WARNING.into(), Value::Bool(true));
            update.snapshot.timeline_mut().push(TimelineEntry {
                kind: EventKind::HistoryLimitWarning,
                at: finished_at,
                error_message: "execution history is approaching its configured limit".into(),
                ..TimelineEntry::default()
            });
        }
        update.rebalance_trace_capture_inputs();
        snapshot
    }

    /// Makes the stored status map equal to the planner statuses.
    ///
    /// Every entry is compared, so a map that another writer left behind is also corrected, but only
    /// the entries that differ are written.
    fn sync_stored_statuses(state: &mut JsonMap, planner: &planner::Planner) {
        let stored = state
            .entry(STATE_STATUSES)
            .or_insert_with(|| Value::Object(JsonMap::new()));
        if let Value::Object(entries) = &mut *stored {
            let mut nodes = 0;
            for (name, status) in planner.node_statuses() {
                nodes += 1;
                match entries.get_mut(name) {
                    Some(entry) if entry.as_str() == Some(status.as_str()) => {}
                    Some(entry) => *entry = Value::String(status.to_string()),
                    None => {
                        entries.insert(name.to_owned(), Value::String(status.to_string()));
                    }
                }
            }
            if entries.len() == nodes {
                return;
            }
        }
        *stored = Value::Object(
            planner
                .node_statuses()
                .map(|(name, status)| (name.to_owned(), Value::String(status.to_string())))
                .collect(),
        );
    }
}

/// Identity of the committed transition that timeline errors carry.
struct TimelineIdentity<'a> {
    execution_id: &'a str,
    revision: i64,
    activity: &'a str,
}

/// One transition applied to the next snapshot of an execution, for the node that finished.
struct SnapshotUpdate<'a> {
    snapshot: &'a mut ExecutionView,
    node_id: &'a str,
    finished_at: DateTime<Utc>,
}

impl SnapshotUpdate<'_> {
    fn register_ready_nodes(&mut self, ready: &[ScheduledNode]) {
        for scheduled in ready {
            let name = scheduled.spec.id.clone();
            let node = self
                .snapshot
                .nodes_mut()
                .entry(name.clone())
                .or_insert_with(|| NodeState {
                    name,

                    started_at: self.finished_at,
                    ..NodeState::default()
                });
            node.status = NodeStatus::Running;
            node.finished_at = self.finished_at;
        }
    }

    /// Copies statuses to the stored nodes. The planner starts from the statuses of the stored
    /// nodes, so only the nodes that changed since then can differ.
    fn sync_node_statuses<'a>(
        &mut self,
        statuses: impl IntoIterator<Item = (&'a str, NodeStatus)>,
    ) {
        for (name, status) in statuses {
            if name == self.node_id {
                continue;
            }
            if let Some(node) = self.snapshot.nodes_mut().get_mut(name) {
                node.status = status;
            }
        }
    }

    fn sync_node_outputs(
        &mut self,
        outputs: &HashMap<String, JsonMap>,
        status_of: impl Fn(&str) -> Option<NodeStatus>,
    ) {
        for (name, output) in outputs {
            if name == self.node_id {
                continue;
            }
            match self.snapshot.nodes_mut().get_mut(name) {
                Some(node) if node.output.as_ref() != output => node.output = output.clone().into(),
                Some(_) => {}
                None => {
                    self.snapshot.nodes_mut().insert(
                        name.clone(),
                        NodeState {
                            name: name.clone(),
                            status: status_of(name).unwrap_or_default(),
                            output: output.clone().into(),
                            started_at: self.finished_at,
                            finished_at: self.finished_at,
                            ..NodeState::default()
                        },
                    );
                }
            }
        }
    }

    fn register_skipped_nodes(&mut self, planner: &planner::Planner) {
        for (name, status) in planner.changed_statuses() {
            if status != NodeStatus::Skipped {
                continue;
            }
            let Some(reason) = planner.skip_reason(name) else {
                continue;
            };
            let entry = self
                .snapshot
                .nodes_mut()
                .entry(name.to_owned())
                .or_insert_with(|| NodeState {
                    name: name.to_owned(),
                    ..NodeState::default()
                });
            entry.status = NodeStatus::Skipped;
            entry.skip_reason = Some(reason.clone());
        }
    }

    fn push_retrying_events(
        &mut self,
        attempt_history: &[AttemptRecord],
        identity: &TimelineIdentity<'_>,
    ) {
        for attempt in attempt_history {
            if attempt.status == AttemptStatus::Retrying {
                let attribution = attempt.failure.as_ref().map(|failure| {
                    ErrorAttribution::from_failure(
                        &format!(
                            "{}:{}:{}",
                            identity.execution_id, identity.revision, attempt.attempt
                        ),
                        identity.activity,
                        self.node_id,
                        failure,
                        self.latest_error_id_for_node(),
                    )
                });
                self.snapshot.timeline_mut().push(TimelineEntry {
                    kind: EventKind::NodeRetrying,
                    node_id: self.node_id.to_string(),
                    at: attempt.at,
                    error_message: attempt.error.clone(),
                    failure: attempt.failure.clone(),
                    error: attempt
                        .failure
                        .as_ref()
                        .map(|failure| ErrorEvent::from_failure(failure, attempt.attempt)),
                    attribution,
                    ..TimelineEntry::default()
                });
            }
        }
    }

    fn apply_timeline_tail(
        &mut self,
        transition: &KernelTransition,
        failure: Option<NodeFailure>,
        identity: &TimelineIdentity<'_>,
        attempts: i32,
        compensating: Option<&str>,
    ) {
        if let Some(failure) = failure {
            let error = ErrorEvent::from_failure(&failure, attempts);
            let attribution = ErrorAttribution::from_failure(
                &format!(
                    "{}:{}:{}:{}",
                    identity.execution_id, identity.revision, self.node_id, attempts
                ),
                identity.activity,
                self.node_id,
                &failure,
                self.latest_error_id(),
            );
            let updated = self.snapshot.timeline_mut().update_last(
                |entry| entry.kind == EventKind::NodeFinished && entry.node_id == self.node_id,
                |entry| {
                    entry.failure = Some(failure.clone());
                    entry.error = Some(error.clone());
                    entry.attribution = Some(attribution.clone());
                },
            );
            if !updated {
                self.snapshot.timeline_mut().push(TimelineEntry {
                    kind: EventKind::NodeFinished,
                    node_id: self.node_id.to_string(),
                    at: self.finished_at,
                    failure: Some(failure),
                    error: Some(error),
                    attribution: Some(attribution),
                    ..TimelineEntry::default()
                });
            }
        }
        for op in &transition.saga_ops {
            let SagaOp::MarkCompensated { node } = op else {
                continue;
            };
            self.snapshot.timeline_mut().push(TimelineEntry {
                kind: EventKind::NodeCompensated,
                node_id: node.clone(),
                at: self.finished_at,
                ..TimelineEntry::default()
            });
        }
        if let Some(node) = compensating {
            self.snapshot.timeline_mut().push(TimelineEntry {
                kind: EventKind::NodeCompensating,
                node_id: node.to_string(),
                at: self.finished_at,
                ..TimelineEntry::default()
            });
        }
    }

    fn latest_error_id_for_node(&self) -> Option<String> {
        self.snapshot
            .timeline
            .iter()
            .rev()
            .filter(|entry| entry.node_id == self.node_id)
            .find_map(|entry| entry.attribution.as_ref().map(|item| item.id.clone()))
    }

    fn latest_error_id(&self) -> Option<String> {
        self.snapshot
            .timeline
            .iter()
            .rev()
            .find_map(|entry| entry.attribution.as_ref().map(|item| item.id.clone()))
    }

    /// Keeps captured inputs within the trace budget. Nodes with their own policy go first, then
    /// nodes that the workflow captures, then the rest, each in the order of their id and attempt.
    fn rebalance_trace_capture_inputs(&mut self) {
        let definition = Arc::clone(&self.snapshot.definition);
        let workflow_all = definition
            .workflow
            .trace
            .as_ref()
            .and_then(|trace| trace.capture.as_ref())
            .is_some_and(|capture| capture.inputs == TraceCaptureSelection::All);
        let node_policies = definition
            .nodes
            .iter()
            .filter_map(|node| {
                let policy = node.trace.as_ref()?.input.as_ref()?;
                Some((node.id.as_str(), policy.enabled != Some(false)))
            })
            .collect::<HashMap<_, _>>();
        if !workflow_all && !node_policies.values().any(|enabled| *enabled) {
            return;
        }

        let mut nodes = self
            .snapshot
            .nodes
            .iter()
            .map(|(node_id, state)| {
                let priority = match node_policies.get(node_id.as_str()) {
                    Some(true) => 0u8,
                    None if workflow_all => 1,
                    Some(false) | None => 2,
                };
                (priority, node_id, state)
            })
            .collect::<Vec<_>>();
        nodes.sort_by_key(|(priority, ..)| *priority);

        let mut remaining = self
            .snapshot
            .metadata
            .trace_capture_budget_bytes
            .unwrap_or(256 * 1024);
        let mut used = 0usize;
        let mut omitted = Vec::new();
        for (_, node_id, state) in nodes {
            for (attempt_index, attempt) in state.attempt_history.iter().enumerate() {
                let Some(input) = attempt.input.as_ref() else {
                    continue;
                };
                let bytes = serialized_json_size(input);
                if bytes <= remaining {
                    remaining -= bytes;
                    used = used.saturating_add(bytes);
                } else {
                    omitted.push((node_id.clone(), attempt_index));
                }
            }
        }
        for (node_id, attempt_index) in omitted {
            if let Some(attempt) = self
                .snapshot
                .nodes_mut()
                .get_mut(&node_id)
                .and_then(|node| node.attempt_history.get_mut(attempt_index))
            {
                attempt.input = None;
                attempt.input_capture_status = Some("omitted_budget".into());
            }
        }
        self.snapshot.metadata.trace_capture_budget_bytes_used = Some(used);
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{EventSubscription, Subscriptions};
    use crate::domain::state::{
        AttemptRecord, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, JobNodeRef,
    };
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        AttemptStatus, NodeTracePolicy, TraceCaptureSelection, TraceValuePolicy, Workflow,
        WorkflowTraceCapture, WorkflowTracePolicy,
    };

    use crate::application::operators::BuiltinOperators;
    use crate::application::validate::WorkflowDocumentIntoValidatedExt;
    use crate::domain::context::{
        DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, TransitionId,
    };
    use crate::domain::error::{ErrorCode, FailureBehavior};
    use crate::domain::node::{NodeDefinition, Operation, SubscriptionKind, SubscriptionState};
    use crate::domain::state::{ExecutionControl, NORMALIZED_SCHEMA_VERSION, STATE_SUBSCRIPTIONS};
    use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
    use crate::domain::workflow::{WorkflowDocument, WorkflowStatus};
    use crate::engine::transition::{
        DateTime, EventKind, ExecutionView, Job, JobKind, JsonMap, KernelTransition, NodeFailure,
        NodeState, NodeStatus, RuntimeViewExt, SagaOp, SagaStack, SnapshotUpdate, TimelineEntry,
        TimelineIdentity, TransitionKernel, Utc, advance_saga, enqueue_compensation_jobs, planner,
    };
    use proptest::collection::vec;
    use proptest::option;
    use proptest::prelude::{any, prop_assert_eq, proptest};
    use serde_json::json;
    use std::collections::{BTreeSet, HashMap};
    use std::sync::Arc;
    use std::time::Instant;

    fn view() -> ExecutionView {
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "transition", "runId": "run-0"},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .unwrap()
    }

    fn job() -> Job {
        Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: ExecutionRef::new("transition", "run-0").unwrap(),
            invocation_id: InvocationId::new("invocation").expect("invocation id"),
            namespace: "namespace".into(),
            environment: "environment".into(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new("transition").expect("transition id"),
            node: JobNodeRef::named("mapping").expect("node id"),
            kind: JobKind::Run,
        }
    }

    #[test]
    fn transition_helpers_update_outputs_statuses_saga_timeline_and_jobs() {
        let at = Utc::now();
        let mut snapshot = view();
        snapshot
            .nodes_mut()
            .insert("existing".into(), NodeState::default());
        snapshot.nodes_mut().insert(
            "same".into(),
            NodeState {
                output: JsonMap::from_iter([(String::from("value"), json!(1))]).into(),
                ..NodeState::default()
            },
        );
        snapshot
            .nodes_mut()
            .insert("current".into(), NodeState::default());
        let statuses = HashMap::from([
            ("existing", NodeStatus::Succeeded),
            ("same", NodeStatus::Succeeded),
            ("missing", NodeStatus::Waiting),
            ("current", NodeStatus::Failed),
        ]);
        SnapshotUpdate {
            snapshot: &mut snapshot,
            node_id: "current",
            finished_at: at,
        }
        .sync_node_statuses(statuses.iter().map(|(name, status)| (*name, *status)));
        let outputs = HashMap::from([
            (
                "existing".into(),
                JsonMap::from_iter([(String::from("value"), json!(2))]),
            ),
            (
                "same".into(),
                JsonMap::from_iter([(String::from("value"), json!(1))]),
            ),
            (
                "missing".into(),
                JsonMap::from_iter([(String::from("value"), json!(3))]),
            ),
            (
                "current".into(),
                JsonMap::from_iter([(String::from("value"), json!(4))]),
            ),
        ]);
        SnapshotUpdate {
            snapshot: &mut snapshot,
            node_id: "current",
            finished_at: at,
        }
        .sync_node_outputs(&outputs, |name| statuses.get(name).copied());

        snapshot.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeStarted,
            node_id: "mapping".into(),
            scheduling_batch_index: 3,
            matched_trigger_rule_index: 2,
            matched_trigger: JsonMap::from_iter([(String::from("route"), json!("yes"))]).into(),
            ..TimelineEntry::default()
        });
        snapshot.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeFinished,
            node_id: "mapping".into(),
            ..TimelineEntry::default()
        });
        assert_eq!(snapshot.completion_batch_index("mapping").0, 3);
        assert_eq!(snapshot.completion_batch_index("mapping").1, 2);
        assert_eq!(
            snapshot.completion_batch_index("missing"),
            (0, 0, JsonMap::new())
        );

        let failure = NodeFailure::new(ErrorCode::NodeFailed, "failed", FailureBehavior::Fail);
        let transition = KernelTransition {
            saga_ops: vec![
                SagaOp::MarkCompensated {
                    node: "mapping".into(),
                },
                SagaOp::Push {
                    node: "ignored".into(),
                    compensate_with: "undo".into(),
                },
            ],
            ..KernelTransition::default()
        };
        snapshot.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeFinished,
            node_id: "mapping".into(),
            ..TimelineEntry::default()
        });
        SnapshotUpdate {
            snapshot: &mut snapshot,
            node_id: "mapping",
            finished_at: at,
        }
        .apply_timeline_tail(
            &transition,
            Some(failure),
            &TimelineIdentity {
                execution_id: "execution",
                revision: 1,
                activity: "mapping",
            },
            2,
            Some("mapping"),
        );
        let failure_entry = snapshot
            .timeline
            .iter()
            .rev()
            .find(|entry| entry.kind == EventKind::NodeFinished && entry.node_id == "mapping")
            .expect("failure timeline entry");
        assert_eq!(
            failure_entry.attribution.as_ref().map(|item| item.code),
            Some(ErrorCode::NodeFailed)
        );
        assert!(
            snapshot
                .timeline
                .iter()
                .any(|entry| entry.kind == EventKind::NodeCompensated)
        );
        assert!(
            snapshot
                .timeline
                .iter()
                .any(|entry| entry.kind == EventKind::NodeCompensating)
        );

        let mut jobs = vec![job()];
        enqueue_compensation_jobs(&mut jobs, None, "transition", "mapping");
        enqueue_compensation_jobs(&mut jobs, Some("mapping"), "transition", "mapping");
        assert!(matches!(jobs[0].kind, JobKind::Compensate { .. }));
        assert_eq!(
            jobs[0].node.input["headers"]["Idempotency-Key"],
            "comp-transition-mapping"
        );

        assert_eq!(snapshot.nodes["existing"].status, NodeStatus::Succeeded);
        assert_eq!(snapshot.nodes["existing"].output["value"], 2);
        assert_eq!(snapshot.nodes["same"].output["value"], 1);
        assert_eq!(snapshot.nodes["missing"].status, NodeStatus::Waiting);
        assert_eq!(snapshot.nodes["current"].status, NodeStatus::default());
    }

    #[test]
    fn terminal_state_and_saga_actions_cover_paused_and_active_subscription_paths() {
        let at = Utc::now();
        let mut snapshot = view();
        let subscription = EventSubscription {
            node: "waiting".into(),
            invocation_id: "invocation".into(),
            kind: SubscriptionKind::Timer,
            registered_at: at,
            expires_at: None,
            state: SubscriptionState::Pending,
            registration: json!({"kind": "timer"}),
            requested_wake: None,
        };
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription);
        snapshot.state.insert(
            STATE_SUBSCRIPTIONS.into(),
            serde_json::to_value(subscriptions).unwrap(),
        );
        let status = snapshot.settled_status(WorkflowStatus::Succeeded);
        assert_eq!(status, WorkflowStatus::Running);

        let mut paused = status;
        let mut ready = Vec::new();
        let mut stack = SagaStack::default();
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "saga".into(),
                entry: vec!["mapping".into()],
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }],
        );
        let registry = BuiltinOperators::with_builtins().unwrap();
        let validated = document.into_validated(&registry).unwrap();
        let compiled = planner::WorkflowCompiler::global()
            .get_or_compile(&validated)
            .unwrap();
        let planner = planner::Planner::new_with_compiled(
            compiled,
            JsonMap::new(),
            JsonMap::new(),
            planner::Options::default(),
        )
        .unwrap();
        let mut kernel = TransitionKernel::new(planner);
        let result = advance_saga(&mut stack, &mut kernel, &mut ready, paused, false, true, at);
        paused = result.0;
        assert_eq!(paused, WorkflowStatus::Running);
        assert!(result.1.is_none());
        assert!(ready.is_empty());
        assert!(stack.is_empty());
        assert_eq!(ENGINE_SEMANTICS_VERSION, snapshot.engine_semantics);
        let _ = ExecutionControl::default();
    }

    #[test]
    fn trace_input_budget_keeps_node_policy_before_workflow_all() {
        let mut snapshot = view();
        let declared_input = json!({"keep": true}).as_object().unwrap().clone();
        let budget = serde_json::to_vec(&declared_input).unwrap().len();
        snapshot.metadata.trace_capture_budget_bytes = Some(budget);
        snapshot.definition = Arc::new(WorkflowDocument {
            workflow: Workflow {
                trace: Some(WorkflowTracePolicy {
                    capture: Some(WorkflowTraceCapture {
                        inputs: TraceCaptureSelection::All,
                        ..WorkflowTraceCapture::default()
                    }),
                    ..WorkflowTracePolicy::default()
                }),
                ..Workflow::default()
            },
            nodes: vec![
                NodeDefinition {
                    id: "a_all".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "z_declared".into(),
                    operation: Operation::Mapping,
                    trace: Some(NodeTracePolicy {
                        input: Some(TraceValuePolicy {
                            fields: Some(vec!["keep".into()]),
                            ..TraceValuePolicy::default()
                        }),
                        ..NodeTracePolicy::default()
                    }),
                    ..NodeDefinition::default()
                },
            ],
            ..WorkflowDocument::default()
        });
        snapshot.nodes_mut().insert(
            "a_all".into(),
            NodeState {
                attempt_history: vec![AttemptRecord {
                    input: Some(
                        json!({"large": "x".repeat(200)})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                    input_capture_status: Some("projected".into()),
                    status: AttemptStatus::Succeeded,
                    ..AttemptRecord::default()
                }],
                ..NodeState::default()
            },
        );
        snapshot.nodes_mut().insert(
            "z_declared".into(),
            NodeState {
                attempt_history: vec![AttemptRecord {
                    input: Some(declared_input),
                    input_capture_status: Some("projected".into()),
                    status: AttemptStatus::Succeeded,
                    ..AttemptRecord::default()
                }],
                ..NodeState::default()
            },
        );

        SnapshotUpdate {
            snapshot: &mut snapshot,
            node_id: "a_all",
            finished_at: Utc::now(),
        }
        .rebalance_trace_capture_inputs();

        assert!(
            snapshot.nodes["z_declared"].attempt_history[0]
                .input
                .is_some()
        );
        assert_eq!(
            snapshot.nodes["a_all"].attempt_history[0]
                .input_capture_status
                .as_deref(),
            Some("omitted_budget")
        );
        assert_eq!(
            snapshot.metadata.trace_capture_budget_bytes_used,
            Some(budget)
        );
    }

    /// The rule that this module replaced: it scans the definition for every stored node.
    impl SnapshotUpdate<'_> {
        fn rebalance_by_scanning(&mut self) {
            let workflow_capture = self
                .snapshot
                .definition
                .workflow
                .trace
                .as_ref()
                .and_then(|trace| trace.capture.as_ref());
            let workflow_all = workflow_capture
                .is_some_and(|capture| capture.inputs == TraceCaptureSelection::All);
            let has_node_policy = self.snapshot.definition.nodes.iter().any(|node| {
                node.trace
                    .as_ref()
                    .and_then(|trace| trace.input.as_ref())
                    .is_some_and(|policy| policy.enabled != Some(false))
            });
            if !workflow_all && !has_node_policy {
                return;
            }

            struct Candidate {
                priority: u8,
                node_id: String,
                attempt_index: usize,
                bytes: usize,
            }

            let mut candidates = Vec::new();
            for (node_id, state) in self.snapshot.nodes.iter() {
                let definition = self
                    .snapshot
                    .definition
                    .nodes
                    .iter()
                    .find(|definition| definition.id == *node_id);
                let node_policy = definition.and_then(|definition| {
                    definition
                        .trace
                        .as_ref()
                        .and_then(|trace| trace.input.as_ref())
                });
                let node_policy_enabled =
                    node_policy.is_some_and(|policy| policy.enabled != Some(false));
                let workflow_all_enabled = workflow_all
                    && !node_policy.is_some_and(|policy| policy.enabled == Some(false));
                let priority = if node_policy_enabled {
                    0
                } else if workflow_all_enabled {
                    1
                } else {
                    2
                };
                for (attempt_index, attempt) in state.attempt_history.iter().enumerate() {
                    let Some(input) = attempt.input.as_ref() else {
                        continue;
                    };
                    candidates.push(Candidate {
                        priority,
                        node_id: node_id.clone(),
                        attempt_index,
                        bytes: serde_json::to_vec(input)
                            .map(|serialized| serialized.len())
                            .unwrap_or(usize::MAX),
                    });
                }
            }
            candidates.sort_by(|left, right| {
                left.priority
                    .cmp(&right.priority)
                    .then_with(|| left.node_id.cmp(&right.node_id))
                    .then_with(|| left.attempt_index.cmp(&right.attempt_index))
            });

            let mut remaining = self
                .snapshot
                .metadata
                .trace_capture_budget_bytes
                .unwrap_or(256 * 1024);
            let mut used = 0usize;
            for candidate in candidates {
                if candidate.bytes <= remaining {
                    remaining -= candidate.bytes;
                    used = used.saturating_add(candidate.bytes);
                    continue;
                }
                if let Some(attempt) = self
                    .snapshot
                    .nodes_mut()
                    .get_mut(&candidate.node_id)
                    .and_then(|node| node.attempt_history.get_mut(candidate.attempt_index))
                {
                    attempt.input = None;
                    attempt.input_capture_status = Some("omitted_budget".into());
                }
            }
            self.snapshot.metadata.trace_capture_budget_bytes_used = Some(used);
        }
    }

    fn captured_view(
        definitions: &[(u8, Option<Option<bool>>)],
        stored: &[(u8, Vec<Option<String>>)],
        workflow_all: bool,
        budget: Option<usize>,
    ) -> ExecutionView {
        let mut snapshot = view();
        snapshot.metadata.trace_capture_budget_bytes = budget;
        let mut ids = BTreeSet::new();
        snapshot.definition = Arc::new(WorkflowDocument {
            workflow: Workflow {
                trace: workflow_all.then(|| WorkflowTracePolicy {
                    capture: Some(WorkflowTraceCapture {
                        inputs: TraceCaptureSelection::All,
                        ..WorkflowTraceCapture::default()
                    }),
                    ..WorkflowTracePolicy::default()
                }),
                ..Workflow::default()
            },
            nodes: definitions
                .iter()
                .filter(|(id, _)| ids.insert(*id))
                .map(|(id, enabled)| NodeDefinition {
                    id: format!("node-{id}"),
                    operation: Operation::Mapping,
                    trace: enabled.map(|enabled| NodeTracePolicy {
                        input: Some(TraceValuePolicy {
                            enabled,
                            ..TraceValuePolicy::default()
                        }),
                        ..NodeTracePolicy::default()
                    }),
                    ..NodeDefinition::default()
                })
                .collect(),
            ..WorkflowDocument::default()
        });
        for (id, attempts) in stored {
            snapshot.nodes_mut().insert(
                format!("node-{id}"),
                NodeState {
                    attempt_history: attempts
                        .iter()
                        .map(|input| AttemptRecord {
                            input: input
                                .as_ref()
                                .map(|text| JsonMap::from_iter([("v".into(), json!(text))])),
                            input_capture_status: Some("projected".into()),
                            ..AttemptRecord::default()
                        })
                        .collect(),
                    ..NodeState::default()
                },
            );
        }
        snapshot
    }

    fn rebalanced(
        snapshot: &ExecutionView,
        rebalance: impl FnOnce(&mut SnapshotUpdate<'_>),
    ) -> serde_json::Value {
        let mut snapshot = snapshot.clone();
        rebalance(&mut SnapshotUpdate {
            snapshot: &mut snapshot,
            node_id: "node-0",
            finished_at: DateTime::<Utc>::default(),
        });
        json!([
            serde_json::to_value(&*snapshot.nodes).expect("nodes"),
            snapshot.metadata.trace_capture_budget_bytes_used,
        ])
    }

    proptest! {
        /// Definitions and stored nodes overlap only in part, so some stored nodes have no
        /// definition. An input with n ASCII characters takes n + 8 bytes, so small budgets
        /// also produce exact fits and one byte over.
        #[test]
        fn trace_budget_matches_the_scanning_rule(
            definitions in vec((0u8..12, option::of(option::of(any::<bool>()))), 0..12),
            stored in vec((0u8..14, vec(option::of("[a-zñ😀\"]{0,12}"), 0..4)), 0..14),
            workflow_all in any::<bool>(),
            budget in option::of(0usize..160),
        ) {
            let snapshot = captured_view(&definitions, &stored, workflow_all, budget);

            let expected = rebalanced(&snapshot, |update| update.rebalance_by_scanning());
            let actual = rebalanced(&snapshot, |update| update.rebalance_trace_capture_inputs());

            prop_assert_eq!(actual, expected);
        }
    }

    /// Measurement lane for PERF-05: one rebalance of a finished graph, run with `--ignored`.
    #[test]
    #[ignore = "measurement lane, run explicitly in release mode"]
    fn measure_trace_budget() {
        for (size, bytes) in [(40u8, 64usize), (160, 64), (250, 64), (160, 1_024)] {
            for capture in [false, true] {
                let definitions = (0..size).map(|id| (id, None)).collect::<Vec<_>>();
                let stored = (0..size)
                    .map(|id| (id, vec![Some("x".repeat(bytes))]))
                    .collect::<Vec<_>>();
                let mut snapshot = captured_view(&definitions, &stored, capture, None);
                let mut time = |rebalance: fn(&mut SnapshotUpdate<'_>)| {
                    let mut nanos = (0..2_000)
                        .map(|_| {
                            let started = Instant::now();
                            rebalance(&mut SnapshotUpdate {
                                snapshot: &mut snapshot,
                                node_id: "node-0",
                                finished_at: DateTime::<Utc>::default(),
                            });
                            started.elapsed().as_nanos()
                        })
                        .collect::<Vec<_>>();
                    nanos.sort_unstable();
                    nanos[nanos.len() / 2] as f64 / 1e3
                };
                let before = time(|update| update.rebalance_by_scanning());
                let after = time(|update| update.rebalance_trace_capture_inputs());
                eprintln!(
                    "MEASURE nodes={size} input={bytes} capture={capture} \
                     scanning_us={before:.2} indexed_us={after:.2}"
                );
            }
        }
    }
}
