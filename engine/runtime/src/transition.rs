use crate::domain::error::{CoreError, ErrorCode, FailureBehavior, NodeFailure};

use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::application::plan;
use crate::application::plan::CompiledWorkflow as PlannedWorkflow;
use crate::contracts::ports::{Effects, TransitionDelta};
use crate::domain::node::VariablePatch;
use crate::domain::state::StateMutation;
use crate::domain::state::{
    AttemptRecord, ExecutionView, Job, STATE_HISTORY_LIMIT_WARNING,
    STATE_LIFECYCLE_TERMINAL_STATUS, STATE_SUBSCRIPTIONS, SagaOp, StateKeys,
};
use crate::domain::state::{ExpressionFunctionMemoEntry, FencingToken};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    AttemptStatus, EventKind, LimitMode, LimitSet, NodeStatus, SkipReason, WorkflowStatus,
};
use crate::engine::transition::{
    CompletionOutcome, PersistSnapshotInput, PureTransition, apply_pure_transition,
    persist_snapshot_and_timeline,
};

#[derive(Clone)]
pub struct ExecutionState {
    pub view: ExecutionView,
    pub compiled: Arc<PlannedWorkflow>,
    pub planner_options: plan::Options,
    pub limits: LimitSet,
}

impl Debug for ExecutionState {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("ExecutionState")
            .field("view", &self.view)
            .field("compiled", &"<compiled workflow>")
            .field("planner_options", &"<planner options>")
            .finish()
    }
}

impl ExecutionState {
    pub fn new(
        view: ExecutionView,
        compiled: Arc<PlannedWorkflow>,
        planner_options: plan::Options,
    ) -> Self {
        Self {
            view,
            compiled,
            planner_options,
            limits: LimitSet::default().with_mode(LimitMode::Enforce),
        }
    }

    pub fn with_limits(mut self, limits: LimitSet) -> Self {
        self.limits = limits;
        self
    }
}

#[derive(Clone, Debug)]
pub struct CompletionCommand {
    pub job: Job,
    pub output: JsonMap,
    pub expression_function_results: Vec<ExpressionFunctionMemoEntry>,
    pub error: Option<String>,
    pub scheduling_batch_index: i32,
    pub matched_trigger_rule_index: i32,
    pub matched_trigger: JsonMap,
    pub finished_at: DateTime<Utc>,
    pub pause_requested: bool,
    pub terminate_requested: bool,
    pub variables: VariablePatch,
    pub skip_reason: Option<SkipReason>,
    pub pending: BTreeMap<String, String>,
    pub attempts: i32,
    pub max_attempts: i32,
    pub attempt_history: Vec<AttemptRecord>,
    pub failure: Option<NodeFailure>,
    pub history_limit_generated: bool,
    pub transition_id: String,
    pub invocation_id: Option<String>,
    pub fencing_token: Option<FencingToken>,
    pub state_mutation: Option<StateMutation>,
    pub effects: Effects,
}

#[derive(Clone, Debug)]
pub enum Command {
    Complete(CompletionCommand),
}

pub(crate) struct ReducedTransition {
    pub delta: TransitionDelta,
    pub effects: Effects,
    pub pure: PureTransition,
    pub history_limit_rejected: bool,
}

pub fn reduce(
    state: &ExecutionState,
    command: Command,
) -> Result<(TransitionDelta, Effects), CoreError> {
    let reduced = reduce_with_pure(state, command)?;
    Ok((reduced.delta, reduced.effects))
}

pub(crate) fn reduce_with_pure(
    state: &ExecutionState,
    command: Command,
) -> Result<ReducedTransition, CoreError> {
    match command {
        Command::Complete(command) => reduce_completion(state, command),
    }
}

fn reduce_completion(
    state: &ExecutionState,
    mut command: CompletionCommand,
) -> Result<ReducedTransition, CoreError> {
    let node_id = command.job.node.id.to_string();
    let planner_options = command_planner_options(state, &command);
    let function_resolver = Arc::clone(&planner_options.function_resolver);
    let mut pure = apply_pure_transition(
        &state.view,
        CompletionOutcome {
            node_id: node_id.clone(),
            output: command.output.clone(),
            error: command.error.clone(),
            scheduling_batch_index: command.scheduling_batch_index,
            matched_trigger_rule_index: command.matched_trigger_rule_index,
            matched_trigger: command.matched_trigger.clone(),
            finished_at: command.finished_at,
            pause_requested: command.pause_requested,
            terminate_requested: command.terminate_requested,
            variables: command.variables.clone(),
            skip_reason: command.skip_reason.clone(),
        },
        &state.compiled,
        planner_options,
    )?;
    let function_results = merge_expression_function_results(
        command.expression_function_results.clone(),
        function_resolver.recorded_results(),
    );
    if !function_results.is_empty()
        && let Some(entry) = pure
            .transition
            .timeline_delta
            .iter_mut()
            .rev()
            .find(|entry| entry.kind == EventKind::NodeFinished && entry.node_id == node_id)
    {
        entry.expression_function_results = function_results;
    }

    let append_entries = projected_timeline_append_entries(&state.view, &pure, &command);
    let history_limit_failure = command.history_limit_generated;
    let mut history_warning = false;
    if !history_limit_failure {
        let has_warning = state
            .view
            .state
            .get(STATE_HISTORY_LIMIT_WARNING)
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let projection = project_timeline_entries(
            state.view.timeline.len(),
            append_entries,
            state.limits.timeline_entries,
            has_warning,
        );
        history_warning = projection.warning;
        state
            .limits
            .guard_timeline_append(projection.append_entries)?;
        if matches!(
            state
                .limits
                .guard_timeline_entries(projection.projected_total),
            Err(CoreError::ExecutionHistoryLimit { .. })
        ) {
            let failure = NodeFailure::new(
                ErrorCode::ExecutionHistoryLimit,
                "execution history reached its configured limit",
                FailureBehavior::Fail,
            );
            command.output.clear();
            command.error = Some(failure.message.clone());
            command.variables = VariablePatch::default();
            command.state_mutation = None;
            command.failure = Some(failure);
            command.history_limit_generated = true;
            command.pause_requested = false;
            command.terminate_requested = false;
            command.skip_reason = None;
            command.attempt_history.clear();
            command.effects = Effects::default();
            let mut reduced = reduce_completion(state, command)?;
            reduced.history_limit_rejected = true;
            return Ok(reduced);
        }
    }

    let mut pending = command.pending;
    pending.remove(&node_id);
    for scheduled in &pure.ready {
        pending.insert(
            scheduled.spec.id.clone(),
            ExecutionView::invocation_id(
                &state.view.execution.execution_id,
                state.view.generation,
                &scheduled.spec.id,
            ),
        );
    }
    let after = persist_snapshot_and_timeline(PersistSnapshotInput {
        current: &state.view,
        job: &command.job,
        kernel: &pure.kernel,
        transition: &pure.transition,
        saga: &pure.saga,
        ready: &pure.ready,
        compensating: pure.compensating.as_deref(),
        pending,
        status: pure.status,
        output: command.output,
        run_err: command.error,
        attempts: command.attempts,
        max_attempts: command.max_attempts,
        attempt_history: &command.attempt_history,
        failure: command.failure,
        finished_at: command.finished_at,
        history_warning,
    });
    let delta = TransitionDelta::from_transition(
        &state.view,
        &after,
        command.transition_id,
        state.view.execution.clone(),
        command.invocation_id,
        command.fencing_token,
        command.state_mutation,
    )?;
    Ok(ReducedTransition {
        delta,
        effects: command.effects,
        pure,
        history_limit_rejected: false,
    })
}

fn merge_expression_function_results(
    first: Vec<ExpressionFunctionMemoEntry>,
    second: Vec<ExpressionFunctionMemoEntry>,
) -> Vec<ExpressionFunctionMemoEntry> {
    let mut entries = BTreeMap::new();
    for entry in first.into_iter().chain(second) {
        entries.entry(entry.call_key.clone()).or_insert(entry);
    }
    entries.into_values().collect()
}

fn projected_timeline_append_entries(
    current: &ExecutionView,
    pure: &PureTransition,
    command: &CompletionCommand,
) -> usize {
    let mut entries = pure.ready.len()
        + pure.transition.timeline_delta.len()
        + command
            .attempt_history
            .iter()
            .filter(|attempt| attempt.status == AttemptStatus::Retrying)
            .count()
        + pure
            .transition
            .saga_ops
            .iter()
            .filter(|operation| matches!(operation, SagaOp::MarkCompensated { .. }))
            .count()
        + usize::from(pure.compensating.is_some())
        + terminal_timeline_entries(current, pure);
    if command.failure.is_some()
        && !current
            .timeline
            .iter()
            .chain(&pure.transition.timeline_delta)
            .any(|entry| {
                entry.kind == EventKind::NodeFinished
                    && entry.node_id == command.job.node.id.as_ref()
            })
    {
        entries += 1;
    }
    entries
}

fn terminal_timeline_entries(current: &ExecutionView, pure: &PureTransition) -> usize {
    if !pure.status.is_terminal()
        || StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS)).active_count() > 0
    {
        return 0;
    }

    let mut status = pure.status;
    if status == WorkflowStatus::Compensated
        && current
            .state
            .get(STATE_LIFECYCLE_TERMINAL_STATUS)
            .and_then(serde_json::Value::as_str)
            == Some(WorkflowStatus::Cancelled.as_str())
    {
        if current
            .control
            .try_runs
            .values()
            .any(|run| run.cancel_requested && !run.finished)
        {
            return 0;
        }
        status = WorkflowStatus::Cancelled;
    }
    if let Some(response_node) = current.definition.response_node()
        && pure.transition.statuses.get(&response_node) != Some(&NodeStatus::Succeeded)
    {
        status = WorkflowStatus::Failed;
    }

    let has_real_work = pure.transition.statuses.values().any(|status| {
        matches!(
            status,
            NodeStatus::Succeeded | NodeStatus::Failed | NodeStatus::Compensated
        )
    });
    let hooks = &current.definition.hooks;
    let terminal_hook = match status {
        WorkflowStatus::Cancelled => hooks.cancelled.is_some(),
        WorkflowStatus::Failed => hooks.failure.is_some(),
        WorkflowStatus::Succeeded | WorkflowStatus::Compensated if has_real_work => {
            hooks.success.is_some()
        }
        WorkflowStatus::Succeeded | WorkflowStatus::Compensated => false,
        _ => false,
    } || hooks.exit.is_some();

    usize::from(!terminal_hook)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TimelineProjection {
    append_entries: usize,
    warning: bool,
    projected_total: usize,
}

fn project_timeline_entries(
    current_entries: usize,
    append_entries: usize,
    limit: usize,
    warning_recorded: bool,
) -> TimelineProjection {
    let projected_total = current_entries.saturating_add(append_entries);
    let warning_threshold = limit.saturating_mul(4).div_ceil(5);
    let warning =
        !warning_recorded && projected_total >= warning_threshold && projected_total < limit;
    let append_entries = append_entries.saturating_add(usize::from(warning));
    TimelineProjection {
        append_entries,
        warning,
        projected_total: current_entries.saturating_add(append_entries),
    }
}

fn command_planner_options(state: &ExecutionState, command: &CompletionCommand) -> plan::Options {
    let mut options = state.planner_options.clone();
    options.variables.clone_from(&(*state.view.variables));
    options.config.clone_from(state.view.config.as_ref());
    options.execution = state.view.metadata.clone();
    options.weighted_choices = plan::weighted_choices_from_timeline(&state.view.timeline);
    options.failure_route_choices = plan::failure_route_choices_from_timeline(&state.view.timeline);
    let _ = command;
    options
}

#[cfg(test)]
mod tests {
    use super::project_timeline_entries;
    use crate::domain::context::InvocationTarget;
    use crate::domain::extension::{Command, CommandMessage, WorkflowExtensionJournalPatch};
    use crate::domain::node::{ExtensionStatePatch, ExtensionStatePatches};
    use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, StateKeys, Timeline,
    };

    use crate::transition::{Arc, BTreeMap, ExecutionView, JsonMap, TransitionDelta};
    use proptest::prelude::{prop_assert, prop_assert_eq, proptest};
    use serde_json::json;

    use crate::domain::context::{DefinitionHash, ExecutionRef};
    use crate::domain::state::{
        ExecutionControl, NORMALIZED_SCHEMA_VERSION, NodeState, TimelineEntry,
    };
    use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
    use crate::domain::workflow::WorkflowDocument;
    use crate::domain::workflow::{EventKind, NodeStatus, WorkflowStatus};

    fn base_view() -> ExecutionView {
        ExecutionView {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            engine_semantics: ENGINE_SEMANTICS_VERSION,
            pinned_protocol: None,
            program: None,
            random_seed: None,
            generation: 0,
            execution: ExecutionRef::new("reducer", "run").expect("execution"),
            target: InvocationTarget::default(),
            definition: Arc::new(WorkflowDocument::default()),
            definition_hash: DefinitionHash::legacy_empty(),
            event: JsonMap::new().into(),
            context: JsonMap::new().into(),
            config: JsonMap::new().into(),
            runtime_config_revision: None,
            runtime_config_fingerprint: None,
            feature_decision_catalog_digest: Default::default(),
            feature_decision_snapshot: Default::default(),
            workflow_circuit_admission: None,
            extensions_state: BTreeMap::new(),
            workflow_extension_state: BTreeMap::new(),
            workflow_extension_journal_changes: BTreeMap::new(),
            extension_versions: BTreeMap::new(),
            variables: JsonMap::new().into(),
            state: JsonMap::new().into(),
            kv_state: BTreeMap::new(),
            status: WorkflowStatus::Running,
            revision: 0,
            pending_invocations: BTreeMap::new(),
            metadata: serde_json::from_value(serde_json::json!({
                "now": "2026-01-02T03:04:05Z",
                "featureDecisionSnapshot": serde_json::to_value(
                    FeatureDecisionSnapshot::empty()
                )
                .expect("feature snapshot"),
                "featureDecisionCatalogDigest":
                    FEATURE_DECISION_CATALOG_DIGEST
            }))
            .expect("metadata"),
            started_at: None,
            finished_at: None,
            termination_error: None,
            retention: None,
            timeline: Default::default(),
            timeline_boundary: None,
            incidents: Vec::new(),
            nodes: BTreeMap::new().into(),
            hook_results: Vec::new(),
            control: ExecutionControl::default(),
            pins: Default::default(),
        }
    }

    #[test]
    fn timeline_projection_enforces_cap_and_records_warning_once() {
        // Arrange
        let warning = project_timeline_entries(3, 1, 5, false);
        let warning_already_recorded = project_timeline_entries(3, 1, 5, true);
        let at_limit = project_timeline_entries(4, 1, 5, false);
        let over_limit = project_timeline_entries(4, 2, 5, false);

        // Assert
        assert_eq!(warning.append_entries, 2);
        assert!(warning.warning);
        assert_eq!(warning.projected_total, 5);
        assert_eq!(warning_already_recorded.append_entries, 1);
        assert!(!warning_already_recorded.warning);
        assert_eq!(at_limit.projected_total, 5);
        assert!(!at_limit.warning);
        assert_eq!(over_limit.projected_total, 6);
    }

    #[test]
    fn transition_delta_contains_only_workflow_journal_appends() {
        let before = base_view();
        let mut after = before.clone();
        let command = Command::End;
        let patch = WorkflowExtensionJournalPatch {
            commands_append: Arc::new(vec![CommandMessage {
                index: 0,
                fingerprint: command.fingerprint(),
                command,
            }]),
            observed_cursor: 1,
            ..WorkflowExtensionJournalPatch::default()
        };
        let patches = ExtensionStatePatches::from([(
            "code".into(),
            ExtensionStatePatch {
                workflow_journal: Some(patch),
                ..ExtensionStatePatch::default()
            },
        )]);
        StateKeys::apply_extension_state_patches(&mut after, &patches)
            .expect("workflow journal append applies");
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());

        let delta = TransitionDelta::from_transition(
            &before,
            &after,
            "journal-append",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("transition delta");
        let serialized = serde_json::to_value(&delta.projection).expect("projection serializes");
        let materialized = delta.materialize(&before).expect("delta materializes");

        assert_eq!(
            delta.projection.workflow_extension_changes["code"]
                .commands_append
                .len(),
            1
        );
        assert!(serialized.get("workflowExtensionState").is_none());
        assert_eq!(
            materialized.workflow_extension_state["code"].commands.len(),
            1
        );
        assert!(materialized.workflow_extension_journal_changes.is_empty());
    }

    proptest! {
        #[test]
        fn delta_size_does_not_follow_history(history in 1usize..1024) {
            let mut short = base_view();
            let mut long = base_view();
            long.timeline = Timeline::from((0..history).map(|index| TimelineEntry {
                kind: EventKind::NodeStarted,
                node_id: format!("old-{index}"),
                ..TimelineEntry::default()
            }).collect::<Vec<_>>()).into();
            long.revision = history as i64;
            let mut short_after = short.clone();
            let mut long_after = long.clone();
            let node = NodeState {
                name: "next".into(),
                status: NodeStatus::Succeeded,
                output: serde_json::Map::from_iter([("ok".into(), json!(true))]).into(),
                ..NodeState::default()
            };
            short_after.nodes_mut().insert("next".into(), node.clone());
            long_after.nodes_mut().insert("next".into(), node);
            short_after.revision += 1;
            long_after.revision += 1;
            short_after.timeline_mut().push(TimelineEntry { node_id: "next".into(), ..TimelineEntry::default() });
            long_after.timeline_mut().push(TimelineEntry { node_id: "next".into(), ..TimelineEntry::default() });
            let short_delta = TransitionDelta::from_transition(&short, &short_after, "short", short.execution.clone(), None, None, None).unwrap();
            let long_delta = TransitionDelta::from_transition(&long, &long_after, "long", long.execution.clone(), None, None, None).unwrap();
            prop_assert_eq!(short_delta.timeline_append.len(), 1);
            prop_assert_eq!(long_delta.timeline_append.len(), 1);
            prop_assert!(long_delta.encoded_size().unwrap() <= short_delta.encoded_size().unwrap() + 16);
            short = short_after;
            let _ = short;
        }
    }
}
