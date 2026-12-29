use std::collections::BTreeSet;

use crate::contracts::ports::{NodeRuntime, RuntimePortSet};
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::{ExtensionStatePatches, VariablePatch};
use crate::domain::state::{ErrorAttribution, ExpressionFunctionMemoEntry, StateMutation};
use crate::domain::utils::JsonMap;

use crate::telemetry::Metrics;

use crate::contracts::platform::MonotonicInstant;
use serde_json::Value;

use crate::application::domain_expressions::WaitEventMatcher;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::OnRepeatLimit;
use crate::domain::node::WakeReason;
use crate::domain::node::{NodeDefinition, Operation, RunOutcome};
use crate::domain::state::{
    CancelPolicy, ControlFailure, ExecutionView, ExpirePolicy, Job, RejectPolicy,
};
use crate::domain::state::{
    ErrorEvent, STATE_LIFECYCLE_FAILED_NODE, STATE_LIFECYCLE_OUTCOME_STATUS,
    STATE_LIFECYCLE_TERMINAL_ERROR, TimelineEntry, WakePayload,
};
use crate::domain::workflow::{EventKind, NullComparisonMode};
use crate::engine::Arc;
use crate::engine::{CANCEL_ON_MARKER, CANCEL_ON_MATCH_MARKER, Engine};
use crate::execute::FunctionMemoResolver;
use crate::execute::retry::{AttemptResult, RetryInputs};

struct RepeatSuspendInput<'a> {
    node_context: &'a NodeContext,
    job: &'a Job,
    node: &'a NodeDefinition,
    payload: RunPayload,
    iteration: u32,
    interval_ms: u64,
    attempt: &'a AttemptResult,
}

struct WakeTransitionInput<'a> {
    materialize_context: &'a NodeContext,
    current: ExecutionView,
    job: &'a Job,
    output: JsonMap,
    run_err: Option<String>,
    error_code: ErrorCode,
    control_failures: Vec<ControlFailure>,
    human_task_event: Option<EventKind>,
    function_resolver: Option<Arc<FunctionMemoResolver>>,
    skip: bool,
    timed_out: bool,
}

type WakeCommitValue = (Option<Value>, Vec<(String, String)>, bool);

fn human_task_event_kind(reason: &WakeReason, output: &JsonMap) -> Option<EventKind> {
    if !matches!(reason, WakeReason::HumanTask) {
        return None;
    }
    match output.get("state").and_then(Value::as_str)? {
        "completed" | "succeeded" => Some(EventKind::HumanTaskCompleted),
        "rejected" => Some(EventKind::HumanTaskRejected),
        "expired" => Some(EventKind::HumanTaskExpired),
        "cancelled" => Some(EventKind::HumanTaskCancelled),
        _ => None,
    }
}

pub(super) fn normalize_timer_wake_reason(reason: WakeReason, payload: &WakePayload) -> WakeReason {
    let timer_expired = reason == WakeReason::Timer
        && (payload.event.get("eventTimeout").and_then(Value::as_bool) == Some(true)
            || payload.event.get("nodeTimeout").and_then(Value::as_bool) == Some(true));
    if timer_expired {
        WakeReason::Timeout
    } else {
        reason
    }
}

struct PostGateConfig {
    step: String,
    on_reject: RejectPolicy,
    on_expire: ExpirePolicy,
    on_cancel: CancelPolicy,
}

fn post_gate_config(node: &NodeDefinition) -> Option<PostGateConfig> {
    if node.operation != Operation::HumanTask
        || node.input.get("mode").and_then(Value::as_str) != Some("post")
    {
        return None;
    }
    let step = node
        .input
        .get("step")
        .and_then(Value::as_object)
        .and_then(|step| step.get("node_id"))
        .and_then(Value::as_str)?;
    let on_reject = match node
        .input
        .get("on_reject")
        .and_then(Value::as_str)
        .unwrap_or("compensate")
    {
        "skip" => RejectPolicy::Skip,
        _ => RejectPolicy::Compensate,
    };
    let on_expire = match node
        .input
        .get("onExpire")
        .and_then(Value::as_str)
        .unwrap_or("fail")
    {
        "continue" => ExpirePolicy::Continue,
        _ => ExpirePolicy::Fail,
    };
    let on_cancel = match node
        .input
        .get("onCancel")
        .and_then(Value::as_str)
        .unwrap_or("fail")
    {
        "continue" => CancelPolicy::Continue,
        _ => CancelPolicy::Fail,
    };
    Some(PostGateConfig {
        step: step.to_owned(),
        on_reject,
        on_expire,
        on_cancel,
    })
}

fn release_held_output(current: &mut ExecutionView, step: &str) -> Result<(), CoreError> {
    let node = current
        .nodes_mut()
        .get_mut(step)
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: format!("held post-gate step {step:?} is missing"),
        })?;
    let held = node
        .held_output
        .take()
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: format!("post-gate step {step:?} has no held result"),
        })?;
    node.output = held.into();
    Ok(())
}

mod hook_run;
mod wake_finalize;

#[cfg(test)]
mod tests;

pub(crate) fn lifecycle_outcome_value(
    view: &ExecutionView,
    now: chrono::DateTime<chrono::Utc>,
) -> Value {
    let status = view
        .state
        .get(STATE_LIFECYCLE_OUTCOME_STATUS)
        .and_then(Value::as_str)
        .unwrap_or_else(|| view.status.as_str());
    let failed_node = view
        .state
        .get(STATE_LIFECYCLE_FAILED_NODE)
        .cloned()
        .unwrap_or(Value::Null);
    let error = view
        .state
        .get(STATE_LIFECYCLE_TERMINAL_ERROR)
        .cloned()
        .or_else(|| view.termination_error.clone().map(Value::String))
        .unwrap_or(Value::Null);
    let duration_ms = view
        .started_at
        .map(|started| (now - started).num_milliseconds().max(0))
        .unwrap_or_default();
    let output = view
        .definition
        .workflow
        .response_node
        .as_ref()
        .and_then(|node_id| view.nodes.get(node_id))
        .map(|node| Value::Object(node.output.as_ref().clone()))
        .unwrap_or(Value::Null);
    serde_json::json!({
        "status": status,
        "failed_node": failed_node,
        "error": error,
        "duration_ms": duration_ms,
        "output": output,
    })
}

struct RunPayload {
    output: JsonMap,
    variables: VariablePatch,
    extension_state: ExtensionStatePatches,
    expression_function_results: Vec<ExpressionFunctionMemoEntry>,
    state_mutation: Option<StateMutation>,
}

struct RunAttempt<'a> {
    run_err: Option<&'a str>,
    attempt: AttemptResult,
    expression_function_results: Vec<ExpressionFunctionMemoEntry>,
}

struct RunJob<'a> {
    context: &'a NodeContext,
    job: &'a Job,
}

pub(crate) fn retry_inputs_for(
    claimed: &ExecutionView,
    node: &NodeDefinition,
    durable: bool,
) -> RetryInputs {
    let state = claimed.nodes.get(&node.id);
    RetryInputs {
        event: Some(Arc::clone(&claimed.event)),
        strict_null_comparisons: claimed.definition.workflow.null_comparison_mode
            == Some(NullComparisonMode::Strict),
        node_id: node.id.clone(),
        durable,
        initial_attempt: state.map_or(0, |item| item.attempts),
        initial_history: state.map_or_else(Vec::new, |item| item.attempt_history.clone()),
        retry_deadline_at: state.and_then(|item| item.retry_deadline_at),
        breakpoint: node.breakpoint.as_ref().map(|item| item.on),
    }
}

fn run_outcome_parts(outcome: RunOutcome) -> RunPayload {
    match outcome {
        RunOutcome::Complete(output) => RunPayload {
            output: output.values,
            variables: output.variables,
            extension_state: output.extension_state,
            expression_function_results: Vec::new(),
            state_mutation: None,
        },
        RunOutcome::CompleteWithState {
            output,
            state_mutation,
        } => RunPayload {
            output: output.values,
            variables: output.variables,
            extension_state: output.extension_state,
            expression_function_results: Vec::new(),
            state_mutation: Some(state_mutation),
        },
        RunOutcome::ContinueAsNew(_) => {
            unreachable!("continue_as_new is handled before the ordinary completion transition")
        }
        RunOutcome::Suspend(_) | RunOutcome::SuspendWithExtensionState { .. } => RunPayload {
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            expression_function_results: Vec::new(),
            state_mutation: None,
        },
        RunOutcome::Control(_) => {
            unreachable!("control outcomes are handled before ordinary completion")
        }
    }
}

fn repeat_limit_failure_behavior(on_limit: OnRepeatLimit) -> FailureBehavior {
    match on_limit {
        OnRepeatLimit::Fail => FailureBehavior::Fail,
        OnRepeatLimit::Pause => FailureBehavior::Pause {
            reason: "repeat limit exhausted".into(),
        },
        OnRepeatLimit::Complete => unreachable!(),
    }
}

/// Returns whether a wait ended because nothing answered it in time.
///
/// The operations listed here report that outcome as their output. For the others it is an error.
fn wait_timed_out(operation: &Operation, reason: &WakeReason, payload: &WakePayload) -> bool {
    let human_task_expired = *operation == Operation::HumanTask
        && *reason == WakeReason::HumanTask
        && payload.event.get("state").and_then(Value::as_str) == Some("expired");
    human_task_expired
        || (*reason == WakeReason::Timeout
            && matches!(
                operation,
                Operation::WaitEvent
                    | Operation::WaitCallback
                    | Operation::HumanTask
                    | Operation::Promise
            ))
}

/// Returns the output and the error of the node or step that a wake completes.
pub(crate) fn wake_result(
    operation: &Operation,
    reason: &WakeReason,
    payload: &WakePayload,
) -> (JsonMap, Option<String>) {
    if *operation == Operation::WaitCallback && *reason == WakeReason::Promise {
        let output = payload
            .promise_value
            .iter()
            .map(|value| ("payload".into(), value.clone()))
            .collect();
        return (output, wake_error(reason, payload));
    }
    if !wait_timed_out(operation, reason, payload) {
        return (wake_output(reason, payload), wake_error(reason, payload));
    }
    if *operation == Operation::WaitEvent {
        return (
            JsonMap::from_iter([
                ("matched".into(), Value::Bool(false)),
                ("reason".into(), Value::String("timeout".into())),
                ("timedOut".into(), Value::Bool(true)),
            ]),
            None,
        );
    }
    let mut output = wake_output(reason, payload);
    output.insert("timedOut".into(), Value::Bool(true));
    (output, None)
}

fn wake_output(reason: &WakeReason, payload: &WakePayload) -> JsonMap {
    if let Some(control_output) = payload.control_output.clone() {
        return control_output;
    }
    match reason {
        WakeReason::Timer => {
            let mut values = JsonMap::new();
            values.insert("woken".into(), Value::Bool(true));
            values.insert("reason".into(), Value::String("timer".into()));
            values
        }
        WakeReason::Event => {
            let mut values = JsonMap::new();
            values.insert("matched".into(), Value::Bool(true));
            values.insert("reason".into(), Value::String("event".into()));
            values.insert("event".into(), Value::Object(payload.event.clone()));
            if let Some(name) = payload.event_name.clone() {
                values.insert("eventName".into(), Value::String(name));
            }
            if let Some(digest) = payload.correlation_digest.clone() {
                values.insert("correlationDigest".into(), Value::String(digest));
            }
            values
        }
        WakeReason::Promise => {
            let mut values = JsonMap::new();
            values.insert("matched".into(), Value::Bool(true));
            values.insert("reason".into(), Value::String("promise".into()));
            if let Some(value) = payload.promise_value.clone() {
                values.insert("value".into(), value);
            }
            values
        }
        WakeReason::Repeat => unreachable!("repeat wakes are requeued above"),
        WakeReason::Timeout => JsonMap::new(),
        WakeReason::Lock => JsonMap::new(),
        WakeReason::HumanTask => {
            let mut values = payload.event.clone();
            values.insert("reason".into(), Value::String("human_task".into()));
            values
        }
    }
}

fn wake_error(reason: &WakeReason, payload: &WakePayload) -> Option<String> {
    if let Some(error) = payload.control_error.clone() {
        return Some(error);
    }
    match reason {
        WakeReason::Timeout
            if payload.event.get("nodeTimeout").and_then(Value::as_bool) == Some(true) =>
        {
            Some("node timed out".to_string())
        }
        WakeReason::Timeout => Some("wait timed out".to_string()),
        WakeReason::Lock => None,
        WakeReason::Promise => payload
            .promise_error
            .as_ref()
            .and_then(Value::as_object)
            .and_then(|error| error.get("message"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        _ => None,
    }
}

fn append_control_failures(
    snapshot: &mut ExecutionView,
    failures: &[ControlFailure],
    at: chrono::DateTime<chrono::Utc>,
) {
    for failure in failures {
        snapshot.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeFinished,
            node_id: failure.node_id.clone(),
            at,
            error_message: failure.failure.message.clone(),
            failure: Some(failure.failure.clone()),
            error: Some(ErrorEvent::from_failure(&failure.failure, 1)),
            attribution: Some(failure.attribution.clone()),
            ..TimelineEntry::default()
        });
    }
}

fn append_wake_failure(
    snapshot: &mut ExecutionView,
    job: &Job,
    error_message: Option<&str>,
    error_code: ErrorCode,
    at: chrono::DateTime<chrono::Utc>,
) {
    let Some(error_message) = error_message.filter(|message| !message.is_empty()) else {
        return;
    };
    let failure = NodeFailure::new(error_code, error_message, FailureBehavior::Fail);
    let attribution = ErrorAttribution::from_failure(
        &format!(
            "wake:{}:{}:{}",
            snapshot.execution.execution_id, job.node.id, snapshot.revision
        ),
        &job.node.operation.to_string(),
        &job.node.id,
        &failure,
        snapshot
            .timeline
            .iter()
            .rev()
            .find_map(|entry| entry.attribution.as_ref().map(|item| item.id.clone())),
    );
    let updated = snapshot.timeline_mut().update_last(
        |entry| entry.kind == EventKind::NodeFinished && entry.node_id == job.node.id.as_ref(),
        |entry| {
            error_message.clone_into(&mut entry.error_message);
            entry.failure = Some(failure.clone());
            entry.error = Some(ErrorEvent::from_failure(&failure, 1));
            entry.attribution = Some(attribution.clone());
        },
    );
    if !updated {
        snapshot.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeFinished,
            node_id: job.node.id.to_string(),
            at,
            error_message: error_message.to_owned(),
            failure: Some(failure.clone()),
            error: Some(ErrorEvent::from_failure(&failure, 1)),
            attribution: Some(attribution),
            ..TimelineEntry::default()
        });
    }
}

pub(crate) fn event_wake_matches(job: &Job, payload: &WakePayload) -> Result<bool, CoreError> {
    if job.node.operation != Operation::WaitEvent
        && job
            .node
            .input
            .get(CANCEL_ON_MARKER)
            .and_then(Value::as_bool)
            != Some(true)
    {
        return Ok(true);
    }
    let match_expression = if job.node.operation == Operation::WaitEvent {
        job.node.input.get("match").and_then(Value::as_object)
    } else {
        job.node
            .input
            .get(CANCEL_ON_MATCH_MARKER)
            .and_then(Value::as_object)
    };
    Ok(WaitEventMatcher::matches(match_expression, &payload.event).unwrap_or(false))
}

struct PrepareStage(MonotonicInstant);

impl PrepareStage {
    fn start() -> Self {
        Self(MonotonicInstant::now())
    }
}

impl Drop for PrepareStage {
    fn drop(&mut self) {
        Metrics::prepare_observed(self.0.elapsed());
    }
}

struct FinishStage(MonotonicInstant);

impl FinishStage {
    fn start() -> Self {
        Self(MonotonicInstant::now())
    }
}

impl Drop for FinishStage {
    fn drop(&mut self) {
        Metrics::finish_observed(self.0.elapsed());
    }
}

struct JobHandlingStage(MonotonicInstant);

impl JobHandlingStage {
    fn start() -> Self {
        Self(MonotonicInstant::now())
    }
}

impl Drop for JobHandlingStage {
    fn drop(&mut self) {
        Metrics::job_handling_observed(self.0.elapsed());
    }
}

mod hook_wake;
mod persist;
mod retry;
mod run;
pub(crate) use run::serialized_json_size;
mod wake;

impl Engine {
    fn required_ports_error(
        &self,
        node: &NodeDefinition,
        runtime: &NodeRuntime,
    ) -> Result<Option<CoreError>, CoreError> {
        if node.is_remote() {
            return Ok(None);
        }
        let kind = RuntimePortSet::effective_kind(node);
        let required = self.registry.required_port_set(kind.as_ref())?;
        if required.is_empty() {
            return Ok(None);
        }
        let missing: Vec<_> = required
            .iter()
            .filter(|port| !runtime.ports.has_port(port))
            .collect();
        let modules: BTreeSet<_> = missing
            .iter()
            .filter_map(|port| port.durability_module())
            .collect();
        let hint = if modules.is_empty() {
            "install an adapter for it".to_owned()
        } else {
            format!(
                "use PostgreSQL durability with these modules: {}",
                Vec::from_iter(modules).join(", ")
            )
        };
        Ok(
            (!missing.is_empty()).then(|| CoreError::AdapterNotConfigured {
                adapter: format!(
                    "operator \"{kind}\" needs {}, which this Host does not provide; {hint}",
                    missing
                        .iter()
                        .map(|port| port.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            }),
        )
    }
}
