use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::io;

use crate::domain::context::ExecutionRef;
use crate::domain::error::{ErrorCode, ErrorPhase};
use crate::domain::state::STATE_HISTORY_LIMIT_WARNING;
use crate::domain::state::{AttemptRecord, ExecutionView, NodeCacheRecord, TimelineEntry};
use crate::domain::workflow::{
    AttemptStatus, EventKind, NodeStatus, SkipReason, SuspensionCause, TraceCaptureSelection,
    WorkflowStatus,
};

const NODE_OUTPUTS_TRACE_BUDGET_BYTES: usize = 256 * 1024;

struct JsonByteCounter {
    limit: usize,
    bytes: usize,
}

impl io::Write for JsonByteCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(total) = self.bytes.checked_add(bytes.len()) else {
            return Err(io::Error::other("JSON byte count overflow"));
        };
        if total > self.limit {
            return Err(io::Error::other("JSON output exceeds trace budget"));
        }
        self.bytes = total;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionTrace {
    pub execution: ExecutionRef,
    pub workflow_id: String,
    pub workflow_version: String,
    pub status: WorkflowStatus,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub total_duration_ms: Option<f64>,
    pub paused_duration_ms: f64,
    pub nodes: Vec<NodeTrace>,
    pub edges: Vec<EdgeTraversal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_outputs_status: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub history_limit_warning: bool,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde skip_serializing_if callbacks require a reference"
)]
fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeTrace {
    pub node_id: String,
    pub status: String,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub elapsed_duration_ms: Option<f64>,
    pub queue_duration_ms: f64,
    pub execution_duration_ms: f64,
    pub retry_delay_ms: f64,
    pub blocked_duration_ms: f64,
    pub attempts: Vec<NodeAttemptTrace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outputs: Option<serde_json::Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_capture_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<SkipReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compensated_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compensates: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<SuspensionCause>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeAttemptTrace {
    pub attempt: i32,
    pub status: String,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: DateTime<Utc>,
    pub queue_duration_ms: Option<f64>,
    pub execution_duration_ms: Option<f64>,
    pub retry_delay_ms: Option<f64>,
    pub blocked_duration_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<ErrorCode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_phase: Option<ErrorPhase>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_decision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_capture_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<NodeCacheRecord>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EdgeTraversal {
    pub edge_index: usize,
    pub from_node: String,
    pub to_node: String,
    pub on: String,
    pub at: DateTime<Utc>,
}

impl ExecutionTrace {
    pub fn requires_output_capture(view: &ExecutionView) -> bool {
        view.metadata.include_node_outputs
            || view
                .definition
                .workflow
                .trace
                .as_ref()
                .and_then(|trace| trace.capture.as_ref())
                .is_some_and(|capture| capture.outputs != TraceCaptureSelection::None)
            || view.definition.nodes.iter().any(|node| {
                node.trace
                    .as_ref()
                    .is_some_and(|trace| trace.output.is_some())
            })
    }

    pub fn from_view(view: &ExecutionView) -> Self {
        Self::from_view_internal(view, None)
    }

    pub fn from_view_with_output_capture(
        view: &ExecutionView,
        mut redact_output: impl FnMut(&Value) -> Value,
    ) -> Self {
        Self::from_view_internal(view, Some(&mut redact_output))
    }

    fn from_view_internal(
        view: &ExecutionView,
        mut redact_output: Option<&mut dyn FnMut(&Value) -> Value>,
    ) -> Self {
        let started_at = view
            .timeline
            .iter()
            .find(|entry| entry.kind == EventKind::WorkflowStarted)
            .map(|entry| entry.at);
        let finished_at = view
            .timeline
            .iter()
            .rev()
            .find(|entry| is_execution_terminal(entry.kind))
            .map(|entry| entry.at);
        let mut paused_duration_ms = 0.0;
        let mut paused_at = None;
        let mut nodes = BTreeMap::<String, NodeTrace>::new();
        let mut node_starts = BTreeMap::<String, VecDeque<DateTime<Utc>>>::new();
        let mut edges = Vec::new();

        for entry in view.timeline.iter() {
            match entry.kind {
                EventKind::WorkflowPaused | EventKind::ExecutionPaused => {
                    paused_at = Some(entry.at);
                }
                EventKind::WorkflowResumed => {
                    if let Some(start) = paused_at.take() {
                        paused_duration_ms += elapsed_ms(start, entry.at).unwrap_or_default();
                    }
                }
                EventKind::NodeStarted => {
                    node_starts
                        .entry(entry.node_id.clone())
                        .or_default()
                        .push_back(entry.at);
                    let node = nodes
                        .entry(entry.node_id.clone())
                        .or_insert_with(|| NodeTrace::new(entry.node_id.clone()));
                    node.started_at.get_or_insert(entry.at);
                    edges.extend(edges_for_start(entry));
                }
                EventKind::NodeFinished
                | EventKind::NodeSkipped
                | EventKind::NodeCompensating
                | EventKind::NodeCompensated => {
                    let node = nodes
                        .entry(entry.node_id.clone())
                        .or_insert_with(|| NodeTrace::new(entry.node_id.clone()));
                    node.status = if entry.kind == EventKind::NodeCompensated {
                        "compensated".into()
                    } else if entry.kind == EventKind::NodeCompensating {
                        "compensating".into()
                    } else if entry.terminal_status.is_empty() {
                        if entry.kind == EventKind::NodeSkipped {
                            "skipped".into()
                        } else {
                            node.status.clone()
                        }
                    } else {
                        entry.terminal_status.clone()
                    };
                    node.finished_at = Some(entry.at);
                    if let Some(start) = node_starts
                        .entry(entry.node_id.clone())
                        .or_default()
                        .pop_front()
                    {
                        node.started_at.get_or_insert(start);
                        node.elapsed_duration_ms = elapsed_ms(start, entry.at);
                    }
                }
                _ => {}
            }
        }
        if let Some(start) = paused_at
            && let Some(end) = finished_at
        {
            paused_duration_ms += elapsed_ms(start, end).unwrap_or_default();
        }

        for (node_id, state) in view.nodes.iter() {
            let node = nodes
                .entry(node_id.clone())
                .or_insert_with(|| NodeTrace::new(node_id.clone()));
            if node.status == "unknown" {
                node.status = state.status.to_string();
            }
            node.skip_reason.clone_from(&state.skip_reason);
            if state.status == NodeStatus::Waiting {
                node.waiting_on = view
                    .timeline
                    .iter()
                    .rev()
                    .find(|entry| {
                        entry.node_id == *node_id
                            && entry.kind == EventKind::ExecutionSuspended
                            && entry.cause.is_some()
                    })
                    .and_then(|entry| entry.cause.clone());
            }
            let mut prior: Option<&AttemptRecord> = None;
            for (index, attempt) in state.attempt_history.iter().enumerate() {
                let queue_duration_ms = if index == 0 {
                    node.started_at
                        .zip(attempt.started_at)
                        .and_then(|(start, actual)| elapsed_ms(start, actual))
                } else {
                    None
                };
                let transition_ms = prior.and_then(|record| {
                    attempt
                        .started_at
                        .and_then(|start| elapsed_ms(record.at, start))
                });
                let retry_delay_ms = prior
                    .filter(|record| record.status == AttemptStatus::Retrying)
                    .and(transition_ms);
                let blocked_duration_ms = prior
                    .filter(|record| record.status == AttemptStatus::Suspended)
                    .and(transition_ms);

                node.queue_duration_ms += queue_duration_ms.unwrap_or_default();
                node.execution_duration_ms += attempt.execution_duration_ms.unwrap_or_default();
                node.retry_delay_ms += retry_delay_ms.unwrap_or_default();
                node.blocked_duration_ms += blocked_duration_ms.unwrap_or_default();
                let error_entry = view.timeline.iter().rev().find(|entry| {
                    entry.node_id == *node_id
                        && entry
                            .error
                            .as_ref()
                            .is_some_and(|error| error.attempt == attempt.attempt)
                });
                let error_event = error_entry.and_then(|entry| entry.error.as_ref());
                let attribution = error_entry.and_then(|entry| entry.attribution.as_ref());
                let error_code = attempt
                    .failure
                    .as_ref()
                    .map(|failure| failure.code)
                    .or_else(|| error_event.map(|error| error.code));
                let retry_decision = if state.status == NodeStatus::Cancelled {
                    Some("cancelled")
                } else {
                    match attempt.status {
                        AttemptStatus::Retrying => Some("retry"),
                        AttemptStatus::Failed if attempt.attempt >= state.max_attempts => {
                            Some("exhausted")
                        }
                        AttemptStatus::Failed => Some("non_retryable"),
                        AttemptStatus::Succeeded | AttemptStatus::Suspended => None,
                    }
                };
                node.attempts.push(NodeAttemptTrace {
                    attempt: attempt.attempt,
                    status: attempt.status.to_string(),
                    started_at: attempt.started_at,
                    finished_at: attempt.at,
                    queue_duration_ms,
                    execution_duration_ms: attempt.execution_duration_ms,
                    retry_delay_ms,
                    blocked_duration_ms,
                    error_code,
                    error_phase: error_event
                        .map(|error| error.phase)
                        .or_else(|| attribution.map(|value| value.phase)),
                    retryable: attribution
                        .map(|value| value.retryable)
                        .or_else(|| error_code.map(ErrorCode::is_retryable)),
                    error_id: attribution.map(|value| value.id.clone()),
                    retry_decision: retry_decision.map(str::to_owned),
                    input: attempt.input.clone(),
                    input_capture_status: attempt.input_capture_status.clone(),
                    cache: attempt.cache.clone(),
                });
                prior = Some(attempt);
            }
        }

        for definition in &view.definition.nodes {
            let Some(compensator) = definition.compensate_with() else {
                continue;
            };
            if view
                .nodes
                .get(&definition.id)
                .is_some_and(|state| state.status == NodeStatus::Compensated)
            {
                if let Some(node) = nodes.get_mut(&definition.id) {
                    node.compensated_by = Some(compensator.to_owned());
                }
                if let Some(node) = nodes.get_mut(compensator) {
                    node.compensates = Some(definition.id.clone());
                }
            }
        }

        let mut nodes = nodes.into_values().collect::<Vec<_>>();
        nodes.sort_by(|left, right| left.node_id.cmp(&right.node_id));
        let node_outputs_status = if let Some(redact_output) = redact_output.as_mut() {
            let has_policy_capture = view
                .definition
                .workflow
                .trace
                .as_ref()
                .is_some_and(|trace| trace.capture.is_some())
                || view
                    .definition
                    .nodes
                    .iter()
                    .any(|node| node.trace.is_some());
            if has_policy_capture {
                capture_policy_outputs(view, &mut nodes, redact_output)
            } else {
                let mut budget_remaining = view
                    .metadata
                    .trace_capture_budget_bytes
                    .unwrap_or(NODE_OUTPUTS_TRACE_BUDGET_BYTES);
                for node in &nodes {
                    for attempt in &node.attempts {
                        if let Some(input) = attempt.input.as_ref() {
                            let mut byte_counter = JsonByteCounter {
                                limit: budget_remaining,
                                bytes: 0,
                            };
                            if serde_json::to_writer(&mut byte_counter, input).is_ok() {
                                budget_remaining -= byte_counter.bytes;
                            } else {
                                budget_remaining = 0;
                            }
                        }
                    }
                }
                let mut budget_exceeded = false;
                for node in &mut nodes {
                    let Some(state) = view.nodes.get(&node.node_id) else {
                        node.output_capture_status = Some("unavailable".into());
                        continue;
                    };
                    if state.status != NodeStatus::Succeeded {
                        node.output_capture_status = Some("unavailable".into());
                        continue;
                    }
                    if view
                        .metadata
                        .capture_outputs_since
                        .is_some_and(|started| state.finished_at < started)
                    {
                        node.output_capture_status = Some("omitted_policy".into());
                        continue;
                    }
                    if budget_exceeded {
                        node.output_capture_status = Some("omitted_budget".into());
                        continue;
                    }
                    let redacted = redact_output(&Value::Object(state.output.as_ref().clone()));
                    let Value::Object(output) = redacted else {
                        node.output_capture_status = Some("unavailable".into());
                        continue;
                    };
                    let mut byte_counter = JsonByteCounter {
                        limit: budget_remaining,
                        bytes: 0,
                    };
                    if serde_json::to_writer(&mut byte_counter, &output).is_ok() {
                        budget_remaining -= byte_counter.bytes;
                        node.outputs = Some(output);
                        node.output_capture_status = Some("included".into());
                    } else {
                        budget_exceeded = true;
                        node.output_capture_status = Some("omitted_budget".into());
                    }
                }
                Some(if budget_exceeded {
                    "budget_exceeded".into()
                } else {
                    "complete".into()
                })
            }
        } else {
            None
        };
        Self {
            execution: view.execution.clone(),
            workflow_id: view.metadata.workflow_id.clone(),
            workflow_version: view.metadata.version.clone(),
            status: view.status,
            started_at,
            finished_at,
            total_duration_ms: started_at
                .zip(finished_at)
                .and_then(|(start, end)| elapsed_ms(start, end)),
            paused_duration_ms,
            nodes,
            edges,
            trace_id: None,
            node_outputs_status,
            history_limit_warning: view
                .state
                .get(STATE_HISTORY_LIMIT_WARNING)
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }
    }
}

struct CaptureCandidate {
    priority: u8,
    node_index: usize,
    node_id: String,
    attempt_index: Option<usize>,
    byte_size: usize,
}

fn capture_policy_outputs(
    view: &ExecutionView,
    nodes: &mut [NodeTrace],
    redact_output: &mut dyn FnMut(&Value) -> Value,
) -> Option<String> {
    let mut candidates = Vec::new();
    let workflow_capture = view
        .definition
        .workflow
        .trace
        .as_ref()
        .and_then(|trace| trace.capture.as_ref());

    for (node_index, node) in nodes.iter_mut().enumerate() {
        let Some(state) = view.nodes.get(&node.node_id) else {
            node.output_capture_status = Some("unavailable".into());
            continue;
        };
        let definition = view
            .definition
            .nodes
            .iter()
            .find(|definition| definition.id == node.node_id);
        let node_policy = definition.and_then(|definition| {
            definition
                .trace
                .as_ref()
                .and_then(|trace| trace.output.as_ref())
        });
        let node_disabled = node_policy.is_some_and(|policy| policy.enabled == Some(false));
        let selection =
            workflow_capture.map_or(TraceCaptureSelection::None, |capture| capture.outputs);
        let workflow_policy_requests = match selection {
            TraceCaptureSelection::None => false,
            TraceCaptureSelection::Declared => node_policy.is_some() && !node_disabled,
            TraceCaptureSelection::All => !node_disabled,
        };
        let node_policy_requests = node_policy.is_some() && !node_disabled;
        if state.status != NodeStatus::Succeeded
            && !(state.status == NodeStatus::Compensated
                && (workflow_policy_requests || node_policy_requests))
        {
            node.output_capture_status = Some("unavailable".into());
            continue;
        }
        let include_requested = view.metadata.include_node_outputs
            && view
                .metadata
                .capture_outputs_since
                .is_none_or(|started| state.finished_at >= started);
        if !workflow_policy_requests && !node_policy_requests && !include_requested {
            node.output_capture_status = Some("omitted_policy".into());
            continue;
        }

        let redacted = redact_output(&Value::Object(state.output.as_ref().clone()));
        let projected = node_policy.map_or(redacted.clone(), |policy| {
            policy.mask_and_project(&redacted)
        });
        let Value::Object(output) = projected else {
            node.output_capture_status = Some("unavailable".into());
            continue;
        };
        let byte_size = serialized_size(&output);
        let projected_by_policy =
            workflow_policy_requests || node_policy_requests || node_policy.is_some();
        node.output_capture_status = Some(if projected_by_policy {
            "projected".into()
        } else {
            "included".into()
        });
        node.outputs = Some(output);
        let priority = if node_policy.is_some() && !node_disabled {
            0
        } else if selection == TraceCaptureSelection::All && !node_disabled {
            1
        } else {
            2
        };
        candidates.push(CaptureCandidate {
            priority,
            node_index,
            node_id: node.node_id.clone(),
            attempt_index: None,
            byte_size,
        });
    }

    for (node_index, node) in nodes.iter().enumerate() {
        let definition = view
            .definition
            .nodes
            .iter()
            .find(|definition| definition.id == node.node_id);
        let node_input_policy = definition.and_then(|definition| {
            definition
                .trace
                .as_ref()
                .and_then(|trace| trace.input.as_ref())
        });
        let node_input_enabled =
            node_input_policy.is_some_and(|policy| policy.enabled != Some(false));
        let priority = if node_input_enabled {
            0
        } else if workflow_capture
            .is_some_and(|capture| capture.inputs == TraceCaptureSelection::All)
        {
            1
        } else {
            2
        };
        for (attempt_index, attempt) in node.attempts.iter().enumerate() {
            if !matches!(
                attempt.input_capture_status.as_deref(),
                Some("captured" | "projected")
            ) {
                continue;
            }
            let Some(input) = attempt.input.as_ref() else {
                continue;
            };
            candidates.push(CaptureCandidate {
                priority,
                node_index,
                node_id: node.node_id.clone(),
                attempt_index: Some(attempt_index),
                byte_size: serialized_size(input),
            });
        }
    }

    candidates.sort_by(|left, right| {
        left.priority
            .cmp(&right.priority)
            .then_with(|| left.node_id.cmp(&right.node_id))
            .then_with(|| left.attempt_index.cmp(&right.attempt_index))
    });
    let mut remaining = view
        .metadata
        .trace_capture_budget_bytes
        .unwrap_or(NODE_OUTPUTS_TRACE_BUDGET_BYTES);
    let mut budget_exceeded = false;
    for candidate in candidates {
        if candidate.byte_size <= remaining {
            remaining -= candidate.byte_size;
            continue;
        }
        budget_exceeded = true;
        let node = &mut nodes[candidate.node_index];
        if let Some(attempt_index) = candidate.attempt_index {
            let attempt = &mut node.attempts[attempt_index];
            attempt.input = None;
            attempt.input_capture_status = Some("omitted_budget".into());
        } else {
            node.outputs = None;
            node.output_capture_status = Some("omitted_budget".into());
        }
    }
    Some(if budget_exceeded {
        "budget_exceeded".into()
    } else {
        "complete".into()
    })
}

fn serialized_size(value: &impl Serialize) -> usize {
    let mut counter = JsonByteCounter {
        limit: usize::MAX,
        bytes: 0,
    };
    if serde_json::to_writer(&mut counter, value).is_ok() {
        counter.bytes
    } else {
        usize::MAX
    }
}

impl NodeTrace {
    fn new(node_id: String) -> Self {
        Self {
            node_id,
            status: "unknown".into(),
            started_at: None,
            finished_at: None,
            elapsed_duration_ms: None,
            queue_duration_ms: 0.0,
            execution_duration_ms: 0.0,
            retry_delay_ms: 0.0,
            blocked_duration_ms: 0.0,
            attempts: Vec::new(),
            outputs: None,
            output_capture_status: None,
            skip_reason: None,
            compensated_by: None,
            compensates: None,
            waiting_on: None,
        }
    }
}

fn elapsed_ms(start: DateTime<Utc>, end: DateTime<Utc>) -> Option<f64> {
    end.signed_duration_since(start)
        .to_std()
        .ok()
        .map(|duration| duration.as_secs_f64() * 1000.0)
}

fn is_execution_terminal(kind: EventKind) -> bool {
    matches!(
        kind,
        EventKind::WorkflowFinished
            | EventKind::ExecutionCancelled
            | EventKind::ExecutionTerminated
            | EventKind::ExecutionPaused
    )
}

fn edges_for_start(entry: &TimelineEntry) -> Vec<EdgeTraversal> {
    let leaves = entry
        .matched_trigger
        .get("leaves")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    leaves
        .filter_map(|leaf| {
            let object = leaf.as_object()?;
            let event = object.get("event")?.as_str()?;
            let event = event.strip_prefix("node.")?;
            let (from_node, on) = event.rsplit_once('.')?;
            let id = object.get("id")?.as_str()?;
            let edge_index = id
                .strip_prefix("trigger:edge:")?
                .split(':')
                .next()?
                .parse()
                .ok()?;
            Some(EdgeTraversal {
                edge_index,
                from_node: from_node.into(),
                to_node: entry.node_id.clone(),
                on: on.into(),
                at: entry.at,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{NODE_OUTPUTS_TRACE_BUDGET_BYTES, edges_for_start};
    use crate::domain::context::ExecutionContext;
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::state::ExecutionTrace;
    use crate::domain::state::{ExecutionView, TimelineEntry};
    use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, STATE_HISTORY_LIMIT_WARNING,
    };
    use crate::domain::workflow::{
        EventKind, NodeTracePolicy, SkipReason, SuspensionCause, TraceCaptureSelection,
        TraceValuePolicy, Workflow, WorkflowDocument, WorkflowTraceCapture, WorkflowTracePolicy,
    };
    use chrono::{DateTime, Utc};
    use serde::Deserialize;
    use serde_json::{Value, json};
    use std::sync::Arc;

    fn view_with_nodes(nodes: &Value) -> ExecutionView {
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "exec-1", "runId": "run-0"},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(
                FeatureDecisionSnapshot::empty()
            ).expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext {
                workflow_id: "workflow".into(),
                version: "1.0.0".into(),
                ..ExecutionContext::default()
            }).expect("execution metadata"),
            "state": {},
            "status": "succeeded",
            "revision": 1,
            "pending_invocations": {},
            "nodes": nodes
        }))
        .expect("execution view")
    }

    fn successful_node(output: &Value) -> Value {
        json!({
            "name": "test",
            "status": "succeeded",
            "output": output,
            "error": "",
            "attempts": 1,
            "started_at": "2026-09-23T12:00:00Z",
            "finished_at": "2026-09-23T12:00:01Z"
        })
    }

    #[test]
    fn records_only_the_satisfied_edge_leaves_for_a_scheduled_node() {
        // Arrange
        let entry = TimelineEntry {
            node_id: "map".into(),
            at: DateTime::parse_from_rfc3339("2026-09-23T12:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            matched_trigger: serde_json::from_value(json!({
                "leaves": [{
                    "id": "trigger:edge:2:from:to",
                    "event": "node.fetch.succeeded"
                }]
            }))
            .unwrap(),
            ..TimelineEntry::default()
        };

        // Act
        let edges = edges_for_start(&entry);

        // Assert
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].edge_index, 2);
        assert_eq!(edges[0].from_node, "fetch");
        assert_eq!(edges[0].to_node, "map");
        assert_eq!(edges[0].on, "succeeded");
    }

    #[test]
    fn output_capture_is_opt_in_and_redacts_final_node_output() {
        // Arrange
        let mut finished = successful_node(&json!({"secret": "private", "value": 7}));
        finished["held_output"] = json!({"held": "must not appear"});
        let view = view_with_nodes(&json!({
            "finished": finished,
            "failed": {
                "name": "test",
                "status": "failed",
                "output": {"internal": "must not appear"},
                "error": "private failure",
                "attempts": 1,
                "started_at": "2026-09-23T12:00:00Z",
                "finished_at": "2026-09-23T12:00:01Z"
            }
        }));

        // Act
        let default_trace = ExecutionTrace::from_view(&view);
        let captured_trace = ExecutionTrace::from_view_with_output_capture(&view, |value| {
            let mut output = value.as_object().cloned().expect("output object");
            output.remove("secret");
            Value::Object(output)
        });
        let default_json = serde_json::to_value(default_trace).expect("default trace JSON");

        // Assert
        assert!(default_json.get("nodeOutputsStatus").is_none());
        assert!(default_json["nodes"][0].get("outputs").is_none());
        assert_eq!(
            captured_trace.node_outputs_status.as_deref(),
            Some("complete")
        );
        assert_eq!(captured_trace.nodes[0].node_id, "failed");
        assert_eq!(
            captured_trace.nodes[0].output_capture_status.as_deref(),
            Some("unavailable")
        );
        assert_eq!(captured_trace.nodes[1].node_id, "finished");
        assert_eq!(
            captured_trace.nodes[1].output_capture_status.as_deref(),
            Some("included")
        );
        assert_eq!(
            captured_trace.nodes[1].outputs,
            Some(json!({"value": 7}).as_object().unwrap().clone())
        );
        assert_eq!(view.nodes["finished"].output["secret"], "private");
        assert!(
            !serde_json::to_string(&captured_trace)
                .expect("captured trace JSON")
                .contains("must not appear")
        );
    }

    #[test]
    fn trace_projects_skip_reasons_and_active_suspension_causes() {
        // Arrange
        let wake_at = DateTime::parse_from_rfc3339("2026-09-23T12:00:05Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut view = view_with_nodes(&json!({
            "waiting": {
                "name": "wait",
                "status": "waiting",
                "output": {},
                "error": "",
                "attempts": 1,
                "started_at": "2026-09-23T12:00:00Z",
                "finished_at": "1970-01-01T00:00:00Z"
            },
            "skipped": {
                "name": "never-ran",
                "status": "skipped",
                "output": {},
                "error": "",
                "attempts": 0,
                "skipReason": {"kind": "unreachable"},
                "started_at": "1970-01-01T00:00:00Z",
                "finished_at": "2026-09-23T12:00:01Z"
            }
        }));
        view.timeline = Arc::new(
            vec![TimelineEntry {
                kind: EventKind::ExecutionSuspended,
                node_id: "waiting".into(),
                cause: Some(SuspensionCause::Timer { wake_at }),
                ..TimelineEntry::default()
            }]
            .into(),
        );

        // Act
        let trace = ExecutionTrace::from_view(&view);

        // Assert
        let skipped = trace
            .nodes
            .iter()
            .find(|node| node.node_id == "skipped")
            .expect("skipped trace node");
        assert_eq!(skipped.skip_reason, Some(SkipReason::Unreachable));
        let waiting = trace
            .nodes
            .iter()
            .find(|node| node.node_id == "waiting")
            .expect("waiting trace node");
        assert_eq!(waiting.waiting_on, Some(SuspensionCause::Timer { wake_at }));
    }

    #[test]
    fn execution_trace_exposes_history_limit_warning_only_when_set() {
        // Arrange
        let mut view = view_with_nodes(&json!({}));
        let default_trace = ExecutionTrace::from_view(&view);
        view.state
            .insert(STATE_HISTORY_LIMIT_WARNING.into(), Value::Bool(true));

        // Act
        let warned_trace = ExecutionTrace::from_view(&view);
        let warned_json = serde_json::to_value(&warned_trace).expect("trace JSON");
        let default_json = serde_json::to_value(&default_trace).expect("default trace JSON");

        // Assert
        assert!(!default_trace.history_limit_warning);
        assert!(default_json.get("historyLimitWarning").is_none());
        assert!(warned_trace.history_limit_warning);
        assert_eq!(warned_json["historyLimitWarning"], true);
    }

    #[test]
    fn output_capture_distinguishes_empty_final_output_from_unavailable() {
        // Arrange
        let view = view_with_nodes(&json!({
            "empty": successful_node(&json!({})),
            "failed": {
                "name": "test",
                "status": "failed",
                "output": {},
                "error": "failed before producing a final output",
                "attempts": 1,
                "started_at": "2026-09-23T12:00:00Z",
                "finished_at": "2026-09-23T12:00:01Z"
            }
        }));

        // Act
        let trace = ExecutionTrace::from_view_with_output_capture(&view, Value::clone);

        // Assert
        assert_eq!(trace.nodes[0].node_id, "empty");
        assert_eq!(trace.nodes[0].outputs, Some(Default::default()));
        assert_eq!(
            trace.nodes[0].output_capture_status.as_deref(),
            Some("included")
        );
        assert_eq!(trace.nodes[1].node_id, "failed");
        assert_eq!(trace.nodes[1].outputs, None);
        assert_eq!(
            trace.nodes[1].output_capture_status.as_deref(),
            Some("unavailable")
        );
    }

    #[test]
    fn output_capture_omits_complete_maps_after_the_fixed_budget() {
        // Arrange
        let view = view_with_nodes(&json!({
            "a": successful_node(&json!({"value": "x".repeat(200_000)})),
            "b": successful_node(&json!({"value": "y".repeat(80_000)})),
            "c": {
                "name": "test",
                "status": "failed",
                "output": {},
                "error": "failed",
                "attempts": 1,
                "started_at": "2026-09-23T12:00:00Z",
                "finished_at": "2026-09-23T12:00:01Z"
            }
        }));
        let original_view = serde_json::to_vec(&view).expect("original execution view");

        // Act
        let trace = ExecutionTrace::from_view_with_output_capture(&view, Value::clone);
        let view_after_capture = serde_json::to_vec(&view).expect("execution view after capture");

        // Assert
        assert_eq!(
            trace.node_outputs_status.as_deref(),
            Some("budget_exceeded")
        );
        assert_eq!(
            trace.nodes[0].output_capture_status.as_deref(),
            Some("included")
        );
        assert!(trace.nodes[0].outputs.is_some());
        assert_eq!(
            trace.nodes[1].output_capture_status.as_deref(),
            Some("omitted_budget")
        );
        assert!(trace.nodes[1].outputs.is_none());
        assert_eq!(
            trace.nodes[2].output_capture_status.as_deref(),
            Some("unavailable")
        );
        assert!(trace.nodes[2].outputs.is_none());
        assert_eq!(view_after_capture, original_view);
    }

    #[test]
    fn typed_output_policy_projects_and_masks_when_start_option_is_disabled() {
        let mut view = view_with_nodes(&json!({
            "scoring": successful_node(&json!({
                "score": 84,
                "band": "low-risk",
                "document": {"number": "12345", "type": "passport"},
                "ignored": "large"
            }))
        }));
        let definition = WorkflowDocument {
            workflow: Workflow {
                id: "workflow".into(),
                trace: Some(WorkflowTracePolicy {
                    capture: Some(WorkflowTraceCapture {
                        outputs: TraceCaptureSelection::All,
                        ..WorkflowTraceCapture::default()
                    }),
                    ..WorkflowTracePolicy::default()
                }),
                sensitive_data: vec!["document.number".into()],
                ..Workflow::default()
            },
            nodes: vec![NodeDefinition {
                id: "scoring".into(),
                operation: Operation::Mapping,
                trace: Some(NodeTracePolicy {
                    output: Some(TraceValuePolicy {
                        fields: Some(vec![
                            "score".into(),
                            "document.number".into(),
                            "document.type".into(),
                        ]),
                        mask: vec!["score".into()],
                        ..TraceValuePolicy::default()
                    }),
                    ..NodeTracePolicy::default()
                }),
                ..NodeDefinition::default()
            }],
            ..WorkflowDocument::default()
        };
        view.definition = Arc::new(definition);

        let trace = ExecutionTrace::from_view_with_output_capture(&view, |value| {
            let mut output = value.clone();
            if let Some(document) = output.get_mut("document")
                && let Some(number) = document.get_mut("number")
            {
                *number = Value::String("••••".into());
            }
            output
        });

        assert!(ExecutionTrace::requires_output_capture(&view));
        assert_eq!(
            trace.nodes[0].output_capture_status.as_deref(),
            Some("projected")
        );
        assert_eq!(
            trace.nodes[0].outputs,
            Some(
                json!({
                    "score": "••••",
                    "document": {"number": "••••", "type": "passport"}
                })
                .as_object()
                .expect("projected map")
                .clone()
            )
        );
    }

    #[test]
    fn output_budget_prioritizes_node_policy_before_workflow_all() {
        let mut view = view_with_nodes(&json!({
            "a_all": successful_node(&json!({"large": "x".repeat(200)})),
            "z_declared": successful_node(&json!({"keep": true, "drop": "x".repeat(200)}))
        }));
        view.metadata.trace_capture_budget_bytes = Some(32);
        let definition = WorkflowDocument {
            workflow: Workflow {
                trace: Some(WorkflowTracePolicy {
                    capture: Some(WorkflowTraceCapture {
                        outputs: TraceCaptureSelection::All,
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
                        output: Some(TraceValuePolicy {
                            fields: Some(vec!["keep".into()]),
                            ..TraceValuePolicy::default()
                        }),
                        ..NodeTracePolicy::default()
                    }),
                    ..NodeDefinition::default()
                },
            ],
            ..WorkflowDocument::default()
        };
        view.definition = Arc::new(definition);

        let trace = ExecutionTrace::from_view_with_output_capture(&view, Value::clone);

        let all = trace
            .nodes
            .iter()
            .find(|node| node.node_id == "a_all")
            .unwrap();
        let declared = trace
            .nodes
            .iter()
            .find(|node| node.node_id == "z_declared")
            .unwrap();
        assert_eq!(declared.output_capture_status.as_deref(), Some("projected"));
        assert_eq!(
            declared.outputs,
            Some(json!({"keep": true}).as_object().unwrap().clone())
        );
        assert_eq!(all.output_capture_status.as_deref(), Some("omitted_budget"));
        assert_eq!(
            trace.node_outputs_status.as_deref(),
            Some("budget_exceeded")
        );
    }

    #[test]
    fn disabled_node_output_policy_overrides_workflow_all() {
        let mut view = view_with_nodes(&json!({
            "scoring": successful_node(&json!({"score": 84, "private": "omit"}))
        }));
        let definition = WorkflowDocument {
            workflow: Workflow {
                trace: Some(WorkflowTracePolicy {
                    capture: Some(WorkflowTraceCapture {
                        outputs: TraceCaptureSelection::All,
                        ..WorkflowTraceCapture::default()
                    }),
                    ..WorkflowTracePolicy::default()
                }),
                ..Workflow::default()
            },
            nodes: vec![NodeDefinition {
                id: "scoring".into(),
                operation: Operation::Mapping,
                trace: Some(NodeTracePolicy {
                    output: Some(TraceValuePolicy {
                        enabled: Some(false),
                        fields: Some(vec!["score".into()]),
                        ..TraceValuePolicy::default()
                    }),
                    ..NodeTracePolicy::default()
                }),
                ..NodeDefinition::default()
            }],
            ..WorkflowDocument::default()
        };
        view.definition = Arc::new(definition);

        let trace = ExecutionTrace::from_view_with_output_capture(&view, Value::clone);

        assert_eq!(
            trace.nodes[0].output_capture_status.as_deref(),
            Some("omitted_policy")
        );
        assert!(trace.nodes[0].outputs.is_none());
    }

    #[test]
    fn legacy_trace_reader_ignores_additive_output_capture_fields() {
        // Arrange
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct LegacyTrace {
            workflow_id: String,
            nodes: Vec<LegacyNodeTrace>,
        }

        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct LegacyNodeTrace {
            node_id: String,
            status: String,
        }

        let current_trace = json!({
            "workflowId": "orders",
            "nodeOutputsStatus": "budget_exceeded",
            "nodes": [{
                "nodeId": "finish",
                "status": "succeeded",
                "outputs": {"value": 42},
                "outputCaptureStatus": "included"
            }]
        });

        // Act
        let legacy: LegacyTrace = serde_json::from_value(current_trace).expect("legacy trace read");

        // Assert
        assert_eq!(legacy.workflow_id, "orders");
        assert_eq!(legacy.nodes.len(), 1);
        assert_eq!(legacy.nodes[0].node_id, "finish");
        assert_eq!(legacy.nodes[0].status, "succeeded");
    }

    #[test]
    fn output_capture_budget_counts_compact_utf8_bytes() {
        // Arrange
        let overhead = serde_json::to_vec(&json!({"value": ""}))
            .expect("empty output JSON")
            .len();
        let value = "é".repeat((NODE_OUTPUTS_TRACE_BUDGET_BYTES - overhead) / 2 + 1);
        let view = view_with_nodes(&json!({
            "node": successful_node(&json!({"value": value}))
        }));

        // Act
        let trace = ExecutionTrace::from_view_with_output_capture(&view, Value::clone);

        // Assert
        assert_eq!(
            trace.node_outputs_status.as_deref(),
            Some("budget_exceeded")
        );
        assert_eq!(
            trace.nodes[0].output_capture_status.as_deref(),
            Some("omitted_budget")
        );
        assert!(trace.nodes[0].outputs.is_none());
    }

    #[test]
    fn output_capture_includes_a_map_that_exactly_fits_the_budget() {
        // Arrange
        let overhead = serde_json::to_vec(&json!({"value": ""}))
            .expect("empty output JSON")
            .len();
        let value = "x".repeat(NODE_OUTPUTS_TRACE_BUDGET_BYTES - overhead);
        let view = view_with_nodes(&json!({
            "node": successful_node(&json!({"value": value}))
        }));

        // Act
        let trace = ExecutionTrace::from_view_with_output_capture(&view, Value::clone);

        // Assert
        assert_eq!(trace.node_outputs_status.as_deref(), Some("complete"));
        assert_eq!(
            trace.nodes[0].output_capture_status.as_deref(),
            Some("included")
        );
        assert_eq!(
            trace.nodes[0]
                .outputs
                .as_ref()
                .and_then(|output| output.get("value")),
            Some(&json!(
                "x".repeat(NODE_OUTPUTS_TRACE_BUDGET_BYTES - overhead)
            ))
        );
    }
}
