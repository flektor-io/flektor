//! What a sink learns about one node: log records of built-in operators and captured values.

use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::contracts::ports::{EmitLogRequest, LogLevel};
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::state::{ExecutionView, NodeState};
use crate::domain::workflow::{NodeStatus, TraceCaptureSelection};
use crate::engine::{CompiledRedaction, EventKind, JsonMap};

/// Returns the record that a built-in operator writes for a node transition. Records name the
/// decision with identifiers and counts. Only `core.log` carries values that the author chose.
pub(super) fn node_log_record(
    view: &ExecutionView,
    node_id: &str,
    event_type: EventKind,
    attributes: &JsonMap,
) -> Option<EmitLogRequest> {
    let node = view.definition.node(node_id)?;
    if matches!(node.operation, Operation::Custom(_)) && !is_task_builtin(node) {
        return None;
    }
    let kind = node.operation.execution_kind().into_owned();
    let state = view.nodes.get(node_id);
    let waits = matches!(kind.as_str(), "DELAY" | "WAIT_EVENT" | "WAIT_CALLBACK");
    let (level, message, fields) = match event_type {
        EventKind::NodeWaiting if waits => (
            LogLevel::Debug,
            "node is waiting",
            waiting_fields(&kind, node),
        ),
        EventKind::WaitWoken if waits => (
            LogLevel::Debug,
            "node woke",
            pick(attributes, &["reason", "status"]),
        ),
        EventKind::NodeFinished => {
            let state = state?;
            if state.status == NodeStatus::Failed {
                let code = state.attempt_history.last()?.error_code();
                (
                    LogLevel::Debug,
                    "node failed",
                    object(json!({"code": code})),
                )
            } else if state.status != NodeStatus::Succeeded {
                return None;
            } else if kind == "LOG" {
                return Some(authored_record(node_id, &state.output));
            } else {
                decision_record(&kind, node, state)?
            }
        }
        _ => return None,
    };
    let mut fields = fields;
    fields.insert("operation".into(), Value::String(kind.to_ascii_lowercase()));
    Some(request(node_id, level, message.to_owned(), fields))
}

fn is_task_builtin(node: &NodeDefinition) -> bool {
    matches!(
        node.operation.execution_kind().as_ref(),
        "LOG" | "ENTITY_CALL"
    )
}

fn decision_record(
    kind: &str,
    node: &NodeDefinition,
    state: &NodeState,
) -> Option<(LogLevel, &'static str, JsonMap)> {
    let output = &state.output;
    let (message, fields) = match kind {
        "MATCH" => (
            "case selected",
            pick(output, &["matchedCaseId", "branch", "defaulted"]),
        ),
        "FOR_EACH" => ("items processed", counts(output, &["results", "failed"])),
        "WHILE" => (
            "loop finished",
            counts(output, &["iterations", "results", "completed"]),
        ),
        "SET" => {
            let keys = |name: &str| match node.input.get(name) {
                Some(Value::Object(values)) => values.keys().cloned().collect::<Vec<_>>(),
                Some(Value::Array(values)) => values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_owned))
                    .collect(),
                _ => Vec::new(),
            };
            (
                "variables written",
                object(json!({"set": keys("set"), "unset": keys("unset")})),
            )
        }
        "STATE" => ("state accessed", pick(output, &["key"])),
        "PUBLISH_EVENT" => ("event published", pick(output, &["type", "destination"])),
        "WORKFLOW_CALL" => (
            "child workflow called",
            pick(output, &["workflowId", "executionId"]),
        ),
        "DELAY" | "WAIT_EVENT" | "WAIT_CALLBACK" => (
            "wait finished",
            pick(output, &["reason", "timedOut", "matched", "waitedMs"]),
        ),
        _ => return None,
    };
    Some((LogLevel::Debug, message, fields))
}

fn waiting_fields(kind: &str, node: &NodeDefinition) -> JsonMap {
    let mut fields = JsonMap::new();
    if kind == "WAIT_EVENT"
        && let Some(event) = node.input.get("event").and_then(Value::as_str)
        && !event.starts_with('@')
    {
        fields.insert("event".into(), Value::String(event.to_owned()));
    }
    fields
}

fn authored_record(node_id: &str, output: &Map<String, Value>) -> EmitLogRequest {
    let level = match output.get("level").and_then(Value::as_str) {
        Some("debug") => LogLevel::Debug,
        Some("warn") => LogLevel::Warn,
        Some("error") => LogLevel::Error,
        _ => LogLevel::Info,
    };
    let message = output
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let fields = output
        .get("fields")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    request(node_id, level, message, fields)
}

fn request(node_id: &str, level: LogLevel, message: String, fields: JsonMap) -> EmitLogRequest {
    EmitLogRequest {
        level,
        message,
        fields,
        node_id: Some(node_id.to_owned()),
        on_replay: false,
        replaying: false,
    }
}

fn object(value: Value) -> JsonMap {
    match value {
        Value::Object(value) => value,
        _ => JsonMap::new(),
    }
}

fn pick(source: &Map<String, Value>, keys: &[&str]) -> JsonMap {
    keys.iter()
        .filter_map(|key| Some(((*key).to_owned(), source.get(*key)?.clone())))
        .collect()
}

fn counts(source: &Map<String, Value>, keys: &[&str]) -> JsonMap {
    keys.iter()
        .filter_map(|key| {
            let value = source.get(*key)?;
            let count = value
                .as_array()
                .map_or_else(|| value.clone(), |items| json!(items.len()));
            Some(((*key).to_owned(), count))
        })
        .collect()
}

/// Adds `input` and `output` to the attributes of `node_finished` when the trace policy captures
/// them. A value over the budget is omitted and its capture status says so.
pub(super) fn add_captured_values(
    attributes: &mut JsonMap,
    view: &ExecutionView,
    node_id: &str,
    default_budget: usize,
) {
    let (Some(node), Some(state)) = (view.definition.node(node_id), view.nodes.get(node_id)) else {
        return;
    };
    let capture = view
        .definition
        .workflow
        .trace
        .as_ref()
        .and_then(|trace| trace.capture.as_ref());
    let input_policy = node.trace.as_ref().and_then(|trace| trace.input.as_ref());
    let output_policy = node.trace.as_ref().and_then(|trace| trace.output.as_ref());
    let input_requested = input_policy.map_or_else(
        || capture.is_some_and(|capture| capture.inputs == TraceCaptureSelection::All),
        |policy| policy.enabled != Some(false),
    );
    let output_requested = output_policy.map_or_else(
        || capture.is_some_and(|capture| capture.outputs == TraceCaptureSelection::All),
        |policy| policy.enabled != Some(false),
    );
    let mut remaining = view
        .metadata
        .trace_capture_budget_bytes
        .unwrap_or(default_budget);
    if input_requested
        && let Some(attempt) = state.attempt_history.last()
        && let Some(status) = attempt.input_capture_status.as_deref()
    {
        match attempt.input.as_ref() {
            Some(input) => add_value(attributes, "input", input, status, &mut remaining),
            None => {
                attributes.insert("inputCaptureStatus".into(), Value::String(status.into()));
            }
        }
    }
    if output_requested && state.status == NodeStatus::Succeeded {
        let redacted =
            CompiledRedaction::for_view(view).redact(&Value::Object(state.output.as_ref().clone()));
        let projected = match output_policy {
            Some(policy) => policy.mask_and_project(&redacted),
            None => redacted,
        };
        add_value(
            attributes,
            "output",
            &projected,
            "projected",
            &mut remaining,
        );
    }
}

fn add_value(
    attributes: &mut JsonMap,
    name: &str,
    value: &(impl Serialize + ?Sized),
    status: &str,
    remaining: &mut usize,
) {
    let bytes = serde_json::to_vec(value).map_or(usize::MAX, |encoded| encoded.len());
    let status_name = format!("{name}CaptureStatus");
    let status = match serde_json::to_value(value) {
        Ok(value) if bytes <= *remaining => {
            *remaining -= bytes;
            attributes.insert(name.into(), value);
            status
        }
        _ => "omitted_budget",
    };
    attributes.insert(status_name, Value::String(status.into()));
}
