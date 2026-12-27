use serde_json::Value;
use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

use crate::operations::OperationError;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JsonPathToken {
    Field(String),
    Index(usize),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OutputFormat {
    Name,
    Table,
    Json,
    JsonPath(Vec<JsonPathToken>),
}

pub enum OutputPayload {
    Value(Value),
    Stream(Vec<Value>),
    Versioned { command: String, data: Value },
    VersionedStream { command: String, values: Vec<Value> },
}

impl OutputPayload {
    pub fn into_value(self) -> Option<Value> {
        match self {
            Self::Value(value) => Some(value),
            Self::Stream(_) => None,
            Self::Versioned { data, .. } => Some(data),
            Self::VersionedStream { .. } => None,
        }
    }

    pub fn with_command(self, command: impl Into<String>) -> Self {
        let command = command.into();
        match self {
            Self::Value(data) | Self::Versioned { data, .. } => Self::Versioned { command, data },
            Self::Stream(values) | Self::VersionedStream { values, .. } => {
                Self::VersionedStream { command, values }
            }
        }
    }
}

impl FromStr for OutputFormat {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "name" => Ok(Self::Name),
            "table" => Ok(Self::Table),
            "json" => Ok(Self::Json),
            value if value.starts_with("jsonpath=") => {
                parse_json_path(value.trim_start_matches("jsonpath=")).map(Self::JsonPath)
            }
            _ => Err("output must be name, table, json, or jsonpath=$...".into()),
        }
    }
}

impl Display for OutputFormat {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Name => formatter.write_str("name"),
            Self::Table => formatter.write_str("table"),
            Self::Json => formatter.write_str("json"),
            Self::JsonPath(tokens) => {
                formatter.write_str("jsonpath=$")?;
                for token in tokens {
                    match token {
                        JsonPathToken::Field(field) => write!(formatter, ".{field}")?,
                        JsonPathToken::Index(index) => write!(formatter, "[{index}]")?,
                    }
                }
                Ok(())
            }
        }
    }
}

pub fn render(
    payload: OutputPayload,
    format: &OutputFormat,
    color: bool,
) -> Result<String, OperationError> {
    match payload {
        OutputPayload::Value(value) => render_value(&value, format, color),
        OutputPayload::Stream(values) => values
            .iter()
            .map(|value| match format {
                OutputFormat::Json => serde_json::to_string(value)
                    .map_err(|error| OperationError::Message(error.to_string())),
                _ => render_value(value, format, color),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|lines| lines.join("\n")),
        OutputPayload::VersionedStream { command, values } => values
            .iter()
            .map(|value| {
                let envelope = serde_json::json!({
                    "schemaVersion": 1,
                    "command": command,
                    "data": value,
                });
                match format {
                    OutputFormat::Json => serde_json::to_string(&envelope)
                        .map_err(|error| OperationError::Message(error.to_string())),
                    OutputFormat::JsonPath(_) => render_value(value, format, color),
                    OutputFormat::Name | OutputFormat::Table => render_value(value, format, color),
                }
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|lines| lines.join("\n")),
        OutputPayload::Versioned { command, data } => {
            let envelope = serde_json::json!({
                "schemaVersion": 1,
                "command": command,
                "data": data,
            });
            match format {
                OutputFormat::Json => serde_json::to_string_pretty(&envelope)
                    .map_err(|error| OperationError::Message(error.to_string())),
                OutputFormat::JsonPath(_) => render_value(&data, format, color),
                OutputFormat::Name | OutputFormat::Table => render_value(&data, format, color),
            }
        }
    }
}

fn render_value(
    value: &Value,
    format: &OutputFormat,
    color: bool,
) -> Result<String, OperationError> {
    match format {
        OutputFormat::Json => serde_json::to_string_pretty(value)
            .map_err(|error| OperationError::Message(error.to_string())),
        OutputFormat::JsonPath(tokens) => {
            let selected =
                select_json_path(value, tokens).ok_or(OperationError::JsonPathNotFound)?;
            serde_json::to_string_pretty(selected)
                .map_err(|error| OperationError::Message(error.to_string()))
        }
        OutputFormat::Name => Ok(render_name(value, color)),
        OutputFormat::Table => Ok(render_table(value, color)),
    }
}

fn render_table(value: &Value, color: bool) -> String {
    if let Some(trace) = value.get("trace") {
        return render_explanation(value, trace, color);
    }
    if value.get("schemaVersion").is_some()
        && value.get("nodes").and_then(Value::as_array).is_some()
    {
        return render_trace_table(value, color);
    }
    let (rows, columns): (&[Value], &[&str]) =
        if let Some(rows) = value.get("executions").and_then(Value::as_array) {
            (rows, &["execution", "status", "workflowId", "revision"])
        } else if let Some(rows) = value.get("schedules").and_then(Value::as_array) {
            (
                rows,
                &[
                    "scheduleId",
                    "workflowId",
                    "workflowVersion",
                    "status",
                    "revision",
                ],
            )
        } else if let Some(rows) = value.get("items").and_then(Value::as_array) {
            (
                rows,
                &[
                    "workerId",
                    "buildId",
                    "draining",
                    "availableSlots",
                    "activeLeases",
                ],
            )
        } else if let Some(rows) = value.get("builds").and_then(Value::as_array) {
            (rows, &["deployment", "buildId", "state", "revision"])
        } else if let Some(rows) = value.get("entries").and_then(Value::as_array) {
            (
                rows,
                &["sequence", "kind", "nodeId", "at", "terminalStatus"],
            )
        } else {
            return render_name(value, color);
        };
    let mut lines = vec![columns.join("\t")];
    for row in rows {
        lines.push(
            columns
                .iter()
                .map(|key| {
                    let cell = if *key == "execution" {
                        field(row, "execution", "executionId")
                    } else {
                        field_text(row, key)
                    };
                    if *key == "status" || *key == "terminalStatus" {
                        status(cell, color)
                    } else {
                        cell
                    }
                })
                .collect::<Vec<_>>()
                .join("\t"),
        );
    }
    lines.join("\n")
}

fn render_trace_table(trace: &Value, color: bool) -> String {
    let columns = [
        "nodeId",
        "status",
        "attempts",
        "errorCode",
        "errorPhase",
        "retryDecision",
    ];
    let mut lines = vec![columns.join("\t")];
    for node in trace
        .get("nodes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let attempts = node
            .get("attempts")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let last_attempt = attempts.last().unwrap_or(&Value::Null);
        lines.push(
            [
                field_text(node, "nodeId"),
                status(field_text(node, "status"), color),
                attempts.len().to_string(),
                field_text(last_attempt, "errorCode"),
                field_text(last_attempt, "errorPhase"),
                field_text(last_attempt, "retryDecision"),
            ]
            .join("\t"),
        );
    }
    lines.join("\n")
}

fn render_explanation(value: &Value, trace: &Value, color: bool) -> String {
    let execution = value.get("execution").unwrap_or(&Value::Null);
    let terminal = value.get("terminal").unwrap_or(&Value::Null);
    let mut lines = vec![format!(
        "{}\t{}\ttrace {}",
        field(execution, "execution", "executionId"),
        status(field_text(terminal, "status"), color),
        field_text(terminal, "traceId"),
    )];
    if let Some(error) = terminal.get("error").filter(|error| !error.is_null()) {
        lines.push(format!("terminal error\t{}", compact_json(error)));
    }
    for node in value
        .get("failedNodes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        lines.push(format!(
            "failed node\t{}\t{}",
            field_text(node, "nodeId"),
            field_text(node, "errorCode"),
        ));
        for attempt in node
            .get("attempts")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            lines.push(format!(
                "  attempt {}\t{}\t{}\t{}",
                field_text(attempt, "attempt"),
                field_text(attempt, "status"),
                field_text(attempt, "errorCode"),
                field_text(attempt, "retryDecision"),
            ));
            if let Some(input) = attempt.get("input") {
                lines.push(format!("    input (redacted)\t{}", compact_json(input)));
            }
        }
    }
    for node in value
        .get("skippedNodes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        lines.push(format!(
            "skipped\t{}\t{}",
            field_text(node, "nodeId"),
            compact_json(node.get("skipReason").unwrap_or(&Value::Null)),
        ));
    }
    for node in value
        .get("compensatedNodes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        lines.push(format!(
            "compensated\t{}\tby {}",
            field_text(node, "nodeId"),
            field_text(node, "compensatedBy"),
        ));
    }
    let readiness_nodes = value
        .get("readiness")
        .and_then(|readiness| readiness.get("nodes"))
        .and_then(Value::as_array);
    if let Some(nodes) = readiness_nodes.filter(|nodes| !nodes.is_empty()) {
        lines.push("readiness".into());
        for node in nodes {
            lines.push(format!(
                "  {}\t{}\t{}",
                field_text(node, "node"),
                field_text(node, "state"),
                compact_json(node.get("terms").unwrap_or(&Value::Null)),
            ));
        }
    }
    if lines.len() == 1 {
        lines.push(render_trace_table(trace, color));
    }
    lines.join("\n")
}

fn compact_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".into())
}

fn parse_json_path(value: &str) -> Result<Vec<JsonPathToken>, String> {
    if !value.starts_with('$') {
        return Err("JSONPath must start with $".into());
    }
    let bytes = value.as_bytes();
    let mut index = 1;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        match bytes[index] {
            b'.' => {
                index += 1;
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
                {
                    index += 1;
                }
                if start == index {
                    return Err("JSONPath field names must follow a dot".into());
                }
                tokens.push(JsonPathToken::Field(value[start..index].into()));
            }
            b'[' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index].is_ascii_digit() {
                    index += 1;
                }
                if start == index || index >= bytes.len() || bytes[index] != b']' {
                    return Err("JSONPath indexes must use [number]".into());
                }
                let item = value[start..index]
                    .parse::<usize>()
                    .map_err(|_| "JSONPath index is too large".to_owned())?;
                tokens.push(JsonPathToken::Index(item));
                index += 1;
            }
            _ => return Err("JSONPath supports only .field and [index]".into()),
        }
    }
    Ok(tokens)
}

fn select_json_path<'a>(value: &'a Value, tokens: &[JsonPathToken]) -> Option<&'a Value> {
    let mut current = value;
    for token in tokens {
        current = match token {
            JsonPathToken::Field(field) => current.get(field)?,
            JsonPathToken::Index(index) => current.get(*index)?,
        };
    }
    Some(current)
}

fn render_name(value: &Value, color: bool) -> String {
    if let Some(text) = value.as_str() {
        return text.to_owned();
    }
    if let Some(executions) = value.get("executions").and_then(Value::as_array) {
        let mut lines = vec!["EXECUTION_ID\tSTATUS\tWORKFLOW\tREVISION".to_owned()];
        for execution in executions {
            lines.push(format!(
                "{}\t{}\t{}\t{}",
                field(execution, "execution", "executionId"),
                status(field_text(execution, "status"), color),
                field_text(execution, "workflowId"),
                field_text(execution, "revision"),
            ));
        }
        return lines.join("\n");
    }
    if let Some(events) = value.get("events").and_then(Value::as_array) {
        let execution = value
            .get("execution")
            .and_then(|item| item.get("execution"))
            .map(|item| field_text(item, "executionId"))
            .unwrap_or_default();
        let terminal = events
            .iter()
            .filter_map(|event| event.get("terminal"))
            .filter_map(|terminal| terminal.get("status"))
            .filter_map(Value::as_str)
            .next_back()
            .unwrap_or("watching");
        return format!(
            "EXECUTION_ID\tSTATUS\n{execution}\t{}",
            status(terminal.to_owned(), color)
        );
    }
    if value.get("commandId").is_some() {
        let receipt = value.get("receipt").unwrap_or(value);
        return format!(
            "COMMAND_ID\tSTATUS\tEXECUTION_ID\tREVISION\n{}\t{}\t{}\t{}",
            field_text(value, "commandId"),
            field_text(receipt, "status"),
            receipt
                .get("execution")
                .map(|execution| field_text(execution, "executionId"))
                .unwrap_or_default(),
            receipt.get("appliedRevision").map_or_else(
                || field_text(value, "expectedRevision"),
                |revision| revision.to_string()
            )
        );
    }
    if let Some(execution) = value.get("execution") {
        let execution_id = execution
            .get("executionId")
            .or_else(|| {
                execution
                    .get("execution")
                    .and_then(|reference| reference.get("executionId"))
            })
            .and_then(Value::as_str);
        if let Some(execution_id) = execution_id {
            return format!(
                "EXECUTION_ID\tSTATUS\n{execution_id}\t{}",
                status(field_text(value, "status"), color)
            );
        }
    }
    serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".into())
}

fn field(value: &Value, parent: &str, child: &str) -> String {
    value
        .get(parent)
        .map(|item| field_text(item, child))
        .unwrap_or_default()
}

fn field_text(value: &Value, key: &str) -> String {
    value
        .get(key)
        .map(|item| match item {
            Value::String(value) => value.clone(),
            other => other.to_string(),
        })
        .unwrap_or_default()
}

fn status(value: String, color: bool) -> String {
    if !color {
        return value;
    }
    let code = match value.to_ascii_uppercase().as_str() {
        "COMPLETED" | "SUCCEEDED" => "32",
        "FAILED" | "CANCELLED" | "TERMINATED" => "31",
        "PAUSED" => "33",
        _ => "36",
    };
    format!("\u{1b}[{code}m{value}\u{1b}[0m")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::output::{OutputFormat, OutputPayload, render};

    #[test]
    fn stream_json_is_ndjson() {
        let output = render(
            OutputPayload::Stream(vec![json!({"cursor": 1}), json!({"cursor": 2})]),
            &OutputFormat::Json,
            false,
        )
        .expect("render");
        assert_eq!(output, "{\"cursor\":1}\n{\"cursor\":2}");
    }

    #[test]
    fn name_output_renders_plain_text_without_json_quoting() {
        // Arrange
        let payload = OutputPayload::Value(json!("graph TD\n  start"));

        // Act
        let output = render(payload, &OutputFormat::Name, false).expect("render");

        // Assert
        assert_eq!(output, "graph TD\n  start");
    }

    #[test]
    fn versioned_json_output_has_a_stable_envelope_without_decoration() {
        // Arrange
        let payload = OutputPayload::Value(json!({"count": 2})).with_command("execution count");

        // Act
        let output = render(payload, &OutputFormat::Json, true).expect("render");

        // Assert
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&output).expect("valid JSON"),
            json!({
                "schemaVersion": 1,
                "command": "execution count",
                "data": {"count": 2},
            })
        );
        assert!(!output.contains('\u{1b}'));
    }

    #[test]
    fn json_path_selects_from_command_data_without_changing_existing_paths() {
        // Arrange
        let payload = OutputPayload::Value(json!({"status": "succeeded"})).with_command("run");
        let format = "jsonpath=$.status"
            .parse::<OutputFormat>()
            .expect("JSONPath format");

        // Act
        let output = render(payload, &format, false).expect("selected value");

        // Assert
        assert_eq!(output, "\"succeeded\"");
    }

    #[test]
    fn table_output_renders_execution_rows_without_color_when_disabled() {
        // Arrange
        let payload = OutputPayload::Value(json!({
            "executions": [{
                "execution": {"executionId": "exec-1"},
                "status": "FAILED",
                "workflowId": "invoice",
                "revision": 4,
            }],
        }));

        // Act
        let output = render(payload, &OutputFormat::Table, false).expect("render");

        // Assert
        assert!(output.contains("execution\tstatus\tworkflowId\trevision"));
        assert!(output.contains("exec-1\tFAILED\tinvoice\t4"));
        assert!(!output.contains('\u{1b}'));
    }

    #[test]
    fn execution_trace_table_includes_attempt_error_and_retry_decision() {
        let output = render(
            OutputPayload::Value(json!({
                "schemaVersion": 1,
                "nodes": [{
                    "nodeId": "charge",
                    "status": "failed",
                    "attempts": [{
                        "attempt": 2,
                        "status": "failed",
                        "errorCode": "HTTP_503",
                        "errorPhase": "node_run",
                        "retryDecision": "exhausted",
                    }],
                }],
            })),
            &OutputFormat::Table,
            false,
        )
        .expect("render trace table");

        assert!(output.contains("nodeId\tstatus\tattempts\terrorCode\terrorPhase\tretryDecision"));
        assert!(output.contains("charge\tfailed\t1\tHTTP_503\tnode_run\texhausted"));
    }

    #[test]
    fn execution_explain_table_includes_capture_and_readiness() {
        let output = render(
            OutputPayload::Value(json!({
                "execution": {"execution": {"executionId": "exec-1"}},
                "terminal": {"status": "failed", "traceId": "trace-1"},
                "failedNodes": [{
                    "nodeId": "charge",
                    "attempts": [{
                        "attempt": 1,
                        "status": "failed",
                        "errorCode": "HTTP_503",
                        "retryDecision": "retry",
                        "input": {"orderId": 42},
                    }],
                }],
                "skippedNodes": [{"nodeId": "ship", "skipReason": {"kind": "upstream_skipped"}}],
                "compensatedNodes": [{"nodeId": "reserve", "compensatedBy": "release"}],
                "trace": {"nodes": []},
                "readiness": {"nodes": [{"node": "confirm", "state": "waiting", "terms": {"upstream": "wait"}}]},
            })),
            &OutputFormat::Table,
            false,
        )
        .expect("render explain output");

        assert!(output.contains("exec-1\tfailed\ttrace trace-1"));
        assert!(output.contains("input (redacted)\t{\"orderId\":42}"));
        assert!(output.contains("skipped\tship"));
        assert!(output.contains("compensated\treserve\tby release"));
        assert!(output.contains("confirm\twaiting"));
    }
}
