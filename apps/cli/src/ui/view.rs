use std::mem::take;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Map, Value};

use crate::ui::status::{heading, printable};
use crate::ui::table::{Cell, Table};
use crate::ui::terminal::Terminal;

/// How one table column reads its value.
#[derive(Clone, Copy)]
enum Column {
    Text(&'static str),
    Status(&'static str),
    /// A time: relative for a person, unchanged for a pipe.
    Age(&'static str),
    /// The time between `startedAt` and `finishedAt`, or until now while it runs.
    Duration,
    /// The number of entries of a list.
    Count(&'static str),
}

struct Rows {
    field: &'static str,
    empty: &'static str,
    columns: &'static [(&'static str, Column)],
}

/// Lists with their own columns. The first match wins; other data uses the generic view.
const LISTS: &[Rows] = &[
    Rows {
        field: "executions",
        empty: "No executions found.",
        columns: &[
            ("STATUS", Column::Status("status")),
            ("WORKFLOW", Column::Text("workflowId")),
            ("STARTED", Column::Age("startedAt")),
            ("DURATION", Column::Duration),
            ("EXECUTION", Column::Text("execution.executionId")),
        ],
    },
    Rows {
        field: "schedules",
        empty: "No schedules found.",
        columns: &[
            ("STATUS", Column::Status("status")),
            ("WORKFLOW", Column::Text("workflowId")),
            ("NEXT RUN", Column::Age("nextRunAt")),
            ("REVISION", Column::Text("revision")),
            ("SCHEDULE", Column::Text("scheduleId")),
        ],
    },
    Rows {
        field: "builds",
        empty: "No deployments found.",
        columns: &[
            ("STATE", Column::Status("state")),
            ("DEPLOYMENT", Column::Text("deployment")),
            ("REVISION", Column::Text("revision")),
            ("BUILD", Column::Text("buildId")),
        ],
    },
    Rows {
        field: "contexts",
        empty: "No contexts are defined.",
        columns: &[
            ("NAME", Column::Text("name")),
            ("TYPE", Column::Text("type")),
            ("ENDPOINT", Column::Text("endpoint")),
            ("ORGANIZATION", Column::Text("organization")),
            ("PROJECT", Column::Text("project")),
            ("ENVIRONMENT", Column::Text("environment")),
        ],
    },
    Rows {
        field: "entries",
        empty: "No timeline entries found.",
        columns: &[
            ("SEQUENCE", Column::Text("sequence")),
            ("AT", Column::Text("at")),
            ("EVENT", Column::Text("kind")),
            ("NODE", Column::Text("nodeId")),
            ("STATUS", Column::Status("terminalStatus")),
            ("ERROR", Column::Text("errorCode")),
        ],
    },
    Rows {
        field: "checks",
        empty: "No checks ran.",
        columns: &[
            ("STATUS", Column::Status("status")),
            ("CHECK", Column::Text("check")),
            ("DETAIL", Column::Text("detail")),
            ("FIX", Column::Text("fix")),
        ],
    },
];

const OPERATORS: Rows = Rows {
    field: "operators",
    empty: "No operators found.",
    columns: &[
        ("OPERATOR", Column::Text("name")),
        ("SUMMARY", Column::Text("summary")),
    ],
};

const PACKAGE_OPERATORS: Rows = Rows {
    field: "operators",
    empty: "No operators found.",
    columns: &[
        ("OPERATOR", Column::Text("kind")),
        ("LABEL", Column::Text("label")),
        ("DESCRIPTION", Column::Text("description")),
    ],
};

const WORKERS: Rows = Rows {
    field: "items",
    empty: "No workers are connected.",
    columns: &[
        ("WORKER", Column::Text("workerId")),
        ("BUILD", Column::Text("buildId")),
        ("DRAINING", Column::Text("draining")),
        ("SLOTS", Column::Text("availableSlots")),
        ("LEASES", Column::Text("activeLeases")),
    ],
};

const NODES: Rows = Rows {
    field: "nodes",
    empty: "No nodes have run.",
    columns: &[
        ("STATUS", Column::Status("status")),
        ("NODE", Column::Text("nodeId")),
        ("ATTEMPTS", Column::Count("attempts")),
        ("DURATION", Column::Duration),
        ("ERROR", Column::Text("lastAttempt.errorCode")),
        ("PHASE", Column::Text("lastAttempt.errorPhase")),
        ("RETRY", Column::Text("lastAttempt.retryDecision")),
    ],
};

/// Renders command data for a person, or as tab-separated text for a pipe.
pub struct View<'a> {
    terminal: &'a Terminal,
    now: DateTime<Utc>,
}

impl<'a> View<'a> {
    pub const fn new(terminal: &'a Terminal, now: DateTime<Utc>) -> Self {
        Self { terminal, now }
    }

    pub fn render(&self, command: &str, value: &Value) -> String {
        if let Some(text) = value.as_str() {
            return text.to_owned();
        }
        if command == "worker list" {
            return self.rows(&WORKERS, value).unwrap_or_default();
        }
        if command == "operator list" {
            return self.rows(&OPERATORS, value).unwrap_or_default();
        }
        if value.get("packageId").is_some()
            && let Some(operators) = self.rows(&PACKAGE_OPERATORS, value)
        {
            return self.package(value, &operators);
        }
        if value.get("trace").is_some() && value.get("terminal").is_some() {
            return self.explanation(value);
        }
        if value.get("nodes").is_some_and(Value::is_array) && value.get("edges").is_some() {
            return self.trace(value);
        }
        if let Some(package) = value
            .get("package")
            .filter(|package| package.get("operators").is_some())
        {
            let mut result = value.clone();
            if let Some(fields) = result.as_object_mut() {
                fields.remove("package");
            }
            return [self.render(command, &result), self.render(command, package)].join("\n\n");
        }
        if let Some(rows) = LISTS
            .iter()
            .find(|rows| value.get(rows.field).is_some_and(Value::is_array))
        {
            return self.rows(rows, value).unwrap_or_default();
        }
        let mut sections = Vec::new();
        self.object(None, &self.simplify(value), &mut sections);
        if sections.is_empty() {
            "No data.".into()
        } else {
            sections.join("\n\n")
        }
    }

    fn package(&self, value: &Value, operators: &str) -> String {
        let mut package = value.clone();
        if let Some(fields) = package.as_object_mut() {
            fields.remove("operators");
        }
        let mut sections = Vec::new();
        self.object(None, &self.simplify(&package), &mut sections);
        sections.push(operators.to_owned());
        sections.join("\n\n")
    }

    fn rows(&self, spec: &Rows, value: &Value) -> Option<String> {
        let rows = value.get(spec.field)?.as_array()?;
        if rows.is_empty() && self.terminal.decorated {
            return Some(spec.empty.to_owned());
        }
        let mut table = Table::new(spec.columns.iter().map(|(name, _)| (*name).to_owned()));
        for row in rows {
            table.push(
                spec.columns
                    .iter()
                    .map(|(_, column)| self.cell(row, *column))
                    .collect(),
            );
        }
        Some(table.render(self.terminal))
    }

    fn cell(&self, row: &Value, column: Column) -> Cell {
        match column {
            Column::Text(path) => Cell::text(&row.text_at(path)),
            Column::Status(path) => {
                let status = Self::status_name(row, &row.text_at(path));
                if status.is_empty() {
                    Cell::text("")
                } else {
                    Cell::status(&status, self.terminal)
                }
            }
            Column::Age(path) => {
                let text = row.text_at(path);
                match row.time_at(path) {
                    Some(at) if self.terminal.decorated => Cell::text(&self.relative(at)),
                    _ => Cell::text(&text),
                }
            }
            Column::Duration => Cell::text(&self.duration(row).unwrap_or_default()),
            Column::Count(path) => Cell::text(
                &row.get(path)
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len)
                    .to_string(),
            ),
        }
    }

    fn duration(&self, row: &Value) -> Option<String> {
        let now = self.terminal.decorated.then_some(self.now);
        Elapsed::of(row, now).map(|elapsed| elapsed.precise())
    }

    fn relative(&self, at: DateTime<Utc>) -> String {
        let elapsed = self.now - at;
        if elapsed < TimeDelta::zero() {
            ["in ", &Elapsed(-elapsed).rough()].concat()
        } else {
            [&Elapsed(elapsed).rough(), " ago"].concat()
        }
    }

    fn trace(&self, trace: &Value) -> String {
        let mut trace = trace.clone();
        for node in trace
            .get_mut("nodes")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            let last = node
                .get("attempts")
                .and_then(Value::as_array)
                .and_then(|attempts| attempts.last())
                .cloned();
            if let (Some(node), Some(last)) = (node.as_object_mut(), last) {
                node.insert("lastAttempt".into(), last);
            }
        }
        self.rows(&NODES, &trace).unwrap_or_default()
    }

    fn explanation(&self, value: &Value) -> String {
        let mut summary = Vec::new();
        for (name, path) in [
            ("Execution", "execution.execution.executionId"),
            ("Workflow", "execution.workflowId"),
        ] {
            summary.push((name.to_owned(), Cell::text(&value.text_at(path))));
        }
        let status = value.text_at("terminal.status");
        summary.push(("Status".into(), Cell::status(&status, self.terminal)));
        for (name, path) in [("Trace", "terminal.traceId"), ("Error", "terminal.error")] {
            let text = value.text_at(path);
            if !text.is_empty() {
                summary.push((name.to_owned(), Cell::text(&text)));
            }
        }
        let mut sections = vec![Table::properties(&summary, 0, self.terminal)];
        for node in value.list_at("failedNodes") {
            sections.push(self.failed_node(node));
        }
        let skipped = value
            .list_at("skippedNodes")
            .iter()
            .map(|node| {
                (
                    node.text_at("nodeId"),
                    Cell::text(&node.text_at("skipReason")),
                )
            })
            .collect::<Vec<_>>();
        let compensated = value
            .list_at("compensatedNodes")
            .iter()
            .map(|node| {
                let by = ["by ", &node.text_at("compensatedBy")].concat();
                (node.text_at("nodeId"), Cell::text(&by))
            })
            .collect::<Vec<_>>();
        let readiness = value
            .get("readiness")
            .map(|readiness| readiness.list_at("nodes"))
            .unwrap_or_default()
            .iter()
            .map(|node| {
                let state = [node.text_at("state"), node.text_at("terms")].join("  ");
                (node.text_at("node"), Cell::text(&state))
            })
            .collect::<Vec<_>>();
        for (title, rows) in [
            ("Skipped", skipped),
            ("Compensated", compensated),
            ("Waiting to run", readiness),
        ] {
            if !rows.is_empty() {
                sections.push(self.section(title, &Table::properties(&rows, 2, self.terminal)));
            }
        }
        if sections.len() == 1
            && let Some(trace) = value.get("trace")
        {
            sections.push(self.trace(trace));
        }
        sections.join("\n\n")
    }

    fn failed_node(&self, node: &Value) -> String {
        let rows = node
            .list_at("attempts")
            .iter()
            .flat_map(|attempt| {
                let result = ["status", "errorCode", "retryDecision"]
                    .map(|field| attempt.text_at(field))
                    .into_iter()
                    .filter(|text| !text.is_empty())
                    .collect::<Vec<_>>()
                    .join("  ");
                let name = ["Attempt ", &attempt.text_at("attempt")].concat();
                let input = attempt
                    .get("input")
                    .map(|input| ("Input (redacted)".to_owned(), Cell::text(&input.text())));
                [Some((name, Cell::text(&result))), input]
                    .into_iter()
                    .flatten()
            })
            .collect::<Vec<_>>();
        let title = ["Failed node ", &node.text_at("nodeId")].concat();
        self.section(&title, &Table::properties(&rows, 2, self.terminal))
    }

    fn section(&self, title: &str, body: &str) -> String {
        [&heading(&printable(title), self.terminal.color), "\n", body].concat()
    }

    /// Lifts wrapper objects and drops duplicates, so the first lines answer the question.
    fn simplify(&self, value: &Value) -> Value {
        let mut value = value.clone();
        let Some(fields) = value.as_object_mut() else {
            return value;
        };
        // A mutation reports what the Host recorded; its scope repeats the user's own options.
        if fields.contains_key("receipt") && fields.contains_key("principalAvailable") {
            fields.remove("principalAvailable");
            fields.remove("scope");
        }
        // `execution start` nests the receipt of the start, whose status is only "submitted".
        if let Some(started) = fields
            .get("execution")
            .and_then(|started| started.get("execution"))
            .cloned()
        {
            fields.insert("execution".into(), started);
        }
        // `execution get` returns the same facts as a summary and as a stored view.
        if fields.contains_key("summary")
            && fields.remove("redactedViewJson").is_some()
            && let Some(Value::Object(summary)) = fields.remove("summary")
        {
            let rest = take(fields);
            fields.extend(summary);
            fields.extend(rest);
        }
        value
    }

    fn object(&self, title: Option<&str>, value: &Value, sections: &mut Vec<String>) {
        let Some(fields) = value.as_object() else {
            if !value.is_blank() {
                sections.push(printable(&value.text()));
            }
            return;
        };
        let mut rows = Vec::new();
        let mut nested = Vec::new();
        for (key, field) in fields {
            if field.is_blank() {
                continue;
            }
            let decoded = Self::decode_document(key, field);
            let field = decoded.as_ref().unwrap_or(field);
            let name = Self::label(key);
            match field {
                Value::Object(reference) if reference.contains_key("executionId") => {
                    rows.push((name, Cell::text(&field.text_at("executionId"))));
                }
                Value::Object(_) if matches!(key.as_str(), "result" | "output" | "outputJson") => {
                    rows.push((name, Cell::text(&field.text())));
                }
                Value::Object(_) => nested.push((name, field.clone())),
                Value::Array(items) if items.iter().any(Value::is_object) => {
                    nested.push((name, field.clone()));
                }
                _ if matches!(key.as_str(), "status" | "state" | "valid") => {
                    let status = Self::status_name(value, &field.text());
                    rows.push((name, Cell::status(&status, self.terminal)));
                }
                _ => rows.push((name, Cell::text(&field.text()))),
            }
        }
        if !rows.is_empty() {
            let indent = if title.is_some() { 2 } else { 0 };
            let body = Table::properties(&rows, indent, self.terminal);
            sections.push(match title {
                Some(title) => self.section(title, &body),
                None => body,
            });
        }
        for (name, field) in nested {
            match field.as_array() {
                Some(items) => {
                    let body = self.generic_table(items);
                    sections.push(self.section(&name, &body));
                }
                None => self.object(Some(&name), &field, sections),
            }
        }
    }

    fn generic_table(&self, items: &[Value]) -> String {
        let mut keys = Vec::<&String>::new();
        for key in items
            .iter()
            .filter_map(Value::as_object)
            .flat_map(Map::keys)
        {
            let used = items
                .iter()
                .any(|item| item.get(key).is_some_and(|value| !value.is_blank()));
            if used && !keys.contains(&key) {
                keys.push(key);
            }
        }
        let mut table = Table::new(keys.iter().map(|key| Self::label(key).to_uppercase()));
        for item in items {
            table.push(
                keys.iter()
                    .map(|key| {
                        let text = item.text_at(key);
                        if matches!(key.as_str(), "status" | "state" | "severity") {
                            Cell::status(&Self::status_name(item, &text), self.terminal)
                        } else {
                            Cell::text(&text)
                        }
                    })
                    .collect(),
            );
        }
        table.render(self.terminal)
    }

    /// The identifiers in command data: one per row for a list, or the one that names the result.
    pub fn identifiers(value: &Value) -> Vec<String> {
        const LIST_KEYS: &[(&str, &[&str])] = &[
            ("executions", &["execution.executionId"]),
            ("schedules", &["scheduleId"]),
            ("builds", &["buildId"]),
            ("contexts", &["name"]),
            ("operators", &["name", "kind"]),
            ("entries", &["sequence"]),
            (
                "items",
                &["workerId", "execution.executionId", "executionId"],
            ),
            ("versions", &["version", "workflowVersion"]),
        ];
        const KEYS: &[&str] = &[
            "commandId",
            "execution.execution.executionId",
            "execution.executionId",
            "summary.execution.executionId",
            "executionId",
            "scheduleId",
            "batchId",
            "batch.batchId",
            "migrationId",
            "previewId",
            "currentContext",
            "name",
            "digest",
            "workflowId",
        ];
        for (list, keys) in LIST_KEYS {
            if let Some(rows) = value.get(list).and_then(Value::as_array) {
                return rows
                    .iter()
                    .filter_map(|row| {
                        keys.iter()
                            .map(|key| row.text_at(key))
                            .find(|text| !text.is_empty())
                    })
                    .map(|text| printable(&text))
                    .collect();
            }
        }
        KEYS.iter()
            .map(|key| value.text_at(key))
            .find(|text| !text.is_empty())
            .map(|text| printable(&text))
            .into_iter()
            .collect()
    }

    /// Protocol fields that carry a JSON document arrive as bytes.
    fn decode_document(key: &str, value: &Value) -> Option<Value> {
        if !key.ends_with("Json") {
            return None;
        }
        let bytes = value
            .as_array()?
            .iter()
            .map(|byte| byte.as_u64().and_then(|byte| u8::try_from(byte).ok()))
            .collect::<Option<Vec<_>>>()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// Names the numeric states of the control protocol.
    fn status_name(owner: &Value, status: &str) -> String {
        let names: &[&str] = if owner.get("scheduleId").is_some() {
            &["unknown", "active", "paused", "deleted"]
        } else if owner.get("commandId").is_some() {
            &["unknown", "accepted", "applied", "duplicate", "rejected"]
        } else {
            &[]
        };
        match status {
            "true" => "valid".into(),
            "false" => "invalid".into(),
            _ => status
                .parse::<usize>()
                .ok()
                .and_then(|index| names.get(index))
                .map_or_else(|| status.to_ascii_lowercase(), |name| (*name).to_owned()),
        }
    }

    /// Turns a JSON key such as `workflowId` into `Workflow ID`.
    fn label(key: &str) -> String {
        let key = key.strip_suffix("Json").unwrap_or(key);
        let mut words = String::new();
        for character in key.chars() {
            if character.is_ascii_uppercase() && !words.is_empty() {
                words.push(' ');
                words.push(character.to_ascii_lowercase());
            } else if words.is_empty() {
                words.extend(character.to_uppercase());
            } else {
                words.push(character);
            }
        }
        words
            .split(' ')
            .map(|word| match word {
                "id" | "Id" => "ID",
                other => other,
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// Reads command data. Missing values are empty instead of errors.
pub trait JsonText {
    /// Reads a dotted path as text.
    fn text_at(&self, path: &str) -> String;
    fn time_at(&self, path: &str) -> Option<DateTime<Utc>>;
    fn list_at(&self, key: &str) -> &[Value];
    fn text(&self) -> String;
    fn is_blank(&self) -> bool;
}

impl JsonText for Value {
    fn text_at(&self, path: &str) -> String {
        path.split('.')
            .try_fold(self, |value, key| value.get(key))
            .map(Self::text)
            .unwrap_or_default()
    }

    fn time_at(&self, path: &str) -> Option<DateTime<Utc>> {
        DateTime::parse_from_rfc3339(&self.text_at(path))
            .ok()
            .map(|time| time.to_utc())
    }

    fn list_at(&self, key: &str) -> &[Value] {
        self.get(key)
            .and_then(Self::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    fn text(&self) -> String {
        match self {
            Self::Null => String::new(),
            Self::String(text) => text.clone(),
            Self::Array(items)
                if items
                    .iter()
                    .all(|item| !item.is_object() && !item.is_array()) =>
            {
                items.iter().map(Self::text).collect::<Vec<_>>().join(", ")
            }
            other => other.to_string(),
        }
    }

    fn is_blank(&self) -> bool {
        match self {
            Self::Null => true,
            Self::String(text) => text.is_empty(),
            Self::Array(items) => items.is_empty(),
            Self::Object(fields) => fields.values().all(Self::is_blank),
            Self::Bool(_) | Self::Number(_) => false,
        }
    }
}

/// A length of time, written for a person.
pub struct Elapsed(TimeDelta);

impl Elapsed {
    /// The time between `startedAt` and `finishedAt`, or until `now` while the work runs.
    pub fn of(owner: &Value, now: Option<DateTime<Utc>>) -> Option<Self> {
        let started = owner.time_at("startedAt")?;
        let end = owner.time_at("finishedAt").or(now)?;
        Some(Self(end - started))
    }

    /// A precise duration such as `420ms`, `1.4s` or `2m 05s`.
    pub fn precise(&self) -> String {
        let millis = self.0.num_milliseconds().max(0);
        let seconds = millis / 1_000;
        if millis < 1_000 {
            format!("{millis}ms")
        } else if seconds < 60 {
            format!("{seconds}.{}s", millis % 1_000 / 100)
        } else if seconds < 3_600 {
            format!("{}m {:02}s", seconds / 60, seconds % 60)
        } else {
            format!("{}h {:02}m", seconds / 3_600, seconds % 3_600 / 60)
        }
    }

    /// A rough age such as `12s`, `3m`, `5h` or `2d`.
    fn rough(&self) -> String {
        let seconds = self.0.num_seconds();
        match seconds {
            ..60 => format!("{seconds}s"),
            60..3_600 => format!("{}m", seconds / 60),
            3_600..86_400 => format!("{}h", seconds / 3_600),
            _ => format!("{}d", seconds / 86_400),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeDelta, Utc};
    use serde_json::json;

    use crate::ui::status::Tone;
    use crate::ui::terminal::Terminal;
    use crate::ui::view::{Elapsed, JsonText, View};

    fn now() -> DateTime<Utc> {
        json!({"at": "2026-12-27T12:00:00Z"})
            .time_at("at")
            .expect("time")
    }

    fn person() -> Terminal {
        Terminal {
            decorated: true,
            ..Terminal::piped()
        }
    }

    fn executions() -> serde_json::Value {
        json!({"executions": [
            {
                "execution": {"executionId": "exec-1"}, "workflowId": "orders", "status": "RUNNING",
                "startedAt": "2026-12-27T11:59:48Z", "finishedAt": "",
            },
            {
                "execution": {"executionId": "exec-2"}, "workflowId": "invoices", "status": "failed",
                "startedAt": "2026-12-27T11:52:00Z", "finishedAt": "2026-12-27T11:52:00.420Z",
            },
        ]})
    }

    #[test]
    fn executions_show_age_and_duration_and_keep_the_whole_id_last() {
        // Act
        let output = View::new(&person(), now()).render("execution list", &executions());

        // Assert
        assert_eq!(
            output,
            "STATUS     WORKFLOW  STARTED  DURATION  EXECUTION\n\
             \u{25cf} running  orders    12s ago  12.0s     exec-1\n\
             \u{2717} failed   invoices  8m ago   420ms     exec-2"
        );
    }

    #[test]
    fn a_pipe_gets_absolute_times_and_no_moving_values() {
        // Act
        let output = View::new(&Terminal::piped(), now()).render("execution list", &executions());

        // Assert
        assert!(output.contains("running\torders\t2026-12-27T11:59:48Z\t\texec-1"));
        assert!(output.contains("failed\tinvoices\t2026-12-27T11:52:00Z\t420ms\texec-2"));
    }

    #[test]
    fn an_empty_list_says_so_to_a_person_and_keeps_its_header_in_a_pipe() {
        // Arrange
        let empty = json!({"executions": []});

        // Act and assert
        assert_eq!(
            View::new(&person(), now()).render("execution list", &empty),
            "No executions found."
        );
        assert_eq!(
            View::new(&Terminal::piped(), now()).render("execution list", &empty),
            "STATUS\tWORKFLOW\tSTARTED\tDURATION\tEXECUTION"
        );
    }

    #[test]
    fn unknown_data_becomes_labels_instead_of_json() {
        // Arrange
        let receipt = json!({
            "scope": {"organization": "acme"}, "principalAvailable": false, "principal": null,
            "commandId": "retry-1", "receipt": {"commandId": "retry-1", "status": 2},
        });

        // Act
        let output = View::new(&person(), now()).render("execution retry", &receipt);

        // Assert
        assert!(output.contains("Command ID  retry-1"));
        assert!(output.contains("\u{2713} applied"));
        assert!(!output.contains('{') && !output.contains("acme"));
    }

    #[test]
    fn protocol_documents_are_decoded_from_bytes() {
        // Arrange
        let detail = json!({
            "summary": {"execution": {"executionId": "exec-1"}, "status": "succeeded"},
            "redactedViewJson": b"{}".to_vec(), "outputJson": b"{\"total\":3}".to_vec(),
        });

        // Act
        let output = View::new(&person(), now()).render("execution get", &detail);

        // Assert
        assert!(output.contains("exec-1"));
        assert!(output.contains("Output     {\"total\":3}"));
        assert!(!output.contains("123, 34"));
    }

    #[test]
    fn a_trace_shows_the_last_attempt_of_each_node() {
        // Arrange
        let trace = json!({"edges": [], "nodes": [{
            "nodeId": "charge", "status": "failed",
            "attempts": [{"errorCode": "HTTP_503", "errorPhase": "node_run", "retryDecision": "exhausted"}],
        }]});

        // Act
        let output = View::new(&Terminal::piped(), now()).render("execution trace", &trace);

        // Assert
        assert!(output.contains("failed\tcharge\t1\t\tHTTP_503\tnode_run\texhausted"));
    }

    #[test]
    fn an_explanation_covers_failures_skips_compensation_and_readiness() {
        // Arrange
        let value = json!({
            "execution": {"execution": {"executionId": "exec-1"}},
            "terminal": {"status": "failed", "traceId": "trace-1"},
            "failedNodes": [{"nodeId": "charge", "attempts": [{
                "attempt": 1, "status": "failed", "errorCode": "HTTP_503",
                "retryDecision": "retry", "input": {"orderId": 42},
            }]}],
            "skippedNodes": [{"nodeId": "ship", "skipReason": {"kind": "upstream_skipped"}}],
            "compensatedNodes": [{"nodeId": "reserve", "compensatedBy": "release"}],
            "trace": {"nodes": []},
            "readiness": {"nodes": [{"node": "confirm", "state": "waiting", "terms": {"upstream": "wait"}}]},
        });

        // Act
        let output = View::new(&Terminal::piped(), now()).render("execution explain", &value);

        // Assert
        assert!(output.contains("Execution\texec-1"));
        assert!(output.contains("Failed node charge\n  Attempt 1\tfailed  HTTP_503  retry"));
        assert!(output.contains("Input (redacted)\t{\"orderId\":42}"));
        assert!(output.contains("ship\t{\"kind\":\"upstream_skipped\"}"));
        assert!(output.contains("reserve\tby release"));
        assert!(output.contains("confirm\twaiting"));
    }

    #[test]
    fn a_package_shows_its_result_and_its_operators() {
        // Arrange
        let package = json!({
            "packageId": "greeter", "valid": true,
            "operators": [{"kind": "ACME.GREETER:HELLO", "label": "Hello", "description": "Greets."}],
        });

        // Act
        let output = View::new(&Terminal::piped(), now()).render("plugin validate", &package);

        // Assert
        assert!(output.contains("Package ID\tgreeter"));
        assert!(output.contains("Valid\t"));
        assert!(output.contains("ACME.GREETER:HELLO\tHello\tGreets."));
        assert!(
            View::new(&Terminal::piped(), now())
                .render(
                    "plugin install",
                    &json!({"root": "/plugins", "package": package})
                )
                .ends_with(&output)
        );
    }

    #[test]
    fn the_operators_of_an_organization_show_their_kind() {
        // Arrange
        let allowed = json!({
            "organization": "acme", "revision": 3,
            "operators": [{"kind": "FLEKTOR.HTTP:REQUEST", "packageId": "http"}],
        });

        // Act
        let output = View::new(&Terminal::piped(), now()).render("host operators get", &allowed);

        // Assert
        assert!(output.contains("acme"));
        assert!(output.contains("FLEKTOR.HTTP:REQUEST"));
        assert_eq!(View::identifiers(&allowed), ["FLEKTOR.HTTP:REQUEST"]);
    }

    #[test]
    fn identifiers_are_one_per_row_or_the_result_name() {
        assert_eq!(View::identifiers(&executions()), ["exec-1", "exec-2"]);
        assert_eq!(
            View::identifiers(&json!({"execution": {"execution": {"executionId": "exec-3"}}})),
            ["exec-3"]
        );
        assert!(View::identifiers(&json!({"count": 2})).is_empty());
    }

    #[test]
    fn durations_and_final_statuses_follow_the_documented_forms() {
        assert_eq!(Elapsed(TimeDelta::milliseconds(420)).precise(), "420ms");
        assert_eq!(Elapsed(TimeDelta::milliseconds(1_450)).precise(), "1.4s");
        assert_eq!(Elapsed(TimeDelta::seconds(125)).precise(), "2m 05s");
        assert_eq!(Tone::finished("SUCCEEDED"), Some(true));
        assert_eq!(Tone::finished("cancelled"), Some(false));
        assert_eq!(Tone::finished("paused"), None);
    }
}
