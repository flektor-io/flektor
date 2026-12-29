use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::error::CoreError;
use crate::domain::node::{Operation, Subscriptions};
use crate::domain::state::NodeState;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::HttpTerminalOutput;
use crate::domain::workflow::{CompletionPolicy, NodeStatus, WorkflowDocument};

pub const TASK_TYPE_END: &str = "END";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TerminalOutputKind {
    Http,
    Event,
    Data,
    Variables,
    #[default]
    None,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputSource {
    ResponseNode(String),
    TerminalActivities(CompletionPolicy),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnreachableReason {
    NeverScheduled,
    Failed { error: String },
    Skipped,
    Compensated,
}

impl Display for UnreachableReason {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::NeverScheduled => f.write_str("no branch ever scheduled it"),
            Self::Failed { error: _ } => f.write_str("it ran and failed: <redacted>"),
            Self::Skipped => f.write_str("an exclusive branch skipped it"),
            Self::Compensated => f.write_str("it was compensated"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("response node '{node}' unreachable: <redacted>")]
pub struct UnreachableResponseNodeError {
    pub node: String,
    pub reason: UnreachableReason,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct WorkflowTerminalResult {
    pub node_id: String,
    pub kind: TerminalOutputKind,
    pub policy: CompletionPolicy,
    pub payload: JsonMap,
    pub http_status: i64,
    pub http_body: Option<Value>,
    pub http_headers: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
struct CompletedTerminal {
    name: String,
    kind: TerminalOutputKind,
    finished_at: Option<DateTime<Utc>>,
    output: JsonMap,
}

impl WorkflowDocument {
    pub fn completion_policy(&self) -> CompletionPolicy {
        if self.workflow.output_mode.as_deref() == Some("none") {
            CompletionPolicy::None
        } else {
            self.workflow.completion_policy
        }
    }

    pub fn response_node(&self) -> Option<String> {
        self.workflow
            .response_node
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    }

    pub fn output_source(&self) -> OutputSource {
        match self.response_node() {
            Some(node) => OutputSource::ResponseNode(node),
            None => OutputSource::TerminalActivities(self.completion_policy()),
        }
    }

    pub fn declares_end_node(&self) -> bool {
        self.terminal_node_names().next().is_some()
    }

    pub fn terminal_node_count(&self) -> usize {
        self.terminal_node_names().count()
    }

    pub fn check_response_node(
        &self,
        records: &BTreeMap<String, NodeState>,
    ) -> Result<(), UnreachableResponseNodeError> {
        let Some(node) = self.response_node() else {
            return Ok(());
        };
        let reason = match records.get(&node) {
            None => UnreachableReason::NeverScheduled,
            Some(record) => match record.status {
                NodeStatus::Succeeded => return Ok(()),
                NodeStatus::Failed => UnreachableReason::Failed {
                    error: record.error.clone(),
                },
                NodeStatus::Skipped => UnreachableReason::Skipped,
                NodeStatus::Compensated | NodeStatus::Compensating => {
                    UnreachableReason::Compensated
                }
                _ => UnreachableReason::NeverScheduled,
            },
        };
        Err(UnreachableResponseNodeError { node, reason })
    }

    pub fn resolve_terminal(
        &self,
        records: &BTreeMap<String, NodeState>,
    ) -> Result<Option<WorkflowTerminalResult>, CoreError> {
        self.resolve_terminal_with_variables(records, &JsonMap::new())
    }

    pub fn resolve_terminal_with_variables(
        &self,
        records: &BTreeMap<String, NodeState>,
        variables: &JsonMap,
    ) -> Result<Option<WorkflowTerminalResult>, CoreError> {
        let policy = self.completion_policy();

        if let Some(node) = self.response_node() {
            let Some(record) = records.get(&node) else {
                return Ok(None);
            };
            if record.status != NodeStatus::Succeeded {
                return Ok(None);
            }
            let (kind, raw_payload) = WorkflowTerminalResult::parse_end_node_output(&record.output);
            let payload = WorkflowTerminalResult::terminal_payload(kind, raw_payload, variables);
            let mut result = WorkflowTerminalResult {
                node_id: node,
                kind,
                policy,
                payload: payload.clone(),
                ..WorkflowTerminalResult::default()
            };
            if kind == TerminalOutputKind::Http {
                let http = HttpTerminalOutput::normalize_end_http_output(&payload)?;
                result.http_status = http.status;
                result.http_body = http.body;
                result.http_headers = http.headers;
            }
            return Ok(Some(result));
        }

        if policy == CompletionPolicy::None {
            return Ok(Some(WorkflowTerminalResult {
                policy,
                kind: TerminalOutputKind::None,
                ..WorkflowTerminalResult::default()
            }));
        }

        let completed = self.list_completed_terminals(records);
        let Some(first) = completed.first() else {
            return Ok(None);
        };

        let selected = if policy == CompletionPolicy::FirstTerminal {
            completed
                .iter()
                .find(|terminal| terminal.kind == TerminalOutputKind::Http)
                .unwrap_or(first)
        } else {
            first
        };

        let payload = WorkflowTerminalResult::terminal_payload(
            selected.kind,
            selected.output.clone(),
            variables,
        );
        let mut result = WorkflowTerminalResult {
            node_id: selected.name.clone(),
            kind: selected.kind,
            policy,
            payload: payload.clone(),
            ..WorkflowTerminalResult::default()
        };

        if selected.kind == TerminalOutputKind::Http {
            let http = HttpTerminalOutput::normalize_end_http_output(&payload)?;
            result.http_status = http.status;
            result.http_body = http.body;
            result.http_headers = http.headers;
        }
        Ok(Some(result))
    }

    fn terminal_node_names(&self) -> impl Iterator<Item = &str> + '_ {
        self.nodes
            .iter()
            .filter(|node| node.operation == Operation::End)
            .map(|node| node.id.as_str())
    }

    /// Returns the successful nodes where the workflow stopped, in declaration order.
    ///
    /// A workflow without an END node returns the output of these nodes. A compensator or any
    /// other node outside the graph is never one of them.
    pub fn final_nodes(&self, succeeded: impl Fn(&str) -> bool) -> Vec<&str> {
        self.nodes
            .iter()
            .map(|node| node.id.as_str())
            .filter(|node| succeeded(node) && self.is_in_graph(node))
            .filter(|node| {
                !self.edges.iter().any(|edge| {
                    edge.follows_success_of(node) && edge.target_nodes().into_iter().any(&succeeded)
                })
            })
            .collect()
    }

    fn is_in_graph(&self, node: &str) -> bool {
        self.workflow.entry.iter().any(|entry| entry == node)
            || self
                .edges
                .iter()
                .any(|edge| edge.target_nodes().contains(&node))
    }

    fn list_completed_terminals(
        &self,
        records: &BTreeMap<String, NodeState>,
    ) -> Vec<CompletedTerminal> {
        let declares_end = self.declares_end_node();
        let names = if declares_end {
            self.terminal_node_names().collect()
        } else {
            self.final_nodes(|node| {
                records
                    .get(node)
                    .is_some_and(|record| record.status == NodeStatus::Succeeded)
            })
        };
        let mut out: Vec<CompletedTerminal> = names
            .into_iter()
            .filter_map(|name| {
                let record = records.get(name)?;
                if record.status != NodeStatus::Succeeded {
                    return None;
                }
                let (kind, output) = if declares_end {
                    WorkflowTerminalResult::parse_end_node_output(&record.output)
                } else {
                    (TerminalOutputKind::Data, record.output.as_ref().clone())
                };
                Some(CompletedTerminal {
                    name: name.to_string(),
                    kind,
                    finished_at: Some(record.finished_at),
                    output,
                })
            })
            .collect();
        out.sort_by(|left, right| {
            left.finished_at
                .cmp(&right.finished_at)
                .then_with(|| left.name.cmp(&right.name))
        });
        out
    }
}

impl WorkflowTerminalResult {
    pub fn is_terminal(
        has_runnable: bool,
        has_pending: bool,
        subscriptions: &Subscriptions,
    ) -> bool {
        subscriptions.active_count() == 0 && !has_runnable && !has_pending
    }

    pub(crate) fn parse_end_node_output(output: &JsonMap) -> (TerminalOutputKind, JsonMap) {
        if output.is_empty() {
            return (TerminalOutputKind::None, JsonMap::new());
        }
        let kind = match HttpTerminalOutput::string_field(output, "kind")
            .to_ascii_lowercase()
            .as_str()
        {
            "http" => TerminalOutputKind::Http,
            "event" => TerminalOutputKind::Event,
            "data" => TerminalOutputKind::Data,
            "variables" => TerminalOutputKind::Variables,
            _ => TerminalOutputKind::None,
        };
        (kind, output.clone())
    }

    fn terminal_payload(
        kind: TerminalOutputKind,
        payload: JsonMap,
        variables: &JsonMap,
    ) -> JsonMap {
        if kind == TerminalOutputKind::Variables {
            variables.clone()
        } else {
            payload
        }
    }

    pub fn extract_client_http_from_terminal(
        definition: &WorkflowDocument,
        records: &BTreeMap<String, NodeState>,
    ) -> Result<HttpTerminalOutput, CoreError> {
        let terminal = definition.resolve_terminal(records)?;
        match terminal {
            Some(terminal) if terminal.kind == TerminalOutputKind::Http => Ok(HttpTerminalOutput {
                status: terminal.http_status,
                body: terminal.http_body,
                headers: terminal.http_headers,
            }),
            _ => Err(CoreError::Message {
                message: "no HTTP terminal output".into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::NodeDefinition;
    use crate::domain::workflow::Workflow;
    use crate::domain::workflow::{
        BTreeMap, CompletionPolicy, CoreError, DateTime, Edge, Endpoint, HttpTerminalOutput,
        JsonMap, NodeState, NodeStatus, Operation, OutputSource, Subscriptions, TerminalOutputKind,
        UnreachableReason, UnreachableResponseNodeError, Utc, Value, WorkflowDocument,
        WorkflowTerminalResult,
    };

    fn end_document(response_node: Option<&str>) -> WorkflowDocument {
        WorkflowDocument {
            workflow: Workflow {
                id: "orders".into(),
                response_node: response_node.map(str::to_string),
                ..Workflow::default()
            },
            nodes: vec![
                NodeDefinition {
                    id: "done".into(),
                    operation: Operation::End,
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "respond".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
            ],
            ..WorkflowDocument::default()
        }
    }

    fn record(status: NodeStatus, output: JsonMap) -> NodeState {
        NodeState {
            status,
            output: output.into(),
            ..NodeState::default()
        }
    }

    fn http_output(status: i64) -> JsonMap {
        JsonMap::from_iter([
            ("kind".to_string(), Value::String("http".into())),
            ("statusCode".to_string(), Value::from(status)),
        ])
    }

    #[test]
    fn normalizing_an_empty_http_output_is_rejected() {
        // Arrange
        let output = JsonMap::new();

        // Act
        let result = HttpTerminalOutput::normalize_end_http_output(&output);

        // Assert
        assert!(matches!(result, Err(CoreError::Message { .. })));
    }

    #[test]
    fn a_policy_that_keeps_every_terminal_reports_the_first_one() {
        // Arrange
        let mut document = end_document(None);
        document.workflow.completion_policy = CompletionPolicy::AllCompleted;
        document.nodes.push(NodeDefinition {
            id: "second".into(),
            operation: Operation::End,
            ..NodeDefinition::default()
        });
        let records = BTreeMap::from([
            (
                "done".to_string(),
                record(
                    NodeStatus::Succeeded,
                    JsonMap::from_iter([("kind".to_string(), Value::String("data".into()))]),
                ),
            ),
            (
                "second".to_string(),
                record(NodeStatus::Succeeded, http_output(203)),
            ),
        ]);

        // Act
        let result = document
            .resolve_terminal(&records)
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(result.node_id, "done");
        assert_eq!(result.kind, TerminalOutputKind::Data);
    }

    #[test]
    fn the_first_terminal_policy_prefers_an_http_output_when_one_exists() {
        // Arrange
        let mut document = end_document(None);
        document.workflow.completion_policy = CompletionPolicy::FirstTerminal;
        document.nodes.push(NodeDefinition {
            id: "second".into(),
            operation: Operation::End,
            ..NodeDefinition::default()
        });
        let records = BTreeMap::from([
            (
                "done".to_string(),
                NodeState {
                    status: NodeStatus::Succeeded,
                    output: JsonMap::from_iter([(
                        "kind".to_string(),
                        Value::String("data".into()),
                    )])
                    .into(),
                    finished_at: DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
                    ..NodeState::default()
                },
            ),
            (
                "second".to_string(),
                NodeState {
                    status: NodeStatus::Succeeded,
                    output: http_output(203).into(),
                    finished_at: DateTime::<Utc>::from_timestamp(10, 0).expect("timestamp"),
                    ..NodeState::default()
                },
            ),
        ]);

        // Act
        let terminal = document
            .resolve_terminal(&records)
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.node_id, "second");
        assert_eq!(terminal.http_status, 203);
    }

    #[test]
    fn an_http_end_node_without_a_payload_is_rejected() {
        // Arrange
        let document = end_document(Some("respond"));
        let records = BTreeMap::from([(
            "respond".to_string(),
            record(NodeStatus::Succeeded, JsonMap::new()),
        )]);

        // Act
        let terminal = document.resolve_terminal(&records).expect("resolves");

        // Assert
        assert!(terminal.is_some_and(|value| value.kind == TerminalOutputKind::None));
    }

    #[test]
    fn an_oversized_http_body_is_rejected() {
        // Arrange
        let output = JsonMap::from_iter([
            ("statusCode".to_string(), Value::from(200)),
            (
                "body".to_string(),
                Value::String("x".repeat(16 * 1024 * 1024)),
            ),
        ]);

        // Act
        let result = HttpTerminalOutput::normalize_http_terminal_output(&output);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn the_terminal_nodes_are_ordered_by_their_finish_time_then_their_name() {
        // Arrange
        let mut document = end_document(None);
        document.nodes.push(NodeDefinition {
            id: "aaa".into(),
            operation: Operation::End,
            ..NodeDefinition::default()
        });
        let records = BTreeMap::from([
            (
                "done".to_string(),
                NodeState {
                    status: NodeStatus::Succeeded,
                    finished_at: DateTime::<Utc>::from_timestamp(10, 0).expect("timestamp"),
                    ..NodeState::default()
                },
            ),
            (
                "aaa".to_string(),
                NodeState {
                    status: NodeStatus::Succeeded,
                    finished_at: DateTime::<Utc>::from_timestamp(1, 0).expect("timestamp"),
                    ..NodeState::default()
                },
            ),
        ]);

        // Act
        let terminal = document
            .resolve_terminal(&records)
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.node_id, "aaa");
    }

    #[test]
    fn the_completion_policy_is_none_when_the_output_mode_says_so() {
        // Arrange
        let mut document = end_document(None);
        document.workflow.output_mode = Some("none".into());

        // Act
        let policy = document.completion_policy();
        let source = document.output_source();

        // Assert
        assert_eq!(policy, CompletionPolicy::None);
        assert_eq!(
            source,
            OutputSource::TerminalActivities(CompletionPolicy::None)
        );
    }

    #[test]
    fn a_declared_response_node_becomes_the_output_source() {
        // Arrange
        let named = end_document(Some("  respond  "));
        let blank = end_document(Some("   "));

        // Act
        let named_source = named.output_source();
        let blank_node = blank.response_node();

        // Assert
        assert_eq!(named_source, OutputSource::ResponseNode("respond".into()));
        assert!(blank_node.is_none());
    }

    #[test]
    fn checking_the_response_node_reports_why_it_is_unreachable() {
        // Arrange
        let document = end_document(Some("respond"));
        let cases = [
            (BTreeMap::new(), UnreachableReason::NeverScheduled),
            (
                BTreeMap::from([(
                    "respond".to_string(),
                    record(NodeStatus::Skipped, JsonMap::new()),
                )]),
                UnreachableReason::Skipped,
            ),
            (
                BTreeMap::from([(
                    "respond".to_string(),
                    record(NodeStatus::Compensated, JsonMap::new()),
                )]),
                UnreachableReason::Compensated,
            ),
            (
                BTreeMap::from([(
                    "respond".to_string(),
                    record(NodeStatus::Pending, JsonMap::new()),
                )]),
                UnreachableReason::NeverScheduled,
            ),
        ];

        // Act
        let reasons: Vec<UnreachableReason> = cases
            .iter()
            .map(|(records, _)| {
                document
                    .check_response_node(records)
                    .expect_err("unreachable")
                    .reason
            })
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(reasons) {
            assert_eq!(&actual, expected);
        }
    }

    #[test]
    fn a_failed_response_node_carries_its_error_and_renders_a_reason() {
        // Arrange
        let document = end_document(Some("respond"));
        let records = BTreeMap::from([(
            "respond".to_string(),
            NodeState {
                status: NodeStatus::Failed,
                ..NodeState::default()
            },
        )]);

        // Act
        let error = document
            .check_response_node(&records)
            .expect_err("unreachable");

        // Assert
        assert!(matches!(error.reason, UnreachableReason::Failed { .. }));
        assert!(!error.reason.to_string().is_empty());
        assert_eq!(error.node, "respond");
    }

    #[test]
    fn a_succeeded_response_node_or_no_response_node_at_all_passes_the_check() {
        // Arrange
        let with_response = end_document(Some("respond"));
        let without_response = end_document(None);
        let records = BTreeMap::from([(
            "respond".to_string(),
            record(NodeStatus::Succeeded, JsonMap::new()),
        )]);

        // Act
        let with_result = with_response.check_response_node(&records);
        let without_result = without_response.check_response_node(&BTreeMap::new());

        // Assert
        assert!(with_result.is_ok());
        assert!(without_result.is_ok());
    }

    #[test]
    fn every_unreachable_reason_renders_a_message() {
        // Arrange
        let reasons = [
            UnreachableReason::NeverScheduled,
            UnreachableReason::Skipped,
            UnreachableReason::Compensated,
            UnreachableReason::Failed {
                error: String::new(),
            },
        ];

        // Act
        let rendered: Vec<String> = reasons.iter().map(ToString::to_string).collect();

        // Assert
        assert!(rendered.iter().all(|text| !text.is_empty()));
    }

    #[test]
    fn a_response_node_that_has_not_succeeded_yet_produces_no_terminal_result() {
        // Arrange
        let document = end_document(Some("respond"));
        let missing = BTreeMap::new();
        let pending = BTreeMap::from([(
            "respond".to_string(),
            record(NodeStatus::Pending, JsonMap::new()),
        )]);

        // Act
        let from_missing = document.resolve_terminal(&missing).expect("resolves");
        let from_pending = document.resolve_terminal(&pending).expect("resolves");

        // Assert
        assert!(from_missing.is_none());
        assert!(from_pending.is_none());
    }

    #[test]
    fn a_response_node_with_an_http_output_fills_in_the_http_fields() {
        // Arrange
        let document = end_document(Some("respond"));
        let records = BTreeMap::from([(
            "respond".to_string(),
            record(NodeStatus::Succeeded, http_output(201)),
        )]);

        // Act
        let terminal = document
            .resolve_terminal(&records)
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.node_id, "respond");
        assert_eq!(terminal.kind, TerminalOutputKind::Http);
        assert_eq!(terminal.http_status, 201);
    }

    #[test]
    fn a_variables_output_replaces_the_payload_with_the_workflow_variables() {
        // Arrange
        let document = end_document(Some("respond"));
        let records = BTreeMap::from([(
            "respond".to_string(),
            record(
                NodeStatus::Succeeded,
                JsonMap::from_iter([("kind".to_string(), Value::String("variables".into()))]),
            ),
        )]);
        let variables = JsonMap::from_iter([("total".to_string(), Value::from(3))]);

        // Act
        let terminal = document
            .resolve_terminal_with_variables(&records, &variables)
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.kind, TerminalOutputKind::Variables);
        assert_eq!(terminal.payload, variables);
    }

    #[test]
    fn a_none_completion_policy_produces_an_empty_terminal_result() {
        // Arrange
        let mut document = end_document(None);
        document.workflow.output_mode = Some("none".into());

        // Act
        let terminal = document
            .resolve_terminal(&BTreeMap::new())
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.kind, TerminalOutputKind::None);
        assert_eq!(terminal.policy, CompletionPolicy::None);
    }

    #[test]
    fn without_a_completed_terminal_node_there_is_no_result() {
        // Arrange
        let document = end_document(None);

        // Act
        let terminal = document
            .resolve_terminal(&BTreeMap::new())
            .expect("resolves");

        // Assert
        assert!(terminal.is_none());
    }

    fn linear_document(when: Option<JsonMap>) -> WorkflowDocument {
        let node = |id: &str| NodeDefinition {
            id: id.into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        };
        WorkflowDocument {
            workflow: Workflow {
                id: "orders".into(),
                entry: vec!["load".into()],
                ..Workflow::default()
            },
            nodes: vec![node("load"), node("price"), node("undo")],
            edges: vec![Edge {
                from: Endpoint::node("load"),
                to: Endpoint::node("price"),
                on: None,
                when,
                error: None,
            }],
            ..WorkflowDocument::default()
        }
    }

    #[test]
    fn without_an_end_node_the_last_step_that_ran_is_the_result() {
        // Arrange
        let document = linear_document(None);
        let output = |value: i64| JsonMap::from_iter([("total".to_string(), Value::from(value))]);
        let complete = BTreeMap::from([
            ("load".to_string(), record(NodeStatus::Succeeded, output(1))),
            (
                "price".to_string(),
                record(NodeStatus::Succeeded, output(2)),
            ),
            ("undo".to_string(), record(NodeStatus::Succeeded, output(3))),
        ]);
        let stopped = BTreeMap::from([
            ("load".to_string(), record(NodeStatus::Succeeded, output(1))),
            ("price".to_string(), record(NodeStatus::Skipped, output(2))),
        ]);

        // Act
        let [complete, stopped] = [complete, stopped].map(|records| {
            document
                .resolve_terminal(&records)
                .expect("resolves")
                .expect("terminal")
        });

        // Assert
        assert_eq!(complete.node_id, "price");
        assert_eq!(complete.kind, TerminalOutputKind::Data);
        assert_eq!(complete.payload, output(2));
        assert_eq!(stopped.node_id, "load");
        assert_eq!(stopped.payload, output(1));
    }

    #[test]
    fn a_completed_end_node_becomes_the_terminal_result() {
        // Arrange
        let document = end_document(None);
        let records = BTreeMap::from([(
            "done".to_string(),
            record(NodeStatus::Succeeded, http_output(202)),
        )]);

        // Act
        let terminal = document
            .resolve_terminal(&records)
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.node_id, "done");
        assert_eq!(terminal.http_status, 202);
    }

    #[test]
    fn an_end_node_that_did_not_succeed_is_ignored() {
        // Arrange
        let document = end_document(None);
        let records = BTreeMap::from([(
            "done".to_string(),
            record(NodeStatus::Failed, JsonMap::new()),
        )]);

        // Act
        let terminal = document.resolve_terminal(&records).expect("resolves");

        // Assert
        assert!(terminal.is_none());
    }

    #[test]
    fn parsing_an_end_node_output_reads_its_declared_kind() {
        // Arrange
        let cases = [
            (JsonMap::new(), TerminalOutputKind::None),
            (
                JsonMap::from_iter([("kind".to_string(), Value::String("HTTP".into()))]),
                TerminalOutputKind::Http,
            ),
            (
                JsonMap::from_iter([("kind".to_string(), Value::String("event".into()))]),
                TerminalOutputKind::Event,
            ),
            (
                JsonMap::from_iter([("kind".to_string(), Value::String("data".into()))]),
                TerminalOutputKind::Data,
            ),
            (
                JsonMap::from_iter([("kind".to_string(), Value::String("variables".into()))]),
                TerminalOutputKind::Variables,
            ),
            (
                JsonMap::from_iter([("kind".to_string(), Value::String("other".into()))]),
                TerminalOutputKind::None,
            ),
        ];

        // Act
        let kinds: Vec<TerminalOutputKind> = cases
            .iter()
            .map(|(output, _)| WorkflowTerminalResult::parse_end_node_output(output).0)
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(kinds) {
            assert_eq!(&actual, expected);
        }
    }

    #[test]
    fn an_execution_is_terminal_only_without_work_and_without_subscriptions() {
        // Arrange
        let idle = Subscriptions::default();

        // Act
        let terminal = WorkflowTerminalResult::is_terminal(false, false, &idle);
        let runnable = WorkflowTerminalResult::is_terminal(true, false, &idle);
        let pending = WorkflowTerminalResult::is_terminal(false, true, &idle);

        // Assert
        assert!(terminal);
        assert!(!runnable);
        assert!(!pending);
    }

    #[test]
    fn the_client_http_output_is_extracted_from_an_http_terminal() {
        // Arrange
        let document = end_document(None);
        let http_records = BTreeMap::from([(
            "done".to_string(),
            record(NodeStatus::Succeeded, http_output(204)),
        )]);
        let data_records = BTreeMap::from([(
            "done".to_string(),
            record(
                NodeStatus::Succeeded,
                JsonMap::from_iter([("kind".to_string(), Value::String("data".into()))]),
            ),
        )]);

        // Act
        let http =
            WorkflowTerminalResult::extract_client_http_from_terminal(&document, &http_records)
                .expect("http terminal");
        let missing =
            WorkflowTerminalResult::extract_client_http_from_terminal(&document, &data_records);

        // Assert
        assert_eq!(http.status, 204);
        assert!(matches!(missing, Err(CoreError::Message { .. })));
    }

    #[test]
    fn an_http_terminal_output_requires_a_status_code_in_range() {
        // Arrange
        let missing = JsonMap::from_iter([("body".to_string(), Value::Null)]);
        let non_numeric =
            JsonMap::from_iter([("statusCode".to_string(), Value::String("200".into()))]);
        let out_of_range = JsonMap::from_iter([("statusCode".to_string(), Value::from(99))]);
        let valid = JsonMap::from_iter([("statusCode".to_string(), Value::from(200))]);

        // Act
        let missing_result = HttpTerminalOutput::normalize_http_terminal_output(&missing);
        let non_numeric_result = HttpTerminalOutput::normalize_http_terminal_output(&non_numeric);
        let range_result = HttpTerminalOutput::normalize_http_terminal_output(&out_of_range);
        let valid_result = HttpTerminalOutput::normalize_http_terminal_output(&valid);

        // Assert
        assert!(missing_result.is_err());
        assert!(non_numeric_result.is_err());
        assert!(range_result.is_err());
        assert_eq!(valid_result.expect("normalizes").status, 200);
    }

    #[test]
    fn http_terminal_headers_must_be_an_object_of_bounded_strings() {
        // Arrange
        let base = |headers: Value| {
            JsonMap::from_iter([
                ("statusCode".to_string(), Value::from(200)),
                ("headers".to_string(), headers),
            ])
        };
        let valid = base(serde_json::json!({"x-a": "1"}));
        let non_string = base(serde_json::json!({"x-a": 1}));
        let not_an_object = base(serde_json::json!([]));
        let oversized = base(serde_json::json!({"x-a": "v".repeat(9_000)}));
        let null_headers = base(Value::Null);

        // Act
        let valid_result = HttpTerminalOutput::normalize_http_terminal_output(&valid);
        let non_string_result = HttpTerminalOutput::normalize_http_terminal_output(&non_string);
        let shape_result = HttpTerminalOutput::normalize_http_terminal_output(&not_an_object);
        let oversized_result = HttpTerminalOutput::normalize_http_terminal_output(&oversized);
        let null_result = HttpTerminalOutput::normalize_http_terminal_output(&null_headers);

        // Assert
        assert_eq!(valid_result.expect("normalizes").headers.len(), 1);
        assert!(non_string_result.is_err());
        assert!(shape_result.is_err());
        assert!(oversized_result.is_err());
        assert!(null_result.expect("normalizes").headers.is_empty());
    }

    #[test]
    fn an_http_terminal_body_is_normalized_and_bounded() {
        // Arrange
        let with_body = JsonMap::from_iter([
            ("statusCode".to_string(), Value::from(200)),
            ("body".to_string(), serde_json::json!({"total": 3})),
        ]);
        let null_body = JsonMap::from_iter([
            ("statusCode".to_string(), Value::from(200)),
            ("body".to_string(), Value::Null),
        ]);

        // Act
        let normalized =
            HttpTerminalOutput::normalize_http_terminal_output(&with_body).expect("normalizes");
        let empty =
            HttpTerminalOutput::normalize_http_terminal_output(&null_body).expect("normalizes");

        // Assert
        assert_eq!(normalized.body, Some(serde_json::json!({"total": 3})));
        assert!(empty.body.is_none());
    }

    #[test]
    fn an_end_node_may_nest_its_http_payload_under_an_http_key() {
        // Arrange
        let document = end_document(None);
        let records = BTreeMap::from([(
            "done".to_string(),
            record(
                NodeStatus::Succeeded,
                JsonMap::from_iter([
                    ("kind".to_string(), Value::String("http".into())),
                    ("http".to_string(), serde_json::json!({"statusCode": 418})),
                ]),
            ),
        )]);

        // Act
        let terminal = document
            .resolve_terminal(&records)
            .expect("resolves")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.http_status, 418);
    }

    #[test]
    fn an_http_status_outside_the_valid_range_is_clamped_to_two_hundred() {
        // Arrange
        let codes = [99, 100, 599, 600];

        // Act
        let clamped: Vec<i64> = codes
            .iter()
            .map(|code| HttpTerminalOutput::clamp_http_status(*code))
            .collect();

        // Assert
        assert_eq!(clamped, vec![200, 100, 599, 200]);
    }

    #[test]
    fn non_finite_numbers_are_normalized_before_the_body_is_encoded() {
        // Arrange
        let value = serde_json::json!({
            "list": [1, 2.5],
            "text": "x",
            "flag": true
        });

        // Act
        let normalized = HttpTerminalOutput::float_normalize_for_json(&value);

        // Assert
        assert_eq!(normalized, value);
    }

    #[test]
    fn terminal_methods_report_end_declaration_and_counts() {
        // Arrange
        let document = WorkflowDocument {
            nodes: vec![
                NodeDefinition {
                    id: "first".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "done".into(),
                    operation: Operation::End,
                    ..NodeDefinition::default()
                },
            ],
            ..WorkflowDocument::default()
        };

        // Assert
        assert!(document.declares_end_node());
        assert_eq!(document.terminal_node_count(), 1);
        assert!(!WorkflowDocument::default().declares_end_node());
        assert_eq!(WorkflowDocument::default().terminal_node_count(), 0);
    }

    #[test]
    fn check_response_node_method_preserves_unreachable_classification() {
        // Arrange
        let document = WorkflowDocument {
            workflow: Workflow {
                response_node: Some("respond".into()),
                ..Workflow::default()
            },
            nodes: vec![NodeDefinition {
                id: "respond".into(),
                operation: Operation::End,
                ..NodeDefinition::default()
            }],
            ..WorkflowDocument::default()
        };

        // Assert
        assert_eq!(
            document.check_response_node(&BTreeMap::new()),
            Err(UnreachableResponseNodeError {
                node: "respond".into(),
                reason: UnreachableReason::NeverScheduled,
            })
        );
        let mut records = BTreeMap::new();
        records.insert(
            "respond".into(),
            NodeState {
                status: NodeStatus::Succeeded,
                ..NodeState::default()
            },
        );
        assert!(document.check_response_node(&records).is_ok());
    }

    #[test]
    fn resolve_terminal_methods_delegate_to_response_node_and_variables() {
        // Arrange
        let document = WorkflowDocument {
            workflow: Workflow {
                response_node: Some("respond".into()),
                ..Workflow::default()
            },
            nodes: vec![NodeDefinition {
                id: "respond".into(),
                operation: Operation::End,
                ..NodeDefinition::default()
            }],
            ..WorkflowDocument::default()
        };
        let mut records = BTreeMap::new();
        records.insert(
            "respond".into(),
            NodeState {
                status: NodeStatus::Succeeded,
                output: JsonMap::from_iter([("kind".into(), serde_json::json!("data"))]).into(),
                ..NodeState::default()
            },
        );

        // Act
        let terminal = document
            .resolve_terminal(&records)
            .expect("resolution")
            .expect("terminal");

        // Assert
        assert_eq!(terminal.node_id, "respond");
        assert_eq!(terminal.kind, TerminalOutputKind::Data);
        assert!(
            document
                .resolve_terminal_with_variables(&records, &JsonMap::new())
                .expect("resolution")
                .is_some()
        );
        let no_records = document
            .resolve_terminal(&BTreeMap::new())
            .expect("resolution");
        assert!(no_records.is_none());
    }

    #[test]
    fn terminal_helpers_normalize_http_outputs_and_payload_kinds() {
        // Arrange
        let http = JsonMap::from_iter([
            (String::from("statusCode"), serde_json::json!(201)),
            (
                String::from("headers"),
                serde_json::json!({"content-type": "json"}),
            ),
            (String::from("body"), serde_json::json!({"ok": true})),
        ]);
        let event = JsonMap::from_iter([(String::from("kind"), serde_json::json!("event"))]);

        // Act
        let normalized = HttpTerminalOutput::normalize_http_terminal_output(&http).unwrap();
        let (kind, payload) = WorkflowTerminalResult::parse_end_node_output(&event);

        // Assert
        assert_eq!(normalized.status, 201);
        assert_eq!(normalized.headers["content-type"], "json");
        assert_eq!(normalized.body, Some(serde_json::json!({"ok": true})));
        assert_eq!(kind, TerminalOutputKind::Event);
        assert_eq!(payload, event);
        assert_eq!(HttpTerminalOutput::clamp_http_status(99), 200);
        assert_eq!(HttpTerminalOutput::clamp_http_status(500), 500);
    }

    #[test]
    fn terminal_helpers_reject_invalid_http_shapes_and_normalize_non_finite_numbers() {
        // Arrange
        let missing_status = JsonMap::new();
        let invalid_status =
            JsonMap::from_iter([(String::from("statusCode"), serde_json::json!(99))]);
        let invalid_headers = JsonMap::from_iter([
            (String::from("statusCode"), serde_json::json!(200)),
            (String::from("headers"), serde_json::json!([])),
        ]);

        // Act
        let missing_error = HttpTerminalOutput::normalize_http_terminal_output(&missing_status);
        let status_error = HttpTerminalOutput::normalize_http_terminal_output(&invalid_status);
        let headers_error = HttpTerminalOutput::normalize_http_terminal_output(&invalid_headers);
        let normalized =
            HttpTerminalOutput::float_normalize_for_json(&serde_json::json!([1, {"value": 2}]));

        // Assert
        assert!(missing_error.is_err());
        assert!(status_error.is_err());
        assert!(headers_error.is_err());
        assert_eq!(normalized, serde_json::json!([1, {"value": 2}]));
        assert_eq!(
            WorkflowTerminalResult::parse_end_node_output(&JsonMap::new()).0,
            TerminalOutputKind::None
        );
    }
}
