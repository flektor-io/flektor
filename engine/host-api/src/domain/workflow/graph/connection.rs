use serde_json::{Value, json};
use std::collections::HashMap;

#[cfg(test)]
use crate::domain::node::NodeDefinition;
use crate::domain::node::{ControlNode, Operation};
use crate::domain::workflow::{EdgeOutcome, Endpoint, WorkflowDocument};

pub const ROOT_NODE: &str = "__root__";

pub type RulesForKind<'a> = &'a dyn Fn(&str) -> Option<Value>;

#[derive(Debug, Clone, Default)]
pub struct ConnectionRequest {
    pub source_kind: String,
    pub target_kind: String,
    pub source_handle: String,
    pub edge_kind: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ConnectionResult {
    pub allowed: bool,
    pub reason: String,
}

impl ConnectionResult {
    fn deny(reason: impl Into<String>) -> ConnectionResult {
        ConnectionResult {
            allowed: false,
            reason: reason.into(),
        }
    }

    fn allow(reason: impl Into<String>) -> ConnectionResult {
        ConnectionResult {
            allowed: true,
            reason: reason.into(),
        }
    }

    pub fn validate_connection(
        request: &ConnectionRequest,
        rules_for_kind: RulesForKind<'_>,
    ) -> ConnectionResult {
        let source_kind = request.source_kind.trim();
        let target_kind = request.target_kind.trim();
        if source_kind.is_empty() || target_kind.is_empty() {
            return ConnectionResult::deny("source type and target type are required");
        }
        if !request.edge_kind.is_empty() && !request.edge_kind.eq_ignore_ascii_case("trigger") {
            return ConnectionResult::deny("only trigger edges are supported in v1");
        }
        if source_kind.eq_ignore_ascii_case(ROOT_NODE) {
            if target_kind.eq_ignore_ascii_case("END") {
                return ConnectionResult::deny(format!(
                    "target type \"{target_kind}\" cannot be a start node"
                ));
            }
            return ConnectionResult::allow("workflow start edge is valid");
        }

        let Some(source_rules) = rules_for_kind(source_kind)
            .or_else(|| ConnectionResult::control_node_rules(source_kind))
        else {
            return ConnectionResult::deny("unknown task type in connection");
        };
        let Some(target_rules) = rules_for_kind(target_kind)
            .or_else(|| ConnectionResult::control_node_rules(target_kind))
        else {
            return ConnectionResult::deny("unknown task type in connection");
        };
        if ConnectionResult::rules_role(&source_rules) == "terminal" {
            return ConnectionResult::deny(format!(
                "source type \"{source_kind}\" is terminal and cannot emit edges"
            ));
        }
        let handle = if request.source_handle.trim().is_empty() {
            "succeeded"
        } else {
            request.source_handle.trim()
        };
        if !ConnectionResult::handle_allowed(&source_rules, handle) {
            return ConnectionResult::deny(format!(
                "source handle \"{handle}\" is not allowed for type \"{source_kind}\""
            ));
        }
        if ConnectionResult::rules_role(&target_rules) == "terminal" && handle == "failed" {
            return ConnectionResult::allow("error path to terminal is allowed");
        }
        if ConnectionResult::rules_min_inputs(&target_rules) < 1 {
            return ConnectionResult::deny(format!(
                "target type \"{target_kind}\" does not accept inputs"
            ));
        }
        ConnectionResult::allow("connection is valid")
    }

    fn control_node_rules(kind: &str) -> Option<Value> {
        let node = ControlNode::from_kind(kind)?;
        if !Operation::from(node).is_control_node() {
            return None;
        }
        let mut handles = json!({
            "succeeded": {}, "failed": {}, "suspended": {}
        });
        if matches!(
            node,
            ControlNode::WaitEvent
                | ControlNode::WaitCallback
                | ControlNode::HumanTask
                | ControlNode::Promise
        ) {
            handles
                .as_object_mut()?
                .insert("timed_out".into(), json!({}));
        }
        Some(serde_json::json!({
            "role": "control",
            "inputs": {"min": 1},
            "handles": handles
        }))
    }

    pub fn collect_connection_issues(
        document: &WorkflowDocument,
        rules_for_kind: RulesForKind<'_>,
    ) -> Vec<(String, String, String)> {
        let by_name = document
            .nodes
            .iter()
            .map(|node| (node.id.as_str(), node))
            .collect::<HashMap<_, _>>();
        let mut issues = Vec::new();
        for (index, edge) in document.edges.iter().enumerate() {
            let mut sources = Vec::new();
            let mut targets = Vec::new();
            collect_endpoint_names(&edge.from, &mut sources);
            collect_endpoint_names(&edge.to, &mut targets);
            for source in sources {
                let Some(source_node) = by_name.get(source) else {
                    continue;
                };
                for target in &targets {
                    let Some(target_node) = by_name.get(target) else {
                        continue;
                    };
                    let handle = match edge.on.unwrap_or(EdgeOutcome::Succeeded) {
                        EdgeOutcome::Succeeded => "succeeded",
                        EdgeOutcome::Failed => "failed",
                        EdgeOutcome::Skipped => "skipped",
                        EdgeOutcome::TimedOut => "timed_out",
                    };
                    let result = ConnectionResult::validate_connection(
                        &ConnectionRequest {
                            source_kind: source_node.execution_kind().into_owned(),
                            target_kind: target_node.execution_kind().into_owned(),
                            source_handle: handle.into(),
                            edge_kind: "trigger".into(),
                        },
                        rules_for_kind,
                    );
                    if !result.allowed {
                        issues.push((
                            format!("edges[{index}]"),
                            "invalid_graph_connection".into(),
                            result.reason,
                        ));
                    }
                }
            }
        }
        issues
    }

    #[cfg(test)]
    fn event_source_node(
        event: &str,
        by_name: &HashMap<&str, &NodeDefinition>,
    ) -> Option<(String, String)> {
        if event == ROOT_NODE {
            return Some((ROOT_NODE.to_string(), "succeeded".to_string()));
        }
        let (source, status) = event
            .strip_prefix("node.")
            .and_then(|rest| rest.rsplit_once('.'))?;
        let source_kind = by_name
            .get(source)
            .map(|node| node.execution_kind().into_owned())
            .unwrap_or_default();
        Some((source_kind, status.to_string()))
    }

    fn rules_role(rules: &Value) -> &str {
        rules
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
    }

    fn rules_min_inputs(rules: &Value) -> i64 {
        rules.get("inputs").map_or(1, |inputs| {
            inputs.get("min").and_then(Value::as_i64).unwrap_or(0)
        })
    }

    fn handle_allowed(rules: &Value, handle: &str) -> bool {
        match rules.get("handles") {
            Some(Value::Object(handles)) if !handles.is_empty() => handles
                .keys()
                .any(|candidate| candidate.eq_ignore_ascii_case(handle)),
            Some(Value::Array(handles)) if !handles.is_empty() => handles.iter().any(|candidate| {
                candidate
                    .get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id.eq_ignore_ascii_case(handle))
            }),
            _ => handle == "succeeded" || handle == "failed",
        }
    }
}

fn collect_endpoint_names<'a>(endpoint: &'a Endpoint, output: &mut Vec<&'a str>) {
    match endpoint {
        Endpoint::Node(name) => output.push(name),
        Endpoint::Reference(reference) => output.push(reference.node.as_str()),
        Endpoint::All(group) => group
            .all
            .iter()
            .for_each(|endpoint| collect_endpoint_names(endpoint, output)),
        Endpoint::Any(group) => group
            .any
            .iter()
            .for_each(|endpoint| collect_endpoint_names(endpoint, output)),
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{
        ConnectionRequest, ConnectionResult, HashMap, NodeDefinition, ROOT_NODE, Value,
        WorkflowDocument,
    };
    use serde_json::json;

    fn no_rules(_kind: &str) -> Option<Value> {
        None
    }

    fn request(source: &str, target: &str, handle: &str) -> ConnectionRequest {
        ConnectionRequest {
            source_kind: source.into(),
            target_kind: target.into(),
            source_handle: handle.into(),
            edge_kind: "trigger".into(),
        }
    }

    #[test]
    fn an_unknown_target_type_is_denied() {
        // Arrange
        let unknown_target = request("mapping", "vendor.thing", "succeeded");
        let known_rules = |kind: &str| {
            (kind == "mapping").then(|| {
                json!({
                    "role": "task",
                    "inputs": {"min": 1},
                    "handles": {"succeeded": {}, "failed": {}}
                })
            })
        };

        // Act
        let result = ConnectionResult::validate_connection(&unknown_target, &known_rules);

        // Assert
        assert!(!result.allowed);
        assert!(result.reason.contains("unknown task type"));
    }

    #[test]
    fn a_blank_source_or_target_type_is_denied() {
        // Arrange
        let blank_source = request("  ", "mapping", "succeeded");
        let blank_target = request("mapping", "  ", "succeeded");

        // Act
        let source_result = ConnectionResult::validate_connection(&blank_source, &no_rules);
        let target_result = ConnectionResult::validate_connection(&blank_target, &no_rules);

        // Assert
        assert!(!source_result.allowed);
        assert!(!target_result.allowed);
        assert_eq!(
            source_result.reason,
            "source type and target type are required"
        );
    }

    #[test]
    fn only_trigger_edges_are_supported() {
        // Arrange
        let other = ConnectionRequest {
            edge_kind: "fallback".into(),
            ..request("mapping", "mapping", "succeeded")
        };
        let empty = ConnectionRequest {
            edge_kind: String::new(),
            ..request("lock", "lock", "succeeded")
        };

        // Act
        let other_result = ConnectionResult::validate_connection(&other, &no_rules);
        let empty_result = ConnectionResult::validate_connection(&empty, &no_rules);

        // Assert
        assert!(!other_result.allowed);
        assert_eq!(
            other_result.reason,
            "only trigger edges are supported in v1"
        );
        assert!(empty_result.allowed);
    }

    #[test]
    fn the_root_node_may_start_any_node_except_a_terminal_one() {
        // Arrange
        let to_mapping = request(ROOT_NODE, "mapping", "succeeded");
        let to_end = request(ROOT_NODE, "END", "succeeded");

        // Act
        let mapping_result = ConnectionResult::validate_connection(&to_mapping, &no_rules);
        let end_result = ConnectionResult::validate_connection(&to_end, &no_rules);

        // Assert
        assert!(mapping_result.allowed);
        assert_eq!(mapping_result.reason, "workflow start edge is valid");
        assert!(!end_result.allowed);
        assert!(end_result.reason.contains("cannot be a start node"));
    }

    #[test]
    fn an_unknown_source_or_target_type_is_denied() {
        // Arrange
        let unknown_source = request("nope", "mapping", "succeeded");
        let unknown_target = request("mapping", "nope", "succeeded");

        // Act
        let source_result = ConnectionResult::validate_connection(&unknown_source, &no_rules);
        let target_result = ConnectionResult::validate_connection(&unknown_target, &no_rules);

        // Assert
        assert_eq!(source_result.reason, "unknown task type in connection");
        assert_eq!(target_result.reason, "unknown task type in connection");
    }

    #[test]
    fn a_terminal_source_cannot_emit_edges() {
        // Arrange
        let rules = |kind: &str| match kind {
            "terminal" => Some(json!({"role": "terminal", "inputs": {"min": 1}})),
            _ => Some(json!({"role": "task", "inputs": {"min": 1}})),
        };
        let connection = request("terminal", "mapping", "succeeded");

        // Act
        let result = ConnectionResult::validate_connection(&connection, &rules);

        // Assert
        assert!(!result.allowed);
        assert!(result.reason.contains("is terminal"));
    }

    #[test]
    fn a_handle_that_the_source_does_not_declare_is_denied() {
        // Arrange
        let rules = |_kind: &str| {
            Some(json!({"role": "task", "inputs": {"min": 1}, "handles": {"succeeded": {}}}))
        };
        let connection = request("task", "task", "custom");

        // Act
        let result = ConnectionResult::validate_connection(&connection, &rules);

        // Assert
        assert!(!result.allowed);
        assert!(result.reason.contains("is not allowed"));
    }

    #[test]
    fn an_error_path_into_a_terminal_target_is_allowed() {
        // Arrange
        let rules = |kind: &str| match kind {
            "terminal" => Some(json!({"role": "terminal", "inputs": {"min": 0}})),
            _ => Some(json!({"role": "task", "inputs": {"min": 1}})),
        };
        let connection = request("task", "terminal", "failed");

        // Act
        let result = ConnectionResult::validate_connection(&connection, &rules);

        // Assert
        assert!(result.allowed);
        assert_eq!(result.reason, "error path to terminal is allowed");
    }

    #[test]
    fn connector_rules_without_an_input_declaration_allow_a_connection() {
        let rules = |_kind: &str| Some(json!({"terminal": false}));
        let connection = request("connector", "connector", "succeeded");
        assert!(ConnectionResult::validate_connection(&connection, &rules).allowed);
    }

    #[test]
    fn a_target_that_accepts_no_inputs_is_denied() {
        // Arrange
        let rules = |_kind: &str| Some(json!({"role": "task", "inputs": {"min": 0}}));
        let connection = request("task", "task", "succeeded");

        // Act
        let result = ConnectionResult::validate_connection(&connection, &rules);

        // Assert
        assert!(!result.allowed);
        assert!(result.reason.contains("does not accept inputs"));
    }

    #[test]
    fn a_valid_connection_between_two_tasks_is_allowed() {
        // Arrange
        let rules = |_kind: &str| Some(json!({"role": "task", "inputs": {"min": 1}}));
        let connection = request("task", "task", "");

        // Act
        let result = ConnectionResult::validate_connection(&connection, &rules);

        // Assert
        assert!(result.allowed);
        assert_eq!(result.reason, "connection is valid");
    }

    #[test]
    fn a_control_node_kind_falls_back_to_its_built_in_rules() {
        // Arrange
        let connection = request("lock", "signal", "succeeded");

        // Act
        let result = ConnectionResult::validate_connection(&connection, &no_rules);

        // Assert
        assert!(result.allowed);
    }

    #[test]
    fn the_built_in_rules_are_only_offered_for_control_node_kinds() {
        // Arrange
        let known = "lock";
        let unknown = "mapping";

        // Act
        let known_rules = ConnectionResult::control_node_rules(known);
        let unknown_rules = ConnectionResult::control_node_rules(unknown);

        // Assert
        assert!(known_rules.is_some());
        assert!(unknown_rules.is_none());
    }

    #[test]
    fn the_rule_readers_default_when_the_shape_is_missing() {
        // Arrange
        let empty = json!({});
        let array_handles = json!({"handles": [{"id": "custom"}]});
        let empty_handles = json!({"handles": {}});

        // Act
        let role = ConnectionResult::rules_role(&empty);
        let inputs = ConnectionResult::rules_min_inputs(&empty);
        let array_allowed = ConnectionResult::handle_allowed(&array_handles, "custom");
        let array_denied = ConnectionResult::handle_allowed(&array_handles, "other");
        let default_allowed = ConnectionResult::handle_allowed(&empty_handles, "succeeded");
        let default_denied = ConnectionResult::handle_allowed(&empty_handles, "custom");

        // Assert
        assert_eq!(role, "");
        assert_eq!(inputs, 1);
        assert_eq!(
            ConnectionResult::rules_min_inputs(&json!({"inputs": {}})),
            0
        );
        assert!(array_allowed);
        assert!(!array_denied);
        assert!(default_allowed);
        assert!(!default_denied);
    }

    #[test]
    fn the_event_source_reader_maps_a_node_event_to_its_kind_and_handle() {
        // Arrange
        let node = NodeDefinition {
            id: "start".into(),
            ..NodeDefinition::default()
        };
        let by_name = HashMap::from([("start", &node)]);

        // Act
        let root = ConnectionResult::event_source_node(ROOT_NODE, &by_name);
        let finished = ConnectionResult::event_source_node("node.start.finished", &by_name);
        let failed = ConnectionResult::event_source_node("node.start.failed", &by_name);
        let unknown = ConnectionResult::event_source_node("workflow.started", &by_name);

        // Assert
        assert_eq!(root, Some((ROOT_NODE.to_string(), "succeeded".to_string())));
        assert_eq!(
            finished.map(|(_, handle)| handle),
            Some("finished".to_string())
        );
        assert_eq!(failed.map(|(_, handle)| handle), Some("failed".to_string()));
        assert!(unknown.is_none());
    }

    #[test]
    fn a_document_with_a_valid_graph_reports_no_connection_issues() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "mapping"},
                {"id": "next", "operation": "mapping"}
            ],
            "edges": [{"from": "start", "to": "next"}]
        }));

        let rules = |_kind: &str| Some(json!({"role": "task", "inputs": {"min": 1}}));

        // Act
        let issues = ConnectionResult::collect_connection_issues(&document, &rules);

        // Assert
        assert!(issues.is_empty());
    }

    #[test]
    fn a_document_that_triggers_from_a_terminal_node_reports_an_issue() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["finish"]},
            "nodes": [
                {"id": "finish", "operation": "end"},
                {"id": "next", "operation": "mapping"}
            ],
            "edges": [{"from": "finish", "to": "next"}]
        }));
        let rules = |kind: &str| match kind {
            "END" => Some(json!({"role": "terminal", "inputs": {"min": 1}})),
            _ => Some(json!({"role": "task", "inputs": {"min": 1}})),
        };

        // Act
        let issues = ConnectionResult::collect_connection_issues(&document, &rules);

        // Assert
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].0, "edges[0]");
        assert_eq!(issues[0].1, "invalid_graph_connection");
    }

    #[test]
    fn events_that_do_not_name_a_node_are_skipped() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "mapping"}
            ]
        }));

        // Act
        let issues = ConnectionResult::collect_connection_issues(&document, &no_rules);

        // Assert
        assert!(issues.is_empty());
    }

    #[test]
    fn a_connection_result_round_trips_through_json() {
        // Arrange
        let result = ConnectionResult::allow("ok");

        // Act
        let encoded = serde_json::to_value(&result).expect("serialize");
        let decoded: ConnectionResult = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded, json!({"allowed": true, "reason": "ok"}));
        assert_eq!(decoded, result);
        assert!(!ConnectionResult::deny("no").allowed);
    }

    #[test]
    fn a_connection_request_has_a_default_shape() {
        // Arrange
        let request = ConnectionRequest::default();

        // Act
        let rendered = format!("{request:?}");

        // Assert
        assert!(request.source_kind.is_empty());
        assert!(rendered.contains("ConnectionRequest"));
    }
}
