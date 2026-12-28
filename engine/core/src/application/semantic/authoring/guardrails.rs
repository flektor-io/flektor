use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, to_value};
use std::collections::{HashMap, HashSet, VecDeque};

use super::{AuthoringDiagnostic, AuthoringNode, AuthoringWorkflow};
use crate::domain::node::Operation;
use crate::domain::workflow::{Edge, EdgeOutcome, Endpoint, NullComparisonMode};
use crate::expressions::PathSegments;

/// First immutable workflow-authoring rule set.
pub const GUARDRAIL_RULE_SET: &str = "decision-strict/v1";

const ADVISORY_CODES: &[&str] = &["foldable_mapping_chain", "foldable_mapping_node"];
const WARNING_CODES: &[&str] = &[
    "classified_data_to_http_request",
    "classified_data_to_publish_event",
    "classified_data_to_workflow_output",
    "dynamic_destination",
    "external_call_in_loop",
    "literal_credential",
    "sql_statement_from_expression",
    "uncached_subject_call",
];
const ERROR_CODES: &[&str] = &[
    "classified_data_to_cache_key",
    "classified_data_to_failure_message",
    "classified_data_to_trace_all",
    "decision_table_without_default",
    "favorable_route_on_nullable_equality",
    "favorable_route_without_failure_path",
    "favorable_unconditional_route",
    "match_without_default",
];

const NON_SUPPRESSIBLE_CODES: &[&str] = &[
    "classified_data_to_cache_key",
    "classified_data_to_failure_message",
    "classified_data_to_trace_all",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Severity assigned by a versioned authoring rule set.
pub enum AuthoringDiagnosticSeverity {
    /// Informational advice that does not block registration.
    Advisory,
    /// A non-blocking issue that should be reviewed.
    Warning,
    /// A blocking validation error.
    Error,
}

impl AuthoringDiagnostic {
    pub(super) fn with_severity(mut self, severity: AuthoringDiagnosticSeverity) -> Self {
        self.severity = Some(severity);
        self
    }
}

pub(super) fn severity_for_code(code: &str) -> Option<AuthoringDiagnosticSeverity> {
    if ADVISORY_CODES.contains(&code) {
        Some(AuthoringDiagnosticSeverity::Advisory)
    } else if WARNING_CODES.contains(&code) {
        Some(AuthoringDiagnosticSeverity::Warning)
    } else if ERROR_CODES.contains(&code) {
        Some(AuthoringDiagnosticSeverity::Error)
    } else {
        None
    }
}

pub(super) fn validate_configuration(document: &AuthoringWorkflow) -> Vec<AuthoringDiagnostic> {
    let Some(configuration) = document.workflow.guardrails.as_ref() else {
        return Vec::new();
    };
    let mut diagnostics = Vec::new();
    if configuration.rule_set != GUARDRAIL_RULE_SET {
        diagnostics.push(
            AuthoringDiagnostic::new("unknown_guardrail_rule_set", "workflow.guardrails.ruleSet")
                .with_severity(AuthoringDiagnosticSeverity::Error),
        );
        return diagnostics;
    }

    for (index, code) in configuration.allow.iter().enumerate() {
        if severity_for_code(code) != Some(AuthoringDiagnosticSeverity::Advisory) {
            diagnostics.push(
                AuthoringDiagnostic::new(
                    "guardrail_allow_requires_advisory",
                    format!("workflow.guardrails.allow[{index}]"),
                )
                .with_severity(AuthoringDiagnosticSeverity::Error),
            );
        }
    }
    for (index, suppression) in configuration.suppressions.iter().enumerate() {
        let path = format!("workflow.guardrails.suppressions[{index}]");
        if suppression.code.trim().is_empty()
            || suppression.target.trim().is_empty()
            || suppression.reason.trim().is_empty()
            || severity_for_code(&suppression.code).is_none()
            || NON_SUPPRESSIBLE_CODES.contains(&suppression.code.as_str())
        {
            diagnostics.push(
                AuthoringDiagnostic::new("guardrail_suppression_invalid", path)
                    .with_severity(AuthoringDiagnosticSeverity::Error),
            );
        }
    }
    diagnostics
}

pub(super) fn validate_decision_lints(document: &AuthoringWorkflow) -> Vec<AuthoringDiagnostic> {
    let Some(configuration) = document.workflow.guardrails.as_ref() else {
        return Vec::new();
    };
    if configuration.rule_set != GUARDRAIL_RULE_SET {
        return Vec::new();
    }
    let Some(contract) = document.workflow.decision_contract.as_ref() else {
        return Vec::new();
    };

    let favorable_nodes = document
        .nodes
        .iter()
        .filter(|node| is_terminal(&node.operation))
        .filter(|node| {
            PathSegments::lookup_path(&node.input, &contract.output_path)
                .is_ok_and(|value| contract.favorable_values.contains(value))
        })
        .map(|node| node.id.clone())
        .collect::<HashSet<_>>();
    if favorable_nodes.is_empty() {
        return Vec::new();
    }

    let adjacency = adjacency(&document.edges);
    let ancestors = ancestors_of(&favorable_nodes, &adjacency);
    let mut diagnostics = Vec::new();

    for (index, edge) in document.edges.iter().enumerate() {
        let sources = endpoint_names(&edge.from);
        let targets = endpoint_names(&edge.to);
        let route_is_favorable = targets.iter().any(|target| ancestors.contains(target));
        if !route_is_favorable {
            continue;
        }

        let mut predicates = Vec::new();
        if let Some(predicate) = &edge.when {
            predicates.push(to_value(predicate).unwrap_or(Value::Null));
        }
        collect_endpoint_predicates(&edge.from, &mut predicates);
        collect_endpoint_predicates(&edge.to, &mut predicates);
        if document.workflow.null_comparison_mode != Some(NullComparisonMode::Strict)
            && predicates.iter().any(has_nullable_predicate)
        {
            let mut diagnostic = AuthoringDiagnostic::new(
                "favorable_route_on_nullable_equality",
                format!("edges[{index}]"),
            );
            diagnostic.subject = targets.first().cloned();
            diagnostics.push(diagnostic);
        }

        if !has_predicate(edge)
            && sources.iter().any(|source| {
                document
                    .nodes
                    .iter()
                    .find(|node| &node.id == source)
                    .is_some_and(can_complete_without_output)
            })
        {
            let mut diagnostic = AuthoringDiagnostic::new(
                "favorable_unconditional_route",
                format!("edges[{index}]"),
            );
            diagnostic.subject = targets.first().cloned();
            diagnostics.push(diagnostic);
        }
    }

    for (index, node) in document.nodes.iter().enumerate() {
        if !ancestors.contains(&node.id) {
            continue;
        }
        let operation = operation_name(&node.operation);
        if is_external_effect(operation) {
            let failure_edges = document
                .edges
                .iter()
                .filter(|edge| {
                    edge.on == Some(EdgeOutcome::Failed)
                        && endpoint_names(&edge.from)
                            .iter()
                            .any(|source| source == &node.id)
                })
                .collect::<Vec<_>>();
            let failure_reaches_favorable = failure_edges.iter().any(|edge| {
                endpoint_names(&edge.to)
                    .iter()
                    .any(|target| ancestors.contains(target))
            });
            if failure_edges.is_empty() || failure_reaches_favorable {
                let mut diagnostic = AuthoringDiagnostic::new(
                    "favorable_route_without_failure_path",
                    format!("nodes[{index}]"),
                );
                diagnostic.subject = Some(node.id.clone());
                diagnostics.push(diagnostic);
            }
        }

        if is_decision_table(operation) {
            let default = node.input.get("default");
            if default.is_none_or(|value| contract.favorable_values.contains(value)) {
                let mut diagnostic = AuthoringDiagnostic::new(
                    "decision_table_without_default",
                    format!("nodes[{index}].input.default"),
                );
                diagnostic.subject = Some(node.id.clone());
                diagnostics.push(diagnostic);
            }
        }
        if operation == "match" && node.input.get("default").is_none() {
            let mut diagnostic = AuthoringDiagnostic::new(
                "match_without_default",
                format!("nodes[{index}].input.default"),
            );
            diagnostic.subject = Some(node.id.clone());
            diagnostics.push(diagnostic);
        }
    }

    diagnostics
}

pub(super) fn validate_source_lints(document: &AuthoringWorkflow) -> Vec<AuthoringDiagnostic> {
    let Some(configuration) = document.workflow.guardrails.as_ref() else {
        return Vec::new();
    };
    if configuration.rule_set != GUARDRAIL_RULE_SET {
        return Vec::new();
    }

    let mut diagnostics = Vec::new();
    for (index, node) in document.nodes.iter().enumerate() {
        let path = format!("nodes[{index}]");
        node.collect_source_lints(&path, &mut diagnostics);
        for (step_path, step) in node.body_steps() {
            step.collect_source_lints(&format!("{path}.{step_path}"), &mut diagnostics);
        }
    }
    diagnostics
}

impl AuthoringNode {
    fn collect_source_lints(&self, path: &str, diagnostics: &mut Vec<AuthoringDiagnostic>) {
        let operation = operation_name(&self.operation).to_ascii_lowercase();
        let root_path = format!("{path}.input");
        let input = GuardrailValue::new(&self.input, &root_path);
        let mut report = |mut diagnostic: AuthoringDiagnostic| {
            diagnostic.subject = Some(self.id.clone());
            diagnostics.push(diagnostic);
        };
        if operation.contains("sql")
            && let Some(path) = input.dynamic_sql_statement()
        {
            report(AuthoringDiagnostic::new(
                "sql_statement_from_expression",
                path,
            ));
        }
        if is_http_operation(&operation) {
            for path in input.literal_credentials() {
                report(AuthoringDiagnostic::new("literal_credential", path));
            }
        }
        if is_dynamic_destination_operation(&operation) {
            for path in input.dynamic_destination_fields() {
                report(AuthoringDiagnostic::new("dynamic_destination", path));
            }
        }
    }
}

pub(super) fn validate_loop_lints(document: &AuthoringWorkflow) -> Vec<AuthoringDiagnostic> {
    let Some(configuration) = document.workflow.guardrails.as_ref() else {
        return Vec::new();
    };
    if configuration.rule_set != GUARDRAIL_RULE_SET {
        return Vec::new();
    }

    let mut diagnostics = Vec::new();
    for (index, node) in document.nodes.iter().enumerate() {
        let operation = operation_name(&node.operation).to_ascii_lowercase();
        if matches!(operation.as_str(), "for_each" | "while") {
            let batched = node.input.as_object().is_some_and(has_loop_control)
                || node
                    .flow_control
                    .as_ref()
                    .is_some_and(|flow| flow.concurrency.is_some());
            if !batched {
                for (path, subject) in
                    GuardrailValue::new(&node.input, &format!("nodes[{index}].input.body"))
                        .nested_external_calls()
                {
                    let mut diagnostic = AuthoringDiagnostic::new("external_call_in_loop", path);
                    diagnostic.subject = Some(subject.unwrap_or_else(|| node.id.clone()));
                    diagnostics.push(diagnostic);
                }
            }
        }

        let declared_costly = node.costly_subject_call;
        let cached_by_subject = node
            .cache
            .as_ref()
            .is_some_and(|cache| has_subject_reference(&cache.key));
        if declared_costly && !cached_by_subject {
            let mut diagnostic =
                AuthoringDiagnostic::new("uncached_subject_call", format!("nodes[{index}].cache"));
            diagnostic.subject = Some(node.id.clone());
            diagnostics.push(diagnostic);
        }

        let repeating_external = is_external_effect(&operation)
            && node.repeat.as_ref().is_some_and(|repeat| repeat.limit > 1)
            && node.cache.is_none()
            && !node.input.as_object().is_some_and(has_loop_control)
            && !node
                .flow_control
                .as_ref()
                .is_some_and(|flow| flow.concurrency.is_some());
        if repeating_external {
            let mut diagnostic =
                AuthoringDiagnostic::new("external_call_in_loop", format!("nodes[{index}].repeat"));
            diagnostic.subject = Some(node.id.clone());
            diagnostics.push(diagnostic);
        }
    }
    diagnostics
}

fn has_loop_control(input: &Map<String, Value>) -> bool {
    input
        .get("maxConcurrency")
        .or_else(|| input.get("maxConcurrency"))
        .and_then(Value::as_u64)
        .is_some_and(|limit| limit > 0)
        || input.get("batch").is_some_and(|value| {
            value == &Value::Bool(true)
                || value.as_object().is_some_and(|fields| !fields.is_empty())
        })
        || input.get("mode").and_then(Value::as_str) == Some("batch")
}

#[derive(Clone, Copy)]
struct GuardrailValue<'value, 'path> {
    value: &'value Value,
    path: &'path str,
}

impl<'value, 'path> GuardrailValue<'value, 'path> {
    fn new(value: &'value Value, path: &'path str) -> Self {
        Self { value, path }
    }

    fn nested_external_calls(self) -> Vec<(String, Option<String>)> {
        let mut calls = Vec::new();
        self.collect_nested_external_calls(&mut calls);
        calls
    }

    fn collect_nested_external_calls(self, output: &mut Vec<(String, Option<String>)>) {
        match self.value {
            Value::Object(fields) => {
                let operation = fields.get("operation").and_then(Value::as_str);
                if operation.is_some_and(|operation| is_external_effect(operation_name(operation)))
                    && !has_cache_policy(self.value)
                {
                    let subject = fields
                        .get("id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    output.push((self.path.to_string(), subject));
                }
                for (key, child) in fields {
                    let child_path = format!("{}.{key}", self.path);
                    GuardrailValue::new(child, &child_path).collect_nested_external_calls(output);
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    let child_path = format!("{}[{index}]", self.path);
                    GuardrailValue::new(child, &child_path).collect_nested_external_calls(output);
                }
            }
            _ => {}
        }
    }

    fn dynamic_sql_statement(self) -> Option<String> {
        match self.value {
            Value::Object(fields) => {
                for (key, child) in fields {
                    let child_path = format!("{}.{key}", self.path);
                    if (key == "statement" || key == "sql") && contains_expression(child) {
                        return Some(child_path);
                    }
                    if let Some(found) =
                        GuardrailValue::new(child, &child_path).dynamic_sql_statement()
                    {
                        return Some(found);
                    }
                }
                None
            }
            Value::Array(items) => items.iter().enumerate().find_map(|(index, child)| {
                let child_path = format!("{}[{index}]", self.path);
                GuardrailValue::new(child, &child_path).dynamic_sql_statement()
            }),
            _ => None,
        }
    }

    fn literal_credentials(self) -> Vec<String> {
        let mut diagnostics = Vec::new();
        self.collect_literal_credentials(false, &mut diagnostics);
        diagnostics
    }

    fn collect_literal_credentials(self, in_credential_container: bool, output: &mut Vec<String>) {
        match self.value {
            Value::Object(fields) => {
                for (key, child) in fields {
                    let child_path = format!("{}.{key}", self.path);
                    let credential_container = in_credential_container
                        || matches!(key.as_str(), "headers" | "query" | "cookies");
                    if credential_container
                        && !contains_expression(child)
                        && (is_credential_name(key) || has_credential_prefix(child))
                    {
                        output.push(child_path);
                    } else {
                        GuardrailValue::new(child, &child_path)
                            .collect_literal_credentials(credential_container, output);
                    }
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    let child_path = format!("{}[{index}]", self.path);
                    GuardrailValue::new(child, &child_path)
                        .collect_literal_credentials(in_credential_container, output);
                }
            }
            _ => {}
        }
    }

    fn dynamic_destination_fields(self) -> Vec<String> {
        let mut diagnostics = Vec::new();
        self.collect_dynamic_destinations(&mut diagnostics);
        diagnostics
    }

    fn collect_dynamic_destinations(self, output: &mut Vec<String>) {
        match self.value {
            Value::Object(fields) => {
                for (key, child) in fields {
                    let child_path = format!("{}.{key}", self.path);
                    if matches!(key.as_str(), "url" | "endpoint")
                        && has_event_or_node_reference(child)
                    {
                        output.push(child_path);
                    } else {
                        GuardrailValue::new(child, &child_path)
                            .collect_dynamic_destinations(output);
                    }
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    let child_path = format!("{}[{index}]", self.path);
                    GuardrailValue::new(child, &child_path).collect_dynamic_destinations(output);
                }
            }
            _ => {}
        }
    }
}

fn has_cache_policy(value: &Value) -> bool {
    value.as_object().is_some_and(|fields| {
        fields.get("cache").is_some_and(|cache| !cache.is_null())
            || fields
                .get("policies")
                .and_then(Value::as_object)
                .and_then(|policies| policies.get("cache"))
                .is_some_and(|cache| !cache.is_null())
    })
}

fn has_subject_reference(value: &Value) -> bool {
    match value {
        Value::String(reference) => {
            reference.trim_start().starts_with('@')
                && reference.to_ascii_lowercase().contains("subject")
        }
        Value::Array(values) => values.iter().any(has_subject_reference),
        Value::Object(fields) => fields.values().any(has_subject_reference),
        _ => false,
    }
}

fn is_http_operation(operation: &str) -> bool {
    operation.contains("http") || operation.contains("graphql") || operation.contains("s3")
}

fn is_dynamic_destination_operation(operation: &str) -> bool {
    operation.contains("http") || operation.contains("graphql") || operation.contains("s3")
}

fn is_credential_name(key: &str) -> bool {
    let normalized = key
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect::<String>();
    [
        "authorization",
        "proxyauthorization",
        "apikey",
        "xapikey",
        "accesstoken",
        "refreshtoken",
        "clientsecret",
        "password",
        "passwd",
        "secret",
        "token",
    ]
    .contains(&normalized.as_str())
}

fn has_credential_prefix(value: &Value) -> bool {
    let Some(value) = value.as_str() else {
        return false;
    };
    let lower = value.trim().to_ascii_lowercase();
    ["bearer ", "basic ", "api_", "sk_", "key_"]
        .iter()
        .any(|prefix| lower.starts_with(prefix))
}

fn contains_expression(value: &Value) -> bool {
    match value {
        Value::String(text) => text.trim_start().starts_with('@'),
        Value::Array(items) => items.iter().any(contains_expression),
        Value::Object(fields) => fields.values().any(contains_expression),
        _ => false,
    }
}

fn has_event_or_node_reference(value: &Value) -> bool {
    match value {
        Value::String(text) => {
            let reference = text.trim_start();
            reference.starts_with("@event.") || reference.starts_with("@node.")
        }
        Value::Array(items) => items.iter().any(has_event_or_node_reference),
        Value::Object(fields) => fields.values().any(has_event_or_node_reference),
        _ => false,
    }
}

fn is_terminal(operation: &str) -> bool {
    operation_name(operation) == "end"
}

fn operation_name(operation: &str) -> &str {
    operation.strip_prefix("core.").unwrap_or(operation)
}

fn is_external_effect(operation: &str) -> bool {
    let operation = operation.to_ascii_lowercase();
    [
        "http",
        "sql",
        "messaging",
        "s3",
        "graphql",
        "connector",
        "dataframe",
    ]
    .iter()
    .any(|prefix| operation.contains(prefix))
}

fn is_decision_table(operation: &str) -> bool {
    let operation = operation.to_ascii_lowercase();
    operation.contains("decision_table") || operation.contains("decision-table")
}

fn can_complete_without_output(node: &AuthoringNode) -> bool {
    matches!(
        Operation::from_kind(operation_name(&node.operation)),
        Operation::Delay
            | Operation::WaitEvent
            | Operation::WaitCallback
            | Operation::HumanTask
            | Operation::Promise
            | Operation::Signal
            | Operation::PublishEvent
    )
}

fn endpoint_names(endpoint: &Endpoint) -> Vec<String> {
    let mut names = Vec::new();
    append_endpoint_names(endpoint, &mut names);
    names
}

fn append_endpoint_names(endpoint: &Endpoint, output: &mut Vec<String>) {
    match endpoint {
        Endpoint::Node(name) => output.push(name.clone()),
        Endpoint::Reference(reference) => output.push(reference.node.clone()),
        Endpoint::All(group) => {
            for endpoint in &group.all {
                append_endpoint_names(endpoint, output);
            }
        }
        Endpoint::Any(group) => {
            for endpoint in &group.any {
                append_endpoint_names(endpoint, output);
            }
        }
    }
}

fn adjacency(edges: &[Edge]) -> HashMap<String, Vec<String>> {
    let mut graph = HashMap::<String, Vec<String>>::new();
    for edge in edges {
        for source in endpoint_names(&edge.from) {
            graph
                .entry(source)
                .or_default()
                .extend(endpoint_names(&edge.to));
        }
    }
    graph
}

fn ancestors_of(
    favorable: &HashSet<String>,
    adjacency: &HashMap<String, Vec<String>>,
) -> HashSet<String> {
    let mut reverse = HashMap::<&str, Vec<&str>>::new();
    for (source, targets) in adjacency {
        for target in targets {
            reverse.entry(target).or_default().push(source);
        }
    }
    let mut ancestors = favorable.clone();
    let mut pending = favorable
        .iter()
        .map(String::as_str)
        .collect::<VecDeque<_>>();
    while let Some(node) = pending.pop_front() {
        if let Some(sources) = reverse.get(node) {
            for source in sources {
                if ancestors.insert((*source).to_string()) {
                    pending.push_back(source);
                }
            }
        }
    }
    ancestors
}

fn has_predicate(edge: &Edge) -> bool {
    edge.when.is_some() || endpoint_has_predicate(&edge.from) || endpoint_has_predicate(&edge.to)
}

fn endpoint_has_predicate(endpoint: &Endpoint) -> bool {
    match endpoint {
        Endpoint::Node(_) => false,
        Endpoint::Reference(reference) => reference.when.is_some(),
        Endpoint::All(group) => group.all.iter().any(endpoint_has_predicate),
        Endpoint::Any(group) => group.any.iter().any(endpoint_has_predicate),
    }
}

fn collect_endpoint_predicates(endpoint: &Endpoint, output: &mut Vec<Value>) {
    match endpoint {
        Endpoint::Node(_) => {}
        Endpoint::Reference(reference) => {
            if let Some(predicate) = &reference.when {
                output.push(to_value(predicate).unwrap_or(Value::Null));
            }
        }
        Endpoint::All(group) => {
            for endpoint in &group.all {
                collect_endpoint_predicates(endpoint, output);
            }
        }
        Endpoint::Any(group) => {
            for endpoint in &group.any {
                collect_endpoint_predicates(endpoint, output);
            }
        }
    }
}

fn has_nullable_predicate(value: &Value) -> bool {
    match value {
        Value::String(reference) => reference.trim_start().starts_with('@'),
        Value::Array(items) => items.iter().any(has_nullable_predicate),
        Value::Object(fields) => {
            if fields.keys().any(|operator| {
                matches!(
                    operator.as_str(),
                    "$has" | "$isNull" | "$coalesce" | "$default"
                )
            }) {
                return false;
            }
            fields.values().any(has_nullable_predicate)
        }
        _ => false,
    }
}

pub(super) fn is_suppressed(
    document: &AuthoringWorkflow,
    diagnostic: &AuthoringDiagnostic,
) -> bool {
    let Some(configuration) = document.workflow.guardrails.as_ref() else {
        return false;
    };
    if configuration.rule_set != GUARDRAIL_RULE_SET {
        return false;
    }
    if NON_SUPPRESSIBLE_CODES.contains(&diagnostic.code.as_str()) {
        return false;
    }
    if configuration.allow.contains(&diagnostic.code)
        && severity_for_code(&diagnostic.code) == Some(AuthoringDiagnosticSeverity::Advisory)
    {
        return true;
    }
    configuration.suppressions.iter().any(|suppression| {
        suppression.code == diagnostic.code
            && (suppression.target == diagnostic.path
                || diagnostic.subject.as_deref() == Some(suppression.target.as_str()))
    })
}

pub(super) fn assign_rule_severity(
    document: &AuthoringWorkflow,
    diagnostics: &mut [AuthoringDiagnostic],
) {
    let Some(configuration) = document.workflow.guardrails.as_ref() else {
        return;
    };
    if configuration.rule_set != GUARDRAIL_RULE_SET {
        return;
    }
    for diagnostic in diagnostics {
        if let Some(severity) = severity_for_code(&diagnostic.code) {
            diagnostic.severity = Some(severity);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AuthoringDiagnosticSeverity, AuthoringWorkflow, GUARDRAIL_RULE_SET, validate_source_lints,
    };
    use crate::semantic::contracts::ResourceLimits;

    fn parse(source: &[u8]) -> AuthoringWorkflow {
        AuthoringWorkflow::parse(source, ResourceLimits::default()).expect("workflow parses")
    }

    #[test]
    fn source_rules_also_check_the_steps_of_a_body() {
        // Arrange
        let document = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{"id":"rows","entry":["each"],"guardrails":{"ruleSet":"decision-strict/v1"}},
              "nodes":[{"id":"each","operation":"core.for_each","input":{
                "items":[1],
                "body":[{"id":"query","operation":"FLEKTOR.SQL:QUERY","input":{"statement":"@event.query"}}]
              }}]
            }"#,
        );

        // Act
        let diagnostics = validate_source_lints(&document);

        // Assert
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].code, "sql_statement_from_expression");
        assert_eq!(diagnostics[0].subject.as_deref(), Some("query"));
        assert_eq!(
            diagnostics[0].path,
            "nodes[0].input.body[0].input.statement"
        );
    }

    #[test]
    fn decision_contract_reports_fail_open_routes_and_missing_defaults() {
        let document = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{
                "id":"risk",
                "entry":["bureau","unconditional","table","match"],
                "guardrails":{"ruleSet":"decision-strict/v1"},
                "decisionContract":{"outputPath":"decision","favorableValues":["approved"]}
              },
              "nodes":[
                {"id":"bureau","operation":"http.request","input":{}},
                {"id":"unconditional","operation":"core.delay","input":{}},
                {"id":"table","operation":"decision_table","input":{}},
                {"id":"match","operation":"core.match","input":{}},
                {"id":"approval","operation":"core.end","input":{"decision":"approved"}},
                {"id":"reject","operation":"core.end","input":{"decision":"declined"}},
                {"id":"sql","operation":"sql.query","input":{}}
              ],
              "edges":[
                {"from":"bureau","to":"approval","on":"succeeded","when":{"$neq":["@node.bureau.output.status","blocked"]}},
                {"from":"bureau","to":"reject","on":"failed"},
                {"from":"unconditional","to":"approval"},
                {"from":"table","to":"approval"},
                {"from":"match","to":"approval"},
                {"from":"sql","to":"approval","on":"succeeded"}
              ]
            }"#,
        );

        let diagnostics = document.validate_guardrails();
        let codes = diagnostics
            .iter()
            .map(|diagnostic| diagnostic.code.as_str())
            .collect::<Vec<_>>();

        for expected in [
            "favorable_route_on_nullable_equality",
            "favorable_unconditional_route",
            "decision_table_without_default",
            "match_without_default",
            "favorable_route_without_failure_path",
        ] {
            assert!(
                codes.contains(&expected),
                "missing diagnostic {expected}: {codes:?}"
            );
        }
        assert!(
            diagnostics
                .iter()
                .all(|diagnostic| diagnostic.severity.is_some())
        );
    }

    #[test]
    fn safe_decision_routes_and_recorded_suppressions_are_honored() {
        let safe = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{
                "id":"risk",
                "entry":["bureau","delay","table","match"],
                "guardrails":{"ruleSet":"decision-strict/v1"},
                "nullComparisonMode":"strict",
                "decisionContract":{"outputPath":"decision","favorableValues":["approved"]}
              },
              "nodes":[
                {"id":"bureau","operation":"http.request","input":{}},
                {"id":"delay","operation":"core.delay","input":{}},
                {"id":"table","operation":"decision_table","input":{"default":"declined"}},
                {"id":"match","operation":"core.match","input":{"default":"declined"}},
                {"id":"approval","operation":"core.end","input":{"decision":"approved"}},
                {"id":"reject","operation":"core.end","input":{"decision":"declined"}}
              ],
              "edges":[
                {"from":"bureau","to":"approval","on":"succeeded","when":{"$neq":["@node.bureau.output.status","blocked"]}},
                {"from":"bureau","to":"reject","on":"failed"},
                {"from":"delay","to":"approval","when":{"$eq":[1,1]}},
                {"from":"table","to":"approval","on":"succeeded"},
                {"from":"table","to":"reject","on":"failed"},
                {"from":"match","to":"approval"},
                {"from":"match","to":"reject","on":"failed"}
              ]
            }"#,
        );
        assert!(safe.validate_guardrails().is_empty());

        let suppressed = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{
                "id":"risk",
                "entry":["bureau"],
                "guardrails":{
                  "ruleSet":"decision-strict/v1",
                  "suppressions":[{
                    "code":"favorable_route_on_nullable_equality",
                    "target":"approval",
                    "reason":"The author verified an explicit upstream presence check."
                  }]
                },
                "decisionContract":{"outputPath":"decision","favorableValues":["approved"]}
              },
              "nodes":[
                {"id":"bureau","operation":"http.request","input":{}},
                {"id":"approval","operation":"core.end","input":{"decision":"approved"}},
                {"id":"reject","operation":"core.end","input":{"decision":"declined"}}
              ],
              "edges":[
                {"from":"bureau","to":"approval","on":"succeeded","when":{"$neq":["@node.bureau.output.status","blocked"]}},
                {"from":"bureau","to":"reject","on":"failed"}
              ]
            }"#,
        );
        let diagnostics = suppressed.validate_guardrails();
        assert!(
            !diagnostics
                .iter()
                .any(|diagnostic| { diagnostic.code == "favorable_route_on_nullable_equality" })
        );
    }

    #[test]
    fn only_the_closed_rule_set_assigns_lint_severity() {
        let document = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{
                "id":"risk",
                "entry":["bureau"],
                "guardrails":{"ruleSet":"decision-strict/v1"},
                "decisionContract":{"outputPath":"decision","favorableValues":["approved"]}
              },
              "nodes":[
                {"id":"bureau","operation":"sql.query","input":{}},
                {"id":"approval","operation":"core.end","input":{"decision":"approved"}}
              ],
              "edges":[{"from":"bureau","to":"approval"}]
            }"#,
        );
        let diagnostics = document.validate_guardrails();
        let blocking = diagnostics
            .iter()
            .find(|diagnostic| diagnostic.code == "favorable_route_without_failure_path")
            .expect("blocking lint");
        assert_eq!(blocking.severity, Some(AuthoringDiagnosticSeverity::Error));
        assert_eq!(GUARDRAIL_RULE_SET, "decision-strict/v1");
    }

    #[test]
    fn sql_credentials_and_destinations_lint_only_dynamic_or_literal_risk() {
        let risky = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{"id":"risk","entry":["sql","http"],"guardrails":{"ruleSet":"decision-strict/v1"}},
              "nodes":[
                {"id":"sql","operation":"sql.query","input":{"statement":{"$concat":["SELECT * FROM accounts WHERE id = ","@event.id"]}}},
                {"id":"safe-sql","operation":"sql.query","input":{"statement":"SELECT 1"}},
                {"id":"http","operation":"http.request","input":{"url":{"$concat":["https://","@event.host"]},"headers":{"Authorization":"Bearer abc"},"query":{"api_key":"sk_live_123"}}},
                {"id":"safe-http","operation":"http.request","input":{"url":"https://api.example.test","headers":{"Authorization":"@secret.API_TOKEN"}}}
              ]
            }"#,
        );

        let diagnostics = risky.validate_guardrails();
        let found = diagnostics
            .iter()
            .map(|diagnostic| (diagnostic.code.as_str(), diagnostic.subject.as_deref()))
            .collect::<Vec<_>>();
        assert!(found.contains(&("sql_statement_from_expression", Some("sql"))));
        assert!(found.contains(&("literal_credential", Some("http"))));
        assert!(found.contains(&("dynamic_destination", Some("http"))));
        assert!(!found.iter().any(|(code, subject)| {
            *subject == Some("safe-sql") && *code == "sql_statement_from_expression"
        }));
        assert!(!found.iter().any(|(code, subject)| {
            *subject == Some("safe-http") && *code == "dynamic_destination"
        }));

        let suppressed = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{
                "id":"risk",
                "entry":["http"],
                "guardrails":{
                  "ruleSet":"decision-strict/v1",
                  "suppressions":[{
                    "code":"dynamic_destination",
                    "target":"http",
                    "reason":"The host reference is constrained by the deployment's egress policy."
                  }]
                }
              },
              "nodes":[{"id":"http","operation":"http.request","input":{"url":"@event.url"}}]
            }"#,
        );
        assert!(
            !suppressed
                .validate_guardrails()
                .iter()
                .any(|diagnostic| diagnostic.code == "dynamic_destination")
        );
    }

    #[test]
    fn external_loop_calls_and_costly_subject_calls_respect_controls_and_cache_keys() {
        let document = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{"id":"loop","entry":["each","controlled","bureau"],"guardrails":{"ruleSet":"decision-strict/v1"}},
              "nodes":[
                {"id":"each","operation":"core.for_each","input":{"items":[1],"body":[{"id":"call","operation":"http.request","input":{"url":"https://api.example.test"}},{"id":"frame-call","operation":"dataframe.execute","input":{}}]}},
                {"id":"controlled","operation":"core.for_each","input":{"items":[1],"maxConcurrency":4,"body":[{"id":"call2","operation":"http.request","input":{"url":"https://api.example.test"}}]}},
                {"id":"bureau","operation":"http.request","costlySubjectCall":true},
                {"id":"cached-bureau","operation":"http.request","costlySubjectCall":true,"cache":{"key":"@event.subjectId","ttlSeconds":3600}}
              ]
            }"#,
        );

        let diagnostics = document.validate_guardrails();
        let found = diagnostics
            .iter()
            .map(|diagnostic| (diagnostic.code.as_str(), diagnostic.subject.as_deref()))
            .collect::<Vec<_>>();
        assert!(found.contains(&("external_call_in_loop", Some("call"))));
        assert!(found.contains(&("external_call_in_loop", Some("frame-call"))));
        assert!(found.contains(&("uncached_subject_call", Some("bureau"))));
        assert!(!found.contains(&("external_call_in_loop", Some("call2"))));
        assert!(!found.contains(&("uncached_subject_call", Some("cached-bureau"))));

        let suppressed = parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{
                "id":"loop",
                "entry":["each"],
                "guardrails":{
                  "ruleSet":"decision-strict/v1",
                  "suppressions":[{
                    "code":"external_call_in_loop",
                    "target":"call",
                    "reason":"The connector request is bounded by the upstream service quota."
                  }]
                }
              },
              "nodes":[{"id":"each","operation":"core.for_each","input":{"items":[1],"body":[{"id":"call","operation":"http.request","input":{"url":"https://api.example.test"}}]}}]
            }"#,
        );
        assert!(
            !suppressed
                .validate_guardrails()
                .iter()
                .any(|diagnostic| diagnostic.code == "external_call_in_loop")
        );
    }
}
