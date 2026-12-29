use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde_json::Value;

use crate::domain::node::Operation;
use crate::domain::workflow::{NodeTracePolicy, TraceValuePolicy, WorkflowTracePolicy};
use crate::expressions::{AtReference, PathSegments, ReferenceKind, Segment};
use crate::semantic::catalog::{OperationCatalog, OperationEntry};

use super::super::{AuthoringDiagnostic, AuthoringNode, AuthoringWorkflow};

type FieldPath = Vec<String>;
type ClassifiedOutputs = BTreeMap<String, BTreeSet<FieldPath>>;

const CLASSIFICATION_KEYWORD: &str = "x-flektor-classification";

pub(super) fn validate_data_classification(
    document: &AuthoringWorkflow,
    catalog: Option<&OperationCatalog>,
) -> Vec<AuthoringDiagnostic> {
    let sensitive_data = document
        .workflow
        .sensitive_data
        .as_deref()
        .unwrap_or_default();
    let mut classified_outputs = BTreeMap::<String, BTreeSet<FieldPath>>::new();

    for path in sensitive_data {
        if let Some((node, output_path)) = node_output_sensitive_path(path) {
            classified_outputs
                .entry(node)
                .or_default()
                .insert(output_path);
        }
    }
    if let Some(schema) = &document.workflow.input_schema {
        add_schema_classifications(schema, &mut classified_outputs, "@event");
    }

    for node in &document.nodes {
        if let Some(schema) = &node.output_schema {
            add_schema_classifications(schema, &mut classified_outputs, &node.id);
        }
        if let Some(schema) = catalog
            .and_then(|catalog| catalog.find(&node.operation))
            .map(|operation| &operation.output_schema)
        {
            add_schema_classifications(schema, &mut classified_outputs, &node.id);
        }
    }
    propagate_classifications(document, &mut classified_outputs, sensitive_data);

    let mut diagnostics = Vec::new();
    for (index, node) in document.nodes.iter().enumerate() {
        let operation = catalog.and_then(|catalog| catalog.find(&node.operation));
        let input_path = format!("nodes[{index}].input");
        let has_classified_input =
            contains_classified_reference(&node.input, &classified_outputs, sensitive_data);

        if node.cache.as_ref().is_some_and(|cache| {
            contains_classified_reference(&cache.key, &classified_outputs, sensitive_data)
        }) {
            diagnostics.push(diagnostic(
                "classified_data_to_cache_key",
                format!("nodes[{index}].cache.key"),
                &node.id,
            ));
        }

        if has_classified_failure_message(node, &classified_outputs, sensitive_data) {
            diagnostics.push(diagnostic(
                "classified_data_to_failure_message",
                format!("nodes[{index}].input.message"),
                &node.id,
            ));
        }

        if has_classified_input
            && operation.is_some_and(|entry| {
                entry.capabilities.contains("http")
                    || entry.name.to_ascii_lowercase().contains("http")
            })
        {
            diagnostics.push(diagnostic(
                "classified_data_to_http_request",
                input_path.clone(),
                &node.id,
            ));
        }

        if has_classified_input && is_publish_event(node, operation) {
            diagnostics.push(diagnostic(
                "classified_data_to_publish_event",
                input_path,
                &node.id,
            ));
        }

        if node_trace_captures_all_inputs(&node.trace) && has_classified_input {
            diagnostics.push(diagnostic(
                "classified_data_to_trace_all",
                format!("nodes[{index}].trace.input"),
                &node.id,
            ));
        }

        if node_trace_captures_all_outputs(&node.trace)
            && output_is_classified(&classified_outputs, &node.id)
        {
            diagnostics.push(diagnostic(
                "classified_data_to_trace_all",
                format!("nodes[{index}].trace.output"),
                &node.id,
            ));
        }
    }

    if document.workflow.output_mode.as_deref() != Some("none")
        && let Some(response_node) = document.workflow.response_node.as_deref()
        && output_is_classified(&classified_outputs, response_node)
    {
        diagnostics.push(diagnostic(
            "classified_data_to_workflow_output",
            "workflow.responseNode".into(),
            response_node,
        ));
    }

    if document.workflow.output_mode.as_deref() != Some("none")
        && document.workflow.response_node.is_none()
        && !document
            .nodes
            .iter()
            .any(|node| node.engine_operation() == Operation::End)
    {
        for (index, node) in document.nodes.iter().enumerate() {
            let is_last_step = !document
                .edges
                .iter()
                .any(|edge| edge.always_follows_success_of(&node.id));
            if is_last_step && output_is_classified(&classified_outputs, &node.id) {
                diagnostics.push(diagnostic(
                    "classified_data_to_workflow_output",
                    format!("nodes[{index}]"),
                    &node.id,
                ));
            }
        }
    }

    if trace_captures_all(&document.workflow.trace, "outputs")
        && classified_outputs.values().any(|paths| !paths.is_empty())
    {
        diagnostics.push(AuthoringDiagnostic::new(
            "classified_data_to_trace_all",
            "workflow.trace.capture.outputs",
        ));
    }

    if trace_captures_all(&document.workflow.trace, "inputs")
        && (schema_has_classification(document.workflow.input_schema.as_ref())
            || sensitive_data
                .iter()
                .any(|path| !path.starts_with("nodes.")))
    {
        diagnostics.push(AuthoringDiagnostic::new(
            "classified_data_to_trace_all",
            "workflow.trace.capture.inputs",
        ));
    }

    diagnostics
}

fn diagnostic(code: &str, path: String, node_id: &str) -> AuthoringDiagnostic {
    let mut diagnostic = AuthoringDiagnostic::new(code, path);
    diagnostic.subject = Some(node_id.to_string());
    diagnostic
}

fn propagate_classifications(
    document: &AuthoringWorkflow,
    outputs: &mut ClassifiedOutputs,
    sensitive_data: &[String],
) {
    let mut consumers = BTreeMap::<String, Vec<usize>>::new();
    for (index, node) in document.nodes.iter().enumerate() {
        let mut dependencies = BTreeSet::new();
        collect_node_output_references(&node.input, &mut dependencies);
        for dependency in dependencies {
            consumers.entry(dependency).or_default().push(index);
        }
    }

    let mut pending = VecDeque::from_iter(0..document.nodes.len());
    let mut queued = vec![true; document.nodes.len()];
    while let Some(index) = pending.pop_front() {
        queued[index] = false;
        let node = &document.nodes[index];
        if !contains_classified_reference(&node.input, outputs, sensitive_data) {
            continue;
        }
        let classified_fields = if node.operation.eq_ignore_ascii_case("core.mapping") {
            node.input
                .as_object()
                .map(|fields| {
                    fields
                        .iter()
                        .filter(|(_, value)| {
                            contains_classified_reference(value, outputs, sensitive_data)
                        })
                        .map(|(field, _)| vec![field.clone()])
                        .collect::<Vec<_>>()
                })
                .filter(|fields| !fields.is_empty())
                .unwrap_or_else(|| vec![Vec::new()])
        } else {
            vec![Vec::new()]
        };
        let node_outputs = outputs.entry(node.id.clone()).or_default();
        let previous_count = node_outputs.len();
        node_outputs.extend(classified_fields);
        if node_outputs.len() == previous_count {
            continue;
        }
        for consumer in consumers.get(&node.id).into_iter().flatten() {
            if !queued[*consumer] {
                pending.push_back(*consumer);
                queued[*consumer] = true;
            }
        }
    }
}

fn collect_node_output_references(value: &Value, references: &mut BTreeSet<String>) {
    match value {
        Value::String(reference) if reference.trim_start().starts_with('@') => {
            if let Ok(reference) = AtReference::parse(reference)
                && reference.kind == ReferenceKind::NodeOutput
                && let Some(node) = reference.node
            {
                references.insert(node.to_string());
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_node_output_references(item, references);
            }
        }
        Value::Object(fields) => {
            for item in fields.values() {
                collect_node_output_references(item, references);
            }
        }
        _ => {}
    }
}

fn is_publish_event(node: &AuthoringNode, operation: Option<&OperationEntry>) -> bool {
    node.operation.eq_ignore_ascii_case("core.publish_event")
        || operation.is_some_and(|entry| {
            entry.capabilities.iter().any(|capability| {
                capability == "flektor.messaging.publish.v1"
                    || capability == "flektor.messaging.publish_batch.v1"
            })
        })
}

fn has_classified_failure_message(
    node: &AuthoringNode,
    outputs: &ClassifiedOutputs,
    sensitive_data: &[String],
) -> bool {
    let operation = node.operation.to_ascii_lowercase();
    if !["core.assert", "core.fail", "core.raise"].contains(&operation.as_str()) {
        return false;
    }
    let Some(input) = node.input.as_object() else {
        return false;
    };
    ["message", "failureMessage", "errorMessage"]
        .iter()
        .filter_map(|key| input.get(*key))
        .any(|value| contains_classified_reference(value, outputs, sensitive_data))
}

fn trace_captures_all(trace: &Option<WorkflowTracePolicy>, side: &str) -> bool {
    trace
        .as_ref()
        .and_then(|trace| trace.capture.as_ref())
        .and_then(|capture| serde_json::to_value(capture).ok())
        .and_then(|capture| {
            capture
                .get(side)
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .is_some_and(|selection| selection == "all")
}

fn node_trace_captures_all_inputs(trace: &Option<NodeTracePolicy>) -> bool {
    trace.as_ref().is_some_and(|trace| {
        trace.record_input == Some(true) || trace_value_captures_all(trace.input.as_ref())
    })
}

fn node_trace_captures_all_outputs(trace: &Option<NodeTracePolicy>) -> bool {
    trace
        .as_ref()
        .is_some_and(|trace| trace_value_captures_all(trace.output.as_ref()))
}

fn trace_value_captures_all(policy: Option<&TraceValuePolicy>) -> bool {
    policy.is_some_and(|policy| policy.enabled == Some(true) && policy.fields.is_none())
}

fn output_is_classified(outputs: &ClassifiedOutputs, node: &str) -> bool {
    outputs.get(node).is_some_and(|paths| !paths.is_empty())
}

fn contains_classified_reference(
    value: &Value,
    outputs: &ClassifiedOutputs,
    sensitive_data: &[String],
) -> bool {
    match value {
        Value::String(reference) if reference.trim_start().starts_with('@') => {
            reference_is_classified(reference, outputs, sensitive_data)
        }
        Value::Array(items) => items
            .iter()
            .any(|item| contains_classified_reference(item, outputs, sensitive_data)),
        Value::Object(fields) => fields
            .values()
            .any(|item| contains_classified_reference(item, outputs, sensitive_data)),
        _ => false,
    }
}

fn reference_is_classified(
    reference: &str,
    outputs: &ClassifiedOutputs,
    sensitive_data: &[String],
) -> bool {
    let Ok(reference) = AtReference::parse(reference) else {
        return false;
    };
    let reference_path = reference
        .json_path
        .as_deref()
        .map(path_segments)
        .unwrap_or_default();
    let output_source = match reference.kind {
        ReferenceKind::Event => Some("@event"),
        ReferenceKind::NodeOutput => reference.node,
        _ => None,
    };
    if output_source.is_some_and(|source| {
        outputs.get(source).is_some_and(|classified| {
            if reference_path.is_empty() {
                !classified.is_empty()
            } else {
                classified
                    .iter()
                    .any(|classified_path| path_is_prefix(classified_path, &reference_path))
            }
        })
    }) {
        return true;
    }
    sensitive_data
        .iter()
        .any(|candidate| sensitive_path_matches(candidate, &reference, &reference_path))
}

fn sensitive_path_matches(
    candidate: &str,
    reference: &AtReference<'_>,
    reference_path: &[String],
) -> bool {
    let candidate = path_segments(candidate);
    if candidate.is_empty() {
        return false;
    }
    if candidate.len() >= 3 && candidate[0].eq_ignore_ascii_case("nodes") {
        if !candidate[2].eq_ignore_ascii_case("output")
            || reference.kind != ReferenceKind::NodeOutput
            || reference
                .node
                .is_none_or(|node| !node.eq_ignore_ascii_case(&candidate[1]))
        {
            return false;
        }
        return path_is_prefix(&candidate[3..], reference_path)
            || path_is_prefix(reference_path, &candidate[3..]);
    }
    let candidate = candidate
        .iter()
        .map(|part| part.to_ascii_lowercase())
        .collect::<Vec<_>>();
    let reference_path = reference_path
        .iter()
        .map(|part| part.to_ascii_lowercase())
        .collect::<Vec<_>>();
    path_is_suffix(&candidate, &reference_path) || path_is_prefix(&candidate, &reference_path)
}

fn node_output_sensitive_path(candidate: &str) -> Option<(String, FieldPath)> {
    let parts = path_segments(candidate);
    if parts.len() < 3
        || !parts[0].eq_ignore_ascii_case("nodes")
        || !parts[2].eq_ignore_ascii_case("output")
    {
        return None;
    }
    Some((parts[1].clone(), parts[3..].to_vec()))
}

fn path_segments(path: &str) -> FieldPath {
    let path = path.trim().trim_start_matches('$').trim_start_matches('.');
    PathSegments::new(path)
        .filter_map(Result::ok)
        .map(|segment| match segment {
            Segment::Key(key) => key.to_string(),
            Segment::Index(index) => index.to_string(),
        })
        .collect()
}

fn path_is_prefix(prefix: &[String], value: &[String]) -> bool {
    prefix.len() <= value.len()
        && prefix
            .iter()
            .zip(value)
            .all(|(expected, actual)| expected == "*" || expected.eq_ignore_ascii_case(actual))
}

fn path_is_suffix(suffix: &[String], value: &[String]) -> bool {
    suffix.len() <= value.len() && path_is_prefix(suffix, &value[value.len() - suffix.len()..])
}

fn add_schema_classifications(schema: &Value, outputs: &mut ClassifiedOutputs, node: &str) {
    let mut paths = BTreeSet::new();
    collect_schema_classifications(
        schema,
        schema,
        &mut Vec::new(),
        &mut Vec::new(),
        0,
        &mut paths,
    );
    if !paths.is_empty() {
        outputs.entry(node.to_string()).or_default().extend(paths);
    }
}

fn collect_schema_classifications(
    schema: &Value,
    root: &Value,
    path: &mut FieldPath,
    reference_stack: &mut Vec<String>,
    depth: usize,
    output: &mut BTreeSet<FieldPath>,
) {
    if depth > 64 {
        return;
    }
    let Some(schema) = schema.as_object() else {
        return;
    };
    if schema
        .get(CLASSIFICATION_KEYWORD)
        .and_then(Value::as_str)
        .is_some_and(|value| !value.is_empty())
    {
        output.insert(path.clone());
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str)
        && !reference_stack.iter().any(|active| active == reference)
        && let Some(target) = reference
            .strip_prefix('#')
            .and_then(|pointer| root.pointer(pointer))
    {
        reference_stack.push(reference.to_string());
        collect_schema_classifications(target, root, path, reference_stack, depth + 1, output);
        reference_stack.pop();
    }
    if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
        for (name, child) in properties {
            path.push(name.clone());
            collect_schema_classifications(child, root, path, reference_stack, depth + 1, output);
            path.pop();
        }
    }
    for keyword in ["items", "additionalProperties"] {
        if let Some(child) = schema.get(keyword).filter(|child| child.is_object()) {
            path.push("*".to_string());
            collect_schema_classifications(child, root, path, reference_stack, depth + 1, output);
            path.pop();
        }
    }
    for keyword in [
        "allOf",
        "anyOf",
        "oneOf",
        "prefixItems",
        "if",
        "then",
        "else",
    ] {
        match schema.get(keyword) {
            Some(Value::Array(children)) => {
                for child in children {
                    collect_schema_classifications(
                        child,
                        root,
                        path,
                        reference_stack,
                        depth + 1,
                        output,
                    );
                }
            }
            Some(child @ Value::Object(_)) => {
                collect_schema_classifications(
                    child,
                    root,
                    path,
                    reference_stack,
                    depth + 1,
                    output,
                );
            }
            _ => {}
        }
    }
}

fn schema_has_classification(schema: Option<&Value>) -> bool {
    let Some(schema) = schema else {
        return false;
    };
    let mut paths = BTreeSet::new();
    collect_schema_classifications(
        schema,
        schema,
        &mut Vec::new(),
        &mut Vec::new(),
        0,
        &mut paths,
    );
    !paths.is_empty()
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::semantic::authoring::AuthoringDiagnosticSeverity;
    use crate::semantic::catalog::{OperationCatalog, OperationEntry, OperationLimits};
    use crate::semantic::contracts::ResourceLimits;

    use super::AuthoringWorkflow;

    fn catalog() -> OperationCatalog {
        let limits = OperationLimits::engine_defaults();
        OperationCatalog::new(
            "1.0.0",
            vec![
                OperationEntry {
                    name: "connector.lookup".into(),
                    input_schema: json!({"type":"object"}),
                    output_schema: json!({
                        "type":"object",
                        "properties":{"ssn":{"type":"string", "x-flektor-classification":"personal"}}
                    }),
                    capabilities: Default::default(),
                    effect: None,
                    effect_variants: Default::default(),
                    limits,
                },
                OperationEntry {
                    name: "FLEKTOR.HTTP:REQUEST".into(),
                    input_schema: json!({"type":"object"}),
                    output_schema: json!({"type":"object"}),
                    capabilities: ["http".into()].into_iter().collect(),
                    effect: None,
                    effect_variants: Default::default(),
                    limits: OperationLimits::engine_defaults(),
                },
            ],
        )
    }

    fn parse(source: &Value) -> AuthoringWorkflow {
        AuthoringWorkflow::parse(
            &serde_json::to_vec(source).expect("workflow JSON"),
            ResourceLimits::default(),
        )
        .expect("valid workflow")
    }

    #[test]
    fn classification_flows_through_mapping_to_http_request_parts() {
        let document = parse(&json!({
            "apiVersion":"1.0.0",
            "workflow":{"id":"classification","entry":["lookup"],"guardrails":{"ruleSet":"decision-strict/v1"}},
            "nodes":[
                {"id":"lookup","operation":"connector.lookup","input":{}},
                {"id":"map","operation":"core.mapping","input":{"private":"@node.lookup.output.ssn"}},
                {"id":"request","operation":"FLEKTOR.HTTP:REQUEST","input":{"request":{"body":{"ssn":"@node.map.output.private"}}}}
            ]
        }));

        let diagnostics = document.validate_guardrails_with_catalog(&catalog());

        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_http_request"
                && diagnostic.path == "nodes[2].input"
                && diagnostic.severity == Some(AuthoringDiagnosticSeverity::Warning)
        }));
    }

    #[test]
    fn classification_flows_through_forward_mapping_references_and_array_paths() {
        let document = parse(&json!({
            "apiVersion":"1.0.0",
            "workflow":{"id":"classification","entry":["request"],"guardrails":{"ruleSet":"decision-strict/v1"}},
            "nodes":[
                {"id":"request","operation":"FLEKTOR.HTTP:REQUEST","input":{"body":"@node.map.output.private"}},
                {"id":"map","operation":"core.mapping","input":{"private":"@node.lookup.output.contacts[0].email"}},
                {"id":"lookup","operation":"connector.lookup","input":{},"outputSchema":{
                    "type":"object",
                    "properties":{"contacts":{"type":"array","items":{"type":"object","properties":{
                        "email":{"type":"string","x-flektor-classification":"personal"}
                    }}}}
                }}
            ]
        }));

        let diagnostics = document.validate_guardrails_with_catalog(&catalog());

        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_http_request"
                && diagnostic.path == "nodes[0].input"
        }));
    }

    #[test]
    fn classified_cache_keys_and_failure_messages_are_non_suppressible_errors() {
        let document = parse(&json!({
            "apiVersion":"1.0.0",
            "workflow":{"id":"classification","entry":["lookup"],"guardrails":{
                "ruleSet":"decision-strict/v1",
                "suppressions":[{"code":"classified_data_to_cache_key","target":"cache","reason":"reviewed"}]
            }},
            "nodes":[
                {"id":"lookup","operation":"connector.lookup","input":{}},
                {"id":"cache","operation":"core.mapping","input":{"value":"@node.lookup.output.ssn"},"cache":{"key":"@node.lookup.output.ssn"}},
                {"id":"assert","operation":"core.assert","input":{"condition":true,"message":"@node.lookup.output.ssn"}}
            ]
        }));

        let diagnostics = document.validate_guardrails_with_catalog(&catalog());

        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_cache_key"
                && diagnostic.path == "nodes[1].cache.key"
                && diagnostic.severity == Some(AuthoringDiagnosticSeverity::Error)
        }));
        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_failure_message"
                && diagnostic.path == "nodes[2].input.message"
                && diagnostic.severity == Some(AuthoringDiagnosticSeverity::Error)
        }));
        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "guardrail_suppression_invalid"
                && diagnostic.path == "workflow.guardrails.suppressions[0]"
        }));
    }

    #[test]
    fn sensitive_data_names_classify_event_fields_and_block_trace_all() {
        let document = parse(&json!({
            "apiVersion":"1.0.0",
            "workflow":{"id":"classification","entry":["publish"],"sensitiveData":["customer.ssn"],
                "trace":{"capture":{"inputs":"all"}},"guardrails":{"ruleSet":"decision-strict/v1"}},
            "nodes":[
                {"id":"map","operation":"core.mapping","input":{"ssn":"@event.customer.ssn"}},
                {"id":"publish","operation":"core.publish_event","input":{"event":"credit.reviewed","payload":{"ssn":"@node.map.output.ssn"}}}
            ]
        }));

        let diagnostics = document.validate_guardrails_with_catalog(&catalog());

        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_publish_event"
                && diagnostic.path == "nodes[1].input"
        }));
        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_trace_all"
                && diagnostic.path == "workflow.trace.capture.inputs"
        }));
    }

    #[test]
    fn workflow_input_schema_classifications_flow_to_event_sinks() {
        let document = parse(&json!({
            "apiVersion":"1.0.0",
            "workflow":{
                "id":"classification",
                "entry":["request"],
                "inputSchema":{"type":"object","properties":{
                    "ssn":{"type":"string","x-flektor-classification":"personal"}
                }},
                "guardrails":{"ruleSet":"decision-strict/v1"}
            },
            "nodes":[
                {"id":"request","operation":"FLEKTOR.HTTP:REQUEST","input":{"body":"@event.ssn"}}
            ]
        }));

        let diagnostics = document.validate_guardrails_with_catalog(&catalog());

        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_http_request"
                && diagnostic.path == "nodes[0].input"
        }));
    }

    #[test]
    fn node_trace_capture_all_is_blocked_for_classified_input_and_output() {
        let document = parse(&json!({
            "apiVersion":"1.0.0",
            "workflow":{"id":"classification","entry":["source"],"guardrails":{"ruleSet":"decision-strict/v1"}},
            "nodes":[
                {
                    "id":"source",
                    "operation":"core.mapping",
                    "input":{"secret":"@event.secret"},
                    "outputSchema":{"type":"object","properties":{"secret":{"type":"string","x-flektor-classification":"personal"}}},
                    "trace":{"output":{"enabled":true}}
                },
                {
                    "id":"consume",
                    "operation":"core.mapping",
                    "input":{"secret":"@node.source.output.secret"},
                    "trace":{"recordInput":true}
                }
            ]
        }));

        let diagnostics = document.validate_guardrails_with_catalog(&catalog());

        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_trace_all"
                && diagnostic.path == "nodes[0].trace.output"
        }));
        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "classified_data_to_trace_all"
                && diagnostic.path == "nodes[1].trace.input"
        }));
    }
}
