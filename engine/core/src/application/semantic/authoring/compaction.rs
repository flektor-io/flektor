//! Conservative, semantic-only advice for folding pure Graph nodes.

use std::collections::{HashMap, HashSet};

use crate::domain::node::Operation;
use crate::domain::workflow::{Edge, EdgeOutcome, Endpoint};
use crate::expressions::{AtReference, ReferenceKind};
use crate::semantic::authoring::{AuthoringNode, AuthoringWorkflow};
use serde_json::Value;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GraphCompactionAnalysis {
    pub warnings: Vec<GraphCompactionWarning>,
    pub summary: Option<GraphCompactionSummary>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphCompactionWarning {
    pub code: &'static str,
    pub path: String,
    pub subject: String,
    pub suggestion: String,
    pub folded_nodes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphCompactionSummary {
    pub foldable_nodes: usize,
    pub chains: usize,
    pub nodes_after_folding: usize,
}

#[derive(Default)]
struct Usage {
    consumer: Option<usize>,
    multiple_consumers: bool,
    input_keys: Vec<String>,
    input_key_set: HashSet<String>,
    external: bool,
    predicate_edges: Vec<usize>,
    predicate_edge_set: HashSet<usize>,
}

impl AuthoringWorkflow {
    /// Finds pure mappings and conditions that can be folded without changing outputs.
    pub fn graph_compaction_analysis(&self) -> GraphCompactionAnalysis {
        analyze(self)
    }
}

fn analyze(document: &AuthoringWorkflow) -> GraphCompactionAnalysis {
    let node_count = document.nodes.len();
    if node_count == 0 || !document.fragments.is_empty() {
        return GraphCompactionAnalysis::default();
    }

    let node_indices = document
        .nodes
        .iter()
        .enumerate()
        .map(|(index, node)| (node.id.as_str(), index))
        .collect::<HashMap<_, _>>();
    let mut usage = (0..node_count)
        .map(|_| Usage::default())
        .collect::<Vec<_>>();

    for (consumer, node) in document.nodes.iter().enumerate() {
        if let Some(object) = node.input.as_object() {
            for (key, value) in object {
                visit_references(value, &mut |reference| {
                    record_input_reference(&reference, key, consumer, &node_indices, &mut usage);
                });
            }
        } else {
            visit_references(&node.input, &mut |reference| {
                record_input_reference(&reference, "$input", consumer, &node_indices, &mut usage);
            });
        }

        // A reference in node metadata observes behavior that folding could remove.
        if let Ok(mut value) = serde_json::to_value(node) {
            if let Some(object) = value.as_object_mut() {
                object.remove("input");
            }
            mark_external_references(&value, &node_indices, &mut usage);
        }
    }

    for (edge_index, edge) in document.edges.iter().enumerate() {
        for_each_edge_predicate(edge, &mut |value| {
            visit_references(value, &mut |reference| {
                let Some(node_name) = reference.node else {
                    return;
                };
                let Some(&target) = node_indices.get(node_name) else {
                    return;
                };
                if reference.kind == ReferenceKind::NodeOutput {
                    if usage[target].predicate_edge_set.insert(edge_index) {
                        usage[target].predicate_edges.push(edge_index);
                    }
                } else {
                    usage[target].external = true;
                }
            });
        });
    }

    // Workflow outputs, hooks, handlers, and deferred declarations are not fold destinations.
    for value in [
        serde_json::to_value(&document.workflow).ok(),
        serde_json::to_value(&document.defers).ok(),
        serde_json::to_value(&document.handlers).ok(),
        serde_json::to_value(&document.event_catalog).ok(),
        serde_json::to_value(&document.lets).ok(),
        serde_json::to_value(&document.consts).ok(),
    ]
    .into_iter()
    .flatten()
    {
        mark_external_references(&value, &node_indices, &mut usage);
    }

    let mut incoming = vec![Vec::new(); node_count];
    let mut outgoing = vec![Vec::new(); node_count];
    for (edge_index, edge) in document.edges.iter().enumerate() {
        endpoint_node_indices(&edge.from, &node_indices, &mut |index| {
            outgoing[index].push(edge_index);
        });
        endpoint_node_indices(&edge.to, &node_indices, &mut |index| {
            incoming[index].push(edge_index);
        });
    }

    let mut entries = vec![false; node_count];
    for entry in &document.workflow.entry {
        if let Some(index) = node_indices.get(entry.as_str()) {
            entries[*index] = true;
        }
    }
    let response_node = document
        .workflow
        .response_node
        .as_deref()
        .and_then(|node| node_indices.get(node).copied());

    let mut mapping_candidates = vec![false; node_count];
    let mut consumers = vec![None; node_count];
    let mut condition_candidates = vec![false; node_count];

    for (index, node) in document.nodes.iter().enumerate() {
        if !safe_to_fold(node) || response_node == Some(index) || usage[index].external {
            continue;
        }
        let operation = operation(node);
        if operation == Operation::Mapping
            && usage[index].consumer.is_some()
            && !usage[index].multiple_consumers
            && usage[index].predicate_edges.is_empty()
        {
            let consumer = usage[index].consumer.unwrap_or(index);
            if consumer != index
                && !is_end(&document.nodes[consumer])
                && plain_mapping_edges(
                    &node.id,
                    &document.nodes[consumer].id,
                    &document.edges,
                    &incoming[index],
                    &outgoing[index],
                    entries[index],
                )
            {
                mapping_candidates[index] = true;
                consumers[index] = Some(consumer);
            }
        }

        if matches!(operation, Operation::Mapping | Operation::Match)
            && usage[index].consumer.is_none()
            && !usage[index].multiple_consumers
            && !usage[index].predicate_edges.is_empty()
            && condition_edges_are_foldable(
                &document.edges,
                &incoming[index],
                &outgoing[index],
                &usage[index].predicate_edge_set,
                &node.id,
            )
        {
            condition_candidates[index] = true;
        }
    }

    let (chain_warnings, in_chains) = chain_warnings(
        &document.nodes,
        &document.edges,
        &mapping_candidates,
        &consumers,
        &incoming,
        &outgoing,
    );
    let mut warnings = chain_warnings;
    for (index, node) in document.nodes.iter().enumerate() {
        if mapping_candidates[index] && !in_chains[index] {
            let consumer = consumers[index].unwrap_or(index);
            let keys = usage[index].input_keys.clone();
            let keys = bounded_list(&keys, 8);
            warnings.push(GraphCompactionWarning {
                code: "foldable_mapping_node",
                path: format!("nodes[{index}]"),
                subject: node.id.clone(),
                suggestion: format!(
                    "Move the mapping expression into the input of '{}'{}.",
                    document.nodes[consumer].id,
                    if keys.is_empty() {
                        String::new()
                    } else {
                        format!(" for {keys}")
                    }
                ),
                folded_nodes: 1,
            });
        }
        if condition_candidates[index] {
            let edge_labels = usage[index]
                .predicate_edges
                .iter()
                .map(|edge| edge.to_string())
                .collect::<Vec<_>>();
            warnings.push(GraphCompactionWarning {
                code: "condition_only_node",
                path: format!("nodes[{index}]"),
                subject: node.id.clone(),
                suggestion: format!(
                    "Move the condition into the `when` predicate on edge(s) {}.",
                    bounded_list(&edge_labels, 8)
                ),
                folded_nodes: 1,
            });
        }
    }
    if warnings.is_empty() {
        return GraphCompactionAnalysis::default();
    }
    let foldable_nodes = warnings.iter().map(|warning| warning.folded_nodes).sum();
    let chains = warnings
        .iter()
        .filter(|warning| warning.code == "foldable_mapping_chain")
        .count();
    GraphCompactionAnalysis {
        warnings,
        summary: Some(GraphCompactionSummary {
            foldable_nodes,
            chains,
            nodes_after_folding: node_count.saturating_sub(foldable_nodes),
        }),
    }
}

fn record_input_reference(
    reference: &AtReference<'_>,
    key: &str,
    consumer: usize,
    node_indices: &HashMap<&str, usize>,
    usage: &mut [Usage],
) {
    let Some(node_name) = reference.node else {
        return;
    };
    let Some(&target) = node_indices.get(node_name) else {
        return;
    };
    if reference.kind != ReferenceKind::NodeOutput {
        usage[target].external = true;
        return;
    }
    match usage[target].consumer {
        Some(existing) if existing != consumer => usage[target].multiple_consumers = true,
        None => usage[target].consumer = Some(consumer),
        _ => {}
    }
    let key = key.to_owned();
    if usage[target].input_key_set.insert(key.clone()) {
        usage[target].input_keys.push(key);
    }
}

fn mark_external_references(
    value: &Value,
    node_indices: &HashMap<&str, usize>,
    usage: &mut [Usage],
) {
    visit_references(value, &mut |reference| {
        let Some(node_name) = reference.node else {
            return;
        };
        let Some(&target) = node_indices.get(node_name) else {
            return;
        };
        usage[target].external = true;
    });
}

fn visit_references(value: &Value, visit: &mut impl FnMut(AtReference<'_>)) {
    match value {
        Value::String(source) => {
            if let Ok(reference) = AtReference::parse(source) {
                visit(reference);
            }
        }
        Value::Array(values) => {
            for value in values {
                visit_references(value, visit);
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                visit_references(value, visit);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn for_each_edge_predicate(edge: &Edge, visit: &mut impl FnMut(&Value)) {
    if let Some(when) = &edge.when {
        for value in when.values() {
            visit(value);
        }
    }
    endpoint_predicates(&edge.from, visit);
    endpoint_predicates(&edge.to, visit);
}

fn endpoint_predicates(endpoint: &Endpoint, visit: &mut impl FnMut(&Value)) {
    match endpoint {
        Endpoint::Node(_) => {}
        Endpoint::Reference(reference) => {
            if let Some(when) = &reference.when {
                for value in when.values() {
                    visit(value);
                }
            }
        }
        Endpoint::All(group) => {
            for endpoint in &group.all {
                endpoint_predicates(endpoint, visit);
            }
        }
        Endpoint::Any(group) => {
            for endpoint in &group.any {
                endpoint_predicates(endpoint, visit);
            }
        }
    }
}

fn endpoint_node_indices(
    endpoint: &Endpoint,
    node_indices: &HashMap<&str, usize>,
    visit: &mut impl FnMut(usize),
) {
    match endpoint {
        Endpoint::Node(node) => {
            if let Some(index) = node_indices.get(node.as_str()) {
                visit(*index);
            }
        }
        Endpoint::Reference(reference) => {
            if let Some(index) = node_indices.get(reference.node.as_str()) {
                visit(*index);
            }
        }
        Endpoint::All(group) => {
            for endpoint in &group.all {
                endpoint_node_indices(endpoint, node_indices, visit);
            }
        }
        Endpoint::Any(group) => {
            for endpoint in &group.any {
                endpoint_node_indices(endpoint, node_indices, visit);
            }
        }
    }
}

fn plain_mapping_edges(
    candidate: &str,
    consumer: &str,
    edges: &[Edge],
    incoming: &[usize],
    outgoing: &[usize],
    is_entry: bool,
) -> bool {
    if outgoing.len() != 1 || (incoming.is_empty() && !is_entry) {
        return false;
    }
    if incoming
        .iter()
        .any(|edge| !is_plain_success_edge(&edges[*edge]))
    {
        return false;
    }
    let edge = &edges[outgoing[0]];
    is_plain_success_edge(edge)
        && endpoint_is_node(&edge.from, candidate)
        && endpoint_is_node(&edge.to, consumer)
}

fn condition_edges_are_foldable(
    edges: &[Edge],
    incoming: &[usize],
    outgoing: &[usize],
    predicate_edges: &HashSet<usize>,
    candidate: &str,
) -> bool {
    incoming.len() == 1
        && is_plain_success_edge(&edges[incoming[0]])
        && !outgoing.is_empty()
        && outgoing.iter().all(|edge_index| {
            let edge = &edges[*edge_index];
            predicate_edges.contains(edge_index)
                && is_direct_success_route(edge)
                && endpoint_is_node(&edge.from, candidate)
        })
}

fn is_plain_success_edge(edge: &Edge) -> bool {
    edge.when.is_none()
        && edge.error.is_none()
        && edge
            .on
            .is_none_or(|outcome| outcome == EdgeOutcome::Succeeded)
        && is_plain_endpoint(&edge.from)
        && is_plain_endpoint(&edge.to)
}

fn is_direct_success_route(edge: &Edge) -> bool {
    edge.error.is_none()
        && edge
            .on
            .is_none_or(|outcome| outcome == EdgeOutcome::Succeeded)
        && matches!(&edge.from, Endpoint::Node(_))
        && matches!(&edge.to, Endpoint::Node(_))
}

fn is_plain_endpoint(endpoint: &Endpoint) -> bool {
    match endpoint {
        Endpoint::Node(_) => true,
        Endpoint::Reference(reference) => {
            reference
                .on
                .is_none_or(|outcome| outcome == EdgeOutcome::Succeeded)
                && reference.when.is_none()
                && reference.weight.is_none()
        }
        Endpoint::All(_) | Endpoint::Any(_) => false,
    }
}

fn endpoint_is_node(endpoint: &Endpoint, node: &str) -> bool {
    match endpoint {
        Endpoint::Node(name) => name == node,
        Endpoint::Reference(reference) => reference.node == node,
        Endpoint::All(_) | Endpoint::Any(_) => false,
    }
}

fn safe_to_fold(node: &AuthoringNode) -> bool {
    !node.hermetic
        && node.fragment.is_none()
        && node.with.is_empty()
        && node.cancel_on.is_none()
        && node.flow_control.is_none()
        && node.breakpoint.is_none()
        && node.timeout.is_none()
        && node.retries.is_none()
        && node.retry.is_none()
        && node.cache.is_none()
        && node.circuit_breaker.is_none()
        && node.compensate_with.is_none()
        && !node.acknowledge_duplicate_effects
        && node.on_failure.is_none()
        && node.on_skip.is_none()
        && node.repeat.is_none()
        && node.precondition.is_none()
        && node.output_schema.is_none()
        && node.placement.is_none()
        && node.dispatch.is_none()
        && node.trace.is_none()
        && node.simulation.is_none()
}

fn operation(node: &AuthoringNode) -> Operation {
    Operation::from_kind(
        node.operation
            .strip_prefix("core.")
            .unwrap_or(&node.operation),
    )
}

fn is_end(node: &AuthoringNode) -> bool {
    operation(node) == Operation::End
}

fn chain_warnings(
    nodes: &[AuthoringNode],
    edges: &[Edge],
    candidates: &[bool],
    consumers: &[Option<usize>],
    incoming: &[Vec<usize>],
    outgoing: &[Vec<usize>],
) -> (Vec<GraphCompactionWarning>, Vec<bool>) {
    let mut warnings = Vec::new();
    let mut in_chains = vec![false; nodes.len()];
    let mut has_candidate_predecessor = vec![false; nodes.len()];
    for (candidate, consumer) in consumers.iter().enumerate() {
        if candidates[candidate]
            && let Some(consumer) = consumer
            && candidates[*consumer]
        {
            has_candidate_predecessor[*consumer] = true;
        }
    }
    for start in 0..nodes.len() {
        if !candidates[start] || has_candidate_predecessor[start] {
            continue;
        }
        let mut chain = vec![start];
        let mut current = start;
        while let Some(next) = consumers[current] {
            if !candidates[next]
                || incoming[next].len() != 1
                || outgoing[current].len() != 1
                || !is_plain_success_edge(&edges[outgoing[current][0]])
            {
                break;
            }
            chain.push(next);
            current = next;
        }
        if chain.len() < 2 {
            continue;
        }
        for index in &chain {
            in_chains[*index] = true;
        }
        let labels = chain
            .iter()
            .map(|index| nodes[*index].id.as_str())
            .collect::<Vec<_>>();
        let final_consumer = consumers[current].unwrap_or(current);
        warnings.push(GraphCompactionWarning {
            code: "foldable_mapping_chain",
            path: format!("nodes[{}]", chain[0]),
            subject: labels.join(" -> "),
            suggestion: format!(
                "Fold this mapping chain into the input of '{}'.",
                nodes[final_consumer].id
            ),
            folded_nodes: chain.len(),
        });
    }
    (warnings, in_chains)
}

fn bounded_list(values: &[String], maximum: usize) -> String {
    let mut listed = values.iter().take(maximum).cloned().collect::<Vec<_>>();
    if values.len() > maximum {
        listed.push(format!("and {} more", values.len() - maximum));
    }
    listed.join(", ")
}

#[cfg(test)]
mod tests {
    use super::GraphCompactionAnalysis;
    use crate::semantic::{AuthoringWorkflow, ResourceLimits};
    use serde_json::json;

    fn analysis(source: &ValueFixture) -> GraphCompactionAnalysis {
        let bytes = serde_json::to_vec(&source.0).expect("workflow JSON serializes");
        let workflow = AuthoringWorkflow::parse(&bytes, ResourceLimits::default())
            .expect("workflow authoring shape parses");
        workflow.graph_compaction_analysis()
    }

    struct ValueFixture(serde_json::Value);

    #[test]
    fn reports_foldable_mapping_and_consumer_input_keys() {
        let result = analysis(&ValueFixture(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "fold", "entry": ["map"]},
            "nodes": [
                {"id": "map", "operation": "core.mapping", "input": {"normalized": "@event.value"}},
                {"id": "consume", "operation": "core.mapping", "input": {"value": "@node.map.output.value"}}
            ],
            "edges": [{"from": "map", "to": "consume"}]
        })));

        assert_eq!(result.warnings.len(), 1);
        assert_eq!(result.warnings[0].code, "foldable_mapping_node");
        assert!(result.warnings[0].suggestion.contains("consume"));
        assert!(result.warnings[0].suggestion.contains("value"));
        assert_eq!(result.summary.unwrap().nodes_after_folding, 1);
    }

    #[test]
    fn reports_mapping_chain_once() {
        let result = analysis(&ValueFixture(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "chain", "entry": ["first"]},
            "nodes": [
                {"id": "first", "operation": "core.mapping", "input": {"a": "@event.value"}},
                {"id": "second", "operation": "core.mapping", "input": {"b": "@node.first.output.value"}},
                {"id": "consume", "operation": "core.mapping", "input": {"c": "@node.second.output.value"}}
            ],
            "edges": [
                {"from": "first", "to": "second"},
                {"from": "second", "to": "consume"}
            ]
        })));

        assert_eq!(result.warnings.len(), 1);
        assert_eq!(result.warnings[0].code, "foldable_mapping_chain");
        assert_eq!(result.warnings[0].folded_nodes, 2);
        assert_eq!(result.summary.unwrap().chains, 1);
    }

    #[test]
    fn reports_condition_only_mapping_when_predicate_absorbs_output() {
        let result = analysis(&ValueFixture(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "condition", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "core.mapping", "input": {}},
                {"id": "condition", "operation": "core.mapping", "input": {"allowed": "@event.allowed"}},
                {"id": "done", "operation": "core.mapping", "input": {}}
            ],
            "edges": [
                {"from": "start", "to": "condition"},
                {"from": "condition", "to": "done", "when": {"$eq": ["@node.condition.output.value", true]}}
            ]
        })));

        assert_eq!(result.warnings.len(), 1);
        assert_eq!(result.warnings[0].code, "condition_only_node");
        assert!(result.warnings[0].suggestion.contains("edge(s) 1"));
    }

    #[test]
    fn exempts_trace_capture_and_multiple_consumers() {
        let traced = analysis(&ValueFixture(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "traced", "entry": ["map"]},
            "nodes": [
                {"id": "map", "operation": "core.mapping", "input": {}, "trace": {"name": "retain"}},
                {"id": "one", "operation": "core.mapping", "input": {"value": "@node.map.output.value"}}
            ],
            "edges": [{"from": "map", "to": "one"}]
        })));
        assert!(traced.warnings.is_empty());

        let shared = analysis(&ValueFixture(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "shared", "entry": ["map"]},
            "nodes": [
                {"id": "map", "operation": "core.mapping", "input": {}},
                {"id": "one", "operation": "core.mapping", "input": {"value": "@node.map.output.value"}},
                {"id": "two", "operation": "core.mapping", "input": {"value": "@node.map.output.value"}}
            ],
            "edges": [
                {"from": "map", "to": "one"},
                {"from": "map", "to": "two"}
            ]
        })));
        assert!(shared.warnings.is_empty());
    }

    #[test]
    fn exempts_each_node_policy_that_folding_would_remove() {
        let policy_fields = [
            ("hermetic", json!(true)),
            ("flowControl", json!({})),
            ("breakpoint", json!({})),
            ("onFailure", json!("continue")),
            ("onSkip", json!("continue")),
            ("dispatch", json!({"mode": "remote"})),
            ("simulation", json!({"forceFailure": true})),
            ("timeout", json!(10)),
            ("retries", json!({"maxAttempts": 2, "backoffMs": 0})),
            ("retry", json!({"profile": "quick"})),
            ("cache", json!({"key": "customer"})),
            ("circuitBreaker", json!({"group": "customer"})),
            (
                "repeat",
                json!({"mode": "while", "condition": {"$eq": [true, true]}, "intervalMs": 0, "limit": 1}),
            ),
            ("cancelOn", json!({"event": "cancel", "timeoutMs": 100})),
            ("outputSchema", json!({"type": "object"})),
            ("placement", json!({})),
            ("trace", json!({})),
        ];
        for (field, value) in policy_fields {
            let mut source = json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "policy", "entry": ["map"]},
                "nodes": [
                    {"id": "map", "operation": "core.mapping", "input": {"name": "@event.name"}},
                    {"id": "consume", "operation": "core.mapping", "input": {"value": "@node.map.output.value"}}
                ],
                "edges": [{"from": "map", "to": "consume"}]
            });
            source["nodes"][0][field] = value;
            let result = analysis(&ValueFixture(source));
            assert!(
                result.warnings.is_empty(),
                "{field} policy must prevent folding"
            );
        }
    }

    #[test]
    fn exempts_workflow_outputs_and_end_consumers() {
        let response_node = analysis(&ValueFixture(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "response", "entry": ["map"], "responseNode": "map"},
            "nodes": [
                {"id": "map", "operation": "core.mapping", "input": {}},
                {"id": "consume", "operation": "core.mapping", "input": {"value": "@node.map.output.value"}}
            ],
            "edges": [{"from": "map", "to": "consume"}]
        })));
        assert!(response_node.warnings.is_empty());

        let end_input = analysis(&ValueFixture(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "end-input", "entry": ["map"]},
            "nodes": [
                {"id": "map", "operation": "core.mapping", "input": {}},
                {"id": "done", "operation": "core.end", "input": {"value": "@node.map.output.value"}}
            ],
            "edges": [{"from": "map", "to": "done"}]
        })));
        assert!(end_input.warnings.is_empty());
    }

    #[test]
    fn reports_match_only_when_case_identity_is_not_used_elsewhere() {
        let mut source = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "match-condition", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "core.mapping", "input": {}},
                {"id": "choose", "operation": "core.match", "input": {"value": "@event.value"}},
                {"id": "done", "operation": "core.mapping", "input": {}}
            ],
            "edges": [
                {"from": "start", "to": "choose"},
                {"from": "choose", "to": "done", "when": {"$eq": ["@node.choose.output.case", "matched"]}}
            ]
        });
        let result = analysis(&ValueFixture(source.clone()));
        assert!(result.warnings.iter().any(|warning| {
            warning.code == "condition_only_node" && warning.subject == "choose"
        }));

        source["nodes"][2]["input"] = json!({"case": "@node.choose.output.case"});
        let shared_identity = analysis(&ValueFixture(source));
        assert!(shared_identity.warnings.is_empty());
    }
}
