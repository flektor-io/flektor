//! Control-flow, endpoint, and weighted-route authoring checks.

use crate::domain::workflow::{CompletionPolicy, Edge, EdgeOutcome, Endpoint};
use crate::expressions::TRIGGER;
use crate::semantic::authoring::routing::{
    collect_routing_leaves, contains_status_424, contains_weight, endpoint_contains_node,
    endpoint_has_when, endpoint_menu_arm, merge_when, predicate_matches_status, predicates_overlap,
    weighted_group,
};
use crate::semantic::authoring::{
    AuthoringDiagnostic, AuthoringNode, AuthoringWorkflow, WorkflowMetadata,
};
use serde_json::Value;
use std::collections::BTreeSet;

impl AuthoringWorkflow {
    pub(super) fn validate_http_routing_lints(
        nodes: &[AuthoringNode],
        edges: &[Edge],
        workflow: &WorkflowMetadata,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        for node in nodes {
            let is_http_envelope = node.operation.to_ascii_uppercase().contains("HTTP")
                && node
                    .input
                    .get("response")
                    .and_then(Value::as_object)
                    .and_then(|response| response.get("mode"))
                    .and_then(Value::as_str)
                    == Some("envelope");
            if !is_http_envelope {
                continue;
            }

            let mut routes = Vec::new();
            for (index, edge) in edges.iter().enumerate() {
                if endpoint_contains_node(&edge.from, &node.id) {
                    let mut targets = Vec::new();
                    collect_routing_leaves(&edge.to, edge.on, edge.when.as_ref(), &mut targets);
                    for (target, on, when) in targets {
                        routes.push((index, target, on, when));
                    }
                }
            }
            let has_success_consumer = routes.iter().any(|(_, _, on, when)| {
                *on == EdgeOutcome::Succeeded && predicate_matches_status(when.as_ref(), 200)
            });
            if has_success_consumer {
                for (index, target, on, when) in &routes {
                    if *on != EdgeOutcome::Succeeded
                        || !predicate_matches_status(when.as_ref(), 200)
                    {
                        continue;
                    }
                    let suspicious = nodes
                        .iter()
                        .find(|candidate| candidate.id == *target)
                        .is_some_and(|candidate| {
                            candidate.id.to_ascii_lowercase().contains("error")
                                || contains_status_424(&candidate.input)
                        });
                    if suspicious {
                        let mut diagnostic = AuthoringDiagnostic::new(
                            "http_error_handler_matches_success",
                            format!("edges[{index}].to"),
                        );
                        diagnostic.subject = Some(target.clone());
                        diagnostics.push(diagnostic);
                    }
                }
            }
        }

        if workflow.completion_policy.unwrap_or_default() != CompletionPolicy::FirstTerminal {
            return;
        }
        let terminal_ids = nodes
            .iter()
            .filter(|node| node.input.get("terminal").and_then(Value::as_bool) == Some(true))
            .map(|node| node.id.as_str())
            .collect::<BTreeSet<_>>();
        let mut terminal_routes = Vec::new();
        for (index, edge) in edges.iter().enumerate() {
            let mut sources = Vec::new();
            collect_routing_leaves(&edge.from, edge.on, edge.when.as_ref(), &mut sources);
            let mut targets = Vec::new();
            collect_routing_leaves(&edge.to, edge.on, edge.when.as_ref(), &mut targets);
            for (target, _, target_when) in targets {
                if !terminal_ids.contains(target.as_str()) {
                    continue;
                }
                for (source, source_on, source_when) in &sources {
                    terminal_routes.push((
                        index,
                        target.clone(),
                        source.clone(),
                        *source_on,
                        merge_when(source_when.as_ref(), target_when.as_ref()),
                    ));
                }
            }
        }
        for left_index in 0..terminal_routes.len() {
            for right_index in (left_index + 1)..terminal_routes.len() {
                let left = &terminal_routes[left_index];
                let right = &terminal_routes[right_index];
                if left.1 != right.1
                    && left.2 == right.2
                    && left.3 == right.3
                    && predicates_overlap(left.4.as_ref(), right.4.as_ref())
                {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "terminal_overlap",
                        format!("edges[{}].to", right.0),
                    ));
                }
            }
        }
    }

    pub(super) fn validate_endpoint(
        endpoint: &Endpoint,
        path: &str,
        node_ids: &BTreeSet<String>,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        match endpoint {
            Endpoint::Node(name) => {
                if name.trim().is_empty() || !node_ids.contains(name) {
                    let mut diagnostic =
                        AuthoringDiagnostic::new("unknown_edge_endpoint", path.to_string());
                    diagnostic.subject = Some(name.clone());
                    diagnostics.push(diagnostic);
                }
            }
            Endpoint::Reference(reference) => {
                if reference.node.trim().is_empty() || !node_ids.contains(&reference.node) {
                    let mut diagnostic =
                        AuthoringDiagnostic::new("unknown_edge_endpoint", format!("{path}.node"));
                    diagnostic.subject = Some(reference.node.clone());
                    diagnostics.push(diagnostic);
                }
            }
            Endpoint::All(group) => {
                if group.all.is_empty() {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "edge_leaf_invalid",
                        format!("{path}.all"),
                    ));
                }
                for (index, child) in group.all.iter().enumerate() {
                    Self::validate_endpoint(
                        child,
                        &format!("{path}.all[{index}]"),
                        node_ids,
                        diagnostics,
                    );
                }
            }
            Endpoint::Any(group) => {
                if group.any.is_empty() {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "edge_leaf_invalid",
                        format!("{path}.any"),
                    ));
                }
                for (index, child) in group.any.iter().enumerate() {
                    Self::validate_endpoint(
                        child,
                        &format!("{path}.any[{index}]"),
                        node_ids,
                        diagnostics,
                    );
                }
            }
        }
    }

    pub(super) fn validate_endpoint_when(
        endpoint: &Endpoint,
        path: &str,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        match endpoint {
            Endpoint::Node(_) => {}
            Endpoint::Reference(reference) => {
                Self::validate_when(
                    reference.when.as_ref(),
                    &format!("{path}.when"),
                    diagnostics,
                );
            }
            Endpoint::All(group) => {
                for (index, child) in group.all.iter().enumerate() {
                    Self::validate_endpoint_when(
                        child,
                        &format!("{path}.all[{index}]"),
                        diagnostics,
                    );
                }
            }
            Endpoint::Any(group) => {
                for (index, child) in group.any.iter().enumerate() {
                    Self::validate_endpoint_when(
                        child,
                        &format!("{path}.any[{index}]"),
                        diagnostics,
                    );
                }
            }
        }
    }

    pub(super) fn validate_when(
        when: Option<&serde_json::Map<String, Value>>,
        path: &str,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        let Some(when) = when else {
            return;
        };
        let value = Value::Object(when.clone());
        if let Err(error) = TRIGGER.check(&value, path) {
            let mut diagnostic = AuthoringDiagnostic::new(error.code.to_string(), path);
            diagnostic.subject = error.operator.as_deref().map(str::to_owned);
            if diagnostic.expected.is_none() {
                diagnostic.expected = error.expected_type.as_deref().map(str::to_owned);
            }
            diagnostic.actual = error.actual_type.as_deref().map(str::to_owned);
            diagnostic.reference = error.reference.as_deref().map(str::to_owned);
            diagnostics.push(diagnostic);
        }
    }

    pub(super) fn validate_exclusive_menu(
        endpoint: &Endpoint,
        default_on: Option<EdgeOutcome>,
        path: &str,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        match endpoint {
            Endpoint::Any(group) => {
                if weighted_group(group) {
                    return;
                }
                let mut arms = Vec::new();
                for (index, child) in group.any.iter().enumerate() {
                    if let Some((on, when)) = endpoint_menu_arm(child, default_on) {
                        arms.push((index, on, when));
                    }
                }

                for left_index in 0..arms.len() {
                    for right_index in (left_index + 1)..arms.len() {
                        let (left, right) = (&arms[left_index], &arms[right_index]);
                        if left.1 == right.1
                            && predicates_overlap(left.2.as_ref(), right.2.as_ref())
                        {
                            diagnostics.push(AuthoringDiagnostic::new(
                                "out_overlap",
                                format!("{path}.any[{}].when", right.0),
                            ));
                        }
                    }
                }
                for (index, child) in group.any.iter().enumerate() {
                    Self::validate_exclusive_menu(
                        child,
                        default_on,
                        &format!("{path}.any[{index}]"),
                        diagnostics,
                    );
                }
            }
            Endpoint::All(group) => {
                for (index, child) in group.all.iter().enumerate() {
                    Self::validate_exclusive_menu(
                        child,
                        default_on,
                        &format!("{path}.all[{index}]"),
                        diagnostics,
                    );
                }
            }
            Endpoint::Node(_) | Endpoint::Reference(_) => {}
        }
    }

    pub(super) fn validate_weighted_endpoint(
        endpoint: &Endpoint,
        path: &str,
        allow_menu: bool,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        match endpoint {
            Endpoint::Node(_) => {}
            Endpoint::Reference(reference) => {
                if reference.weight.is_some() {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "weighted_on_non_menu",
                        format!("{path}.weight"),
                    ));
                }
            }
            Endpoint::All(group) => {
                for (index, child) in group.all.iter().enumerate() {
                    if contains_weight(child) {
                        diagnostics.push(AuthoringDiagnostic::new(
                            "weighted_on_non_menu",
                            format!("{path}.all[{index}]"),
                        ));
                    }
                    Self::validate_weighted_endpoint(
                        child,
                        &format!("{path}.all[{index}]"),
                        false,
                        diagnostics,
                    );
                }
            }
            Endpoint::Any(group) => {
                let has_weight = group.any.iter().any(contains_weight);
                let weighted = weighted_group(group);
                if weighted && !allow_menu {
                    diagnostics.push(AuthoringDiagnostic::new("weighted_on_non_menu", path));
                    return;
                }
                if weighted {
                    let mut total = 0u64;
                    for (index, child) in group.any.iter().enumerate() {
                        let Endpoint::Reference(reference) = child else {
                            diagnostics.push(AuthoringDiagnostic::new(
                                "weighted_bare_leaf",
                                format!("{path}.any[{index}]"),
                            ));
                            continue;
                        };
                        let Some(weight) = reference.weight else {
                            diagnostics.push(AuthoringDiagnostic::new(
                                "weighted_incomplete",
                                format!("{path}.any[{index}].weight"),
                            ));
                            continue;
                        };
                        if weight == 0 {
                            diagnostics.push(AuthoringDiagnostic::new(
                                "invalid_weight",
                                format!("{path}.any[{index}].weight"),
                            ));
                            continue;
                        }
                        if reference.when.is_some() {
                            diagnostics.push(AuthoringDiagnostic::new(
                                "weighted_mixed_with_when",
                                format!("{path}.any[{index}]"),
                            ));
                        }
                        if let Some(next) = total.checked_add(weight) {
                            total = next;
                        } else {
                            diagnostics
                                .push(AuthoringDiagnostic::new("weighted_sum_overflow", path));
                        }
                    }
                    if total == 0 && !group.any.is_empty() {
                        diagnostics.push(AuthoringDiagnostic::new("weighted_incomplete", path));
                    }
                    return;
                }
                if has_weight {
                    diagnostics.push(AuthoringDiagnostic::new(
                        if group.any.iter().any(endpoint_has_when) {
                            "weighted_mixed_with_when"
                        } else {
                            "weighted_incomplete"
                        },
                        path,
                    ));
                }
                for (index, child) in group.any.iter().enumerate() {
                    Self::validate_weighted_endpoint(
                        child,
                        &format!("{path}.any[{index}]"),
                        allow_menu,
                        diagnostics,
                    );
                }
            }
        }
    }
}
