//! Definition validation phases and specialized control-node invariants.

use crate::contracts::ports::{EffectClass, OperatorRegistry};
use crate::domain::error::{FlektorError, IssueCollector, ValidationIssue};
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::workflow::graph::ReadinessGraph;
use crate::domain::workflow::{LimitMode, LimitSet, WorkflowDocument, WorkflowFunction};
use crate::domain_expressions::{
    CancelOnExpressionValidation, FlowControlExpressionValidation, WorkflowTemplateExpansion,
};
use crate::expressions::{AtReference, OperatorCatalog, ReferenceKind, ReferenceSet};
use crate::plan::ControlPlanCompiler;
use crate::validate::context::ValidationContext;
use crate::validate::definition::DefinitionValidator;
use crate::validate::document::WorkflowDocumentValidationExt;
use crate::validate::expressions::ExpressionSyntaxValidator;
use crate::validate::node::NodeIndex;
use crate::validate::readiness::ValidationReadinessIndex;
use crate::validate::{budget, cache_contract, cross, deep, event, response_node, saga};
use serde_json::Value;
use std::collections::HashMap;
use std::collections::HashSet as CollectionsHashSet;

impl<'a> DefinitionValidator<'a> {
    pub(crate) fn collect_definition_issues(
        document: &WorkflowDocument,
        registry: &dyn OperatorRegistry,
    ) -> Vec<ValidationIssue> {
        let expanded = if document.node_templates.is_empty() {
            None
        } else {
            Some(
                match document.expand_templates(&LimitSet::default().with_mode(LimitMode::Enforce))
                {
                    Ok(expanded) => expanded,
                    Err(issues) => return issues,
                },
            )
        };
        let document = expanded.as_ref().unwrap_or(document);
        let mut out = IssueCollector::new();

        if let Err(report) = document.validate() {
            out.extend(report.issues);
        }
        Self::collect_function_call_issues(&mut out, document);
        if document.nodes.is_empty() {
            return out.into_issues();
        }

        out.extend(event::EventValidator::validate_event_schema_definition(
            document,
        ));
        out.extend(event::EventValidator::validate_event_mapping_references(
            document,
        ));

        let summary = NodeIndex::build(&mut out, document, registry);
        let context = ValidationContext::new(document, &summary.names, registry);

        if document.workflow.entry.is_empty() {
            out.error(
                "workflow.entry",
                "missing_entry",
                "workflow.entry must declare at least one node",
            );
        }
        for (index, entry) in document.workflow.entry.iter().enumerate() {
            if !summary.names.contains(entry.as_str()) {
                out.error(
                    format!("workflow.entry[{index}]"),
                    "unknown_entry",
                    format!("workflow.entry references undeclared node \"{entry}\""),
                );
            }
        }

        for reference in summary.references {
            if !summary.names.contains(reference.as_str()) {
                out.error(
                    "definition",
                    "unknown_reference",
                    format!("node reference \"{reference}\" does not exist"),
                );
            }
        }

        saga::SagaValidator::collect(&mut out, document, &summary.names);
        budget::BudgetValidator::collect(
            &mut out,
            &document.workflow,
            &document.nodes,
            &summary.names,
        );
        response_node::ResponseNodeValidator::collect(&mut out, &context);
        cross::CrossSchemaValidator::collect(&mut out, &document.nodes, registry);
        cache_contract::CacheContractValidator::collect(&mut out, &document.nodes);
        Self::collect_post_human_task_issues(&mut out, document, &summary.names);

        if !out.has_errors() {
            deep::DeepValidator::collect(&mut out, &context);
        }

        out.into_issues()
    }

    fn collect_function_call_issues(out: &mut IssueCollector, document: &WorkflowDocument) {
        for (index, function) in document.functions.iter().enumerate() {
            if let Err(reason) = function.validate() {
                out.error(
                    format!("functions[{index}]"),
                    "invalid_function_declaration",
                    reason,
                );
            }
        }
        let Ok(value) = serde_json::to_value(document) else {
            out.error(
                "functions",
                "invalid_function_declaration",
                "workflow function declarations could not be serialized",
            );
            return;
        };
        Self::walk_function_calls(&value, "definition", &document.functions, out);
    }

    fn walk_function_calls(
        value: &Value,
        path: &str,
        declarations: &[WorkflowFunction],
        out: &mut IssueCollector,
    ) {
        match value {
            Value::Object(object) => {
                if object.len() == 1
                    && let Some(raw) = object.get("$call")
                {
                    let Some(raw) = raw.as_object() else {
                        out.error(
                            path,
                            "invalid_expression",
                            "$call requires an object with fn and args",
                        );
                        return;
                    };
                    let Some(name) = raw.get("fn").and_then(Value::as_str) else {
                        out.error(
                            format!("{path}.$call.fn"),
                            "function_name_dynamic",
                            "$call fn must be a string literal",
                        );
                        return;
                    };
                    let Some(args) = raw.get("args").and_then(Value::as_array) else {
                        out.error(
                            format!("{path}.$call.args"),
                            "invalid_expression",
                            "$call args must be an array",
                        );
                        return;
                    };
                    match declarations.iter().find(|function| function.name == name) {
                        None => out.error(
                            format!("{path}.$call.fn"),
                            "function_undeclared",
                            "expression calls a function not declared by the workflow",
                        ),
                        Some(function) if args.len() != usize::from(function.args) => out.error(
                            format!("{path}.$call.args"),
                            "function_arity",
                            "function call argument count does not match its declaration",
                        ),
                        Some(_) => {}
                    }
                    for (index, argument) in args.iter().enumerate() {
                        Self::walk_function_calls(
                            argument,
                            &format!("{path}.$call.args[{index}]"),
                            declarations,
                            out,
                        );
                    }
                    return;
                }
                for (key, item) in object {
                    Self::walk_function_calls(item, &format!("{path}.{key}"), declarations, out);
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    Self::walk_function_calls(item, &format!("{path}[{index}]"), declarations, out);
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }

    pub(super) fn collect_post_human_task_issues(
        out: &mut IssueCollector,
        document: &WorkflowDocument,
        names: &CollectionsHashSet<&str>,
    ) {
        let mut trigger_graph: HashMap<String, Vec<String>> = HashMap::new();
        let readiness = ValidationReadinessIndex::build(&document.nodes, &document.edges);
        for node in &document.nodes {
            if let Some(formula) = readiness.get(&node.id) {
                for source in ReadinessGraph::node_refs(formula) {
                    trigger_graph
                        .entry(source)
                        .or_default()
                        .push(node.id.clone());
                }
            }
        }
        let entry_names: CollectionsHashSet<&str> =
            document.workflow.entry.iter().map(String::as_str).collect();
        let mut reachable = entry_names.clone();
        let mut pending = document
            .workflow
            .entry
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        while let Some(source) = pending.pop() {
            for dependent in trigger_graph.get(source).into_iter().flatten() {
                if reachable.insert(dependent.as_str()) {
                    pending.push(dependent.as_str());
                }
            }
        }

        for node in &document.nodes {
            if node.operation != Operation::HumanTask
                || node.input.get("mode").and_then(Value::as_str) != Some("post")
            {
                continue;
            }
            let Some(step) = ReadinessGraph::post_gate_step(node) else {
                continue;
            };
            let path = format!("nodes[\"{}\"].input", node.id);
            if !names.contains(step) {
                out.error(
                    format!("{path}.step.node_id"),
                    "post_gate_unknown_step",
                    format!("post human task references unknown step \"{step}\""),
                );
                continue;
            }
            if step == node.id {
                out.error(
                    format!("{path}.step.node_id"),
                    "post_gate_self_reference",
                    "post human task cannot gate itself",
                );
                continue;
            }
            if entry_names.contains(node.id.as_str()) {
                out.error(
                    format!("{path}.step.node_id"),
                    "post_gate_must_follow_step",
                    "post human task cannot be a workflow entry node",
                );
            }
            if !reachable.contains(step) {
                out.error(
                    format!("{path}.step.node_id"),
                    "post_gate_must_follow_step",
                    format!(
                        "gated step \"{step}\" is not reachable before post human task \"{}\"",
                        node.id
                    ),
                );
            }
            if node
                .input
                .get("on_reject")
                .and_then(Value::as_str)
                .unwrap_or("compensate")
                == "compensate"
                && document
                    .nodes
                    .iter()
                    .find(|candidate| candidate.id == step)
                    .and_then(NodeDefinition::compensate_with)
                    .is_none()
            {
                out.error(
                    format!("{path}.on_reject"),
                    "post_gate_missing_compensation",
                    format!("gated step \"{step}\" requires a compensation scope"),
                );
            }
            if let Some(dependents) = trigger_graph.get(step) {
                for dependent in dependents {
                    if dependent != node.id.as_str() {
                        out.error(
                            format!("{path}.step.node_id"),
                            "post_gate_bypass",
                            format!("step \"{step}\" has a downstream node \"{dependent}\" that could run before approval"),
                        );
                    }
                }
            }
        }
    }
}

impl<'a> DefinitionValidator<'a> {
    pub(crate) fn collect_node_issues(
        out: &mut IssueCollector,
        node: &NodeDefinition,
        index: usize,
        registry: &dyn OperatorRegistry,
    ) {
        let path = format!("nodes[{index}]");
        Self::check_node_kind(out, node, &path, registry);
        Self::check_cache_policy(out, node, index, registry);
        if let Some(dispatch) = &node.dispatch
            && let Err(error) = dispatch.validate()
        {
            out.error(
                format!("{path}.dispatch"),
                "invalid_node_dispatch",
                error.to_string(),
            );
        }
        if let Err((issue_path, message)) =
            ExpressionSyntaxValidator::validate_map(&node.input, &format!("{path}.input"))
        {
            out.error(issue_path, "invalid_expression", message);
        }
        if let Some(timeout) = node.policies.timeout
            && !(1..=600_000).contains(&timeout)
        {
            out.error(
                format!("{path}.policies.timeout"),
                "invalid_timeout",
                "policies.timeout must be an integer between 1 and 600000",
            );
        }
        if let Some(cancel_on) = &node.cancel_on
            && let Err(error) = cancel_on.validate()
        {
            out.error(
                format!("{path}.cancel_on"),
                "invalid_cancel_on",
                error.to_string(),
            );
        }
        if let Some(flow_control) = &node.flow_control
            && let Err(error) = flow_control.validate()
        {
            out.error(
                format!("{path}.flow_control"),
                "invalid_flow_control",
                error.to_string(),
            );
        }
        if let Some(retries) = &node.policies.retries {
            Self::check_retry_policy(out, &path, retries);
        }
        if let Some(circuit_breaker) = &node.policies.circuit_breaker
            && let Err(message) = circuit_breaker.validate()
        {
            out.error(
                format!("{path}.policies.circuit_breaker"),
                "invalid_circuit_breaker_policy",
                message.to_string(),
            );
        }
        if let Some(repeat) = &node.policies.repeat {
            Self::check_repeat_policy(out, &path, node, repeat);
        }
        Self::collect_control_node_issues(out, node, &path);
        Self::collect_nested_step_issues(out, node, &path, registry);
        if node.operation.is_control_node()
            && let Err(error) = ControlPlanCompiler::compile(node)
        {
            out.error(
                format!("{path}.input"),
                "invalid_control_input",
                error.to_string(),
            );
        }
    }

    fn check_cache_policy(
        out: &mut IssueCollector,
        node: &NodeDefinition,
        index: usize,
        registry: &dyn OperatorRegistry,
    ) {
        let Some(policy) = node.policies.cache.as_ref() else {
            return;
        };
        let base = format!("nodes[{index}].policies.cache");
        if let Err(message) = policy.validate_local() {
            out.error(&base, "invalid_cache_policy", message);
        }

        for (field, expression, allow_current_output) in [
            ("key", Some(&policy.key), false),
            ("condition", policy.condition.as_ref(), false),
            ("lookupWhen", policy.lookup_when.as_ref(), false),
            ("storeWhen", policy.store_when.as_ref(), true),
            ("expiresAt", policy.expires_at.as_ref(), true),
        ] {
            let Some(expression) = expression else {
                continue;
            };
            let path = format!("{base}.{field}");
            if let Err((issue_path, message)) =
                ExpressionSyntaxValidator::validate(expression, &path)
            {
                out.error(issue_path, "invalid_expression", message);
                continue;
            }
            if !ReferenceSet::collect_secret_refs(expression).is_empty() {
                out.error(
                    &path,
                    "cache_secret_reference",
                    "node cache policy expressions must not reference secrets",
                );
            }
            if has_invalid_cache_self_reference(expression, &node.id, allow_current_output) {
                out.error(
                    &path,
                    "cache_self_reference",
                    "only storeWhen and expiresAt may reference the current node output",
                );
            }
            if let Some(operator) = first_impure_operator(expression) {
                out.error(
                    &path,
                    "cache_nondeterministic_expression",
                    format!("cache key and gate expressions cannot use impure operator {operator}"),
                );
            }
        }

        let kind = node.execution_kind();
        let idempotent_or_read_only = registry
            .descriptor_for(&kind)
            .and_then(|descriptor| descriptor.effect.clone())
            .is_some_and(|effect| {
                effect.effect_from.is_none()
                    && matches!(
                        effect.class,
                        Some(
                            EffectClass::Pure
                                | EffectClass::Idempotent
                                | EffectClass::IdempotentByKey
                        )
                    )
            });
        if !idempotent_or_read_only {
            out.warning(
                &base,
                "cache_effect_safety_unverified",
                "cached operation is not declared pure or idempotent; verify its effect semantics",
            );
        }
    }
}

fn has_invalid_cache_self_reference(value: &Value, node_id: &str, allow_output: bool) -> bool {
    match value {
        Value::String(text) if text.trim().starts_with("@node.") => AtReference::parse(text)
            .is_ok_and(|reference| {
                reference.node == Some(node_id)
                    && !(allow_output && reference.kind == ReferenceKind::NodeOutput)
            }),
        Value::Array(items) => items
            .iter()
            .any(|item| has_invalid_cache_self_reference(item, node_id, allow_output)),
        Value::Object(map) => map
            .values()
            .any(|item| has_invalid_cache_self_reference(item, node_id, allow_output)),
        _ => false,
    }
}

fn first_impure_operator(value: &Value) -> Option<String> {
    match value {
        Value::Array(items) => items.iter().find_map(first_impure_operator),
        Value::Object(map) => {
            if let Some(operator) = map
                .keys()
                .find(|key| OperatorCatalog::lookup(key).is_some_and(|descriptor| !descriptor.pure))
            {
                return Some(operator.clone());
            }
            map.values().find_map(first_impure_operator)
        }
        _ => None,
    }
}

mod control;
mod nested_steps;

impl<'a> DefinitionValidator<'a> {
    pub(crate) fn validate_secret_correlation_key(
        node: &NodeDefinition,
    ) -> Result<(), &'static str> {
        for key in ["correlationKey", "correlation_key"] {
            if node
                .input
                .get(key)
                .and_then(Value::as_str)
                .is_some_and(|value| {
                    let trimmed = value.trim();
                    trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("@secret.")
                })
            {
                return Err(key);
            }
        }
        Ok(())
    }

    pub(crate) fn validate_definition_typed(
        document: &WorkflowDocument,
        registry: &dyn OperatorRegistry,
    ) -> Result<(), Box<FlektorError>> {
        let mut issues = Self::collect_definition_issues(document, registry);
        issues.retain(ValidationIssue::is_error);

        if issues.is_empty() {
            Ok(())
        } else {
            Err(Box::new(FlektorError::from_validation(issues)))
        }
    }
}
