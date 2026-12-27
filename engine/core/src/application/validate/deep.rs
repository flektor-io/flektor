use std::collections::{BTreeSet, HashMap, HashSet};

use serde_json::Value;

use crate::contracts::ports::{EffectClass, OperatorDescriptor, OperatorRegistry};
use crate::domain::error::IssueCollector;
use crate::domain::node::{NodeDefinition, Operation, Precondition};
use crate::domain::workflow::WorkflowDocument;
use crate::domain::workflow::graph::{ConnectionResult, ReadinessGraph};
use crate::expressions::{AtReference, ReferenceSet};
use crate::validate::context::{Scope, ValidationContext};
use crate::validate::expressions::ExpressionSyntaxValidator;
use crate::validate::metric_policy::validate_metrics;
use crate::validate::readiness::ValidationReadinessIndex;
use crate::validate::walk;

const SENSITIVE_NAMES: [&str; 7] = [
    "password",
    "client_secret",
    "secret",
    "api_key",
    "access_token",
    "refresh_token",
    "authorization",
];

pub struct DeepValidator;

impl DeepValidator {
    pub(super) fn collect(out: &mut IssueCollector, context: &ValidationContext<'_>) {
        for reference in Self::expression_node_refs(context.document) {
            if !context.names.contains(reference.as_str()) {
                out.error(
                    "definition",
                    "unknown_node_output_ref",
                    format!("@node reference points to unknown node \"{reference}\""),
                );
            }
        }

        let readiness = ValidationReadinessIndex::build(context.nodes, &context.document.edges);
        let graph = ReadinessGraph::adjacency(context.nodes, &readiness);
        let reachable = ReadinessGraph::reachable_from_adjacency(
            context.nodes,
            &graph,
            &context.document.workflow.entry,
        );

        for node_def in context.nodes {
            if readiness.contains_key(&node_def.id) && !reachable.contains(node_def.id.as_str()) {
                out.error(
                    format!("nodes[\"{}\"]", node_def.id),
                    "unreachable_node",
                    format!(
                        "node \"{}\" is not reachable from any entry node",
                        node_def.id
                    ),
                );
            }
        }

        if let Some(node) = ReadinessGraph::detect_cycle_in_adjacency(&graph) {
            out.error(
                format!("nodes[\"{node}\"]"),
                "cycle_detected",
                "workflow definition contains a cyclic trigger dependency between nodes",
            );
        }

        Self::collect_precondition_issues(out, context.nodes, context.names, &graph);

        if context
            .document
            .workflow
            .output_mode
            .as_deref()
            .is_some_and(|mode| mode.eq_ignore_ascii_case("none"))
        {
            Self::collect_output_mode_issues(out, context.nodes);
        }

        let rules_for_kind = |kind: &str| {
            OperatorDescriptor::descriptor_with_graph_rules(context.registry, kind)
                .map(|descriptor| Value::Object(descriptor.graph_rules.clone()))
        };

        Self::collect_effect_retry_issues(out, context.nodes, context.registry);

        for (path, code, message) in
            ConnectionResult::collect_connection_issues(context.document, &rules_for_kind)
        {
            out.error(path, code, message);
        }

        Self::collect_hardcoded_secret_warnings(out, context.nodes);
        Self::collect_metrics_policy_issues(out, context.document, context.names);
    }

    fn collect_effect_retry_issues(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        registry: &dyn OperatorRegistry,
    ) {
        for node in nodes {
            let kind = node.execution_kind();
            let Some(descriptor) = registry.descriptor_for(kind.as_ref()) else {
                continue;
            };
            let Some(effect) = descriptor.resolved_effect(&node.input) else {
                continue;
            };
            if effect.class != EffectClass::AtLeastOnce {
                continue;
            }
            match node.policies.retries.as_ref() {
                Some(retries)
                    if retries.max_attempts > 1 && !node.acknowledge_duplicate_effects =>
                {
                    out.error(
                        format!("nodes[\"{}\"].retries", node.id),
                        "EFFECT_RETRY_UNSAFE",
                        "the operation may repeat an external effect and the node retries it",
                    );
                }
                None => out.warning(
                    format!("nodes[\"{}\"]", node.id),
                    "EFFECT_REDELIVERY_POSSIBLE",
                    "the engine may redeliver this at-least-once operation during recovery",
                ),
                _ => {}
            }
        }
    }

    fn collect_output_mode_issues(out: &mut IssueCollector, nodes: &[NodeDefinition]) {
        for node in nodes {
            if node.operation == Operation::End
                && node
                    .input
                    .get("kind")
                    .and_then(Value::as_str)
                    .is_some_and(Self::is_external_terminal_output)
            {
                out.error(
                    format!("nodes[\"{}\"].input.kind", node.id),
                    "incompatible_output_mode",
                    "output_mode none is incompatible with an external END output",
                );
            }
        }
    }

    pub(super) fn collect_scoped_input_issues(
        out: &mut IssueCollector,
        document: &WorkflowDocument,
        nodes: &[NodeDefinition],
        names: &BTreeSet<String>,
        scope: &Scope<'_>,
    ) {
        let selected_nodes = nodes
            .iter()
            .filter(|node| scope.includes(&node.id))
            .collect::<Vec<_>>();
        let mut references = ReferenceSet::default();
        for node in &selected_nodes {
            references.collect_from_map(&node.input);
        }
        for reference in references.into_vec() {
            if !names.contains(&reference) {
                out.error(
                    "definition",
                    "unknown_node_output_ref",
                    format!("@node reference points to unknown node \"{reference}\""),
                );
            }
        }

        if document
            .workflow
            .output_mode
            .as_deref()
            .is_some_and(|mode| mode.eq_ignore_ascii_case("none"))
        {
            for (index, node) in nodes.iter().enumerate() {
                if scope.includes(&node.id)
                    && node.operation == Operation::End
                    && node
                        .input
                        .get("kind")
                        .and_then(Value::as_str)
                        .is_some_and(Self::is_external_terminal_output)
                {
                    out.error(
                        format!("nodes[{index}].input.kind"),
                        "incompatible_output_mode",
                        "output_mode none is incompatible with an external END output",
                    );
                }
            }
        }
        for (index, node) in nodes.iter().enumerate() {
            if scope.includes(&node.id) {
                Self::collect_hardcoded_secret_warnings_for_node(out, index, node);
            }
        }
    }

    fn is_external_terminal_output(kind: &str) -> bool {
        !matches!(
            kind.trim().to_ascii_lowercase().as_str(),
            "" | "event" | "data" | "variables" | "none"
        )
    }

    pub(super) fn collect_unknown_node_output_refs(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        names: &BTreeSet<String>,
    ) {
        let mut references = ReferenceSet::default();
        for node in nodes {
            references.collect_from_map(&node.input);
            for precondition in &node.preconditions {
                references.collect_from_map(&precondition.condition);
            }
        }
        for reference in references.into_vec() {
            if !names.contains(&reference) {
                out.error(
                    "definition",
                    "unknown_node_output_ref",
                    format!("@node reference points to unknown node \"{reference}\""),
                );
            }
        }
    }

    fn expression_node_refs(document: &WorkflowDocument) -> Vec<String> {
        let mut references = ReferenceSet::default();
        for node in &document.nodes {
            references.collect_from_map(&node.input);
            for precondition in &node.preconditions {
                references.collect_from_map(&precondition.condition);
            }
        }
        let readiness = ValidationReadinessIndex::build(&document.nodes, &document.edges);
        for formula in readiness.values() {
            for predicate in formula.match_predicates() {
                references.collect_from_map(predicate);
            }
        }
        for edge in &document.edges {
            if let Some(when) = &edge.when {
                references.collect_from_map(when);
            }
            let mut targets = Vec::new();
            edge.to.leaves(&mut targets);
            for target in targets {
                if let Some(when) = &target.when {
                    references.collect_from_map(when);
                }
            }
        }
        references.into_vec()
    }

    fn collect_precondition_issues(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        names: &HashSet<&str>,
        graph: &HashMap<String, Vec<String>>,
    ) {
        for (index, node) in nodes.iter().enumerate() {
            for (precondition_index, precondition) in node.preconditions.iter().enumerate() {
                Self::collect_precondition_issues_for(
                    out,
                    index,
                    precondition_index,
                    &node.id,
                    precondition,
                    names,
                    graph,
                );
            }
        }
    }

    fn collect_precondition_issues_for(
        out: &mut IssueCollector,
        index: usize,
        precondition_index: usize,
        node_id: &str,
        precondition: &Precondition,
        names: &HashSet<&str>,
        graph: &HashMap<String, Vec<String>>,
    ) {
        let path = format!("nodes[{index}].preconditions[{precondition_index}].condition");
        if !AtReference::is_expression_object(&precondition.condition) {
            out.error(
                &path,
                "invalid_expression",
                format!("{path} must be an expression object"),
            );
        } else if let Err((issue_path, message)) =
            ExpressionSyntaxValidator::validate_map(&precondition.condition, &path)
        {
            out.error(issue_path, "invalid_expression", message);
        }
        if walk::contains_secret_reference(&Value::Object(precondition.condition.clone())) {
            out.error(
                &path,
                "invalid_secret_reference",
                format!("{path} cannot reference a secret"),
            );
        }

        let mut references = ReferenceSet::default();
        references.collect_from_map(&precondition.condition);
        let referenced = references.into_vec();
        for source in referenced {
            if !names.contains(source.as_str()) {
                continue;
            }
            if source == node_id || !Self::can_precede(&source, node_id, graph) {
                out.error(
                &path,
                "invalid_precondition_dependency",
                format!(
                    "precondition references node \"{source}\", which cannot have terminated before \"{node_id}\""
                ),
            );
            }
        }
    }

    fn can_precede(source: &str, target: &str, graph: &HashMap<String, Vec<String>>) -> bool {
        let mut pending = vec![source];
        let mut seen = BTreeSet::new();
        while let Some(current) = pending.pop() {
            if !seen.insert(current) {
                continue;
            }
            if graph
                .get(current)
                .is_some_and(|children| children.iter().any(|child| child == target))
            {
                return true;
            }
            if let Some(children) = graph.get(current) {
                pending.extend(children.iter().map(String::as_str));
            }
        }
        false
    }

    pub fn collect_metrics_policy_issues(
        out: &mut IssueCollector,
        document: &WorkflowDocument,
        names: &HashSet<&str>,
    ) {
        validate_metrics(out, document, names);
    }

    fn collect_hardcoded_secret_warnings(out: &mut IssueCollector, nodes: &[NodeDefinition]) {
        for (index, node) in nodes.iter().enumerate() {
            Self::collect_hardcoded_secret_warnings_for_node(out, index, node);
        }
    }

    fn collect_hardcoded_secret_warnings_for_node(
        out: &mut IssueCollector,
        index: usize,
        node: &NodeDefinition,
    ) {
        let mut findings = Vec::new();
        let value = Value::Object(node.input.clone());
        Self::walk_strings(&value, &format!("nodes[{index}].input"), &mut findings);
        Self::walk_strings(
            &Value::String(node.id.clone()),
            &format!("nodes[{index}].name"),
            &mut findings,
        );
        for path in findings {
            out.warning(
                &path,
                "possible_hardcoded_secret",
                format!(
                    "field \"{path}\" may contain a hardcoded credential; prefer @secret references"
                ),
            );
        }
    }

    fn walk_strings(value: &Value, path: &str, out: &mut Vec<String>) {
        match value {
            Value::String(text) => {
                let lower = text.to_ascii_lowercase();
                if !text.trim().starts_with("@secret.")
                    && SENSITIVE_NAMES.iter().any(|name| lower.contains(name))
                {
                    out.push(path.to_string());
                }
            }
            Value::Object(object) => {
                for (key, child) in object {
                    Self::walk_strings(child, &format!("{path}.{key}"), out);
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    Self::walk_strings(child, &format!("{path}[{index}]"), out);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashSet};
    use std::slice;

    use serde_json::json;

    use crate::contracts::ports::{
        EffectClass, EffectDeclaration, OperatorDescriptor, OperatorRegistration, OperatorRegistry,
    };
    use crate::domain::error::CoreError;
    use crate::domain::error::IssueCollector;
    use crate::domain::error::Severity;
    use crate::domain::node::{NodeDefinition, NodePolicies, Operation, RetryPolicy};
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Edge, Endpoint};
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::operators::BuiltinOperators;
    use crate::validate::context::{Scope, ValidationContext};
    use crate::validate::deep::DeepValidator;
    use std::sync::Arc;

    struct RetryDescriptorRegistry(OperatorDescriptor);

    impl OperatorRegistry for RetryDescriptorRegistry {
        fn register_task(&self, _registration: OperatorRegistration) -> Result<(), CoreError> {
            Err(CoreError::Message {
                message: "test registry is read-only".into(),
            })
        }

        fn contains_kind(&self, kind: &str) -> bool {
            kind == self.0.kind
        }

        fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
            (kind == self.0.kind).then(|| Arc::new(self.0.clone()))
        }

        fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
            vec![self.0.clone()]
        }
    }

    fn names(nodes: &[NodeDefinition]) -> HashSet<&str> {
        nodes.iter().map(|node| node.id.as_str()).collect()
    }

    #[test]
    fn at_least_once_retries_require_an_explicit_acknowledgement() {
        // Arrange
        let registry = RetryDescriptorRegistry(OperatorDescriptor {
            kind: "FLEKTOR.CACHE".into(),
            effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
            ..Default::default()
        });
        let retries = RetryPolicy {
            max_attempts: 2,
            backoff_ms: 1,
            max_backoff_ms: None,
            backoff_multiplier: None,
            retry_on: None,
            on_max_attempts: Default::default(),
            max_next_delay_ms: None,
            expiration_ms: None,
            non_retryable: None,
            retry_if: None,
        };
        let node = NodeDefinition {
            id: "cache-node".into(),
            operation: Operation::Custom("FLEKTOR.CACHE".into()),
            policies: NodePolicies {
                retries: Some(retries),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut issues = IssueCollector::new();

        // Act
        DeepValidator::collect_effect_retry_issues(&mut issues, slice::from_ref(&node), &registry);
        let acknowledged = NodeDefinition {
            acknowledge_duplicate_effects: true,
            ..node
        };
        let mut acknowledged_issues = IssueCollector::new();
        DeepValidator::collect_effect_retry_issues(
            &mut acknowledged_issues,
            &[acknowledged],
            &registry,
        );

        // Assert
        assert!(issues.contains("nodes[\"cache-node\"].retries", "EFFECT_RETRY_UNSAFE"));
        assert!(acknowledged_issues.is_empty());
    }

    #[test]
    fn at_least_once_without_retry_policy_warns_about_redelivery() {
        // Arrange
        let registry = RetryDescriptorRegistry(OperatorDescriptor {
            kind: "FLEKTOR.CACHE".into(),
            effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
            ..Default::default()
        });
        let node = NodeDefinition {
            id: "cache-node".into(),
            operation: Operation::Custom("FLEKTOR.CACHE".into()),
            ..Default::default()
        };
        let mut issues = IssueCollector::new();

        // Act
        DeepValidator::collect_effect_retry_issues(&mut issues, &[node], &registry);

        // Assert
        assert!(issues.contains("nodes[\"cache-node\"]", "EFFECT_REDELIVERY_POSSIBLE"));
        assert_eq!(issues.as_slice()[0].severity, Severity::Warning);
    }

    #[test]
    fn scoped_input_validation_reports_secrets_and_unknown_references_only_in_scope() {
        // Arrange
        let nodes = vec![
            NodeDefinition {
                id: "included".into(),
                operation: Operation::Mapping,
                input: serde_json::Map::from_iter([
                    ("token".into(), json!("hardcoded access_token")),
                    ("ref".into(), json!("@node.missing.output.value")),
                ]),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "excluded".into(),
                operation: Operation::Mapping,
                input: serde_json::Map::from_iter([("token".into(), json!("password-value"))]),
                ..NodeDefinition::default()
            },
        ];
        let document =
            WorkflowDocument::new(Version::new(1, 0, 0), Workflow::default(), nodes.clone());
        let known = nodes
            .iter()
            .map(|node| node.id.clone())
            .collect::<BTreeSet<_>>();
        let scope_names = BTreeSet::from(["included".to_string()]);
        let mut collector = IssueCollector::new();

        DeepValidator::collect_scoped_input_issues(
            &mut collector,
            &document,
            &nodes,
            &known,
            &Scope::for_names(&scope_names),
        );
        // Act
        let issues = collector.into_issues();

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "unknown_node_output_ref")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "possible_hardcoded_secret"
                    && issue.path.contains("nodes[0]"))
        );
        assert!(!issues.iter().any(|issue| issue.path.contains("nodes[1]")));
    }

    #[test]
    fn deep_validation_detects_output_mode_conflicts_and_cycles() {
        // Arrange
        let nodes = vec![
            NodeDefinition {
                id: "first".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "second".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "finish".into(),
                operation: Operation::End,
                input: serde_json::Map::from_iter([("kind".into(), json!("http"))]),
                ..NodeDefinition::default()
            },
        ];
        let document = WorkflowDocument {
            workflow: Workflow {
                output_mode: Some("none".into()),
                ..Workflow::default()
            },
            nodes,
            edges: vec![
                Edge {
                    from: Endpoint::node("second"),
                    to: Endpoint::node("first"),
                    on: None,
                    when: None,
                    error: None,
                },
                Edge {
                    from: Endpoint::node("first"),
                    to: Endpoint::node("second"),
                    on: None,
                    when: None,
                    error: None,
                },
            ],
            ..WorkflowDocument::default()
        };
        let name_set = names(&document.nodes);
        let registry = BuiltinOperators::with_builtins().unwrap();
        let context = ValidationContext::new(&document, &name_set, &registry);
        let mut collector = IssueCollector::new();

        DeepValidator::collect(&mut collector, &context);
        // Act
        let issues = collector.into_issues();

        // Assert
        assert!(issues.iter().any(|issue| issue.code == "cycle_detected"));
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "incompatible_output_mode")
        );
    }
}
