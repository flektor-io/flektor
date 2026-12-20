use std::collections::{BTreeSet, HashMap};

use crate::domain::error::IssueCollector;
use crate::domain::node::{NodeDefinition, OnSkip, Operation};
use crate::domain::workflow::graph::{ReadinessGraph, ReadinessIndex};
use crate::validate::context::ValidationContext;
use crate::validate::readiness::ValidationReadinessIndex;

pub(super) struct ResponseNodeValidator;

impl ResponseNodeValidator {
    pub(super) fn collect(out: &mut IssueCollector, context: &ValidationContext<'_>) {
        Self::collect_unbounded_wait_issues(out, context.nodes, None);

        let Some(node) = context.document.workflow.response_node.as_deref() else {
            return;
        };

        if !context.names.contains(node) {
            if !out.contains("workflow.response_node", "unknown_response_node") {
                out.error(
                    "workflow.response_node",
                    "unknown_reference",
                    format!("response_node names node \"{node}\", which does not exist"),
                );
            }
            return;
        }

        let is_compensator = context
            .nodes
            .iter()
            .any(|act| act.compensate_with() == Some(node));

        if is_compensator {
            out.error(
            "workflow.response_node",
            "response_node_is_compensator",
            format!("response_node names \"{node}\", which is a compensation node; it only runs while the workflow is undoing its work"),
        );
            return;
        }

        let readiness = ValidationReadinessIndex::build(context.nodes, &context.document.edges);
        let graph = ReadinessGraph::adjacency(context.nodes, &readiness);
        if !ReadinessGraph::reachable_from_adjacency(
            context.nodes,
            &graph,
            &context.document.workflow.entry,
        )
        .contains(node)
        {
            out.error(
            "workflow.response_node",
            "unreachable_response_node",
            format!("response_node \"{node}\" is not reachable from workflow.started by any edge, so the workflow can never produce its response"),
        );
            return;
        }

        if Self::only_reachable_through_exclusive_branch(&readiness, node) {
            out.warning(
            "workflow.response_node",
            "conditionally_reachable_response_node",
            format!("response_node \"{node}\" is only reachable through a conditional branch; if the other branch is taken the workflow fails with UnreachableResponseNodeError"),
        );
        }

        for node_def in context.nodes {
            if node_def.effective_on_skip() == OnSkip::MarkSuccess
                && Self::can_reach(&node_def.id, node, &graph)
            {
                out.warning(
                format!("nodes[{}].policies.on_skip", node_def.id),
                "mark_success_response_node",
                format!(
                    "node \"{}\" may be treated as succeeded by policy while response_node \"{node}\" receives an empty output",
                    node_def.id
                ),
            );
            }
        }
    }

    fn can_reach(source: &str, target: &str, graph: &HashMap<String, Vec<String>>) -> bool {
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

    pub(super) fn collect_unbounded_wait_issues(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        selected: Option<&BTreeSet<String>>,
    ) {
        for (index, node) in nodes.iter().enumerate() {
            if selected.is_some_and(|names| !names.contains(&node.id)) {
                continue;
            }
            if node.operation != Operation::WaitEvent || Self::declares_timeout(node) {
                continue;
            }
            out.warning(
            format!("nodes[{index}]"),
            "unbounded_wait_event",
            format!(
                "\"{}\" waits for an event without a timeout; under the strict completion criterion the workflow stays suspended forever if the event never arrives",
                node.id
            ),
        );
        }
    }

    fn declares_timeout(node: &NodeDefinition) -> bool {
        if node.policies.timeout.is_some() {
            return true;
        }
        ["timeout_ms", "timeout"].iter().any(|key| {
            node.input
                .get(*key)
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|value| value > 0)
        })
    }

    fn only_reachable_through_exclusive_branch(readiness: &ReadinessIndex, node: &str) -> bool {
        let Some(trigger) = readiness.get(node) else {
            return false;
        };
        trigger.leaf_count() > 0
            && !trigger
                .any_leaf(&mut |_, predicate| predicate.is_none_or(serde_json::Map::is_empty))
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::BuiltinRegistry;

    use crate::domain::error::IssueCollector;
    use crate::domain::node::NodePolicies;
    use crate::domain::node::ReadinessFormula;
    use crate::domain::node::{NodeDefinition, OnSkip, Operation};
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Edge, Endpoint};
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::validate::context::ValidationContext;
    use crate::validate::response_node::ResponseNodeValidator;
    use std::collections::{BTreeMap, BTreeSet, HashSet};

    #[test]
    fn unbounded_wait_detection_respects_timeouts_and_scope() {
        // Arrange
        let nodes = vec![
            NodeDefinition {
                id: "wait-forever".into(),
                operation: Operation::WaitEvent,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "wait-input-timeout".into(),
                operation: Operation::WaitEvent,
                input: serde_json::Map::from_iter([("timeout_ms".into(), serde_json::json!(10))]),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "wait-policy-timeout".into(),
                operation: Operation::WaitEvent,
                policies: NodePolicies {
                    timeout: Some(1_000),
                    ..Default::default()
                },
                ..NodeDefinition::default()
            },
        ];
        let selected = BTreeSet::from(["wait-forever".to_string()]);
        let mut collector = IssueCollector::new();

        ResponseNodeValidator::collect_unbounded_wait_issues(
            &mut collector,
            &nodes,
            Some(&selected),
        );
        // Act
        let issues = collector.into_issues();

        // Assert
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].path, "nodes[0]");
        assert!(!ResponseNodeValidator::declares_timeout(&nodes[0]));
        assert!(ResponseNodeValidator::declares_timeout(&nodes[1]));
        assert!(ResponseNodeValidator::declares_timeout(&nodes[2]));
    }

    #[test]
    fn exclusive_response_reachability_requires_non_empty_predicates() {
        // Arrange
        let conditional = BTreeMap::from([(
            "finish".into(),
            ReadinessFormula::event("node.start.succeeded").with_match_if_present(Some(
                serde_json::Map::from_iter([("status".into(), serde_json::json!("ok"))]),
            )),
        )]);
        let unconditional = BTreeMap::from([(
            "finish".into(),
            ReadinessFormula::event("node.start.succeeded"),
        )]);

        // Act
        let conditional =
            ResponseNodeValidator::only_reachable_through_exclusive_branch(&conditional, "finish");
        let plain = ResponseNodeValidator::only_reachable_through_exclusive_branch(
            &unconditional,
            "finish",
        );
        let missing = ResponseNodeValidator::only_reachable_through_exclusive_branch(
            &BTreeMap::new(),
            "missing",
        );

        // Assert
        assert!(conditional);
        assert!(!plain);
        assert!(!missing);
    }

    #[test]
    fn response_collection_reports_unknown_unreachable_conditional_and_mark_success_paths() {
        // Arrange
        let registry = BuiltinRegistry::new();
        let first = NodeDefinition {
            id: "first".into(),
            operation: Operation::Mapping,
            policies: NodePolicies {
                on_skip: Some(OnSkip::MarkSuccess),
                ..Default::default()
            },
            ..Default::default()
        };
        let target = NodeDefinition {
            id: "target".into(),
            operation: Operation::End,
            ..Default::default()
        };
        let mut conditional_document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                entry: vec!["first".into()],
                response_node: Some("target".into()),
                ..Default::default()
            },
            vec![first.clone(), target],
        );
        conditional_document.edges = vec![Edge {
            from: Endpoint::node("first"),
            to: Endpoint::node("target"),
            on: None,
            when: Some(serde_json::Map::from_iter([(
                "ok".into(),
                serde_json::json!(true),
            )])),
            error: None,
        }];
        let names = HashSet::from(["first", "target"]);
        let conditional_context = ValidationContext::new(&conditional_document, &names, &registry);
        let unknown_document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                response_node: Some("missing".into()),
                ..Default::default()
            },
            vec![first.clone()],
        );
        let unknown_names = HashSet::from(["first"]);
        let unknown_context = ValidationContext::new(&unknown_document, &unknown_names, &registry);
        let mut unreachable_document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                entry: vec!["first".into()],
                response_node: Some("target".into()),
                ..Default::default()
            },
            vec![
                first,
                NodeDefinition {
                    id: "target".into(),
                    operation: Operation::End,
                    ..Default::default()
                },
            ],
        );
        unreachable_document.edges = vec![Edge {
            from: Endpoint::node("other"),
            to: Endpoint::node("target"),
            on: None,
            when: None,
            error: None,
        }];
        let unreachable_context = ValidationContext::new(&unreachable_document, &names, &registry);

        // Act
        let mut conditional_issues = IssueCollector::new();
        ResponseNodeValidator::collect(&mut conditional_issues, &conditional_context);
        let mut unknown_issues = IssueCollector::new();
        ResponseNodeValidator::collect(&mut unknown_issues, &unknown_context);
        let mut unreachable_issues = IssueCollector::new();
        ResponseNodeValidator::collect(&mut unreachable_issues, &unreachable_context);

        // Assert
        let conditional_codes = conditional_issues
            .into_issues()
            .into_iter()
            .map(|issue| issue.code)
            .collect::<Vec<_>>();
        assert!(
            conditional_codes
                .iter()
                .any(|code| code == "conditionally_reachable_response_node")
        );
        assert!(
            conditional_codes
                .iter()
                .any(|code| code == "mark_success_response_node")
        );
        assert!(
            unknown_issues
                .into_issues()
                .iter()
                .any(|issue| issue.code == "unknown_reference")
        );
        assert!(
            unreachable_issues
                .into_issues()
                .iter()
                .any(|issue| issue.code == "unreachable_response_node")
        );
    }
}
