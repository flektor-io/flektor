use std::collections::{HashMap, HashSet};

use crate::domain::error::IssueCollector;
use crate::domain::node::{NodeDefinition, ReadinessFormula};
use crate::domain::workflow::WorkflowDocument;
use crate::validate::readiness::ValidationReadinessIndex;

const AUDIT_ONLY_EVENT_SUFFIXES: [&str; 2] = [".compensating", ".compensated"];

pub struct SagaValidator;

impl SagaValidator {
    pub fn collect(out: &mut IssueCollector, document: &WorkflowDocument, names: &HashSet<&str>) {
        let nodes = &document.nodes;
        let readiness = ValidationReadinessIndex::build(nodes, &document.edges);
        let mut compensators: HashMap<&str, Vec<(usize, &str)>> = HashMap::new();

        for (index, node) in nodes.iter().enumerate() {
            Self::collect_compensator(out, index, node, names, &mut compensators);
        }

        Self::collect_ambiguous_compensation_issues(out, &compensators);

        for (index, node) in nodes.iter().enumerate() {
            if compensators.contains_key(node.id.as_str()) {
                Self::collect_compensator_declaration_issues(
                    out,
                    index,
                    node,
                    readiness.contains_key(&node.id),
                );
            }

            if let Some(formula) = readiness.get(&node.id) {
                Self::collect_audit_event_subscriptions(out, formula, index, "edges");
            }
        }
    }
}

impl SagaValidator {
    fn collect_compensator<'a>(
        out: &mut IssueCollector,
        index: usize,
        node: &'a NodeDefinition,
        names: &HashSet<&str>,
        compensators: &mut HashMap<&'a str, Vec<(usize, &'a str)>>,
    ) {
        let Some(target) = node.compensate_with() else {
            return;
        };

        if !names.contains(target) {
            out.error(
                format!("nodes[{index}].policies.compensate_with"),
                "unknown_reference",
                format!("compensate_with names node \"{target}\", which does not exist"),
            );
        } else if target == node.id {
            out.error(
                format!("nodes[{index}].policies.compensate_with"),
                "self_compensation",
                format!("node \"{}\" cannot compensate itself", node.id),
            );
        } else {
            compensators
                .entry(target)
                .or_default()
                .push((index, &node.id));
        }
    }

    fn collect_ambiguous_compensation_issues(
        out: &mut IssueCollector,
        compensators: &HashMap<&str, Vec<(usize, &str)>>,
    ) {
        for (&target, sources) in compensators {
            if sources.len() > 1 {
                let source_names =
                    sources
                        .iter()
                        .map(|(_, name)| *name)
                        .fold(String::new(), |mut acc, name| {
                            if !acc.is_empty() {
                                acc.push_str(", ");
                            }
                            acc.push_str(name);
                            acc
                        });

                for &(index, _) in sources {
                    out.error(
                    format!("nodes[{index}].policies.compensate_with"),
                    "ambiguous_compensation",
                    format!(
                        "node \"{target}\" is the compensation of {} nodes ({source_names}); the saga stack needs a 1:1 match for the unwind order to be unambiguous",
                        sources.len()
                    ),
                );
                }
            }
        }
    }

    fn collect_compensator_declaration_issues(
        out: &mut IssueCollector,
        index: usize,
        node: &NodeDefinition,
        has_readiness: bool,
    ) {
        if has_readiness {
            out.error(
            format!("nodes[{index}].readiness"),
            "compensator_with_triggers",
            format!(
                "node \"{}\" is a compensation node and must not declare triggers; the saga stack schedules it",
                node.id
            ),
        );
        }
        if node.compensate_with().is_some() {
            out.error(
                format!("nodes[{index}].policies.compensate_with"),
                "nested_compensation",
                format!(
                    "node \"{}\" is a compensation node and cannot declare its own compensation",
                    node.id
                ),
            );
        }
    }

    fn collect_audit_event_subscriptions(
        out: &mut IssueCollector,
        expression: &ReadinessFormula,
        node_index: usize,
        path: &str,
    ) {
        let mut offending = Vec::new();
        expression.for_each_leaf(&mut |event, _| {
            if AUDIT_ONLY_EVENT_SUFFIXES
                .iter()
                .any(|suffix| event.ends_with(suffix))
            {
                offending.push(event.to_string());
            }
        });
        for event in offending {
            out.error(
            format!("{path}[{node_index}].readiness"),
            "unsubscribable_event",
            format!("\"{event}\" is an audit-only event and cannot be subscribed to; a trigger on it could push a new step onto the stack being unwound"),
        );
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::ValidationIssue;
    use crate::domain::node::{NodeDefinition, NodePolicies, Operation, ReadinessFormula};
    use crate::domain::workflow::{Edge, Endpoint, WorkflowDocument};
    use crate::validate::saga::{IssueCollector, SagaValidator};

    fn node(id: &str, compensate_with: Option<&str>) -> NodeDefinition {
        NodeDefinition {
            id: id.into(),
            operation: Operation::Mapping,
            policies: NodePolicies {
                compensate_with: compensate_with.map(Into::into),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn codes(issues: &[ValidationIssue]) -> Vec<&str> {
        issues.iter().map(|issue| issue.code.as_str()).collect()
    }

    #[test]
    fn unknown_and_self_compensation_are_reported() {
        // Arrange
        let nodes = vec![
            node("missing-source", Some("missing")),
            node("self", Some("self")),
        ];
        let document = WorkflowDocument {
            nodes,
            ..Default::default()
        };
        let names = document.nodes.iter().map(|node| node.id.as_str()).collect();
        let mut collector = IssueCollector::new();

        // Act
        SagaValidator::collect(&mut collector, &document, &names);
        let issues = collector.into_issues();

        // Assert
        assert_eq!(codes(&issues), ["unknown_reference", "self_compensation"]);
    }

    #[test]
    fn ambiguous_compensation_and_nested_declarations_are_rejected() {
        // Arrange
        let business = node("business", Some("undo"));
        let nodes = vec![
            business,
            node("first", Some("business")),
            node("second", Some("business")),
            node("undo", None),
        ];
        let document = WorkflowDocument {
            nodes,
            edges: vec![Edge {
                from: Endpoint::node("first"),
                to: Endpoint::node("business"),
                on: None,
                when: None,
                error: None,
            }],
            ..Default::default()
        };
        let names = document.nodes.iter().map(|node| node.id.as_str()).collect();
        let mut collector = IssueCollector::new();

        // Act
        SagaValidator::collect(&mut collector, &document, &names);
        let issues = collector.into_issues();
        let issue_codes = codes(&issues);

        // Assert
        assert!(issue_codes.contains(&"ambiguous_compensation"));
        assert!(issue_codes.contains(&"compensator_with_triggers"));
        assert!(issue_codes.contains(&"nested_compensation"));
    }

    #[test]
    fn audit_only_events_cannot_be_subscribed_to() {
        // Arrange
        let formula = ReadinessFormula::Any(vec![
            ReadinessFormula::event("node.business.compensated"),
            ReadinessFormula::event("node.business.succeeded"),
        ]);
        let mut collector = IssueCollector::new();

        // Act
        SagaValidator::collect_audit_event_subscriptions(&mut collector, &formula, 0, "edges");
        let issues = collector.into_issues();

        // Assert
        assert_eq!(codes(&issues), ["unsubscribable_event"]);
        assert!(issues[0].message.contains("audit-only"));
    }

    #[test]
    fn a_valid_one_to_one_compensation_has_no_issues() {
        // Arrange
        let nodes = vec![node("business", Some("undo")), node("undo", None)];
        let document = WorkflowDocument {
            nodes,
            ..Default::default()
        };
        let names = document.nodes.iter().map(|node| node.id.as_str()).collect();
        let mut collector = IssueCollector::new();

        // Act
        SagaValidator::collect(&mut collector, &document, &names);
        let issues = collector.into_issues();

        // Assert
        assert!(issues.is_empty());
    }
}
