use std::collections::HashSet;

use crate::domain::error::IssueCollector;
use crate::domain::node::{NodeDefinition, OnBudgetExhausted, Operation};
use crate::domain::workflow::Workflow;

const SUSPENDING_TYPES: [Operation; 2] = [Operation::WaitEvent, Operation::Delay];

pub struct BudgetValidator;

impl BudgetValidator {
    pub fn collect(
        out: &mut IssueCollector,
        workflow: &Workflow,
        nodes: &[NodeDefinition],
        names: &HashSet<&str>,
    ) {
        Self::collect_degrade_reference(out, workflow, names);
        Self::collect_suspension_warning(out, workflow, nodes);
    }
}

impl BudgetValidator {
    fn collect_degrade_reference(
        out: &mut IssueCollector,
        workflow: &Workflow,
        names: &HashSet<&str>,
    ) {
        let Some(policy) = workflow.on_budget_exhausted.as_ref() else {
            return;
        };
        let OnBudgetExhausted::Degrade { node } = policy else {
            return;
        };
        let target = node.trim();
        if target.is_empty() {
            out.error(
                "workflow.on_budget_exhausted.node",
                "invalid_reference",
                "on_budget_exhausted DEGRADE requires a non-empty node name",
            );
            return;
        }
        if !names.contains(target) {
            out.error(
                "workflow.on_budget_exhausted.node",
                "unknown_reference",
                format!(
                    "on_budget_exhausted DEGRADE names node \"{target}\", which does not exist"
                ),
            );
        }
    }

    fn collect_suspension_warning(
        out: &mut IssueCollector,
        workflow: &Workflow,
        nodes: &[NodeDefinition],
    ) {
        if workflow.decision_budget_ms.is_none() {
            return;
        }
        for (index, node) in nodes.iter().enumerate() {
            let suspends = SUSPENDING_TYPES.contains(&node.operation).then(String::new);
            let steps = node
                .body_nodes()
                .into_iter()
                .filter(|(_, step)| SUSPENDING_TYPES.contains(&step.operation))
                .map(|(path, _)| format!(".{path}"));
            for location in suspends.into_iter().chain(steps) {
                out.warning(
                    format!("nodes[{index}]{location}.operation"),
                    "budget_cancelled_on_suspension",
                    format!(
                        "node \"{}\" suspends the execution, which cancels the declared decision budget",
                        node.id
                    ),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::Operation;
    use crate::domain::node::{NodeDefinition, OnBudgetExhausted};
    use crate::domain::workflow::Workflow;
    use crate::validate::budget::{BudgetValidator, IssueCollector};
    use std::collections::HashSet;

    fn node(name: &str, operation: Operation) -> NodeDefinition {
        NodeDefinition {
            id: name.to_string(),
            operation,
            ..NodeDefinition::default()
        }
    }

    fn collect(workflow: &Workflow, nodes: &[NodeDefinition]) -> IssueCollector {
        let names: HashSet<&str> = nodes.iter().map(|node| node.id.as_str()).collect();
        let mut out = IssueCollector::new();
        BudgetValidator::collect(&mut out, workflow, nodes, &names);
        out
    }

    #[test]
    fn degrade_pointing_at_a_missing_node_is_an_error() {
        // Arrange
        let nodes = vec![node("decide", Operation::Mapping)];
        let workflow = Workflow {
            on_budget_exhausted: Some(OnBudgetExhausted::Degrade {
                node: "no_existe".into(),
            }),
            ..Workflow::default()
        };
        // Act
        let out = collect(&workflow, &nodes);
        // Assert
        assert!(out.has_errors());
        assert!(out.contains("workflow.on_budget_exhausted.node", "unknown_reference"));
    }

    #[test]
    fn degrade_pointing_at_an_existing_node_validates() {
        // Arrange
        let nodes = vec![
            node("decide", Operation::Mapping),
            node("conservadora", Operation::Mapping),
        ];
        let workflow = Workflow {
            on_budget_exhausted: Some(OnBudgetExhausted::Degrade {
                node: "conservadora".into(),
            }),
            ..Workflow::default()
        };
        // Act
        let out = collect(&workflow, &nodes);
        // Assert
        assert!(out.is_empty());
    }

    #[test]
    fn a_budget_next_to_wait_event_warns_but_does_not_fail() {
        // Arrange
        let nodes = vec![
            node("decide", Operation::Mapping),
            node("espera", Operation::WaitEvent),
        ];
        let workflow = Workflow {
            decision_budget_ms: Some(180),
            ..Workflow::default()
        };
        // Act
        let out = collect(&workflow, &nodes);
        // Assert
        assert!(!out.has_errors());
        assert!(out.contains("nodes[1].operation", "budget_cancelled_on_suspension"));
    }

    #[test]
    fn a_budget_next_to_delay_warns_too() {
        // Arrange
        let nodes = vec![node("pausa", Operation::Delay)];
        let workflow = Workflow {
            decision_budget_ms: Some(180),
            ..Workflow::default()
        };
        // Act
        let out = collect(&workflow, &nodes);
        // Assert
        assert!(!out.has_errors());
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn without_a_budget_a_wait_event_does_not_warn() {
        // Arrange
        let nodes = vec![node("espera", Operation::WaitEvent)];
        // Act
        let out = collect(&Workflow::default(), &nodes);
        // Assert
        assert!(out.is_empty());
    }
}
