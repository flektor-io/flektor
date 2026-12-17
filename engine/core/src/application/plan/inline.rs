//! Eligibility of a node to run inside the activation that made it ready (RFC PERF-24 WP2).
//!
//! Eligibility is a property of the compiled definition: it never reads execution state, so it is
//! computed once per plan and cannot change between two activations of the same node.

use crate::domain::node::{NodeDefinition, NodeDispatchMode, OnFailure, Operation};
use crate::plan::Planner;

/// Longest chain of nodes one activation may run in process.
pub const MAX_INLINE_CHAIN: usize = 32;

/// Decides whether a node definition may be inlined into the activation of its predecessor.
#[derive(Clone, Copy, Debug)]
pub struct InlineEligibility;

impl InlineEligibility {
    /// Returns whether `node` is a pure in-process operation with no policy that needs its own
    /// activation.
    ///
    /// A node is rejected when it has a flow-control policy, a cache policy or contract, retries, a
    /// timeout, a circuit breaker, a repeat policy, a failure or skip route, a cancellation event, a
    /// breakpoint, a remote dispatch or placement, a simulation, or a response to the caller. Each of
    /// those changes what an activation records, waits for, or may do after a failure.
    #[must_use]
    pub fn admits(node: &NodeDefinition) -> bool {
        let pure = matches!(
            node.operation,
            Operation::Mapping
                | Operation::Match
                | Operation::Set
                | Operation::Assert
                | Operation::End
        );
        let policies = &node.policies;
        let local = node
            .dispatch
            .as_ref()
            .is_none_or(|dispatch| dispatch.mode == NodeDispatchMode::Local);
        pure && local
            && node.placement.is_none()
            && node.flow_control.is_none()
            && node.cache.is_none()
            && node.cancel_on.is_none()
            && node.breakpoint.is_none()
            && !node.respond
            && policies.timeout.is_none()
            && policies.retries.is_none()
            && policies.simulation.is_none()
            && policies.cache.is_none()
            && policies.circuit_breaker.is_none()
            && policies.repeat.is_none()
            && policies.on_skip.is_none()
            && policies
                .on_failure
                .is_none_or(|route| route == OnFailure::Fail)
    }
}

impl Planner {
    /// Returns the ids of the nodes of this plan that satisfy [`InlineEligibility`].
    #[must_use]
    pub fn inline_eligible_nodes(&self) -> Vec<&str> {
        self.nodes()
            .iter()
            .filter(|node| InlineEligibility::admits(&node.spec))
            .map(|node| node.spec.id.as_str())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::domain::node::{
        NodeDefinition, NodeDispatch, NodeDispatchMode, Operation, RetryPolicy,
    };
    use crate::plan::fixtures::planner;
    use crate::plan::inline::InlineEligibility;

    fn mapping() -> NodeDefinition {
        NodeDefinition {
            id: "map".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }
    }

    #[test]
    fn a_plain_pure_node_is_eligible() {
        // Arrange
        let node = mapping();

        // Act
        let admitted = InlineEligibility::admits(&node);

        // Assert
        assert!(admitted);
    }

    #[test]
    fn a_connector_operation_is_not_eligible() {
        // Arrange
        let node = NodeDefinition {
            operation: Operation::Custom("http".into()),
            ..mapping()
        };

        // Act
        let admitted = InlineEligibility::admits(&node);

        // Assert
        assert!(!admitted);
    }

    #[test]
    fn each_policy_that_needs_its_own_activation_rejects_the_node() {
        // Arrange
        let mut retried = mapping();
        retried.policies.retries = Some(
            serde_json::from_value::<RetryPolicy>(json!({"max_attempts": 2, "backoff_ms": 1}))
                .expect("retry policy"),
        );
        let mut timed = mapping();
        timed.policies.timeout = Some(1_000);
        let mut responding = mapping();
        responding.respond = true;
        let mut remote = mapping();
        remote.dispatch = Some(NodeDispatch {
            mode: NodeDispatchMode::Remote,
            ..NodeDispatch::default()
        });

        // Act
        let admitted = [retried, timed, responding, remote]
            .iter()
            .map(InlineEligibility::admits)
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(admitted, vec![false; 4]);
    }

    #[test]
    fn a_compiled_pure_chain_reports_every_node_as_eligible() {
        // Arrange
        let planner = planner();

        // Act
        let mut eligible = planner.inline_eligible_nodes();
        eligible.sort_unstable();

        // Assert
        assert_eq!(eligible, vec!["End", "middle", "start"]);
    }
}
