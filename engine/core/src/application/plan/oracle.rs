#![cfg(test)]

use crate::domain::workflow::NodeStatus;
use crate::plan::types::StatusCounts;
use crate::plan::{Planner, ScheduledNode};

use crate::plan::plan_state::PlannerIndex;

impl Planner {
    pub(crate) fn index_oracle(&self) -> PlannerIndex {
        let mut index = PlannerIndex::default();
        let mut counts = StatusCounts::default();

        for (node, status) in self.graph.nodes.iter().zip(&self.state.statuses) {
            let name = node.spec.id.as_str();
            self.accumulate_status_counts(status, &mut counts);
            self.accumulate_index(name, status, &mut index);
        }

        index.counts = counts;
        index
    }

    fn accumulate_index(&self, name: &str, status: &NodeStatus, index: &mut PlannerIndex) {
        let node_id = self.graph.id_of(name);
        if *status == NodeStatus::Failed {
            index.failed += 1;
            let allows_failed = self
                .node_of(name)
                .is_some_and(|node| node.spec.allows_failed_triggers());
            let compensation_only =
                node_id.is_some_and(|id| self.graph.flags.is_compensation_only(id));
            if !allows_failed && !compensation_only {
                index.blocking_failures += 1;
            }
        }
        if *status == NodeStatus::Cancelled {
            index.cancelled += 1;
        }
        if *status == NodeStatus::Compensating {
            index.compensating += 1;
        }
        if *status == NodeStatus::Succeeded
            && node_id.is_some_and(|id| self.graph.flags.is_terminal(id))
        {
            index.completed_terminals += 1;
        }
    }

    fn accumulate_status_counts(&self, status: &NodeStatus, counts: &mut StatusCounts) {
        match status {
            NodeStatus::Pending => counts.pending += 1,
            NodeStatus::Running => counts.running += 1,
            NodeStatus::Waiting => counts.waiting += 1,
            NodeStatus::Succeeded | NodeStatus::Compensated => counts.completed += 1,
            NodeStatus::Failed | NodeStatus::Compensating | NodeStatus::Cancelled => {
                counts.failed += 1;
            }
            NodeStatus::Skipped => counts.skipped += 1,
        }
    }

    pub(crate) fn assert_index_matches_oracle(&self, context: &str) {
        let oracle = self.index_oracle();
        assert_eq!(
            self.state.index, oracle,
            "incremental index diverged from the oracle in {context}"
        );
    }

    pub(crate) fn readiness_oracle(&mut self) -> Vec<ScheduledNode> {
        self.ready_scheduled_full_oracle()
    }

    pub(crate) fn ready_names(&mut self) -> Vec<String> {
        self.ready_scheduled()
            .into_iter()
            .map(|scheduled| scheduled.spec.id.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::{NodeStatus, WorkflowDocument};
    use crate::plan::Planner;
    use crate::plan::fixtures::ir;
    use crate::validate::ValidatedDocument;
    use proptest::collection::vec as CollectionVec;
    use proptest::collection::vec;
    use proptest::prelude::{Just, Strategy, prop_assert_eq, prop_oneof, proptest};
    use proptest::test_runner::Config as ProptestConfig;
    use serde_json::json;
    use std::collections::HashMap;

    fn document() -> WorkflowDocument {
        ir(json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                },
                {
                    "id": "strict",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                },
                {
                    "id": "tolerant",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    },
                    "policies": {
                        "on_failure": "continue"
                    }
                },
                {
                    "id": "End",
                    "operation": "end",
                    "input": {}
                }
            ],
            "edges": [
                {"from": "start", "to": "strict"},
                {"from": {"node": "start", "on": "succeeded"}, "to": "tolerant"},
                {"from": {"node": "start", "on": "failed"}, "to": "tolerant"},
                {"from": "strict", "to": "End"}
            ],
            "workflow": {
                "entry": [
                    "start"
                ]
            }
        }))
    }

    fn planner() -> Planner {
        let validated = ValidatedDocument::try_from(document()).expect("valid document");
        Planner::new(&validated, JsonMap::new(), JsonMap::new()).expect("planner")
    }

    fn entry_document(node_count: usize) -> WorkflowDocument {
        let nodes = (0..node_count)
            .map(|index| {
                json!({
                    "id": format!("node-{index}"),
                    "operation": "mapping",
                    "input": {"index": index}
                })
            })
            .collect::<Vec<_>>();
        let entries = (0..node_count)
            .map(|index| format!("node-{index}"))
            .collect::<Vec<_>>();
        ir(json!({
            "event_schema": {"type": "object"},
            "workflow": {"id": "property-entries", "entry": entries},
            "nodes": nodes,
        }))
    }

    fn statuses() -> impl Strategy<Value = NodeStatus> {
        prop_oneof![
            Just(NodeStatus::Pending),
            Just(NodeStatus::Running),
            Just(NodeStatus::Waiting),
            Just(NodeStatus::Succeeded),
            Just(NodeStatus::Failed),
            Just(NodeStatus::Skipped),
            Just(NodeStatus::Cancelled),
            Just(NodeStatus::Compensating),
            Just(NodeStatus::Compensated),
        ]
    }

    #[test]
    fn the_incremental_index_matches_the_oracle_after_every_mutation() {
        // Arrange
        let mut planner = planner();
        let mutations = [
            ("start", NodeStatus::Running),
            ("start", NodeStatus::Succeeded),
            ("strict", NodeStatus::Failed),
            ("tolerant", NodeStatus::Succeeded),
            ("strict", NodeStatus::Compensating),
            ("strict", NodeStatus::Compensated),
            ("End", NodeStatus::Succeeded),
        ];

        // Act
        let mut checks = vec![planner.index_oracle() == planner.state.index];
        for (name, status) in mutations {
            planner.set_status(name, status);
            checks.push(planner.index_oracle() == planner.state.index);
        }

        // Assert
        assert!(checks.into_iter().all(|matches| matches));
    }

    #[test]
    fn only_a_strict_failure_counts_as_blocking() {
        // Arrange
        let mut planner = planner();
        // Act
        planner.set_status("tolerant", NodeStatus::Failed);
        // Assert
        assert_eq!(planner.index_oracle().blocking_failures, 0);
        planner.assert_index_matches_oracle("fallo tolerado");

        planner.set_status("strict", NodeStatus::Failed);
        assert_eq!(planner.index_oracle().blocking_failures, 1);
        planner.assert_index_matches_oracle("fallo estricto");
    }

    #[test]
    fn indexed_readiness_matches_the_full_oracle() {
        // Arrange
        let mut indexed = planner();
        let mut oracle = planner();

        let from_index = indexed.ready_names();
        // Act
        let from_oracle: Vec<String> = oracle
            .readiness_oracle()
            .into_iter()
            .map(|scheduled| scheduled.spec.id.clone())
            .collect();

        // Assert
        assert_eq!(from_index, from_oracle);
        assert!(
            !from_index.is_empty(),
            "the fixture must schedule at least one node"
        );
    }

    #[test]
    fn the_result_does_not_depend_on_insertion_order() {
        // Arrange
        let names = ["start", "strict", "tolerant", "End"];
        let mut forward = planner();
        let mut backward = planner();

        // Act
        for name in names {
            forward.set_status(name, NodeStatus::Succeeded);
        }
        for name in names.iter().rev() {
            backward.set_status(name, NodeStatus::Succeeded);
        }

        // Assert
        assert_eq!(forward.index_oracle(), backward.index_oracle());
        assert_eq!(forward.status_counts(), backward.status_counts());
        assert_eq!(forward.ready_names(), backward.ready_names());
    }

    fn reentrant_document() -> WorkflowDocument {
        ir(json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "beta",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                },
                {
                    "id": "alpha",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    },
                    "policies": {
                        "on_skip": "continue"
                    },
                    "preconditions": [
                        {
                            "condition": {
                                "$eq": [
                                    1,
                                    2
                                ]
                            }
                        }
                    ]
                },
                {
                    "id": "gamma",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                },
                {
                    "id": "End",
                    "operation": "end",
                    "input": {}
                }
            ],
            "edges": [
                {"from": {"node": "alpha", "on": "skipped"}, "to": "beta"},
                {"from": "gamma", "to": "End"}
            ],
            "workflow": {
                "entry": [
                    "alpha",
                    "gamma"
                ]
            }
        }))
    }

    #[test]
    fn candidates_are_evaluated_in_node_index_order() {
        // Arrange
        let validated = ValidatedDocument::try_from(reentrant_document()).expect("valid document");
        let mut planner =
        // Act
            Planner::new(&validated, JsonMap::new(), JsonMap::new()).expect("planner");

        // Assert
        assert_eq!(planner.ready_names(), vec!["beta", "gamma"]);
    }

    #[test]
    fn the_full_oracle_agrees_on_the_reentrant_order() {
        // Arrange
        let validated = ValidatedDocument::try_from(reentrant_document()).expect("valid document");
        let mut planner =
            Planner::new(&validated, JsonMap::new(), JsonMap::new()).expect("planner");

        // Act
        let names: Vec<String> = planner
            .readiness_oracle()
            .into_iter()
            .map(|scheduled| scheduled.spec.id.clone())
            .collect();
        // Assert
        assert_eq!(names, vec!["beta", "gamma"]);
    }

    proptest! {
        #[test]
        fn the_index_survives_arbitrary_status_sequences(
            mutations in CollectionVec(
                (0usize..4, statuses()),
                0..24,
            )
        ) {
            // Arrange
            let names = ["start", "strict", "tolerant", "End"];
            let mut planner = planner();
            // Act
            for (which, status) in mutations {
                planner.set_status(names[which], status);
            }
            // Assert
            prop_assert_eq!(planner.state.index, planner.index_oracle());
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        #[test]
        fn generated_workflow_readiness_tracks_pending_entries_and_matches_the_full_oracle(
            statuses in vec(statuses(), 1..=8),
        ) {
            let validated = ValidatedDocument::try_from(entry_document(statuses.len()))
                .expect("generated bounded workflow validates");
            let expected_ready_names = statuses
                .iter()
                .enumerate()
                .filter(|(_, status)| **status == NodeStatus::Pending)
                .map(|(index, _)| format!("node-{index}"))
                .collect::<Vec<_>>();
            let expected_ready_names = if statuses.contains(&NodeStatus::Failed) {
                Vec::new()
            } else {
                expected_ready_names
            };
            let outputs_with_values = statuses
                .iter()
                .enumerate()
                .filter(|(_, status)| **status == NodeStatus::Succeeded)
                .map(|(index, _)| {
                    let mut output = JsonMap::new();
                    output.insert("unreferenced".into(), json!(index));
                    (format!("node-{index}"), output)
                })
                .collect::<HashMap<_, _>>();
            let outputs_with_other_values = outputs_with_values
                .keys()
                .map(|name| {
                    let mut output = JsonMap::new();
                    output.insert("unreferenced".into(), json!(format!("changed-{name}")));
                    (name.clone(), output)
                })
                .collect::<HashMap<_, _>>();
            let statuses = statuses
                .into_iter()
                .enumerate()
                .map(|(index, status)| (format!("node-{index}"), status))
                .collect::<HashMap<_, _>>();

            let mut with_outputs = Planner::new(&validated, JsonMap::new(), JsonMap::new())
                .expect("planner with outputs");
            with_outputs.restore(&statuses, outputs_with_values.clone());
            let indexed_names = with_outputs.ready_names();

            let mut changed_outputs = Planner::new(&validated, JsonMap::new(), JsonMap::new())
                .expect("planner with changed unreferenced outputs");
            changed_outputs.restore(&statuses, outputs_with_other_values);
            let changed_output_names = changed_outputs.ready_names();

            let mut full_oracle = Planner::new(&validated, JsonMap::new(), JsonMap::new())
                .expect("full-oracle planner");
            full_oracle.restore(&statuses, outputs_with_values);
            let oracle_names = full_oracle
                .readiness_oracle()
                .into_iter()
                .map(|scheduled| scheduled.spec.id.clone())
                .collect::<Vec<_>>();

            prop_assert_eq!(&indexed_names, &changed_output_names);
            prop_assert_eq!(&indexed_names, &expected_ready_names);
            prop_assert_eq!(&indexed_names, &oracle_names);
        }
    }
}
