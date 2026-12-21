use crate::domain::node::NodeDefinition;
use crate::plan::Planner;
use crate::plan::types::ScheduledNode;

impl Planner {
    pub fn initial(&mut self) -> Vec<NodeDefinition> {
        self.initial_scheduled()
            .into_iter()
            .map(|scheduled| (*scheduled.spec).clone())
            .collect()
    }

    pub fn initial_scheduled(&mut self) -> Vec<ScheduledNode> {
        if self.state.started {
            return Vec::new();
        }

        let scheduled = self.ready_scheduled();
        self.state.started = true;
        scheduled
    }

    pub fn plan_pending(&mut self) -> Vec<ScheduledNode> {
        self.ready_scheduled()
    }

    pub fn plan_restart_frontier(&mut self) -> Vec<ScheduledNode> {
        self.plan_initial_after_hook()
    }

    pub fn plan_initial_after_hook(&mut self) -> Vec<ScheduledNode> {
        let started = self.state.started;
        self.state.started = false;
        let ready = self.ready_scheduled();
        self.state.started = started;
        ready
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::{NodeStatus, WorkflowStatus};
    use crate::plan::fixtures::{ValidatedDocument, ir, json, names, planner};
    use crate::plan::readiness::Planner;
    use std::collections::HashMap;
    use std::iter::once as IterOnce;

    #[test]
    fn only_the_start_triggered_node_is_ready_at_first() {
        // Arrange
        let mut planner = planner();
        // Act
        let first = planner.initial_scheduled();
        let second = planner.initial_scheduled();

        // Assert
        assert_eq!(names(&first), ["start"]);
        assert!(second.is_empty());

        assert_eq!(planner.status("start"), Some(NodeStatus::Running));
        assert_eq!(planner.status("middle"), Some(NodeStatus::Pending));
    }

    #[test]
    fn completing_an_node_releases_the_one_that_waits_for_it() {
        // Arrange
        let mut planner = planner();
        planner.initial_scheduled();

        // Act
        let (ready, _, _) = planner
            .complete_scheduled("start", JsonMap::new(), None)
            .expect("complete");
        // Assert
        assert_eq!(names(&ready), ["middle"]);
        assert_eq!(planner.status("start"), Some(NodeStatus::Succeeded));

        let (ready, _, terminal) = planner
            .complete_scheduled("middle", JsonMap::new(), None)
            .expect("complete");

        assert_eq!(names(&ready), ["End"]);
        assert_ne!(terminal, WorkflowStatus::Succeeded);
    }

    #[test]
    fn incremental_readiness_matches_the_full_graph_oracle() {
        // Arrange
        let mut incremental = planner();
        incremental.initial_scheduled();
        let (incremental_ready, _, _) = incremental
            .complete_scheduled("start", JsonMap::new(), None)
            .expect("complete");

        let mut oracle = planner();
        oracle.restore(
            &[
                ("start".into(), NodeStatus::Succeeded),
                ("middle".into(), NodeStatus::Pending),
                ("End".into(), NodeStatus::Pending),
            ]
            .into_iter()
            .collect(),
            [("start".into(), JsonMap::new())].into_iter().collect(),
        );
        // Act
        let oracle_ready = oracle.ready_scheduled_full_oracle();

        // Assert
        assert_eq!(names(&incremental_ready), names(&oracle_ready));
        assert_eq!(
            incremental.status("start"),
            oracle.status("start"),
            "incremental and full readiness must preserve status"
        );
    }

    #[test]
    fn incremental_readiness_matches_the_oracle_for_a_large_fanout() {
        // Arrange
        let nodes = IterOnce(json!({
            "id": "start",
            "operation": "mapping",
            "input": {}
        }))
        .chain((0..1_000).map(|index| {
            json!({
                "id": format!("branch-{index:04}"),
                "operation": "mapping",
                "input": {}
            })
        }))
        .collect::<Vec<_>>();
        let edges = (0..1_000)
            .map(|index| json!({"from": "start", "to": format!("branch-{index:04}")}))
            .collect::<Vec<_>>();
        let definition = ValidatedDocument::try_from(ir(&json!({
            "event_schema": {"type": "object"},
            "workflow": {"id": "fanout", "entry": ["start"]},
            "nodes": nodes,
            "edges": edges
        })))
        .expect("fan-out document");

        let mut incremental =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("incremental planner");
        incremental.initial_scheduled();
        let (incremental_ready, _, _) = incremental
            .complete_scheduled("start", JsonMap::new(), None)
            .expect("complete fan-out root");

        let mut oracle =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("oracle planner");
        let mut statuses = definition
            .nodes
            .iter()
            .map(|node| (node.id.clone(), NodeStatus::Pending))
            .collect::<HashMap<_, _>>();
        statuses.insert("start".into(), NodeStatus::Succeeded);
        oracle.restore(
            &statuses,
            [("start".into(), JsonMap::new())].into_iter().collect(),
        );
        // Act
        let oracle_ready = oracle.ready_scheduled_full_oracle();

        // Assert
        assert_eq!(names(&incremental_ready), names(&oracle_ready));
        assert_eq!(incremental_ready.len(), 1_000);
    }

    #[test]
    fn a_failure_does_not_release_the_success_path() {
        // Arrange
        let mut planner = planner();
        planner.initial_scheduled();

        let (ready, _, _) = planner
            .complete_scheduled("start", JsonMap::new(), Some("boom"))
            .expect("complete");
        // Assert
        assert!(names(&ready).is_empty(), "{:?}", names(&ready));
        assert_eq!(planner.status("start"), Some(NodeStatus::Failed));
        assert_eq!(planner.status("middle"), Some(NodeStatus::Skipped));
        assert_eq!(planner.status("End"), Some(NodeStatus::Skipped));
    }

    #[test]
    fn an_entry_node_without_a_trigger_is_always_scheduled() {
        // Arrange
        let definition = ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                }
            ],
            "workflow": {
                "entry": [
                    "start"
                ]
            }
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
        // Act
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");

        // Assert
        assert_eq!(planner.initial_scheduled().len(), 1);

        assert_eq!(planner.status("start"), Some(NodeStatus::Running));
        assert!(planner.last_error().is_none());
    }

    #[test]
    fn planner_lifecycle_helpers_handle_initial_restart_and_pending_work() {
        // Arrange
        let mut planner = planner();

        let initial = planner.initial();
        let pending_after_start = planner.plan_pending();
        let restart_frontier = planner.plan_restart_frontier();
        // Act
        let status = planner.workflow_status_public();

        // Assert
        assert_eq!(initial.len(), 1);
        assert!(pending_after_start.is_empty());
        assert!(restart_frontier.is_empty());
        assert_eq!(status, WorkflowStatus::Running);
    }

    #[test]
    fn pending_plan_returns_the_initial_ready_node() {
        let mut planner = planner();

        let pending = planner.plan_pending();

        assert_eq!(names(&pending), ["start"]);
    }

    #[test]
    fn restart_frontier_plans_pending_entries_and_preserves_started_state() {
        let mut planner = planner();
        let statuses = planner.statuses();
        planner.restore(&statuses, HashMap::new());
        assert!(planner.state.started);

        let frontier = planner.plan_restart_frontier();

        assert_eq!(names(&frontier), ["start"]);
        assert!(planner.state.started);
    }

    #[test]
    fn initial_after_hook_plans_pending_entries_and_preserves_started_state() {
        let mut planner = planner();
        let statuses = planner.statuses();
        planner.restore(&statuses, HashMap::new());
        assert!(planner.state.started);

        let frontier = planner.plan_initial_after_hook();

        assert_eq!(names(&frontier), ["start"]);
        assert!(planner.state.started);
    }
}
