use crate::domain::utils::JsonMap;
use std::collections::{HashSet, VecDeque};
use std::iter::once as IterOnce;

use crate::domain::error::CoreError;
use crate::domain::node::OnSkip;
use crate::domain::workflow::{NodeStatus, SkipReason, WorkflowStatus};
use crate::plan::types::NodeId;
use crate::plan::{Planner, ScheduledNode, SkippedNode};
use serde_json::Value;

impl Planner {
    pub(crate) fn done(&self) -> bool {
        !self.has_status(NodeStatus::Running)
            && !self.has_status(NodeStatus::Waiting)
            && !self.has_status(NodeStatus::Pending)
    }

    pub(crate) fn has_status(&self, want: NodeStatus) -> bool {
        match want {
            NodeStatus::Pending => self.state.index.counts.pending > 0,
            NodeStatus::Running => self.state.index.counts.running > 0,
            NodeStatus::Waiting => self.state.index.counts.waiting > 0,
            NodeStatus::Succeeded | NodeStatus::Compensated => {
                self.state.index.counts.completed > 0
            }
            NodeStatus::Failed => self.state.index.failed > 0,
            NodeStatus::Compensating => self.state.index.compensating > 0,
            NodeStatus::Cancelled => self.state.index.cancelled > 0,
            NodeStatus::Skipped => self.state.index.counts.skipped > 0,
        }
    }

    pub(crate) fn workflow_status(&self) -> WorkflowStatus {
        if self.state.index.counts.running > 0 || self.state.index.counts.waiting > 0 {
            return WorkflowStatus::Running;
        }
        if self.state.index.completed_terminals > 0 {
            return WorkflowStatus::Succeeded;
        }
        if self.state.index.failed > 0 {
            return WorkflowStatus::Failed;
        }
        if self.state.index.cancelled > 0 {
            return WorkflowStatus::Cancelled;
        }
        WorkflowStatus::Succeeded
    }

    pub fn skip_pending(&mut self) {
        let pending = self
            .graph
            .nodes
            .iter()
            .filter_map(|node| {
                (self.is_status(&node.spec.id, NodeStatus::Pending)
                    && !self.is_compensation_only(&node.spec.id))
                .then_some(node.spec.id.clone())
            })
            .collect::<Vec<_>>();
        for name in pending {
            self.mark_skipped(&name, SkipReason::Unreachable);
        }
    }

    pub fn force_terminate(&mut self) {
        let pending = self
            .graph
            .nodes
            .iter()
            .filter_map(|node| {
                (self.is_status(&node.spec.id, NodeStatus::Pending)
                    && !self.is_compensation_only(&node.spec.id))
                .then_some(node.spec.id.clone())
            })
            .collect::<Vec<_>>();
        for name in pending {
            self.mark_skipped(&name, SkipReason::Cancelled);
        }
        let running = self
            .graph
            .nodes
            .iter()
            .zip(&self.state.statuses)
            .filter_map(|(node, status)| {
                matches!(status, NodeStatus::Running | NodeStatus::Waiting)
                    .then_some(node.spec.id.clone())
            })
            .collect::<Vec<_>>();
        for name in running {
            self.set_status(&name, NodeStatus::Cancelled);
        }
    }

    pub(crate) fn skip_waiting(
        &mut self,
        name: &str,
        reason: SkipReason,
    ) -> Result<(Vec<ScheduledNode>, bool, WorkflowStatus), CoreError> {
        if !self.is_status(name, NodeStatus::Waiting) {
            return Ok((Vec::new(), self.done(), self.workflow_status()));
        }
        self.state.saga_ops.clear();
        self.state.completed_order.push(name.to_string());
        self.set_status(name, NodeStatus::Skipped);
        self.state
            .skip_reasons
            .insert(name.to_string(), reason.clone());
        if self
            .node_of(name)
            .is_some_and(|node| node.spec.effective_on_skip() == OnSkip::MarkSuccess)
        {
            self.state
                .outputs
                .insert(name.to_string(), Value::Object(JsonMap::new()));
        } else {
            self.state.outputs.remove(name);
        }
        self.state.skipped_events.push(SkippedNode {
            name: name.to_string(),
            reason,
        });
        let ready = self.ready_scheduled_from(name);
        let done = ready.is_empty()
            && !self.has_status(NodeStatus::Running)
            && !self.has_status(NodeStatus::Waiting);
        if done {
            self.skip_pending();
        }
        Ok((ready, done, self.workflow_status()))
    }

    pub(crate) fn skip_running(
        &mut self,
        name: &str,
        reason: SkipReason,
    ) -> Result<(Vec<ScheduledNode>, bool, WorkflowStatus), CoreError> {
        if !self.is_status(name, NodeStatus::Running) {
            return Ok((Vec::new(), self.done(), self.workflow_status()));
        }
        self.state.saga_ops.clear();
        self.state.completed_order.push(name.to_string());
        self.set_status(name, NodeStatus::Skipped);
        self.state
            .skip_reasons
            .insert(name.to_string(), reason.clone());
        if self
            .node_of(name)
            .is_some_and(|node| node.spec.effective_on_skip() == OnSkip::MarkSuccess)
        {
            self.state
                .outputs
                .insert(name.to_string(), Value::Object(JsonMap::new()));
        } else {
            self.state.outputs.remove(name);
        }
        self.state.skipped_events.push(SkippedNode {
            name: name.to_string(),
            reason,
        });
        let ready = self.ready_scheduled_from(name);
        let done = ready.is_empty()
            && !self.has_status(NodeStatus::Running)
            && !self.has_status(NodeStatus::Waiting);
        if done {
            self.skip_pending();
        }
        Ok((ready, done, self.workflow_status()))
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: target was checked above."
    )]
    pub fn rerun_from_node(&mut self, name: &str) -> Result<Vec<ScheduledNode>, CoreError> {
        let target = self
            .node_of(name)
            .map(|node| node.spec.clone())
            .ok_or_else(|| CoreError::Message {
                message: format!("node \"{name}\" not found"),
            })?;
        let mut reset = self.reachable_from(name);
        reset.insert(self.graph.id_of(name).expect("target was checked above"));
        for id in &reset {
            let node = self.graph.nodes[id.index()].spec.id.clone();
            self.set_status(&node, NodeStatus::Pending);
            self.state.outputs.remove(&node);
            self.state.skip_reasons.remove(&node);
        }
        self.set_status(name, NodeStatus::Running);
        self.state.started = true;
        self.state.completed_order.push(name.to_string());
        let mut matched_trigger = JsonMap::new();
        matched_trigger.insert("rerun".into(), Value::Bool(true));
        Ok(vec![ScheduledNode {
            spec: target,
            matched_trigger_rule_index: -1,
            matched_trigger,
        }])
    }

    pub fn rerun_from_prefix(
        &mut self,
        name: &str,
        prefix: &[String],
    ) -> Result<Vec<ScheduledNode>, CoreError> {
        if self.node_of(name).is_none() {
            return Err(CoreError::Message {
                message: format!("node \"{name}\" not found"),
            });
        }
        let mut reset = HashSet::new();
        let target_name = name.to_string();
        for candidate in prefix.iter().chain(IterOnce(&target_name)) {
            let Some(id) = self.graph.id_of(candidate) else {
                continue;
            };
            let mut queue = VecDeque::from([id]);
            while let Some(current) = queue.pop_front() {
                if !reset.insert(current) {
                    continue;
                }
                queue.extend(self.graph.dependents_of(current));
            }
        }
        for id in reset {
            let node = self.graph.nodes[id.index()].spec.id.clone();
            self.set_status(&node, NodeStatus::Pending);
            self.state.outputs.remove(&node);
            self.state.skip_reasons.remove(&node);
        }
        self.state.started = true;
        let scheduled = self.ready_scheduled();
        if scheduled.is_empty()
            && let Some(error) = self.last_error()
        {
            return Err(CoreError::Message {
                message: error.to_string(),
            });
        }
        if scheduled.iter().any(|item| item.spec.id == name) {
            return Ok(scheduled);
        }
        if scheduled.is_empty() {
            return Err(CoreError::Message {
                message: format!("node \"{name}\" is not reachable from the requested prefix"),
            });
        }
        Ok(scheduled)
    }

    fn reachable_from(&self, name: &str) -> HashSet<NodeId> {
        let Some(start) = self.graph.id_of(name) else {
            return HashSet::new();
        };
        let mut result = HashSet::new();
        let mut queue = VecDeque::from([start]);
        while let Some(current) = queue.pop_front() {
            for &dependent in self.graph.dependents_of(current) {
                if result.insert(dependent) {
                    queue.push_back(dependent);
                }
            }
        }
        result
    }

    pub fn schedule_compensation(&mut self, node: &str) -> Option<ScheduledNode> {
        let compensator = self.compensator_of(node)?.to_string();
        let target = self.node_of(&compensator).map(|node| node.spec.clone())?;
        self.set_status(&target.id, NodeStatus::Running);
        self.set_status(node, NodeStatus::Compensating);
        Some(ScheduledNode {
            spec: target,
            matched_trigger_rule_index: -1,
            matched_trigger: JsonMap::new(),
        })
    }

    pub fn skip_succeeded(&mut self, name: &str, reason: SkipReason) -> Result<(), CoreError> {
        if !self.is_status(name, NodeStatus::Succeeded) {
            return Ok(());
        }
        self.set_status(name, NodeStatus::Skipped);
        self.state
            .skip_reasons
            .insert(name.to_string(), reason.clone());
        if self
            .node_of(name)
            .is_some_and(|node| node.spec.effective_on_skip() == OnSkip::MarkSuccess)
        {
            self.state
                .outputs
                .insert(name.to_string(), Value::Object(JsonMap::new()));
        } else {
            self.state.outputs.remove(name);
        }
        self.state.skipped_events.push(SkippedNode {
            name: name.to_string(),
            reason,
        });
        Ok(())
    }

    pub fn reset_running_to_pending(&mut self, nodes: &[ScheduledNode]) {
        for node in nodes {
            if self.is_status(&node.spec.id, NodeStatus::Running) {
                self.set_status(&node.spec.id, NodeStatus::Pending);
                self.state.outputs.remove(&node.spec.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {

    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::{NodeStatus, WorkflowStatus};
    use crate::plan::fixtures::planner;

    #[test]
    fn control_helpers_report_status_and_change_pending_work() {
        // Arrange
        let mut planner = planner();
        let initial_status = planner.workflow_status_public();
        let missing_rerun = planner.rerun_from_node("missing");
        planner.initial_scheduled();

        planner.force_terminate();
        let after_terminate = planner.statuses();
        let done = planner.done();
        let pending = planner.has_status(NodeStatus::Pending);
        let cancelled = planner.has_status(NodeStatus::Cancelled);
        // Act
        let workflow_status = planner.workflow_status();

        // Assert
        assert_eq!(initial_status, WorkflowStatus::Succeeded);
        assert!(missing_rerun.is_err());
        assert_eq!(after_terminate.get("start"), Some(&NodeStatus::Cancelled));
        assert!(!pending);
        assert!(cancelled);
        assert!(done);
        assert_eq!(workflow_status, WorkflowStatus::Cancelled);
    }

    #[test]
    fn skip_pending_marks_unreachable_nodes_and_rerun_resets_a_frontier() {
        // Arrange
        let mut planner = planner();
        planner.initial_scheduled();
        planner.skip_pending();

        let rerun = planner.rerun_from_node("middle").expect("rerun");
        // Act
        let reason = planner.skip_reason("End");

        // Assert
        assert_eq!(planner.status("middle"), Some(NodeStatus::Running));
        assert_eq!(rerun[0].spec.id, "middle");
        assert!(reason.is_none());
    }

    #[test]
    fn rerun_from_prefix_resets_the_selected_prefix_and_downstream_nodes() {
        let mut planner = planner();
        planner.initial_scheduled();
        planner
            .complete_scheduled("start", JsonMap::new(), None)
            .expect("complete start");
        planner
            .complete_scheduled("middle", JsonMap::new(), None)
            .expect("complete middle");
        planner
            .complete_scheduled("End", JsonMap::new(), None)
            .expect("complete end");

        let scheduled = planner
            .rerun_from_prefix("middle", &["start".into(), "middle".into()])
            .expect("rerun prefix");

        assert_eq!(scheduled.len(), 1);
        assert_eq!(scheduled[0].spec.id, "start");
        assert_eq!(planner.status("start"), Some(NodeStatus::Running));
        assert_eq!(planner.status("middle"), Some(NodeStatus::Pending));
        assert_eq!(planner.status("End"), Some(NodeStatus::Pending));
    }
}
