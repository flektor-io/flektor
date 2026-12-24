use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem::take;
use std::sync::Arc;

use crate::domain::context::ExecutionContext;
use crate::domain::error::{CoreError, ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::{OnSkip, Operation, VariablePatch};
use crate::domain::runtime::SecretMode;
use crate::domain::state::{ErrorEvent, NodeState, SagaOp, TimelineEntry};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{EventKind, NodeStatus, SkipReason, WorkflowStatus};
use crate::expressions::{Env, SharedObject, StatusLookup};
use crate::plan::Planner;
use crate::plan::node_outputs::NodeOutputs;
use crate::plan::timeline_facts::TimelineFacts;
use crate::plan::types::{NodeId, Options, StatusCounts};
use serde_json::Value;
use smallvec::SmallVec;

pub struct PlanState {
    pub(crate) strict_null_comparisons: bool,
    pub(crate) statuses: Vec<NodeStatus>,
    pub(crate) changed_statuses: BTreeSet<NodeId>,
    pub(crate) outputs: NodeOutputs,
    pub(crate) errors: HashMap<String, Value>,
    pub(crate) event: SharedObject,
    pub(crate) context: SharedObject,
    pub(crate) variables: JsonMap,
    pub(crate) config: JsonMap,
    pub(crate) consts: Arc<JsonMap>,
    pub(crate) skip_reasons: HashMap<String, SkipReason>,
    pub(crate) skipped_events: Vec<SkippedNode>,
    pub(crate) unevaluable_nodes: Vec<UnevaluableNode>,
    pub(crate) execution: ExecutionContext,
    pub(crate) started: bool,
    pub(crate) completed_order: Vec<String>,

    pub(crate) saga_ops: SmallVec<[SagaOp; 1]>,
    pub(crate) options: Options,
    pub(crate) last_error: Option<CoreError>,
    pub(crate) index: PlannerIndex,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PlannerIndex {
    pub(crate) counts: StatusCounts,
    pub(crate) blocking_failures: usize,
    pub(crate) completed_terminals: usize,
    pub(crate) failed: usize,
    pub(crate) cancelled: usize,
    pub(crate) compensating: usize,
}

#[derive(Clone, Debug)]
pub struct SkippedNode {
    pub name: String,
    pub reason: SkipReason,
}

/// Node that failed before it started, because its condition cannot be evaluated.
#[derive(Clone, Debug)]
pub(crate) struct UnevaluableNode {
    pub(crate) name: String,
    pub(crate) failure: NodeFailure,
}

impl PlannerIndex {
    /// Index of a planner whose nodes are all pending, equal to a rebuild over that state.
    pub(crate) fn all_pending(node_count: usize) -> Self {
        Self {
            counts: StatusCounts {
                pending: node_count,
                ..StatusCounts::default()
            },
            ..Self::default()
        }
    }
}

impl Planner {
    pub(crate) fn rebuild_index(&mut self) {
        self.state.index = PlannerIndex::default();
        for id in self.graph.node_ids() {
            if let Some(status) = self.status_by_id(id) {
                self.adjust_index(id, status, 1);
            }
        }
    }

    pub(crate) fn set_status(&mut self, name: &str, status: NodeStatus) {
        let Some(id) = self.graph.id_of(name) else {
            return;
        };
        let Some(previous) = self.status_by_id(id) else {
            return;
        };
        if previous == status {
            return;
        }
        self.adjust_index(id, previous, -1);
        self.state.statuses[id.index()] = status;
        self.state.changed_statuses.insert(id);
        self.adjust_index(id, status, 1);
    }

    /// Replaces statuses with stored ones, which later reads do not report as changes.
    fn restore_statuses<'a>(
        &mut self,
        statuses: impl IntoIterator<Item = (&'a String, NodeStatus)>,
    ) {
        for (name, status) in statuses {
            if let Some(id) = self.graph.id_of(name)
                && let Some(current) = self.state.statuses.get_mut(id.index())
            {
                *current = status;
            }
        }
        self.state.changed_statuses.clear();
        self.rebuild_index();
    }

    pub(crate) fn status_by_id(&self, id: NodeId) -> Option<NodeStatus> {
        self.state.statuses.get(id.index()).copied()
    }

    pub(crate) fn is_status(&self, name: &str, status: NodeStatus) -> bool {
        self.status(name) == Some(status)
    }

    fn adjust_index(&mut self, id: NodeId, status: NodeStatus, delta: i32) {
        Self::apply_delta(
            Self::counter_for(&mut self.state.index.counts, status),
            delta,
        );

        if self.is_blocking_failure(id, status) {
            Self::apply_delta(&mut self.state.index.blocking_failures, delta);
        }
        if status == NodeStatus::Cancelled {
            Self::apply_delta(&mut self.state.index.cancelled, delta);
        }
        if status == NodeStatus::Failed {
            Self::apply_delta(&mut self.state.index.failed, delta);
        }
        if status == NodeStatus::Compensating {
            Self::apply_delta(&mut self.state.index.compensating, delta);
        }
        if self.is_terminal_completion(id, status) {
            Self::apply_delta(&mut self.state.index.completed_terminals, delta);
        }
    }

    fn is_blocking_failure(&self, id: NodeId, status: NodeStatus) -> bool {
        status == NodeStatus::Failed
            && self
                .graph
                .node(id)
                .is_some_and(|node| !node.spec.allows_failed_triggers())
            && !self.graph.flags.is_compensation_only(id)
    }

    fn is_terminal_completion(&self, id: NodeId, status: NodeStatus) -> bool {
        status == NodeStatus::Succeeded && self.graph.flags.is_terminal(id)
    }

    pub fn status(&self, name: &str) -> Option<NodeStatus> {
        self.graph.id_of(name).and_then(|id| self.status_by_id(id))
    }

    pub fn skip_reason(&self, name: &str) -> Option<&SkipReason> {
        self.state.skip_reasons.get(name)
    }

    pub fn status_counts(&self) -> StatusCounts {
        self.state.index.counts
    }

    pub fn outputs(&self) -> HashMap<String, JsonMap> {
        self.state.outputs.objects()
    }

    pub(crate) fn take_written_outputs(&mut self) -> HashMap<String, JsonMap> {
        self.state.outputs.take_written_objects()
    }

    pub fn workflow_status_public(&self) -> WorkflowStatus {
        self.workflow_status()
    }

    pub fn statuses(&self) -> HashMap<String, NodeStatus> {
        self.node_statuses()
            .map(|(name, status)| (name.to_owned(), status))
            .collect()
    }

    /// Reads the status of every node without building a map.
    #[doc(hidden)]
    pub fn node_statuses(&self) -> impl Iterator<Item = (&str, NodeStatus)> {
        self.graph
            .nodes
            .iter()
            .zip(&self.state.statuses)
            .map(|(node, status)| (node.spec.id.as_str(), *status))
    }

    /// Reads the current status of each node whose status was written since the last restore.
    #[doc(hidden)]
    pub fn changed_statuses(&self) -> impl Iterator<Item = (&str, NodeStatus)> {
        self.state.changed_statuses.iter().filter_map(|id| {
            let node = self.graph.node(*id)?;
            Some((node.spec.id.as_str(), self.status_by_id(*id)?))
        })
    }

    pub fn extensions_state(&self) -> &BTreeMap<String, JsonMap> {
        &self.state.options.extensions_state
    }

    pub fn snapshot(&self) -> (HashMap<String, NodeStatus>, HashMap<String, JsonMap>) {
        (self.statuses(), self.outputs())
    }

    pub fn restore(
        &mut self,
        status: &HashMap<String, NodeStatus>,
        outputs: HashMap<String, JsonMap>,
    ) {
        self.restore_statuses(status.iter().map(|(name, status)| (name, *status)));
        self.state.outputs = NodeOutputs::restored(outputs);
        self.state.started = true;
    }

    pub fn restore_skip_reasons(
        &mut self,
        reasons: impl IntoIterator<Item = (String, SkipReason)>,
    ) {
        self.state.skip_reasons.extend(reasons);
    }

    pub(crate) fn mark_skipped(&mut self, name: &str, reason: SkipReason) {
        if !self.is_status(name, NodeStatus::Pending) {
            return;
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
    }

    /// Fails a pending node whose condition cannot be evaluated.
    pub(crate) fn mark_unevaluable(&mut self, name: &str, error: &CoreError) {
        let failure = NodeFailure::new(
            ErrorCode::NodeFailed,
            format!("the condition of the node cannot be evaluated: {error}"),
            FailureBehavior::Fail,
        );
        self.set_status(name, NodeStatus::Failed);
        self.state.errors.insert(
            name.to_string(),
            TimelineFacts::error_value(&ErrorEvent::from_failure(&failure, 1)),
        );
        self.state.unevaluable_nodes.push(UnevaluableNode {
            name: name.to_string(),
            failure,
        });
    }

    pub fn take_skipped_events(&mut self) -> Vec<SkippedNode> {
        take(&mut self.state.skipped_events)
    }

    pub fn skip_reasons(&self) -> HashMap<String, SkipReason> {
        self.state.skip_reasons.clone()
    }

    pub fn restore_with_variables(
        &mut self,
        status: &HashMap<String, NodeStatus>,
        outputs: HashMap<String, JsonMap>,
        variables: JsonMap,
    ) {
        self.restore(status, outputs);
        self.state.variables = variables;
    }

    pub fn restore_from_nodes(
        &mut self,
        nodes: &BTreeMap<String, NodeState>,
        outputs: HashMap<String, JsonMap>,
        variables: JsonMap,
    ) {
        self.restore_statuses(nodes.iter().map(|(name, node)| (name, node.status)));
        self.state.outputs = NodeOutputs::restored(outputs);
        self.state.started = true;
        self.state.variables = variables;
    }

    /// Restores node statuses and shares node outputs with the snapshot instead of copying them.
    pub fn restore_sharing_outputs(
        &mut self,
        nodes: &BTreeMap<String, NodeState>,
        variables: JsonMap,
    ) {
        self.restore_statuses(nodes.iter().map(|(name, node)| (name, node.status)));
        self.state.outputs = NodeOutputs::sharing(nodes);
        self.state.started = true;
        self.state.variables = variables;
    }

    pub fn restore_timeline_errors(&mut self, timeline: &[TimelineEntry]) {
        self.state.errors.clear();
        for entry in timeline.iter().rev() {
            if self.state.errors.contains_key(&entry.node_id) {
                continue;
            }
            let Some(error) = entry.error.as_ref() else {
                continue;
            };
            self.state
                .errors
                .insert(entry.node_id.clone(), TimelineFacts::error_value(error));
        }
    }

    pub fn restore_timed_out_nodes(&mut self, timeline: &[TimelineEntry]) {
        self.state.options.timed_out_nodes = timeline
            .iter()
            .filter(|entry| entry.kind == EventKind::WaitTimedOut)
            .map(|entry| entry.node_id.clone())
            .collect();
    }

    pub(crate) fn mark_timed_out(&mut self, name: &str) {
        if self.node_of(name).is_some_and(|node| {
            matches!(
                node.spec.operation,
                Operation::WaitEvent
                    | Operation::WaitCallback
                    | Operation::HumanTask
                    | Operation::Promise
            )
        }) {
            self.state.options.timed_out_nodes.insert(name.to_string());
        }
    }

    pub(crate) fn is_timed_out(&self, name: &str) -> bool {
        self.state.options.timed_out_nodes.contains(name)
    }

    pub fn variables(&self) -> JsonMap {
        self.state.variables.clone()
    }

    pub fn apply_variables(&mut self, patch: &VariablePatch) {
        patch.apply_to(&mut self.state.variables);
    }

    pub(crate) fn expression_environment(&self) -> Env<'_> {
        self.expression_environment_with_generation(self.state.options.cache_generation)
    }

    pub(crate) fn expression_environment_with_generation(&self, cache_generation: i64) -> Env<'_> {
        Env {
            outputs: self.state.outputs.values(),
            errors: &self.state.errors,
            statuses: self,
            secrets: SecretMode::Deny,
            cache_generation,
            variables: &self.state.variables,
            config: &self.state.config,
            consts: self.state.consts.as_ref(),
            execution: &self.state.execution,
            item: None,
            accumulator: None,
            current_output: None,
            strict_null_comparisons: self.state.strict_null_comparisons,
            function_declarations: &self.document.document().functions,
            function_resolver: self.state.options.function_resolver.as_ref(),
            ..Env::empty()
        }
    }

    fn counter_for(counts: &mut StatusCounts, status: NodeStatus) -> &mut usize {
        match status {
            NodeStatus::Pending => &mut counts.pending,
            NodeStatus::Running => &mut counts.running,
            NodeStatus::Waiting => &mut counts.waiting,
            NodeStatus::Succeeded | NodeStatus::Compensated => &mut counts.completed,
            NodeStatus::Failed | NodeStatus::Compensating | NodeStatus::Cancelled => {
                &mut counts.failed
            }
            NodeStatus::Skipped => &mut counts.skipped,
        }
    }

    fn apply_delta(counter: &mut usize, delta: i32) {
        if delta > 0 {
            *counter += delta as usize;
        } else {
            *counter = counter.saturating_sub((-delta) as usize);
        }
    }
}

impl StatusLookup for Planner {
    fn status(&self, name: &str) -> String {
        Planner::status(self, name).map_or_else(String::new, |status| status.to_string())
    }

    fn node_output(&self, name: &str) -> Option<&Value> {
        self.state.outputs.get(name)
    }

    fn shared_event(&self) -> Option<&SharedObject> {
        Some(&self.state.event)
    }

    fn shared_context(&self) -> Option<&SharedObject> {
        Some(&self.state.context)
    }
}

#[cfg(test)]
mod tests {

    use crate::domain::node::VariablePatch;
    use crate::domain::state::NodeState;
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::NodeStatus;
    use crate::plan::fixtures::{json, planner};
    use std::collections::{BTreeMap, HashMap};

    #[test]
    fn a_new_planner_index_equals_a_rebuild_over_its_pending_statuses() {
        // Arrange
        let mut fresh = planner();
        let created = fresh.state.index;

        // Act
        fresh.rebuild_index();

        // Assert
        assert_eq!(created, fresh.state.index);
        assert_eq!(created.counts.pending, fresh.graph.nodes.len());
    }

    #[test]
    fn restore_rebuilds_the_state_of_an_in_flight_execution() {
        // Arrange
        let mut fresh = planner();
        let statuses = [("start".to_string(), NodeStatus::Succeeded)]
            .into_iter()
            .collect();
        let outputs = [(
            "start".to_string(),
            json!({"total": 1}).as_object().cloned().unwrap(),
        )]
        .into_iter()
        .collect();
        // Act
        fresh.restore(&statuses, outputs);

        // Assert
        assert_eq!(fresh.status("start"), Some(NodeStatus::Succeeded));
        let (snapshot_statuses, snapshot_outputs) = fresh.snapshot();
        assert_eq!(snapshot_statuses.get("start"), Some(&NodeStatus::Succeeded));
        assert_eq!(
            snapshot_outputs
                .get("start")
                .and_then(|out| out.get("total")),
            Some(&json!(1))
        );
    }

    #[test]
    fn restore_from_nodes_keeps_the_typed_status_source() {
        let mut planner = planner();
        let nodes = BTreeMap::from([(
            "start".into(),
            NodeState {
                name: "start".into(),
                status: NodeStatus::Succeeded,
                ..NodeState::default()
            },
        )]);

        planner.restore_from_nodes(&nodes, HashMap::new(), JsonMap::new());

        assert_eq!(planner.status("start"), Some(NodeStatus::Succeeded));
    }

    #[test]
    fn state_helpers_restore_variables_and_expose_snapshots() {
        // Arrange
        let mut planner = planner();
        let variables = JsonMap::from_iter([("tenant".into(), json!("acme"))]);
        let patch = VariablePatch {
            set: JsonMap::from_iter([("region".into(), json!("ar"))]),
            unset: Vec::new(),
        };
        let statuses: HashMap<_, _> = [("start".into(), NodeStatus::Skipped)]
            .into_iter()
            .collect();

        planner.restore_with_variables(&statuses, HashMap::new(), variables);
        planner.apply_variables(&patch);
        let snapshot = planner.snapshot();
        let extensions = planner.extensions_state().clone();
        let skipped = planner.skip_reasons();
        // Act
        let events = planner.take_skipped_events();

        // Assert
        assert_eq!(planner.status("start"), Some(NodeStatus::Skipped));
        assert_eq!(planner.variables()["tenant"], "acme");
        assert_eq!(planner.variables()["region"], "ar");
        assert!(snapshot.1.is_empty());
        assert!(extensions.is_empty());
        assert!(skipped.is_empty());
        assert!(events.is_empty());
    }

    #[test]
    fn plan_state_keeps_one_dense_status_slot_per_compiled_node() {
        // Arrange
        let mut fresh = planner();
        let node_id = fresh.graph.id_of("middle").expect("middle id");

        // Act
        fresh.set_status("middle", NodeStatus::Running);

        // Assert
        assert_eq!(fresh.state.statuses.len(), fresh.graph.nodes.len());
        assert_eq!(fresh.status_by_id(node_id), Some(NodeStatus::Running));
        assert_eq!(fresh.statuses().get("middle"), Some(&NodeStatus::Running));
    }
}
