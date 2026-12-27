use std::collections::HashMap;
use std::mem::take;

use crate::domain::error::CoreError;
use crate::domain::node::VariablePatch;
use crate::domain::state::{ErrorEvent, SagaOp, TimelineEntry};
use crate::domain::utils::{EVENT_SCHEMA_VERSION, JsonMap};
use crate::domain::workflow::{EventKind, NodeStatus, SkipReason, WorkflowStatus};
use crate::plan::{Planner, ScheduledNode};
use chrono::{DateTime, Utc};
use serde_json::Value;

#[derive(Clone, Debug)]
pub struct NodeCompletion {
    pub node_id: String,
    pub output: JsonMap,
    pub error: Option<String>,
    pub scheduling_batch_index: i32,
    pub matched_trigger_rule_index: i32,
    pub matched_trigger: JsonMap,

    pub finished_at: DateTime<Utc>,
    pub variables: VariablePatch,
}

#[derive(Clone, Debug)]
pub struct TransitionInput {
    pub completion: NodeCompletion,
    pub transition_time: DateTime<Utc>,
}

impl TransitionInput {
    pub fn new(completion: NodeCompletion, transition_time: DateTime<Utc>) -> Self {
        Self {
            completion,
            transition_time,
        }
    }

    pub fn at_completion(completion: NodeCompletion) -> Self {
        let transition_time = completion.finished_at;
        Self::new(completion, transition_time)
    }
}

impl NodeCompletion {
    pub fn require_finished_at(
        node: &str,
        finished_at: Option<DateTime<Utc>>,
    ) -> Result<DateTime<Utc>, CoreError> {
        finished_at.ok_or_else(|| CoreError::MissingTransitionTimestamp {
            node: node.to_string(),
            field: "finishedAt".into(),
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct KernelTransition {
    pub statuses: HashMap<String, NodeStatus>,
    pub outputs: HashMap<String, JsonMap>,
    pub ready: Vec<ScheduledNode>,
    pub terminal_status: WorkflowStatus,
    pub node_status: NodeStatus,
    pub timeline_delta: Vec<TimelineEntry>,
    pub saga_ops: Vec<SagaOp>,
    pub blocked_by_failure: bool,
    pub held_output: Option<(String, JsonMap)>,
}

pub struct TransitionKernel {
    planner: Planner,
    changed_outputs_only: bool,
    without_statuses: bool,
}

impl TransitionKernel {
    pub fn new(planner: Planner) -> Self {
        Self {
            planner,
            changed_outputs_only: false,
            without_statuses: false,
        }
    }

    /// Reports in each transition only the outputs written since the previous one or the restore.
    ///
    /// Use it when the caller does not need the unchanged outputs, so they are not copied.
    #[must_use]
    pub fn with_changed_outputs_only(mut self) -> Self {
        self.changed_outputs_only = true;
        self
    }

    /// Leaves the statuses of each transition empty, for a caller that reads them from the planner.
    #[doc(hidden)]
    #[must_use]
    pub fn without_statuses(mut self) -> Self {
        self.without_statuses = true;
        self
    }

    pub fn planner(&self) -> &Planner {
        &self.planner
    }

    pub fn planner_mut(&mut self) -> &mut Planner {
        &mut self.planner
    }

    pub fn apply(&mut self, input: TransitionInput) -> Result<KernelTransition, CoreError> {
        let TransitionInput {
            completion,
            transition_time,
        } = input;
        if completion.output.get("timedOut").and_then(Value::as_bool) == Some(true) {
            self.planner.mark_timed_out(&completion.node_id);
        }
        if completion.error.is_none() {
            self.planner.apply_variables(&completion.variables);
        }
        let (ready, _, terminal_status, held_output) = self.planner.complete_scheduled_with_hold(
            &completion.node_id,
            completion.output.clone(),
            completion.error.as_deref(),
        )?;
        self.transition(
            completion,
            transition_time,
            ready,
            terminal_status,
            held_output,
        )
    }

    pub fn apply_waiting(&mut self, input: TransitionInput) -> Result<KernelTransition, CoreError> {
        let TransitionInput {
            completion,
            transition_time,
        } = input;
        if completion.output.get("timedOut").and_then(Value::as_bool) == Some(true) {
            self.planner.mark_timed_out(&completion.node_id);
        }
        if completion.error.is_none() {
            self.planner.apply_variables(&completion.variables);
        }
        let (ready, _, terminal_status) = self.planner.resume_waiting(
            &completion.node_id,
            completion.output.clone(),
            completion.error.as_deref(),
        )?;
        self.transition(completion, transition_time, ready, terminal_status, None)
    }

    pub fn apply_waiting_skip(
        &mut self,
        input: TransitionInput,
        reason: SkipReason,
    ) -> Result<KernelTransition, CoreError> {
        let TransitionInput {
            completion,
            transition_time,
        } = input;
        let (ready, _, terminal_status) = self.planner.skip_waiting(&completion.node_id, reason)?;
        self.transition(completion, transition_time, ready, terminal_status, None)
    }

    pub fn apply_running_skip(
        &mut self,
        input: TransitionInput,
        reason: SkipReason,
    ) -> Result<KernelTransition, CoreError> {
        let TransitionInput {
            completion,
            transition_time,
        } = input;
        let (ready, _, terminal_status) = self.planner.skip_running(&completion.node_id, reason)?;
        self.transition(completion, transition_time, ready, terminal_status, None)
    }

    fn transition(
        &mut self,
        completion: NodeCompletion,
        transition_time: DateTime<Utc>,
        ready: Vec<ScheduledNode>,
        terminal_status: WorkflowStatus,
        held_output: Option<(String, JsonMap)>,
    ) -> Result<KernelTransition, CoreError> {
        if let Some(error) = self.planner.last_error() {
            return Err(CoreError::Message {
                message: error.to_string(),
            });
        }
        let saga_ops = self.planner.take_saga_ops();
        let blocked_by_failure = self.planner.is_blocked_by_failure();
        let statuses = if self.without_statuses {
            HashMap::new()
        } else {
            self.planner.statuses()
        };
        let outputs = if self.changed_outputs_only {
            self.planner.take_written_outputs()
        } else {
            self.planner.outputs()
        };
        let node_status = self
            .planner
            .status(&completion.node_id)
            .unwrap_or(NodeStatus::Failed);
        let timed_out = self.planner.is_timed_out(&completion.node_id);
        let mut timeline_delta = self
            .planner
            .take_skipped_events()
            .into_iter()
            .map(|skipped| TimelineEntry {
                event_schema_version: EVENT_SCHEMA_VERSION,
                kind: EventKind::NodeSkipped,
                node_id: skipped.name,

                at: transition_time,
                terminal_status: NodeStatus::Skipped.to_string(),
                skip_reason: Some(skipped.reason),
                ..TimelineEntry::default()
            })
            .collect::<Vec<_>>();
        if timed_out {
            timeline_delta.push(TimelineEntry {
                event_schema_version: EVENT_SCHEMA_VERSION,
                kind: EventKind::WaitTimedOut,
                node_id: completion.node_id.clone(),
                at: completion.finished_at,
                ..TimelineEntry::default()
            });
        }
        timeline_delta.push(TimelineEntry {
            event_schema_version: EVENT_SCHEMA_VERSION,
            kind: EventKind::NodeFinished,
            node_id: completion.node_id,
            at: completion.finished_at,
            scheduling_batch_index: completion.scheduling_batch_index,
            terminal_status: node_status.to_string(),
            error_message: completion.error.unwrap_or_default(),
            matched_trigger_rule_index: completion.matched_trigger_rule_index,
            matched_trigger: completion.matched_trigger.into(),
            failure: None,
            cause: None,
            error: None,
            attribution: None,
            skip_reason: None,
            provenance: None,
            pin_digests: Default::default(),
            expression_function_results: Vec::new(),
        });
        timeline_delta.extend(
            take(&mut self.planner.state.unevaluable_nodes)
                .into_iter()
                .map(|node| TimelineEntry {
                    event_schema_version: EVENT_SCHEMA_VERSION,
                    kind: EventKind::NodeFinished,
                    node_id: node.name,
                    at: transition_time,
                    terminal_status: NodeStatus::Failed.to_string(),
                    error_message: node.failure.message.clone(),
                    error: Some(ErrorEvent::from_failure(&node.failure, 1)),
                    failure: Some(node.failure),
                    ..TimelineEntry::default()
                }),
        );
        Ok(KernelTransition {
            statuses,
            outputs,
            ready,
            terminal_status,
            node_status,
            timeline_delta,
            saga_ops,
            blocked_by_failure,
            held_output,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::CoreError;
    use crate::domain::error::ErrorCode::MissingTransitionTimestamp;
    use crate::domain::error::ErrorPhase;
    use crate::domain::error::ErrorPhase::NodeRun;
    use crate::domain::error::FlektorError;
    use crate::domain::node::VariablePatch;
    use crate::domain::state::SagaOp;
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::WorkflowDocument;
    use crate::domain::workflow::{EventKind, NodeStatus, WorkflowStatus};
    use crate::plan::fixtures::ir as fixture_ir;
    use crate::plan::transition::{
        KernelTransition, NodeCompletion, Planner, ScheduledNode, TransitionInput, TransitionKernel,
    };
    use crate::validate::ValidatedDocument;
    use chrono::{DateTime, Utc};
    use serde_json::{Value, json};

    fn ir(value: &Value) -> WorkflowDocument {
        fixture_ir(value)
    }

    fn kernel() -> TransitionKernel {
        let definition = ir(&json!({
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
                    "id": "next",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                }
            ],
            "edges": [{"from": "start", "to": "next"}],
            "workflow": {
                "entry": [
                    "start"
                ]
            }
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.initial_scheduled();
        TransitionKernel::new(planner)
    }

    fn fixed_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2024-03-01T10:00:00Z")
            .expect("instante fijo")
            .with_timezone(&Utc)
    }

    fn completion(name: &str, error: Option<&str>) -> NodeCompletion {
        NodeCompletion {
            node_id: name.into(),
            output: JsonMap::new(),
            error: error.map(str::to_string),
            scheduling_batch_index: 3,
            matched_trigger_rule_index: 1,
            matched_trigger: JsonMap::new(),
            finished_at: fixed_time(),
            variables: VariablePatch::default(),
        }
    }

    fn input(name: &str, error: Option<&str>) -> TransitionInput {
        TransitionInput::at_completion(completion(name, error))
    }

    fn joined_kernel(group: &str, condition: &Value) -> TransitionKernel {
        let definition = ir(&json!({
            "event_schema": {"type": "object"},
            "nodes": [
                {"id": "left", "operation": "mapping", "input": {"values": {}}},
                {"id": "right", "operation": "mapping", "input": {"values": {}}},
                {"id": "target", "operation": "mapping", "input": {"values": {}}}
            ],
            "edges": [{"from": {group: ["left", "right"]}, "to": "target", "when": condition}],
            "workflow": {"entry": ["left", "right"]}
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.initial_scheduled();
        TransitionKernel::new(planner)
    }

    #[test]
    fn a_join_condition_that_stays_broken_fails_the_target_after_the_last_source() {
        for group in ["all", "any"] {
            // Arrange
            let condition = json!({"$gte": ["@node.right.output.missing", 1]});
            let mut kernel = joined_kernel(group, &condition);

            // Act
            let first = kernel.apply(input("left", None)).expect("left is saved");
            let last = kernel.apply(input("right", None)).expect("right is saved");

            // Assert
            let failed: Vec<_> = last
                .timeline_delta
                .iter()
                .filter(|entry| entry.failure.is_some())
                .map(|entry| entry.node_id.as_str())
                .collect();
            assert!(first.timeline_delta.iter().all(|e| e.failure.is_none()));
            assert_eq!(first.terminal_status, WorkflowStatus::Running, "{group}");
            assert_eq!(failed, ["target"], "{group}");
            assert!(last.ready.is_empty(), "{group}");
            assert!(last.blocked_by_failure, "{group}");
            assert_eq!(last.statuses["right"], NodeStatus::Succeeded, "{group}");
            assert_eq!(last.statuses["target"], NodeStatus::Failed, "{group}");
        }
    }

    fn compensable_kernel() -> TransitionKernel {
        let definition = ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "charge",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    },
                    "policies": {
                        "compensate_with": "refund"
                    }
                },
                {
                    "id": "refund",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                },
                {
                    "id": "ship",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                }
            ],
            "edges": [{"from": "charge", "to": "ship"}],
            "workflow": {
                "entry": [
                    "charge"
                ]
            }
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.initial_scheduled();
        TransitionKernel::new(planner)
    }

    #[test]
    fn only_a_successful_compensable_node_pushes_a_saga_step() {
        // Arrange
        let mut kernel = compensable_kernel();
        // Act
        let transition = kernel.apply(input("charge", None)).expect("transition");
        // Assert
        assert_eq!(
            transition.saga_ops,
            [SagaOp::Push {
                node: "charge".into(),
                compensate_with: "refund".into()
            }]
        );

        let transition = kernel.apply(input("ship", None)).expect("transition");
        assert!(transition.saga_ops.is_empty());
    }

    #[test]
    fn a_failed_compensable_node_pushes_nothing() {
        // Arrange
        let mut kernel = compensable_kernel();
        // Act
        let transition = kernel
            .apply(input("charge", Some("card declined")))
            .expect("transition");
        // Assert
        assert!(transition.saga_ops.is_empty());
        assert!(
            transition.blocked_by_failure,
            "the failure must indicate that the stack should be unwound"
        );
    }

    #[test]
    fn a_compensator_is_never_scheduled_by_the_graph() {
        // Arrange
        let mut kernel = compensable_kernel();
        let transition = kernel.apply(input("charge", None)).expect("transition");
        // Act
        let scheduled: Vec<&str> = transition
            .ready
            .iter()
            .map(|item| item.spec.id.as_str())
            .collect();
        // Assert
        assert_eq!(scheduled, ["ship"]);
        assert!(kernel.planner().is_compensation_only("refund"));
        assert!(!kernel.planner().is_compensation_only("charge"));
    }

    #[test]
    fn closing_a_compensator_marks_the_business_node() {
        // Arrange
        let mut kernel = compensable_kernel();
        kernel.apply(input("charge", None)).expect("charge");
        kernel
            .planner_mut()
            .schedule_compensation("charge")
            .expect("the compensator exists");

        // Act
        let transition = kernel.apply(input("refund", None)).expect("refund");
        // Assert
        assert_eq!(
            transition.saga_ops,
            [SagaOp::MarkCompensated {
                node: "charge".into()
            }]
        );
        assert_eq!(
            transition.statuses.get("charge"),
            Some(&NodeStatus::Compensated)
        );

        let mut kernel = compensable_kernel();
        kernel.apply(input("charge", None)).expect("charge");
        kernel
            .planner_mut()
            .schedule_compensation("charge")
            .expect("the compensator exists");
        // Act
        let transition = kernel
            .apply(input("refund", Some("refund endpoint 500")))
            .expect("refund");
        assert_eq!(
            transition.saga_ops,
            [SagaOp::MarkFailed {
                node: "charge".into(),
                error: "refund endpoint 500".into()
            }]
        );
    }

    #[test]
    fn a_completion_releases_the_next_node_and_emits_one_timeline_entry() {
        // Arrange
        let mut kernel = kernel();
        // Act
        let transition = kernel.apply(input("start", None)).expect("transition");

        // Assert
        assert_eq!(
            transition
                .ready
                .iter()
                .map(|item| item.spec.id.as_str())
                .collect::<Vec<_>>(),
            ["next"]
        );
        assert_eq!(transition.node_status, NodeStatus::Succeeded);
        assert_eq!(
            transition.statuses.get("start"),
            Some(&NodeStatus::Succeeded)
        );

        assert_eq!(transition.timeline_delta.len(), 1);
        let entry = &transition.timeline_delta[0];
        assert_eq!(entry.kind, EventKind::NodeFinished);
        assert_eq!(entry.node_id, "start");
        assert_eq!(entry.scheduling_batch_index, 3);
        assert_eq!(entry.matched_trigger_rule_index, 1);
        assert_eq!(entry.terminal_status, NodeStatus::Succeeded.to_string());
        assert!(entry.error_message.is_empty());
        assert!(transition.saga_ops.is_empty());
        assert!(!transition.blocked_by_failure);
    }

    #[test]
    fn a_failure_is_reported_in_the_status_and_the_timeline() {
        // Arrange
        let mut kernel = kernel();
        let transition = kernel
            .apply(input("start", Some("boom")))
            .expect("transition");

        // Assert
        assert_eq!(transition.node_status, NodeStatus::Failed);
        assert!(transition.ready.is_empty());
        let finished = transition
            .timeline_delta
            .iter()
            .find(|entry| entry.kind == EventKind::NodeFinished)
            .expect("failed node timeline entry");
        assert_eq!(finished.error_message, "boom");
        assert_eq!(finished.terminal_status, NodeStatus::Failed.to_string());
    }

    #[test]
    fn the_recorded_finish_time_governs_the_node_entry() {
        // Arrange
        let mut kernel = kernel();
        let at = fixed_time() - chrono::Duration::hours(2);
        // Act
        let transition = kernel
            .apply(TransitionInput::at_completion(NodeCompletion {
                finished_at: at,
                ..completion("start", None)
            }))
            .expect("transition");
        // Assert
        assert_eq!(transition.timeline_delta[0].at, at);
    }

    #[test]
    fn a_missing_finish_time_is_rejected_before_the_planner_moves() {
        // Arrange
        let node = "start";
        let finished_at = None;
        // Act
        let error = NodeCompletion::require_finished_at(node, finished_at)
            .expect_err("a completion without an instant cannot enter the reducer");
        // Assert
        assert!(matches!(
            error,
            CoreError::MissingTransitionTimestamp { ref node, ref field }
                if node == "start" && field == "finishedAt"
        ));

        let classified = FlektorError::from_core(&error, NodeRun);
        assert_eq!(classified.code, MissingTransitionTimestamp);

        assert_eq!(classified.phase, ErrorPhase::Planning);
        assert_eq!(classified.node.as_deref(), Some("start"));
        assert!(!classified.retryable);
    }

    #[test]
    fn the_transition_time_governs_the_entries_the_reducer_derives() {
        // Arrange
        let definition = ir(&json!({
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
                    "id": "skip",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                }
            ],
            "edges": [{"from": "start", "to": "skip"}],
            "workflow": {
                "entry": [
                    "start"
                ]
            }
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.initial_scheduled();
        let mut kernel = TransitionKernel::new(planner);

        let finished_at = fixed_time();
        let transition_time = finished_at + chrono::Duration::seconds(5);
        let transition = kernel
            .apply(TransitionInput::new(
                completion("start", Some("boom")),
                transition_time,
            ))
            .expect("transition");

        // Act
        let finished = transition
            .timeline_delta
            .iter()
            .find(|entry| entry.kind == EventKind::NodeFinished)
            .expect("the node that closed");
        // Assert
        assert_eq!(finished.at, finished_at);

        let skipped = transition
            .timeline_delta
            .iter()
            .find(|entry| entry.kind == EventKind::NodeSkipped)
            .expect("the node discarded by the transition");
        assert_eq!(skipped.at, transition_time);
    }

    #[test]
    fn the_same_input_produces_the_same_transition() {
        // Arrange
        let drive = || {
            let mut kernel = compensable_kernel();
            let first = kernel.apply(input("charge", None)).expect("charge");
            let second = kernel.apply(input("ship", None)).expect("ship");
            (first, second)
        };

        // Act
        let (first_a, second_a) = drive();
        let (first_b, second_b) = drive();

        for (left, right) in [(&first_a, &first_b), (&second_a, &second_b)] {
            assert_eq!(left.statuses, right.statuses);
            assert_eq!(left.outputs, right.outputs);
            assert_eq!(left.terminal_status, right.terminal_status);
            assert_eq!(left.node_status, right.node_status);
            assert_eq!(left.saga_ops, right.saga_ops);
            assert_eq!(left.blocked_by_failure, right.blocked_by_failure);
            assert_eq!(
                left.ready
                    .iter()
                    .map(|item| item.spec.id.as_str())
                    .collect::<Vec<_>>(),
                right
                    .ready
                    .iter()
                    .map(|item| item.spec.id.as_str())
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                serde_json::to_value(&left.timeline_delta).expect("timeline"),
                serde_json::to_value(&right.timeline_delta).expect("timeline")
            );
        }
    }

    #[test]
    fn the_kernel_owns_no_ports_only_the_planner() {
        // Arrange
        let kernel = kernel();

        // Act
        let node_count = kernel.planner().nodes().len();

        // Assert
        assert_eq!(node_count, 2);
    }

    mod properties {
        use crate::domain::utils::JsonMap;
        use crate::domain::workflow::{EventKind, NodeStatus, WorkflowDocument};
        use crate::plan::transition::tests::{
            KernelTransition, Planner, ScheduledNode, TransitionKernel, input, ir,
        };
        use crate::validate::ValidatedDocument;
        use proptest::collection::hash_set;
        use proptest::prelude::{Strategy, prop_assert, prop_assert_eq, prop_oneof, proptest};
        use serde_json::{Value, json};
        use std::collections::{HashMap, HashSet, VecDeque};

        fn chain(n: usize) -> WorkflowDocument {
            let nodes: Vec<Value> = (0..n)
                .map(|index| {
                    json!({
                        "id": format!("step{index}"),
                        "operation": "mapping",
                        "input": {"values": {}},
                    })
                })
                .collect();
            let edges = (1..n)
                .map(|index| {
                    json!({
                        "from": format!("step{}", index - 1),
                        "to": format!("step{index}"),
                    })
                })
                .collect::<Vec<_>>();
            ir(&json!({
                "event_schema": {"type": "object"},
                "workflow": {"id": "chain", "entry": ["step0"]},
                "nodes": nodes,
                "edges": edges
            }))
        }

        fn fan(n: usize) -> WorkflowDocument {
            let nodes: Vec<Value> = (0..n)
                .map(|index| {
                    json!({
                        "id": format!("step{index}"),
                        "operation": "mapping",
                        "input": {"values": {}},
                    })
                })
                .collect();
            let entry = (0..n)
                .map(|index| format!("step{index}"))
                .collect::<Vec<_>>();
            ir(&json!({
                "event_schema": {"type": "object"},
                "workflow": {"id": "fan", "entry": entry},
                "nodes": nodes
            }))
        }

        fn document() -> impl Strategy<Value = WorkflowDocument> {
            prop_oneof![(1usize..6).prop_map(chain), (1usize..6).prop_map(fan),]
        }

        fn drive(definition: &WorkflowDocument, failing: &HashSet<usize>) -> Vec<KernelTransition> {
            drive_with(definition, failing, TransitionKernel::new)
        }

        fn drive_with(
            definition: &WorkflowDocument,
            failing: &HashSet<usize>,
            kernel: impl FnOnce(Planner) -> TransitionKernel,
        ) -> Vec<KernelTransition> {
            let definition = ValidatedDocument::try_from(definition.clone()).expect("document");
            let mut planner =
                Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
            let mut queue: VecDeque<ScheduledNode> = planner.initial_scheduled().into();
            let mut kernel = kernel(planner);

            let mut transitions = Vec::new();
            let mut budget = 64;
            while let Some(item) = queue.pop_front() {
                budget -= 1;
                if budget == 0 {
                    break;
                }
                let index: usize = item
                    .spec
                    .id
                    .trim_start_matches("step")
                    .parse()
                    .unwrap_or(usize::MAX);
                let error = failing.contains(&index).then_some("boom");
                let mut input = input(&item.spec.id, error);
                input.completion.output.insert("step".into(), json!(index));
                let Ok(transition) = kernel.apply(input) else {
                    break;
                };
                queue.extend(transition.ready.iter().cloned());
                transitions.push(transition);
            }
            transitions
        }

        proptest! {
            #[test]
            fn changed_outputs_accumulate_to_the_complete_outputs(
                definition in document(),
                failing in hash_set(0usize..6, 0..3),
            ) {
                // Arrange
                let mut accumulated = HashMap::new();
                // Act
                let complete = drive(&definition, &failing);
                let changed = drive_with(&definition, &failing, |planner| {
                    TransitionKernel::new(planner).with_changed_outputs_only()
                });
                // Assert
                prop_assert_eq!(complete.len(), changed.len());
                for (complete, changed) in complete.into_iter().zip(changed) {
                    accumulated.extend(changed.outputs);
                    accumulated.retain(|name, _| complete.outputs.contains_key(name));
                    prop_assert_eq!(&accumulated, &complete.outputs);
                    prop_assert_eq!(changed.statuses, complete.statuses);
                    prop_assert_eq!(changed.terminal_status, complete.terminal_status);
                    prop_assert_eq!(changed.timeline_delta, complete.timeline_delta);
                }
            }

            #[test]
            fn a_terminal_status_never_leaves_an_node_in_flight(
                definition in document(),
                failing in hash_set(0usize..6, 0..3),
            ) {
                // Arrange
                let input = (&definition, &failing);
                // Act
                let transitions = drive(input.0, input.1);
                // Assert
                for transition in transitions {
                    if !transition.terminal_status.is_terminal() {
                        continue;
                    }
                    for (name, status) in &transition.statuses {
                        prop_assert!(
                            !matches!(status, NodeStatus::Running | NodeStatus::Waiting),
                            "{} remained in {:?} while execution was in {:?}",
                            name,
                            status,
                            transition.terminal_status
                        );
                    }
                }
            }

            #[test]
            fn a_terminal_status_is_absorbing(
                definition in document(),
                failing in hash_set(0usize..6, 0..3),
            ) {
                // Arrange
                let mut seen_terminal = false;
                let input = (&definition, &failing);
                // Act
                let transitions = drive(input.0, input.1);
                // Assert
                for transition in transitions {
                    if seen_terminal {
                        prop_assert!(
                            transition.terminal_status.is_terminal(),
                            "returned to {:?} after completion",
                            transition.terminal_status
                        );
                    }
                    seen_terminal |= transition.terminal_status.is_terminal();
                }
            }

            #[test]
            fn every_transition_records_exactly_one_timeline_entry(
                definition in document(),
                failing in hash_set(0usize..6, 0..3),
            ) {
                // Arrange
                let input = (&definition, &failing);
                // Act
                let transitions = drive(input.0, input.1);
                // Assert
                for transition in transitions {

                    prop_assert_eq!(transition
                        .timeline_delta
                        .iter()
                        .filter(|entry| entry.kind == EventKind::NodeFinished).count(), 1);
                }
            }

            #[test]
            fn a_failed_node_publishes_no_output(
                definition in document(),
                failing in hash_set(0usize..6, 1..3),
            ) {
                // Arrange
                let input = (&definition, &failing);
                // Act
                let transitions = drive(input.0, input.1);
                // Assert
                for transition in transitions {
                    for index in &failing {
                        let name = format!("step{index}");
                        if transition.statuses.get(&name) == Some(&NodeStatus::Failed) {
                            prop_assert!(
                                !transition.outputs.contains_key(&name),
                                "{name} failed but still published output"
                            );
                        }
                    }
                }
            }
        }
    }
}
