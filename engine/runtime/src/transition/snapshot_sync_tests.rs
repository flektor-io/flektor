//! Compares the snapshot of each committed step with the complete state of its planner.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use proptest::collection::{btree_map, btree_set};
use proptest::prelude::{ProptestConfig, any, proptest};
use serde_json::{Value, json};

use crate::application::operators::BuiltinOperators;
use crate::application::plan::{Options, Planner, WorkflowCompiler};
use crate::application::validate::WorkflowDocumentIntoValidatedExt;
use crate::contracts::ports::{Effects, ExecutionJournalStore, TransitionDelta};
use crate::domain::context::{
    DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId,
};
use crate::domain::node::VariablePatch;
use crate::domain::state::{
    AttemptRecord, ExecutionView, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, NodeState,
    STATE_LIFECYCLE_TERMINAL_STATUS, STATE_STATUSES,
};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    AttemptStatus, EventKind, NodeStatus, SkipReason, WorkflowDocument, WorkflowStatus,
};
use crate::local::volatile::VolatileExecutionStore;
use crate::transition::tests::base_view;
use crate::transition::{Command, CompletionCommand, ExecutionState, reduce_with_pure};

/// Shape of a generated graph. Edges only go from a lower index to a higher one.
#[derive(Clone, Debug, Default)]
struct Graph {
    nodes: usize,
    edges: BTreeSet<(usize, usize)>,
    compensated: BTreeSet<usize>,
}

/// How one node finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Finish {
    Success,
    Failure,
    Skip,
    Pause,
}

impl Graph {
    fn chain(nodes: usize) -> Self {
        Self {
            nodes,
            edges: (1..nodes).map(|index| (index - 1, index)).collect(),
            ..Self::default()
        }
    }

    fn document(&self) -> WorkflowDocument {
        let mapping =
            |id: String| json!({"id": id, "operation": "mapping", "input": {"values": {}}});
        let mut nodes = Vec::new();
        for index in 0..self.nodes {
            let mut node = mapping(format!("step{index}"));
            if self.compensated.contains(&index) {
                node["policies"] = json!({"compensate_with": format!("undo{index}")});
                nodes.push(mapping(format!("undo{index}")));
            }
            nodes.push(node);
        }
        let entry = (0..self.nodes)
            .filter(|index| !self.edges.iter().any(|(_, to)| to == index))
            .map(|index| format!("step{index}"))
            .collect::<Vec<_>>();
        let edges = self
            .edges
            .iter()
            .map(|(from, to)| json!({"from": format!("step{from}"), "to": format!("step{to}")}))
            .collect::<Vec<_>>();
        serde_json::from_value(json!({
            "api_version": "1.0.0",
            "workflow": {"id": "sync", "entry": entry, "event_schema": {"type": "object"}},
            "nodes": nodes,
            "edges": edges,
        }))
        .expect("workflow document")
    }

    fn started(&self) -> ExecutionState {
        let registry = BuiltinOperators::with_builtins().expect("operators");
        let validated = self
            .document()
            .into_validated(&registry)
            .expect("valid document");
        let compiled = WorkflowCompiler::global()
            .get_or_compile(&validated)
            .expect("compiled workflow");
        let mut planner = Planner::new_with_compiled(
            Arc::clone(&compiled),
            JsonMap::new(),
            JsonMap::new(),
            Options::default(),
        )
        .expect("planner");
        let ready = planner.initial_scheduled();
        let mut view = base_view();
        view.definition = Arc::new(self.document());
        view.state
            .insert(STATE_STATUSES.into(), statuses_json(&planner));
        for scheduled in ready {
            view.nodes_mut().insert(
                scheduled.spec.id.clone(),
                NodeState {
                    name: scheduled.spec.id.clone(),
                    status: NodeStatus::Running,
                    ..NodeState::default()
                },
            );
        }
        ExecutionState::new(view, compiled, Options::default())
    }
}

fn statuses_json(planner: &Planner) -> Value {
    Value::Object(
        planner
            .statuses()
            .into_iter()
            .map(|(name, status)| (name, Value::String(status.to_string())))
            .collect(),
    )
}

fn completion(view: &ExecutionView, node: &str, finish: Finish) -> Command {
    let finished_at = DateTime::<Utc>::default();
    let failed = matches!(finish, Finish::Failure | Finish::Pause);
    Command::Complete(CompletionCommand {
        job: Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: ExecutionRef::new("reducer", "run").expect("execution"),
            invocation_id: InvocationId::new(node).expect("invocation id"),
            namespace: String::new(),
            environment: String::new(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(node).expect("transition id"),
            node: JobNodeRef::named(node).expect("node id"),
            kind: JobKind::Run,
        },
        output: if failed {
            JsonMap::new()
        } else {
            JsonMap::from_iter([("node".into(), json!(node))])
        },
        expression_function_results: Vec::new(),
        error: failed.then(|| "failed".into()),
        scheduling_batch_index: 0,
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
        finished_at,
        pause_requested: finish == Finish::Pause,
        terminate_requested: false,
        variables: VariablePatch::default(),
        skip_reason: (finish == Finish::Skip).then_some(SkipReason::Timeout),
        pending: view.pending_invocations.clone(),
        attempts: 1,
        max_attempts: 1,
        attempt_history: Vec::new(),
        failure: None,
        history_limit_generated: false,
        transition_id: node.into(),
        invocation_id: None,
        fencing_token: None,
        state_mutation: None,
        effects: Effects::default(),
    })
}

/// Applies one completion, checks the next snapshot, and returns how many stored nodes changed.
fn step(state: &mut ExecutionState, node: &str, finish: Finish) -> usize {
    let command = completion(&state.view, node, finish);
    let reduced = reduce_with_pure(state, command).expect("transition");
    let after = reduced.delta.materialize(&state.view).expect("snapshot");
    let planner = reduced.pure.kernel.planner();

    assert_eq!(after.state[STATE_STATUSES], statuses_json(planner));
    for (name, stored) in after.nodes.iter() {
        // The finished node keeps the status of its own transition, also when its compensation
        // starts in the same step.
        let expected = if name == node {
            Some(reduced.pure.transition.node_status)
        } else {
            planner.status(name)
        };
        assert_eq!(Some(stored.status), expected, "status of {name}");
    }
    for (name, status) in planner.node_statuses() {
        if status == NodeStatus::Skipped {
            assert_eq!(
                after.nodes[name].skip_reason.as_ref(),
                planner.skip_reason(name),
                "skip reason of {name}"
            );
        }
    }
    for (name, output) in planner.outputs() {
        if name != node {
            assert_eq!(*after.nodes[&name].output, output, "output of {name}");
        }
    }

    let changed = after
        .nodes
        .iter()
        .filter(|(name, stored)| {
            state.view.nodes.get(*name).is_none_or(|before| {
                before.status != stored.status || !Arc::ptr_eq(&before.output, &stored.output)
            })
        })
        .count();
    state.view = after;
    changed
}

fn running(view: &ExecutionView) -> Option<String> {
    view.nodes
        .iter()
        .find(|(_, node)| node.status == NodeStatus::Running)
        .map(|(name, _)| name.clone())
}

#[test]
fn a_chain_step_changes_the_same_nodes_at_every_length() {
    for length in [16, 64, 256, 1_024] {
        let mut state = Graph::chain(length).started();

        let changed = (0..8)
            .map(|index| step(&mut state, &format!("step{index}"), Finish::Success))
            .collect::<BTreeSet<_>>();

        assert_eq!(changed, BTreeSet::from([2]), "{length} nodes");
    }
}

#[test]
fn a_status_map_that_another_writer_left_behind_is_corrected() {
    for stale in [
        Value::Null,
        json!({}),
        json!({"step0": "pending", "step1": 3, "removed": "succeeded"}),
    ] {
        let mut state = Graph::chain(3).started();
        state.view.state.insert(STATE_STATUSES.into(), stale);

        step(&mut state, "step0", Finish::Success);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn every_snapshot_matches_the_complete_planner_state(
        nodes in 1usize..8,
        edges in btree_set((0usize..8, 0usize..8), 0..14),
        compensated in btree_set(0usize..8, 0..4),
        finishes in btree_map(0usize..8, any::<u8>(), 0..4),
    ) {
        let graph = Graph {
            nodes,
            edges: edges.into_iter().filter(|(from, to)| from < to && *to < nodes).collect(),
            compensated: compensated.into_iter().filter(|index| *index < nodes).collect(),
        };
        let finishes = finishes
            .into_iter()
            .map(|(index, finish)| {
                let finish = match finish % 3 {
                    0 => Finish::Failure,
                    1 => Finish::Skip,
                    _ => Finish::Pause,
                };
                (format!("step{index}"), finish)
            })
            .collect::<BTreeMap<_, _>>();
        let mut state = graph.started();

        for _ in 0..32 {
            let Some(node) = running(&state.view) else {
                break;
            };
            let finish = finishes.get(&node).copied().unwrap_or(Finish::Success);
            step(&mut state, &node, finish);
        }
    }
}

/// Canonical bytes of a view, including every field that the stores persist.
fn view_bytes(view: &ExecutionView) -> Vec<u8> {
    serde_json::to_vec(view).expect("view serializes")
}

fn delta_bytes(delta: &TransitionDelta) -> Vec<u8> {
    serde_json::to_vec(delta).expect("delta serializes")
}

/// Commits `command` on revision k while a reader holds that revision.
///
/// The current reducer is the oracle. Every way to materialize its delta must agree, a rejected
/// commit must leave the stored revision unchanged, and the reader must keep the old value.
async fn commit_with_reader(state: &mut ExecutionState, command: Command) -> TransitionDelta {
    let reader = state.view.clone();
    let held = view_bytes(&reader);

    let delta = reduce_with_pure(state, command.clone())
        .expect("transition")
        .delta;
    let again = reduce_with_pure(state, command).expect("transition").delta;
    assert_eq!(delta_bytes(&delta), delta_bytes(&again));

    let borrowed = delta.materialize(&state.view).expect("borrowed");
    let owned = delta.materialize_owned(reader.clone()).expect("owned");
    let moved = delta
        .clone()
        .materialize_owned_recoverable_move(reader.clone())
        .map_err(|(_, error)| error)
        .expect("moved");
    assert_eq!(view_bytes(&borrowed), view_bytes(&owned));
    assert_eq!(view_bytes(&borrowed), view_bytes(&moved));

    let store = VolatileExecutionStore::new(None);
    store.restore_view(reader.clone()).expect("restore");
    let context = NodeContext::new();
    let mut stale = delta.clone();
    stale.expected_revision += 1;
    stale.revision += 1;
    assert!(
        store
            .commit_delta(&context, stale, Effects::default())
            .await
            .is_err()
    );
    let stored = store
        .load(&context, &reader.execution)
        .await
        .expect("load")
        .expect("stored view");
    assert_eq!(view_bytes(&stored), held);

    let committed = store
        .commit_delta(&context, delta.clone(), Effects::default())
        .await
        .expect("commit");
    assert_eq!(view_bytes(&committed.view), view_bytes(&borrowed));

    assert_eq!(view_bytes(&reader), held);
    assert_eq!(view_bytes(&stored), held);
    state.view = borrowed;
    delta
}

async fn finish_with_reader(
    state: &mut ExecutionState,
    node: &str,
    finish: Finish,
) -> TransitionDelta {
    let command = completion(&state.view, node, finish);
    commit_with_reader(state, command).await
}

fn event_kinds(delta: &TransitionDelta) -> Vec<EventKind> {
    delta
        .timeline_append
        .iter()
        .map(|entry| entry.kind)
        .collect()
}

#[tokio::test]
async fn a_reader_keeps_its_revision_across_a_join_and_a_skip() {
    let mut join = Graph {
        nodes: 3,
        edges: BTreeSet::from([(0, 2), (1, 2)]),
        ..Graph::default()
    }
    .started();
    finish_with_reader(&mut join, "step0", Finish::Success).await;
    finish_with_reader(&mut join, "step1", Finish::Success).await;
    finish_with_reader(&mut join, "step2", Finish::Success).await;
    assert_eq!(join.view.status, WorkflowStatus::Succeeded);

    let mut skip = Graph::chain(3).started();
    let delta = finish_with_reader(&mut skip, "step0", Finish::Skip).await;
    assert_eq!(skip.view.nodes["step0"].status, NodeStatus::Skipped);
    assert!(event_kinds(&delta).contains(&EventKind::NodeSkipped));
}

#[tokio::test]
async fn a_reader_keeps_its_revision_across_a_retried_completion() {
    let mut state = Graph::chain(2).started();
    let mut command = completion(&state.view, "step0", Finish::Success);
    let Command::Complete(inner) = &mut command;
    inner.attempts = 2;
    inner.max_attempts = 2;
    inner.attempt_history = [AttemptStatus::Retrying, AttemptStatus::Succeeded]
        .into_iter()
        .zip(1..)
        .map(|(status, attempt)| AttemptRecord {
            attempt,
            status,
            started_at: None,
            execution_duration_ms: None,
            error: String::new(),
            failure: None,
            input: None,
            input_capture_status: None,
            source: None,
            cache: None,
            at: DateTime::<Utc>::default(),
        })
        .collect();

    let delta = commit_with_reader(&mut state, command).await;

    assert!(event_kinds(&delta).contains(&EventKind::NodeRetrying));
}

#[tokio::test]
async fn a_reader_keeps_its_revision_across_compensation_and_cancellation() {
    for cancelled in [false, true] {
        let mut state = Graph {
            compensated: BTreeSet::from([0, 1]),
            ..Graph::chain(3)
        }
        .started();
        finish_with_reader(&mut state, "step0", Finish::Success).await;
        finish_with_reader(&mut state, "step1", Finish::Success).await;
        let delta = finish_with_reader(&mut state, "step2", Finish::Failure).await;
        assert!(event_kinds(&delta).contains(&EventKind::NodeCompensating));
        if cancelled {
            state.view.state.insert(
                STATE_LIFECYCLE_TERMINAL_STATUS.into(),
                json!(WorkflowStatus::Cancelled.as_str()),
            );
        }
        let delta = finish_with_reader(&mut state, "undo1", Finish::Success).await;
        assert!(event_kinds(&delta).contains(&EventKind::NodeCompensated));
        finish_with_reader(&mut state, "undo0", Finish::Success).await;
        assert!(state.view.status.is_terminal());
    }
}

#[tokio::test]
async fn replay_from_a_journal_cut_matches_the_live_view() {
    let graph = Graph {
        nodes: 5,
        edges: BTreeSet::from([(0, 1), (0, 2), (1, 3), (2, 3), (3, 4)]),
        ..Graph::default()
    };
    for cut in 0..graph.nodes {
        let mut state = graph.started();
        let mut restored: Option<ExecutionView> = None;
        for index in 0..graph.nodes {
            if index == cut {
                // A journal stores the view without its definition.
                let mut view: ExecutionView =
                    serde_json::from_slice(&view_bytes(&state.view)).expect("view");
                view.definition = Arc::clone(&state.view.definition);
                restored = Some(view);
            }
            let delta =
                finish_with_reader(&mut state, &format!("step{index}"), Finish::Success).await;
            if let Some(view) = restored.take() {
                let patch: TransitionDelta =
                    serde_json::from_slice(&delta_bytes(&delta)).expect("delta");
                let next = patch.materialize_owned(view).expect("replay");
                assert_eq!(view_bytes(&next), view_bytes(&state.view), "cut {cut}");
                restored = Some(next);
            }
        }
    }
}
