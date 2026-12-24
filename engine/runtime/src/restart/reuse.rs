use crate::domain::utils::JsonMap;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::contracts::ports::ExecutionEvent;
use crate::domain::context::ExecutionRef;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::state::ExecutionView;
use crate::domain::workflow::DocumentHash;
use crate::domain::workflow::NodeStatus;
use crate::domain::workflow::WorkflowDocument;
use crate::domain::workflow::graph::{
    COMPATIBILITY_BREAKING, COMPATIBILITY_RISKY, DefinitionDiff, ReadinessGraph,
};

use crate::restart::boundary::{DurableSeed, JournalRange, JournalSequence};

pub const REUSE_POLICY_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MigrationDecision {
    Reuse,
    Rerun,
    RerunFrom,
    ManualReview,
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationEntry {
    pub execution_id: String,
    pub current_node: Option<String>,
    pub decision: MigrationDecision,
    pub node: Option<String>,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationPreview {
    pub source_definition_fingerprint: String,
    pub target_definition_fingerprint: String,
    pub decisions: Vec<MigrationEntry>,
    pub blocked: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationState {
    pub execution_id: String,
    pub nodes: BTreeMap<String, NodeStatus>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReuseDecision {
    Reuse,
    Rerun,
    Reject,
    NotApplicable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ReuseReason {
    DefinitionUnchanged,

    DefinitionChanged,

    UpstreamRerun { node: String },

    OutputNotRetained,

    RemovedFromDefinition,

    DidNotComplete { status: NodeStatus },

    HumanTaskPending,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReuseEntry {
    pub node_id: String,
    pub occurrence: u32,
    pub source_range: JournalRange,
    pub decision: ReuseDecision,
    pub reason: ReuseReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_fingerprint: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RestartBlocker {
    OutputNotRetained { node: String, occurrence: u32 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RestartWarning {
    RiskyChange { path: String },

    NodeRemoved { node: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReusePlan {
    pub source_execution: ExecutionRef,
    pub source_definition_fingerprint: String,
    pub target_definition_fingerprint: String,
    pub prefix: JournalRange,
    pub seed: DurableSeed,
    pub entries: Vec<ReuseEntry>,
    pub blockers: Vec<RestartBlocker>,
    pub warnings: Vec<RestartWarning>,
}

impl ReusePlan {
    pub fn is_launchable(&self) -> bool {
        self.blockers.is_empty()
    }

    pub fn reused(&self) -> impl Iterator<Item = &ReuseEntry> {
        self.entries
            .iter()
            .filter(|entry| entry.decision == ReuseDecision::Reuse)
    }

    pub fn first_non_reusable(&self) -> Option<JournalSequence> {
        self.entries
            .iter()
            .filter(|entry| entry.decision != ReuseDecision::Reuse)
            .map(|entry| entry.source_range.first_sequence)
            .min()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Occurrence {
    pub node: String,
    pub occurrence: u32,
    pub range: JournalRange,
    pub status: NodeStatus,
    pub output: JsonMap,
}

pub fn derive_occurrences(events: &[ExecutionEvent], up_to: JournalSequence) -> Vec<Occurrence> {
    let limit = u64::from(up_to);
    let mut last_status: BTreeMap<String, NodeStatus> = BTreeMap::new();
    let mut completed: BTreeMap<String, u32> = BTreeMap::new();
    let mut open: BTreeMap<String, (u32, u64)> = BTreeMap::new();
    let mut result = Vec::new();

    for event in events.iter().filter(|event| event.sequence <= limit) {
        for (name, state) in event.after.nodes.iter() {
            if last_status.get(name) == Some(&state.status) {
                continue;
            }
            last_status.insert(name.clone(), state.status);

            if matches!(state.status, NodeStatus::Running | NodeStatus::Waiting) {
                let next = completed.get(name).copied().unwrap_or(0);
                open.entry(name.clone()).or_insert((next, event.sequence));
                continue;
            }
            if !state.status.is_terminal() {
                continue;
            }

            let (occurrence, first) = open
                .remove(name)
                .unwrap_or_else(|| (completed.get(name).copied().unwrap_or(0), event.sequence));
            completed.insert(name.clone(), occurrence + 1);
            result.push(Occurrence {
                node: name.clone(),
                occurrence,
                range: JournalRange {
                    first_sequence: JournalSequence(first),
                    last_sequence: JournalSequence(event.sequence),
                },
                status: state.status,
                output: state.output.as_ref().clone(),
            });
        }
    }

    result.sort_by(|left, right| {
        left.range
            .first_sequence
            .cmp(&right.range.first_sequence)
            .then_with(|| left.node.cmp(&right.node))
            .then_with(|| left.occurrence.cmp(&right.occurrence))
    });
    result
}

pub struct ReuseInputs<'a> {
    pub source_execution: &'a ExecutionRef,
    pub source: &'a WorkflowDocument,
    pub target: &'a WorkflowDocument,
    pub prefix: JournalRange,
    pub seed: DurableSeed,
    pub occurrences: &'a [Occurrence],
    pub unretained: &'a BTreeSet<String>,

    pub human_tasks_pending: &'a BTreeSet<String>,
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Published restart API signature is deferred to CQ-1 WP5"
)]
pub fn build_plan(inputs: ReuseInputs<'_>) -> Result<ReusePlan, serde_json::Error> {
    let source_by_name = by_name(&inputs.source.nodes);
    let target_by_name = by_name(&inputs.target.nodes);

    let mut entries: Vec<ReuseEntry> = inputs
        .occurrences
        .iter()
        .map(|occurrence| {
            decide(
                occurrence,
                source_by_name.get(occurrence.node.as_str()).copied(),
                target_by_name.get(occurrence.node.as_str()).copied(),
                inputs.unretained,
                inputs.human_tasks_pending,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;

    propagate_rerun_downstream(&mut entries, inputs.target);

    let blockers = entries
        .iter()
        .filter(|entry| entry.decision == ReuseDecision::Reject)
        .map(|entry| RestartBlocker::OutputNotRetained {
            node: entry.node_id.clone(),
            occurrence: entry.occurrence,
        })
        .collect();

    Ok(ReusePlan {
        source_execution: inputs.source_execution.clone(),
        source_definition_fingerprint: DocumentHash::semantic_fingerprint(inputs.source)?,
        target_definition_fingerprint: DocumentHash::semantic_fingerprint(inputs.target)?,
        prefix: inputs.prefix,
        seed: inputs.seed,
        warnings: collect_warnings(&entries, inputs.source, inputs.target),
        entries,
        blockers,
    })
}

pub fn preview_migration(
    execution: &ExecutionView,
    source: &WorkflowDocument,
    target: &WorkflowDocument,
) -> Result<MigrationPreview, CoreError> {
    let state = MigrationState {
        execution_id: execution.execution.execution_id.to_string(),
        nodes: execution
            .nodes
            .iter()
            .map(|(node, state)| (node.clone(), state.status))
            .collect(),
    };
    preview_migration_state(&state, source, target)
}

pub fn preview_migration_state(
    state: &MigrationState,
    source: &WorkflowDocument,
    target: &WorkflowDocument,
) -> Result<MigrationPreview, CoreError> {
    let diff = DefinitionDiff::compare(source, target).map_err(CoreError::from)?;
    let source_fingerprint =
        DocumentHash::semantic_fingerprint(source).map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
    let target_fingerprint =
        DocumentHash::semantic_fingerprint(target).map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
    let source_nodes = by_name(&source.nodes);
    let target_nodes = by_name(&target.nodes);
    let changed = diff.nodes_changed.iter().cloned().collect::<BTreeSet<_>>();
    let affected = diff.affected_nodes.iter().cloned().collect::<BTreeSet<_>>();
    let mut decisions = Vec::new();
    for (node_id, status) in state.nodes.iter() {
        let target_node = target_nodes.get(node_id.as_str()).copied();
        let current = matches!(status, NodeStatus::Running | NodeStatus::Waiting);
        let (decision, node, reason) = match target_node {
            None => (
                if current {
                    MigrationDecision::Blocked
                } else {
                    MigrationDecision::ManualReview
                },
                None,
                "the current execution node was removed from the target definition".into(),
            ),
            Some(target_node) if changed.contains(node_id) => {
                let side_effect = source_nodes
                    .get(node_id.as_str())
                    .is_some_and(|source_node| has_side_effects(&source_node.operation))
                    || has_side_effects(&target_node.operation);
                if side_effect && status.is_terminal() {
                    (
                        MigrationDecision::ManualReview,
                        Some(node_id.clone()),
                        "a completed side-effecting node changed and needs operator review".into(),
                    )
                } else {
                    (
                        MigrationDecision::RerunFrom,
                        Some(target_node.id.clone()),
                        "the current node definition changed".into(),
                    )
                }
            }
            Some(target_node) if affected.contains(node_id) => (
                MigrationDecision::RerunFrom,
                Some(target_node.id.clone()),
                "an upstream dependency of the current node changed".into(),
            ),
            Some(target_node) => (
                MigrationDecision::Reuse,
                Some(target_node.id.clone()),
                "the current node and its dependencies are unchanged".into(),
            ),
        };
        decisions.push(MigrationEntry {
            execution_id: state.execution_id.clone(),
            current_node: Some(node_id.clone()),
            decision,
            node,
            reason,
        });
    }
    decisions.sort_by(|left, right| left.current_node.cmp(&right.current_node));
    Ok(MigrationPreview {
        source_definition_fingerprint: source_fingerprint,
        target_definition_fingerprint: target_fingerprint,
        blocked: decisions
            .iter()
            .any(|entry| entry.decision == MigrationDecision::Blocked),
        decisions,
    })
}

fn has_side_effects(operation: &Operation) -> bool {
    matches!(
        operation,
        Operation::WorkflowCall
            | Operation::State
            | Operation::Set
            | Operation::Signal
            | Operation::Lock
            | Operation::HumanTask
            | Operation::ContinueAsNew
            | Operation::Custom(_)
    )
}

fn by_name(nodes: &[NodeDefinition]) -> BTreeMap<&str, &NodeDefinition> {
    nodes.iter().map(|node| (node.id.as_str(), node)).collect()
}

fn decide(
    occurrence: &Occurrence,
    source: Option<&NodeDefinition>,
    target: Option<&NodeDefinition>,
    unretained: &BTreeSet<String>,
    human_tasks_pending: &BTreeSet<String>,
) -> Result<ReuseEntry, serde_json::Error> {
    let entry = |decision, reason, output_fingerprint| ReuseEntry {
        node_id: occurrence.node.clone(),
        occurrence: occurrence.occurrence,
        source_range: occurrence.range,
        decision,
        reason,
        output_fingerprint,
    };

    let (Some(source), Some(target)) = (source, target) else {
        return Ok(entry(
            ReuseDecision::NotApplicable,
            ReuseReason::RemovedFromDefinition,
            None,
        ));
    };

    if occurrence.status == NodeStatus::Skipped {
        return Ok(entry(
            ReuseDecision::NotApplicable,
            ReuseReason::DidNotComplete {
                status: occurrence.status,
            },
            None,
        ));
    }

    if human_tasks_pending.contains(&occurrence.node) {
        return Ok(entry(
            ReuseDecision::Rerun,
            ReuseReason::HumanTaskPending,
            None,
        ));
    }
    if occurrence.status != NodeStatus::Succeeded {
        return Ok(entry(
            ReuseDecision::Rerun,
            ReuseReason::DidNotComplete {
                status: occurrence.status,
            },
            None,
        ));
    }
    if DocumentHash::node_fingerprint(source)? != DocumentHash::node_fingerprint(target)? {
        return Ok(entry(
            ReuseDecision::Rerun,
            ReuseReason::DefinitionChanged,
            None,
        ));
    }

    if unretained.contains(&occurrence.node) {
        return Ok(entry(
            ReuseDecision::Reject,
            ReuseReason::OutputNotRetained,
            None,
        ));
    }

    Ok(entry(
        ReuseDecision::Reuse,
        ReuseReason::DefinitionUnchanged,
        Some(output_fingerprint(&occurrence.output)),
    ))
}

fn propagate_rerun_downstream(entries: &mut [ReuseEntry], target: &WorkflowDocument) {
    let nodes = target.nodes.clone();
    let readiness = ReadinessGraph::index(&nodes, &target.edges);
    let graph = ReadinessGraph::adjacency(&nodes, &readiness);

    let roots = entries
        .iter()
        .filter(|entry| entry.decision != ReuseDecision::Reuse)
        .map(|entry| entry.node_id.clone())
        .collect::<BTreeSet<_>>();

    let mut tainted: BTreeMap<String, String> = BTreeMap::new();
    let mut queue: VecDeque<String> = roots.iter().cloned().collect();
    while let Some(current) = queue.pop_front() {
        let Some(dependents) = graph.get(&current) else {
            continue;
        };
        for dependent in dependents {
            if roots.contains(dependent) || tainted.contains_key(dependent) {
                continue;
            }
            tainted.insert(dependent.clone(), current.clone());
            queue.push_back(dependent.clone());
        }
    }

    for entry in entries {
        if entry.decision != ReuseDecision::Reuse {
            continue;
        }
        if let Some(cause) = tainted.get(&entry.node_id) {
            entry.decision = ReuseDecision::Rerun;
            entry.reason = ReuseReason::UpstreamRerun {
                node: cause.clone(),
            };
            entry.output_fingerprint = None;
        }
    }
}

fn collect_warnings(
    entries: &[ReuseEntry],
    source: &WorkflowDocument,
    target: &WorkflowDocument,
) -> Vec<RestartWarning> {
    let mut warnings = entries
        .iter()
        .filter(|entry| entry.reason == ReuseReason::RemovedFromDefinition)
        .map(|entry| RestartWarning::NodeRemoved {
            node: entry.node_id.clone(),
        })
        .collect::<Vec<_>>();
    if let Ok(diff) = DefinitionDiff::compare(source, target) {
        warnings.extend(
            diff.changes
                .iter()
                .filter(|change| {
                    change.compatibility == COMPATIBILITY_RISKY
                        || change.compatibility == COMPATIBILITY_BREAKING
                })
                .map(|change| RestartWarning::RiskyChange {
                    path: change.path.clone(),
                }),
        );
    }
    warnings.dedup();
    warnings
}

pub fn output_fingerprint(output: &JsonMap) -> String {
    let encoded = serde_json::to_vec(output).unwrap_or_default();
    format!("sha256:{}", hex::encode(Sha256::digest(encoded)))
}
