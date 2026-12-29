use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::contracts::telemetry::metrics::Metrics;
use crate::domain::context::ExecutionContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, OnRepeatLimit, ReadinessFormula};
use crate::domain::utils::JsonMap;
use crate::expressions::FunctionCall;
use crate::expressions::{ExprError, ExprPlan, FunctionResolver, UnregisteredFunctionResolver};
use crate::plan::deferred_input::InputDependencies;
use crate::validate::ValidatedDocument;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusCounts {
    pub pending: usize,
    pub running: usize,
    pub waiting: usize,
    pub completed: usize,
    pub failed: usize,
    pub skipped: usize,
}

#[derive(Clone, Debug)]
pub struct Node {
    pub spec: Arc<NodeDefinition>,
    pub(crate) readiness: Option<ReadinessFormula>,
    pub(crate) input_plan: Arc<ExprPlan>,
    pub(crate) input_dependencies: Arc<InputDependencies>,
}

#[derive(Clone)]
pub struct Options {
    pub cache_generation: i64,
    pub variables: JsonMap,
    pub extensions_state: BTreeMap<String, JsonMap>,
    pub config: JsonMap,
    pub execution: ExecutionContext,
    pub weighted_choices: BTreeMap<String, JsonMap>,
    pub failure_route_choices: BTreeMap<String, usize>,
    pub timed_out_nodes: BTreeSet<String>,
    /// Synchronous resolver used by workflow expression functions.
    pub function_resolver: Arc<dyn FunctionResolver>,
}

/// Outcome of resolving a workflow input that may require asynchronous function calls.
#[derive(Debug)]
pub enum PlannerResolutionError {
    /// A normal planner or expression failure.
    Core(CoreError),
    /// A typed expression failure retained for kernel and Host adapters.
    Expression(ExprError),
    /// Distinct function calls that the Host must resolve before retrying evaluation.
    FunctionsPending(Vec<FunctionCall>),
}

impl PlannerResolutionError {
    pub fn into_core_error(self) -> CoreError {
        match self {
            Self::Core(error) => error,
            Self::Expression(error) => CoreError::Message {
                message: error.detail(),
            },
            Self::FunctionsPending(_) => CoreError::Message {
                message: "expression function results are pending".into(),
            },
        }
    }
}

impl From<CoreError> for PlannerResolutionError {
    fn from(error: CoreError) -> Self {
        Self::Core(error)
    }
}

impl Default for Options {
    fn default() -> Self {
        Self {
            cache_generation: 0,
            variables: JsonMap::new(),
            extensions_state: BTreeMap::new(),
            config: JsonMap::new(),
            execution: ExecutionContext::default(),
            weighted_choices: BTreeMap::new(),
            failure_route_choices: BTreeMap::new(),
            timed_out_nodes: BTreeSet::new(),
            function_resolver: Arc::new(UnregisteredFunctionResolver),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScheduledNode {
    pub spec: Arc<NodeDefinition>,
    pub matched_trigger_rule_index: i32,
    pub matched_trigger: JsonMap,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepeatDecision {
    Stop,
    Repeat { iteration: u32, interval_ms: u64 },
    Limit(OnRepeatLimit),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct NodeId(u32);

impl NodeId {
    pub(crate) fn from_index(index: usize) -> Self {
        debug_assert!(
            u32::try_from(index).is_ok(),
            "a document with more than 2^32 nodes must fail validation"
        );
        Self(index as u32)
    }

    pub(crate) fn index(self) -> usize {
        self.0 as usize
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct DependencyGraph {
    offsets: Vec<usize>,
    targets: Vec<NodeId>,
}

impl DependencyGraph {
    pub(crate) fn from_parts(offsets: Vec<usize>, targets: Vec<NodeId>) -> Self {
        Self { offsets, targets }
    }

    pub(crate) fn dependents_of(&self, id: NodeId) -> &[NodeId] {
        let start = self.offsets.get(id.index()).copied();
        let end = self.offsets.get(id.index().saturating_add(1)).copied();
        match (start, end) {
            (Some(start), Some(end)) => self.targets.get(start..end).unwrap_or_default(),
            _ => &[],
        }
    }
}

#[derive(Debug)]
pub(crate) struct ReadyNodeSet {
    node_count: usize,
    storage: ReadyNodeSetStorage,
}

#[derive(Debug)]
enum ReadyNodeSetStorage {
    Inline(Option<NodeId>),
    Words {
        words: Vec<u64>,
        first_nonempty_word: usize,
        live_count: usize,
    },
}

impl ReadyNodeSet {
    pub(crate) fn new(node_count: usize) -> Self {
        Self {
            node_count,
            storage: ReadyNodeSetStorage::Inline(None),
        }
    }

    pub(crate) fn insert(&mut self, id: NodeId) {
        if id.index() >= self.node_count {
            return;
        }
        let word_index = id.index() / u64::BITS as usize;
        let bit = 1_u64 << (id.index() % u64::BITS as usize);
        match &mut self.storage {
            ReadyNodeSetStorage::Inline(None) => {
                self.storage = ReadyNodeSetStorage::Inline(Some(id));
            }
            ReadyNodeSetStorage::Inline(Some(existing)) if *existing == id => {}
            ReadyNodeSetStorage::Inline(Some(existing)) => {
                let word_count = self.node_count.div_ceil(u64::BITS as usize);
                let existing = *existing;
                let mut words = vec![0; word_count];
                for candidate in [existing, id] {
                    let index = candidate.index();
                    words[index / u64::BITS as usize] |= 1_u64 << (index % u64::BITS as usize);
                }
                self.storage = ReadyNodeSetStorage::Words {
                    words,
                    first_nonempty_word: word_index.min(existing.index() / u64::BITS as usize),
                    live_count: 2,
                };
            }
            ReadyNodeSetStorage::Words {
                words,
                first_nonempty_word,
                live_count,
            } => {
                let Some(word) = words.get_mut(word_index) else {
                    return;
                };
                if *word & bit == 0 {
                    *word |= bit;
                    *live_count += 1;
                    *first_nonempty_word = (*first_nonempty_word).min(word_index);
                }
            }
        }
    }

    pub(crate) fn pop_first(&mut self) -> Option<NodeId> {
        match &mut self.storage {
            ReadyNodeSetStorage::Inline(node) => node.take(),
            ReadyNodeSetStorage::Words {
                words,
                first_nonempty_word,
                live_count,
            } => {
                while let Some(word) = words.get_mut(*first_nonempty_word) {
                    if *word == 0 {
                        *first_nonempty_word += 1;
                        continue;
                    }
                    let word_index = *first_nonempty_word;
                    let bit_index = word.trailing_zeros() as usize;
                    *word &= !(1_u64 << bit_index);
                    *live_count -= 1;
                    if *live_count == 0 {
                        *first_nonempty_word = words.len();
                    }
                    return Some(NodeId::from_index(
                        word_index * u64::BITS as usize + bit_index,
                    ));
                }
                None
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct NodeFlags {
    compensation_only: Vec<bool>,
    terminal: Vec<bool>,
    entry: Vec<bool>,
}

impl NodeFlags {
    pub(crate) fn new(count: usize) -> Self {
        Self {
            compensation_only: vec![false; count],
            terminal: vec![false; count],
            entry: vec![false; count],
        }
    }

    pub(crate) fn set_compensation_only(&mut self, id: NodeId) {
        self.compensation_only[id.index()] = true;
    }

    pub(crate) fn set_terminal(&mut self, id: NodeId) {
        self.terminal[id.index()] = true;
    }

    pub(crate) fn set_entry(&mut self, id: NodeId) {
        self.entry[id.index()] = true;
    }

    pub(crate) fn is_compensation_only(&self, id: NodeId) -> bool {
        self.compensation_only
            .get(id.index())
            .copied()
            .unwrap_or(false)
    }

    pub(crate) fn is_terminal(&self, id: NodeId) -> bool {
        self.terminal.get(id.index()).copied().unwrap_or(false)
    }

    pub(crate) fn is_entry(&self, id: NodeId) -> bool {
        self.entry.get(id.index()).copied().unwrap_or(false)
    }

    #[cfg(test)]
    pub(crate) fn compensation_only_ids(&self) -> Vec<NodeId> {
        self.ids(&self.compensation_only)
    }

    #[cfg(test)]
    pub(crate) fn terminal_ids(&self) -> Vec<NodeId> {
        self.ids(&self.terminal)
    }

    #[cfg(test)]
    fn ids(&self, flags: &[bool]) -> Vec<NodeId> {
        flags
            .iter()
            .enumerate()
            .filter(|(_, set)| **set)
            .map(|(index, _)| NodeId::from_index(index))
            .collect()
    }
}

#[derive(Debug)]
pub struct PlanGraph {
    pub(crate) nodes: Vec<Node>,
    pub(crate) by_name: HashMap<String, NodeId>,
    pub(crate) flags: NodeFlags,
    pub(crate) dependents: DependencyGraph,
    pub(crate) entry_nodes: Vec<NodeId>,
}

impl PlanGraph {
    pub(crate) fn id_of(&self, name: &str) -> Option<NodeId> {
        Metrics::name_lookup_observed();
        self.by_name.get(name).copied()
    }

    pub(crate) fn node_ids(&self) -> impl Iterator<Item = NodeId> + use<> {
        (0..self.nodes.len()).map(NodeId::from_index)
    }

    pub(crate) fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(id.index())
    }

    pub(crate) fn dependents_of(&self, id: NodeId) -> &[NodeId] {
        self.dependents.dependents_of(id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CompiledWorkflowKey {
    pub definition_hash: String,
    pub semantics_version: String,
    pub catalog_fingerprint: String,
}

#[derive(Clone)]
pub struct CompiledWorkflow {
    pub key: CompiledWorkflowKey,
    pub document: Arc<ValidatedDocument>,
    pub(crate) graph: Arc<PlanGraph>,
}

impl CompiledWorkflow {
    pub(crate) fn graph(&self) -> Arc<PlanGraph> {
        Arc::clone(&self.graph)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkflowCompilerStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub entries: usize,
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::MAX_NODES;
    use crate::plan::types::{NodeId, ReadyNodeSet, ReadyNodeSetStorage};

    #[test]
    fn ready_node_set_deduplicates_and_pops_node_ids_in_ascending_order() {
        // Arrange
        let mut ready = ReadyNodeSet::new(MAX_NODES);
        ready.insert(NodeId::from_index(MAX_NODES - 1));
        ready.insert(NodeId::from_index(3));
        ready.insert(NodeId::from_index(3));
        ready.insert(NodeId::from_index(64));

        // Act
        let popped = [0, 1, 2, 3]
            .into_iter()
            .filter_map(|_| ready.pop_first())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            popped,
            [
                NodeId::from_index(3),
                NodeId::from_index(64),
                NodeId::from_index(MAX_NODES - 1),
            ]
        );
        assert!(ready.pop_first().is_none());
    }

    #[test]
    fn ready_node_set_keeps_singletons_inline_and_stops_after_the_last_word() {
        let mut ready = ReadyNodeSet::new(MAX_NODES);
        assert!(matches!(&ready.storage, ReadyNodeSetStorage::Inline(None)));

        let later = NodeId::from_index(130);
        ready.insert(later);
        ready.insert(later);
        assert!(matches!(
            &ready.storage,
            ReadyNodeSetStorage::Inline(Some(node)) if *node == later
        ));
        assert_eq!(ready.pop_first(), Some(later));
        assert!(matches!(&ready.storage, ReadyNodeSetStorage::Inline(None)));

        ready.insert(later);
        let earlier = NodeId::from_index(2);
        ready.insert(earlier);
        assert!(matches!(
            &ready.storage,
            ReadyNodeSetStorage::Words { live_count: 2, .. }
        ));
        assert_eq!(ready.pop_first(), Some(earlier));
        let inserted_earlier = NodeId::from_index(1);
        ready.insert(inserted_earlier);
        assert_eq!(ready.pop_first(), Some(inserted_earlier));
        assert_eq!(ready.pop_first(), Some(later));
        assert!(matches!(
            &ready.storage,
            ReadyNodeSetStorage::Words {
                words,
                first_nonempty_word,
                live_count: 0,
            } if *first_nonempty_word == words.len()
        ));
        assert_eq!(ready.pop_first(), None);
    }

    #[test]
    fn ready_node_set_accepts_an_earlier_id_after_advancing_its_cursor() {
        let mut ready = ReadyNodeSet::new(192);
        ready.insert(NodeId::from_index(130));
        assert_eq!(ready.pop_first(), Some(NodeId::from_index(130)));
        assert_eq!(ready.pop_first(), None);

        ready.insert(NodeId::from_index(2));
        ready.insert(NodeId::from_index(131));
        assert_eq!(ready.pop_first(), Some(NodeId::from_index(2)));
        assert_eq!(ready.pop_first(), Some(NodeId::from_index(131)));
        assert_eq!(ready.pop_first(), None);
    }
}
