//! Normalized execution transitions and their projections.

use crate::domain::context::{DefinitionHash, ExecutionContext, ExecutionRef, InvocationTarget};
use crate::domain::extension::WorkflowExtensionJournalPatch;
use crate::domain::node::HookResult;
use crate::domain::runtime::PinnedProtocol;
use crate::domain::state::{
    CopyOnWrite, ExecutionControl, ExecutionPins, ExecutionView, FeatureDecisionCatalogDigest,
    FeatureDecisionSnapshot, FencingToken, Incident, Job, NodeState, RetentionMarks, StateEntry,
    StateKey, StateMutation, TimelineBoundary,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::{ExecutionProgramRef, WorkflowStatus};
use crate::ports::execution::events::EventEnvelope;
use crate::ports::execution::models::ExecutionDelta;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct NormalizedTransition<T = ()> {
    pub transition_id: String,
    pub execution: ExecutionRef,
    pub invocation_id: Option<String>,
    pub fencing_token: Option<FencingToken>,
    pub engine_instance_id: Option<String>,
    pub engine_epoch: Option<u64>,
    pub expected_revision: i64,
    pub view: ExecutionView,
    pub jobs: Vec<Job>,
    pub events: Vec<EventEnvelope>,
    pub state_mutation: Option<StateMutation>,
    pub value: T,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransitionProjection {
    pub now: DateTime<Utc>,
    pub schema_version: i32,
    pub engine_semantics: Version,
    pub pinned_protocol: Option<PinnedProtocol>,
    pub program: Option<ExecutionProgramRef>,
    pub random_seed: Option<u64>,
    pub generation: i64,
    pub target: InvocationTarget,
    pub definition_hash: DefinitionHash,
    pub event: Arc<JsonMap>,
    pub context: Arc<JsonMap>,
    pub config: Arc<JsonMap>,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    pub extensions_state: BTreeMap<String, JsonMap>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub workflow_extension_changes: BTreeMap<String, WorkflowExtensionJournalPatch>,
    pub extension_versions: BTreeMap<String, Version>,
    pub variables: CopyOnWrite<JsonMap>,
    pub state: JsonMapDelta,
    pub kv_state: BTreeMap<StateKey, StateEntry>,
    pub status: WorkflowStatus,
    pub pending_invocations: BTreeMap<String, String>,
    pub metadata: ExecutionContext,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub termination_error: Option<String>,
    pub retention: Option<RetentionMarks>,
    pub nodes: NodeMapDelta,
    pub hook_results: Vec<HookResult>,
    pub control: ExecutionControl,
    #[serde(default)]
    pub pins: ExecutionPins,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeline_boundary: Option<TimelineBoundary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incidents: Vec<Incident>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JsonMapDelta {
    #[serde(default)]
    pub set: Vec<(String, Value)>,
    #[serde(default)]
    pub remove: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeMapDelta {
    #[serde(default)]
    pub set: Vec<(String, NodeState)>,
    #[serde(default)]
    pub remove: Vec<String>,
}

impl TransitionProjection {
    pub(super) fn from_transition(
        before: &ExecutionView,
        after: &ExecutionView,
        timeline_boundary: TimelineBoundary,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            now,
            schema_version: after.schema_version,
            engine_semantics: after.engine_semantics,
            pinned_protocol: after.pinned_protocol.clone(),
            program: after.program.clone(),
            random_seed: after.random_seed,
            generation: after.generation,
            target: after.target.clone(),
            definition_hash: after.definition_hash.clone(),
            event: after.event.clone(),
            context: after.context.clone(),
            config: after.config.clone(),
            feature_decision_catalog_digest: after.feature_decision_catalog_digest.clone(),
            feature_decision_snapshot: after.feature_decision_snapshot.clone(),
            extensions_state: after.extensions_state.clone(),
            workflow_extension_changes: after.workflow_extension_journal_changes.clone(),
            extension_versions: after.extension_versions.clone(),
            variables: after.variables.clone(),
            state: ExecutionDelta::json_map_delta(&before.state, &after.state),
            kv_state: after.kv_state.clone(),
            status: after.status,
            pending_invocations: after.pending_invocations.clone(),
            metadata: after.metadata.clone(),
            started_at: after.started_at,
            finished_at: after.finished_at,
            termination_error: after.termination_error.clone(),
            retention: after.retention.clone(),
            nodes: ExecutionDelta::node_map_delta(&before.nodes, &after.nodes),
            hook_results: after.hook_results.clone(),
            control: after.control.clone(),
            pins: after.pins.clone(),
            timeline_boundary: Some(timeline_boundary),
            incidents: after.incidents.clone(),
        }
    }

    pub(super) fn apply_to(&self, view: &mut ExecutionView) {
        view.schema_version = self.schema_version;
        view.engine_semantics = self.engine_semantics;
        view.pinned_protocol.clone_from(&self.pinned_protocol);
        view.program.clone_from(&self.program);
        view.random_seed = self.random_seed;
        view.generation = self.generation;
        view.target = self.target.clone();
        view.definition_hash = self.definition_hash.clone();
        view.event = self.event.clone();
        view.context = self.context.clone();
        view.config = self.config.clone();
        view.feature_decision_catalog_digest = self.feature_decision_catalog_digest.clone();
        view.feature_decision_snapshot = self.feature_decision_snapshot.clone();
        view.extensions_state = self.extensions_state.clone();
        for (owner, patch) in &self.workflow_extension_changes {
            view.workflow_extension_state
                .entry(owner.clone())
                .or_default()
                .apply_patch(patch);
        }
        view.workflow_extension_journal_changes.clear();
        view.extension_versions = self.extension_versions.clone();
        view.variables = self.variables.clone();
        for key in &self.state.remove {
            view.state.remove(key);
        }
        for (key, value) in &self.state.set {
            view.state.insert(key.clone(), value.clone());
        }
        view.kv_state = self.kv_state.clone();
        view.status = self.status;
        view.pending_invocations = self.pending_invocations.clone();
        view.metadata = self.metadata.clone();
        view.metadata.now = Some(self.now);
        view.started_at = self.started_at;
        view.finished_at = self.finished_at;
        view.termination_error.clone_from(&self.termination_error);
        view.retention.clone_from(&self.retention);
        for key in &self.nodes.remove {
            view.nodes_mut().remove(key);
        }
        for (key, value) in &self.nodes.set {
            view.nodes_mut().insert(key.clone(), value.clone());
        }
        view.hook_results.clone_from(&self.hook_results);
        view.control = self.control.clone();
        view.pins = self.pins.clone();
        view.timeline_boundary.clone_from(&self.timeline_boundary);
        view.incidents.clone_from(&self.incidents);
    }
}
