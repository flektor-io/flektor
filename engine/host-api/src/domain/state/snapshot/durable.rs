use chrono::{DateTime, Utc};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Deref as OpsDeref;
use std::sync::Arc;

use super::copy_on_write::CopyOnWrite;
use super::stream::StreamRunState;

use crate::domain::context::{
    DefinitionHash, DurableRng, ExecutionContext, ExecutionRef, InvocationId, InvocationTarget,
    NodeId, RuntimeProfileBinding, TransitionId,
};
use crate::domain::deployment::RolloutDecision;
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FailureBehavior, NodeFailure};
use crate::domain::extension::{WorkflowExtensionJournal, WorkflowExtensionJournalPatch};
use crate::domain::node::{
    ExecutionSnapshot, HookMoment, HookResult, NodeDefinition, NodeExecutionState, Operation,
    Subscriptions, WakeReason,
};
use crate::domain::runtime::{
    MIN_INFLIGHT, NegotiatedProtocol, PinnedProtocol, ProtocolCapability, ProtocolError,
    ResumePolicy, VersionRange,
};
use crate::domain::state::RetentionPolicy;
use crate::domain::state::incident::is_incident_candidate;
use crate::domain::state::kv::state_entries_serde;
use crate::domain::state::{AssetRef, Incident, SagaStack, StateEntry, StateKey};
use crate::domain::state::{FeatureDecisionCatalogDigest, FeatureDecisionSnapshot};
use crate::domain::utils::{ENGINE_SEMANTICS_VERSION, EVENT_SCHEMA_VERSION, JsonMap, Version};
use crate::domain::workflow::{
    AttemptStatus, DefinitionProvenance, EventKind, ExecutionBinding, ExecutionProgramRef,
    NodeStatus, Semantics, SkipReason, SuspensionCause, WorkflowCircuitAdmissionRecord,
    WorkflowDocument, WorkflowStatus,
};

/// Schema version used for normalized durable execution snapshots.
/// Schema version used for normalized durable execution snapshots.
pub const NORMALIZED_SCHEMA_VERSION: i32 = 1;

#[cfg(test)]
mod root_cause_tests {
    use crate::domain::error::{ErrorCode, ErrorPhase, FailureBehavior, NodeFailure};
    use crate::domain::state::{ErrorAttribution, RootCauseError, TimelineEntry, root_cause_chain};

    fn attribution(id: &str, parent_error_id: Option<&str>) -> ErrorAttribution {
        ErrorAttribution {
            id: id.into(),
            activity: "mapping".into(),
            node_id: "node".into(),
            code: ErrorCode::Internal,
            phase: ErrorPhase::NodeRun,
            retryable: false,
            parent_error_id: parent_error_id.map(str::to_owned),
        }
    }

    #[test]
    fn resolves_root_to_leaf_and_rejects_cycles() {
        // Arrange
        let entries = vec![
            TimelineEntry {
                attribution: Some(attribution("root", None)),
                ..TimelineEntry::default()
            },
            TimelineEntry {
                attribution: Some(attribution("leaf", Some("root"))),
                ..TimelineEntry::default()
            },
        ];

        // Act
        let chain = root_cause_chain(&entries, "leaf");
        let cyclic = vec![TimelineEntry {
            attribution: Some(attribution("root", Some("root"))),
            ..TimelineEntry::default()
        }];

        // Assert
        assert_eq!(
            chain
                .expect("chain")
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            vec!["root", "leaf"]
        );
        assert_eq!(
            root_cause_chain(&cyclic, "root"),
            Err(RootCauseError::Cycle)
        );
    }

    #[test]
    fn attribution_ids_are_deterministic_and_duplicate_ids_are_rejected() {
        let failure = NodeFailure::new(ErrorCode::NodeFailed, "failed", FailureBehavior::Fail);
        let first =
            ErrorAttribution::from_failure("execution:1:node:1", "mapping", "node", &failure, None);
        let second =
            ErrorAttribution::from_failure("execution:1:node:1", "mapping", "node", &failure, None);
        let entries = vec![
            TimelineEntry {
                attribution: Some(first.clone()),
                ..TimelineEntry::default()
            },
            TimelineEntry {
                attribution: Some(second.clone()),
                ..TimelineEntry::default()
            },
        ];

        assert_eq!(first, second);
        assert_eq!(
            root_cause_chain(&entries, &first.id),
            Err(RootCauseError::DuplicateId)
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LostCapability {
    Replay,
    RestartFromPrefix,
    Audit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionBlocker {
    Running,
    Suspended,
    PendingOutbox,
    ActiveClaim,
    ActiveSubscription,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SafePoint {
    pub compactable_below: u64,
    pub capabilities_lost: Vec<LostCapability>,
    pub blocked_by: Option<CompactionBlocker>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
/// Durable work item executed by a workflow worker or the engine.
#[allow(missing_docs)]
pub enum JobKind {
    #[default]
    /// Starts or resumes a workflow node invocation.
    Run,
    /// Runs a lifecycle hook at the specified workflow moment.
    Hook {
        /// Lifecycle moment that selected this hook.
        moment: HookMoment,
    },
    /// Resumes a node after an event or promise wake.
    Wake {
        /// Wake reason that selected this resume.
        reason: WakeReason,
        #[serde(default)]
        /// Event, promise, or control payload delivered to the node.
        payload: WakePayload,
    },
    /// Evaluates a cancellation condition for the node.
    CancelOn {
        #[serde(default)]
        /// Cancellation event or promise payload.
        payload: WakePayload,
    },
    /// Resumes a workflow extension after an extension signal.
    ExtensionWake {
        /// Identifier of the extension that owns the wake.
        extension_id: String,
        /// Version of the extension that owns the wake.
        extension_version: Version,
        /// Wake reason that selected this resume.
        reason: WakeReason,
        #[serde(default)]
        /// Signal topic and payload delivered to the extension.
        payload: ExtensionWakePayload,
    },
    /// Runs compensation for the named workflow node.
    Compensate {
        /// Node whose completed work is being compensated.
        for_node: String,
    },
    /// Runs one durable step of a workflow control construct.
    ControlStep {
        /// Stable identity of the control construct.
        control_id: String,
        /// Workflow node that owns the control construct.
        parent_node: String,
        /// Phase being executed for the control construct.
        phase: ControlStepPhase,
        /// Zero-based index within the selected phase.
        index: usize,
    },
    /// Coordinates a streaming control construct.
    StreamCoordinator {
        /// Stable identity of the streaming control construct.
        control_id: String,
    },
    /// Delivers one window from a streaming control construct.
    StreamWindow {
        /// Stable identity of the streaming control construct.
        control_id: String,
        /// Identity of the stream delivery being processed.
        delivery_id: String,
    },
    /// Internal durable work that completes cancellation of WORKFLOW_CALL descendants.
    WorkflowCallCancellation,
    /// Publishes a completed workflow event.
    PublishEvent,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ControlStepPhase {
    #[default]
    Body,
    Compensation,
    Finally,
    Resume,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ControlWake {
    pub control_id: String,
    pub parent_node: String,
    pub phase: ControlStepPhase,
    pub index: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WakePayload {
    pub event_name: Option<String>,
    pub correlation_digest: Option<String>,
    pub event: JsonMap,
    pub promise_value: Option<Value>,
    pub promise_error: Option<Value>,
    pub control_output: Option<JsonMap>,
    pub control_error: Option<String>,
    pub control_failures: Vec<ControlFailure>,
    pub control: Option<ControlWake>,
    pub stream_delivery: Option<StreamDelivery>,
}

impl WakePayload {
    /// Returns whether this wake runs the waiting step again instead of completing it.
    pub fn repeats_step(&self, reason: &WakeReason) -> bool {
        let marked = |name: &str| self.event.get(name).and_then(Value::as_bool) == Some(true);
        match reason {
            WakeReason::Lock | WakeReason::Repeat => true,
            WakeReason::Timer => marked("workflowCallPoll") || marked("retry"),
            _ => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamDelivery {
    #[serde(rename = "streamControlId")]
    /// Stable identifier of the streaming control construct.
    pub control_id: String,
    #[serde(rename = "streamDeliveryId")]
    /// Identifier of the stream delivery being retried.
    pub delivery_id: String,
    #[serde(rename = "streamRetryAttempt")]
    /// Current retry attempt for the delivery.
    pub retry_attempt: u32,
}

impl StreamDelivery {
    /// Creates the typed metadata for a stream window delivery.
    #[must_use]
    pub fn new(
        control_id: impl Into<String>,
        delivery_id: impl Into<String>,
        retry_attempt: u32,
    ) -> Self {
        Self {
            control_id: control_id.into(),
            delivery_id: delivery_id.into(),
            retry_attempt,
        }
    }

    /// Returns the legacy event object representation used by scheduler adapters.
    #[must_use]
    pub fn to_event_map(&self) -> JsonMap {
        let mut event = JsonMap::new();
        self.write_to_event(&mut event);
        event
    }

    fn write_to_event(&self, event: &mut JsonMap) {
        event.insert(
            "streamControlId".into(),
            Value::String(self.control_id.clone()),
        );
        event.insert(
            "streamDeliveryId".into(),
            Value::String(self.delivery_id.clone()),
        );
        event.insert("streamRetryAttempt".into(), Value::from(self.retry_attempt));
    }

    fn take_from_event(event: &mut JsonMap) -> Option<Self> {
        let control_id = event.get("streamControlId")?.as_str()?.to_owned();
        let delivery_id = event.get("streamDeliveryId")?.as_str()?.to_owned();
        let retry_attempt = u32::try_from(event.get("streamRetryAttempt")?.as_u64()?).ok()?;
        if control_id.trim().is_empty() || delivery_id.trim().is_empty() {
            return None;
        }
        event.remove("streamControlId");
        event.remove("streamDeliveryId");
        event.remove("streamRetryAttempt");
        Some(Self {
            control_id,
            delivery_id,
            retry_attempt,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WakePayloadWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    correlation_digest: Option<String>,
    #[serde(default)]
    event: JsonMap,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    promise_value: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    promise_error: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control_output: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control_error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    control_failures: Vec<ControlFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control: Option<ControlWake>,
}

impl WakePayload {
    /// Creates a wake payload from persisted event fields, extracting stream delivery metadata.
    #[must_use]
    pub fn from_event(mut event: JsonMap) -> Self {
        let stream_delivery = StreamDelivery::take_from_event(&mut event);
        Self {
            event,
            stream_delivery,
            ..Self::default()
        }
    }
}

impl Serialize for WakePayload {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut event = self.event.clone();
        if let Some(stream_delivery) = &self.stream_delivery {
            stream_delivery.write_to_event(&mut event);
        }
        WakePayloadWire {
            event_name: self.event_name.clone(),
            correlation_digest: self.correlation_digest.clone(),
            event,
            promise_value: self.promise_value.clone(),
            promise_error: self.promise_error.clone(),
            control_output: self.control_output.clone(),
            control_error: self.control_error.clone(),
            control_failures: self.control_failures.clone(),
            control: self.control.clone(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for WakePayload {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut wire = WakePayloadWire::deserialize(deserializer)?;
        let stream_delivery = StreamDelivery::take_from_event(&mut wire.event);
        Ok(Self {
            event_name: wire.event_name,
            correlation_digest: wire.correlation_digest,
            event: wire.event,
            promise_value: wire.promise_value,
            promise_error: wire.promise_error,
            control_output: wire.control_output,
            control_error: wire.control_error,
            control_failures: wire.control_failures,
            control: wire.control,
            stream_delivery,
        })
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionWakePayload {
    pub signal_topic: String,
    pub correlation_digest: String,
    #[serde(default)]
    pub payload: JsonMap,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Workflow node data copied into a durable invocation job.
#[allow(missing_docs)]
pub struct JobNodeRef {
    pub id: NodeId,
    #[serde(rename = "operation", default)]
    pub operation: Operation,
    #[serde(default)]
    pub input: JsonMap,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_control_token: Option<String>,
}

impl TryFrom<&NodeDefinition> for JobNodeRef {
    type Error = CoreError;

    fn try_from(node: &NodeDefinition) -> Result<Self, Self::Error> {
        Ok(Self {
            id: NodeId::new(&node.id)?,
            operation: node.operation.clone(),
            input: node.input.clone(),
            flow_control_token: None,
        })
    }
}

impl TryFrom<NodeDefinition> for JobNodeRef {
    type Error = CoreError;

    fn try_from(node: NodeDefinition) -> Result<Self, Self::Error> {
        Ok(Self {
            id: NodeId::new(node.id)?,
            operation: node.operation,
            input: node.input,
            flow_control_token: None,
        })
    }
}

impl JobNodeRef {
    /// Creates a minimal node reference with the supplied identifier.
    pub fn named(name: impl AsRef<str>) -> Result<Self, CoreError> {
        Ok(Self {
            id: NodeId::new(name)?,
            operation: Operation::default(),
            input: JsonMap::new(),
            flow_control_token: None,
        })
    }

    /// Reconstructs the corresponding workflow node definition.
    pub fn as_node_def(&self) -> NodeDefinition {
        NodeDefinition {
            id: self.id.to_string(),
            operation: self.operation.clone(),
            type_declared: true,
            input: self.input.clone(),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
/// Durable invocation request for one workflow node or control job.
#[allow(missing_docs)]
pub struct Job {
    pub schema_version: i32,
    pub execution: ExecutionRef,
    pub invocation_id: InvocationId,
    #[serde(default)]
    pub namespace: String,
    #[serde(default)]
    pub environment: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enqueued_at: Option<DateTime<Utc>>,
    pub generation: i64,

    #[serde(default = "DefinitionHash::legacy_empty")]
    pub definition_hash: DefinitionHash,
    pub transition_id: TransitionId,
    pub node: JobNodeRef,
    #[serde(default)]
    pub kind: JobKind,
}

impl Job {
    /// Validates the snapshot schema and required execution identities.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != NORMALIZED_SCHEMA_VERSION {
            return Err(CoreError::UnsupportedSchema(self.schema_version));
        }
        self.execution.validate()?;
        if self.invocation_id.as_ref().trim().is_empty()
            || self.transition_id.as_ref().trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "job identity is incomplete".into(),
            });
        }
        Ok(())
    }
}

fn default_engine_semantics() -> Version {
    ENGINE_SEMANTICS_VERSION
}

pub const TIMELINE_BOUNDARY_VERSION: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineBoundary {
    #[serde(default = "default_timeline_boundary_version")]
    pub version: u8,
    pub length: usize,
    pub digest: String,
}

impl TimelineBoundary {
    pub fn empty() -> Self {
        Self {
            version: TIMELINE_BOUNDARY_VERSION,
            length: 0,
            digest: ExecutionView::digest_bytes(b"flektor:timeline-boundary:v1"),
        }
    }

    pub fn from_timeline(timeline: &[TimelineEntry]) -> Self {
        Self::empty().advance(timeline)
    }

    pub fn advance(&self, append: &[TimelineEntry]) -> Self {
        let mut digest = self.digest.clone();
        for entry in append {
            let encoded = serde_json::to_vec(entry).unwrap_or_default();
            let mut hasher = Sha256::new();
            hasher.update(digest.as_bytes());
            hasher.update(&encoded);
            digest = format!("sha256:{}", hex::encode(hasher.finalize()));
        }
        Self {
            version: self.version,
            length: self.length.saturating_add(append.len()),
            digest,
        }
    }
}

fn default_timeline_boundary_version() -> u8 {
    TIMELINE_BOUNDARY_VERSION
}

#[derive(Clone, Debug)]
pub struct Timeline {
    entries: Arc<Vec<TimelineEntry>>,

    max_scheduling_batch_index: i32,
    incident_candidates: usize,
}

impl Default for Timeline {
    fn default() -> Self {
        Self {
            entries: Arc::default(),
            max_scheduling_batch_index: -1,
            incident_candidates: 0,
        }
    }
}

impl Timeline {
    pub fn push(&mut self, entry: TimelineEntry) {
        self.max_scheduling_batch_index = self
            .max_scheduling_batch_index
            .max(entry.scheduling_batch_index);
        self.incident_candidates += usize::from(is_incident_candidate(&entry));
        Arc::make_mut(&mut self.entries).push(entry);
    }

    pub fn extend(&mut self, entries: impl IntoIterator<Item = TimelineEntry>) {
        let target = Arc::make_mut(&mut self.entries);
        let mut maximum = self.max_scheduling_batch_index;
        for entry in entries {
            maximum = maximum.max(entry.scheduling_batch_index);
            self.incident_candidates += usize::from(is_incident_candidate(&entry));
            target.push(entry);
        }
        self.max_scheduling_batch_index = maximum;
    }

    pub fn clear(&mut self) {
        Arc::make_mut(&mut self.entries).clear();
        self.max_scheduling_batch_index = -1;
        self.incident_candidates = 0;
    }

    pub fn retain(&mut self, keep: impl FnMut(&TimelineEntry) -> bool) {
        Arc::make_mut(&mut self.entries).retain(keep);
        self.max_scheduling_batch_index = Self::maximum_of(&self.entries);
        self.incident_candidates = Self::incident_candidates_of(&self.entries);
    }

    pub fn update_last(
        &mut self,
        matches: impl Fn(&TimelineEntry) -> bool,
        update: impl FnOnce(&mut TimelineEntry),
    ) -> bool {
        let Some(entry) = Arc::make_mut(&mut self.entries)
            .iter_mut()
            .rev()
            .find(|entry| matches(entry))
        else {
            return false;
        };
        update(entry);
        self.max_scheduling_batch_index = Self::maximum_of(&self.entries);
        self.incident_candidates = Self::incident_candidates_of(&self.entries);
        true
    }

    /// Returns whether the timeline contains an entry that can derive an incident.
    pub fn has_incident_candidates(&self) -> bool {
        self.incident_candidates > 0
    }

    pub fn next_scheduling_batch_index(&self) -> i32 {
        self.max_scheduling_batch_index.saturating_add(1).max(0)
    }

    fn maximum_of(entries: &[TimelineEntry]) -> i32 {
        entries
            .iter()
            .map(|entry| entry.scheduling_batch_index)
            .max()
            .unwrap_or(-1)
    }

    fn incident_candidates_of(entries: &[TimelineEntry]) -> usize {
        entries
            .iter()
            .filter(|entry| is_incident_candidate(entry))
            .count()
    }
}

impl OpsDeref for Timeline {
    type Target = [TimelineEntry];

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl From<Vec<TimelineEntry>> for Timeline {
    fn from(entries: Vec<TimelineEntry>) -> Self {
        let max_scheduling_batch_index = Self::maximum_of(&entries);
        let incident_candidates = Self::incident_candidates_of(&entries);
        Self {
            entries: Arc::new(entries),
            max_scheduling_batch_index,
            incident_candidates,
        }
    }
}

impl FromIterator<TimelineEntry> for Timeline {
    fn from_iter<I: IntoIterator<Item = TimelineEntry>>(iter: I) -> Self {
        Self::from(iter.into_iter().collect::<Vec<_>>())
    }
}

impl PartialEq for Timeline {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl Eq for Timeline {}

impl Serialize for Timeline {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.entries.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Timeline {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<TimelineEntry>::deserialize(deserializer).map(Self::from)
    }
}

#[derive(Clone, Debug, Deserialize)]
/// Complete in-memory execution snapshot, including workflow state and replay history.
#[allow(missing_docs)]
pub struct ExecutionView {
    pub schema_version: i32,
    #[serde(default = "default_engine_semantics")]
    pub engine_semantics: Version,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_protocol: Option<PinnedProtocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<ExecutionProgramRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub random_seed: Option<u64>,
    #[serde(default)]
    pub generation: i64,
    pub execution: ExecutionRef,
    #[serde(default)]
    pub target: InvocationTarget,
    #[serde(skip)]
    pub definition: Arc<WorkflowDocument>,
    #[serde(default = "DefinitionHash::legacy_empty")]
    pub definition_hash: DefinitionHash,
    pub event: Arc<JsonMap>,
    pub context: Arc<JsonMap>,
    #[serde(default)]
    pub config: Arc<JsonMap>,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_config_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_config_fingerprint: Option<String>,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extensions_state: BTreeMap<String, JsonMap>,
    #[serde(
        default,
        rename = "workflowExtensionState",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub workflow_extension_state: BTreeMap<String, WorkflowExtensionJournal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_circuit_admission: Option<WorkflowCircuitAdmissionRecord>,
    #[doc(hidden)]
    #[serde(skip)]
    pub workflow_extension_journal_changes: BTreeMap<String, WorkflowExtensionJournalPatch>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extension_versions: BTreeMap<String, Version>,
    #[serde(default)]
    pub variables: CopyOnWrite<JsonMap>,
    pub state: CopyOnWrite<JsonMap>,
    #[serde(
        default,
        with = "crate::domain::state::kv::state_entries_serde",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub kv_state: BTreeMap<StateKey, StateEntry>,
    pub status: WorkflowStatus,
    pub revision: i64,
    pub pending_invocations: BTreeMap<String, String>,
    pub metadata: ExecutionContext,
    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub termination_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<RetentionMarks>,
    #[serde(default)]
    pub timeline: Arc<Timeline>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeline_boundary: Option<TimelineBoundary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incidents: Vec<Incident>,
    #[serde(default)]
    pub nodes: CopyOnWrite<BTreeMap<String, NodeState>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_results: Vec<HookResult>,
    #[serde(default)]
    pub control: ExecutionControl,
    #[serde(default)]
    pub pins: ExecutionPins,
}

struct StateEntries<'a>(&'a BTreeMap<StateKey, StateEntry>);

impl Serialize for StateEntries<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        state_entries_serde::serialize(self.0, serializer)
    }
}

impl Serialize for ExecutionView {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = self.state.clone();
        let statuses = self
            .nodes
            .iter()
            .map(|(name, node)| (name.clone(), Value::String(node.status.to_string())))
            .collect();
        state.insert("statuses".into(), Value::Object(statuses));

        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("schema_version", &self.schema_version)?;
        map.serialize_entry("engine_semantics", &self.engine_semantics)?;
        if let Some(value) = &self.pinned_protocol {
            map.serialize_entry("pinned_protocol", value)?;
        }
        if let Some(value) = &self.program {
            map.serialize_entry("program", value)?;
        }
        if let Some(value) = &self.random_seed {
            map.serialize_entry("random_seed", value)?;
        }
        map.serialize_entry("generation", &self.generation)?;
        map.serialize_entry("execution", &self.execution)?;
        map.serialize_entry("target", &self.target)?;
        map.serialize_entry("definition_hash", &self.definition_hash)?;
        map.serialize_entry("event", &self.event)?;
        map.serialize_entry("context", &self.context)?;
        map.serialize_entry("config", &self.config)?;
        map.serialize_entry(
            "feature_decision_catalog_digest",
            &self.feature_decision_catalog_digest,
        )?;
        if let Some(value) = &self.runtime_config_revision {
            map.serialize_entry("runtime_config_revision", value)?;
        }
        if let Some(value) = &self.runtime_config_fingerprint {
            map.serialize_entry("runtime_config_fingerprint", value)?;
        }
        map.serialize_entry("feature_decision_snapshot", &self.feature_decision_snapshot)?;
        if !self.extensions_state.is_empty() {
            map.serialize_entry("extensions_state", &self.extensions_state)?;
        }
        if !self.workflow_extension_state.is_empty() {
            map.serialize_entry("workflowExtensionState", &self.workflow_extension_state)?;
        }
        if let Some(value) = &self.workflow_circuit_admission {
            map.serialize_entry("workflowCircuitAdmission", value)?;
        }
        if !self.extension_versions.is_empty() {
            map.serialize_entry("extension_versions", &self.extension_versions)?;
        }
        map.serialize_entry("variables", &self.variables)?;
        map.serialize_entry("state", &state)?;
        if !self.kv_state.is_empty() {
            map.serialize_entry("kv_state", &StateEntries(&self.kv_state))?;
        }
        map.serialize_entry("status", &self.status)?;
        map.serialize_entry("revision", &self.revision)?;
        map.serialize_entry("pending_invocations", &self.pending_invocations)?;
        map.serialize_entry("metadata", &self.metadata)?;
        map.serialize_entry("started_at", &self.started_at)?;
        map.serialize_entry("finished_at", &self.finished_at)?;
        map.serialize_entry("termination_error", &self.termination_error)?;
        if let Some(value) = &self.retention {
            map.serialize_entry("retention", value)?;
        }
        map.serialize_entry("timeline", &self.timeline)?;
        if let Some(value) = &self.timeline_boundary {
            map.serialize_entry("timeline_boundary", value)?;
        }
        if !self.incidents.is_empty() {
            map.serialize_entry("incidents", &self.incidents)?;
        }
        map.serialize_entry("nodes", &self.nodes)?;
        if !self.hook_results.is_empty() {
            map.serialize_entry("hook_results", &self.hook_results)?;
        }
        map.serialize_entry("control", &self.control)?;
        map.serialize_entry("pins", &self.pins)?;
        map.end()
    }
}

impl ExecutionView {
    /// Returns unique mutable access to node state, copying the map only when shared.
    pub fn nodes_mut(&mut self) -> &mut BTreeMap<String, NodeState> {
        &mut self.nodes
    }

    /// Returns unique mutable access to the timeline, copying it only when shared.
    pub fn timeline_mut(&mut self) -> &mut Timeline {
        Arc::make_mut(&mut self.timeline)
    }

    /// Validates that persisted incidents belong to this execution and are unique.
    pub fn validate_incidents(&self) -> Result<(), CoreError> {
        Incident::validate_all(&self.incidents, &self.execution)
    }

    /// Returns each node's output keyed by its node identifier.
    pub fn node_outputs(&self) -> HashMap<String, JsonMap> {
        self.nodes
            .iter()
            .map(|(name, node)| (name.clone(), node.output.as_ref().clone()))
            .collect()
    }

    /// Returns the lifecycle hook results recorded in this snapshot.
    pub fn hook_results(&self) -> &[HookResult] {
        &self.hook_results
    }

    /// Returns the skip reason when the named node is skipped.
    pub fn skip_reason(&self, node: &str) -> Option<&SkipReason> {
        let state = self.nodes.get(node)?;
        if state.status != NodeStatus::Skipped {
            return None;
        }
        state.skip_reason.as_ref()
    }

    /// Returns the durable repeat state for the named node, if present.
    pub fn repeat_state(&self, node: &str) -> Option<&RepeatState> {
        self.nodes
            .get(node)
            .and_then(|state| state.repeat_state.as_ref())
    }

    /// Returns the persisted random seed or derives the stable execution seed.
    pub fn durable_random_seed(&self) -> u64 {
        self.random_seed
            .unwrap_or_else(|| DurableRng::derive_execution_seed(&self.execution))
    }

    /// Returns workflow semantics selected by this snapshot's engine version.
    pub fn semantics(&self) -> Semantics {
        Semantics::for_version(self.engine_semantics)
    }

    /// Computes the retention safe point and any replay capabilities compaction would remove.
    pub fn safe_point(&self, policy: &RetentionPolicy, now: DateTime<Utc>) -> SafePoint {
        let blocked_by = if !self.status.is_terminal() {
            Some(if self.status == WorkflowStatus::Paused {
                CompactionBlocker::Suspended
            } else {
                CompactionBlocker::Running
            })
        } else if self
            .state
            .get("pending_outbox")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
            || self
                .state
                .get("outbox")
                .and_then(serde_json::Value::as_object)
                .is_some_and(|outbox| !outbox.is_empty())
        {
            Some(CompactionBlocker::PendingOutbox)
        } else if self
            .state
            .get("claims")
            .and_then(serde_json::Value::as_object)
            .is_some_and(|claims| !claims.is_empty())
        {
            Some(CompactionBlocker::ActiveClaim)
        } else if self
            .state
            .get("subscriptions")
            .and_then(|value| Subscriptions::deserialize(value).ok())
            .is_some_and(|subscriptions| subscriptions.active_count() > 0)
        {
            Some(CompactionBlocker::ActiveSubscription)
        } else {
            None
        };

        if blocked_by.is_some() {
            return SafePoint {
                compactable_below: 0,
                capabilities_lost: Vec::new(),
                blocked_by,
            };
        }

        let marks = self.retention.clone().unwrap_or_else(|| {
            self.finished_at
                .map(|finished_at| policy.marks_at(finished_at))
                .unwrap_or_default()
        });
        let expired = marks
            .journal_expires_at
            .is_some_and(|expires_at| expires_at <= now);
        let compactable_below = if expired {
            let timeline_sequences = self.timeline.len() as u64;
            timeline_sequences.min(self.revision.max(0) as u64)
        } else {
            0
        };
        let capabilities_lost = if compactable_below == 0 {
            Vec::new()
        } else {
            vec![LostCapability::Replay, LostCapability::RestartFromPrefix]
        };
        SafePoint {
            compactable_below,
            capabilities_lost,
            blocked_by: None,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RetentionMarks {
    pub result_expires_at: Option<DateTime<Utc>>,
    pub journal_expires_at: Option<DateTime<Utc>>,
    pub snapshots_expire_at: Option<DateTime<Utc>>,
    pub idempotency_expires_at: Option<DateTime<Utc>>,
    pub metadata_expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionHeader {
    pub schema_version: i32,
    #[serde(default = "default_engine_semantics")]
    pub engine_semantics: Version,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_protocol: Option<PinnedProtocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<ExecutionProgramRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub random_seed: Option<u64>,
    pub generation: i64,
    pub execution: ExecutionRef,
    #[serde(default)]
    pub target: InvocationTarget,
    pub definition: Arc<WorkflowDocument>,
    #[serde(default = "DefinitionHash::legacy_empty")]
    pub definition_hash: DefinitionHash,
    pub event: JsonMap,
    pub context: JsonMap,
    #[serde(default)]
    pub config: JsonMap,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extensions_state: BTreeMap<String, JsonMap>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extension_versions: BTreeMap<String, Version>,
    #[serde(default)]
    pub variables: JsonMap,
    #[serde(
        default,
        with = "crate::domain::state::kv::state_entries_serde",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub kv_state: BTreeMap<StateKey, StateEntry>,
    pub status: WorkflowStatus,
    pub revision: i64,
    pub pending_invocations: BTreeMap<String, String>,
    pub metadata: ExecutionContext,
    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub termination_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<RetentionMarks>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_results: Vec<HookResult>,
    #[serde(default)]
    pub control: ExecutionControl,
    #[serde(default)]
    pub pins: ExecutionPins,
}

impl ExecutionHeader {
    /// Pins the wire protocol if no protocol has been persisted yet.
    pub fn pin_protocol(&mut self, pin: PinnedProtocol) -> Result<(), ProtocolError> {
        if self.pinned_protocol.is_some() {
            return Err(ProtocolError::ResumeConflict);
        }
        self.pinned_protocol = Some(pin);
        Ok(())
    }

    /// Returns the persisted protocol or the current default for legacy snapshots.
    pub fn effective_protocol(&self) -> PinnedProtocol {
        self.pinned_protocol
            .clone()
            .unwrap_or_else(NegotiatedProtocol::current_pinned_protocol)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum NodeProvenance {
    #[serde(rename_all = "camelCase")]
    Reused {
        source: ExecutionRef,
        source_sequence: u64,
        output_fingerprint: String,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct NodeState {
    pub name: String,
    pub status: NodeStatus,
    pub output: Arc<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_output: Option<JsonMap>,
    pub error: String,
    pub attempts: i32,
    #[serde(default)]
    pub max_attempts: i32,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    #[serde(default, rename = "attemptHistory")]
    pub attempt_history: Vec<AttemptRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_deadline_at: Option<DateTime<Utc>>,
    #[serde(
        default,
        rename = "skipReason",
        skip_serializing_if = "Option::is_none"
    )]
    pub skip_reason: Option<SkipReason>,
    #[serde(
        default,
        rename = "repeatState",
        skip_serializing_if = "Option::is_none"
    )]
    pub repeat_state: Option<RepeatState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<NodeProvenance>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepeatState {
    pub iteration: u32,
    pub next_at: DateTime<Utc>,
    pub last_interval_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
/// Monotonic token that fences stale workflow node owners.
#[allow(missing_docs)]
pub struct FencingToken(pub u64);

impl FencingToken {
    /// Initial fencing value before a node has been claimed.
    pub const INITIAL: Self = Self(0);

    /// Returns the next fencing value, saturating at the integer limit.
    pub fn next(&self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
/// Lease held by a worker while executing one workflow node.
#[allow(missing_docs)]
pub struct NodeClaim {
    pub execution: ExecutionRef,
    pub node: String,
    pub invocation_id: String,
    pub generation: i64,
    pub owner_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_epoch: Option<u64>,
    pub fencing_token: FencingToken,
    pub expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct WaitState {
    pub subscriptions: Subscriptions,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SagaState {
    pub stack: SagaStack,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionControl {
    #[serde(default)]
    pub pause_requested: bool,
    #[serde(default)]
    pub pause_reason: String,
    #[serde(default)]
    pub cancellation_requested: bool,
    #[serde(default)]
    pub cancellation_reason: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub try_runs: BTreeMap<String, TryRunState>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub stream_runs: BTreeMap<String, StreamRunState>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionPins {
    #[serde(default)]
    pub protocol: Option<PinnedProtocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition: Option<ExecutionBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_provenance: Option<DefinitionProvenance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_profile: Option<RuntimeProfileBinding>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub packages: BTreeMap<String, PackagePin>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub operators: BTreeMap<String, OperatorPin>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub capabilities: BTreeMap<String, CapabilityPin>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub providers: BTreeMap<String, ProviderPin>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub assets: BTreeMap<String, AssetRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment: Option<RolloutDecision>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PackagePin {
    pub package_id: String,
    pub version: String,
    pub lane: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_triple: Option<String>,
    pub artifact_digest: String,
    pub descriptor_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executable_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<PinProvenance>,
}

impl PackagePin {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.package_id.trim().is_empty()
            || self.version.trim().is_empty()
            || self.lane.trim().is_empty()
            || !Self::is_sha256_digest(&self.artifact_digest)
            || !Self::is_sha256_digest(&self.descriptor_digest)
            || self
                .executable_digest
                .as_deref()
                .is_some_and(|digest| !Self::is_sha256_digest(digest))
            || self
                .permissions_hash
                .as_deref()
                .is_some_and(|digest| !Self::is_sha256_digest(digest))
            || self
                .target_triple
                .as_deref()
                .is_some_and(|target| target.trim().is_empty())
            || self
                .protocol
                .as_deref()
                .is_some_and(|protocol| protocol.trim().is_empty())
            || self.provenance.as_ref().is_some_and(|provenance| {
                provenance.registry_id.trim().is_empty()
                    || provenance.source_revision.trim().is_empty()
            })
        {
            return Err(CoreError::InvalidCommand {
                reason: "verified package pin metadata is invalid".into(),
            });
        }
        Ok(())
    }

    fn is_sha256_digest(value: &str) -> bool {
        let Some(hex_digest) = value.strip_prefix("sha256:") else {
            return false;
        };
        hex_digest.len() == 64
            && hex_digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinProvenance {
    pub registry_id: String,
    pub source_revision: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorPinOrigin {
    Native,
    Plugin,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperatorPinCompatibility {
    Equal,
    Compatible,
    Incompatible,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorPin {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package_id: Option<String>,
    pub descriptor_version: String,
    pub identity_digest: String,
    #[serde(default, skip_serializing_if = "JsonMap::is_empty")]
    pub config_schema: JsonMap,
    #[serde(default, skip_serializing_if = "JsonMap::is_empty")]
    pub output_schema: JsonMap,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub required_ports: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub required_assets: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub capabilities: BTreeSet<String>,
    pub lane: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<OperatorPinOrigin>,
}

impl OperatorPin {
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "Each argument maps to an independent field in the public pinned-operator contract."
    )]
    pub fn plugin(
        kind: impl Into<String>,
        package_id: impl Into<String>,
        descriptor_version: impl Into<String>,
        identity_digest: impl Into<String>,
        lane: impl Into<String>,
        config_schema: JsonMap,
        output_schema: JsonMap,
        required_ports: BTreeSet<String>,
        required_assets: BTreeSet<String>,
        capabilities: BTreeSet<String>,
    ) -> Self {
        Self {
            kind: kind.into(),
            package_id: Some(package_id.into()),
            descriptor_version: descriptor_version.into(),
            identity_digest: identity_digest.into(),
            config_schema,
            output_schema,
            required_ports,
            required_assets,
            capabilities,
            lane: lane.into(),
            origin: Some(OperatorPinOrigin::Plugin),
        }
    }

    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "Each argument maps to an independent field in the public pinned-operator contract."
    )]
    pub fn native(
        kind: impl Into<String>,
        descriptor_version: impl Into<String>,
        identity_digest: impl Into<String>,
        config_schema: JsonMap,
        output_schema: JsonMap,
        required_ports: BTreeSet<String>,
        required_assets: BTreeSet<String>,
        capabilities: BTreeSet<String>,
    ) -> Self {
        Self {
            kind: kind.into(),
            package_id: None,
            descriptor_version: descriptor_version.into(),
            identity_digest: identity_digest.into(),
            config_schema,
            output_schema,
            required_ports,
            required_assets,
            capabilities,
            lane: "native".into(),
            origin: Some(OperatorPinOrigin::Native),
        }
    }

    pub fn compare(&self, live: &Self, schemas_accept_pinned: bool) -> OperatorPinCompatibility {
        let execution_requirements_match = self.kind == live.kind
            && self.descriptor_version == live.descriptor_version
            && self.package_id == live.package_id
            && self.lane == live.lane
            && self.origin == live.origin
            && self.required_ports == live.required_ports
            && self.required_assets == live.required_assets
            && self.capabilities == live.capabilities;
        if !execution_requirements_match {
            return OperatorPinCompatibility::Incompatible;
        }
        if self.identity_digest == live.identity_digest
            && self.config_schema == live.config_schema
            && self.output_schema == live.output_schema
        {
            return OperatorPinCompatibility::Equal;
        }
        if (self.config_schema != live.config_schema || self.output_schema != live.output_schema)
            && schemas_accept_pinned
        {
            return OperatorPinCompatibility::Compatible;
        }
        OperatorPinCompatibility::Incompatible
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilityPin {
    pub capability_id: String,
    pub version: String,
    pub provider_id: String,
    pub policy_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPin {
    pub provider_id: String,
    pub version: String,
    pub config_digest: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TryStepStatus {
    #[default]
    Pending,
    Running,
    Completed,
    Failed,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TryStepState {
    #[serde(default)]
    pub status: TryStepStatus,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub attempts: u32,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TryCompensationState {
    pub for_index: usize,
    pub node: String,
    #[serde(default)]
    pub status: TryStepStatus,
    #[serde(default)]
    pub attempts: u32,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TryRunState {
    pub control_id: String,
    pub parent_node: String,
    #[serde(default)]
    pub parent_invocation_id: String,
    #[serde(default)]
    pub body_descriptors: Vec<Value>,
    #[serde(default)]
    pub compensation_descriptors: Vec<Value>,
    #[serde(default)]
    pub finally_descriptors: Vec<Value>,
    #[serde(default)]
    pub body: Vec<TryStepState>,
    #[serde(default)]
    pub completion_order: Vec<usize>,
    #[serde(default)]
    pub compensations: Vec<TryCompensationState>,
    #[serde(default)]
    pub finally: Vec<TryStepState>,
    #[serde(default)]
    pub original_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_error_index: Option<usize>,
    #[serde(default)]
    pub compensation_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compensation_error_index: Option<usize>,
    #[serde(default)]
    pub finally_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finally_error_index: Option<usize>,
    #[serde(default)]
    pub cancel_requested: bool,
    #[serde(default)]
    pub finished: bool,
}

impl TryRunState {
    /// Returns the ids of the body steps that completed, in completion order.
    pub fn completed_steps(&self) -> Value {
        self.completion_order
            .iter()
            .filter_map(|index| self.body_descriptors.get(*index)?.get("id").cloned())
            .collect()
    }

    /// Returns the output of the body step that completed last, or null.
    pub fn last_output(&self) -> Value {
        self.completion_order
            .last()
            .and_then(|index| self.body.get(*index)?.output.clone())
            .unwrap_or_default()
    }

    /// Adds what the finished steps left behind to the data that the next step reads.
    pub fn add_step_results(&self, snapshot: &mut ExecutionSnapshot) {
        let body = self.body_descriptors.iter().zip(&self.body);
        let finally = self.finally_descriptors.iter().zip(&self.finally);
        for (descriptor, step) in body.chain(finally) {
            let Some(id) = descriptor.get("id").and_then(Value::as_str) else {
                continue;
            };
            let status = match step.status {
                TryStepStatus::Completed => NodeExecutionState::Succeeded,
                TryStepStatus::Failed => NodeExecutionState::Failed,
                TryStepStatus::Pending | TryStepStatus::Running => continue,
            };
            snapshot.node_statuses.insert(id.to_owned(), status);
            if let Some(Value::Object(output)) = &step.output {
                snapshot.node_outputs.insert(id.to_owned(), output.clone());
            }
            if let Some(error) = &step.error {
                snapshot.node_errors.insert(
                    id.to_owned(),
                    serde_json::json!({
                        "code": ErrorCode::NodeFailed.as_str(),
                        "message": error,
                        "details": {},
                        "attempt": step.attempts,
                    }),
                );
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlFailure {
    pub node_id: String,
    pub failure: NodeFailure,
    pub attribution: ErrorAttribution,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RunInput {
    pub event: JsonMap,
    pub context: JsonMap,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptRecord {
    pub attempt: i32,
    pub status: AttemptStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_duration_ms: Option<f64>,
    #[serde(default)]
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<NodeFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_capture_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<NodeCacheRecord>,
    pub at: DateTime<Utc>,
}

impl AttemptRecord {
    /// Returns the stable code of the failure, or an empty string for an attempt without one.
    ///
    /// Telemetry carries this code because the error text can quote data of the execution.
    pub fn error_code(&self) -> &'static str {
        match &self.failure {
            Some(failure) => failure.code.as_str(),
            None if self.error.is_empty() => "",
            None => ErrorCode::NodeFailed.as_str(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeCacheResult {
    Hit,
    Miss,
    Bypass,
    Skipped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeCacheReason {
    Condition,
    LookupWhen,
    StoreWhen,
    Expiry,
    Secret,
    Oversize,
    Ttl,
    Error,
    OutputValidation,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeCacheRecord {
    pub result: NodeCacheResult,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<NodeCacheReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}

impl NodeCacheRecord {
    pub fn expression_value(&self) -> serde_json::Value {
        serde_json::json!({
            "hit": self.result == NodeCacheResult::Hit,
            "storedAtMs": self.stored_at_ms,
            "originExecutionId": self.origin_execution_id,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunResult {
    pub execution: ExecutionRef,
    pub status: WorkflowStatus,
    pub output: JsonMap,
    pub nodes: BTreeMap<String, NodeState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_results: Vec<HookResult>,
    pub timeline: Vec<TimelineEntry>,
}

impl Default for RunResult {
    fn default() -> Self {
        Self {
            execution: ExecutionRef::unassigned(),
            status: Default::default(),
            output: Default::default(),
            nodes: Default::default(),
            hook_results: Default::default(),
            timeline: Default::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Successful deterministic application-function result retained for replay.
pub struct ExpressionFunctionMemoEntry {
    /// Stable SHA-256 key of the function declaration and canonical arguments.
    pub call_key: String,
    /// Qualified application function name.
    pub name: String,
    /// Registered implementation version.
    pub version: String,
    /// JSON value returned by the function.
    pub result: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TimelineEntry {
    #[serde(default = "default_event_schema_version")]
    pub event_schema_version: i32,
    pub kind: EventKind,
    pub node_id: String,
    pub at: DateTime<Utc>,
    pub scheduling_batch_index: i32,
    pub terminal_status: String,
    pub error_message: String,
    pub matched_trigger_rule_index: i32,
    pub matched_trigger: CopyOnWrite<JsonMap>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pin_digests: BTreeMap<String, PinDigestChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<NodeFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<SuspensionCause>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attribution: Option<ErrorAttribution>,
    #[serde(
        default,
        rename = "skipReason",
        skip_serializing_if = "Option::is_none"
    )]
    pub skip_reason: Option<SkipReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<NodeProvenance>,
    /// Function results consumed while resolving this node start.
    #[serde(
        default,
        rename = "expressionFunctionResults",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub expression_function_results: Vec<ExpressionFunctionMemoEntry>,
}

impl Default for TimelineEntry {
    fn default() -> Self {
        Self {
            event_schema_version: default_event_schema_version(),
            kind: EventKind::default(),
            node_id: String::new(),
            at: DateTime::<Utc>::default(),
            scheduling_batch_index: 0,
            terminal_status: String::new(),
            error_message: String::new(),
            matched_trigger_rule_index: 0,
            matched_trigger: CopyOnWrite::default(),
            pin_digests: BTreeMap::new(),
            failure: None,
            cause: None,
            error: None,
            attribution: None,
            skip_reason: None,
            provenance: None,
            expression_function_results: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinDigestChange {
    pub old: String,
    pub new: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ErrorAttribution {
    pub id: String,
    pub activity: String,
    pub node_id: String,
    pub code: ErrorCode,
    pub phase: ErrorPhase,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_error_id: Option<String>,
}

impl ErrorAttribution {
    pub fn from_failure(
        seed: &str,
        activity: &str,
        node_id: &str,
        failure: &NodeFailure,
        parent_error_id: Option<String>,
    ) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"flektor-error-attribution-v1\0");
        for value in [seed, activity, node_id, failure.code.as_str()] {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        }
        Self {
            id: format!("err_{}", hex::encode(digest.finalize())),
            activity: activity.to_string(),
            node_id: node_id.to_string(),
            code: failure.code,
            phase: ErrorPhase::NodeRun,
            retryable: failure.code.is_retryable(),
            parent_error_id,
        }
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.id.trim().is_empty()
            || self.activity.trim().is_empty()
            || self.node_id.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "error attribution identity is incomplete".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RootCauseError {
    Invalid,
    MissingParent,
    Cycle,
    DuplicateId,
}

pub fn root_cause_chain<'a>(
    entries: &'a [TimelineEntry],
    leaf_id: &str,
) -> Result<Vec<&'a ErrorAttribution>, RootCauseError> {
    let mut index = CollectionsBTreeMap::new();
    for error in entries
        .iter()
        .filter_map(|entry| entry.attribution.as_ref())
    {
        if index.insert(error.id.as_str(), error).is_some() {
            return Err(RootCauseError::DuplicateId);
        }
        error.validate().map_err(|_| RootCauseError::Invalid)?;
    }
    let mut chain = Vec::new();
    let mut current = Some(leaf_id);
    let mut visited = CollectionsBTreeSet::new();
    while let Some(id) = current {
        if !visited.insert(id) {
            return Err(RootCauseError::Cycle);
        }
        let error = index
            .get(id)
            .copied()
            .ok_or(RootCauseError::MissingParent)?;
        chain.push(error);
        current = error.parent_error_id.as_deref();
    }
    chain.reverse();
    Ok(chain)
}

fn default_event_schema_version() -> i32 {
    EVENT_SCHEMA_VERSION
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
/// Safe, structured error details persisted with an execution timeline event.
#[allow(missing_docs)]
pub struct ErrorEvent {
    pub code: ErrorCode,
    pub phase: ErrorPhase,
    pub message: String,
    pub attempt: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub behavior: Option<FailureBehavior>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "JsonMap::is_empty")]
    pub details: JsonMap,
}

impl ErrorEvent {
    /// Converts a node failure to the persisted timeline error representation.
    pub fn from_failure(failure: &NodeFailure, attempt: i32) -> Self {
        Self {
            code: failure.code,
            phase: ErrorPhase::NodeRun,
            message: failure.message.clone(),
            attempt,
            behavior: Some(failure.behavior.clone()),
            next_attempt_at: None,
            details: failure.details.clone(),
        }
    }
}

impl ExecutionView {
    fn digest_bytes(bytes: &[u8]) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: subset check guarantees a missing capability."
    )]
    /// Selects a protocol that can resume the execution under the supplied compatibility policy.
    pub fn validate_protocol_resume(
        pinned: &PinnedProtocol,
        policy: &ResumePolicy,
        available_range: VersionRange,
        available_capabilities: &BTreeSet<ProtocolCapability>,
        used_capabilities: &BTreeSet<ProtocolCapability>,
    ) -> Result<PinnedProtocol, ProtocolError> {
        match policy {
            ResumePolicy::KeepPinned => {
                if !available_range.contains(pinned.version) {
                    return Err(ProtocolError::ProtocolRetired {
                        version: pinned.version,
                        min_inflight: MIN_INFLIGHT,
                    });
                }
                if let Some(capability) = used_capabilities
                    .iter()
                    .find(|capability| !available_capabilities.contains(capability))
                {
                    return Err(ProtocolError::CapabilityLost {
                        capability: *capability,
                    });
                }
                Ok(pinned.clone())
            }
            ResumePolicy::LatestCompatible => {
                let selected = NegotiatedProtocol::pick(available_range, available_range)?;
                let capabilities = pinned
                    .capabilities
                    .intersection(available_capabilities)
                    .copied()
                    .collect();
                if !used_capabilities.is_subset(&capabilities) {
                    let capability = used_capabilities
                        .difference(&capabilities)
                        .next()
                        .copied()
                        .expect("subset check guarantees a missing capability");
                    return Err(ProtocolError::CapabilityLost { capability });
                }
                Ok(PinnedProtocol {
                    version: selected,
                    capabilities,
                    engine_semantics: pinned.engine_semantics.clone(),
                })
            }
            ResumePolicy::Exact { version } => {
                if !available_range.contains(*version) {
                    return Err(ProtocolError::IncompatibleProtocol {
                        client: VersionRange::new(*version, *version),
                        server: available_range,
                    });
                }
                let capabilities = pinned
                    .capabilities
                    .intersection(available_capabilities)
                    .copied()
                    .collect();
                if !used_capabilities.is_subset(&capabilities) {
                    let capability = used_capabilities
                        .difference(&capabilities)
                        .next()
                        .copied()
                        .expect("subset check guarantees a missing capability");
                    return Err(ProtocolError::CapabilityLost { capability });
                }
                Ok(PinnedProtocol {
                    version: *version,
                    capabilities,
                    engine_semantics: pinned.engine_semantics.clone(),
                })
            }
        }
    }

    /// Validates protocol resumption for the execution's current status and semantics.
    pub fn validate_protocol_resume_for_status(
        status: WorkflowStatus,
        pinned: &PinnedProtocol,
        policy: &ResumePolicy,
        available_range: VersionRange,
        available_capabilities: &BTreeSet<ProtocolCapability>,
        used_capabilities: &BTreeSet<ProtocolCapability>,
        available_engine_semantics: Option<&str>,
    ) -> Result<PinnedProtocol, ProtocolError> {
        if status != WorkflowStatus::Paused {
            return Err(ProtocolError::ResumeConflict);
        }
        if let (Some(pinned_semantics), Some(available_semantics)) = (
            pinned.engine_semantics.as_deref(),
            available_engine_semantics,
        ) && pinned_semantics != available_semantics
        {
            return Err(ProtocolError::SemanticsIncompatible);
        }
        ExecutionView::validate_protocol_resume(
            pinned,
            policy,
            available_range,
            available_capabilities,
            used_capabilities,
        )
    }

    /// Derives the stable invocation identifier for a node generation.
    pub fn invocation_id(execution_id: &str, generation: i64, node_id: &str) -> String {
        format!("{execution_id}:{generation}:{node_id}")
    }

    /// Derives a stable transition identifier from its execution and transition details.
    pub fn transition_id(
        execution_id: &str,
        generation: i64,
        invocation_id: &str,
        transition_kind: &str,
    ) -> String {
        let mut digest = Sha256::new();
        digest.update(execution_id.as_bytes());
        digest.update([0]);
        digest.update(generation.to_string().as_bytes());
        digest.update([0]);
        digest.update(invocation_id.as_bytes());
        digest.update([0]);
        digest.update(transition_kind.as_bytes());
        format!("tr_{}", hex::encode(digest.finalize()))
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
mod tests;
