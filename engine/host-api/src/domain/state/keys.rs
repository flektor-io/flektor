use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

use crate::domain::context::NodeId;
use crate::domain::error::CoreError;
use crate::domain::node::{ExtensionStatePatches, Subscriptions};
use crate::domain::state::{ExecutionView, NodeClaim, NodeState, PendingGate, Promises, SagaStack};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{NodeStatus, WorkflowStatus};

pub const STATE_STATUSES: &str = "statuses";
pub const STATE_OUTPUTS: &str = "outputs";
pub const STATE_CLAIMS: &str = "claims";
pub const STATE_SAGA: &str = "saga";
pub const STATE_SUBSCRIPTIONS: &str = "subscriptions";
pub const STATE_PROMISES: &str = "promises";
pub const STATE_EXTENSIONS: &str = "extensions";
pub const STATE_LIFECYCLE_TERMINAL_STATUS: &str = "lifecycle_terminal_status";
pub const STATE_LIFECYCLE_TERMINAL_ERROR: &str = "lifecycle_terminal_error";
pub const STATE_LIFECYCLE_OUTCOME_STATUS: &str = "lifecycle_outcome_status";
pub const STATE_LIFECYCLE_FAILED_NODE: &str = "lifecycle_failed_node";
pub const STATE_BUDGET_CANCELLED_AT: &str = "budget_cancelled_at";
pub const STATE_ARTIFACT_PROVENANCE: &str = "artifact_provenance";
pub const STATE_PENDING_GATE: &str = "pending_gate";
pub const STATE_PENDING_GATE_COMMANDS: &str = "pending_gate_commands";
pub const STATE_HISTORY_LIMIT_WARNING: &str = "history_limit_warning";

/// Typed view of engine-owned values stored in an execution state's JSON object.
///
/// Unknown keys and legacy values that do not match their current type remain in
/// `additional`, so reading and serializing older snapshots preserves their data.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "snake_case")]
#[allow(missing_docs)]
pub struct ExecutionStateFields {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outputs: Option<BTreeMap<String, JsonMap>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claims: Option<BTreeMap<String, NodeClaim>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saga: Option<SagaStack>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscriptions: Option<Subscriptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promises: Option<Promises>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<BTreeMap<String, JsonMap>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_terminal_status: Option<WorkflowStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_terminal_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_outcome_status: Option<WorkflowStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_failed_node: Option<NodeId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_cancelled_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_provenance: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_gate: Option<PendingGate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_gate_commands: Option<BTreeMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_limit_warning: Option<bool>,
    #[serde(flatten)]
    pub additional: JsonMap,
}

impl ExecutionStateFields {
    /// Decodes current engine-owned fields while preserving unknown and malformed legacy values.
    pub fn from_json_map(mut state: JsonMap) -> Self {
        Self {
            outputs: take_state_field(&mut state, STATE_OUTPUTS),
            claims: take_state_field(&mut state, STATE_CLAIMS),
            saga: take_state_field(&mut state, STATE_SAGA),
            subscriptions: take_state_field(&mut state, STATE_SUBSCRIPTIONS),
            promises: take_state_field(&mut state, STATE_PROMISES),
            extensions: take_state_field(&mut state, STATE_EXTENSIONS),
            lifecycle_terminal_status: take_state_field(
                &mut state,
                STATE_LIFECYCLE_TERMINAL_STATUS,
            ),
            lifecycle_terminal_error: take_state_field(&mut state, STATE_LIFECYCLE_TERMINAL_ERROR),
            lifecycle_outcome_status: take_state_field(&mut state, STATE_LIFECYCLE_OUTCOME_STATUS),
            lifecycle_failed_node: take_state_field(&mut state, STATE_LIFECYCLE_FAILED_NODE),
            budget_cancelled_at: take_state_field(&mut state, STATE_BUDGET_CANCELLED_AT),
            artifact_provenance: take_state_field(&mut state, STATE_ARTIFACT_PROVENANCE),
            pending_gate: take_state_field(&mut state, STATE_PENDING_GATE),
            pending_gate_commands: take_state_field(&mut state, STATE_PENDING_GATE_COMMANDS),
            history_limit_warning: take_state_field(&mut state, STATE_HISTORY_LIMIT_WARNING),
            additional: state,
        }
    }

    /// Serializes the typed fields back to the same flat JSON object shape.
    pub fn to_json_map(&self) -> Result<JsonMap, serde_json::Error> {
        let value = serde_json::to_value(self)?;
        serde_json::from_value(value)
    }
}

impl<'de> Deserialize<'de> for ExecutionStateFields {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Self::from_json_map(JsonMap::deserialize(deserializer)?))
    }
}

fn take_state_field<T: DeserializeOwned>(state: &mut JsonMap, key: &str) -> Option<T> {
    let value = state.remove(key)?;
    if value.is_null() {
        state.insert(key.to_owned(), value);
        return None;
    }
    match serde_json::from_value(value.clone()) {
        Ok(value) => Some(value),
        Err(_) => {
            state.insert(key.to_owned(), value);
            None
        }
    }
}

/// Reads and writes the engine-owned values of a durable state map.
///
/// A missing or malformed value reads as its default, so older snapshots stay readable.
pub trait StateMapExt {
    /// Returns the recorded saga compensations.
    fn saga_stack(&self) -> SagaStack;
    /// Returns the event subscriptions.
    fn subscriptions(&self) -> Subscriptions;
    /// Returns the durable promises.
    fn promises(&self) -> Promises;
    /// Returns the open gate, if any.
    fn pending_gate(&self) -> Option<PendingGate>;
    /// Stores the open gate, or removes it.
    fn set_pending_gate(&mut self, gate: Option<&PendingGate>);
    /// Returns the state object of each extension.
    fn extensions_state(&self) -> BTreeMap<String, JsonMap>;
    /// Stores the state object of each extension, or removes the key when there is none.
    fn set_extensions_state(&mut self, extensions: &BTreeMap<String, JsonMap>);
    /// Returns a copy with these node statuses and every collection the engine expects.
    #[must_use]
    fn with_statuses(&self, statuses: &HashMap<String, NodeStatus>) -> JsonMap;
}

/// Reads projections of an execution's node states.
pub trait NodeStatesExt {
    /// Returns the status of every node.
    fn status_map(&self) -> HashMap<String, NodeStatus>;
}

impl NodeStatesExt for BTreeMap<String, NodeState> {
    fn status_map(&self) -> HashMap<String, NodeStatus> {
        self.iter()
            .map(|(name, node)| (name.clone(), node.status))
            .collect()
    }
}

/// Decodes one engine-owned value and treats a missing or malformed one as absent.
trait StateValue {
    fn typed<T: DeserializeOwned>(&self, key: &str) -> Option<T>;
}

impl StateValue for JsonMap {
    fn typed<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.get(key).and_then(|value| T::deserialize(value).ok())
    }
}

impl StateMapExt for JsonMap {
    fn saga_stack(&self) -> SagaStack {
        self.typed(STATE_SAGA).unwrap_or_default()
    }

    fn subscriptions(&self) -> Subscriptions {
        self.typed(STATE_SUBSCRIPTIONS).unwrap_or_default()
    }

    fn promises(&self) -> Promises {
        self.typed(STATE_PROMISES).unwrap_or_default()
    }

    fn pending_gate(&self) -> Option<PendingGate> {
        self.typed(STATE_PENDING_GATE)
    }

    fn set_pending_gate(&mut self, gate: Option<&PendingGate>) {
        match gate {
            Some(gate) => {
                if let Ok(value) = serde_json::to_value(gate) {
                    self.insert(STATE_PENDING_GATE.into(), value);
                }
            }
            None => {
                self.remove(STATE_PENDING_GATE);
            }
        }
    }

    fn extensions_state(&self) -> BTreeMap<String, JsonMap> {
        self.get(STATE_EXTENSIONS)
            .and_then(Value::as_object)
            .map(|extensions| {
                extensions
                    .iter()
                    .filter_map(|(extension_id, value)| {
                        value
                            .as_object()
                            .cloned()
                            .map(|state| (extension_id.clone(), state))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn set_extensions_state(&mut self, extensions: &BTreeMap<String, JsonMap>) {
        if extensions.is_empty() {
            self.remove(STATE_EXTENSIONS);
        } else {
            let value = extensions
                .iter()
                .map(|(id, value)| (id.clone(), Value::Object(value.clone())))
                .collect();
            self.insert(STATE_EXTENSIONS.into(), Value::Object(value));
        }
    }

    fn with_statuses(&self, statuses: &HashMap<String, NodeStatus>) -> JsonMap {
        let mut result = self.clone();
        let status_values = statuses
            .iter()
            .map(|(name, status)| (name.clone(), Value::String(status.to_string())))
            .collect();
        result.insert(STATE_STATUSES.into(), Value::Object(status_values));

        result.remove(STATE_OUTPUTS);
        result
            .entry(STATE_CLAIMS)
            .or_insert_with(|| Value::Object(JsonMap::new()));
        result
            .entry(STATE_SAGA)
            .or_insert_with(|| Value::Array(Vec::new()));
        result
            .entry(STATE_SUBSCRIPTIONS)
            .or_insert_with(|| Value::Array(Vec::new()));
        result
            .entry(STATE_PROMISES)
            .or_insert_with(|| Value::Array(Vec::new()));
        result
    }
}

impl ExecutionView {
    /// Validates every patch, then applies them to the extension states and journals.
    pub fn apply_extension_state_patches(
        &mut self,
        patches: &ExtensionStatePatches,
    ) -> Result<(), CoreError> {
        for (extension_id, patch) in patches {
            if extension_id.trim().is_empty() {
                return Err(CoreError::Message {
                    message: "extension state patch requires an extension id".into(),
                });
            }
            patch.validate().map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
            if let Some(journal_patch) = patch.workflow_journal.as_ref() {
                self.workflow_extension_state
                    .get(extension_id)
                    .cloned()
                    .unwrap_or_default()
                    .validate_patch(journal_patch)
                    .map_err(|message| CoreError::InvalidCommand {
                        reason: message.into(),
                    })?;
            }
        }
        for (extension_id, patch) in patches {
            let state = self
                .extensions_state
                .entry(extension_id.clone())
                .or_default();
            patch
                .apply_validated(state)
                .map_err(|error| CoreError::Message {
                    message: error.to_string(),
                })?;
            if let Some(journal_patch) = patch.workflow_journal.as_ref() {
                let journal = self
                    .workflow_extension_state
                    .entry(extension_id.clone())
                    .or_default();
                journal.apply_patch(journal_patch);
                self.workflow_extension_journal_changes
                    .entry(extension_id.clone())
                    .or_default()
                    .merge(journal_patch);
            }
        }
        self.extensions_state.retain(|_, state| !state.is_empty());
        self.state.set_extensions_state(&self.extensions_state);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{ExecutionContext, ExecutionRef, NodeId};
    use crate::domain::extension::{
        AppendOnlyHistory, Command, CommandMessage, WorkflowExtensionJournal,
        WorkflowExtensionJournalPatch,
    };
    use crate::domain::node::PromiseRef;
    use crate::domain::node::{
        EventSubscription, ExtensionStatePatch, SubscriptionKind, SubscriptionState,
    };
    use crate::domain::state::{
        BTreeMap, CoreError, ExecutionStateFields, ExecutionView, HashMap, JsonMap, NodeState,
        NodeStatesExt, NodeStatus, PendingGate, Promises, STATE_BUDGET_CANCELLED_AT, STATE_CLAIMS,
        STATE_EXTENSIONS, STATE_LIFECYCLE_FAILED_NODE, STATE_LIFECYCLE_OUTCOME_STATUS,
        STATE_LIFECYCLE_TERMINAL_ERROR, STATE_LIFECYCLE_TERMINAL_STATUS, STATE_OUTPUTS,
        STATE_PENDING_GATE, STATE_PROMISES, STATE_SAGA, STATE_STATUSES, STATE_SUBSCRIPTIONS,
        SagaStack, StateMapExt, Subscriptions, Value,
    };
    use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, PendingGateScope, PromiseToken,
    };
    use crate::domain::workflow::WorkflowStatus;
    use chrono::{TimeZone, Utc};
    use proptest::prelude::*;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    fn stored(key: &str, value: &Value) -> JsonMap {
        JsonMap::from_iter([(key.to_owned(), value.clone())])
    }

    fn view() -> ExecutionView {
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "execution": {"executionId": "exec-1", "runId": "run-0"},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
                .expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default())
                .expect("execution metadata"),
            "state": {},
            "status": "running",
            "revision": 0,
            "pending_invocations": {}
        }))
        .expect("execution view")
    }

    #[test]
    fn typed_state_fields_round_trip_owned_keys_and_preserve_other_keys() {
        // Arrange
        let at = Utc.timestamp_opt(0, 0).single().expect("timestamp");
        let gate = PendingGate::held(
            "gate-1",
            ExecutionRef::new("exec-1", "run-0").expect("execution"),
            PendingGateScope::new("project", "prod"),
            "approval",
            1,
            at,
        )
        .expect("pending gate");
        let mut state: JsonMap = serde_json::from_value(serde_json::json!({
            "outputs": {"node": {"value": 1}},
            "claims": {},
            "saga": [],
            "subscriptions": [],
            "promises": [],
            "extensions": {"acme.batch": {"cursor": 1}},
            "lifecycle_terminal_status": "succeeded",
            "lifecycle_terminal_error": "failed detail",
            "lifecycle_outcome_status": "failed",
            "lifecycle_failed_node": "mapping",
            "budget_cancelled_at": "2026-12-04T12:00:00Z",
            "artifact_provenance": [{"digest": "sha256:abc"}],
            "pending_gate_commands": {"idem-1": {"kind": "release"}},
            "history_limit_warning": true,
            "statuses": {"node": "succeeded"},
            "future_key": {"value": true}
        }))
        .expect("state map");
        state.insert(
            STATE_PENDING_GATE.into(),
            serde_json::to_value(gate).expect("pending gate value"),
        );
        let expected = state.clone();

        // Act
        let fields = ExecutionStateFields::from_json_map(state.clone());
        let encoded = fields.to_json_map().expect("typed state map");

        // Assert
        assert!(fields.outputs.is_some());
        assert!(fields.claims.is_some());
        assert!(fields.saga.is_some());
        assert!(fields.subscriptions.is_some());
        assert!(fields.promises.is_some());
        assert!(fields.extensions.is_some());
        assert_eq!(
            fields.lifecycle_terminal_status,
            Some(WorkflowStatus::Succeeded)
        );
        assert_eq!(
            fields.lifecycle_terminal_error.as_deref(),
            Some("failed detail")
        );
        assert_eq!(
            fields.lifecycle_outcome_status,
            Some(WorkflowStatus::Failed)
        );
        assert_eq!(
            fields.lifecycle_failed_node.as_ref().map(NodeId::as_str),
            Some("mapping")
        );
        assert_eq!(
            fields.budget_cancelled_at.as_deref(),
            Some("2026-12-04T12:00:00Z")
        );
        assert!(fields.artifact_provenance.is_some());
        assert!(fields.pending_gate.is_some());
        assert!(fields.pending_gate_commands.is_some());
        assert_eq!(fields.history_limit_warning, Some(true));
        assert!(fields.additional.contains_key(STATE_STATUSES));
        assert!(fields.additional.contains_key("future_key"));
        assert_eq!(encoded, expected);
    }

    #[test]
    fn malformed_legacy_state_fields_remain_in_the_additional_map() {
        // Arrange
        let state: JsonMap = serde_json::from_value(serde_json::json!({
            "claims": "old shape",
            "saga": {"not": "an array"},
            "budget_cancelled_at": null,
            "history_limit_warning": "true"
        }))
        .expect("legacy state");

        // Act
        let fields = ExecutionStateFields::from_json_map(state.clone());
        let encoded = fields.to_json_map().expect("typed legacy state");

        // Assert
        assert!(fields.claims.is_none());
        assert!(fields.saga.is_none());
        assert_eq!(encoded, state);
    }

    #[test]
    fn every_state_reader_falls_back_to_its_default_shape() {
        // Arrange
        let missing = JsonMap::new();
        let malformed = serde_json::json!("not-a-list");

        // Act
        let saga = missing.saga_stack();
        let subscriptions = stored(STATE_SUBSCRIPTIONS, &malformed).subscriptions();
        let promises = missing.promises();
        let extensions = missing.extensions_state();

        // Assert
        assert_eq!(saga, SagaStack::default());
        assert_eq!(subscriptions, Subscriptions::default());
        assert!(promises.is_empty());
        assert!(extensions.is_empty());
    }

    #[test]
    fn the_state_readers_decode_a_well_formed_value() {
        // Arrange
        let saga = serde_json::json!([]);
        let subscriptions = serde_json::json!([]);
        let promises = serde_json::json!([]);

        // Act
        let decoded_saga = stored(STATE_SAGA, &saga).saga_stack();
        let decoded_subscriptions = stored(STATE_SUBSCRIPTIONS, &subscriptions).subscriptions();
        let decoded_promises = stored(STATE_PROMISES, &promises).promises();

        // Assert
        assert_eq!(decoded_saga, SagaStack::default());
        assert!(decoded_subscriptions.is_empty());
        assert!(decoded_promises.is_empty());
    }

    #[test]
    fn mutant_killer_state_readers_return_the_entries_they_decode() {
        // Arrange
        let at = Utc.timestamp_opt(0, 0).single().expect("timestamp");
        let execution = ExecutionRef::new("exec", "run").expect("execution");
        let mut saga = SagaStack::default();
        saga.push("pay".into(), "refund".into(), at);
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(EventSubscription {
            node: "wait".into(),
            invocation_id: "invocation".into(),
            kind: SubscriptionKind::event_any("ready"),
            registered_at: at,
            expires_at: None,
            state: SubscriptionState::default(),
            registration: Value::Null,
            requested_wake: None,
        });
        let mut promises = Promises::default();
        promises
            .create(
                PromiseRef::new(execution, "approval").expect("promise"),
                &PromiseToken::generate(),
                at,
                None,
                4,
            )
            .expect("promise is created");
        let raw_saga = serde_json::to_value(&saga).expect("saga JSON");
        let raw_subscriptions = serde_json::to_value(&subscriptions).expect("subscriptions JSON");
        let raw_promises = serde_json::to_value(&promises).expect("promises JSON");

        // Act
        let decoded_saga = stored(STATE_SAGA, &raw_saga).saga_stack();
        let decoded_subscriptions = stored(STATE_SUBSCRIPTIONS, &raw_subscriptions).subscriptions();
        let decoded_promises = stored(STATE_PROMISES, &raw_promises).promises();

        // Assert
        assert_eq!(decoded_saga, saga);
        assert_eq!(decoded_subscriptions, subscriptions);
        assert_eq!(decoded_promises.len(), 1);
    }

    #[test]
    fn mutant_killer_pending_gate_is_written_read_and_removed() {
        // Arrange
        let at = Utc.timestamp_opt(0, 0).single().expect("timestamp");
        let gate = PendingGate::held(
            "gate",
            ExecutionRef::new("exec", "run").expect("execution"),
            PendingGateScope::new("ns", "env"),
            "hold",
            1,
            at,
        )
        .expect("held gate");
        let mut state = JsonMap::new();

        // Act
        state.set_pending_gate(Some(&gate));
        let stored = state.get(STATE_PENDING_GATE).cloned();
        let read_back = state.pending_gate();
        state.set_pending_gate(None);

        // Assert
        assert!(stored.is_some());
        assert_eq!(read_back, Some(gate));
        assert!(!state.contains_key(STATE_PENDING_GATE));
    }

    #[test]
    fn extension_state_keeps_only_the_object_valued_entries() {
        // Arrange
        let raw = serde_json::json!({"kept": {"a": 1}, "dropped": 3});

        // Act
        let extensions = stored(STATE_EXTENSIONS, &raw).extensions_state();

        // Assert
        assert_eq!(extensions.len(), 1);
        assert!(extensions.contains_key("kept"));
    }

    #[test]
    fn writing_extension_state_removes_the_key_when_there_is_nothing_to_keep() {
        // Arrange
        let mut state =
            JsonMap::from_iter([(STATE_EXTENSIONS.to_string(), serde_json::json!({"a": {}}))]);

        // Act
        state.set_extensions_state(&BTreeMap::new());

        // Assert
        assert!(!state.contains_key(STATE_EXTENSIONS));
    }

    #[test]
    fn writing_extension_state_stores_every_extension() {
        // Arrange
        let mut state = JsonMap::new();
        let extensions = BTreeMap::from([(
            "ext".to_string(),
            JsonMap::from_iter([("a".to_string(), serde_json::json!(1))]),
        )]);

        // Act
        state.set_extensions_state(&extensions);

        // Assert
        assert_eq!(
            state.get(STATE_EXTENSIONS),
            Some(&serde_json::json!({"ext": {"a": 1}}))
        );
    }

    #[test]
    fn applying_an_extension_patch_requires_an_extension_id() {
        // Arrange
        let mut view = view();
        let patches = BTreeMap::from([("  ".to_string(), ExtensionStatePatch::default())]);

        // Act
        let result = view.apply_extension_state_patches(&patches);

        // Assert
        assert!(matches!(result, Err(CoreError::Message { .. })));
    }

    #[test]
    fn an_invalid_extension_patch_is_reported() {
        // Arrange
        let mut view = view();
        let patches = BTreeMap::from([(
            "ext".to_string(),
            ExtensionStatePatch {
                set: JsonMap::new(),
                unset: vec!["  ".to_string()],
                workflow_journal: None,
            },
        )]);

        // Act
        let result = view.apply_extension_state_patches(&patches);

        // Assert
        assert!(matches!(result, Err(CoreError::Message { .. })));
    }

    #[test]
    fn an_extension_patch_that_empties_its_state_drops_the_extension() {
        // Arrange
        let mut view = view();
        view.extensions_state.insert(
            "ext".to_string(),
            JsonMap::from_iter([("a".to_string(), serde_json::json!(1))]),
        );
        let patches = BTreeMap::from([(
            "ext".to_string(),
            ExtensionStatePatch {
                set: JsonMap::new(),
                unset: vec!["a".to_string()],
                workflow_journal: None,
            },
        )]);

        // Act
        view.apply_extension_state_patches(&patches)
            .expect("applies");

        // Assert
        assert!(view.extensions_state.is_empty());
        assert!(!view.state.contains_key(STATE_EXTENSIONS));
    }

    #[test]
    fn workflow_journal_patches_append_to_typed_history_and_record_a_delta() {
        let mut view = view();
        let first_command = Command::End;
        let next_command = Command::End;
        view.workflow_extension_state.insert(
            "owner".into(),
            WorkflowExtensionJournal {
                commands: AppendOnlyHistory::from_vec(vec![CommandMessage {
                    index: 0,
                    fingerprint: first_command.fingerprint(),
                    command: first_command,
                }]),
                ..WorkflowExtensionJournal::default()
            },
        );
        let patch = WorkflowExtensionJournalPatch {
            commands_append: Arc::new(vec![CommandMessage {
                index: 1,
                fingerprint: next_command.fingerprint(),
                command: next_command,
            }]),
            opaque_state: Arc::new(b"opaque".to_vec()),
            observed_cursor: 1,
            ..WorkflowExtensionJournalPatch::default()
        };
        let patches = BTreeMap::from([(
            "owner".into(),
            ExtensionStatePatch {
                workflow_journal: Some(patch),
                ..ExtensionStatePatch::default()
            },
        )]);

        view.apply_extension_state_patches(&patches)
            .expect("typed workflow journal patch applies");

        let journal = &view.workflow_extension_state["owner"];
        assert_eq!(journal.commands.len(), 2);
        assert_eq!(
            journal
                .commands
                .iter()
                .nth(1)
                .expect("second command")
                .index,
            1
        );
        assert_eq!(journal.opaque_state.as_slice(), b"opaque");
        assert_eq!(journal.observed_cursor, 1);
        assert_eq!(
            view.workflow_extension_journal_changes["owner"]
                .commands_append
                .len(),
            1
        );
        assert!(!view.extensions_state.contains_key("owner"));
    }

    #[test]
    fn typed_node_statuses_are_the_status_map_source() {
        // Arrange
        let nodes = BTreeMap::from([
            (
                "a".to_string(),
                NodeState {
                    name: "a".into(),
                    status: NodeStatus::Succeeded,
                    ..NodeState::default()
                },
            ),
            (
                "b".to_string(),
                NodeState {
                    name: "b".into(),
                    status: NodeStatus::Running,
                    ..NodeState::default()
                },
            ),
        ]);

        // Act
        let statuses = nodes.status_map();

        // Assert
        assert_eq!(statuses.get("a"), Some(&NodeStatus::Succeeded));
        assert_eq!(statuses.get("b"), Some(&NodeStatus::Running));
    }

    #[test]
    fn snapshot_serialization_derives_statuses_and_rejects_unknown_typed_statuses() {
        // Arrange
        let mut snapshot = view();
        snapshot.nodes_mut().insert(
            "start".into(),
            NodeState {
                name: "start".into(),
                status: NodeStatus::Succeeded,
                ..NodeState::default()
            },
        );
        snapshot.state.insert(
            STATE_STATUSES.into(),
            serde_json::json!({"start": "pending", "stale": "running"}),
        );

        // Act
        let mut encoded = serde_json::to_value(&snapshot).expect("snapshot serializes");
        let statuses = encoded
            .get("state")
            .and_then(|state| state.get(STATE_STATUSES))
            .cloned();
        encoded["nodes"]["start"]["status"] = serde_json::json!("unknown");
        let decoded = serde_json::from_value::<ExecutionView>(encoded);

        // Assert
        assert_eq!(statuses, Some(serde_json::json!({"start": "succeeded"})));
        assert!(
            decoded.is_err(),
            "unknown typed node status must fail decoding"
        );
    }

    proptest! {
        #[test]
        fn arbitrary_unknown_typed_node_statuses_fail_snapshot_decoding(
            status in any::<String>().prop_filter("status is not a known node status", |value| {
                value.parse::<NodeStatus>().is_err()
            })
        ) {
            let mut snapshot = view();
            snapshot.nodes_mut().insert(
                "node".into(),
                NodeState {
                    name: "node".into(),
                    ..NodeState::default()
                },
            );
            let mut encoded = serde_json::to_value(snapshot).expect("snapshot serializes");
            encoded["nodes"]["node"]["status"] = Value::String(status);

            prop_assert!(serde_json::from_value::<ExecutionView>(encoded).is_err());
        }
    }

    #[test]
    fn the_state_map_seeds_every_engine_key() {
        // Arrange
        let statuses = HashMap::from([("start".to_string(), NodeStatus::Running)]);
        // Act
        let state = JsonMap::new().with_statuses(&statuses);

        // Assert
        assert_eq!(
            state.get(STATE_STATUSES),
            Some(&serde_json::json!({"start": "running"}))
        );
        assert_eq!(state.get(STATE_CLAIMS), Some(&serde_json::json!({})));
        assert_eq!(state.get(STATE_SAGA), Some(&serde_json::json!([])));
        assert_eq!(state.get(STATE_SUBSCRIPTIONS), Some(&serde_json::json!([])));
        assert_eq!(state.get(STATE_PROMISES), Some(&serde_json::json!([])));
        assert!(!state.contains_key(STATE_OUTPUTS));
    }

    #[test]
    fn rebuilding_the_state_map_preserves_the_keys_that_were_already_there() {
        // Arrange
        let previous = JsonMap::from_iter([
            ("custom".to_string(), serde_json::json!(1)),
            (STATE_OUTPUTS.to_string(), serde_json::json!({"a": 1})),
            (STATE_CLAIMS.to_string(), serde_json::json!({"claim": 1})),
        ]);
        let statuses = HashMap::new();

        // Act
        let state = previous.with_statuses(&statuses);

        // Assert
        assert_eq!(state.get("custom"), Some(&serde_json::json!(1)));
        assert_eq!(
            state.get(STATE_CLAIMS),
            Some(&serde_json::json!({"claim": 1}))
        );
        assert!(!state.contains_key(STATE_OUTPUTS));
    }

    #[test]
    fn cloning_a_snapshot_produces_an_equal_view() {
        // Arrange
        let view = view();

        // Act
        let cloned = view.clone();

        // Assert
        assert_eq!(cloned.execution, view.execution);
        assert_eq!(cloned.revision, view.revision);
    }

    #[test]
    fn every_state_key_constant_is_distinct() {
        // Arrange
        let keys = [
            STATE_STATUSES,
            STATE_OUTPUTS,
            STATE_CLAIMS,
            STATE_SAGA,
            STATE_SUBSCRIPTIONS,
            STATE_PROMISES,
            STATE_EXTENSIONS,
            STATE_LIFECYCLE_TERMINAL_STATUS,
            STATE_LIFECYCLE_TERMINAL_ERROR,
            STATE_LIFECYCLE_OUTCOME_STATUS,
            STATE_LIFECYCLE_FAILED_NODE,
            STATE_BUDGET_CANCELLED_AT,
        ];

        // Act
        let unique: BTreeSet<&str> = keys.iter().copied().collect();

        // Assert
        assert_eq!(unique.len(), keys.len());
    }

    #[test]
    fn equivalent_to_a_json_round_trip() {
        // Arrange
        let view: ExecutionView = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "execution": {"executionId": "execution-1", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "event_schema": {"type": "object"}, "entry": ["start"]},
                "nodes": [{
                    "id": "start",
                    "operation": "mapping",
                    "input": {"values": {"ok": true}}
                }]
            },
            "event": {"order_id": 42, "big": 9007199254740993i64},
            "context": {"tenant": "acme"},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
                .expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default())
                .expect("execution metadata"),
            "state": {
                "statuses": {"start": "running"},
                "outputs": {"start": {"total": 1.5}},
                "claims": {},
                "saga": [],
                "subscriptions": []
            },
            "status": "running",
            "revision": 7,
            "pending_invocations": {"start": "invocation-1"},
            "timeline": [],
            "nodes": {}
        }))
        .expect("the test snapshot must be a valid ExecutionView");

        // Act
        let round_tripped: ExecutionView =
            serde_json::from_slice(&serde_json::to_vec(&view).expect("serialize"))
                .expect("deserialize");
        let cloned = view;

        // Assert
        assert_eq!(
            serde_json::to_value(cloned).expect("clone"),
            serde_json::to_value(&round_tripped).expect("round trip"),
            "cloning and round-tripping must produce the same snapshot"
        );
    }

    #[test]
    fn extension_namespace_survives_engine_state_rewrites() {
        // Arrange
        let mut previous = JsonMap::new();
        previous.insert(
            STATE_EXTENSIONS.into(),
            serde_json::json!({"acme.batch": {"cursor": "page-2"}}),
        );

        // Act
        let next = previous.with_statuses(&HashMap::new());

        // Assert
        assert_eq!(
            next.extensions_state(),
            BTreeMap::from([(
                "acme.batch".into(),
                JsonMap::from_iter([("cursor".into(), serde_json::json!("page-2"))])
            )])
        );
    }

    #[test]
    fn extension_patches_update_projection_and_canonical_state_together() {
        // Arrange
        let mut view: ExecutionView = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "execution": {"executionId": "execution-1", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "test"},
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
                .expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default())
                .expect("execution metadata"),
            "state": {},
            "status": "running",
            "revision": 0,
            "pending_invocations": {}
        }))
        .unwrap();
        let patches = BTreeMap::from([(
            "acme.batch".into(),
            ExtensionStatePatch {
                set: JsonMap::from_iter([("cursor".into(), serde_json::json!("page-3"))]),
                unset: Vec::new(),
                workflow_journal: None,
            },
        )]);

        // Act
        view.apply_extension_state_patches(&patches).unwrap();

        // Assert
        assert_eq!(view.extensions_state["acme.batch"]["cursor"], "page-3");
        assert_eq!(
            view.state[STATE_EXTENSIONS]["acme.batch"]["cursor"],
            "page-3"
        );
    }
}
