use std::collections::BTreeMap;
use std::io::{self, Write};

use crate::adapters::replay::redaction::ReplayRedactionPolicy;
use crate::domain::state::{
    FeatureDecisionCatalogDigest, FeatureDecisionSnapshot, SemanticDecisionCatalog,
};
use crate::domain::utils::JsonMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

mod patch;

use patch::*;

pub const REPLAY_SCHEMA_VERSION: u32 = 1;
pub const MIN_REPLAY_SCHEMA_VERSION: u32 = REPLAY_SCHEMA_VERSION;
pub const REPLAY_MIGRATION_BARRIER: u32 = REPLAY_SCHEMA_VERSION;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReplayError {
    #[error("unsupported replay schema version {0}")]
    UnsupportedSchema(u32),
    #[error("migrated replay diverged: expected {expected}, got {actual}")]
    MigrationDiverged { expected: String, actual: String },
    #[error("replay header is missing <redacted>")]
    InvalidHeader(&'static str),
    #[error("replay sequence must be {expected}, got {actual}")]
    InvalidSequence { expected: u64, actual: u64 },
    #[error("replay requires an initial state before it can be navigated")]
    MissingInitialState,
    #[error("replay is a snapshot-only artifact and has no history")]
    SnapshotOnly,
    #[error("replay has no next event at position {0}")]
    NoNext(usize),
    #[error("replay has no previous event at position {0}")]
    NoPrevious(usize),
    #[error("state hash mismatch at sequence {sequence}: expected {expected}, got {actual}")]
    StateHashMismatch {
        sequence: u64,
        expected: String,
        actual: String,
    },
    #[error("replay patch failed at sequence {sequence}: <redacted>")]
    PatchFailed { sequence: u64, message: String },
    #[error("replay event {0} has no inverse patch")]
    MissingInverse(u64),
    #[error("invalid JSON pointer `<redacted>`")]
    InvalidPointer(String),
    #[error("JSON pointer `{path}` does not exist")]
    MissingPath { path: String },
    #[error("JSON pointer `{path}` already exists")]
    ExistingPath { path: String },
    #[error("JSON pointer `{path}` precondition does not match")]
    PatchPrecondition { path: String },
    #[error("cannot remove the root JSON value")]
    RemoveRoot,
    #[error("array index `{index}` is invalid at `{path}`")]
    InvalidArrayIndex { path: String, index: String },
    #[error("replay invariant failed at `{path}`: <redacted>")]
    InvariantFailed { path: String, message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayExecutionRef {
    pub execution_id: String,
    pub run_id: String,
}

impl ReplayExecutionRef {
    fn validate(&self, field: &str) -> Result<(), ReplayError> {
        if self.execution_id.trim().is_empty() {
            return Err(ReplayError::InvalidHeader(match field {
                "event" => "event.execution_id",
                _ => "execution.execution_id",
            }));
        }
        if self.run_id.trim().is_empty() {
            return Err(ReplayError::InvalidHeader(match field {
                "event" => "event.run_id",
                _ => "execution.run_id",
            }));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayHeader {
    pub schema_version: u32,
    pub engine_semantics: String,
    pub execution: ReplayExecutionRef,
    pub generation: i64,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub random_seed: Option<u64>,
    pub definition_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_profile: Option<ReplayProfileRef>,
    pub source: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayProfileRef {
    pub profile_id: String,
    pub version: u64,
    pub scope: String,
    pub fingerprint: String,
    pub config_fingerprint: String,
}

impl ReplayHeader {
    pub fn validate(&self) -> Result<(), ReplayError> {
        if self.schema_version != REPLAY_SCHEMA_VERSION {
            return Err(ReplayError::UnsupportedSchema(self.schema_version));
        }
        SemanticDecisionCatalog::empty()
            .validate_negotiated(
                &self.feature_decision_catalog_digest,
                &self.feature_decision_snapshot,
            )
            .map_err(|_| ReplayError::InvalidHeader("feature_decision_catalog_digest"))?;
        for (name, value) in [
            ("engine_semantics", &self.engine_semantics),
            ("definition_hash", &self.definition_hash),
            ("source", &self.source),
        ] {
            if value.trim().is_empty() {
                return Err(ReplayError::InvalidHeader(name));
            }
        }
        if let Some(profile) = &self.runtime_profile
            && (profile.profile_id.trim().is_empty()
                || profile.fingerprint.trim().is_empty()
                || profile.version == 0)
        {
            return Err(ReplayError::InvalidHeader("runtime_profile"));
        }
        self.execution.validate("execution")?;
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// The execution state reconstructed by applying a replay's ordered events.
///
/// The state is serialized as JSON and hashed for checkpoints and replay
/// verification. Redaction produces a separate state value and does not alter
/// the source state.
///
/// # Invariants
///
/// - Events are applied in sequence order.
/// - The state hash uses canonical JSON so object-key order does not change it.
/// - Array order remains significant.
/// - Unknown invariant keys and mismatching expected values are rejected.
///
/// # Errors
///
/// [`ReplayState::check_invariants`] returns [`ReplayError`] for malformed
/// invariant objects, unknown keys, or value mismatches.
///
/// # Panics
///
/// Invariant checks must return errors for untrusted input. Hash serialization
/// relies on this type's infallible `Serialize` implementation.
///
/// # Examples
///
/// ```
/// use flektor_sdk::adapters::replay::ReplayState;
/// use serde_json::json;
///
/// let state = ReplayState { status: "completed".into(), ..ReplayState::default() };
/// state.check_invariants(&json!({"status": "completed"})).unwrap();
/// let digest = state.hash();
/// assert_eq!(digest.len(), 64);
/// assert!(digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
/// ```
pub struct ReplayState {
    pub status: String,
    #[serde(default)]
    pub variables: JsonMap,
    #[serde(default)]
    pub state: JsonMap,
    #[serde(default)]
    pub nodes: BTreeMap<String, Value>,
    #[serde(default)]
    pub metadata: JsonMap,
}

impl ReplayState {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: nodes serialize."
    )]
    pub fn check_invariants(&self, expected: &Value) -> Result<(), ReplayError> {
        let object = expected
            .as_object()
            .ok_or_else(|| ReplayError::InvariantFailed {
                path: String::new(),
                message: "invariants must be a JSON object".into(),
            })?;
        for (key, expected_value) in object {
            let actual = match key.as_str() {
                "status" | "terminalStatus" => Value::String(self.status.clone()),
                "stateHash" => Value::String(self.hash()),
                "variables" => Value::Object(self.variables.clone()),
                "state" => Value::Object(self.state.clone()),
                "nodes" => serde_json::to_value(&self.nodes).expect("nodes serialize"),
                "metadata" => Value::Object(self.metadata.clone()),
                "generation" => self
                    .metadata
                    .get("generation")
                    .cloned()
                    .unwrap_or(Value::Null),
                other => {
                    return Err(ReplayError::InvariantFailed {
                        path: other.into(),
                        message: "unknown invariant key".into(),
                    });
                }
            };
            if !matches_subset(&actual, expected_value) {
                return Err(ReplayError::InvariantFailed {
                    path: key.clone(),
                    message: format!("expected {expected_value}, got {actual}"),
                });
            }
        }
        Ok(())
    }
}

fn matches_subset(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => expected.iter().all(|(key, value)| {
            actual
                .get(key)
                .is_some_and(|actual| matches_subset(actual, value))
        }),
        (Value::Array(actual), Value::Array(expected)) => actual == expected,
        _ => actual == expected,
    }
}

impl ReplayState {
    /// Returns the SHA-256 digest of the canonical serialized state.
    pub fn hash(&self) -> String {
        write_state_hash(self)
    }

    pub fn redacted(&self, policy: &ReplayRedactionPolicy) -> Self {
        policy.redact_state(self)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PatchOperation {
    Add {
        path: String,
        value: Value,
    },
    Remove {
        path: String,
        value: Value,
    },
    Replace {
        path: String,
        old: Value,
        value: Value,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct JsonPatch {
    #[serde(default)]
    pub operations: Vec<PatchOperation>,
}

impl JsonPatch {
    pub fn apply(&self, target: &mut Value) -> Result<(), ReplayError> {
        for operation in &self.operations {
            apply_operation(target, operation)?;
        }
        Ok(())
    }

    pub fn inverse(&self) -> Self {
        Self {
            operations: self
                .operations
                .iter()
                .rev()
                .map(|operation| match operation {
                    PatchOperation::Add { path, value } => PatchOperation::Remove {
                        path: path.clone(),
                        value: value.clone(),
                    },
                    PatchOperation::Remove { path, value } => PatchOperation::Add {
                        path: path.clone(),
                        value: value.clone(),
                    },
                    PatchOperation::Replace { path, old, value } => PatchOperation::Replace {
                        path: path.clone(),
                        old: value.clone(),
                        value: old.clone(),
                    },
                })
                .collect(),
        }
    }

    pub fn between(before: &Value, after: &Value) -> Self {
        let mut operations = Vec::new();
        diff_value(before, after, "", &mut operations);
        Self { operations }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayEvent {
    #[serde(default)]
    pub event_schema_version: i32,
    pub sequence: u64,
    pub transition_id: String,
    pub execution: ReplayExecutionRef,
    pub generation: i64,
    pub node: Option<String>,
    pub kind: String,
    pub at: String,
    pub before_hash: String,
    pub after_hash: String,
    pub forward: JsonPatch,
    pub inverse: JsonPatch,
    #[serde(default)]
    pub result: Value,
    #[serde(default)]
    pub diagnostics: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Value>,
}

pub struct ReplayEventInput<'a> {
    pub sequence: u64,
    pub transition_id: String,
    pub execution: ReplayExecutionRef,
    pub generation: i64,
    pub node: Option<String>,
    pub kind: String,
    pub at: String,
    pub before: &'a ReplayState,
    pub after: &'a ReplayState,
}

impl ReplayEvent {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: ReplayState is serializable."
    )]
    pub fn from_states(input: ReplayEventInput<'_>) -> Self {
        let before_value = serde_json::to_value(input.before).expect("ReplayState is serializable");
        let after_value = serde_json::to_value(input.after).expect("ReplayState is serializable");
        let forward = JsonPatch::between(&before_value, &after_value);
        Self {
            event_schema_version: 0,
            sequence: input.sequence,
            transition_id: input.transition_id,
            execution: input.execution,
            generation: input.generation,
            node: input.node,
            kind: input.kind,
            at: input.at,
            before_hash: input.before.hash(),
            after_hash: input.after.hash(),
            inverse: forward.inverse(),
            forward,
            result: Value::Null,
            diagnostics: Vec::new(),
            cause: None,
            error: None,
        }
    }

    fn validate_shape(&self) -> Result<(), ReplayError> {
        if self.transition_id.trim().is_empty() {
            return Err(ReplayError::InvalidHeader("transition_id"));
        }
        self.execution.validate("event")?;
        if self.kind.trim().is_empty() {
            return Err(ReplayError::InvalidHeader("event.kind"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayCheckpoint {
    pub sequence: u64,
    pub state: ReplayState,
    pub state_hash: String,
}

impl ReplayCheckpoint {
    pub fn new(sequence: u64, state: ReplayState) -> Self {
        let state_hash = state.hash();
        Self {
            sequence,
            state,
            state_hash,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionReplay {
    pub header: ReplayHeader,
    #[serde(default)]
    pub initial: Option<ReplayState>,
    #[serde(default)]
    pub snapshot: Option<ReplayState>,
    #[serde(default)]
    pub checkpoints: Vec<ReplayCheckpoint>,
    #[serde(default)]
    pub events: Vec<ReplayEvent>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayMigrationPreview {
    pub from_version: u32,
    pub to_version: u32,
    pub can_rollback: bool,
}

impl ExecutionReplay {
    pub fn new(header: ReplayHeader, initial: ReplayState) -> Result<Self, ReplayError> {
        header.validate()?;
        Ok(Self {
            header,
            initial: Some(initial),
            snapshot: None,
            checkpoints: Vec::new(),
            events: Vec::new(),
        })
    }

    pub fn from_snapshot(header: ReplayHeader, snapshot: ReplayState) -> Result<Self, ReplayError> {
        header.validate()?;
        Ok(Self {
            header,
            initial: None,
            snapshot: Some(snapshot),
            checkpoints: Vec::new(),
            events: Vec::new(),
        })
    }

    pub fn migration_preview(&self) -> Result<ReplayMigrationPreview, ReplayError> {
        self.header.validate()?;
        if self.header.schema_version < MIN_REPLAY_SCHEMA_VERSION
            || self.header.schema_version < REPLAY_MIGRATION_BARRIER
            || self.header.schema_version > REPLAY_SCHEMA_VERSION
        {
            return Err(ReplayError::UnsupportedSchema(self.header.schema_version));
        }
        Ok(ReplayMigrationPreview {
            from_version: self.header.schema_version,
            to_version: REPLAY_SCHEMA_VERSION,
            can_rollback: true,
        })
    }

    pub fn assert_migration_deterministic(before: &Self, after: &Self) -> Result<(), ReplayError> {
        before.migration_preview()?;
        after.migration_preview()?;
        before.validate()?;
        after.validate()?;
        let expected = comparable_bytes(before);
        let actual = comparable_bytes(after);
        if expected != actual {
            return Err(ReplayError::MigrationDiverged {
                expected: hash_bytes(&expected),
                actual: hash_bytes(&actual),
            });
        }
        Ok(())
    }

    /// Appends an event by rebuilding the current state from the replay history.
    ///
    /// This convenience path is O(H * S), where H is the number of existing
    /// events and S is the state size. Use [`ExecutionReplay::append_from`]
    /// when the caller already maintains the current state.
    pub fn append(&mut self, event: ReplayEvent) -> Result<(), ReplayError> {
        self.header.validate()?;
        event.validate_shape()?;
        let expected = self.events.last().map_or(0, |item| item.sequence + 1);
        if event.sequence != expected {
            return Err(ReplayError::InvalidSequence {
                expected,
                actual: event.sequence,
            });
        }
        let mut state = self
            .state_after_events()?
            .ok_or(ReplayError::MissingInitialState)?;
        self.append_from(&mut state, event)
    }

    /// Appends an event using a caller-owned current state.
    ///
    /// This incremental path is O(P + S), where P is the patch size and S is
    /// the state size needed for the before and after hashes. On error, both
    /// `current` and the replay's event list remain unchanged.
    pub fn append_from(
        &mut self,
        current: &mut ReplayState,
        event: ReplayEvent,
    ) -> Result<(), ReplayError> {
        self.header.validate()?;
        event.validate_shape()?;
        let expected = self.events.last().map_or(0, |item| item.sequence + 1);
        if event.sequence != expected {
            return Err(ReplayError::InvalidSequence {
                expected,
                actual: event.sequence,
            });
        }
        verify_hash(event.sequence, &event.before_hash, &current.hash())?;
        let undo = {
            let mut context = PatchApplicationContext {
                patch: &event.forward,
                state: current,
                sequence: event.sequence,
            };
            apply_patch_with_undo(&mut context)?
        };
        if let Err(error) = verify_hash(event.sequence, &event.after_hash, &current.hash()) {
            undo.rollback(current);
            return Err(error);
        }
        self.events.push(event);
        Ok(())
    }

    pub fn add_checkpoint(&mut self, checkpoint: ReplayCheckpoint) -> Result<(), ReplayError> {
        let state = self.state_at(checkpoint.sequence)?;
        if state.hash() != checkpoint.state_hash {
            return Err(ReplayError::StateHashMismatch {
                sequence: checkpoint.sequence,
                expected: checkpoint.state_hash,
                actual: state.hash(),
            });
        }
        self.checkpoints.push(checkpoint);
        self.checkpoints.sort_by_key(|item| item.sequence);
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: checked."
    )]
    pub fn validate(&self) -> Result<(), ReplayError> {
        self.header.validate()?;
        if self.initial.is_none() {
            return if self.events.is_empty() && self.snapshot.is_some() {
                Ok(())
            } else {
                Err(ReplayError::MissingInitialState)
            };
        }

        let mut state = self.initial.clone().expect("checked");
        let mut state_hash = state.hash();
        let mut expected_sequence = 0;
        let mut checkpoints = self.checkpoints.iter().collect::<Vec<_>>();
        checkpoints.sort_by_key(|checkpoint| checkpoint.sequence);
        let mut checkpoint_index = 0;

        let mut validate_checkpoints = |sequence: u64, state_hash: &str| {
            while let Some(checkpoint) = checkpoints.get(checkpoint_index) {
                if checkpoint.sequence > sequence {
                    break;
                }
                if checkpoint.sequence != sequence {
                    return Err(ReplayError::NoNext(self.events.len()));
                }
                if state_hash != checkpoint.state_hash {
                    return Err(ReplayError::StateHashMismatch {
                        sequence,
                        expected: checkpoint.state_hash.clone(),
                        actual: state_hash.into(),
                    });
                }
                checkpoint_index += 1;
            }
            Ok::<(), ReplayError>(())
        };

        validate_checkpoints(0, &state_hash)?;
        for event in &self.events {
            if event.sequence != expected_sequence {
                return Err(ReplayError::InvalidSequence {
                    expected: expected_sequence,
                    actual: event.sequence,
                });
            }
            event.validate_shape()?;
            verify_hash_ref(event.sequence, &event.before_hash, &state_hash)?;
            apply_patch_to_state(&event.forward, &mut state, event.sequence)?;
            state_hash = state.hash();
            verify_hash_ref(event.sequence, &event.after_hash, &state_hash)?;
            expected_sequence += 1;
            validate_checkpoints(expected_sequence, &state_hash)?;
        }
        if checkpoint_index != checkpoints.len() {
            return Err(ReplayError::NoNext(self.events.len()));
        }
        Ok(())
    }

    pub fn state_at(&self, sequence: u64) -> Result<ReplayState, ReplayError> {
        self.validate_sequence(sequence)?;
        let mut state = self
            .initial
            .clone()
            .ok_or(ReplayError::MissingInitialState)?;
        for event in self.events.iter().filter(|event| event.sequence < sequence) {
            apply_patch_to_state(&event.forward, &mut state, event.sequence)?;
        }
        Ok(state)
    }

    pub fn cursor(&self) -> Result<ReplayCursor<'_>, ReplayError> {
        self.validate()?;
        if let Some(initial) = &self.initial {
            Ok(ReplayCursor {
                replay: self,
                position: 0,
                state: initial.clone(),
                state_hash: initial.hash(),
            })
        } else if let Some(snapshot) = &self.snapshot {
            Ok(ReplayCursor {
                replay: self,
                position: 0,
                state: snapshot.clone(),
                state_hash: snapshot.hash(),
            })
        } else {
            Err(ReplayError::MissingInitialState)
        }
    }

    fn state_after_events(&self) -> Result<Option<ReplayState>, ReplayError> {
        let Some(mut state) = self.initial.clone() else {
            return Ok(None);
        };
        for event in &self.events {
            apply_patch_to_state(&event.forward, &mut state, event.sequence)?;
        }
        Ok(Some(state))
    }

    fn validate_sequence(&self, sequence: u64) -> Result<(), ReplayError> {
        let max = self.events.len() as u64;
        if sequence > max {
            return Err(ReplayError::NoNext(self.events.len()));
        }
        Ok(())
    }
}

pub struct ReplayCursor<'a> {
    replay: &'a ExecutionReplay,
    position: usize,
    state: ReplayState,
    state_hash: String,
}

impl ReplayCursor<'_> {
    pub fn position(&self) -> usize {
        self.position
    }
    pub fn sequence(&self) -> u64 {
        self.position as u64
    }
    pub fn state(&self) -> &ReplayState {
        &self.state
    }
    pub fn event(&self) -> Option<&ReplayEvent> {
        self.position
            .checked_sub(1)
            .and_then(|index| self.replay.events.get(index))
    }

    pub fn advance(&mut self) -> Result<&ReplayState, ReplayError> {
        let event = self
            .replay
            .events
            .get(self.position)
            .ok_or(ReplayError::NoNext(self.position))?;
        verify_hash_ref(event.sequence, &event.before_hash, &self.state_hash)?;
        apply_patch_to_state(&event.forward, &mut self.state, event.sequence)?;
        self.state_hash = self.state.hash();
        verify_hash_ref(event.sequence, &event.after_hash, &self.state_hash)?;
        self.position += 1;
        Ok(&self.state)
    }

    pub fn previous(&mut self) -> Result<&ReplayState, ReplayError> {
        let event = self
            .position
            .checked_sub(1)
            .and_then(|index| self.replay.events.get(index))
            .ok_or(ReplayError::NoPrevious(self.position))?;
        if event.inverse.operations.is_empty() && !event.forward.operations.is_empty() {
            return Err(ReplayError::MissingInverse(event.sequence));
        }
        verify_hash_ref(event.sequence, &event.after_hash, &self.state_hash)?;
        apply_patch_to_state(&event.inverse, &mut self.state, event.sequence)?;
        self.state_hash = self.state.hash();
        verify_hash_ref(event.sequence, &event.before_hash, &self.state_hash)?;
        self.position -= 1;
        Ok(&self.state)
    }

    pub fn goto(&mut self, sequence: u64) -> Result<&ReplayState, ReplayError> {
        if self.replay.initial.is_none() {
            return Err(ReplayError::SnapshotOnly);
        }
        self.replay.validate_sequence(sequence)?;
        while self.position < sequence as usize {
            self.advance()?;
        }
        while self.position > sequence as usize {
            self.previous()?;
        }
        Ok(&self.state)
    }
}

fn apply_patch_to_state(
    patch: &JsonPatch,
    state: &mut ReplayState,
    sequence: u64,
) -> Result<(), ReplayError> {
    let mut context = PatchApplicationContext {
        patch,
        state,
        sequence,
    };
    let _undo = apply_patch_with_undo(&mut context)?;
    Ok(())
}

#[cfg(test)]
fn apply_patch_to_state_reference(
    patch: &JsonPatch,
    state: &mut ReplayState,
    sequence: u64,
) -> Result<(), ReplayError> {
    let mut context = PatchApplicationContext {
        patch,
        state,
        sequence,
    };
    apply_patch_round_trip(&mut context)
}

struct PatchApplicationContext<'a> {
    patch: &'a JsonPatch,
    state: &'a mut ReplayState,
    sequence: u64,
}

#[expect(
    clippy::expect_used,
    reason = "ReplayState is serializable; the writer only hashes valid state values."
)]
fn apply_patch_round_trip(context: &mut PatchApplicationContext<'_>) -> Result<(), ReplayError> {
    let mut value = serde_json::to_value(&*context.state).expect("ReplayState is serializable");
    context
        .patch
        .apply(&mut value)
        .map_err(|error| ReplayError::PatchFailed {
            sequence: context.sequence,
            message: error.to_string(),
        })?;
    *context.state = serde_json::from_value(value).map_err(|error| ReplayError::PatchFailed {
        sequence: context.sequence,
        message: error.to_string(),
    })?;
    Ok(())
}

enum PatchUndo {
    InPlace(Vec<PatchOperation>),
    Snapshot(ReplayState),
}

impl PatchUndo {
    #[expect(
        clippy::expect_used,
        reason = "Undo operations are built only after their matching operation succeeds."
    )]
    fn rollback(self, state: &mut ReplayState) {
        match self {
            Self::InPlace(operations) => {
                for operation in operations.into_iter().rev() {
                    apply_eligible_operation(state, &operation)
                        .expect("a successful replay operation has a valid inverse");
                }
            }
            Self::Snapshot(original) => *state = original,
        }
    }
}

fn apply_patch_with_undo(
    context: &mut PatchApplicationContext<'_>,
) -> Result<PatchUndo, ReplayError> {
    if context
        .patch
        .operations
        .iter()
        .any(|operation| !is_eligible_operation(operation))
    {
        // Keep one typed round trip for the whole patch. In particular, a
        // temporary invalid `status` value may be repaired by a later operation.
        let original = context.state.clone();
        apply_patch_round_trip(context)?;
        return Ok(PatchUndo::Snapshot(original));
    }

    let mut undo = Vec::with_capacity(context.patch.operations.len());
    for operation in &context.patch.operations {
        match apply_eligible_operation(context.state, operation) {
            Ok(()) => undo.push(inverse_operation_after_success(context.state, operation)),
            Err(error) => {
                PatchUndo::InPlace(undo).rollback(context.state);
                return Err(ReplayError::PatchFailed {
                    sequence: context.sequence,
                    message: error.to_string(),
                });
            }
        }
    }
    Ok(PatchUndo::InPlace(undo))
}

fn is_eligible_operation(operation: &PatchOperation) -> bool {
    let path = operation_path(operation);
    let Ok(segments) = parse_pointer(path) else {
        return false;
    };
    segments.len() >= 2
        && matches!(
            segments[0].as_str(),
            "variables" | "state" | "metadata" | "nodes"
        )
}

fn operation_path(operation: &PatchOperation) -> &str {
    match operation {
        PatchOperation::Add { path, .. }
        | PatchOperation::Remove { path, .. }
        | PatchOperation::Replace { path, .. } => path,
    }
}

fn apply_eligible_operation(
    state: &mut ReplayState,
    operation: &PatchOperation,
) -> Result<(), ReplayError> {
    let path = operation_path(operation);
    let segments = parse_pointer(path)?;
    let field = &segments[0];
    let key = &segments[1];
    if segments.len() == 2 {
        return match field.as_str() {
            "variables" => apply_map_operation(&mut state.variables, key, path, operation),
            "state" => apply_map_operation(&mut state.state, key, path, operation),
            "metadata" => apply_map_operation(&mut state.metadata, key, path, operation),
            "nodes" => apply_map_operation(&mut state.nodes, key, path, operation),
            _ => Err(ReplayError::MissingPath { path: path.into() }),
        };
    }

    let target = state_map_value_mut(state, field, key)
        .ok_or_else(|| ReplayError::MissingPath { path: path.into() })?;
    let subpath = pointer_from_segments(&segments[2..]);
    let suboperation = operation_with_path(operation, subpath);
    apply_operation(target, &suboperation).map_err(|error| restore_original_path(error, path))
}

trait ReplayValueMap {
    fn get_value(&self, key: &str) -> Option<&Value>;
    fn insert_value(&mut self, key: String, value: Value);
    fn remove_value(&mut self, key: &str);
}

impl ReplayValueMap for JsonMap {
    fn get_value(&self, key: &str) -> Option<&Value> {
        self.get(key)
    }

    fn insert_value(&mut self, key: String, value: Value) {
        self.insert(key, value);
    }

    fn remove_value(&mut self, key: &str) {
        self.remove(key);
    }
}

impl ReplayValueMap for BTreeMap<String, Value> {
    fn get_value(&self, key: &str) -> Option<&Value> {
        self.get(key)
    }

    fn insert_value(&mut self, key: String, value: Value) {
        self.insert(key, value);
    }

    fn remove_value(&mut self, key: &str) {
        self.remove(key);
    }
}

fn apply_map_operation<M: ReplayValueMap>(
    map: &mut M,
    key: &str,
    path: &str,
    operation: &PatchOperation,
) -> Result<(), ReplayError> {
    match operation {
        PatchOperation::Add { value, .. } => {
            if map.get_value(key).is_some() {
                return Err(ReplayError::ExistingPath { path: path.into() });
            }
            map.insert_value(key.into(), value.clone());
        }
        PatchOperation::Remove { value, .. } => {
            let current = map
                .get_value(key)
                .ok_or_else(|| ReplayError::MissingPath { path: path.into() })?;
            if current != value {
                return Err(ReplayError::PatchPrecondition { path: path.into() });
            }
            map.remove_value(key);
        }
        PatchOperation::Replace { old, value, .. } => {
            let current = map
                .get_value(key)
                .ok_or_else(|| ReplayError::MissingPath { path: path.into() })?;
            if current != old {
                return Err(ReplayError::PatchPrecondition { path: path.into() });
            }
            map.insert_value(key.into(), value.clone());
        }
    }
    Ok(())
}

fn state_map_value_mut<'a>(
    state: &'a mut ReplayState,
    field: &str,
    key: &str,
) -> Option<&'a mut Value> {
    match field {
        "variables" => state.variables.get_mut(key),
        "state" => state.state.get_mut(key),
        "metadata" => state.metadata.get_mut(key),
        "nodes" => state.nodes.get_mut(key),
        _ => None,
    }
}

fn state_map_value<'a>(state: &'a ReplayState, field: &str, key: &str) -> Option<&'a Value> {
    match field {
        "variables" => state.variables.get(key),
        "state" => state.state.get(key),
        "metadata" => state.metadata.get(key),
        "nodes" => state.nodes.get(key),
        _ => None,
    }
}

fn operation_with_path(operation: &PatchOperation, path: String) -> PatchOperation {
    match operation {
        PatchOperation::Add { value, .. } => PatchOperation::Add {
            path,
            value: value.clone(),
        },
        PatchOperation::Remove { value, .. } => PatchOperation::Remove {
            path,
            value: value.clone(),
        },
        PatchOperation::Replace { old, value, .. } => PatchOperation::Replace {
            path,
            old: old.clone(),
            value: value.clone(),
        },
    }
}

fn restore_original_path(error: ReplayError, path: &str) -> ReplayError {
    match error {
        ReplayError::MissingPath { .. } => ReplayError::MissingPath { path: path.into() },
        ReplayError::ExistingPath { .. } => ReplayError::ExistingPath { path: path.into() },
        ReplayError::PatchPrecondition { .. } => {
            ReplayError::PatchPrecondition { path: path.into() }
        }
        ReplayError::InvalidArrayIndex { index, .. } => ReplayError::InvalidArrayIndex {
            path: path.into(),
            index,
        },
        other => other,
    }
}

fn inverse_operation_after_success(
    state: &ReplayState,
    operation: &PatchOperation,
) -> PatchOperation {
    match operation {
        PatchOperation::Add { path, value } => PatchOperation::Remove {
            path: adjusted_add_undo_path(state, path),
            value: value.clone(),
        },
        PatchOperation::Remove { path, value } => PatchOperation::Add {
            path: path.clone(),
            value: value.clone(),
        },
        PatchOperation::Replace { path, old, value } => PatchOperation::Replace {
            path: path.clone(),
            old: value.clone(),
            value: old.clone(),
        },
    }
}

#[expect(
    clippy::expect_used,
    reason = "The operation succeeded, so its path, parent map value, and inserted array element exist."
)]
fn adjusted_add_undo_path(state: &ReplayState, path: &str) -> String {
    let segments = parse_pointer(path).expect("successful operation has a valid pointer");
    if segments.len() < 3 || segments.last().is_none_or(|segment| segment != "-") {
        return path.into();
    }
    let target = state_map_value(state, &segments[0], &segments[1])
        .expect("successful operation has a root map value");
    let parent_path = pointer_from_segments(&segments[2..segments.len() - 1]);
    let Ok(Value::Array(items)) = get_pointer(target, &parent_path) else {
        return path.into();
    };
    let index = items
        .len()
        .checked_sub(1)
        .expect("successful append has an inserted element");
    let mut undo_segments = segments;
    *undo_segments
        .last_mut()
        .expect("eligible path has a segment") = index.to_string();
    pointer_from_segments(&undo_segments)
}

fn pointer_from_segments(segments: &[String]) -> String {
    let mut pointer = String::new();
    for segment in segments {
        pointer = join_pointer(&pointer, segment);
    }
    pointer
}

fn verify_hash(sequence: u64, expected: &str, actual: &str) -> Result<(), ReplayError> {
    verify_hash_ref(sequence, expected, actual)
}

fn verify_hash_ref(sequence: u64, expected: &str, actual: &str) -> Result<(), ReplayError> {
    if expected != actual {
        return Err(ReplayError::StateHashMismatch {
            sequence,
            expected: expected.into(),
            actual: actual.into(),
        });
    }
    Ok(())
}

#[cfg(test)]
fn hash_json(value: &Value) -> String {
    let bytes = serde_json::to_vec(&canonicalize(value)).expect("canonical JSON is serializable");
    hash_bytes(&bytes)
}

#[expect(
    clippy::expect_used,
    reason = "ReplayState and its fields are infallibly serializable, and HashWriter never fails."
)]
fn write_state_hash(state: &ReplayState) -> String {
    let mut writer = HashWriter(Sha256::new());
    writer.write_all(b"{").expect("hash writer is infallible");
    write_hash_key(&mut writer, "metadata", true);
    write_json_map(&mut writer, &state.metadata);
    write_hash_key(&mut writer, "nodes", false);
    write_btree_map(&mut writer, &state.nodes);
    write_hash_key(&mut writer, "state", false);
    write_json_map(&mut writer, &state.state);
    write_hash_key(&mut writer, "status", false);
    serde_json::to_writer(&mut writer, &state.status).expect("status serializes");
    write_hash_key(&mut writer, "variables", false);
    write_json_map(&mut writer, &state.variables);
    writer.write_all(b"}").expect("hash writer is infallible");

    let digest = writer.0.finalize();
    let mut encoded = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

struct HashWriter(Sha256);

impl Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[expect(
    clippy::expect_used,
    reason = "HashWriter never fails and JSON object keys are serializable strings."
)]
fn write_hash_key(writer: &mut HashWriter, key: &str, first: bool) {
    if !first {
        writer.write_all(b",").expect("hash writer is infallible");
    }
    serde_json::to_writer(&mut *writer, key).expect("object key serializes");
    writer.write_all(b":").expect("hash writer is infallible");
}

#[expect(
    clippy::expect_used,
    reason = "HashWriter never fails and JSON values are always serializable."
)]
fn write_json_map(writer: &mut HashWriter, map: &JsonMap) {
    writer.write_all(b"{").expect("hash writer is infallible");
    let mut entries = map.iter().collect::<Vec<_>>();
    entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
    for (index, (key, value)) in entries.into_iter().enumerate() {
        if index > 0 {
            writer.write_all(b",").expect("hash writer is infallible");
        }
        serde_json::to_writer(&mut *writer, key).expect("object key serializes");
        writer.write_all(b":").expect("hash writer is infallible");
        write_json_value(writer, value);
    }
    writer.write_all(b"}").expect("hash writer is infallible");
}

#[expect(
    clippy::expect_used,
    reason = "HashWriter never fails and JSON values are always serializable."
)]
fn write_btree_map(writer: &mut HashWriter, map: &BTreeMap<String, Value>) {
    writer.write_all(b"{").expect("hash writer is infallible");
    for (index, (key, value)) in map.iter().enumerate() {
        if index > 0 {
            writer.write_all(b",").expect("hash writer is infallible");
        }
        serde_json::to_writer(&mut *writer, key).expect("object key serializes");
        writer.write_all(b":").expect("hash writer is infallible");
        write_json_value(writer, value);
    }
    writer.write_all(b"}").expect("hash writer is infallible");
}

#[expect(
    clippy::expect_used,
    reason = "HashWriter never fails and JSON values are always serializable."
)]
fn write_json_value(writer: &mut HashWriter, value: &Value) {
    match value {
        Value::Null => writer
            .write_all(b"null")
            .expect("hash writer is infallible"),
        Value::Bool(false) => writer
            .write_all(b"false")
            .expect("hash writer is infallible"),
        Value::Bool(true) => writer
            .write_all(b"true")
            .expect("hash writer is infallible"),
        Value::Number(number) => {
            serde_json::to_writer(&mut *writer, number).expect("number serializes");
        }
        Value::String(string) => {
            serde_json::to_writer(&mut *writer, string).expect("string serializes");
        }
        Value::Array(values) => {
            writer.write_all(b"[").expect("hash writer is infallible");
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    writer.write_all(b",").expect("hash writer is infallible");
                }
                write_json_value(writer, value);
            }
            writer.write_all(b"]").expect("hash writer is infallible");
        }
        Value::Object(map) => {
            writer.write_all(b"{").expect("hash writer is infallible");
            let mut entries = map.iter().collect::<Vec<_>>();
            entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    writer.write_all(b",").expect("hash writer is infallible");
                }
                serde_json::to_writer(&mut *writer, key).expect("object key serializes");
                writer.write_all(b":").expect("hash writer is infallible");
                write_json_value(writer, value);
            }
            writer.write_all(b"}").expect("hash writer is infallible");
        }
    }
}

fn hash_bytes(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: ExecutionReplay is serializable; canonical replay is serializable."
)]
fn comparable_bytes(replay: &ExecutionReplay) -> Vec<u8> {
    let mut normalized = replay.clone();
    normalized.header.schema_version = REPLAY_SCHEMA_VERSION;
    let value = serde_json::to_value(normalized).expect("ExecutionReplay is serializable");
    serde_json::to_vec(&canonicalize(&value)).expect("canonical replay is serializable")
}

fn canonicalize(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), canonicalize(value)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.iter().map(canonicalize).collect()),
        _ => value.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::{apply_patch_to_state, apply_patch_to_state_reference, hash_json};
    use crate::adapters::replay::model::{
        ExecutionReplay, JsonPatch, PatchOperation, REPLAY_SCHEMA_VERSION, ReplayCheckpoint,
        ReplayError, ReplayEvent, ReplayEventInput, ReplayExecutionRef, ReplayHeader,
        ReplayProfileRef, ReplayRedactionPolicy, ReplayState,
    };
    use crate::adapters::replay::redaction::DEFAULT_REDACTED_VALUE;
    use crate::domain::state::{FeatureDecisionCatalogDigest, FeatureDecisionSnapshot};
    use serde_json::Value;

    fn header() -> ReplayHeader {
        ReplayHeader {
            schema_version: REPLAY_SCHEMA_VERSION,
            engine_semantics: "engine-v1".into(),
            execution: ReplayExecutionRef {
                execution_id: "exec-1".into(),
                run_id: "run-0".into(),
            },
            generation: 1,
            feature_decision_catalog_digest: FeatureDecisionCatalogDigest::current(),
            feature_decision_snapshot: FeatureDecisionSnapshot::empty(),
            random_seed: Some(42),
            definition_hash: "definition".into(),
            runtime_profile: None,
            source: "test".into(),
        }
    }

    fn execution() -> ReplayExecutionRef {
        ReplayExecutionRef {
            execution_id: "exec-1".into(),
            run_id: "run-0".into(),
        }
    }

    fn state(status: &str, value: i64) -> ReplayState {
        ReplayState {
            status: status.into(),
            variables: serde_json::from_value(serde_json::json!({"value": value})).unwrap(),
            ..ReplayState::default()
        }
    }

    fn event(sequence: u64, before: &ReplayState, after: &ReplayState) -> ReplayEvent {
        ReplayEvent::from_states(ReplayEventInput {
            sequence,
            transition_id: format!("transition-{sequence}"),
            execution: execution(),
            generation: 1,
            node: Some(format!("node-{sequence}")),
            kind: "node.completed".into(),
            at: format!("2026-09-11T00:00:{:02}Z", sequence % 60),
            before,
            after,
        })
    }

    fn hash_reference(state: &ReplayState) -> String {
        hash_json(&serde_json::to_value(state).unwrap())
    }

    fn patch_test_state() -> ReplayState {
        ReplayState {
            status: "running".into(),
            variables: serde_json::from_value(serde_json::json!({
                "value": 1,
                "nested": {"a/b": {"~key": "old"}},
                "items": [10, 20, 30],
                "remove": true
            }))
            .unwrap(),
            state: serde_json::from_value(serde_json::json!({"current": {"enabled": true}}))
                .unwrap(),
            nodes: serde_json::from_value(serde_json::json!({
                "node-1": {"outputs": ["first", "second"]}
            }))
            .unwrap(),
            metadata: serde_json::from_value(serde_json::json!({"generation": 2, "old": "value"}))
                .unwrap(),
        }
    }

    fn assert_patch_matches_reference(initial: &ReplayState, patch: &JsonPatch) {
        let mut expected = initial.clone();
        let expected_result = apply_patch_to_state_reference(patch, &mut expected, 7);
        let mut actual = initial.clone();
        let actual_result = apply_patch_to_state(patch, &mut actual, 7);
        assert_eq!(actual_result, expected_result, "patch: {patch:?}");
        assert_eq!(actual, expected, "patch: {patch:?}");
    }

    #[test]
    fn replay_streaming_state_hash_matches_the_canonical_reference_corpus() {
        let mut first_order = serde_json::Map::new();
        first_order.insert("z-last".into(), serde_json::json!([true, null, 1.0]));
        first_order.insert(
            "a-first".into(),
            serde_json::json!({"escape": "\u{0}</script>😀\n\"\\", "integer": 7}),
        );
        let mut second_order = serde_json::Map::new();
        second_order.insert(
            "a-first".into(),
            serde_json::json!({"integer": 7, "escape": "\u{0}</script>😀\n\"\\"}),
        );
        second_order.insert("z-last".into(), serde_json::json!([true, null, 1.0]));

        let populated = ReplayState {
            status: "completed".into(),
            variables: serde_json::from_value(serde_json::json!({
                "nested": Value::Object(first_order),
                "largeArray": (0..128).collect::<Vec<_>>(),
                "float": 1e21,
                "negativeZero": -0.0,
                "null": null,
                "false": false
            }))
            .unwrap(),
            state: serde_json::from_value(serde_json::json!({"items": [1, 2, 3]})).unwrap(),
            nodes: serde_json::from_value(serde_json::json!({
                "z-node": {"output": "last"},
                "a-node": {"output": "first"}
            }))
            .unwrap(),
            metadata: serde_json::from_value(serde_json::json!({"revision": 2})).unwrap(),
        };
        let mut permuted = populated.clone();
        permuted
            .variables
            .insert("nested".into(), Value::Object(second_order));
        let states = [ReplayState::default(), populated, permuted];

        for state in &states {
            assert_eq!(state.hash(), hash_reference(state));
        }
        assert_eq!(states[1].hash(), states[2].hash());
    }

    #[test]
    fn replay_in_place_patch_application_matches_the_typed_round_trip_reference() {
        let initial = patch_test_state();
        let mut root_after = serde_json::to_value(&initial).unwrap();
        root_after["status"] = serde_json::json!("completed");
        let cases = [
            JsonPatch {
                operations: vec![
                    PatchOperation::Add {
                        path: "/variables/added".into(),
                        value: serde_json::json!({"x": 1}),
                    },
                    PatchOperation::Replace {
                        path: "/state/current/enabled".into(),
                        old: serde_json::json!(true),
                        value: serde_json::json!(false),
                    },
                    PatchOperation::Remove {
                        path: "/metadata/old".into(),
                        value: serde_json::json!("value"),
                    },
                ],
            },
            JsonPatch {
                operations: vec![PatchOperation::Replace {
                    path: "/variables/nested/a~1b/~0key".into(),
                    old: serde_json::json!("old"),
                    value: serde_json::json!("new"),
                }],
            },
            JsonPatch {
                operations: vec![
                    PatchOperation::Add {
                        path: "/variables/items/1".into(),
                        value: serde_json::json!(15),
                    },
                    PatchOperation::Replace {
                        path: "/variables/items/2".into(),
                        old: serde_json::json!(20),
                        value: serde_json::json!(21),
                    },
                    PatchOperation::Remove {
                        path: "/variables/items/0".into(),
                        value: serde_json::json!(10),
                    },
                ],
            },
            JsonPatch {
                operations: vec![PatchOperation::Add {
                    path: "/variables/items/-".into(),
                    value: serde_json::json!(40),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Replace {
                    path: "/nodes/node-1/outputs/0".into(),
                    old: serde_json::json!("first"),
                    value: serde_json::json!("updated"),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Replace {
                    path: "/variables/value".into(),
                    old: serde_json::json!(2),
                    value: serde_json::json!(3),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Replace {
                    path: "/variables/missing".into(),
                    old: serde_json::json!(1),
                    value: serde_json::json!(2),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Add {
                    path: "/variables/value".into(),
                    value: serde_json::json!(2),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Add {
                    path: "/variables/items/9".into(),
                    value: serde_json::json!(4),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Add {
                    path: "/variables/items/nope".into(),
                    value: serde_json::json!(4),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Add {
                    path: "invalid".into(),
                    value: serde_json::json!(true),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Replace {
                    path: String::new(),
                    old: serde_json::to_value(&initial).unwrap(),
                    value: root_after,
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Replace {
                    path: "/status".into(),
                    old: serde_json::json!("running"),
                    value: serde_json::json!(1),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Add {
                    path: "/unknown".into(),
                    value: serde_json::json!("ignored by typed deserialization"),
                }],
            },
            JsonPatch {
                operations: vec![PatchOperation::Add {
                    path: "/unknown/child".into(),
                    value: serde_json::json!(1),
                }],
            },
            JsonPatch {
                operations: vec![
                    PatchOperation::Replace {
                        path: "/status".into(),
                        old: serde_json::json!("running"),
                        value: serde_json::json!(1),
                    },
                    PatchOperation::Replace {
                        path: "/status".into(),
                        old: serde_json::json!(1),
                        value: serde_json::json!("completed"),
                    },
                ],
            },
            JsonPatch {
                operations: vec![
                    PatchOperation::Add {
                        path: "/variables/items/-".into(),
                        value: serde_json::json!(40),
                    },
                    PatchOperation::Remove {
                        path: "/variables/value".into(),
                        value: serde_json::json!(99),
                    },
                ],
            },
            JsonPatch {
                operations: vec![
                    PatchOperation::Add {
                        path: "/variables/temporary".into(),
                        value: serde_json::json!(true),
                    },
                    PatchOperation::Replace {
                        path: "/variables/value".into(),
                        old: serde_json::json!(99),
                        value: serde_json::json!(2),
                    },
                ],
            },
        ];

        for patch in &cases {
            assert_patch_matches_reference(&initial, patch);
        }
    }

    #[test]
    fn json_patch_round_trips_nested_objects() {
        // Arrange
        let before = serde_json::json!({"a": {"old": 1}, "remove": true});
        let after = serde_json::json!({"a": {"new": 2}, "add": [1, 2]});

        // Act
        let patch = JsonPatch::between(&before, &after);
        let mut actual = before.clone();
        patch.apply(&mut actual).unwrap();

        // Assert
        assert_eq!(actual, after);
        patch.inverse().apply(&mut actual).unwrap();
        assert_eq!(actual, before);
    }

    #[test]
    fn replay_moves_forward_and_backward_with_hashes() {
        // Arrange
        let first = state("running", 0);
        let second = state("running", 1);
        let third = state("completed", 1);

        // Act
        let mut replay = ExecutionReplay::new(header(), first.clone()).unwrap();
        replay
            .append(ReplayEvent::from_states(ReplayEventInput {
                sequence: 0,
                transition_id: "t0".into(),
                execution: execution(),
                generation: 1,
                node: Some("a".into()),
                kind: "node_finished".into(),
                at: "now".into(),
                before: &first,
                after: &second,
            }))
            .unwrap();
        replay
            .append(ReplayEvent::from_states(ReplayEventInput {
                sequence: 1,
                transition_id: "t1".into(),
                execution: execution(),
                generation: 2,
                node: Some("b".into()),
                kind: "workflow_finished".into(),
                at: "now".into(),
                before: &second,
                after: &third,
            }))
            .unwrap();
        let mut cursor = replay.cursor().unwrap();
        cursor.advance().unwrap();
        cursor.advance().unwrap();

        // Assert
        assert_eq!(cursor.state(), &third);
        cursor.previous().unwrap();
        cursor.previous().unwrap();
        assert_eq!(cursor.state(), &first);
    }

    #[test]
    fn append_from_matches_append_for_the_same_event_sequence() {
        let first = state("running", 0);
        let second = state("running", 1);
        let third = state("completed", 2);
        let events = [event(0, &first, &second), event(1, &second, &third)];
        let mut rebuilt = ExecutionReplay::new(header(), first.clone()).unwrap();
        let mut incremental = ExecutionReplay::new(header(), first.clone()).unwrap();
        let mut current = first;

        for item in &events {
            rebuilt.append(item.clone()).unwrap();
            incremental.append_from(&mut current, item.clone()).unwrap();
        }

        assert_eq!(incremental.events, rebuilt.events);
        assert_eq!(current, third);
        assert_eq!(incremental.state_at(2).unwrap(), current);
    }

    #[test]
    fn append_from_leaves_state_and_events_unchanged_on_hash_errors() {
        let initial = state("running", 1);
        let after = state("completed", 2);
        let mut replay = ExecutionReplay::new(header(), initial.clone()).unwrap();
        let mut wrong_before = event(0, &initial, &after);
        wrong_before.before_hash = "tampered".into();
        let mut current = initial.clone();

        let before_error = replay.append_from(&mut current, wrong_before);

        assert!(matches!(
            before_error,
            Err(ReplayError::StateHashMismatch { .. })
        ));
        assert_eq!(current, initial);
        assert!(replay.events.is_empty());

        let mut wrong_after = event(0, &initial, &after);
        wrong_after.after_hash = "tampered".into();
        let after_error = replay.append_from(&mut current, wrong_after);

        assert!(matches!(
            after_error,
            Err(ReplayError::StateHashMismatch { .. })
        ));
        assert_eq!(current, initial);
        assert!(replay.events.is_empty());
    }

    #[test]
    fn snapshot_only_artifacts_cannot_fabricate_history() {
        // Arrange
        let replay = ExecutionReplay::from_snapshot(header(), state("completed", 1)).unwrap();

        // Act
        let mut cursor = replay.cursor().unwrap();

        // Assert
        assert!(matches!(cursor.advance(), Err(ReplayError::NoNext(0))));
        assert!(matches!(cursor.goto(1), Err(ReplayError::SnapshotOnly)));
    }

    #[test]
    fn sequence_and_hash_corruption_are_rejected() {
        // Arrange
        let first = state("running", 0);
        let second = state("running", 1);
        let mut replay = ExecutionReplay::new(header(), first.clone()).unwrap();
        let mut event = ReplayEvent::from_states(ReplayEventInput {
            sequence: 2,
            transition_id: "t0".into(),
            execution: execution(),
            generation: 1,
            node: None,
            kind: "node_finished".into(),
            at: "now".into(),
            before: &first,
            after: &second,
        });

        // Act
        let invalid_sequence = replay.append(event.clone());
        event.sequence = 0;
        event.before_hash = "tampered".into();
        let invalid_hash = replay.append(event);

        // Assert
        assert!(matches!(
            invalid_sequence,
            Err(ReplayError::InvalidSequence { .. })
        ));
        assert!(matches!(
            invalid_hash,
            Err(ReplayError::StateHashMismatch { .. })
        ));
    }

    #[test]
    fn serialized_replay_round_trips() {
        // Arrange
        let replay = ExecutionReplay::from_snapshot(header(), state("completed", 1)).unwrap();

        // Act
        let encoded = serde_json::to_vec(&replay).unwrap();
        let decoded: ExecutionReplay = serde_json::from_slice(&encoded).unwrap();

        // Assert
        assert_eq!(decoded, replay);
    }

    #[test]
    fn replay_migration_preview_is_an_identity_at_the_current_version() {
        let replay = ExecutionReplay::from_snapshot(header(), state("completed", 1)).unwrap();

        let preview = replay.migration_preview().unwrap();

        assert_eq!(preview.from_version, REPLAY_SCHEMA_VERSION);
        assert_eq!(preview.to_version, REPLAY_SCHEMA_VERSION);
        assert!(preview.can_rollback);
    }

    #[test]
    fn replay_migration_gate_rejects_divergent_output() {
        let before = ExecutionReplay::from_snapshot(header(), state("completed", 1)).unwrap();
        let mut after = before.clone();
        after.snapshot.as_mut().unwrap().status = "failed".into();

        let result = ExecutionReplay::assert_migration_deterministic(&before, &after);

        assert!(matches!(result, Err(ReplayError::MigrationDiverged { .. })));
    }

    #[test]
    fn redaction_hides_fields_and_blob_locations_without_changing_hashes() {
        // Arrange
        let state = ReplayState {
            variables: serde_json::from_value(serde_json::json!({
                "token": "secret",
                "payload": {
                    "__flektor_blob__": true,
                    "hash": "sha256:abc",
                    "size": 12,
                    "location": "s3://private/object",
                    "content_type": "application/json"
                }
            }))
            .unwrap(),
            ..state("completed", 1)
        };

        // Act
        let original_hash = state.hash();
        let redacted = state.redacted(&ReplayRedactionPolicy::default());

        // Assert
        assert_eq!(state.hash(), original_hash);
        assert_eq!(redacted.variables["token"], DEFAULT_REDACTED_VALUE);
        assert_eq!(redacted.variables["payload"]["redacted"], true);
        assert!(redacted.variables["payload"].get("location").is_none());
    }

    #[test]
    fn invariants_support_structural_state_checks_and_hashes() {
        // Arrange
        let state = ReplayState {
            metadata: serde_json::from_value(serde_json::json!({"generation": 3})).unwrap(),
            state: serde_json::from_value(serde_json::json!({
                "claims": {"invocation-1": {"fencingToken": 4}}
            }))
            .unwrap(),
            ..state("completed", 1)
        };

        // Act
        state
            .check_invariants(&serde_json::json!({
                "status": "completed",
                "generation": 3,
                "state": {"claims": {"invocation-1": {"fencingToken": 4}}}
            }))
            .unwrap();

        // Assert
        assert!(matches!(
            state.check_invariants(&serde_json::json!({"unknown": true})),
            Err(ReplayError::InvariantFailed { .. })
        ));
    }

    #[test]
    fn replay_validation_rejects_invalid_headers_and_event_shapes() {
        // Arrange
        let invalid_headers = [
            {
                let mut value = header();
                value.schema_version = 2;
                value
            },
            {
                let mut value = header();
                value.engine_semantics.clear();
                value
            },
            {
                let mut value = header();
                value.definition_hash.clear();
                value
            },
            {
                let mut value = header();
                value.source.clear();
                value
            },
            {
                let mut value = header();
                value.execution.execution_id.clear();
                value
            },
            {
                let mut value = header();
                value.execution.run_id.clear();
                value
            },
            {
                let mut value = header();
                value.runtime_profile = Some(ReplayProfileRef::default());
                value
            },
        ];
        let first = state("running", 0);
        let second = state("running", 1);
        let mut invalid_transition = ReplayEvent::from_states(ReplayEventInput {
            sequence: 0,
            transition_id: "transition".into(),
            execution: execution(),
            generation: 1,
            node: None,
            kind: "node_finished".into(),
            at: "now".into(),
            before: &first,
            after: &second,
        });

        // Act
        let header_results = invalid_headers
            .iter()
            .map(ReplayHeader::validate)
            .collect::<Vec<_>>();
        invalid_transition.transition_id.clear();
        let invalid_transition_result = {
            let mut replay = ExecutionReplay::new(header(), first.clone()).unwrap();
            replay.append(invalid_transition)
        };
        let mut invalid_execution = ReplayEvent::from_states(ReplayEventInput {
            sequence: 0,
            transition_id: "transition".into(),
            execution: execution(),
            generation: 1,
            node: None,
            kind: "node_finished".into(),
            at: "now".into(),
            before: &first,
            after: &second,
        });
        invalid_execution.execution.execution_id.clear();
        let invalid_execution_result = {
            let mut replay = ExecutionReplay::new(header(), first.clone()).unwrap();
            replay.append(invalid_execution)
        };
        let mut invalid_kind = ReplayEvent::from_states(ReplayEventInput {
            sequence: 0,
            transition_id: "transition".into(),
            execution: execution(),
            generation: 1,
            node: None,
            kind: "node_finished".into(),
            at: "now".into(),
            before: &first,
            after: &second,
        });
        invalid_kind.kind.clear();
        let invalid_kind_result = {
            let mut replay = ExecutionReplay::new(header(), first).unwrap();
            replay.append(invalid_kind)
        };

        // Assert
        assert!(matches!(
            header_results[0],
            Err(ReplayError::UnsupportedSchema(2))
        ));
        assert!(
            header_results[1..4]
                .iter()
                .all(|result| matches!(result, Err(ReplayError::InvalidHeader(_))))
        );
        assert_eq!(
            header_results[4],
            Err(ReplayError::InvalidHeader("execution.execution_id"))
        );
        assert_eq!(
            header_results[5],
            Err(ReplayError::InvalidHeader("execution.run_id"))
        );
        assert_eq!(
            header_results[6],
            Err(ReplayError::InvalidHeader("runtime_profile"))
        );
        assert_eq!(
            invalid_transition_result,
            Err(ReplayError::InvalidHeader("transition_id"))
        );
        assert_eq!(
            invalid_execution_result,
            Err(ReplayError::InvalidHeader("event.execution_id"))
        );
        assert_eq!(
            invalid_kind_result,
            Err(ReplayError::InvalidHeader("event.kind"))
        );
    }

    #[test]
    fn replay_checkpoints_and_cursor_boundaries_are_checked() {
        // Arrange
        let first = state("running", 0);
        let second = state("running", 1);
        let third = state("completed", 1);
        let mut replay = ExecutionReplay::new(header(), first.clone()).unwrap();
        replay
            .append(ReplayEvent::from_states(ReplayEventInput {
                sequence: 0,
                transition_id: "t0".into(),
                execution: execution(),
                generation: 1,
                node: None,
                kind: "node_finished".into(),
                at: "now".into(),
                before: &first,
                after: &second,
            }))
            .unwrap();
        replay
            .append(ReplayEvent::from_states(ReplayEventInput {
                sequence: 1,
                transition_id: "t1".into(),
                execution: execution(),
                generation: 2,
                node: None,
                kind: "workflow_finished".into(),
                at: "now".into(),
                before: &second,
                after: &third,
            }))
            .unwrap();

        // Act
        let second_checkpoint = ReplayCheckpoint::new(1, second.clone());
        let first_checkpoint = ReplayCheckpoint::new(0, first);
        let checkpoint_result = replay.add_checkpoint(second_checkpoint);
        let sorted_checkpoint_result = replay.add_checkpoint(first_checkpoint);
        let state_at_end = replay.state_at(2);
        let state_past_end = replay.state_at(3);
        let invalid_checkpoint = replay.add_checkpoint(ReplayCheckpoint {
            sequence: 1,
            state: state("running", 99),
            state_hash: "tampered".into(),
        });
        let cursor_results = {
            let mut cursor = replay.cursor().unwrap();
            let initial_position = (
                cursor.position(),
                cursor.sequence(),
                cursor.event().is_none(),
            );
            let first_event = cursor.advance().unwrap().clone();
            let first_event_ref = cursor.event().map(|event| event.transition_id.clone());
            cursor.goto(2).unwrap();
            let previous_state = cursor.previous().unwrap().clone();
            cursor.goto(0).unwrap();
            let no_previous = matches!(cursor.previous(), Err(ReplayError::NoPrevious(0)));
            cursor.goto(2).unwrap();
            let no_next = matches!(cursor.advance(), Err(ReplayError::NoNext(2)));
            (
                initial_position,
                first_event,
                first_event_ref,
                previous_state,
                no_previous,
                no_next,
            )
        };

        // Assert
        assert!(checkpoint_result.is_ok());
        assert!(sorted_checkpoint_result.is_ok());
        assert_eq!(state_at_end, Ok(third));
        assert_eq!(state_past_end, Err(ReplayError::NoNext(2)));
        assert_eq!(cursor_results.0, (0, 0, true));
        assert_eq!(cursor_results.1, second);
        assert_eq!(cursor_results.2, Some("t0".into()));
        assert_eq!(cursor_results.3.status, "running");
        assert!(cursor_results.4);
        assert!(cursor_results.5);
        assert!(matches!(
            invalid_checkpoint,
            Err(ReplayError::StateHashMismatch { sequence: 1, .. })
        ));
        assert_eq!(replay.checkpoints[0].sequence, 0);
    }

    #[test]
    fn json_patches_cover_arrays_roots_escapes_and_preconditions() {
        // Arrange
        let mut target = serde_json::json!({
            "items": [1, 3],
            "a/b": {"~key": "old"},
            "remove": true
        });
        let patch = JsonPatch {
            operations: vec![
                PatchOperation::Add {
                    path: "/items/-".into(),
                    value: 4.into(),
                },
                PatchOperation::Add {
                    path: "/items/1".into(),
                    value: 2.into(),
                },
                PatchOperation::Replace {
                    path: "/a~1b/~0key".into(),
                    old: "old".into(),
                    value: "new".into(),
                },
                PatchOperation::Remove {
                    path: "/remove".into(),
                    value: true.into(),
                },
            ],
        };
        let mut root = serde_json::json!({"old": true});

        // Act
        let patch_result = patch.apply(&mut target);
        let root_replace = JsonPatch {
            operations: vec![PatchOperation::Replace {
                path: String::new(),
                old: root.clone(),
                value: serde_json::json!({"new": true}),
            }],
        };
        let root_result = root_replace.apply(&mut root);
        let equal_patch = JsonPatch::between(&serde_json::json!(1), &serde_json::json!(1));
        let existing_path = JsonPatch {
            operations: vec![PatchOperation::Add {
                path: "/new".into(),
                value: 1.into(),
            }],
        }
        .apply(&mut serde_json::json!({"new": true}));
        let missing_path = JsonPatch {
            operations: vec![PatchOperation::Replace {
                path: "/missing".into(),
                old: 1.into(),
                value: 2.into(),
            }],
        }
        .apply(&mut serde_json::json!({}));
        let invalid_pointer = JsonPatch {
            operations: vec![PatchOperation::Add {
                path: "invalid".into(),
                value: 1.into(),
            }],
        }
        .apply(&mut serde_json::json!({}));
        let invalid_escape = JsonPatch {
            operations: vec![PatchOperation::Add {
                path: "/bad~2escape".into(),
                value: 1.into(),
            }],
        }
        .apply(&mut serde_json::json!({}));

        // Assert
        assert_eq!(patch_result, Ok(()));
        assert_eq!(
            target,
            serde_json::json!({"items": [1, 2, 3, 4], "a/b": {"~key": "new"}})
        );
        assert_eq!(root_result, Ok(()));
        assert_eq!(root, serde_json::json!({"new": true}));
        assert!(equal_patch.operations.is_empty());
        assert_eq!(
            existing_path,
            Err(ReplayError::ExistingPath {
                path: "/new".into()
            })
        );
        assert_eq!(
            missing_path,
            Err(ReplayError::MissingPath {
                path: "/missing".into()
            })
        );
        assert_eq!(
            invalid_pointer,
            Err(ReplayError::InvalidPointer("invalid".into()))
        );
        assert_eq!(
            invalid_escape,
            Err(ReplayError::InvalidPointer("/bad~2escape".into()))
        );
    }

    #[test]
    fn json_patches_reject_invalid_array_operations_and_preconditions() {
        // Arrange
        let mut array = serde_json::json!([1, 2]);
        let mut object = serde_json::json!({"value": 1});

        // Act
        let invalid_insert = JsonPatch {
            operations: vec![PatchOperation::Add {
                path: "/4".into(),
                value: 3.into(),
            }],
        }
        .apply(&mut array);
        let invalid_index = JsonPatch {
            operations: vec![PatchOperation::Add {
                path: "/nope".into(),
                value: 3.into(),
            }],
        }
        .apply(&mut array);
        let invalid_replace = JsonPatch {
            operations: vec![PatchOperation::Replace {
                path: "/3".into(),
                old: 1.into(),
                value: 3.into(),
            }],
        }
        .apply(&mut array);
        let invalid_remove = JsonPatch {
            operations: vec![PatchOperation::Remove {
                path: "/3".into(),
                value: 1.into(),
            }],
        }
        .apply(&mut array);
        let precondition = JsonPatch {
            operations: vec![PatchOperation::Replace {
                path: "/value".into(),
                old: 2.into(),
                value: 3.into(),
            }],
        }
        .apply(&mut object);
        let remove_root = JsonPatch {
            operations: vec![PatchOperation::Remove {
                path: String::new(),
                value: object.clone(),
            }],
        }
        .apply(&mut object);
        let nested_missing = JsonPatch {
            operations: vec![PatchOperation::Add {
                path: "/missing/value".into(),
                value: 1.into(),
            }],
        }
        .apply(&mut serde_json::json!({}));
        let non_container = JsonPatch {
            operations: vec![PatchOperation::Add {
                path: "/value/nested".into(),
                value: 1.into(),
            }],
        }
        .apply(&mut serde_json::json!({"value": true}));

        // Assert
        assert!(matches!(
            invalid_insert,
            Err(ReplayError::InvalidArrayIndex { index, .. }) if index == "4"
        ));
        assert!(matches!(
            invalid_index,
            Err(ReplayError::InvalidArrayIndex { index, .. }) if index == "nope"
        ));
        assert_eq!(
            invalid_replace,
            Err(ReplayError::MissingPath { path: "/3".into() })
        );
        assert_eq!(
            invalid_remove,
            Err(ReplayError::MissingPath { path: "/3".into() })
        );
        assert_eq!(
            precondition,
            Err(ReplayError::PatchPrecondition {
                path: "/value".into()
            })
        );
        assert_eq!(remove_root, Err(ReplayError::RemoveRoot));
        assert_eq!(
            nested_missing,
            Err(ReplayError::MissingPath {
                path: "/missing/value".into()
            })
        );
        assert_eq!(
            non_container,
            Err(ReplayError::MissingPath {
                path: "/value/nested".into()
            })
        );
    }

    #[test]
    fn replay_reports_patch_failures_missing_history_and_invalid_invariants() {
        // Arrange
        let first = state("running", 0);
        let second = state("running", 1);
        let mut replay = ExecutionReplay::new(header(), first.clone()).unwrap();
        let mut invalid_event = ReplayEvent::from_states(ReplayEventInput {
            sequence: 0,
            transition_id: "t0".into(),
            execution: execution(),
            generation: 1,
            node: None,
            kind: "node_finished".into(),
            at: "now".into(),
            before: &first,
            after: &second,
        });
        invalid_event.forward = JsonPatch {
            operations: vec![PatchOperation::Replace {
                path: "/status".into(),
                old: "running".into(),
                value: 1.into(),
            }],
        };
        invalid_event.before_hash = first.hash();
        let mut missing_inverse_replay = ExecutionReplay::new(header(), first.clone()).unwrap();
        let mut missing_inverse_event = ReplayEvent::from_states(ReplayEventInput {
            sequence: 0,
            transition_id: "t0".into(),
            execution: execution(),
            generation: 1,
            node: None,
            kind: "node_finished".into(),
            at: "now".into(),
            before: &first,
            after: &second,
        });
        missing_inverse_event.inverse.operations.clear();

        // Act
        let patch_failure = replay.append(invalid_event);
        missing_inverse_replay
            .append(missing_inverse_event)
            .unwrap();
        let mut cursor = missing_inverse_replay.cursor().unwrap();
        cursor.advance().unwrap();
        let missing_inverse = cursor.previous();
        let non_object_invariants = first.check_invariants(&serde_json::json!(true));
        let mismatched_invariants =
            first.check_invariants(&serde_json::json!({"variables": {"value": 9}}));
        let array_invariants = ReplayState {
            metadata: serde_json::Map::from_iter([("items".into(), serde_json::json!([1, 2]))]),
            ..first.clone()
        }
        .check_invariants(&serde_json::json!({"metadata": {"items": [1, 2]}}));
        let missing_initial = ExecutionReplay {
            header: header(),
            initial: None,
            snapshot: None,
            checkpoints: Vec::new(),
            events: Vec::new(),
        };
        let missing_state = missing_initial.state_at(0);
        let missing_cursor = missing_initial.cursor();
        let snapshot_append = {
            let mut snapshot = ExecutionReplay::from_snapshot(header(), first).unwrap();
            snapshot.append(ReplayEvent::from_states(ReplayEventInput {
                sequence: 0,
                transition_id: "t0".into(),
                execution: execution(),
                generation: 1,
                node: None,
                kind: "node_finished".into(),
                at: "now".into(),
                before: &second,
                after: &second,
            }))
        };

        // Assert
        assert!(matches!(
            patch_failure,
            Err(ReplayError::PatchFailed { sequence: 0, .. })
        ));
        assert_eq!(missing_inverse, Err(ReplayError::MissingInverse(0)));
        assert!(matches!(
            non_object_invariants,
            Err(ReplayError::InvariantFailed { .. })
        ));
        assert!(matches!(
            mismatched_invariants,
            Err(ReplayError::InvariantFailed { path, .. }) if path == "variables"
        ));
        assert!(array_invariants.is_ok());
        assert_eq!(missing_state, Err(ReplayError::MissingInitialState));
        assert!(matches!(
            missing_cursor,
            Err(ReplayError::MissingInitialState)
        ));
        assert_eq!(snapshot_append, Err(ReplayError::MissingInitialState));
    }
}
