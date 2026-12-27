use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::context::{EntityRef, ExecutionRef};
use crate::domain::error::CoreError;
use crate::domain::state::FencingToken;
use crate::domain::state::kv::patch;
use crate::domain::utils::JsonMap;
use crate::domain::utils::{Component, MAX_DEPTH};
use crate::domain::workflow::{DepthError, LimitMode, LimitSet};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Namespace assigned to a durable key-value state entry.
pub enum StateNamespace {
    /// State owned by the workflow or its consumer.
    User,
    /// State owned by the named extension.
    Extension {
        /// Extension identifier that owns this state namespace.
        id: String,
    },
    /// State reserved for engine-owned values.
    Engine,
}

impl StateNamespace {
    /// Validates the namespace identifier when one is required.
    pub fn validate(&self) -> Result<(), CoreError> {
        if let Self::Extension { id } = self {
            Component::validate_bounded(id, "extension state namespace", 256)?;
        }
        Ok(())
    }

    /// Returns whether external workflow code may mutate this namespace.
    pub fn is_external_writable(&self) -> bool {
        matches!(self, Self::User | Self::Extension { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
/// Validated namespace and name identifying one durable state value.
pub struct StateKey {
    /// Namespace that owns the value.
    pub namespace: StateNamespace,
    /// Key name within the namespace.
    pub name: String,
}

impl StateKey {
    /// Maximum UTF-8 byte length allowed for a state key name.
    pub const MAX_NAME_LEN: usize = 256;

    /// Creates and validates a namespaced state key.
    pub fn new(namespace: StateNamespace, name: impl Into<String>) -> Result<Self, CoreError> {
        let key = Self {
            namespace,
            name: name.into(),
        };
        key.validate()?;
        Ok(key)
    }

    /// Creates a key in the user-owned namespace.
    pub fn user(name: impl Into<String>) -> Result<Self, CoreError> {
        Self::new(StateNamespace::User, name)
    }

    /// Creates a key in the named extension's namespace.
    pub fn extension(
        extension_id: impl Into<String>,
        name: impl Into<String>,
    ) -> Result<Self, CoreError> {
        Self::new(
            StateNamespace::Extension {
                id: extension_id.into(),
            },
            name,
        )
    }

    /// Creates a key in the engine-owned namespace.
    pub fn engine(name: impl Into<String>) -> Result<Self, CoreError> {
        Self::new(StateNamespace::Engine, name)
    }

    /// Validates the namespace and bounded key name.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.namespace.validate()?;
        Component::validate_bounded(&self.name, "state key", Self::MAX_NAME_LEN)
    }

    /// Returns whether external workflow code may mutate this key.
    pub fn is_external_writable(&self) -> bool {
        self.namespace.is_external_writable()
    }
}

impl Display for StateKey {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match &self.namespace {
            StateNamespace::User => write!(formatter, "user:{}", self.name),
            StateNamespace::Extension { id } => write!(formatter, "extension:{id}/{}", self.name),
            StateNamespace::Engine => write!(formatter, "engine:{}", self.name),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "camelCase")]
/// Amount of state values loaded into an execution snapshot.
pub enum StateHydration {
    #[default]
    /// Loads all state entries subject to the configured engine limits.
    Eager,
    /// Loads state values up to a byte bound.
    Bounded {
        /// Maximum encoded value bytes to hydrate.
        bytes: usize,
    },
    /// Loads only the key inventory and fetches values on demand.
    KeysOnly,
}

impl StateHydration {
    /// Applies the hydration mode and engine limits to compute its byte bound.
    pub fn effective_bytes(self, limits: &LimitSet) -> Option<usize> {
        match self {
            Self::Eager => None,
            Self::Bounded { bytes } => {
                Some(bytes.min(limits.state_bytes).min(limits.transport_bytes))
            }
            Self::KeysOnly => Some(0),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// State values loaded for an execution, with completeness and revision metadata.
pub struct HydratedState {
    values: BTreeMap<StateKey, StateEntry>,
    known_keys: BTreeSet<StateKey>,
    partial: bool,
    partial_keys: bool,
    revision: i64,
    hydrated_bytes: usize,
}

impl HydratedState {
    /// Builds a hydrated state view and computes its encoded value size.
    pub fn from_parts(
        values: BTreeMap<StateKey, StateEntry>,
        known_keys: BTreeSet<StateKey>,
        partial: bool,
        partial_keys: bool,
        revision: i64,
    ) -> Result<Self, CoreError> {
        let hydrated_bytes = StateEntry::encoded_state_bytes(&values);
        Ok(Self {
            values,
            known_keys,
            partial,
            partial_keys,
            revision,
            hydrated_bytes,
        })
    }

    /// Returns all values currently loaded into this view.
    pub fn values(&self) -> &BTreeMap<StateKey, StateEntry> {
        &self.values
    }

    /// Returns keys known to exist, including keys whose values were not loaded.
    pub fn known_keys(&self) -> &BTreeSet<StateKey> {
        &self.known_keys
    }

    /// Returns a loaded entry without initiating a fetch.
    pub fn get_loaded(&self, key: &StateKey) -> Option<&StateEntry> {
        self.values.get(key)
    }

    /// Returns whether the key exists in the known key inventory.
    pub fn contains_key(&self, key: &StateKey) -> bool {
        self.known_keys.contains(key)
    }

    /// Returns whether a partial hydration view needs to fetch this key.
    pub fn needs_fetch(&self, key: &StateKey) -> bool {
        self.partial
            && !self.values.contains_key(key)
            && (self.partial_keys || self.known_keys.contains(key))
    }

    /// Returns a loaded value or an error when it has not been hydrated.
    pub fn require_loaded(&self, key: &StateKey) -> Result<&StateEntry, CoreError> {
        self.values
            .get(key)
            .ok_or_else(|| CoreError::StateKeyNotHydrated {
                key: key.to_string(),
            })
    }

    /// Returns whether the value set is incomplete.
    pub const fn partial(&self) -> bool {
        self.partial
    }

    /// Returns whether the key inventory is incomplete.
    pub const fn partial_keys(&self) -> bool {
        self.partial_keys
    }

    /// Returns the durable revision represented by this view.
    pub const fn revision(&self) -> i64 {
        self.revision
    }

    /// Returns the encoded bytes currently loaded.
    pub const fn hydrated_bytes(&self) -> usize {
        self.hydrated_bytes
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Durable JSON value and the revision and timestamp at which it was written.
pub struct StateEntry {
    /// JSON value stored for the state key.
    pub value: Value,
    /// Revision assigned to the latest write.
    pub revision: i64,
    /// UTC time when the value was last updated.
    pub updated_at: DateTime<Utc>,
}

/// Optional entry returned by a state lookup.
pub type StateLookup = Option<StateEntry>;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Workflow identity that scopes shared workflow state.
pub struct WorkflowStateScope {
    /// Product namespace.
    pub namespace: String,
    /// Environment within the namespace.
    pub environment: String,
    /// Stable workflow identifier.
    pub workflow_id: String,
}

impl WorkflowStateScope {
    /// Validates each bounded workflow scope identifier.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.namespace, "namespace", 256)?;
        Component::validate_bounded(&self.environment, "environment", 256)?;
        Component::validate_bounded(&self.workflow_id, "workflow id", 256)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Namespace identity that scopes shared state across workflows.
pub struct NamespaceStateScope {
    /// Product namespace.
    pub namespace: String,
    /// Environment within the namespace.
    pub environment: String,
    /// Shared state namespace name.
    pub name: String,
}

impl NamespaceStateScope {
    /// Validates each bounded shared namespace identifier.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.namespace, "namespace", 256)?;
        Component::validate_bounded(&self.environment, "environment", 256)?;
        Component::validate_bounded(&self.name, "state namespace", 256)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Selector used by authoring APIs to choose a state scope.
pub enum StateScopeSelector {
    /// State owned by one execution.
    Execution,
    /// State shared by executions descended from one root execution.
    RootExecution,
    /// State owned by one entity.
    Entity,
    /// State shared by one workflow identity.
    Workflow,
    /// State shared by a namespace and environment.
    Namespace,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "scope")]
/// Concrete owner of a durable state entry.
pub enum StateScope {
    /// State private to one execution.
    Execution(ExecutionRef),
    /// State shared by descendants of one root execution.
    RootExecution(ExecutionRef),
    /// State protected by an entity fencing token.
    Entity(EntityRef),
    /// State shared by a workflow identity.
    Workflow(WorkflowStateScope),
    /// State shared by a namespace and environment.
    Namespace(NamespaceStateScope),
}

impl StateScope {
    /// Validates the identity carried by this state scope.
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Execution(execution) | Self::RootExecution(execution) => execution.validate(),
            Self::Entity(entity) => entity.validate(),
            Self::Workflow(scope) => scope.validate(),
            Self::Namespace(scope) => scope.validate(),
        }
    }

    /// Returns the entity identity when this is an entity-scoped value.
    pub fn entity(&self) -> Option<&EntityRef> {
        match self {
            Self::Entity(entity) => Some(entity),
            Self::Execution(_)
            | Self::RootExecution(_)
            | Self::Workflow(_)
            | Self::Namespace(_) => None,
        }
    }

    /// Returns whether this scope is shared across multiple executions.
    pub const fn is_shared(&self) -> bool {
        matches!(self, Self::Workflow(_) | Self::Namespace(_))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Pairing of a concrete state owner and key.
pub struct ScopedStateKey {
    /// Execution, entity, workflow, or namespace that owns the value.
    pub scope: StateScope,
    /// Key within the owner's namespace.
    pub key: StateKey,
}

impl ScopedStateKey {
    /// Validates both the owner identity and key namespace.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.key.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Result of a state write, including whether its value changed.
pub struct StateDiff {
    /// Whether the write changed the stored value.
    pub changed: bool,
    /// Previous JSON value, if the key existed.
    pub previous: Option<Value>,
    /// Revision assigned after the operation.
    pub revision: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Request to fetch one state key at an expected revision.
pub struct StateFetchRequest {
    /// Owner of the requested key.
    pub scope: StateScope,
    /// Key whose value should be loaded.
    pub key: StateKey,
    /// Snapshot revision from which the read was requested.
    pub revision: i64,
}

impl StateFetchRequest {
    /// Validates the owner, key, and nonnegative snapshot revision.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.key.validate()?;
        if self.revision < 0 {
            return Err(CoreError::InvalidCommand {
                reason: "state revision must not be negative".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
/// Atomic state operation applied within one state mutation.
pub enum StateOperation {
    /// Creates or replaces one value, optionally guarded by its expected revision.
    Set {
        /// Key to create or replace.
        key: StateKey,
        /// New value to store.
        value: Value,
        /// Optional revision required for the update to succeed.
        expected_revision: Option<i64>,
    },
    /// Merges fields into an existing JSON object, optionally guarded by its revision.
    Patch {
        /// Key whose JSON object should be merged.
        key: StateKey,
        /// Shallow JSON object fields to apply.
        patch: JsonMap,
        /// Optional revision required for the update to succeed.
        expected_revision: Option<i64>,
    },
    /// Removes one key, optionally guarded by its expected revision.
    Clear {
        /// Key to remove.
        key: StateKey,
        /// Optional revision required for the removal to succeed.
        expected_revision: Option<i64>,
    },
    /// Removes every key from a writable namespace.
    ClearAll {
        /// Writable namespace whose keys should be removed.
        namespace: StateNamespace,
    },
}

impl StateOperation {
    /// Returns the touched key, or `None` for a namespace-wide clear.
    pub fn key(&self) -> Option<&StateKey> {
        match self {
            Self::Set { key, .. } | Self::Patch { key, .. } | Self::Clear { key, .. } => Some(key),
            Self::ClearAll { .. } => None,
        }
    }

    fn expected_revision(&self) -> Option<i64> {
        match self {
            Self::Set {
                expected_revision, ..
            }
            | Self::Patch {
                expected_revision, ..
            }
            | Self::Clear {
                expected_revision, ..
            } => *expected_revision,
            Self::ClearAll { .. } => None,
        }
    }

    /// Validates the key namespace, JSON depth, and expected revision.
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Set { key, value, .. } => {
                key.validate()?;
                DepthError::guard_depth(value).map_err(|error| CoreError::PayloadTooDeep {
                    limit: "maxDepth".into(),
                    measured: error.max_depth.saturating_add(1),
                    max: MAX_DEPTH,
                })?;
            }
            Self::Patch { key, patch, .. } => {
                key.validate()?;
                let value = Value::Object(patch.clone());
                DepthError::guard_depth(&value).map_err(|error| CoreError::PayloadTooDeep {
                    limit: "maxDepth".into(),
                    measured: error.max_depth.saturating_add(1),
                    max: MAX_DEPTH,
                })?;
            }
            Self::Clear { key, .. } => key.validate()?,
            Self::ClearAll { namespace } => namespace.validate()?,
        }
        if self
            .expected_revision()
            .is_some_and(|revision| revision < 0)
        {
            return Err(CoreError::InvalidCommand {
                reason: "state expected_revision must not be negative".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Atomic collection of state operations for one owner.
pub struct StateMutation {
    /// Owner whose state is being changed.
    pub scope: StateScope,
    /// Ordered operations applied as one mutation.
    pub operations: Vec<StateOperation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Fencing token required for entity-owned state.
    pub fencing_token: Option<FencingToken>,
}

impl StateMutation {
    /// Turns a revision conflict of this mutation into a state conflict.
    ///
    /// A store that applies the mutation inside a transition commit returns this error, because the
    /// engine repeats a commit after an execution conflict and the state revision stays the same.
    #[must_use]
    pub fn commit_error(&self, error: CoreError) -> CoreError {
        let CoreError::ExecutionConflict = error else {
            return error;
        };
        let key = self
            .operations
            .iter()
            .find_map(StateOperation::key)
            .map_or_else(String::new, |key| key.name.clone());
        CoreError::StateConflict {
            key,
            expected: None,
            actual: None,
        }
    }

    /// Validates the mutation, writable namespaces, and entity fencing requirements.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        if self.scope.entity().is_some() && self.fencing_token.is_none() {
            return Err(CoreError::InvalidFencing);
        }
        for operation in &self.operations {
            operation.validate()?;
            if let Some(key) = operation.key()
                && !key.is_external_writable()
            {
                return Err(CoreError::PolicyRejected {
                    reason: format!(
                        "state namespace is reserved for the engine: {key}",
                        key = "<redacted>"
                    ),
                });
            }
            if let StateOperation::ClearAll { namespace } = operation
                && !namespace.is_external_writable()
            {
                return Err(CoreError::PolicyRejected {
                    reason: "state namespace is reserved for the engine".into(),
                });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Full state snapshot persisted for one owner at a specific revision.
pub struct StateCommit {
    /// Owner whose state is committed.
    pub scope: StateScope,
    /// Revision represented by this snapshot.
    pub revision: i64,
    #[serde(with = "state_entries_serde")]
    /// All state entries present after the commit.
    pub entries: BTreeMap<StateKey, StateEntry>,
}

/// Entries one state mutation wrote or removed, with the scope revision after it.
///
/// Adapters build it without reading the rest of the scope, so its cost does not grow with the
/// number of entries the scope holds. [`StateCommit`] stays the full-scope result of `apply`.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq)]
pub struct StateTouched {
    /// Owner whose state was mutated.
    pub scope: StateScope,
    /// Scope revision after the mutation, as `apply` reports it.
    pub revision: i64,
    /// Final entry of each key the mutation set or patched and left in place.
    pub written: BTreeMap<StateKey, StateEntry>,
    /// Keys the mutation cleared one by one and did not write again.
    pub removed: BTreeSet<StateKey>,
    /// Namespaces the mutation cleared as a whole; later writes appear in `written`.
    pub cleared_namespaces: BTreeSet<StateNamespace>,
}

impl StateTouched {
    /// Projects a full commit onto the keys `operations` touched, in operation order.
    pub fn from_commit(operations: &[StateOperation], commit: StateCommit) -> Self {
        let mut written = BTreeSet::new();
        let mut removed = BTreeSet::new();
        let mut cleared_namespaces = BTreeSet::new();
        for operation in operations {
            match operation {
                StateOperation::Set { key, .. } | StateOperation::Patch { key, .. } => {
                    removed.remove(key);
                    written.insert(key.clone());
                }
                StateOperation::Clear { key, .. } => {
                    written.remove(key);
                    removed.insert(key.clone());
                }
                StateOperation::ClearAll { namespace } => {
                    written.retain(|key: &StateKey| &key.namespace != namespace);
                    removed.retain(|key: &StateKey| &key.namespace != namespace);
                    cleared_namespaces.insert(namespace.clone());
                }
            }
        }
        let StateCommit {
            scope,
            revision,
            mut entries,
        } = commit;
        let written = written
            .into_iter()
            .filter_map(|key| entries.remove(&key).map(|entry| (key, entry)))
            .collect();
        Self {
            scope,
            revision,
            written,
            removed,
            cleared_namespaces,
        }
    }
}

/// Serde adapter that encodes state entries as an ordered list of key/value pairs.
pub mod state_entries_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::domain::state::{StateEntry, StateKey};
    use std::collections::BTreeMap;

    /// Serializes state entries in deterministic key order.
    pub fn serialize<S>(
        entries: &BTreeMap<StateKey, StateEntry>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        entries.iter().collect::<Vec<_>>().serialize(serializer)
    }

    /// Deserializes state entries and reconstructs their key map.
    pub fn deserialize<'de, D>(deserializer: D) -> Result<BTreeMap<StateKey, StateEntry>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let entries = Vec::<(StateKey, StateEntry)>::deserialize(deserializer)?;
        Ok(entries.into_iter().collect())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Page of state keys returned by bounded enumeration.
pub struct StateKeyPage {
    /// Keys included in this page.
    pub keys: Vec<StateKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// First key for the next page, when more keys remain.
    pub next: Option<StateKey>,
}

impl StateMutation {
    /// Validates mutation size against per-scope key limits.
    pub fn validate_mutation_limits(
        mutation: &StateMutation,
        limits: &LimitSet,
    ) -> Result<(), CoreError> {
        StateMutation::validate_scoped_mutation_limits(mutation, limits)
    }

    /// Validates mutation size using shared or execution-scoped limits.
    pub fn validate_scoped_mutation_limits(
        mutation: &StateMutation,
        limits: &LimitSet,
    ) -> Result<(), CoreError> {
        mutation.validate()?;
        let key_limit = if mutation.scope.is_shared() {
            limits.shared_state_keys
        } else {
            limits.state_keys
        };
        if mutation.operations.len() > key_limit && limits.mode == LimitMode::Enforce {
            return Err(CoreError::PayloadTooLarge {
                limit: if mutation.scope.is_shared() {
                    "sharedStateKeys"
                } else {
                    "stateKeys"
                }
                .into(),
                measured: mutation.operations.len(),
                max: key_limit,
                offloadable: false,
            });
        }
        Ok(())
    }

    /// Returns the conditional revision for an operation, when present.
    pub fn operation_expected_revision(operation: &StateOperation) -> Option<i64> {
        operation.expected_revision()
    }

    /// Returns the distinct keys touched by the mutation.
    pub fn mutation_keys(mutation: &StateMutation) -> BTreeSet<StateKey> {
        mutation
            .operations
            .iter()
            .filter_map(StateOperation::key)
            .cloned()
            .collect()
    }
}

impl StateEntry {
    /// Validates key count, value size, and encoded size using execution-scoped limits.
    pub fn validate_state_limits(
        state: &BTreeMap<StateKey, StateEntry>,
        limits: &LimitSet,
    ) -> Result<usize, CoreError> {
        StateEntry::validate_state_limits_with(state, limits, false)
    }

    /// Validates key count, value size, and encoded size using the selected scope limits.
    /// Validates shared key, value, and encoded-byte limits for one scope.
    pub fn validate_scoped_state_limits(
        state: &BTreeMap<StateKey, StateEntry>,
        limits: &LimitSet,
        scope: &StateScope,
    ) -> Result<usize, CoreError> {
        StateEntry::validate_state_limits_with(state, limits, scope.is_shared())
    }

    fn validate_state_limits_with(
        state: &BTreeMap<StateKey, StateEntry>,
        limits: &LimitSet,
        shared: bool,
    ) -> Result<usize, CoreError> {
        let key_limit = if shared {
            limits.shared_state_keys
        } else {
            limits.state_keys
        };
        let value_limit = if shared {
            limits.shared_state_value_bytes
        } else {
            limits.state_value_bytes
        };
        StateEntry::enforce_state_key_limit(state, limits, shared, key_limit)?;
        StateEntry::enforce_state_value_limit(state, limits, shared, value_limit)?;
        let bytes = StateEntry::encoded_state_bytes(state);
        StateEntry::enforce_state_bytes_limit(bytes, limits)?;
        Ok(bytes)
    }

    fn enforce_state_key_limit(
        state: &BTreeMap<StateKey, StateEntry>,
        limits: &LimitSet,
        shared: bool,
        key_limit: usize,
    ) -> Result<(), CoreError> {
        if state.len() > key_limit && limits.mode == LimitMode::Enforce {
            return Err(CoreError::PayloadTooLarge {
                limit: if shared {
                    "sharedStateKeys"
                } else {
                    "stateKeys"
                }
                .into(),
                measured: state.len(),
                max: key_limit,
                offloadable: false,
            });
        }
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    fn enforce_state_value_limit(
        state: &BTreeMap<StateKey, StateEntry>,
        limits: &LimitSet,
        shared: bool,
        value_limit: usize,
    ) -> Result<(), CoreError> {
        for entry in state.values() {
            let bytes = serde_json::to_vec(&entry.value)
                .expect("JSON values are serializable")
                .len();
            if bytes > value_limit && limits.mode == LimitMode::Enforce {
                return Err(CoreError::PayloadTooLarge {
                    limit: if shared {
                        "sharedStateValueBytes"
                    } else {
                        "stateValueBytes"
                    }
                    .into(),
                    measured: bytes,
                    max: value_limit,
                    offloadable: true,
                });
            }
        }
        Ok(())
    }

    fn enforce_state_bytes_limit(bytes: usize, limits: &LimitSet) -> Result<(), CoreError> {
        if bytes > limits.state_bytes && limits.mode == LimitMode::Enforce {
            return Err(CoreError::PayloadTooLarge {
                limit: "stateBytes".into(),
                measured: bytes,
                max: limits.state_bytes,
                offloadable: true,
            });
        }
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    /// Returns the encoded byte size of all stored state entries.
    pub fn encoded_state_bytes(state: &BTreeMap<StateKey, StateEntry>) -> usize {
        let entries = state
            .iter()
            .map(|(key, entry)| serde_json::json!({ "key": key, "entry": entry }))
            .collect::<Vec<_>>();
        serde_json::to_vec(&entries)
            .expect("JSON values are serializable")
            .len()
    }

    /// Applies a shallow object patch and creates an object when the value is absent.
    pub fn apply_patch(value: Option<&Value>, changes: &JsonMap) -> Result<Value, CoreError> {
        patch::apply_patch(value, changes)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::EntityKey;
    use crate::domain::state::{
        BTreeMap, BTreeSet, CoreError, DateTime, EntityRef, ExecutionRef, HydratedState, LimitMode,
        LimitSet, MAX_DEPTH, NamespaceStateScope, ScopedStateKey, StateCommit, StateDiff,
        StateEntry, StateFetchRequest, StateHydration, StateLookup, StateMutation, StateOperation,
        StateScope, StateScopeSelector, StateTouched, Utc, Value, WorkflowStateScope,
    };
    use crate::domain::state::{StateKey, StateNamespace};
    use crate::domain::utils::JsonMap;
    use proptest::prelude::prop;
    use proptest::prelude::{any, prop_assert_eq, proptest};

    use serde_json::json;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(seconds, 0).expect("valid timestamp")
    }

    fn entry(value: Value) -> StateEntry {
        StateEntry {
            value,
            revision: 1,
            updated_at: at(0),
        }
    }

    fn touched_commit(entries: &[(&str, i64)]) -> StateCommit {
        StateCommit {
            scope: execution_scope(),
            revision: entries
                .iter()
                .map(|(_, revision)| *revision)
                .max()
                .unwrap_or(0),
            entries: entries
                .iter()
                .map(|(name, revision)| {
                    (
                        StateKey::user(*name).expect("key"),
                        StateEntry {
                            value: json!(name),
                            revision: *revision,
                            updated_at: at(0),
                        },
                    )
                })
                .collect(),
        }
    }

    fn set(name: &str) -> StateOperation {
        StateOperation::Set {
            key: StateKey::user(name).expect("key"),
            value: json!(name),
            expected_revision: None,
        }
    }

    fn clear(name: &str) -> StateOperation {
        StateOperation::Clear {
            key: StateKey::user(name).expect("key"),
            expected_revision: None,
        }
    }

    #[test]
    fn touched_projection_keeps_only_the_written_keys() {
        // Arrange
        let commit = touched_commit(&[("a", 1), ("b", 2), ("c", 3)]);

        // Act
        let touched = StateTouched::from_commit(&[set("b")], commit);

        // Assert
        assert_eq!(touched.revision, 3);
        assert_eq!(
            touched.written.keys().collect::<Vec<_>>(),
            vec![&StateKey::user("b").expect("key")]
        );
        assert!(touched.removed.is_empty());
        assert!(touched.cleared_namespaces.is_empty());
    }

    #[test]
    fn touched_projection_lets_the_last_operation_on_a_key_win() {
        // Arrange
        let commit = touched_commit(&[("a", 1)]);
        let operations = [set("a"), clear("a"), clear("b"), set("b")];

        // Act
        let touched = StateTouched::from_commit(&operations, commit);

        // Assert
        assert!(
            !touched
                .written
                .contains_key(&StateKey::user("b").expect("key"))
        );
        assert_eq!(
            touched.removed.iter().collect::<Vec<_>>(),
            vec![&StateKey::user("a").expect("key")]
        );
    }

    #[test]
    fn touched_projection_records_a_namespace_clear_and_later_writes() {
        // Arrange
        let namespace = StateKey::user("a").expect("key").namespace;
        let commit = touched_commit(&[("b", 4)]);
        let operations = [
            set("a"),
            clear("c"),
            StateOperation::ClearAll {
                namespace: namespace.clone(),
            },
            set("b"),
        ];

        // Act
        let touched = StateTouched::from_commit(&operations, commit);

        // Assert
        assert!(touched.cleared_namespaces.contains(&namespace));
        assert!(touched.removed.is_empty());
        assert_eq!(touched.written.len(), 1);
    }

    fn execution_scope() -> StateScope {
        StateScope::Execution(ExecutionRef::new("exec", "run").expect("execution"))
    }

    fn workflow_scope() -> StateScope {
        StateScope::Workflow(WorkflowStateScope {
            namespace: "ns".into(),
            environment: "prod".into(),
            workflow_id: "orders".into(),
        })
    }

    fn entity_scope() -> StateScope {
        StateScope::Entity(
            EntityRef::new(
                "org",
                "proj",
                "ns",
                "prod",
                "carts",
                EntityKey::new("cart-1").expect("key"),
            )
            .expect("entity"),
        )
    }

    fn enforcing() -> LimitSet {
        LimitSet::default().with_mode(LimitMode::Enforce)
    }

    #[test]
    fn every_conditional_operation_reports_its_expected_revision() {
        // Arrange
        let key = StateKey::user("a").expect("key");
        let patch = StateOperation::Patch {
            key: key.clone(),
            patch: JsonMap::new(),
            expected_revision: Some(3),
        };
        let clear = StateOperation::Clear {
            key: key.clone(),
            expected_revision: Some(4),
        };
        let clear_all = StateOperation::ClearAll {
            namespace: StateNamespace::User,
        };
        let negative = StateOperation::Clear {
            key,
            expected_revision: Some(-1),
        };

        // Act
        let revisions = [
            StateMutation::operation_expected_revision(&patch),
            StateMutation::operation_expected_revision(&clear),
            StateMutation::operation_expected_revision(&clear_all),
        ];

        // Assert
        assert_eq!(revisions, [Some(3), Some(4), None]);
        assert!(clear.validate().is_ok());
        assert!(negative.validate().is_err());
    }

    #[test]
    fn a_shared_scope_reports_the_shared_value_limit() {
        // Arrange
        let state = BTreeMap::from([(
            StateKey::user("a").expect("key"),
            entry(json!("x".repeat(64))),
        )]);
        let scope = StateScope::Workflow(WorkflowStateScope {
            namespace: "ns".into(),
            environment: "prod".into(),
            workflow_id: "orders".into(),
        });

        // Act
        let result = StateEntry::validate_scoped_state_limits(
            &state,
            &LimitSet {
                shared_state_value_bytes: 8,
                ..enforcing()
            },
            &scope,
        );

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "sharedStateValueBytes"
        ));
    }

    #[test]
    fn every_state_namespace_reports_whether_it_is_writable_from_outside() {
        // Arrange
        let namespaces = [
            StateNamespace::User,
            StateNamespace::Extension { id: "ext".into() },
            StateNamespace::Engine,
        ];

        // Act
        let writable: Vec<bool> = namespaces
            .iter()
            .map(StateNamespace::is_external_writable)
            .collect();

        // Assert
        assert_eq!(writable, vec![true, true, false]);
        assert!(namespaces.iter().take(2).all(|ns| ns.validate().is_ok()));
        assert!(
            StateNamespace::Extension { id: "  ".into() }
                .validate()
                .is_err()
        );
    }

    #[test]
    fn the_key_constructors_build_each_namespace() {
        // Arrange
        let name = "cart";

        // Act
        let user = StateKey::user(name).expect("user key");
        let extension = StateKey::extension("ext", name).expect("extension key");
        let engine = StateKey::engine(name).expect("engine key");

        // Assert
        assert_eq!(user.namespace, StateNamespace::User);
        assert_eq!(
            extension.namespace,
            StateNamespace::Extension { id: "ext".into() }
        );
        assert_eq!(engine.namespace, StateNamespace::Engine);
        assert!(user.is_external_writable());
        assert!(!engine.is_external_writable());
    }

    #[test]
    fn a_state_key_renders_its_namespace_and_name() {
        // Arrange
        let user = StateKey::user("cart").expect("key");
        let extension = StateKey::extension("ext", "cart").expect("key");
        let engine = StateKey::engine("cart").expect("key");

        // Act
        let rendered: Vec<String> = [&user, &extension, &engine]
            .iter()
            .map(ToString::to_string)
            .collect();

        // Assert
        assert!(rendered.iter().all(|text| text.contains("cart")));
        assert!(rendered[1].contains("ext"));
    }

    #[test]
    fn hydration_reports_the_byte_budget_it_allows() {
        // Arrange
        let limits = LimitSet {
            state_bytes: 100,
            transport_bytes: 50,
            ..LimitSet::default()
        };

        // Act
        let eager = StateHydration::Eager.effective_bytes(&limits);
        let bounded = StateHydration::Bounded { bytes: 80 }.effective_bytes(&limits);
        let keys_only = StateHydration::KeysOnly.effective_bytes(&limits);

        // Assert
        assert_eq!(eager, None);
        assert_eq!(bounded, Some(50));
        assert_eq!(keys_only, Some(0));
        assert_eq!(StateHydration::default(), StateHydration::Eager);
    }

    #[test]
    fn hydrated_state_reports_what_it_loaded_and_what_it_still_needs() {
        // Arrange
        let key = StateKey::user("cart").expect("key");
        let other = StateKey::user("order").expect("key");
        let values = BTreeMap::from([(key.clone(), entry(json!(1)))]);
        let known = BTreeSet::from([key.clone(), other.clone()]);

        // Act
        let hydrated =
            HydratedState::from_parts(values, known, true, false, 7).expect("hydrated state");

        // Assert
        assert_eq!(hydrated.values().len(), 1);
        assert_eq!(hydrated.known_keys().len(), 2);
        assert!(hydrated.get_loaded(&key).is_some());
        assert!(hydrated.contains_key(&other));
        assert!(!hydrated.needs_fetch(&key));
        assert!(hydrated.needs_fetch(&other));
        assert!(hydrated.partial());
        assert!(!hydrated.partial_keys());
        assert_eq!(hydrated.revision(), 7);
        assert!(hydrated.hydrated_bytes() > 0);
    }

    #[test]
    fn a_complete_hydration_never_needs_a_fetch() {
        // Arrange
        let key = StateKey::user("cart").expect("key");
        let values = BTreeMap::from([(key.clone(), entry(json!(1)))]);

        // Act
        let hydrated = HydratedState::from_parts(values, BTreeSet::new(), false, false, 1)
            .expect("hydrated state");

        // Assert
        assert!(!hydrated.needs_fetch(&key));
        assert!(!hydrated.partial());
    }

    #[test]
    fn partial_keys_means_any_missing_key_still_needs_a_fetch() {
        // Arrange
        let key = StateKey::user("cart").expect("key");

        // Act
        let hydrated = HydratedState::from_parts(BTreeMap::new(), BTreeSet::new(), true, true, 1)
            .expect("hydrated state");

        // Assert
        assert!(hydrated.needs_fetch(&key));
        assert!(hydrated.partial_keys());
    }

    #[test]
    fn requiring_a_key_that_was_not_loaded_reports_the_hydration_error() {
        // Arrange
        let key = StateKey::user("cart").expect("key");
        let hydrated = HydratedState::from_parts(BTreeMap::new(), BTreeSet::new(), true, true, 1)
            .expect("hydrated state");

        // Act
        let result = hydrated.require_loaded(&key);

        // Assert
        assert!(matches!(result, Err(CoreError::StateKeyNotHydrated { .. })));
    }

    #[test]
    fn every_scope_validates_and_reports_whether_it_is_shared() {
        // Arrange
        let scopes = [
            execution_scope(),
            StateScope::RootExecution(ExecutionRef::new("exec", "run").expect("execution")),
            entity_scope(),
            workflow_scope(),
            StateScope::Namespace(NamespaceStateScope {
                namespace: "ns".into(),
                environment: "prod".into(),
                name: "shared".into(),
            }),
        ];

        // Act
        let shared: Vec<bool> = scopes.iter().map(StateScope::is_shared).collect();

        // Assert
        assert!(scopes.iter().all(|scope| scope.validate().is_ok()));
        assert_eq!(shared, vec![false, false, false, true, true]);
        assert!(scopes[2].entity().is_some());
        assert!(scopes[0].entity().is_none());
    }

    #[test]
    fn a_scope_with_a_blank_component_is_rejected() {
        // Arrange
        let workflow = StateScope::Workflow(WorkflowStateScope {
            namespace: "  ".into(),
            environment: "prod".into(),
            workflow_id: "orders".into(),
        });
        let namespace = StateScope::Namespace(NamespaceStateScope {
            namespace: "ns".into(),
            environment: "  ".into(),
            name: "shared".into(),
        });

        // Act
        let workflow_result = workflow.validate();
        let namespace_result = namespace.validate();

        // Assert
        assert!(workflow_result.is_err());
        assert!(namespace_result.is_err());
    }

    #[test]
    fn a_scoped_key_validates_both_halves() {
        // Arrange
        let valid = ScopedStateKey {
            scope: execution_scope(),
            key: StateKey::user("cart").expect("key"),
        };
        let invalid = ScopedStateKey {
            scope: workflow_scope(),
            key: StateKey {
                namespace: StateNamespace::User,
                name: "  ".into(),
            },
        };

        // Act
        let valid_result = valid.validate();
        let invalid_result = invalid.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
    }

    #[test]
    fn a_fetch_request_rejects_a_negative_revision() {
        // Arrange
        let valid = StateFetchRequest {
            scope: execution_scope(),
            key: StateKey::user("cart").expect("key"),
            revision: 0,
        };
        let negative = StateFetchRequest {
            revision: -1,
            ..valid.clone()
        };

        // Act
        let valid_result = valid.validate();
        let negative_result = negative.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(matches!(
            negative_result,
            Err(CoreError::InvalidCommand { .. })
        ));
    }

    #[test]
    fn every_operation_reports_the_key_it_touches() {
        // Arrange
        let key = StateKey::user("cart").expect("key");
        let operations = [
            StateOperation::Set {
                key: key.clone(),
                value: json!(1),
                expected_revision: None,
            },
            StateOperation::Patch {
                key: key.clone(),
                patch: JsonMap::new(),
                expected_revision: None,
            },
            StateOperation::Clear {
                key: key.clone(),
                expected_revision: None,
            },
            StateOperation::ClearAll {
                namespace: StateNamespace::User,
            },
        ];

        // Act
        let keys: Vec<Option<&StateKey>> = operations.iter().map(StateOperation::key).collect();

        // Assert
        assert_eq!(keys[0], Some(&key));
        assert_eq!(keys[1], Some(&key));
        assert_eq!(keys[2], Some(&key));
        assert_eq!(keys[3], None);
    }

    #[test]
    fn an_operation_rejects_a_negative_expected_revision() {
        // Arrange
        let operation = StateOperation::Set {
            key: StateKey::user("cart").expect("key"),
            value: json!(1),
            expected_revision: Some(-1),
        };

        // Act
        let result = operation.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn an_operation_rejects_a_payload_deeper_than_the_engine_limit() {
        // Arrange
        let mut deep = json!(1);
        for _ in 0..=MAX_DEPTH {
            deep = json!({"a": deep});
        }
        let set = StateOperation::Set {
            key: StateKey::user("cart").expect("key"),
            value: deep.clone(),
            expected_revision: None,
        };
        let patch = StateOperation::Patch {
            key: StateKey::user("cart").expect("key"),
            patch: JsonMap::from_iter([("a".to_string(), deep)]),
            expected_revision: None,
        };

        // Act
        let set_result = set.validate();
        let patch_result = patch.validate();

        // Assert
        assert!(matches!(set_result, Err(CoreError::PayloadTooDeep { .. })));
        assert!(matches!(
            patch_result,
            Err(CoreError::PayloadTooDeep { .. })
        ));
    }

    #[test]
    fn a_clear_all_operation_validates_its_namespace() {
        // Arrange
        let valid = StateOperation::ClearAll {
            namespace: StateNamespace::User,
        };
        let invalid = StateOperation::ClearAll {
            namespace: StateNamespace::Extension { id: "  ".into() },
        };

        // Act
        let valid_result = valid.validate();
        let invalid_result = invalid.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
    }

    #[test]
    fn a_mutation_on_an_entity_scope_requires_a_fencing_token() {
        // Arrange
        let mutation = StateMutation {
            scope: entity_scope(),
            operations: Vec::new(),
            fencing_token: None,
        };

        // Act
        let result = mutation.validate();

        // Assert
        assert_eq!(result, Err(CoreError::InvalidFencing));
    }

    #[test]
    fn a_mutation_on_an_engine_namespace_is_rejected() {
        // Arrange
        let write = StateMutation {
            scope: execution_scope(),
            operations: vec![StateOperation::Set {
                key: StateKey::engine("internal").expect("key"),
                value: json!(1),
                expected_revision: None,
            }],
            fencing_token: None,
        };
        let clear_all = StateMutation {
            scope: execution_scope(),
            operations: vec![StateOperation::ClearAll {
                namespace: StateNamespace::Engine,
            }],
            fencing_token: None,
        };

        // Act
        let write_result = write.validate();
        let clear_result = clear_all.validate();

        // Assert
        assert!(matches!(
            write_result,
            Err(CoreError::PolicyRejected { .. })
        ));
        assert!(matches!(
            clear_result,
            Err(CoreError::PolicyRejected { .. })
        ));
    }

    #[test]
    fn mutation_limits_reject_more_operations_than_the_scope_allows() {
        // Arrange
        let operations: Vec<StateOperation> = (0..3)
            .map(|index| StateOperation::Set {
                key: StateKey::user(format!("k{index}")).expect("key"),
                value: json!(1),
                expected_revision: None,
            })
            .collect();
        let execution = StateMutation {
            scope: execution_scope(),
            operations: operations.clone(),
            fencing_token: None,
        };
        let shared = StateMutation {
            scope: workflow_scope(),
            operations,
            fencing_token: None,
        };
        let limits = LimitSet {
            state_keys: 1,
            shared_state_keys: 1,
            ..enforcing()
        };

        // Act
        let execution_result = StateMutation::validate_mutation_limits(&execution, &limits);
        let shared_result = StateMutation::validate_scoped_mutation_limits(&shared, &limits);
        let observed = StateMutation::validate_mutation_limits(
            &execution,
            &LimitSet {
                state_keys: 1,
                mode: LimitMode::Observe,
                ..LimitSet::default()
            },
        );

        // Assert
        assert!(matches!(
            execution_result,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "stateKeys"
        ));
        assert!(matches!(
            shared_result,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "sharedStateKeys"
        ));
        assert!(observed.is_ok());
    }

    #[test]
    fn the_mutation_helpers_report_the_expected_revision_and_the_touched_keys() {
        // Arrange
        let key = StateKey::user("cart").expect("key");
        let operation = StateOperation::Set {
            key: key.clone(),
            value: json!(1),
            expected_revision: Some(4),
        };
        let mutation = StateMutation {
            scope: execution_scope(),
            operations: vec![
                operation.clone(),
                StateOperation::ClearAll {
                    namespace: StateNamespace::User,
                },
            ],
            fencing_token: None,
        };

        // Act
        let revision = StateMutation::operation_expected_revision(&operation);
        let keys = StateMutation::mutation_keys(&mutation);

        // Assert
        assert_eq!(revision, Some(4));
        assert_eq!(keys, BTreeSet::from([key]));
    }

    #[test]
    fn state_limits_reject_too_many_keys_a_large_value_or_too_many_bytes() {
        // Arrange
        let many = BTreeMap::from([
            (StateKey::user("a").expect("key"), entry(json!(1))),
            (StateKey::user("b").expect("key"), entry(json!(1))),
        ]);
        let big = BTreeMap::from([(
            StateKey::user("a").expect("key"),
            entry(json!("x".repeat(64))),
        )]);

        // Act
        let keys_error = StateEntry::validate_state_limits(
            &many,
            &LimitSet {
                state_keys: 1,
                ..enforcing()
            },
        );
        let value_error = StateEntry::validate_state_limits(
            &big,
            &LimitSet {
                state_value_bytes: 8,
                ..enforcing()
            },
        );
        let bytes_error = StateEntry::validate_state_limits(
            &big,
            &LimitSet {
                state_bytes: 8,
                ..enforcing()
            },
        );

        // Assert
        assert!(matches!(
            keys_error,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "stateKeys"
        ));
        assert!(matches!(
            value_error,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "stateValueBytes"
        ));
        assert!(matches!(
            bytes_error,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "stateBytes"
        ));
    }

    #[test]
    fn a_shared_scope_uses_the_shared_limits() {
        // Arrange
        let state = BTreeMap::from([(
            StateKey::user("a").expect("key"),
            entry(json!("x".repeat(64))),
        )]);
        let limits = LimitSet {
            shared_state_keys: 0,
            shared_state_value_bytes: 8,
            ..enforcing()
        };

        // Act
        let result = StateEntry::validate_scoped_state_limits(&state, &limits, &workflow_scope());

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "sharedStateKeys"
        ));
    }

    #[test]
    fn state_limits_report_the_encoded_size_when_everything_fits() {
        // Arrange
        let state = BTreeMap::from([(StateKey::user("a").expect("key"), entry(json!(1)))]);

        // Act
        let bytes =
            StateEntry::validate_state_limits(&state, &LimitSet::default()).expect("within limits");

        // Assert
        assert_eq!(bytes, StateEntry::encoded_state_bytes(&state));
        assert!(bytes > 0);
    }

    #[test]
    fn applying_a_patch_merges_the_keys_into_the_object() {
        // Arrange
        let current = json!({"a": 1});
        let patch = JsonMap::from_iter([("b".to_string(), json!(2))]);

        // Act
        let patched = StateEntry::apply_patch(Some(&current), &patch).expect("patched");
        let created = StateEntry::apply_patch(None, &patch).expect("created");

        // Assert
        assert_eq!(patched, json!({"a": 1, "b": 2}));
        assert_eq!(created, json!({"b": 2}));
    }

    #[test]
    fn applying_a_patch_escapes_json_pointer_characters_in_the_key() {
        // Arrange
        let patch = JsonMap::from_iter([("a/b~c".to_string(), json!(1))]);

        // Act
        let patched = StateEntry::apply_patch(None, &patch).expect("patched");

        // Assert
        assert_eq!(patched, json!({"a/b~c": 1}));
    }

    #[test]
    fn applying_a_patch_to_a_non_object_is_rejected() {
        // Arrange
        let current = json!(1);
        let patch = JsonMap::from_iter([("a".to_string(), json!(2))]);

        // Act
        let result = StateEntry::apply_patch(Some(&current), &patch);

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn a_state_commit_round_trips_its_entries_through_json() {
        // Arrange
        let commit = StateCommit {
            scope: execution_scope(),
            revision: 3,
            entries: BTreeMap::from([(StateKey::user("cart").expect("key"), entry(json!(1)))]),
        };

        // Act
        let encoded = serde_json::to_value(&commit).expect("serialize");
        let decoded: StateCommit = serde_json::from_value(encoded).expect("deserialize");

        // Assert
        assert_eq!(decoded, commit);
    }

    #[test]
    fn a_state_diff_and_a_key_page_round_trip_through_json() {
        // Arrange
        let diff = StateDiff {
            changed: true,
            previous: Some(json!(1)),
            revision: 2,
        };

        // Act
        let encoded = serde_json::to_value(&diff).expect("serialize");
        let decoded: StateDiff = serde_json::from_value(encoded).expect("deserialize");

        // Assert
        assert_eq!(decoded, diff);
    }

    #[test]
    fn the_scope_selector_round_trips_through_its_snake_case_form() {
        // Arrange
        let selectors = [
            StateScopeSelector::Execution,
            StateScopeSelector::RootExecution,
            StateScopeSelector::Entity,
            StateScopeSelector::Workflow,
            StateScopeSelector::Namespace,
        ];

        // Act
        let encoded: Vec<Value> = selectors
            .iter()
            .map(|selector| serde_json::to_value(selector).expect("serialize"))
            .collect();

        // Assert
        assert_eq!(encoded[1], json!("root_execution"));
        assert_eq!(encoded.len(), 5);
    }

    #[test]
    fn user_key_rejects_empty_and_excessive_names() {
        // Arrange
        let too_long = "x".repeat(StateKey::MAX_NAME_LEN + 1);

        // Act
        let empty = StateKey::user("");
        let oversized = StateKey::user(too_long);
        let valid = StateKey::user("orders/items");

        // Assert
        assert!(empty.is_err());
        assert!(oversized.is_err());
        assert!(valid.is_ok());
    }

    #[test]
    fn engine_namespace_is_valid_but_not_writable() {
        // Arrange
        let key = StateKey::engine("statuses").expect("key");
        let mutation = StateMutation {
            scope: StateScope::Execution(ExecutionRef::new("e", "r").expect("execution")),
            operations: vec![StateOperation::Set {
                key: key.clone(),
                value: json!(true),
                expected_revision: None,
            }],
            fencing_token: None,
        };

        // Act
        let key_result = key.validate();
        let mutation_result = mutation.validate();

        // Assert
        assert!(key_result.is_ok());
        assert!(mutation_result.is_err());
    }

    #[test]
    fn patch_is_a_shallow_idempotent_merge() {
        // Arrange
        let initial = json!({"items": 1, "shipping": {"city": "BA"}});
        let patch = JsonMap::from_iter([(String::from("items"), json!(2))]);
        let once = StateEntry::apply_patch(Some(&initial), &patch).unwrap();

        // Act
        let twice = StateEntry::apply_patch(Some(&once), &patch).unwrap();

        // Assert
        assert_eq!(once, twice);
        assert_eq!(once["shipping"]["city"], "BA");
    }

    #[test]
    fn serde_distinguishes_missing_from_present_null() {
        // Arrange
        let absent: StateLookup = None;

        // Act
        let present = Some(StateEntry {
            value: Value::Null,
            revision: 1,
            updated_at: Utc::now(),
        });

        // Assert
        assert_eq!(serde_json::to_value(&absent).unwrap(), Value::Null);
        assert!(serde_json::to_value(&present).unwrap().is_object());
    }

    #[test]
    fn state_commit_round_trips_with_deterministic_entries() {
        // Arrange
        let key = StateKey::user("items").unwrap();
        let commit = StateCommit {
            scope: StateScope::Execution(ExecutionRef::new("e", "r").unwrap()),
            revision: 1,
            entries: BTreeMap::from([(
                key,
                StateEntry {
                    value: json!([]),
                    revision: 1,
                    updated_at: Utc::now(),
                },
            )]),
        };
        let encoded = serde_json::to_value(&commit).unwrap();

        // Act
        let decoded: StateCommit = serde_json::from_value(encoded).unwrap();

        // Assert
        assert_eq!(decoded, commit);
    }

    proptest! {
        #[test]
        fn shallow_patches_are_idempotent(values in prop::collection::btree_map("[a-z]{1,8}", any::<i32>(), 0..16)) {
            let patch = values
                .into_iter()
                .map(|(key, value)| (key, json!(value)))
                .collect::<JsonMap>();
            let first = StateEntry::apply_patch(Some(&json!({"stable": true})), &patch).unwrap();
            let second = StateEntry::apply_patch(Some(&first), &patch).unwrap();
            prop_assert_eq!(first, second);
        }
    }
}
