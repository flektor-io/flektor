use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::Utc;

use crate::contracts::ports::StateStorePort;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::{
    HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage, StateLookup,
    StateMutation, StateOperation, StateScope,
};

#[derive(Default)]
pub(crate) struct MemoryStateStore {
    entries: Mutex<BTreeMap<(StateScope, StateKey), StateEntry>>,
}

#[async_trait]
impl StateStorePort for MemoryStateStore {
    async fn load_state(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| CoreError::AdminUnavailable)?;
        let selected = entries
            .iter()
            .filter(|((entry_scope, _), _)| entry_scope == scope)
            .map(|((_, key), value)| (key.clone(), value.clone()))
            .collect::<BTreeMap<_, _>>();
        let known_keys = selected.keys().cloned().collect::<BTreeSet<_>>();
        let values = if matches!(hydration, StateHydration::KeysOnly) {
            BTreeMap::new()
        } else {
            selected
        };
        let revision = values
            .values()
            .map(|entry| entry.revision)
            .max()
            .unwrap_or_default();
        HydratedState::from_parts(values, known_keys, false, false, revision)
    }

    async fn fetch(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| CoreError::AdminUnavailable)?;
        Ok(entries
            .get(&(scope.clone(), key.clone()))
            .filter(|entry| entry.revision == revision)
            .cloned())
    }

    async fn get(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| CoreError::AdminUnavailable)?;
        Ok(entries.get(&(scope.clone(), key.clone())).cloned())
    }

    async fn get_many(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| CoreError::AdminUnavailable)?;
        Ok(keys
            .iter()
            .filter_map(|key| {
                entries
                    .get(&(scope.clone(), key.clone()))
                    .cloned()
                    .map(|entry| (key.clone(), entry))
            })
            .collect())
    }

    async fn list_keys(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| CoreError::AdminUnavailable)?;
        let keys = entries
            .keys()
            .filter(|(entry_scope, key)| {
                entry_scope == scope && after.is_none_or(|value| key > value)
            })
            .map(|(_, key)| key.clone())
            .take(limit)
            .collect::<Vec<_>>();
        Ok(StateKeyPage {
            next: (keys.len() == limit)
                .then(|| keys.last().cloned())
                .flatten(),
            keys,
        })
    }

    async fn apply(
        &self,
        _context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError> {
        mutation.validate()?;
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| CoreError::AdminUnavailable)?;
        for operation in &mutation.operations {
            let StateOperation::Set {
                key,
                expected_revision,
                ..
            } = operation
            else {
                return Err(CoreError::InvalidCommand {
                    reason: "test store supports Set only".into(),
                });
            };
            let actual = entries
                .get(&(mutation.scope.clone(), key.clone()))
                .map_or(0, |entry| entry.revision);
            if expected_revision.is_some_and(|expected| expected != actual) {
                return Err(CoreError::ExecutionConflict);
            }
        }
        let mut changed = BTreeMap::new();
        for operation in mutation.operations {
            let StateOperation::Set { key, value, .. } = operation else {
                return Err(CoreError::InvalidCommand {
                    reason: "test store supports Set only".into(),
                });
            };
            let entry = StateEntry {
                value,
                revision: entries
                    .get(&(mutation.scope.clone(), key.clone()))
                    .map_or(1, |entry| entry.revision + 1),
                updated_at: Utc::now(),
            };
            entries.insert((mutation.scope.clone(), key.clone()), entry.clone());
            changed.insert(key, entry);
        }
        let revision = changed
            .values()
            .map(|entry| entry.revision)
            .max()
            .unwrap_or_default();
        Ok(StateCommit {
            scope: mutation.scope,
            revision,
            entries: changed,
        })
    }
}
