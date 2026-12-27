use std::collections::{BTreeMap, BTreeSet};
use std::sync::MutexGuard as SyncMutexGuard;
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use chrono::Utc;

use super::super::assert_state_store_conformance;
use crate::contracts::ports::StateStorePort;
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{
    HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage, StateLookup,
    StateMutation, StateOperation, StateScope,
};

#[derive(Default)]
struct StateConformanceStore {
    entries: Mutex<BTreeMap<(StateScope, StateKey), StateEntry>>,
}

impl StateConformanceStore {
    fn entries(&self) -> SyncMutexGuard<'_, BTreeMap<(StateScope, StateKey), StateEntry>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait]
impl StateStorePort for StateConformanceStore {
    async fn load_state(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        let selected = self
            .entries()
            .iter()
            .filter(|((entry_scope, _), _)| entry_scope == scope)
            .map(|((_, key), entry)| (key.clone(), entry.clone()))
            .collect::<BTreeMap<_, _>>();
        let known_keys = selected.keys().cloned().collect::<BTreeSet<_>>();
        let values = if hydration == StateHydration::KeysOnly {
            BTreeMap::new()
        } else {
            selected
        };
        let revision = values
            .values()
            .map(|entry| entry.revision)
            .max()
            .unwrap_or(0);
        HydratedState::from_parts(values, known_keys, false, false, revision)
    }

    async fn fetch(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        Ok(self
            .entries()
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
        Ok(self.entries().get(&(scope.clone(), key.clone())).cloned())
    }

    async fn get_many(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        let entries = self.entries();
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
        let keys = self
            .entries()
            .keys()
            .filter(|(entry_scope, key)| {
                entry_scope == scope && after.is_none_or(|cursor| key > cursor)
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
        let mut entries = self.entries();
        let mut pending = entries.clone();
        for operation in mutation.operations {
            apply_operation(&mut pending, &mutation.scope, operation)?;
        }
        *entries = pending;

        let committed = entries
            .iter()
            .filter(|((scope, _), _)| scope == &mutation.scope)
            .map(|((_, key), entry)| (key.clone(), entry.clone()))
            .collect::<BTreeMap<_, _>>();
        let revision = committed
            .values()
            .map(|entry| entry.revision)
            .max()
            .unwrap_or(0);
        Ok(StateCommit {
            scope: mutation.scope,
            revision,
            entries: committed,
        })
    }
}

fn apply_operation(
    entries: &mut BTreeMap<(StateScope, StateKey), StateEntry>,
    scope: &StateScope,
    operation: StateOperation,
) -> Result<(), CoreError> {
    let key = operation.key().cloned();
    let current = key
        .as_ref()
        .and_then(|key| entries.get(&(scope.clone(), key.clone())));
    let current_revision = current.map_or(0, |entry| entry.revision);
    if StateMutation::operation_expected_revision(&operation)
        .is_some_and(|expected| expected != current_revision)
    {
        return Err(CoreError::ExecutionConflict);
    }

    match operation {
        StateOperation::Set { key, value, .. } => {
            entries.insert(
                (scope.clone(), key),
                StateEntry {
                    value,
                    revision: next_revision(current_revision)?,
                    updated_at: Utc::now(),
                },
            );
        }
        StateOperation::Patch { key, patch, .. } => {
            let value = StateEntry::apply_patch(current.map(|entry| &entry.value), &patch)?;
            entries.insert(
                (scope.clone(), key),
                StateEntry {
                    value,
                    revision: next_revision(current_revision)?,
                    updated_at: Utc::now(),
                },
            );
        }
        StateOperation::Clear { key, .. } => {
            entries.remove(&(scope.clone(), key));
        }
        StateOperation::ClearAll { namespace } => {
            entries
                .retain(|(entry_scope, key), _| entry_scope != scope || key.namespace != namespace);
        }
    }
    Ok(())
}

fn next_revision(current: i64) -> Result<i64, CoreError> {
    current.checked_add(1).ok_or(CoreError::ExecutionConflict)
}

#[tokio::test]
async fn state_store_conformance_passes_for_volatile_store() {
    let store = StateConformanceStore::default();
    let context = NodeContext::new();
    let first_scope = StateScope::Execution(
        ExecutionRef::new("state-conformance-first", "run-0").expect("execution"),
    );
    let second_scope = StateScope::Execution(
        ExecutionRef::new("state-conformance-second", "run-0").expect("execution"),
    );
    let key = StateKey::user("data").expect("key");

    assert_state_store_conformance(&store).await;

    assert!(
        store
            .get(&context, &first_scope, &key)
            .await
            .expect("first scope lookup")
            .is_none()
    );
    assert!(
        store
            .get(&context, &second_scope, &key)
            .await
            .expect("second scope lookup")
            .is_some()
    );
}
