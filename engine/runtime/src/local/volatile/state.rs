use super::*;
use crate::telemetry::Metrics;
use std::ops::Deref;
use std::time::Instant;

pub(super) struct StateBatch<'store> {
    scope: &'store StateScope,
    overlay: BTreeMap<StateKey, Option<StateEntry>>,
    cleared_namespaces: BTreeSet<StateNamespace>,
}

impl<'store> StateBatch<'store> {
    pub(super) fn new(scope: &'store StateScope) -> Self {
        Self {
            scope,
            overlay: BTreeMap::new(),
            cleared_namespaces: BTreeSet::new(),
        }
    }

    fn current<'batch>(
        &'batch self,
        entries: Option<&'batch ScopeEntries>,
        key: &StateKey,
    ) -> Option<&'batch StateEntry> {
        if let Some(entry) = self.overlay.get(key) {
            return entry.as_ref();
        }
        if self.cleared_namespaces.contains(&key.namespace) {
            return None;
        }
        entries.and_then(|entries| entries.get(key))
    }

    pub(super) fn apply(
        &mut self,
        entries: Option<&ScopeEntries>,
        operation: StateOperation,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let current = operation.key().and_then(|key| self.current(entries, key));
        let current_revision = current.map_or(0, |entry| entry.revision);
        if StateMutation::operation_expected_revision(&operation)
            .is_some_and(|expected| expected != current_revision)
        {
            return Err(CoreError::ExecutionConflict);
        }

        match operation {
            StateOperation::Set { key, value, .. } => {
                let revision = current_revision
                    .checked_add(1)
                    .ok_or(CoreError::ExecutionConflict)?;
                self.overlay.insert(
                    key,
                    Some(StateEntry {
                        value,
                        revision,
                        updated_at: now,
                    }),
                );
            }
            StateOperation::Patch { key, patch, .. } => {
                let value = StateEntry::apply_patch(current.map(|entry| &entry.value), &patch)?;
                let revision = current_revision
                    .checked_add(1)
                    .ok_or(CoreError::ExecutionConflict)?;
                self.overlay.insert(
                    key,
                    Some(StateEntry {
                        value,
                        revision,
                        updated_at: now,
                    }),
                );
            }
            StateOperation::Clear { key, .. } => {
                self.overlay.insert(key, None);
            }
            StateOperation::ClearAll { namespace } => {
                self.overlay.retain(|key, _| key.namespace != namespace);
                self.cleared_namespaces.insert(namespace);
            }
        }
        Ok(())
    }

    pub(super) fn commit(self, entries: &mut ScopedStateEntries) -> StateTouched {
        let scope_entries = entries.entry(self.scope.clone()).or_default();
        scope_entries.clear_namespaces(&self.cleared_namespaces);
        let mut written = BTreeMap::new();
        let mut removed = BTreeSet::new();
        for (key, entry) in self.overlay {
            match entry {
                Some(entry) => {
                    written.insert(key.clone(), entry.clone());
                    scope_entries.insert(key, entry);
                }
                None => {
                    scope_entries.remove(&key);
                    removed.insert(key);
                }
            }
        }
        let revision = scope_entries.max_revision();
        if scope_entries.is_empty() {
            entries.remove(self.scope);
        }
        StateTouched {
            scope: self.scope.clone(),
            revision,
            written,
            removed,
            cleared_namespaces: self.cleared_namespaces,
        }
    }
}

/// Entries of one scope with a count of how many entries carry each revision, so the scope
/// revision (the highest entry revision) is read without visiting the entries.
#[derive(Clone, Debug, Default)]
pub(super) struct ScopeEntries {
    entries: BTreeMap<StateKey, StateEntry>,
    revisions: BTreeMap<i64, usize>,
}

impl ScopeEntries {
    fn max_revision(&self) -> i64 {
        self.revisions
            .last_key_value()
            .map_or(0, |(revision, _)| *revision)
    }

    pub(super) fn insert(&mut self, key: StateKey, entry: StateEntry) {
        *self.revisions.entry(entry.revision).or_default() += 1;
        if let Some(previous) = self.entries.insert(key, entry) {
            self.release(previous.revision);
        }
    }

    fn remove(&mut self, key: &StateKey) {
        if let Some(previous) = self.entries.remove(key) {
            self.release(previous.revision);
        }
    }

    fn clear_namespaces(&mut self, namespaces: &BTreeSet<StateNamespace>) {
        if namespaces.is_empty() {
            return;
        }
        let removed = self
            .entries
            .keys()
            .filter(|key| namespaces.contains(&key.namespace))
            .cloned()
            .collect::<Vec<_>>();
        for key in removed {
            self.remove(&key);
        }
    }

    fn release(&mut self, revision: i64) {
        if let Some(count) = self.revisions.get_mut(&revision) {
            *count -= 1;
            if *count == 0 {
                self.revisions.remove(&revision);
            }
        }
    }

    fn snapshot(&self) -> BTreeMap<StateKey, StateEntry> {
        self.entries.clone()
    }
}

impl Deref for ScopeEntries {
    type Target = BTreeMap<StateKey, StateEntry>;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

/// State entries grouped by scope, so scope-local operations do not visit other scopes.
pub(super) type ScopedStateEntries = BTreeMap<StateScope, ScopeEntries>;

pub struct VolatileStateStore {
    pub(super) entries: Mutex<ScopedStateEntries>,
}

impl VolatileStateStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(BTreeMap::new()),
        })
    }

    /// Removes every entry stored under `scope` and returns how many were released.
    pub fn remove_scope(&self, scope: &StateScope) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(scope)
            .map_or(0, |entries| entries.len())
    }

    #[must_use]
    pub fn scope_len(&self, scope: &StateScope) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(scope)
            .map_or(0, |entries| entries.len())
    }

    fn run_mutation(
        &self,
        mutation: StateMutation,
        snapshot: bool,
    ) -> Result<(StateTouched, BTreeMap<StateKey, StateEntry>), CoreError> {
        let started = Instant::now();
        mutation.validate()?;
        let scope = mutation.scope;
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let mut batch = StateBatch::new(&scope);
        for operation in mutation.operations {
            batch.apply(entries.get(&scope), operation, Utc::now())?;
        }
        let touched = batch.commit(&mut entries);
        let selected = if snapshot {
            entries
                .get(&scope)
                .map(ScopeEntries::snapshot)
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        };
        Metrics::memory_apply_observed(started.elapsed());
        Ok((touched, selected))
    }

    pub(super) fn apply_mutation(&self, mutation: StateMutation) -> Result<StateCommit, CoreError> {
        let (touched, entries) = self.run_mutation(mutation, true)?;
        Ok(StateCommit {
            scope: touched.scope,
            revision: touched.revision,
            entries,
        })
    }

    pub(super) fn apply_touched_mutation(
        &self,
        mutation: StateMutation,
    ) -> Result<StateTouched, CoreError> {
        self.run_mutation(mutation, false)
            .map(|(touched, _)| touched)
    }
}

#[async_trait]
impl StateStorePort for VolatileStateStore {
    async fn load_state(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        let selected = self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(scope)
            .cloned()
            .unwrap_or_default();
        let known_keys = selected.keys().cloned().collect::<BTreeSet<_>>();
        let revision = if matches!(hydration, StateHydration::KeysOnly) {
            0
        } else {
            selected.max_revision()
        };
        let values = if matches!(hydration, StateHydration::KeysOnly) {
            BTreeMap::new()
        } else {
            selected.snapshot()
        };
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
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(scope)
            .and_then(|entries| entries.get(key))
            .filter(|entry| entry.revision == revision)
            .cloned())
    }

    async fn get(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        Ok(self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(scope)
            .and_then(|entries| entries.get(key))
            .cloned())
    }

    async fn get_many(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        let mut result = BTreeMap::new();
        for key in keys {
            if let Some(entry) = self.get(context, scope, key).await? {
                result.insert(key.clone(), entry);
            }
        }
        Ok(result)
    }

    async fn list_keys(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        let keys = self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(scope)
            .map(|entries| {
                entries
                    .keys()
                    .filter(|key| after.is_none_or(|after| *key > after))
                    .take(limit)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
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
        self.apply_mutation(mutation)
    }

    async fn apply_touched(
        &self,
        _context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateTouched, CoreError> {
        self.apply_touched_mutation(mutation)
    }
}
