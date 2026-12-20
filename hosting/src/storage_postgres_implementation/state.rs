use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage, StateLookup,
    StateMutation, StateNamespace, StateOperation, StateScope, StateTouched,
};
use flektor_contracts::ports::StateStorePort;
use serde_json::{Value, json};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Postgres, Row, Transaction, types::Json};

use crate::storage_postgres_implementation::PostgresStorage;

/// PostgreSQL-backed scoped workflow state with compare-and-set revisions.
#[derive(Clone)]
pub struct PostgresStateStore {
    storage: PostgresStorage,
}

impl PostgresStateStore {
    /// Creates a state adapter that shares the execution authority's PostgreSQL pool.
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    fn scope_key(scope: &StateScope) -> Result<String, CoreError> {
        scope.validate()?;
        serde_json::to_string(scope).map_err(|_| CoreError::Store {
            reason: "PostgreSQL state scope encoding failed".into(),
        })
    }

    fn key_json(key: &StateKey) -> Result<String, CoreError> {
        key.validate()?;
        serde_json::to_string(key).map_err(|_| CoreError::Store {
            reason: "PostgreSQL state key encoding failed".into(),
        })
    }

    fn namespace_order(namespace: &StateNamespace) -> (i16, &str) {
        match namespace {
            StateNamespace::User => (0, ""),
            StateNamespace::Extension { id } => (1, id),
            StateNamespace::Engine => (2, ""),
        }
    }

    async fn entries_on(
        connection: &mut PgConnection,
        scope: &StateScope,
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        let scope_key = Self::scope_key(scope)?;
        let rows = sqlx::query(
            "SELECT key_json, value_json, revision, updated_at
             FROM flektor_state_entries
             WHERE scope_key = $1",
        )
        .bind(scope_key)
        .fetch_all(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Self::decode_entries(rows)
    }

    async fn entries_by_keys(
        connection: &mut PgConnection,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        if keys.is_empty() {
            return Ok(BTreeMap::new());
        }
        let scope_key = Self::scope_key(scope)?;
        let key_jsons = keys
            .iter()
            .map(Self::key_json)
            .collect::<Result<Vec<_>, _>>()?;
        let rows = sqlx::query(
            "SELECT key_json, value_json, revision, updated_at
             FROM flektor_state_entries
             WHERE scope_key = $1 AND key_json = ANY($2)",
        )
        .bind(scope_key)
        .bind(key_jsons)
        .fetch_all(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Self::decode_entries(rows)
    }

    fn decode_entries(rows: Vec<PgRow>) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        rows.into_iter()
            .map(|row| {
                let key: StateKey = serde_json::from_str(
                    &row.try_get::<String, _>("key_json")
                        .map_err(PostgresStorage::core_sqlx)?,
                )
                .map_err(|_| CoreError::Store {
                    reason: "PostgreSQL state key decoding failed".into(),
                })?;
                let value = row
                    .try_get::<Json<Value>, _>("value_json")
                    .map_err(PostgresStorage::core_sqlx)?
                    .0;
                let revision = row
                    .try_get("revision")
                    .map_err(PostgresStorage::core_sqlx)?;
                let updated_at = row
                    .try_get("updated_at")
                    .map_err(PostgresStorage::core_sqlx)?;
                Ok((
                    key,
                    StateEntry {
                        value,
                        revision,
                        updated_at,
                    },
                ))
            })
            .collect()
    }

    async fn entry_on(
        connection: &mut PgConnection,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        let scope_key = Self::scope_key(scope)?;
        let key_json = Self::key_json(key)?;
        let row = sqlx::query(
            "SELECT value_json, revision, updated_at
             FROM flektor_state_entries
             WHERE scope_key = $1 AND key_json = $2",
        )
        .bind(scope_key)
        .bind(key_json)
        .fetch_optional(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            Ok(StateEntry {
                value: row
                    .try_get::<Json<Value>, _>("value_json")
                    .map_err(PostgresStorage::core_sqlx)?
                    .0,
                revision: row
                    .try_get("revision")
                    .map_err(PostgresStorage::core_sqlx)?,
                updated_at: row
                    .try_get("updated_at")
                    .map_err(PostgresStorage::core_sqlx)?,
            })
        })
        .transpose()
    }

    async fn key_revision_on(
        connection: &mut PgConnection,
        scope_key: &str,
        key_json: &str,
    ) -> Result<i64, CoreError> {
        sqlx::query_scalar(
            "SELECT revision FROM flektor_state_key_revisions
             WHERE scope_key = $1 AND key_json = $2",
        )
        .bind(scope_key)
        .bind(key_json)
        .fetch_optional(&mut *connection)
        .await
        .map(|revision| revision.unwrap_or_default())
        .map_err(PostgresStorage::core_sqlx)
    }

    async fn scope_revision_on(
        connection: &mut PgConnection,
        scope_key: &str,
    ) -> Result<i64, CoreError> {
        sqlx::query_scalar("SELECT revision FROM flektor_state_scopes WHERE scope_key = $1")
            .bind(scope_key)
            .fetch_optional(&mut *connection)
            .await
            .map(|revision| revision.unwrap_or_default())
            .map_err(PostgresStorage::core_sqlx)
    }

    async fn advance_scope_revision(
        connection: &mut PgConnection,
        scope_key: &str,
        revision: i64,
    ) -> Result<(), CoreError> {
        sqlx::query("UPDATE flektor_state_scopes SET revision = $2 WHERE scope_key = $1")
            .bind(scope_key)
            .bind(revision)
            .execute(&mut *connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn write_key_revision(
        connection: &mut PgConnection,
        scope_key: &str,
        key: &StateKey,
        key_json: &str,
        revision: i64,
    ) -> Result<(), CoreError> {
        let (namespace_order, namespace_id) = Self::namespace_order(&key.namespace);
        sqlx::query(
            "INSERT INTO flektor_state_key_revisions
                (scope_key, key_json, namespace_order, namespace_id, key_name, revision)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (scope_key, key_json) DO UPDATE SET revision = EXCLUDED.revision",
        )
        .bind(scope_key)
        .bind(key_json)
        .bind(namespace_order)
        .bind(namespace_id)
        .bind(&key.name)
        .bind(revision)
        .execute(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn write_entry(
        connection: &mut PgConnection,
        scope_key: &str,
        key: &StateKey,
        key_json: &str,
        value: Value,
        revision: i64,
        updated_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let (namespace_order, namespace_id) = Self::namespace_order(&key.namespace);
        sqlx::query(
            "INSERT INTO flektor_state_entries
                (scope_key, key_json, namespace_order, namespace_id, key_name,
                 value_json, revision, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (scope_key, key_json) DO UPDATE SET
                value_json = EXCLUDED.value_json,
                revision = EXCLUDED.revision,
                updated_at = EXCLUDED.updated_at",
        )
        .bind(scope_key)
        .bind(key_json)
        .bind(namespace_order)
        .bind(namespace_id)
        .bind(&key.name)
        .bind(Json(value))
        .bind(revision)
        .bind(updated_at)
        .execute(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    fn next_revision(revision: i64) -> Result<i64, CoreError> {
        revision.checked_add(1).ok_or(CoreError::ExecutionConflict)
    }

    fn hydration_bytes(key: &StateKey, entry: &StateEntry) -> Result<usize, CoreError> {
        serde_json::to_vec(&json!({ "key": key, "entry": entry }))
            .map(|encoded| encoded.len())
            .map_err(|_| CoreError::Store {
                reason: "PostgreSQL state encoding failed".into(),
            })
    }

    fn bounded_state(
        entries: BTreeMap<StateKey, StateEntry>,
        hydration: StateHydration,
        revision: i64,
    ) -> Result<HydratedState, CoreError> {
        let known_keys = entries.keys().cloned().collect::<BTreeSet<_>>();
        let (values, partial, partial_keys) = match hydration {
            StateHydration::Eager => (entries, false, false),
            StateHydration::KeysOnly => (BTreeMap::new(), false, false),
            StateHydration::Bounded { bytes } => {
                let mut values = BTreeMap::new();
                let mut partial = false;
                let mut encoded_bytes = 2usize;
                for (key, entry) in entries {
                    let entry_bytes = Self::hydration_bytes(&key, &entry)?;
                    let separator = usize::from(!values.is_empty());
                    let candidate_bytes = encoded_bytes
                        .saturating_add(separator)
                        .saturating_add(entry_bytes);
                    if candidate_bytes <= bytes {
                        values.insert(key, entry);
                        encoded_bytes = candidate_bytes;
                    } else {
                        partial = true;
                    }
                }
                (values, partial, false)
            }
        };
        HydratedState::from_parts(values, known_keys, partial, partial_keys, revision)
    }

    async fn apply_operations(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        operations: Vec<StateOperation>,
    ) -> Result<(Transaction<'static, Postgres>, i64), CoreError> {
        let scope_key = Self::scope_key(scope)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut scope_revision = sqlx::query_scalar::<_, i64>(
            "INSERT INTO flektor_state_scopes (scope_key, revision)
             VALUES ($1, 0)
             ON CONFLICT (scope_key) DO UPDATE SET revision = flektor_state_scopes.revision
             RETURNING revision",
        )
        .bind(&scope_key)
        .fetch_one(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        for operation in operations {
            Self::apply_operation(
                &mut transaction,
                &scope_key,
                scope,
                operation,
                context.now(),
                &mut scope_revision,
            )
            .await?;
        }
        Ok((transaction, scope_revision))
    }

    async fn apply_operation(
        connection: &mut PgConnection,
        scope_key: &str,
        scope: &StateScope,
        operation: StateOperation,
        now: DateTime<Utc>,
        scope_revision: &mut i64,
    ) -> Result<(), CoreError> {
        let key = operation.key().cloned();
        let key_json = key.as_ref().map(Self::key_json).transpose()?;
        let key_revision = match key_json.as_deref() {
            Some(key_json) => Self::key_revision_on(connection, scope_key, key_json).await?,
            None => 0,
        };
        if StateMutation::operation_expected_revision(&operation)
            .is_some_and(|expected| expected != key_revision)
        {
            return Err(CoreError::ExecutionConflict);
        }
        let current = match key.as_ref() {
            Some(key) => Self::entry_on(connection, scope, key).await?,
            None => None,
        };
        match operation {
            StateOperation::Set { key, value, .. } => {
                let revision = Self::next_revision(*scope_revision)?;
                Self::advance_scope_revision(connection, scope_key, revision).await?;
                Self::write_key_revision(
                    connection,
                    scope_key,
                    &key,
                    key_json.as_deref().unwrap_or_default(),
                    revision,
                )
                .await?;
                Self::write_entry(
                    connection,
                    scope_key,
                    &key,
                    key_json.as_deref().unwrap_or_default(),
                    value,
                    revision,
                    now,
                )
                .await?;
                *scope_revision = revision;
            }
            StateOperation::Patch { key, patch, .. } => {
                let value =
                    StateEntry::apply_patch(current.as_ref().map(|entry| &entry.value), &patch)?;
                let revision = Self::next_revision(*scope_revision)?;
                Self::advance_scope_revision(connection, scope_key, revision).await?;
                Self::write_key_revision(
                    connection,
                    scope_key,
                    &key,
                    key_json.as_deref().unwrap_or_default(),
                    revision,
                )
                .await?;
                Self::write_entry(
                    connection,
                    scope_key,
                    &key,
                    key_json.as_deref().unwrap_or_default(),
                    value,
                    revision,
                    now,
                )
                .await?;
                *scope_revision = revision;
            }
            StateOperation::Clear { key, .. } => {
                let revision = Self::next_revision(*scope_revision)?;
                Self::advance_scope_revision(connection, scope_key, revision).await?;
                Self::write_key_revision(
                    connection,
                    scope_key,
                    &key,
                    key_json.as_deref().unwrap_or_default(),
                    revision,
                )
                .await?;
                sqlx::query(
                    "DELETE FROM flektor_state_entries WHERE scope_key = $1 AND key_json = $2",
                )
                .bind(scope_key)
                .bind(key_json.as_deref().unwrap_or_default())
                .execute(&mut *connection)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
                *scope_revision = revision;
            }
            StateOperation::ClearAll { namespace } => {
                let revision = Self::next_revision(*scope_revision)?;
                Self::advance_scope_revision(connection, scope_key, revision).await?;
                let (namespace_order, namespace_id) = Self::namespace_order(&namespace);
                sqlx::query(
                    "UPDATE flektor_state_key_revisions
                     SET revision = $4
                     WHERE scope_key = $1 AND namespace_order = $2 AND namespace_id = $3",
                )
                .bind(scope_key)
                .bind(namespace_order)
                .bind(namespace_id)
                .bind(revision)
                .execute(&mut *connection)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
                sqlx::query(
                    "DELETE FROM flektor_state_entries
                     WHERE scope_key = $1 AND namespace_order = $2 AND namespace_id = $3",
                )
                .bind(scope_key)
                .bind(namespace_order)
                .bind(namespace_id)
                .execute(&mut *connection)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
                *scope_revision = revision;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl StateStorePort for PostgresStateStore {
    async fn load_state(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        let mut connection = self
            .storage
            .pool()
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let scope_key = Self::scope_key(scope)?;
        let revision = Self::scope_revision_on(&mut connection, &scope_key).await?;
        let entries = Self::entries_on(&mut connection, scope).await?;
        Self::bounded_state(entries, hydration, revision)
    }

    async fn fetch(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        if revision < 0 {
            return Err(CoreError::InvalidCommand {
                reason: "state revision must not be negative".into(),
            });
        }
        Ok(self
            .get(context, scope, key)
            .await?
            .filter(|entry| entry.revision == revision))
    }

    async fn get(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        let mut connection = self
            .storage
            .pool()
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Self::entry_on(&mut connection, scope, key).await
    }

    async fn get_many(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        if keys.is_empty() {
            return Ok(BTreeMap::new());
        }
        let scope_key = Self::scope_key(scope)?;
        let key_json = keys
            .iter()
            .map(Self::key_json)
            .collect::<Result<Vec<_>, _>>()?;
        let rows = sqlx::query(
            "SELECT key_json, value_json, revision, updated_at
             FROM flektor_state_entries
             WHERE scope_key = $1 AND key_json = ANY($2)",
        )
        .bind(scope_key)
        .bind(key_json)
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let key: StateKey = serde_json::from_str(
                    &row.try_get::<String, _>("key_json")
                        .map_err(PostgresStorage::core_sqlx)?,
                )
                .map_err(|_| CoreError::Store {
                    reason: "PostgreSQL state key decoding failed".into(),
                })?;
                let entry = StateEntry {
                    value: row
                        .try_get::<Json<Value>, _>("value_json")
                        .map_err(PostgresStorage::core_sqlx)?
                        .0,
                    revision: row
                        .try_get("revision")
                        .map_err(PostgresStorage::core_sqlx)?,
                    updated_at: row
                        .try_get("updated_at")
                        .map_err(PostgresStorage::core_sqlx)?,
                };
                Ok((key, entry))
            })
            .collect()
    }

    async fn list_keys(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        let scope_key = Self::scope_key(scope)?;
        if let Some(after) = after {
            after.validate()?;
        }
        let limit = i64::try_from(limit).map_err(|_| CoreError::ExecutionConflict)?;
        let rows = if let Some(after) = after {
            let (namespace_order, namespace_id) = Self::namespace_order(&after.namespace);
            sqlx::query(
                "SELECT key_json FROM flektor_state_entries
                 WHERE scope_key = $1 AND
                   (namespace_order, namespace_id, key_name) > ($2, $3, $4)
                 ORDER BY namespace_order, namespace_id, key_name LIMIT $5",
            )
            .bind(scope_key)
            .bind(namespace_order)
            .bind(namespace_id)
            .bind(&after.name)
            .bind(limit)
            .fetch_all(self.storage.pool())
            .await
        } else {
            sqlx::query(
                "SELECT key_json FROM flektor_state_entries
                 WHERE scope_key = $1
                 ORDER BY namespace_order, namespace_id, key_name LIMIT $2",
            )
            .bind(scope_key)
            .bind(limit)
            .fetch_all(self.storage.pool())
            .await
        }
        .map_err(PostgresStorage::core_sqlx)?;
        let keys = rows
            .into_iter()
            .map(|row| {
                let encoded = row
                    .try_get::<String, _>("key_json")
                    .map_err(PostgresStorage::core_sqlx)?;
                serde_json::from_str(&encoded).map_err(|_| CoreError::Store {
                    reason: "PostgreSQL state key decoding failed".into(),
                })
            })
            .collect::<Result<Vec<StateKey>, _>>()?;
        let next = (keys.len() == usize::try_from(limit).unwrap_or_default())
            .then(|| keys.last().cloned())
            .flatten();
        Ok(StateKeyPage { keys, next })
    }

    async fn apply(
        &self,
        context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError> {
        mutation.validate()?;
        let (mut transaction, revision) = self
            .apply_operations(context, &mutation.scope, mutation.operations)
            .await?;
        let entries = Self::entries_on(&mut transaction, &mutation.scope).await?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(StateCommit {
            scope: mutation.scope,
            revision,
            entries,
        })
    }

    async fn apply_touched(
        &self,
        context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateTouched, CoreError> {
        mutation.validate()?;
        let operations = mutation.operations.clone();
        let (mut transaction, revision) = self
            .apply_operations(context, &mutation.scope, mutation.operations)
            .await?;
        let written = operations
            .iter()
            .filter_map(|operation| match operation {
                StateOperation::Set { key, .. } | StateOperation::Patch { key, .. } => {
                    Some(key.clone())
                }
                StateOperation::Clear { .. } | StateOperation::ClearAll { .. } => None,
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let entries = Self::entries_by_keys(&mut transaction, &mutation.scope, &written).await?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(StateTouched::from_commit(
            &operations,
            StateCommit {
                scope: mutation.scope,
                revision,
                entries,
            },
        ))
    }
}
