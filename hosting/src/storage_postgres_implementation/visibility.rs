use std::collections::BTreeSet as CollectionsBTreeSet;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::runtime::Handle as RuntimeHandle;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use flektor_contracts::domain::error::{CoreError, ErrorCode};
use flektor_contracts::domain::state::ExecutionView;
use flektor_contracts::domain::workflow::{
    EventKind, NodeStatus, WorkflowDocument, WorkflowStatus,
};
use flektor_contracts::ports::{
    MAX_VISIBILITY_ATTRIBUTE_BYTES, MAX_VISIBILITY_ATTRIBUTES, MAX_VISIBILITY_CARDINALITY,
    MAX_VISIBILITY_LAG_THRESHOLD_MS, MAX_VISIBILITY_REBUILD_RATE, ResourceLifecycle,
    VisibilityConfig,
};
use flektor_contracts::telemetry::names;
use metrics::{counter, histogram};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::{PgConnection, Row, postgres::PgRow, types::Json};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::storage_postgres_implementation::{PostgresStorage, PostgresStorageError};

pub use flektor_contracts::ports::{
    DEFAULT_VISIBILITY_ENABLED, DEFAULT_VISIBILITY_LAG_THRESHOLD_MS,
    DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES, DEFAULT_VISIBILITY_MAX_ATTRIBUTES,
    DEFAULT_VISIBILITY_MAX_CARDINALITY, DEFAULT_VISIBILITY_REBUILD_RATE,
};
pub const MAX_VISIBILITY_BATCH: usize = 256;
pub const MAX_VISIBILITY_LEASE_MS: u64 = 300_000;
const VISIBILITY_IDLE_POLL_INTERVAL_MS: u64 = 100;
const DEFAULT_VISIBILITY_LEASE_MS: u64 = 30_000;
const DEFAULT_SENSITIVE_ATTRIBUTE_NAMES: &[&str] = &[
    "authorization",
    "access_token",
    "refresh_token",
    "token",
    "id_token",
    "client_secret",
    "secret",
    "password",
    "api_key",
    "x-api-key",
    "messages",
    "prompt",
    "completion",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VisibilityAttributeType {
    Keyword,
    Int,
    Bool,
    DateTime,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VisibilityAttribute {
    pub name: String,
    pub value_type: VisibilityAttributeType,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VisibilitySchema {
    pub version: i32,
    pub attributes: Vec<VisibilityAttribute>,
}

impl VisibilitySchema {
    pub fn validate(&self) -> Result<(), PostgresStorageError> {
        if self.version <= 0 || self.attributes.len() > DEFAULT_VISIBILITY_MAX_ATTRIBUTES {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility schema",
            });
        }
        let mut names = CollectionsBTreeSet::new();
        for attribute in &self.attributes {
            if attribute.name.trim().is_empty()
                || attribute.name.trim() != attribute.name
                || attribute.name.len() > DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES
                || !names.insert(attribute.name.as_str())
            {
                return Err(PostgresStorageError::InvalidOption {
                    name: "visibility attribute",
                });
            }
        }
        Ok(())
    }

    fn validate_with_options(
        &self,
        options: &VisibilityOptions,
    ) -> Result<(), PostgresStorageError> {
        self.validate()?;
        if self.attributes.len() > options.max_attributes
            || self
                .attributes
                .iter()
                .any(|attribute| attribute.name.len() > options.max_attribute_bytes)
        {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility attribute schema",
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VisibilityOptions {
    pub lag_threshold: Duration,
    pub rebuild_rate_per_second: usize,
    pub max_attributes: usize,
    pub max_attribute_bytes: usize,
    pub max_cardinality: usize,
}

impl Default for VisibilityOptions {
    fn default() -> Self {
        Self {
            lag_threshold: Duration::from_millis(DEFAULT_VISIBILITY_LAG_THRESHOLD_MS),
            rebuild_rate_per_second: DEFAULT_VISIBILITY_REBUILD_RATE,
            max_attributes: DEFAULT_VISIBILITY_MAX_ATTRIBUTES,
            max_attribute_bytes: DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES,
            max_cardinality: DEFAULT_VISIBILITY_MAX_CARDINALITY,
        }
    }
}

impl VisibilityOptions {
    pub fn validate(&self) -> Result<(), PostgresStorageError> {
        if self.lag_threshold.is_zero()
            || self.lag_threshold > Duration::from_millis(MAX_VISIBILITY_LAG_THRESHOLD_MS)
            || !(1..=MAX_VISIBILITY_REBUILD_RATE).contains(&self.rebuild_rate_per_second)
            || !(1..=MAX_VISIBILITY_ATTRIBUTES).contains(&self.max_attributes)
            || !(1..=MAX_VISIBILITY_ATTRIBUTE_BYTES).contains(&self.max_attribute_bytes)
            || !(1..=MAX_VISIBILITY_CARDINALITY).contains(&self.max_cardinality)
        {
            return Err(PostgresStorageError::InvalidOption { name: "visibility" });
        }
        Ok(())
    }

    /// Converts runtime settings, validating limits even when indexing is disabled.
    pub fn from_config(config: &VisibilityConfig) -> Result<Option<Self>, PostgresStorageError> {
        let options = Self {
            lag_threshold: Duration::from_millis(config.lag_threshold_ms),
            rebuild_rate_per_second: config.rebuild_rate_per_second,
            max_attributes: config.max_attributes,
            max_attribute_bytes: config.max_attribute_bytes,
            max_cardinality: config.max_cardinality,
        };
        options.validate()?;
        Ok(config.enabled.then_some(options))
    }

    fn lease_duration(&self, lease: Option<Duration>) -> Result<Duration, PostgresStorageError> {
        let lease = lease.unwrap_or_else(|| Duration::from_millis(DEFAULT_VISIBILITY_LEASE_MS));
        if lease.is_zero() || lease > Duration::from_millis(MAX_VISIBILITY_LEASE_MS) {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility lease",
            });
        }
        Ok(lease)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VisibilityProgress {
    pub enabled: bool,
    pub indexed_through: u64,
    pub pending_updates: u64,
    pub indexed_rows: u64,
    pub last_indexed_at: Option<DateTime<Utc>>,
    pub lag_ms: u64,
    pub lag_exceeded: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VisibilityUpdateLease {
    pub scope: ProductScope,
    pub sequence: u64,
    pub execution: ExecutionRef,
    pub source_revision: i64,
    pub owner: String,
    pub fence: u64,
    pub expires_at: DateTime<Utc>,
    record: VisibilityIndexRecord,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VisibilityRebuildCursor {
    pub after: Option<ExecutionRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VisibilityRebuildReport {
    pub indexed: usize,
    pub cursor: VisibilityRebuildCursor,
    pub complete: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct VisibilityIndexRecord {
    scope: ProductScope,
    execution: ExecutionRef,
    workflow_id: String,
    workflow_version: String,
    pinned_workflow_version: String,
    pinned_build_id: Option<String>,
    workflow_digest: String,
    status: String,
    source_revision: i64,
    started_at: Option<DateTime<Utc>>,
    updated_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    parent: Option<ExecutionRef>,
    error_class: Option<String>,
    error_code: Option<String>,
    failed_node: Option<String>,
    schema_version: i32,
    attributes: Map<String, Value>,
}

impl VisibilityIndexRecord {
    fn from_view(
        view: &ExecutionView,
        updated_at: DateTime<Utc>,
        schema_version: i32,
        attributes: Map<String, Value>,
    ) -> Self {
        let latest_error = view
            .timeline
            .iter()
            .rev()
            .find_map(|entry| entry.error.as_ref().map(|error| error.code));
        let (error_class, error_code) = latest_error.map_or((None, None), |code| {
            (
                Some(Self::error_class(code)),
                Some(code.as_str().to_owned()),
            )
        });
        let failed_node = (view.status == WorkflowStatus::Failed)
            .then(|| {
                view.timeline
                    .iter()
                    .rev()
                    .find(|entry| entry.kind == EventKind::NodeFailedTerminal)
                    .map(|entry| entry.node_id.clone())
                    .or_else(|| {
                        view.nodes
                            .iter()
                            .filter(|(_, node)| node.status == NodeStatus::Failed)
                            .max_by_key(|(_, node)| node.finished_at)
                            .map(|(node_id, _)| node_id.clone())
                    })
            })
            .flatten();
        Self {
            scope: view.metadata.scope.clone(),
            execution: view.execution.clone(),
            workflow_id: view.metadata.workflow_id.clone(),
            workflow_version: view.metadata.version.clone(),
            pinned_workflow_version: view.metadata.version.clone(),
            pinned_build_id: view
                .pins
                .deployment
                .as_ref()
                .map(|deployment| deployment.build_id.clone()),
            workflow_digest: view.definition_hash.to_string(),
            status: view.status.as_str().to_owned(),
            source_revision: view.revision,
            started_at: view.started_at,
            updated_at,
            finished_at: view.finished_at,
            parent: view.metadata.parent_execution.clone(),
            error_class,
            error_code,
            failed_node,
            schema_version,
            attributes,
        }
    }

    fn attributes_from(
        view: &ExecutionView,
        schema: Option<&VisibilitySchema>,
        max_attributes: usize,
        max_attribute_bytes: usize,
    ) -> Result<Map<String, Value>, CoreError> {
        let Some(schema) = schema else {
            return Ok(Map::new());
        };
        if schema.attributes.len() > max_attributes
            || schema
                .attributes
                .iter()
                .any(|attribute| attribute.name.len() > max_attribute_bytes)
        {
            return Err(CoreError::InvalidCommand {
                reason: "visibility attribute schema exceeds configured limits".into(),
            });
        }
        let mut attributes = Map::new();
        for attribute in &schema.attributes {
            if Self::is_sensitive_attribute(view, &attribute.name) {
                continue;
            }
            let Some(value) = view.metadata.visibility_attributes.get(&attribute.name) else {
                continue;
            };
            let indexed_value = match attribute.value_type {
                VisibilityAttributeType::Keyword => {
                    value.as_str().map(|value| Value::String(value.to_owned()))
                }
                VisibilityAttributeType::Int => value.as_i64().map(Value::from),
                VisibilityAttributeType::Bool => value.as_bool().map(Value::from),
                VisibilityAttributeType::DateTime => value
                    .as_str()
                    .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
                    .map(|value| Value::String(value.to_utc().to_rfc3339())),
            }
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "visibility attribute value has an invalid type".into(),
            })?;
            let value_bytes = indexed_value
                .as_str()
                .map(str::len)
                .unwrap_or_else(|| indexed_value.to_string().len());
            if value_bytes > max_attribute_bytes {
                return Err(CoreError::InvalidCommand {
                    reason: "visibility attribute value exceeds configured size".into(),
                });
            }
            attributes.insert(attribute.name.clone(), indexed_value);
        }
        Ok(attributes)
    }

    fn is_sensitive_attribute(view: &ExecutionView, name: &str) -> bool {
        DEFAULT_SENSITIVE_ATTRIBUTE_NAMES
            .iter()
            .any(|sensitive| sensitive.eq_ignore_ascii_case(name))
            || view
                .definition
                .workflow
                .sensitive_data
                .iter()
                .any(|sensitive| sensitive.trim().eq_ignore_ascii_case(name))
    }

    fn error_class(code: ErrorCode) -> String {
        let class = code.class();
        if class.retryable {
            "retryable".into()
        } else if class.pausable {
            "pausable".into()
        } else if class.terminal {
            "terminal".into()
        } else {
            "non_terminal".into()
        }
    }
}

/// The scope settings that a publication depends on. A schema change advances `schema_revision`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct VisibilitySettings {
    max_attributes: i32,
    max_attribute_bytes: i32,
    max_cardinality: i32,
    schema_revision: i64,
}

impl VisibilitySettings {
    fn from_row(row: &PgRow) -> Result<Self, CoreError> {
        Ok(Self {
            max_attributes: row
                .try_get("max_attributes")
                .map_err(PostgresStorage::core_sqlx)?,
            max_attribute_bytes: row
                .try_get("max_attribute_bytes")
                .map_err(PostgresStorage::core_sqlx)?,
            max_cardinality: row
                .try_get("max_cardinality")
                .map_err(PostgresStorage::core_sqlx)?,
            schema_revision: row
                .try_get("schema_revision")
                .map_err(PostgresStorage::core_sqlx)?,
        })
    }

    /// Locks the row of an enabled scope and returns its last committed settings.
    async fn lock_on(
        connection: &mut PgConnection,
        scope: &ProductScope,
    ) -> Result<Option<Self>, CoreError> {
        let row = sqlx::query(
            "SELECT max_attributes, max_attribute_bytes, max_cardinality, schema_revision
             FROM flektor_visibility_scopes
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND enabled = TRUE
             FOR NO KEY UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_optional(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.as_ref().map(Self::from_row).transpose()
    }

    fn limit(value: i32) -> Result<usize, CoreError> {
        usize::try_from(value).map_err(|_| CoreError::InvalidCommand {
            reason: "visibility configuration is invalid".into(),
        })
    }
}

/// One visibility update that was prepared against the settings of its scope.
struct VisibilityPublication<'a> {
    view: &'a ExecutionView,
    settings: VisibilitySettings,
    schema: Option<VisibilitySchema>,
    attributes: Map<String, Value>,
    previous_attributes: Map<String, Value>,
}

impl<'a> VisibilityPublication<'a> {
    /// Reads the settings, the schema, and the last published attributes of the execution without a
    /// lock. Returns `None` when the scope is not enabled.
    ///
    /// The caller's transaction owns the execution, so no other publication can replace its
    /// attributes.
    async fn prepare_on(
        connection: &mut PgConnection,
        view: &'a ExecutionView,
    ) -> Result<Option<Self>, CoreError> {
        let scope = &view.metadata.scope;
        let Some(row) = sqlx::query(
            "SELECT scopes.max_attributes, scopes.max_attribute_bytes, scopes.max_cardinality,
                    scopes.schema_revision, schemas.schema_json,
                    CASE WHEN schemas.schema_json IS NOT NULL THEN COALESCE(
                        (SELECT payload -> 'attributes'
                         FROM flektor_visibility_index_updates
                         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                           AND execution_id = $5 AND run_id = $6 AND indexed_at IS NULL
                         ORDER BY sequence DESC LIMIT 1),
                        (SELECT attributes FROM flektor_execution_index
                         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                           AND execution_id = $5 AND run_id = $6))
                    END AS previous_attributes
             FROM flektor_visibility_scopes AS scopes
             LEFT JOIN flektor_visibility_attribute_schemas AS schemas
                ON schemas.organization_id = scopes.organization_id
               AND schemas.project_id = scopes.project_id
               AND schemas.environment = scopes.environment
               AND schemas.workflow_id = $4
             WHERE scopes.organization_id = $1 AND scopes.project_id = $2
               AND scopes.environment = $3 AND scopes.enabled = TRUE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&view.metadata.workflow_id)
        .bind(view.execution.execution_id.as_str())
        .bind(view.execution.run_id.as_str())
        .fetch_optional(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        else {
            return Ok(None);
        };
        let settings = VisibilitySettings::from_row(&row)?;
        let schema = row
            .try_get::<Option<Json<Value>>, _>("schema_json")
            .map_err(PostgresStorage::core_sqlx)?
            .map(|json| {
                serde_json::from_value::<VisibilitySchema>(json.0)
                    .ok()
                    .filter(|schema| schema.validate().is_ok())
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "visibility attribute schema is invalid".into(),
                    })
            })
            .transpose()?;
        let attributes = VisibilityIndexRecord::attributes_from(
            view,
            schema.as_ref(),
            VisibilitySettings::limit(settings.max_attributes)?,
            VisibilitySettings::limit(settings.max_attribute_bytes)?,
        )?;
        let previous_attributes = row
            .try_get::<Option<Json<Map<String, Value>>>, _>("previous_attributes")
            .map_err(PostgresStorage::core_sqlx)?
            .map(|attributes| attributes.0)
            .unwrap_or_default();
        Ok(Some(Self {
            view,
            settings,
            schema,
            attributes,
            previous_attributes,
        }))
    }

    /// Returns the attributes whose value this execution did not publish last, in schema order.
    fn new_values(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.schema
            .iter()
            .flat_map(|schema| &schema.attributes)
            .filter_map(|attribute| {
                let value = self.attributes.get(&attribute.name)?;
                (self.previous_attributes.get(&attribute.name) != Some(value))
                    .then_some((attribute.name.as_str(), value))
            })
    }

    fn has_new_values(&self) -> bool {
        self.new_values().next().is_some()
    }

    /// Rejects a value that would exceed the cardinality limit. The caller holds the scope row, so
    /// no other publication can add a value at the same time.
    ///
    /// A value that another execution already has needs no count, and the attribute index finds it.
    /// One scan then counts the values of every attribute that gets a value nobody has.
    ///
    /// `LIMIT 16` removes no value, because a scope accepts at most 16 attributes. PostgreSQL would
    /// otherwise plan for 100, and sort the scanned rows on disk instead of hashing them.
    async fn check_cardinality_on(&self, connection: &mut PgConnection) -> Result<(), CoreError> {
        let (names, values): (Vec<_>, Vec<_>) = self
            .new_values()
            .map(|(name, value)| (name, Json(value)))
            .unzip();
        if names.is_empty() {
            return Ok(());
        }
        let scope = &self.view.metadata.scope;
        let exceeded = sqlx::query_scalar::<_, bool>(
            "WITH pending AS (
                SELECT DISTINCT ON (execution_id, run_id)
                       execution_id, run_id, payload -> 'attributes' AS attributes
                FROM flektor_visibility_index_updates
                WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                  AND indexed_at IS NULL AND (execution_id, run_id) <> ($4, $5)
                ORDER BY execution_id, run_id, sequence DESC
             ), added AS (
                SELECT name, value
                FROM (SELECT * FROM unnest($6::text[], $7::jsonb[]) AS new_values(name, value)
                      LIMIT 16) AS changed
                WHERE NOT EXISTS (
                    SELECT 1 FROM pending WHERE attributes -> name = value
                ) AND NOT EXISTS (
                    SELECT 1 FROM flektor_execution_index AS idx
                    WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                      AND (execution_id, run_id) <> ($4, $5)
                      AND attributes @> jsonb_build_object(name, value)
                      AND NOT EXISTS (
                          SELECT 1 FROM pending
                          WHERE pending.execution_id = idx.execution_id
                            AND pending.run_id = idx.run_id
                      )
                )
             ), current_values AS (
                SELECT added.name, idx.attributes -> added.name AS value
                FROM flektor_execution_index AS idx CROSS JOIN added
                WHERE (SELECT EXISTS (SELECT 1 FROM added))
                  AND organization_id = $1 AND project_id = $2 AND environment = $3
                  AND (execution_id, run_id) <> ($4, $5)
                  AND NOT EXISTS (
                      SELECT 1 FROM pending
                      WHERE pending.execution_id = idx.execution_id
                        AND pending.run_id = idx.run_id
                  )
                GROUP BY 1, 2
                UNION ALL
                SELECT added.name, pending.attributes -> added.name
                FROM pending CROSS JOIN added
             )
             SELECT EXISTS (
                SELECT 1 FROM added
                WHERE (SELECT COUNT(DISTINCT value) FROM current_values
                       WHERE current_values.name = added.name) >= $8
             )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(self.view.execution.execution_id.as_str())
        .bind(self.view.execution.run_id.as_str())
        .bind(names)
        .bind(values)
        .bind(i64::from(self.settings.max_cardinality))
        .fetch_one(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if exceeded {
            return Err(CoreError::InvalidCommand {
                reason: "visibility attribute cardinality limit exceeded".into(),
            });
        }
        Ok(())
    }

    /// Takes the next sequence of the scope and stores the update in one statement. Returns `false`,
    /// and stores nothing, when the scope no longer has the settings of this publication.
    async fn store_on(
        &self,
        connection: &mut PgConnection,
        updated_at: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        let scope = &self.view.metadata.scope;
        let schema_version = self.schema.as_ref().map_or(1, |schema| schema.version);
        let record = VisibilityIndexRecord::from_view(
            self.view,
            updated_at,
            schema_version,
            self.attributes.clone(),
        );
        let payload = serde_json::to_value(&record).map_err(|_| CoreError::Store {
            reason: "visibility index serialization failed".into(),
        })?;
        let stored = sqlx::query(
            "WITH scope AS (
                UPDATE flektor_visibility_scopes
                SET next_sequence = next_sequence + 1
                WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                  AND enabled = TRUE AND max_attributes = $4 AND max_attribute_bytes = $5
                  AND max_cardinality = $6 AND schema_revision = $7
                RETURNING next_sequence - 1 AS sequence
             )
             INSERT INTO flektor_visibility_index_updates
                (organization_id, project_id, environment, sequence, execution_id, run_id,
                 source_revision, schema_version, payload, created_at)
             SELECT $1, $2, $3, sequence, $8, $9, $10, $11, $12, $13 FROM scope",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(self.settings.max_attributes)
        .bind(self.settings.max_attribute_bytes)
        .bind(self.settings.max_cardinality)
        .bind(self.settings.schema_revision)
        .bind(self.view.execution.execution_id.as_str())
        .bind(self.view.execution.run_id.as_str())
        .bind(self.view.revision)
        .bind(schema_version)
        .bind(Json(payload))
        .bind(updated_at)
        .execute(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        Ok(stored == 1)
    }
}

#[derive(Clone)]
pub struct PostgresVisibilityIndexer {
    storage: PostgresStorage,
    options: VisibilityOptions,
}

impl PostgresVisibilityIndexer {
    /// Builds the optional Host lifecycle resource selected by the global visibility setting.
    ///
    /// The owner is persisted in visibility leases and should be stable and unique per live
    /// indexer process. Disabled configuration returns `Ok(None)` without starting background
    /// work; enabled scopes are still controlled separately in PostgreSQL.
    pub fn resource_from_config(
        storage: PostgresStorage,
        config: &VisibilityConfig,
        owner: impl Into<String>,
    ) -> Result<Option<PostgresVisibilityResource>, PostgresStorageError> {
        let Some(options) = VisibilityOptions::from_config(config)? else {
            return Ok(None);
        };
        Self::new(storage, options)?.resource(owner).map(Some)
    }

    pub fn new(
        storage: PostgresStorage,
        options: VisibilityOptions,
    ) -> Result<Self, PostgresStorageError> {
        options.validate()?;
        Ok(Self { storage, options })
    }

    fn validate_scope(scope: &ProductScope) -> Result<(), PostgresStorageError> {
        scope
            .validate()
            .map_err(|_| PostgresStorageError::InvalidOption {
                name: "visibility scope",
            })
    }

    /// Wraps this indexer in a Host-managed background resource.
    pub fn resource(
        &self,
        owner: impl Into<String>,
    ) -> Result<PostgresVisibilityResource, PostgresStorageError> {
        let owner = owner.into();
        if owner.trim().is_empty() || owner.trim() != owner || owner.len() > 128 {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility lease owner",
            });
        }
        Ok(PostgresVisibilityResource {
            indexer: self.clone(),
            owner,
            task: Mutex::new(None),
        })
    }

    async fn enabled_scopes_after(
        &self,
        after: Option<&ProductScope>,
    ) -> Result<Vec<ProductScope>, PostgresStorageError> {
        let rows = sqlx::query(
            "SELECT scopes.organization_id, scopes.project_id, scopes.environment
             FROM flektor_visibility_scopes AS scopes
             WHERE scopes.enabled = TRUE
               AND EXISTS (
                   SELECT 1 FROM flektor_visibility_index_updates AS pending
                   WHERE pending.organization_id = scopes.organization_id
                     AND pending.project_id = scopes.project_id
                     AND pending.environment = scopes.environment
                     AND pending.indexed_at IS NULL
                     AND pending.sequence > scopes.indexed_through
               )
               AND ($1::TEXT IS NULL OR
                    (scopes.organization_id, scopes.project_id, scopes.environment) >
                    ($1, $2, $3))
             ORDER BY scopes.organization_id, scopes.project_id, scopes.environment
             LIMIT $4",
        )
        .bind(after.map(|scope| scope.organization_id.as_str()))
        .bind(after.map(|scope| scope.project_id.as_str()))
        .bind(after.map(|scope| scope.environment.as_str()))
        .bind(i64::try_from(MAX_VISIBILITY_BATCH).map_err(|_| {
            PostgresStorageError::InvalidOption {
                name: "visibility scope batch",
            }
        })?)
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;

        rows.into_iter()
            .map(|row| {
                ProductScope::new(
                    row.try_get::<String, _>("organization_id")
                        .map_err(PostgresStorageError::from_sqlx)?,
                    row.try_get::<String, _>("project_id")
                        .map_err(PostgresStorageError::from_sqlx)?,
                    row.try_get::<String, _>("environment")
                        .map_err(PostgresStorageError::from_sqlx)?,
                )
                .map_err(|_| PostgresStorageError::SchemaIncompatible)
            })
            .collect()
    }

    async fn run_resource(
        &self,
        owner: &str,
        mut cancellation: watch::Receiver<bool>,
    ) -> Result<(), CoreError> {
        let mut after = None;
        loop {
            if *cancellation.borrow() {
                return Ok(());
            }
            let scopes = tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    return Ok(());
                }
                scopes = self.enabled_scopes_after(after.as_ref()) => scopes
                    .map_err(|_| CoreError::Store { reason: "visibility indexer failed".into() })?,
            };
            if scopes.is_empty() {
                after = None;
                tokio::select! {
                    changed = cancellation.changed() => {
                        let _ = changed;
                        return Ok(());
                    }
                    _ = sleep(Duration::from_millis(VISIBILITY_IDLE_POLL_INTERVAL_MS)) => {}
                }
                continue;
            }

            after = if scopes.len() == MAX_VISIBILITY_BATCH {
                scopes.last().cloned()
            } else {
                None
            };
            for scope in scopes {
                let result = tokio::select! {
                    changed = cancellation.changed() => {
                        let _ = changed;
                        return Ok(());
                    }
                    result = self.process_batch(&scope, owner, Utc::now(), MAX_VISIBILITY_BATCH) => result,
                };
                result.map_err(|_| CoreError::Store {
                    reason: "visibility indexer failed".into(),
                })?;
            }
        }
    }

    pub async fn set_scope_enabled(
        &self,
        scope: &ProductScope,
        enabled: bool,
        now: DateTime<Utc>,
    ) -> Result<(), PostgresStorageError> {
        Self::validate_scope(scope)?;
        let lag_threshold_ms =
            i64::try_from(self.options.lag_threshold.as_millis()).map_err(|_| {
                PostgresStorageError::InvalidOption {
                    name: "visibility lag threshold",
                }
            })?;
        let rebuild_rate = i32::try_from(self.options.rebuild_rate_per_second).map_err(|_| {
            PostgresStorageError::InvalidOption {
                name: "visibility rebuild rate",
            }
        })?;
        sqlx::query(
            "INSERT INTO flektor_visibility_scopes
                (organization_id, project_id, environment, enabled, lag_threshold_ms,
                 rebuild_rate_per_second, max_attributes, max_attribute_bytes,
                 max_cardinality, rebuild_tokens, rebuild_refilled_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $6::BIGINT, $10)
             ON CONFLICT (organization_id, project_id, environment)
             DO UPDATE SET enabled = EXCLUDED.enabled,
                           lag_threshold_ms = EXCLUDED.lag_threshold_ms,
                           rebuild_rate_per_second = EXCLUDED.rebuild_rate_per_second,
                           max_attributes = EXCLUDED.max_attributes,
                           max_attribute_bytes = EXCLUDED.max_attribute_bytes,
                           max_cardinality = EXCLUDED.max_cardinality,
                           rebuild_tokens = LEAST(flektor_visibility_scopes.rebuild_tokens,
                                                  EXCLUDED.rebuild_rate_per_second),
                           rebuild_refilled_at = EXCLUDED.rebuild_refilled_at",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(enabled)
        .bind(lag_threshold_ms)
        .bind(rebuild_rate)
        .bind(i32::try_from(self.options.max_attributes).unwrap_or(i32::MAX))
        .bind(i32::try_from(self.options.max_attribute_bytes).unwrap_or(i32::MAX))
        .bind(i32::try_from(self.options.max_cardinality).unwrap_or(i32::MAX))
        .bind(now)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        Ok(())
    }

    pub async fn register_schema(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        schema: &VisibilitySchema,
        now: DateTime<Utc>,
    ) -> Result<(), PostgresStorageError> {
        Self::validate_scope(scope)?;
        schema.validate_with_options(&self.options)?;
        if workflow_id.trim().is_empty() || workflow_id.trim() != workflow_id {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility workflow",
            });
        }
        let schema_json =
            serde_json::to_value(schema).map_err(|_| PostgresStorageError::Serialization)?;
        let mut tx = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let lag_threshold_ms =
            i64::try_from(self.options.lag_threshold.as_millis()).map_err(|_| {
                PostgresStorageError::InvalidOption {
                    name: "visibility lag threshold",
                }
            })?;
        let rebuild_rate = i32::try_from(self.options.rebuild_rate_per_second).map_err(|_| {
            PostgresStorageError::InvalidOption {
                name: "visibility rebuild rate",
            }
        })?;
        sqlx::query(
            "INSERT INTO flektor_visibility_scopes
                (organization_id, project_id, environment, lag_threshold_ms,
                 rebuild_rate_per_second, max_attributes, max_attribute_bytes,
                 max_cardinality, rebuild_tokens, rebuild_refilled_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $5::BIGINT, $9)
             ON CONFLICT (organization_id, project_id, environment) DO NOTHING",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(lag_threshold_ms)
        .bind(rebuild_rate)
        .bind(i32::try_from(self.options.max_attributes).unwrap_or(i32::MAX))
        .bind(i32::try_from(self.options.max_attribute_bytes).unwrap_or(i32::MAX))
        .bind(i32::try_from(self.options.max_cardinality).unwrap_or(i32::MAX))
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        sqlx::query(
            "UPDATE flektor_visibility_scopes
             SET lag_threshold_ms = $4, rebuild_rate_per_second = $5,
                 max_attributes = $6, max_attribute_bytes = $7,
                 max_cardinality = $8,
                 rebuild_tokens = LEAST(rebuild_tokens, $5::BIGINT),
                 rebuild_refilled_at = $9
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(lag_threshold_ms)
        .bind(rebuild_rate)
        .bind(i32::try_from(self.options.max_attributes).unwrap_or(i32::MAX))
        .bind(i32::try_from(self.options.max_attribute_bytes).unwrap_or(i32::MAX))
        .bind(i32::try_from(self.options.max_cardinality).unwrap_or(i32::MAX))
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let current = sqlx::query(
            "SELECT schema_version, schema_json FROM flektor_visibility_attribute_schemas
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND workflow_id = $4 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let schema_changed = if let Some(current) = current {
            let current_version: i32 = current
                .try_get("schema_version")
                .map_err(PostgresStorageError::from_sqlx)?;
            let current_json: Json<Value> = current
                .try_get("schema_json")
                .map_err(PostgresStorageError::from_sqlx)?;
            if schema.version < current_version
                || (schema.version == current_version && current_json.0 != schema_json)
            {
                return Err(PostgresStorageError::SchemaIncompatible);
            }
            current_version != schema.version || current_json.0 != schema_json
        } else {
            true
        };
        sqlx::query(
            "INSERT INTO flektor_visibility_attribute_schemas
                (organization_id, project_id, environment, workflow_id,
                 schema_version, schema_json, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (organization_id, project_id, environment, workflow_id)
             DO UPDATE SET schema_version = EXCLUDED.schema_version,
                           schema_json = EXCLUDED.schema_json,
                           updated_at = EXCLUDED.updated_at",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(workflow_id)
        .bind(schema.version)
        .bind(Json(schema_json))
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if schema_changed {
            sqlx::query(
                "UPDATE flektor_visibility_scopes
                 SET schema_revision = schema_revision + 1
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        }
        tx.commit().await.map_err(PostgresStorageError::from_sqlx)
    }

    pub async fn progress(
        &self,
        scope: &ProductScope,
        now: DateTime<Utc>,
    ) -> Result<VisibilityProgress, PostgresStorageError> {
        let state = sqlx::query(
            "SELECT enabled, indexed_through, last_indexed_at, lag_threshold_ms
             FROM flektor_visibility_scopes
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let Some(state) = state else {
            return Ok(VisibilityProgress {
                enabled: false,
                indexed_through: 0,
                pending_updates: 0,
                indexed_rows: 0,
                last_indexed_at: None,
                lag_ms: 0,
                lag_exceeded: false,
            });
        };
        let enabled: bool = state
            .try_get("enabled")
            .map_err(PostgresStorageError::from_sqlx)?;
        let indexed_through: i64 = state
            .try_get("indexed_through")
            .map_err(PostgresStorageError::from_sqlx)?;
        let last_indexed_at: Option<DateTime<Utc>> = state
            .try_get("last_indexed_at")
            .map_err(PostgresStorageError::from_sqlx)?;
        let threshold_ms: i64 = state
            .try_get("lag_threshold_ms")
            .map_err(PostgresStorageError::from_sqlx)?;
        let pending_updates: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_visibility_index_updates
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND indexed_at IS NULL",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_one(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let indexed_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_execution_index
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_one(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let oldest_pending: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT MIN(created_at) FROM flektor_visibility_index_updates
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND indexed_at IS NULL",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_one(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let lag_ms = oldest_pending
            .map(|created_at| {
                u64::try_from(
                    now.signed_duration_since(created_at)
                        .num_milliseconds()
                        .max(0),
                )
                .unwrap_or(u64::MAX)
            })
            .unwrap_or_default();
        let threshold_ms = u64::try_from(threshold_ms).unwrap_or(u64::MAX);
        let progress = VisibilityProgress {
            enabled,
            indexed_through: u64::try_from(indexed_through).unwrap_or_default(),
            pending_updates: u64::try_from(pending_updates).unwrap_or_default(),
            indexed_rows: u64::try_from(indexed_rows).unwrap_or_default(),
            last_indexed_at,
            lag_ms,
            lag_exceeded: lag_ms > threshold_ms,
        };
        Self::record_progress(&progress);
        Ok(progress)
    }

    fn record_progress(progress: &VisibilityProgress) {
        histogram!(names::VISIBILITY_LAG_MS).record(progress.lag_ms as f64);
        histogram!(names::VISIBILITY_PENDING_UPDATES).record(progress.pending_updates as f64);
        histogram!(names::VISIBILITY_INDEXED_ROWS).record(progress.indexed_rows as f64);
    }

    pub async fn claim_next(
        &self,
        scope: &ProductScope,
        owner: &str,
        now: DateTime<Utc>,
        lease: Option<Duration>,
    ) -> Result<Option<VisibilityUpdateLease>, PostgresStorageError> {
        Self::validate_scope(scope)?;
        if owner.trim().is_empty() || owner.trim() != owner || owner.len() > 128 {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility lease owner",
            });
        }
        let lease = self.options.lease_duration(lease)?;
        let lease_ms =
            i64::try_from(lease.as_millis()).map_err(|_| PostgresStorageError::InvalidOption {
                name: "visibility lease",
            })?;
        let mut tx = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let row = sqlx::query(
            "UPDATE flektor_visibility_index_updates AS updates
             SET lease_owner = $4,
                 lease_fence = lease_fence + 1,
                 lease_expires_at = $5 + ($6 * INTERVAL '1 millisecond')
             WHERE updates.organization_id = $1
               AND updates.project_id = $2
               AND updates.environment = $3
               AND updates.sequence = (
                   SELECT MIN(pending.sequence)
                   FROM flektor_visibility_index_updates AS pending
                   JOIN flektor_visibility_scopes AS scopes
                     USING (organization_id, project_id, environment)
                   WHERE pending.organization_id = $1
                     AND pending.project_id = $2
                     AND pending.environment = $3
                     AND pending.indexed_at IS NULL
                     AND pending.sequence > scopes.indexed_through
                     AND scopes.enabled = TRUE
               )
               AND updates.indexed_at IS NULL
               AND (updates.lease_expires_at IS NULL OR updates.lease_expires_at <= $5)
             RETURNING updates.sequence, updates.execution_id, updates.run_id,
                       updates.source_revision, updates.schema_version, updates.payload,
                       updates.lease_fence, updates.lease_expires_at",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(owner)
        .bind(now)
        .bind(lease_ms)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let Some(row) = row else {
            tx.commit().await.map_err(PostgresStorageError::from_sqlx)?;
            return Ok(None);
        };
        let payload: Json<Value> = row
            .try_get("payload")
            .map_err(PostgresStorageError::from_sqlx)?;
        let record: VisibilityIndexRecord =
            serde_json::from_value(payload.0).map_err(|_| PostgresStorageError::Serialization)?;
        let lease = VisibilityUpdateLease {
            scope: scope.clone(),
            sequence: u64::try_from(
                row.try_get::<i64, _>("sequence")
                    .map_err(PostgresStorageError::from_sqlx)?,
            )
            .map_err(|_| PostgresStorageError::SchemaIncompatible)?,
            execution: ExecutionRef::new(
                row.try_get::<String, _>("execution_id")
                    .map_err(PostgresStorageError::from_sqlx)?,
                row.try_get::<String, _>("run_id")
                    .map_err(PostgresStorageError::from_sqlx)?,
            )
            .map_err(|_| PostgresStorageError::SchemaIncompatible)?,
            source_revision: row
                .try_get("source_revision")
                .map_err(PostgresStorageError::from_sqlx)?,
            owner: owner.to_owned(),
            fence: u64::try_from(
                row.try_get::<i64, _>("lease_fence")
                    .map_err(PostgresStorageError::from_sqlx)?,
            )
            .map_err(|_| PostgresStorageError::SchemaIncompatible)?,
            expires_at: row
                .try_get("lease_expires_at")
                .map_err(PostgresStorageError::from_sqlx)?,
            record,
        };
        tx.commit().await.map_err(PostgresStorageError::from_sqlx)?;
        Ok(Some(lease))
    }

    pub async fn apply(
        &self,
        lease: VisibilityUpdateLease,
        now: DateTime<Utc>,
    ) -> Result<(), PostgresStorageError> {
        if lease.sequence == 0 || lease.fence == 0 || lease.owner.trim().is_empty() {
            return Err(PostgresStorageError::StaleFence);
        }
        let mut tx = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let applied = sqlx::query(
            "SELECT indexed_through FROM flektor_visibility_scopes
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
             FOR UPDATE",
        )
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let Some(applied) = applied else {
            return Err(PostgresStorageError::StaleFence);
        };
        let indexed_through: i64 = applied
            .try_get("indexed_through")
            .map_err(PostgresStorageError::from_sqlx)?;
        let lease_sequence =
            i64::try_from(lease.sequence).map_err(|_| PostgresStorageError::StaleFence)?;
        if lease_sequence <= indexed_through {
            return Err(PostgresStorageError::StaleFence);
        }
        let earlier_pending: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_visibility_index_updates
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND sequence > $4 AND sequence < $5 AND indexed_at IS NULL
             )",
        )
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .bind(indexed_through)
        .bind(lease_sequence)
        .fetch_one(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if earlier_pending {
            return Err(PostgresStorageError::StaleFence);
        }
        sqlx::query(
            "INSERT INTO flektor_execution_index
                (organization_id, project_id, environment, execution_id, run_id,
                 workflow_id, workflow_version, pinned_workflow_version, pinned_build_id,
                 workflow_digest, status, source_revision,
                 started_at, updated_at, finished_at, parent_execution_id, parent_run_id,
                 error_class, error_code, failed_node, schema_version, attributes, indexed_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                     $16, $17, $18, $19, $20, $21, $22, $23)
             ON CONFLICT (organization_id, project_id, environment, execution_id, run_id)
             DO UPDATE SET workflow_id = EXCLUDED.workflow_id,
                           workflow_version = EXCLUDED.workflow_version,
                           pinned_workflow_version = EXCLUDED.pinned_workflow_version,
                           pinned_build_id = EXCLUDED.pinned_build_id,
                           workflow_digest = EXCLUDED.workflow_digest,
                           status = EXCLUDED.status,
                           source_revision = EXCLUDED.source_revision,
                           started_at = EXCLUDED.started_at,
                           updated_at = EXCLUDED.updated_at,
                           finished_at = EXCLUDED.finished_at,
                           parent_execution_id = EXCLUDED.parent_execution_id,
                           parent_run_id = EXCLUDED.parent_run_id,
                           error_class = EXCLUDED.error_class,
                           error_code = EXCLUDED.error_code,
                           failed_node = EXCLUDED.failed_node,
                           schema_version = EXCLUDED.schema_version,
                           attributes = EXCLUDED.attributes,
                           indexed_at = EXCLUDED.indexed_at
             WHERE EXCLUDED.source_revision > flektor_execution_index.source_revision",
        )
        .bind(&lease.record.scope.organization_id)
        .bind(&lease.record.scope.project_id)
        .bind(&lease.record.scope.environment)
        .bind(lease.record.execution.execution_id.as_str())
        .bind(lease.record.execution.run_id.as_str())
        .bind(&lease.record.workflow_id)
        .bind(&lease.record.workflow_version)
        .bind(&lease.record.pinned_workflow_version)
        .bind(&lease.record.pinned_build_id)
        .bind(&lease.record.workflow_digest)
        .bind(&lease.record.status)
        .bind(lease.record.source_revision)
        .bind(lease.record.started_at)
        .bind(lease.record.updated_at)
        .bind(lease.record.finished_at)
        .bind(
            lease
                .record
                .parent
                .as_ref()
                .map(|parent| parent.execution_id.as_str()),
        )
        .bind(
            lease
                .record
                .parent
                .as_ref()
                .map(|parent| parent.run_id.as_str()),
        )
        .bind(&lease.record.error_class)
        .bind(&lease.record.error_code)
        .bind(&lease.record.failed_node)
        .bind(lease.record.schema_version)
        .bind(Json(lease.record.attributes.clone()))
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let acknowledged = sqlx::query(
            "UPDATE flektor_visibility_index_updates
             SET indexed_at = $1, lease_owner = NULL, lease_expires_at = NULL
             WHERE organization_id = $2 AND project_id = $3 AND environment = $4
               AND sequence = $5 AND execution_id = $6 AND run_id = $7
               AND source_revision = $8 AND lease_owner = $9 AND lease_fence = $10
               AND lease_expires_at > $1 AND indexed_at IS NULL",
        )
        .bind(now)
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .bind(i64::try_from(lease.sequence).map_err(|_| PostgresStorageError::StaleFence)?)
        .bind(lease.execution.execution_id.as_str())
        .bind(lease.execution.run_id.as_str())
        .bind(lease.source_revision)
        .bind(&lease.owner)
        .bind(i64::try_from(lease.fence).map_err(|_| PostgresStorageError::StaleFence)?)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .rows_affected();
        if acknowledged != 1 {
            return Err(PostgresStorageError::StaleFence);
        }
        let advanced = sqlx::query(
            "UPDATE flektor_visibility_scopes
             SET indexed_through = $1, last_indexed_at = $2
             WHERE organization_id = $3 AND project_id = $4 AND environment = $5
               AND indexed_through < $1",
        )
        .bind(i64::try_from(lease.sequence).map_err(|_| PostgresStorageError::StaleFence)?)
        .bind(now)
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .rows_affected();
        if advanced != 1 {
            return Err(PostgresStorageError::StaleFence);
        }
        tx.commit().await.map_err(PostgresStorageError::from_sqlx)
    }

    pub async fn process_batch(
        &self,
        scope: &ProductScope,
        owner: &str,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<usize, PostgresStorageError> {
        if !(1..=MAX_VISIBILITY_BATCH).contains(&limit) {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility batch",
            });
        }
        let mut processed = 0;
        while processed < limit {
            let Some(lease) = self.claim_next(scope, owner, now, None).await? else {
                break;
            };
            self.apply(lease, now).await?;
            processed += 1;
        }
        Ok(processed)
    }

    pub async fn rebuild_batch(
        &self,
        scope: &ProductScope,
        cursor: VisibilityRebuildCursor,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<VisibilityRebuildReport, PostgresStorageError> {
        if !(1..=MAX_VISIBILITY_BATCH).contains(&limit) {
            return Err(PostgresStorageError::InvalidOption {
                name: "visibility rebuild batch",
            });
        }
        Self::validate_scope(scope)?;
        let candidate_limit = limit.min(MAX_VISIBILITY_BATCH);
        let rows = sqlx::query(
            "SELECT executions.execution_id, executions.run_id,
                    latest.event_json -> 'after' AS view_json,
                    executions.definition_json, latest.created_at
             FROM flektor_executions AS executions
             LEFT JOIN LATERAL (
                 SELECT event_json, created_at
                 FROM flektor_execution_events
                 WHERE execution_id = executions.execution_id
                   AND run_id = executions.run_id
                 ORDER BY sequence DESC LIMIT 1
             ) AS latest ON TRUE
             WHERE executions.organization_id = $1
               AND executions.project_id = $2
               AND executions.environment = $3
               AND ($4::TEXT IS NULL OR (executions.execution_id, executions.run_id) > ($4, $5))
             ORDER BY executions.execution_id, executions.run_id
             LIMIT $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(
            cursor
                .after
                .as_ref()
                .map(|execution| execution.execution_id.as_str()),
        )
        .bind(
            cursor
                .after
                .as_ref()
                .map(|execution| execution.run_id.as_str()),
        )
        .bind(
            i64::try_from(candidate_limit).map_err(|_| PostgresStorageError::InvalidOption {
                name: "visibility rebuild batch",
            })?,
        )
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if rows.is_empty() {
            return Ok(VisibilityRebuildReport {
                indexed: 0,
                cursor,
                complete: true,
            });
        }
        let mut token_tx = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_visibility_scopes
                (organization_id, project_id, environment)
             VALUES ($1, $2, $3)
             ON CONFLICT (organization_id, project_id, environment) DO NOTHING",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .execute(&mut *token_tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let (stored_tokens, refilled_at, configured_rate): (i64, DateTime<Utc>, i32) =
            sqlx::query_as(
                "SELECT rebuild_tokens, rebuild_refilled_at, rebuild_rate_per_second
             FROM flektor_visibility_scopes
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
             FOR UPDATE",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .fetch_one(&mut *token_tx)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let rate = i64::from(configured_rate);
        let elapsed_ms = now
            .signed_duration_since(refilled_at)
            .num_milliseconds()
            .max(0);
        let refilled = elapsed_ms
            .checked_mul(rate)
            .map(|tokens| tokens / 1_000)
            .unwrap_or(rate);
        let available_tokens = stored_tokens.saturating_add(refilled).min(rate);
        let indexed_limit = rows
            .len()
            .min(usize::try_from(available_tokens).unwrap_or_default());
        if indexed_limit == 0 {
            sqlx::query(
                "UPDATE flektor_visibility_scopes SET rebuild_tokens = $1, rebuild_refilled_at = $2
                 WHERE organization_id = $3 AND project_id = $4 AND environment = $5",
            )
            .bind(available_tokens)
            .bind(now)
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .execute(&mut *token_tx)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
            token_tx
                .commit()
                .await
                .map_err(PostgresStorageError::from_sqlx)?;
            return Ok(VisibilityRebuildReport {
                indexed: 0,
                cursor,
                complete: false,
            });
        }
        let remaining_tokens =
            available_tokens.saturating_sub(i64::try_from(indexed_limit).unwrap_or(i64::MAX));
        sqlx::query(
            "UPDATE flektor_visibility_scopes
             SET rebuild_tokens = $1, rebuild_refilled_at = $2
             WHERE organization_id = $3 AND project_id = $4 AND environment = $5",
        )
        .bind(remaining_tokens)
        .bind(now)
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .execute(&mut *token_tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        token_tx
            .commit()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let mut index_tx = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let mut indexed = 0;
        let mut next = cursor;
        for row in rows.iter().take(indexed_limit) {
            let execution_id: String = row
                .try_get("execution_id")
                .map_err(PostgresStorageError::from_sqlx)?;
            let run_id: String = row
                .try_get("run_id")
                .map_err(PostgresStorageError::from_sqlx)?;
            let view_json: Option<Json<Value>> = row
                .try_get("view_json")
                .map_err(PostgresStorageError::from_sqlx)?;
            let Some(view_json) = view_json else {
                return Err(PostgresStorageError::SchemaIncompatible);
            };
            let view: ExecutionView = serde_json::from_value(view_json.0)
                .map_err(|_| PostgresStorageError::Serialization)?;
            let definition_json: Json<Value> = row
                .try_get("definition_json")
                .map_err(PostgresStorageError::from_sqlx)?;
            let definition: WorkflowDocument = serde_json::from_value(definition_json.0)
                .map_err(|_| PostgresStorageError::Serialization)?;
            let mut view = view;
            view.definition = Arc::new(definition);
            if view.execution.execution_id.as_ref() != execution_id
                || view.execution.run_id.as_ref() != run_id
                || view.metadata.scope != *scope
            {
                return Err(PostgresStorageError::SchemaIncompatible);
            }
            let schema = Self::schema_on(&mut index_tx, scope, &view.metadata.workflow_id).await?;
            if let Some(schema) = &schema {
                schema.validate_with_options(&self.options)?;
            }
            let schema_version = schema.as_ref().map_or(1, |schema| schema.version);
            let attributes = VisibilityIndexRecord::attributes_from(
                &view,
                schema.as_ref(),
                self.options.max_attributes,
                self.options.max_attribute_bytes,
            )
            .map_err(|_| PostgresStorageError::SchemaIncompatible)?;
            let updated_at: DateTime<Utc> = row
                .try_get("created_at")
                .map_err(PostgresStorageError::from_sqlx)?;
            let record =
                VisibilityIndexRecord::from_view(&view, updated_at, schema_version, attributes);
            Self::upsert_record_on(&mut index_tx, &record, now).await?;
            next.after = Some(view.execution);
            indexed += 1;
        }
        index_tx
            .commit()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        if indexed > 0 {
            sqlx::query(
                "UPDATE flektor_visibility_scopes SET last_indexed_at = $1
                 WHERE organization_id = $2 AND project_id = $3 AND environment = $4",
            )
            .bind(now)
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .execute(self.storage.pool())
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
            counter!(names::VISIBILITY_REBUILT_ROWS_TOTAL).increment(indexed as u64);
        }
        Ok(VisibilityRebuildReport {
            indexed,
            cursor: next,
            complete: indexed == rows.len() && rows.len() < candidate_limit,
        })
    }

    async fn schema_on(
        connection: &mut PgConnection,
        scope: &ProductScope,
        workflow_id: &str,
    ) -> Result<Option<VisibilitySchema>, PostgresStorageError> {
        let schema = sqlx::query_scalar::<_, Json<Value>>(
            "SELECT schema_json FROM flektor_visibility_attribute_schemas
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND workflow_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(workflow_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .map(|value| {
            serde_json::from_value::<VisibilitySchema>(value.0)
                .map_err(|_| PostgresStorageError::SchemaIncompatible)
        })
        .transpose()?;
        if let Some(schema) = &schema {
            schema.validate()?;
        }
        Ok(schema)
    }

    async fn upsert_record_on(
        connection: &mut PgConnection,
        record: &VisibilityIndexRecord,
        indexed_at: DateTime<Utc>,
    ) -> Result<(), PostgresStorageError> {
        sqlx::query(
            "INSERT INTO flektor_execution_index
                (organization_id, project_id, environment, execution_id, run_id,
                 workflow_id, workflow_version, pinned_workflow_version, pinned_build_id,
                 workflow_digest, status, source_revision,
                 started_at, updated_at, finished_at, parent_execution_id, parent_run_id,
                 error_class, error_code, failed_node, schema_version, attributes, indexed_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                     $16, $17, $18, $19, $20, $21, $22, $23)
             ON CONFLICT (organization_id, project_id, environment, execution_id, run_id)
             DO UPDATE SET workflow_id = EXCLUDED.workflow_id,
                           workflow_version = EXCLUDED.workflow_version,
                           pinned_workflow_version = EXCLUDED.pinned_workflow_version,
                           pinned_build_id = EXCLUDED.pinned_build_id,
                           workflow_digest = EXCLUDED.workflow_digest,
                           status = EXCLUDED.status,
                           source_revision = EXCLUDED.source_revision,
                           started_at = EXCLUDED.started_at,
                           updated_at = EXCLUDED.updated_at,
                           finished_at = EXCLUDED.finished_at,
                           parent_execution_id = EXCLUDED.parent_execution_id,
                           parent_run_id = EXCLUDED.parent_run_id,
                           error_class = EXCLUDED.error_class,
                           error_code = EXCLUDED.error_code,
                           failed_node = EXCLUDED.failed_node,
                           schema_version = EXCLUDED.schema_version,
                           attributes = EXCLUDED.attributes,
                           indexed_at = EXCLUDED.indexed_at
             WHERE EXCLUDED.source_revision > flektor_execution_index.source_revision",
        )
        .bind(&record.scope.organization_id)
        .bind(&record.scope.project_id)
        .bind(&record.scope.environment)
        .bind(record.execution.execution_id.as_str())
        .bind(record.execution.run_id.as_str())
        .bind(&record.workflow_id)
        .bind(&record.workflow_version)
        .bind(&record.pinned_workflow_version)
        .bind(&record.pinned_build_id)
        .bind(&record.workflow_digest)
        .bind(&record.status)
        .bind(record.source_revision)
        .bind(record.started_at)
        .bind(record.updated_at)
        .bind(record.finished_at)
        .bind(
            record
                .parent
                .as_ref()
                .map(|parent| parent.execution_id.as_str()),
        )
        .bind(record.parent.as_ref().map(|parent| parent.run_id.as_str()))
        .bind(&record.error_class)
        .bind(&record.error_code)
        .bind(&record.failed_node)
        .bind(record.schema_version)
        .bind(Json(record.attributes.clone()))
        .bind(indexed_at)
        .execute(&mut *connection)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        Ok(())
    }

    /// Publishes the visibility update of a committed view, when its scope is enabled.
    ///
    /// The scope row orders the updates, so its lock lasts until the transaction ends. Everything
    /// that does not depend on other executions happens before that lock.
    pub(crate) async fn append_update_on(
        connection: &mut PgConnection,
        view: &ExecutionView,
        updated_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let Some(mut publication) = VisibilityPublication::prepare_on(connection, view).await?
        else {
            return Ok(());
        };
        if !publication.has_new_values() && publication.store_on(connection, updated_at).await? {
            return Ok(());
        }
        let Some(settings) = VisibilitySettings::lock_on(connection, &view.metadata.scope).await?
        else {
            return Ok(());
        };
        if settings != publication.settings {
            let Some(current) = VisibilityPublication::prepare_on(connection, view).await? else {
                return Ok(());
            };
            publication = current;
        }
        publication.check_cardinality_on(connection).await?;
        if !publication.store_on(connection, updated_at).await? {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }
}

struct VisibilityResourceTask {
    cancellation: watch::Sender<bool>,
    handle: JoinHandle<Result<(), CoreError>>,
}

/// Cancellable PostgreSQL visibility worker for registration with `HostBuilder::resource`.
///
/// The task slot is mutex-protected because synchronous start/quiesce callbacks and asynchronous
/// health/shutdown callbacks share the same worker handle. The spawned task owns an indexer clone
/// so it retains its PostgreSQL pool until Host shutdown completes.
pub struct PostgresVisibilityResource {
    indexer: PostgresVisibilityIndexer,
    owner: String,
    task: Mutex<Option<VisibilityResourceTask>>,
}

#[async_trait]
impl ResourceLifecycle for PostgresVisibilityResource {
    fn start(&self) -> Result<(), CoreError> {
        let runtime = RuntimeHandle::try_current().map_err(|_| CoreError::Store {
            reason: "visibility indexer runtime is unavailable".into(),
        })?;
        let mut task = self.task.lock().map_err(|_| CoreError::Store {
            reason: "visibility indexer state is unavailable".into(),
        })?;
        if task.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "visibility indexer is already started".into(),
            });
        }
        let (cancellation, receiver) = watch::channel(false);
        let indexer = self.indexer.clone();
        let owner = self.owner.clone();
        let handle = runtime.spawn(async move { indexer.run_resource(&owner, receiver).await });
        *task = Some(VisibilityResourceTask {
            cancellation,
            handle,
        });
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-visibility-indexer"
    }

    fn quiesce(&self) {
        if let Ok(task) = self.task.lock()
            && let Some(task) = task.as_ref()
        {
            task.cancellation.send_replace(true);
        }
    }

    async fn health(&self) -> Result<(), CoreError> {
        let task = self.task.lock().map_err(|_| CoreError::Store {
            reason: "visibility indexer state is unavailable".into(),
        })?;
        if task.as_ref().is_some_and(|task| !task.handle.is_finished()) {
            Ok(())
        } else {
            Err(CoreError::Store {
                reason: "visibility indexer is unavailable".into(),
            })
        }
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        let task = self
            .task
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "visibility indexer state is unavailable".into(),
            })?
            .take();
        let Some(mut task) = task else {
            return Ok(());
        };
        task.cancellation.send_replace(true);
        match timeout(deadline, &mut task.handle).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(CoreError::Store {
                reason: "visibility indexer task failed".into(),
            }),
            Err(_) => {
                task.handle.abort();
                let _ = task.handle.await;
                Err(CoreError::Store {
                    reason: "visibility indexer shutdown timed out".into(),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use chrono::Utc;
    use flektor_contracts::domain::{
        context::{ExecutionRef, ProductScope},
        state::{
            ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, NodeState,
            TimelineEntry,
        },
        utils::Version,
        workflow::{EventKind, NodeStatus, Workflow, WorkflowDocument, WorkflowStatus},
    };
    use flektor_contracts::{
        ports::VisibilityConfig,
        telemetry::{MetricCatalog, MetricKind, names},
    };
    use serde_json::{Value, json};

    use super::VisibilityIndexRecord;
    use crate::storage_postgres_implementation::{
        DEFAULT_VISIBILITY_LAG_THRESHOLD_MS, DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES,
        DEFAULT_VISIBILITY_MAX_ATTRIBUTES, DEFAULT_VISIBILITY_MAX_CARDINALITY,
        DEFAULT_VISIBILITY_REBUILD_RATE, VisibilityAttribute, VisibilityAttributeType,
        VisibilityOptions, VisibilitySchema,
    };

    fn execution_view() -> ExecutionView {
        let execution = ExecutionRef::new("visibility-execution", "run-0").expect("execution");
        let snapshot = FeatureDecisionSnapshot::empty();
        let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
            "execution": execution,
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "metadata": {
                "namespace": "test",
                "environment": "integration",
                "workflowId": "visibility-workflow",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            }
        }))
        .expect("execution view");
        view.definition = Arc::new(WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "visibility-workflow".into(),
                sensitive_data: vec!["account.ssn".into()],
                ..Workflow::default()
            },
            Vec::new(),
        ));
        view.metadata.execution = view.execution.clone();
        view.metadata.scope = ProductScope::new("org", "project", "env").expect("scope");
        view.metadata.now = Some(Utc::now());
        view
    }

    #[test]
    fn visibility_defaults_are_bounded_and_valid() {
        // Arrange
        let options = VisibilityOptions::default();

        // Act
        let result = options.validate();

        // Assert
        assert!(result.is_ok());
        assert_eq!(
            options.lag_threshold,
            Duration::from_millis(DEFAULT_VISIBILITY_LAG_THRESHOLD_MS)
        );
        assert_eq!(options.max_attributes, DEFAULT_VISIBILITY_MAX_ATTRIBUTES);
        assert_eq!(
            options.max_attribute_bytes,
            DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES
        );
        assert_eq!(options.max_cardinality, DEFAULT_VISIBILITY_MAX_CARDINALITY);
        assert_eq!(
            options.rebuild_rate_per_second,
            DEFAULT_VISIBILITY_REBUILD_RATE
        );
    }

    #[test]
    fn runtime_visibility_config_defaults_off_and_enforces_limits() {
        // Arrange
        let defaults = VisibilityConfig::default();
        let mut invalid = defaults.clone();
        invalid.max_cardinality = 1_001;
        let mut enabled = defaults.clone();
        enabled.enabled = true;

        // Act
        let disabled_options = VisibilityOptions::from_config(&defaults);
        let enabled_options = VisibilityOptions::from_config(&enabled);
        let invalid_options = VisibilityOptions::from_config(&invalid);

        // Assert
        assert!(matches!(disabled_options, Ok(None)));
        assert!(matches!(enabled_options, Ok(Some(_))));
        assert!(invalid_options.is_err());
    }

    #[test]
    fn visibility_metrics_are_bounded() {
        // Arrange
        let expected = [
            (names::VISIBILITY_LAG_MS, MetricKind::Histogram),
            (names::VISIBILITY_PENDING_UPDATES, MetricKind::Histogram),
            (names::VISIBILITY_INDEXED_ROWS, MetricKind::Histogram),
            (names::VISIBILITY_REBUILT_ROWS_TOTAL, MetricKind::Counter),
        ];

        // Act
        let descriptors = expected.map(|(name, kind)| {
            MetricCatalog::get(name)
                .filter(|descriptor| descriptor.kind == kind && descriptor.labels.is_empty())
        });

        // Assert
        assert!(
            descriptors
                .into_iter()
                .all(|descriptor| descriptor.is_some())
        );
    }

    #[test]
    fn visibility_schema_rejects_duplicate_or_oversized_attributes() {
        // Arrange
        let duplicate = VisibilitySchema {
            version: 1,
            attributes: vec![
                VisibilityAttribute {
                    name: "region".into(),
                    value_type: VisibilityAttributeType::Keyword,
                },
                VisibilityAttribute {
                    name: "region".into(),
                    value_type: VisibilityAttributeType::Keyword,
                },
            ],
        };
        let oversized = VisibilitySchema {
            version: 1,
            attributes: (0..=DEFAULT_VISIBILITY_MAX_ATTRIBUTES)
                .map(|index| VisibilityAttribute {
                    name: format!("attribute_{index}"),
                    value_type: VisibilityAttributeType::Int,
                })
                .collect(),
        };

        // Act
        let duplicate_result = duplicate.validate();
        let oversized_result = oversized.validate();

        // Assert
        assert!(duplicate_result.is_err());
        assert!(oversized_result.is_err());
    }

    #[test]
    fn declared_attributes_are_read_from_explicit_start_metadata() {
        // Arrange
        let mut view = execution_view();
        view.metadata
            .visibility_attributes
            .insert("region".into(), Value::String("west".into()));
        view.metadata.metadata.insert(
            "region".into(),
            Value::String("ignored-context-value".into()),
        );
        let schema = VisibilitySchema {
            version: 2,
            attributes: vec![VisibilityAttribute {
                name: "region".into(),
                value_type: VisibilityAttributeType::Keyword,
            }],
        };

        // Act
        let attributes = VisibilityIndexRecord::attributes_from(&view, Some(&schema), 16, 256)
            .expect("declared start attribute");

        // Assert
        assert_eq!(
            attributes.get("region"),
            Some(&Value::String("west".into()))
        );
    }

    #[test]
    fn declared_sensitive_attributes_are_not_indexed() {
        // Arrange
        let mut view = execution_view();
        view.metadata
            .visibility_attributes
            .insert("password".into(), Value::String("password-sentinel".into()));
        view.metadata
            .visibility_attributes
            .insert("account.ssn".into(), Value::String("ssn-sentinel".into()));
        let schema = VisibilitySchema {
            version: 1,
            attributes: vec![
                VisibilityAttribute {
                    name: "password".into(),
                    value_type: VisibilityAttributeType::Keyword,
                },
                VisibilityAttribute {
                    name: "account.ssn".into(),
                    value_type: VisibilityAttributeType::Keyword,
                },
            ],
        };

        // Act
        let attributes = VisibilityIndexRecord::attributes_from(&view, Some(&schema), 16, 256)
            .expect("sensitive attributes are skipped");

        // Assert
        assert!(attributes.is_empty());
    }

    #[test]
    fn invalid_attribute_error_does_not_include_the_value() {
        // Arrange
        let mut view = execution_view();
        view.metadata.visibility_attributes.insert(
            "attempts".into(),
            Value::String("private-value-sentinel".into()),
        );
        let schema = VisibilitySchema {
            version: 1,
            attributes: vec![VisibilityAttribute {
                name: "attempts".into(),
                value_type: VisibilityAttributeType::Int,
            }],
        };

        // Act
        let error = VisibilityIndexRecord::attributes_from(&view, Some(&schema), 16, 256)
            .expect_err("wrong attribute type must fail");

        // Assert
        assert!(!error.to_string().contains("private-value-sentinel"));
    }

    #[test]
    fn projection_parent_uses_the_immediate_parent_execution() {
        // Arrange
        let mut view = execution_view();
        let root = ExecutionRef::new("root-execution", "run-1").expect("root execution");
        let parent = ExecutionRef::new("parent-execution", "run-2").expect("parent execution");
        view.metadata.root_execution = Some(root);
        view.metadata.parent_execution = Some(parent.clone());

        // Act
        let record = VisibilityIndexRecord::from_view(&view, Utc::now(), 1, Default::default());

        // Assert
        assert_eq!(record.parent, Some(parent));
    }

    #[test]
    fn failed_projection_reads_the_terminal_node_from_durable_node_status() {
        // Arrange
        let mut view = execution_view();
        view.status = WorkflowStatus::Failed;
        let earlier_finish = Utc::now();
        let later_finish = earlier_finish + chrono::Duration::seconds(1);
        view.nodes_mut().insert(
            "z-earlier".into(),
            NodeState {
                name: "recovery provider".into(),
                status: NodeStatus::Failed,
                finished_at: earlier_finish,
                ..NodeState::default()
            },
        );
        view.nodes_mut().insert(
            "a-later".into(),
            NodeState {
                name: "recovery provider".into(),
                status: NodeStatus::Failed,
                finished_at: later_finish,
                ..NodeState::default()
            },
        );

        // Act
        let record = VisibilityIndexRecord::from_view(&view, Utc::now(), 1, Default::default());

        // Assert
        assert_eq!(record.failed_node.as_deref(), Some("a-later"));
    }

    #[test]
    fn failed_projection_prefers_explicit_terminal_timeline_event() {
        // Arrange
        let mut view = execution_view();
        view.status = WorkflowStatus::Failed;
        view.nodes_mut().insert(
            "node-state".into(),
            NodeState {
                name: "recovery provider".into(),
                status: NodeStatus::Failed,
                finished_at: Utc::now(),
                ..NodeState::default()
            },
        );
        view.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeFailedTerminal,
            node_id: "timeline-terminal".into(),
            ..TimelineEntry::default()
        });

        // Act
        let record = VisibilityIndexRecord::from_view(&view, Utc::now(), 1, Default::default());

        // Assert
        assert_eq!(record.failed_node.as_deref(), Some("timeline-terminal"));
    }
}
