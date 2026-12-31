use std::collections::BTreeMap;
use std::time::Duration as TimeDuration;
use std::{
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{DefinitionHash, ExecutionRef};
use flektor_contracts::domain::error::{CoreError, StorageFailureKind};
use flektor_contracts::domain::state::{ExecutionView, Incident, StreamRunState};
use flektor_contracts::domain::workflow::{
    NodeStatus, RegistryState, WorkflowDocument, WorkflowStatus,
};
use flektor_contracts::ports::{ExecutionDeliveryView, NodeClaimRequest, ResourceLifecycle};
use flektor_plugin_sdk::SecretHandleResolver;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sqlx::{
    Connection, Error as SqlxError, PgConnection, PgPool, Row, ValueRef,
    postgres::{PgConnectOptions, PgPoolOptions, PgRow, PgSslMode, PgValueFormat},
    types::Json,
};
use tokio::time::timeout as TimeTimeout;
use zeroize::{Zeroize, Zeroizing};

use crate::storage_postgres_implementation::MigrationReport;
use crate::storage_postgres_implementation::MigrationStatus;
use crate::storage_postgres_implementation::PostgresMigrator;
#[cfg(feature = "audit")]
use crate::storage_postgres_implementation::PostgresSynchronousCommit;
use crate::storage_postgres_implementation::SchemaStatus;
use crate::storage_postgres_implementation::definition_cache::{
    KnownDefinitions, PARSED_DEFINITION_CACHE_CAPACITY, ParsedDefinitionCache,
};
use crate::storage_postgres_implementation::query_keys::BindKeys;
use crate::storage_postgres_implementation::{
    PostgresModule, PostgresModuleSet, PostgresOptions, PostgresStorageError, TlsMode,
};

/// How long an idle connection can take to answer before the pool replaces it.
const CONNECTION_CHECK_TIMEOUT: TimeDuration = TimeDuration::from_secs(1);
pub(crate) const MAX_OUTBOX_BATCH: usize = 4096;
pub(crate) const MAX_CONTROL_RECEIPTS_PER_SCOPE: i64 = 4096;

/// Selects `definition_json` as the definition of the `executions` row, or as its position in the
/// digests that `$3` binds when one of them matches.
///
/// It is a subquery of the select list for the same reason as in
/// [`PostgresStorage::lock_claimable_on`]. A stored number is not a definition, and becomes `null`
/// so that it cannot pass for a position.
macro_rules! unknown_definition {
    () => {
        "(SELECT CASE
                     WHEN known.position IS NOT NULL THEN to_jsonb(known.position)
                     WHEN jsonb_typeof(executions.definition_json) = 'number' THEN 'null'::jsonb
                     ELSE executions.definition_json
                 END
          FROM (SELECT CASE WHEN cardinality($3::bytea[]) > 0 THEN array_position(
                           $3::bytea[],
                           sha256(convert_to(executions.definition_json::text, 'UTF8')))
                       END AS position OFFSET 0) AS known) AS definition_json"
    };
}

/// A row that [`PostgresStorage::execution_row_on`] read, with the definitions known at that time.
pub(crate) struct ExecutionRow {
    row: PgRow,
    known: KnownDefinitions,
}

impl ExecutionRow {
    /// Returns the stored text of the view.
    pub(crate) fn view_text(&self) -> Result<&[u8], CoreError> {
        PostgresStorage::json_text(&self.row, "view_json")
    }
}

/// PostgreSQL execution authority for durable storage adapters.
#[derive(Clone)]
pub struct PostgresStorage {
    pub(crate) pool: PgPool,
    options: PostgresOptions,
    readiness_verified: Arc<AtomicBool>,
    definitions: Arc<ParsedDefinitionCache>,
    /// The modules that the database had at the last check, or zero before the first one.
    installed: Arc<AtomicU32>,
    /// Holds the workflow registrations of this process when the `registry` module is not selected.
    pub(crate) local_registry: Arc<Mutex<RegistryState>>,
}

/// The part of a stored view that decides whether a node can be claimed.
#[derive(Deserialize)]
struct ClaimFacts {
    node: Option<ClaimedNodeFacts>,
    pending: Option<BTreeMap<String, String>>,
    streams: Option<BTreeMap<String, StreamRunState>>,
}

#[derive(Deserialize)]
struct ClaimedNodeFacts {
    status: NodeStatus,
}

/// Host lifecycle resource that verifies PostgreSQL readiness and keeps its pool alive.
#[derive(Clone)]
pub struct PostgresStorageResource {
    storage: PostgresStorage,
}

impl PostgresStorage {
    /// Creates a PostgreSQL pool using a DSN resolved from the configured secret handle.
    pub async fn connect(
        options: PostgresOptions,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<Self, PostgresStorageError> {
        options.validate()?;
        let secret = secrets
            .resolve(&options.dsn_handle)
            .map_err(|_| PostgresStorageError::SecretUnavailable)?;
        let dsn = match String::from_utf8(secret) {
            Ok(dsn) => Zeroizing::new(dsn),
            Err(error) => {
                let mut secret_bytes = error.into_bytes();
                secret_bytes.zeroize();
                return Err(PostgresStorageError::InvalidConnection);
            }
        };
        let mut connect_options = PgConnectOptions::from_str(&dsn)
            .map_err(|_| PostgresStorageError::InvalidConnection)?
            .application_name("flektor-host")
            .ssl_mode(Self::ssl_mode(options.tls.mode));
        if let Some(root_certificate) = &options.tls.root_certificate {
            connect_options = connect_options.ssl_root_cert(root_certificate);
        }
        if let Some(client_certificate) = &options.tls.client_certificate {
            connect_options = connect_options.ssl_client_cert(client_certificate);
        }
        if let Some(client_key) = &options.tls.client_key {
            connect_options = connect_options.ssl_client_key(client_key);
        }
        drop(dsn);

        let statement_timeout_ms = options.statement_timeout_ms.to_string();
        let lock_timeout_ms = options.lock_timeout_ms.to_string();
        let synchronous_commit = options.synchronous_commit.as_postgres_value().to_owned();
        let search_path = options
            .schema
            .as_ref()
            .map(|schema| format!("\"{schema}\""));
        let pool = PgPoolOptions::new()
            .max_connections(options.max_connections)
            // Replaces the check of sqlx, which waits without a limit for a server that left the network.
            .test_before_acquire(false)
            .before_acquire(|connection, _metadata| {
                Box::pin(async move {
                    TimeTimeout(CONNECTION_CHECK_TIMEOUT, connection.ping())
                        .await
                        .map_err(|_| SqlxError::PoolTimedOut)??;
                    Ok(true)
                })
            })
            .after_connect(move |connection, _metadata| {
                let statement_timeout_ms = statement_timeout_ms.clone();
                let lock_timeout_ms = lock_timeout_ms.clone();
                let synchronous_commit = synchronous_commit.clone();
                let search_path = search_path.clone();
                Box::pin(async move {
                    sqlx::query(
                        "SELECT set_config('statement_timeout', $1, false),
                                set_config('lock_timeout', $2, false),
                                set_config('synchronous_commit', $3, false)",
                    )
                    .bind(statement_timeout_ms)
                    .bind(lock_timeout_ms)
                    .bind(synchronous_commit)
                    .execute(&mut *connection)
                    .await?;
                    if let Some(search_path) = search_path {
                        sqlx::query("SELECT set_config('search_path', $1, false)")
                            .bind(search_path)
                            .execute(&mut *connection)
                            .await?;
                    }
                    Ok(())
                })
            })
            .connect_with(connect_options)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        Ok(Self {
            pool,
            options,
            readiness_verified: Arc::new(AtomicBool::new(false)),
            definitions: Arc::new(ParsedDefinitionCache::new(PARSED_DEFINITION_CACHE_CAPACITY)),
            installed: Arc::default(),
            local_registry: Arc::default(),
        })
    }

    fn ssl_mode(mode: TlsMode) -> PgSslMode {
        match mode {
            TlsMode::Disable => PgSslMode::Disable,
            TlsMode::Require => PgSslMode::Require,
            TlsMode::VerifyCa => PgSslMode::VerifyCa,
            TlsMode::VerifyFull => PgSslMode::VerifyFull,
        }
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    #[must_use]
    pub fn options(&self) -> &PostgresOptions {
        &self.options
    }

    #[must_use]
    pub fn readiness_resource(&self) -> PostgresStorageResource {
        PostgresStorageResource {
            storage: self.clone(),
        }
    }

    pub async fn verify_ready(&self) -> Result<SchemaStatus, PostgresStorageError> {
        self.readiness_verified.store(false, Ordering::Release);
        let status = self.migrator().verify().await?;
        self.remember_installed(
            PostgresModuleSet::default().with_all(status.installed.iter().map(|item| item.module)),
        );
        self.readiness_verified.store(true, Ordering::Release);
        Ok(status)
    }

    pub async fn schema_status(&self) -> Result<MigrationStatus, PostgresStorageError> {
        self.migrator().status().await
    }

    pub async fn migrate_schema(&self) -> Result<MigrationReport, PostgresStorageError> {
        if let Some(schema) = &self.options.schema {
            let statement = format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"");
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&self.pool)
                .await
                .map_err(PostgresStorageError::from_sqlx)?;
        }
        let report = self.migrator().migrate().await?;
        self.remember_installed(
            PostgresModuleSet::default().with_all(report.current.iter().map(|item| item.module)),
        );
        Ok(report)
    }

    fn migrator(&self) -> PostgresMigrator {
        PostgresMigrator::new(self.pool.clone()).with_modules(self.options.modules)
    }

    fn remember_installed(&self, modules: PostgresModuleSet) {
        self.installed.store(modules.bits(), Ordering::Release);
    }

    #[cfg(feature = "audit")]
    pub(crate) fn synchronous_commit(&self) -> PostgresSynchronousCommit {
        self.options.synchronous_commit
    }

    /// Requires that the configuration selects `module`.
    pub(crate) fn require_module(
        &self,
        module: PostgresModule,
    ) -> Result<(), PostgresStorageError> {
        if self.options.modules.contains(module) {
            Ok(())
        } else {
            Err(PostgresStorageError::MissingModule { module })
        }
    }

    /// Returns the modules that the database had when this Host checked it.
    ///
    /// Use it for frequent operations. An operation that deletes shared data must read the current
    /// modules in its own transaction with [`PostgresMigrator::installed_on`].
    pub(crate) async fn installed_modules_on(
        &self,
        connection: &mut PgConnection,
    ) -> Result<PostgresModuleSet, PostgresStorageError> {
        if let Some(modules) = PostgresModuleSet::from_bits(self.installed.load(Ordering::Acquire))
        {
            return Ok(modules);
        }
        let modules = PostgresMigrator::installed_on(connection).await?;
        self.remember_installed(modules);
        Ok(modules)
    }

    pub(crate) async fn load_view_on(
        &self,
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        for_update: bool,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.execution_row_on(connection, execution, for_update)
            .await?
            .map(|row| self.restore_execution(&row))
            .transpose()
    }

    /// Reads one execution. Its definition is sent only when this store does not know it yet.
    pub(crate) async fn execution_row_on(
        &self,
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        for_update: bool,
    ) -> Result<Option<ExecutionRow>, CoreError> {
        let known = self.definitions.known();
        let row = sqlx::query(if for_update {
            concat!(
                "SELECT view_json, ",
                unknown_definition!(),
                " FROM flektor_executions AS executions
                 WHERE execution_id = $1 AND run_id = $2 FOR UPDATE"
            )
        } else {
            concat!(
                "SELECT view_json, ",
                unknown_definition!(),
                " FROM flektor_executions AS executions
                 WHERE execution_id = $1 AND run_id = $2"
            )
        })
        .bind_execution(execution)
        .bind(known.digests())
        .fetch_optional(connection)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(row.map(|row| ExecutionRow { row, known }))
    }

    /// Restores the view of a row that [`Self::execution_row_on`] read.
    pub(crate) fn restore_execution(&self, row: &ExecutionRow) -> Result<ExecutionView, CoreError> {
        let mut view = Self::decode_view(&row.row)?;
        view.definition = self.restore_known_definition(&view.definition_hash, row)?;
        Ok(view)
    }

    pub(crate) fn restore_known_definition(
        &self,
        hash: &DefinitionHash,
        ExecutionRow { row, known }: &ExecutionRow,
    ) -> Result<Arc<WorkflowDocument>, CoreError> {
        let position = str::from_utf8(Self::json_text(row, "definition_json")?)
            .ok()
            .and_then(|text| text.parse::<usize>().ok());
        match position {
            Some(position) => self
                .definitions
                .resolve_known(known, position)
                .ok_or(CoreError::StorageFailure(StorageFailureKind::Permanent)),
            None => self.restore_definition(hash, row),
        }
    }

    pub(crate) async fn load_view(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let mut connection = self.pool.acquire().await.map_err(Self::core_sqlx)?;
        self.load_view_on(&mut connection, execution, false).await
    }

    /// Reads the delivery facts of an execution without transferring its complete view.
    ///
    /// One `jsonb_to_record` call reads every field, because each separate `->` operator would
    /// decompress the whole stored view again. A row without a status or a definition hash predates
    /// this layout and takes the complete read.
    pub(crate) async fn load_delivery_facts(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionDeliveryView>, CoreError> {
        let known = self.definitions.known();
        let Some(row) = sqlx::query(concat!(
            "SELECT facts.status, facts.definition_hash, facts.pins -> 'deployment' AS deployment,
                    facts.incidents, ",
            unknown_definition!(),
            " FROM flektor_executions AS executions
             CROSS JOIN LATERAL jsonb_to_record(executions.view_json)
                 AS facts(status JSONB, definition_hash JSONB, pins JSONB, incidents JSONB)
             WHERE executions.execution_id = $1 AND executions.run_id = $2"
        ))
        .bind_execution(execution)
        .bind(known.digests())
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        else {
            return Ok(None);
        };
        let row = ExecutionRow { row, known };
        let (Some(status), Some(definition_hash)) = (
            Self::optional_json::<WorkflowStatus>(&row.row, "status")?,
            Self::optional_json::<DefinitionHash>(&row.row, "definition_hash")?,
        ) else {
            return self
                .load_view(execution)
                .await?
                .as_ref()
                .map(ExecutionDeliveryView::from_view)
                .transpose();
        };
        ExecutionDeliveryView::from_facts(
            execution,
            status,
            self.restore_known_definition(&definition_hash, &row)?,
            Self::optional_json(&row.row, "deployment")?,
            &Self::optional_json::<Vec<Incident>>(&row.row, "incidents")?.unwrap_or_default(),
        )
        .map(Some)
    }

    /// Locks the execution of a claim and returns whether its node or invocation can still run.
    ///
    /// The facts come from a subquery in the select list, not from a joined function. When this
    /// statement waits for another transaction, PostgreSQL evaluates the select list again for the
    /// row version that it locks, but it would keep the joined rows of the version it saw first.
    pub(crate) async fn lock_claimable_on(
        connection: &mut PgConnection,
        request: &NodeClaimRequest,
    ) -> Result<bool, CoreError> {
        let row = sqlx::query(
            "SELECT (
                 SELECT jsonb_build_object(
                     'node', facts.nodes -> $3,
                     'pending', facts.pending_invocations,
                     'streams', facts.control -> 'streamRuns')
                 FROM jsonb_to_record(executions.view_json)
                     AS facts(nodes JSONB, pending_invocations JSONB, control JSONB)) AS facts
             FROM flektor_executions AS executions
             WHERE executions.execution_id = $1 AND executions.run_id = $2
             FOR UPDATE",
        )
        .bind_execution(&request.execution)
        .bind(&request.node)
        .fetch_optional(connection)
        .await
        .map_err(Self::core_sqlx)?;
        let Some(row) = row else {
            return Ok(false);
        };
        let facts: ClaimFacts = Self::decode_column(&row, "facts")?;
        Ok(facts
            .node
            .is_some_and(|node| matches!(node.status, NodeStatus::Pending | NodeStatus::Running))
            || facts.pending.is_some_and(|pending| {
                pending
                    .values()
                    .any(|invocation_id| invocation_id == &request.invocation_id)
            })
            || facts.streams.is_some_and(|streams| {
                streams
                    .values()
                    .any(|run| run.accepts_jobs_of(&request.node))
            }))
    }

    /// Decodes a nullable JSONB column. SQL `NULL` and JSON `null` both mean that it is absent.
    fn optional_json<T: DeserializeOwned>(
        row: &PgRow,
        column: &str,
    ) -> Result<Option<T>, CoreError> {
        row.try_get::<Option<Json<Value>>, _>(column)
            .map_err(Self::core_sqlx)?
            .map_or(Ok(None), |Json(value)| Self::decode(value))
    }

    /// Restores a view from its `view_json` and `definition_json` columns. The definition is
    /// shared through the parsed-definition cache when its stored bytes are unchanged.
    pub(crate) fn restore_row(&self, row: &PgRow) -> Result<ExecutionView, CoreError> {
        let mut view = Self::decode_view(row)?;
        view.definition = self.restore_definition(&view.definition_hash, row)?;
        Ok(view)
    }

    fn decode_view(row: &PgRow) -> Result<ExecutionView, CoreError> {
        let text = Self::json_text(row, "view_json")?;
        Self::decode_text::<ExecutionView>(text).or_else(|error| {
            // Only a rejected view needs the tree, to tell an unknown node status apart.
            validate_node_statuses(&Self::decode_text::<Value>(text)?)?;
            Err(error)
        })
    }

    fn restore_definition(
        &self,
        hash: &DefinitionHash,
        row: &PgRow,
    ) -> Result<Arc<WorkflowDocument>, CoreError> {
        self.definitions.resolve(
            hash,
            Self::json_text(row, "definition_json")?,
            Self::decode_text,
        )
    }

    /// Returns the JSON text of a JSONB column, without the version byte of the binary format; the
    /// checks match the JSONB decoding of `sqlx`.
    pub(crate) fn json_text<'row>(row: &'row PgRow, column: &str) -> Result<&'row [u8], CoreError> {
        let permanent = || CoreError::StorageFailure(StorageFailureKind::Permanent);
        let value = row.try_get_raw(column).map_err(Self::core_sqlx)?;
        if value.is_null() {
            return Err(permanent());
        }
        let bytes = value.as_bytes().map_err(|_| permanent())?;
        match value.format() {
            PgValueFormat::Binary => match bytes.split_first() {
                Some((1, text)) => Ok(text),
                _ => Err(permanent()),
            },
            PgValueFormat::Text => Ok(bytes),
        }
    }

    pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Value, CoreError> {
        serde_json::to_value(value).map_err(|_| Self::serialization_error())
    }

    pub(crate) fn serialization_error() -> CoreError {
        CoreError::Store {
            reason: "PostgreSQL serialization failed".into(),
        }
    }

    /// Decodes a JSONB column without an intermediate JSON tree.
    pub(crate) fn decode_column<T: DeserializeOwned>(
        row: &PgRow,
        column: &str,
    ) -> Result<T, CoreError> {
        Self::decode_text(Self::json_text(row, column)?)
    }

    pub(crate) fn decode_text<T: DeserializeOwned>(text: &[u8]) -> Result<T, CoreError> {
        serde_json::from_slice(text)
            .map_err(|_| CoreError::StorageFailure(StorageFailureKind::Permanent))
    }

    pub(crate) fn decode<T: DeserializeOwned>(value: Value) -> Result<T, CoreError> {
        serde_json::from_value(value)
            .map_err(|_| CoreError::StorageFailure(StorageFailureKind::Permanent))
    }

    /// Classifies a database error. A value bound with `Json` is encoded by the driver, so its
    /// failure arrives here and keeps the error of `encode`.
    pub(crate) fn core_sqlx(error: sqlx::Error) -> CoreError {
        if matches!(error, sqlx::Error::Encode(_)) {
            return Self::serialization_error();
        }
        PostgresStorageError::from_sqlx(error).into_core_failure()
    }

    pub(crate) fn checked_epoch(value: Option<u64>) -> Result<Option<i64>, CoreError> {
        value
            .map(i64::try_from)
            .transpose()
            .map_err(|_| CoreError::InvalidFencing)
    }

    pub(crate) fn lease_expiry(
        now: DateTime<Utc>,
        lease: TimeDuration,
    ) -> Result<DateTime<Utc>, CoreError> {
        let lease = ChronoDuration::from_std(lease).map_err(|_| CoreError::InvalidCommand {
            reason: "claim lease is invalid".into(),
        })?;
        now.checked_add_signed(lease)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "claim lease is invalid".into(),
            })
    }
}

fn validate_node_statuses(view: &Value) -> Result<(), CoreError> {
    let Some(nodes) = view.get("nodes").and_then(Value::as_object) else {
        return Ok(());
    };
    if nodes.values().any(|node| {
        node.get("status")
            .is_some_and(|status| serde_json::from_value::<NodeStatus>(status.clone()).is_err())
    }) {
        return Err(CoreError::ExecutionStateInvalid);
    }
    Ok(())
}

#[async_trait]
impl ResourceLifecycle for PostgresStorageResource {
    fn start(&self) -> Result<(), CoreError> {
        self.storage
            .readiness_verified
            .store(false, Ordering::Release);
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-storage"
    }

    fn quiesce(&self) {}

    async fn health(&self) -> Result<(), CoreError> {
        if !self.storage.readiness_verified.load(Ordering::Acquire) {
            self.storage
                .verify_ready()
                .await
                .map_err(|_| CoreError::Store {
                    reason: "PostgreSQL schema readiness check failed".into(),
                })?;
        }
        let connection = sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&self.storage.pool)
            .await;
        if connection.is_err() {
            self.storage
                .readiness_verified
                .store(false, Ordering::Release);
            return Err(CoreError::Store {
                reason: "PostgreSQL connection health check failed".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flektor_contracts::ports::DurableActivationError;
    use sqlx::{Postgres, postgres::PgSslMode, types::Json};

    use crate::storage_postgres_implementation::storage::validate_node_statuses;
    use crate::storage_postgres_implementation::{PostgresStorage, TlsMode};
    use flektor_contracts::domain::error::{CoreError, ErrorCode, StorageFailureKind};
    use serde_json::json;

    #[test]
    fn tls_modes_map_to_their_sqlx_counterparts() {
        // Arrange
        let modes = [
            (TlsMode::Disable, PgSslMode::Disable),
            (TlsMode::Require, PgSslMode::Require),
            (TlsMode::VerifyCa, PgSslMode::VerifyCa),
            (TlsMode::VerifyFull, PgSslMode::VerifyFull),
        ];

        // Act
        let mapped = modes.map(|(mode, _)| PostgresStorage::ssl_mode(mode));

        // Assert
        assert!(matches!(mapped[0], PgSslMode::Disable));
        assert!(matches!(mapped[1], PgSslMode::Require));
        assert!(matches!(mapped[2], PgSslMode::VerifyCa));
        assert!(matches!(mapped[3], PgSslMode::VerifyFull));
    }

    #[test]
    fn a_value_that_the_driver_cannot_encode_keeps_the_serialization_error() {
        // Arrange
        let unsupported = BTreeMap::from([(vec![1_u8], "a JSON key must be a string")]);
        let mut query = sqlx::query::<Postgres>("SELECT $1");

        // Act
        let bound = query.try_bind(Json(&unsupported));
        let direct = PostgresStorage::core_sqlx(sqlx::Error::Encode(
            bound.expect_err("the driver reports the failure"),
        ));
        let tree = PostgresStorage::encode(&unsupported).expect_err("the tree is rejected");

        // Assert
        assert_eq!(format!("{direct:?}"), format!("{tree:?}"));
    }

    #[test]
    fn invalid_persisted_node_status_has_a_stable_error_code() {
        let snapshot = json!({"nodes": {"node": {"status": "unknown"}}});

        let error = validate_node_statuses(&snapshot).expect_err("invalid status is rejected");

        assert_eq!(ErrorCode::from(&error), ErrorCode::ExecutionStateInvalid);
    }

    #[test]
    fn errors_and_logs_contain_no_state_or_task_content() {
        // Arrange
        let state_payload = "private-state-payload-4c54";
        let task_content = "private-human-task-content-b721";
        let dsn = "postgres://flektor:secret@db.internal/flektor";

        // Act
        let database_error =
            PostgresStorage::core_sqlx(sqlx::Error::Protocol(format!("{state_payload}; {dsn}")));
        let timeout = PostgresStorage::core_sqlx(sqlx::Error::PoolTimedOut);
        let task_error = DurableActivationError::Validation(task_content.into());
        let rendered = format!("{database_error}; {task_error}");

        // Assert
        assert!(matches!(
            database_error,
            CoreError::StorageFailure(StorageFailureKind::Permanent)
        ));
        assert!(matches!(
            timeout,
            CoreError::StorageFailure(StorageFailureKind::Retryable)
        ));
        assert!(!rendered.contains(state_payload));
        assert!(!rendered.contains(task_content));
        assert!(!rendered.contains(dsn));
    }
}
