use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::mem::take;
use std::net::IpAddr;
use std::ops::{Deref, DerefMut};
use std::str::{FromStr, from_utf8};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use chrono::{DateTime, NaiveTime};
use flektor_contracts::ports::{EgressAuthorizer, EgressRequest};
use flektor_contracts::telemetry::names;
use flektor_plugin_sdk::{
    BoundedResult, CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL,
    CapabilityDescriptor, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, CapabilityInvokerProvider, CapabilityProviderCatalog,
    CapabilityProviderIdentity, ConnectorError, ConnectorErrorKind, DATA_LIMIT_EXCEEDED,
    DATA_TRANSIENT, DATA_UNSUPPORTED, DataErrorClass, DataProviderLimits, EGRESS_DENIED,
    OperatorError, PayloadRef, SecretHandle, SecretHandleResolver, StreamingArtifactStore,
    sha256_hex,
};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_str, from_value, json, to_string, to_vec};
use sqlx::error::DatabaseError;
use sqlx::pool::{PoolConnection, PoolOptions};
use sqlx::{
    AssertSqlSafe, Connection, Database, Either, Error as SqlxError, Executor, IntoArguments, Pool,
    Transaction, query, query_with,
};
use tokio::sync::Mutex;
use tokio::{spawn, time::timeout_at};
use url::Url;

use crate::provider_sql::config::{
    DatabaseConfig, DatabaseOperation, SqlDriver, SqlParameter, SqlValue,
};
use crate::provider_sql::definition::{BATCH_CAPABILITY, EXECUTE_CAPABILITY, QUERY_CAPABILITY};
use crate::provider_sql::provider::SqlPoolManager;

const PROVIDER_ID: &str = "flektor-provider-sql";
const MAX_CONNECTION_PROFILES: usize = 128;
const MAX_BATCH_STATEMENTS: usize = 1_000;
const MAX_ROWS: usize = 1_000_000;
pub(crate) const MAX_BYTES: usize = 512 * 1024 * 1024;
const DEFAULT_MAX_CONNECTIONS: u32 = 8;
const DEFAULT_ACQUIRE_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_IDLE_TIMEOUT_MS: u64 = 300_000;
const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 30_000;
const MAX_STATEMENT_CACHE_CAPACITY: usize = 256;

pub type SqlConnectionOf<D> = <<D as SqlDialect>::Database as Database>::Connection;
pub type SqlOptionsOf<D> = <SqlConnectionOf<D> as Connection>::Options;
pub type SqlArgumentsOf<D> = <<D as SqlDialect>::Database as Database>::Arguments;
pub type SqlRowOf<D> = <<D as SqlDialect>::Database as Database>::Row;
pub type SqlQueryResultOf<D> = <<D as SqlDialect>::Database as Database>::QueryResult;

/// Everything that differs between the SQL engines.
pub trait SqlDialect: Sized + Send + Sync + 'static {
    type Database: Database<Arguments: IntoArguments<Self::Database>>;
    /// The server-side identity of a connection, used to cancel its running statement.
    type SessionId: Copy + Send + Sync + 'static;

    const URL_SCHEME: &'static str;
    const CREDENTIAL_MESSAGE: &'static str;
    const FAILURE_MESSAGE: &'static str;

    /// Reports whether this engine serves a driver profile.
    fn serves(driver: &SqlDriver) -> bool;

    /// Returns the configured host when the options use a socket-free connection that verifies the
    /// server identity.
    fn verified_host(options: &SqlOptionsOf<Self>) -> Option<(&str, u16)>;

    /// Pins the connection to an authorized address and keeps the host name for TLS.
    fn pin_address(
        options: SqlOptionsOf<Self>,
        address: IpAddr,
        statement_cache_capacity: usize,
    ) -> SqlOptionsOf<Self>;

    /// Returns the statements that set the isolation level and access mode of the next transaction.
    fn transaction_modes(
        config: &DatabaseConfig,
        read_only: bool,
    ) -> impl Iterator<Item = &'static str> {
        let isolation = match config.transaction.isolation.as_deref() {
            Some("read_committed") => Some("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"),
            Some("repeatable_read") => Some("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
            Some("serializable") => Some("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
            _ => None,
        };
        isolation
            .into_iter()
            .chain(read_only.then_some("SET TRANSACTION READ ONLY"))
    }

    fn session_id(
        connection: &mut SqlConnectionOf<Self>,
    ) -> impl Future<Output = Result<Self::SessionId, SqlxError>> + Send;

    /// Cancels the running statement of another session.
    fn cancel_statement(
        connection: &mut SqlConnectionOf<Self>,
        session: Self::SessionId,
    ) -> impl Future<Output = Result<(), SqlxError>> + Send;

    /// Starts a transaction with the configured isolation, access mode, and statement deadline.
    fn begin<'c>(
        connection: &'c mut SqlConnectionOf<Self>,
        config: &DatabaseConfig,
        read_only: bool,
        deadline: Instant,
    ) -> impl Future<Output = Result<Transaction<'c, Self::Database>, SqlxError>> + Send;

    /// Rewrites the placeholders for the engine and returns the parameter index of each binding.
    fn bind_statement(
        statement: &str,
        style: &str,
        parameters: &[SqlParameterValue],
    ) -> Result<(String, Vec<usize>), OperatorError>;

    fn bind_values(
        parameters: &[SqlParameterValue],
        indices: &[usize],
    ) -> Result<SqlArgumentsOf<Self>, OperatorError>;

    /// Encodes the bytes of one array element as text.
    fn array_bytes(bytes: &[u8]) -> String;

    fn row_json(
        row: &SqlRowOf<Self>,
        capture_bindings: bool,
    ) -> Result<SqlResultRow, OperatorError>;

    fn rows_affected(result: &SqlQueryResultOf<Self>) -> u64;

    fn classify(error: &dyn DatabaseError) -> DataErrorClass;

    /// Reserves an effect key, or returns the result stored by an earlier attempt.
    fn reserve_effect(
        connection: &mut SqlConnectionOf<Self>,
        key: &str,
    ) -> impl Future<Output = Result<Option<Value>, SqlxError>> + Send;

    fn store_effect(
        connection: &mut SqlConnectionOf<Self>,
        key: &str,
        result: &Value,
    ) -> impl Future<Output = Result<(), SqlxError>> + Send;
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SqlSettings {
    pub connection_profiles: BTreeMap<String, SqlBinding>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct SqlBinding {
    pub dsn: String,
    pub read_dsn: Option<String>,
    pub max_connections: u32,
    pub acquire_timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub statement_timeout_ms: u64,
    pub statement_cache_capacity: usize,
}

impl Default for SqlBinding {
    fn default() -> Self {
        Self {
            dsn: String::new(),
            read_dsn: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            acquire_timeout_ms: DEFAULT_ACQUIRE_TIMEOUT_MS,
            idle_timeout_ms: DEFAULT_IDLE_TIMEOUT_MS,
            statement_timeout_ms: DEFAULT_STATEMENT_TIMEOUT_MS,
            statement_cache_capacity: 0,
        }
    }
}

impl SqlSettings {
    pub fn from_value(value: Value) -> Result<Self, OperatorError> {
        let settings: Self =
            from_value(value).map_err(|_| DataErrorClass::Credential.into_operator_error())?;
        settings.validate()?;
        Ok(settings)
    }

    fn validate(&self) -> Result<(), OperatorError> {
        if self.connection_profiles.is_empty()
            || self.connection_profiles.len() > MAX_CONNECTION_PROFILES
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        for (name, binding) in &self.connection_profiles {
            if name.trim().is_empty()
                || name.len() > 256
                || name.contains(['\0', '/', '\\'])
                || binding.max_connections == 0
                || binding.max_connections > 64
                || binding.acquire_timeout_ms == 0
                || binding.acquire_timeout_ms > 300_000
                || binding.idle_timeout_ms == 0
                || binding.idle_timeout_ms > 86_400_000
                || binding.statement_timeout_ms == 0
                || binding.statement_timeout_ms > 300_000
                || binding.statement_cache_capacity > MAX_STATEMENT_CACHE_CAPACITY
            {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            SecretHandle::parse(&binding.dsn)?;
            if let Some(read_dsn) = &binding.read_dsn {
                SecretHandle::parse(read_dsn)?;
            }
        }
        Ok(())
    }
}

impl SqlBinding {
    fn acquire_timeout(&self) -> Duration {
        Duration::from_millis(self.acquire_timeout_ms)
    }

    fn idle_timeout(&self) -> Duration {
        Duration::from_millis(self.idle_timeout_ms)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PoolKey {
    connection_profile: String,
    route: PoolRoute,
    dsn_digest: String,
    pinned_address: IpAddr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum PoolRoute {
    Primary,
    Read,
}

struct WriteExecutionContext<'a, D: SqlDialect> {
    cancel_options: SqlOptionsOf<D>,
    deadline: Instant,
    effect_key: &'a str,
    discard_on_cancel: Arc<AtomicBool>,
    commit_pending: Arc<AtomicBool>,
}

struct PoolRegistry<D: SqlDialect> {
    pools: Mutex<BTreeMap<PoolKey, Pool<D::Database>>>,
}

impl<D: SqlDialect> PoolRegistry<D> {
    fn new() -> Self {
        Self {
            pools: Mutex::new(BTreeMap::new()),
        }
    }

    async fn get_or_create(
        &self,
        key: PoolKey,
        options: SqlOptionsOf<D>,
        binding: &SqlBinding,
    ) -> Pool<D::Database> {
        let mut pools = self.pools.lock().await;
        if let Some(pool) = pools.get(&key) {
            return pool.clone();
        }
        let stale_pools = pools
            .extract_if(.., |existing, _| {
                existing.connection_profile == key.connection_profile && existing.route == key.route
            })
            .map(|(_, pool)| pool)
            .collect::<Vec<_>>();
        let pool = PoolOptions::new()
            .max_connections(binding.max_connections)
            .acquire_timeout(binding.acquire_timeout())
            .idle_timeout(Some(binding.idle_timeout()))
            .connect_lazy_with(options);
        pools.insert(key, pool.clone());
        drop(pools);
        for stale in stale_pools {
            spawn(async move { stale.close().await });
        }
        pool
    }

    async fn close(&self) {
        let pools = {
            let mut pools = self.pools.lock().await;
            take(&mut *pools).into_values().collect::<Vec<_>>()
        };
        for pool in pools {
            pool.close().await;
        }
    }
}

/// The SQL provider flow that every engine shares.
///
/// The dialect supplies statements, bindings, row decoding, and error classification.
pub struct SqlEngine<D: SqlDialect> {
    settings: SqlSettings,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Arc<dyn EgressAuthorizer>,
    artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    pool_manager: Arc<SqlPoolManager>,
    pools: PoolRegistry<D>,
}

impl<D> SqlEngine<D>
where
    D: SqlDialect,
    for<'c> &'c mut SqlConnectionOf<D>: Executor<'c, Database = D::Database>,
{
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        Ok(Self {
            settings: SqlSettings::from_value(settings)?,
            secrets,
            egress,
            artifacts,
            pool_manager: SqlPoolManager::new(),
            pools: PoolRegistry::new(),
        })
    }

    pub fn into_capability_provider(
        self: Arc<Self>,
    ) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(Self::capability_catalog()?, self)
    }

    pub fn quiesce(&self) {
        self.pool_manager.quiesce();
    }

    pub async fn shutdown(&self, grace: Duration) -> Result<(), OperatorError> {
        self.pool_manager.shutdown(grace).await?;
        self.pools.close().await;
        Ok(())
    }

    async fn invoke_request(
        &self,
        capability: &str,
        input: Value,
        context: &CapabilityInvocationContext,
    ) -> Result<Value, OperatorError> {
        let _permit = self
            .pool_manager
            .acquire()
            .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
        let mut request = input
            .as_object()
            .cloned()
            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
        let _invocation_id = request.remove("invocation_id");
        let effect_key = request
            .remove("effect_key")
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default();
        let config: DatabaseConfig = from_value(Value::Object(request))
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        config.validate()?;
        if !config.driver_profile.as_ref().is_some_and(D::serves) {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        if !Self::capability_matches(capability, &config.operation) {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let profile_name = config.connection_profile.as_str();
        let binding = self
            .settings
            .connection_profiles
            .get(profile_name)
            .ok_or_else(|| DataErrorClass::Credential.into_operator_error())?;
        if matches!(&config.operation, DatabaseOperation::Query)
            && config.idempotency_mode != "unsafe"
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        if config.result.max_rows > MAX_ROWS || config.result.max_bytes > MAX_BYTES {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        if config.result.mode == "artifact" && self.artifacts.is_none() {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        if matches!(&config.operation, DatabaseOperation::Batch)
            && (config.parameter_sets.is_empty()
                || config.parameter_sets.len() > MAX_BATCH_STATEMENTS)
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }

        let route = if matches!(&config.operation, DatabaseOperation::Query)
            && binding.read_dsn.is_some()
        {
            PoolRoute::Read
        } else {
            PoolRoute::Primary
        };
        let configured_dsn = match route {
            PoolRoute::Primary => &binding.dsn,
            PoolRoute::Read => binding.read_dsn.as_deref().unwrap_or(&binding.dsn),
        };
        let handle = SecretHandle::parse(configured_dsn)?;
        let mut dsn = handle.resolve(self.secrets.as_ref())?;
        let dsn_digest = sha256_hex(&dsn);
        let options = SqlOptionsOf::<D>::from_str(
            from_utf8(&dsn).map_err(|_| DataErrorClass::Credential.into_operator_error())?,
        )
        .map_err(|_| DataErrorClass::Credential.into_operator_error())?;
        dsn.fill(0);
        let egress = self
            .egress
            .snapshot_for_invocation()
            .unwrap_or_else(|| Arc::clone(&self.egress));
        let (options, pinned_address) =
            Self::connect_options(options, egress.as_ref(), binding.statement_cache_capacity)
                .await?;
        let key = PoolKey {
            connection_profile: profile_name.to_owned(),
            route,
            dsn_digest,
            pinned_address,
        };
        let cancellation_options = options.clone();
        let pool = self.pools.get_or_create(key, options, binding).await;
        let deadline = Self::invocation_deadline(context, binding, config.statement_timeout_ms)?;
        let commit_pending = Arc::new(AtomicBool::new(false));
        let pool_wait_started = Instant::now();
        let acquired = match timeout_at(deadline.into(), pool.acquire()).await {
            Ok(Ok(acquired)) => {
                metrics::histogram!(
                    names::SQL_POOL_WAIT_SECONDS,
                    "binding" => profile_name.to_owned()
                )
                .record(pool_wait_started.elapsed().as_secs_f64());
                acquired
            }
            Ok(Err(error)) => {
                metrics::histogram!(
                    names::SQL_POOL_WAIT_SECONDS,
                    "binding" => profile_name.to_owned()
                )
                .record(pool_wait_started.elapsed().as_secs_f64());
                return Err(Self::map_sqlx_error(error));
            }
            Err(_) => {
                metrics::histogram!(
                    names::SQL_POOL_WAIT_SECONDS,
                    "binding" => profile_name.to_owned()
                )
                .record(pool_wait_started.elapsed().as_secs_f64());
                return Err(DataErrorClass::Timeout.into_operator_error());
            }
        };
        let statement_started = Instant::now();
        let operation = async {
            let discard_on_cancel = Arc::new(AtomicBool::new(false));
            let mut connection = PoolConnectionLease::new(acquired, Arc::clone(&discard_on_cancel));
            match &config.operation {
                DatabaseOperation::Query => {
                    self.query(
                        &mut connection,
                        &config,
                        cancellation_options,
                        deadline,
                        discard_on_cancel,
                    )
                    .await
                }
                DatabaseOperation::Execute => {
                    self.execute(
                        &mut connection,
                        &config,
                        WriteExecutionContext {
                            cancel_options: cancellation_options,
                            deadline,
                            effect_key: &effect_key,
                            discard_on_cancel,
                            commit_pending: Arc::clone(&commit_pending),
                        },
                    )
                    .await
                }
                DatabaseOperation::Transaction => {
                    self.transaction(
                        &mut connection,
                        &config,
                        WriteExecutionContext {
                            cancel_options: cancellation_options,
                            deadline,
                            effect_key: &effect_key,
                            discard_on_cancel,
                            commit_pending: Arc::clone(&commit_pending),
                        },
                    )
                    .await
                }
                DatabaseOperation::Batch => {
                    self.batch(
                        &mut connection,
                        &config,
                        WriteExecutionContext {
                            cancel_options: cancellation_options,
                            deadline,
                            effect_key: &effect_key,
                            discard_on_cancel,
                            commit_pending: Arc::clone(&commit_pending),
                        },
                    )
                    .await
                }
            }
        };
        let result = match timeout_at(deadline.into(), operation).await {
            Ok(result) => result,
            Err(_)
                if !matches!(&config.operation, DatabaseOperation::Query)
                    && commit_pending.load(Ordering::Acquire) =>
            {
                Err(Self::uncertain_write(&effect_key))
            }
            Err(_) => Err(DataErrorClass::Timeout.into_operator_error()),
        };
        let operation_name = match &config.operation {
            DatabaseOperation::Query => "query",
            DatabaseOperation::Execute => "execute",
            DatabaseOperation::Batch => "batch",
            DatabaseOperation::Transaction => "transaction",
        };
        metrics::histogram!(
            names::SQL_STATEMENT_DURATION_SECONDS,
            "binding" => profile_name.to_owned(),
            "operation" => operation_name
        )
        .record(statement_started.elapsed().as_secs_f64());
        if let Ok(output) = &result {
            let rows = output
                .get("rowCount")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            metrics::histogram!(
                names::SQL_ROWS,
                "binding" => profile_name.to_owned(),
                "operation" => operation_name
            )
            .record(rows as f64);
            let bytes = output
                .get("byteCount")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            metrics::histogram!(
                names::SQL_BYTES,
                "binding" => profile_name.to_owned(),
                "operation" => operation_name
            )
            .record(bytes as f64);
        }
        result
    }

    async fn query(
        &self,
        connection: &mut PoolConnection<D::Database>,
        config: &DatabaseConfig,
        cancel_options: SqlOptionsOf<D>,
        deadline: Instant,
        discard_on_cancel: Arc<AtomicBool>,
    ) -> Result<Value, OperatorError> {
        let (mut cancellation, mut transaction) = Self::open_session(
            connection,
            config,
            true,
            deadline,
            cancel_options,
            discard_on_cancel,
        )
        .await?;
        let parameters = self.parameters(&config.params).await?;
        let (statement, binding_indices) =
            D::bind_statement(&config.statement, &config.placeholder_style, &parameters)?;
        let mut arguments = D::bind_values(&parameters, &binding_indices)?;
        let query = query_with(AssertSqlSafe(statement), take(&mut arguments));
        let mut stream = query.fetch(&mut *transaction);
        let mut rows = Vec::new();
        let mut result = if config.result.mode == "artifact" {
            let mut result = BoundedResult::new(DataProviderLimits {
                max_rows: config.result.max_rows,
                max_bytes: config.result.max_bytes,
                ..DataProviderLimits::DEFAULT
            })?;
            result
                .begin_artifact(
                    self.artifacts
                        .as_deref()
                        .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?,
                    Some("application/x-ndjson".into()),
                )
                .await?;
            Some(result)
        } else {
            None
        };
        let mut row_count = 0usize;
        let mut byte_count = 0usize;
        let read_result = async {
            while let Some(row) = stream.try_next().await.map_err(Self::map_sqlx_error)? {
                let row = D::row_json(&row, false)?;
                let mut line = to_vec(&row.json)
                    .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
                line.push(b'\n');
                row_count = row_count
                    .checked_add(1)
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                byte_count = byte_count
                    .checked_add(line.len())
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                if row_count > config.result.max_rows || byte_count > config.result.max_bytes {
                    return Err(DataErrorClass::LimitExceeded.into_operator_error());
                }
                if let Some(result) = result.as_mut() {
                    result
                        .push_row(
                            self.artifacts
                                .as_deref()
                                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?,
                            &line,
                        )
                        .await?;
                } else {
                    rows.push(row.json);
                }
            }
            Ok::<(), OperatorError>(())
        }
        .await;
        drop(stream);
        match read_result {
            Ok(()) => cancellation.disarm(),
            Err(error) => {
                if let (Some(result), Some(store)) = (result.as_mut(), self.artifacts.as_ref())
                    && let Err(cleanup_error) = result.abort_partial(store.as_ref()).await
                {
                    cancellation.cancel().await;
                    return Err(cleanup_error);
                }
                cancellation.cancel().await;
                return Err(error);
            }
        }
        transaction.commit().await.map_err(|_| {
            let mut error = DataErrorClass::Transient.into_operator_error();
            error.details.insert(
                "outcome".into(),
                Value::String("read_transaction_commit_uncertain".into()),
            );
            error
        })?;
        if let (Some(result), Some(store)) = (result, self.artifacts.as_ref()) {
            let artifact = result.finish_artifact(store.as_ref()).await?;
            return Ok(json!({
                "artifact": artifact,
                "rowCount": row_count,
                "byteCount": byte_count
            }));
        }
        Ok(json!({
            "rows": rows,
            "rowCount": row_count,
            "byteCount": byte_count
        }))
    }

    async fn execute(
        &self,
        connection: &mut PoolConnection<D::Database>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_, D>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            deadline,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        let (mut cancellation, mut transaction) = Self::open_session(
            connection,
            config,
            false,
            deadline,
            cancel_options,
            discard_on_cancel,
        )
        .await?;
        let result = async {
            if let Some(stored) =
                Self::reserve_ledger_effect(&mut transaction, config, effect_key).await?
            {
                transaction.commit().await.map_err(Self::map_sqlx_error)?;
                return Ok(stored);
            }
            let parameters = self.parameters(&config.params).await?;
            let (statement, binding_indices) =
                D::bind_statement(&config.statement, &config.placeholder_style, &parameters)?;
            let arguments = D::bind_values(&parameters, &binding_indices)?;
            let statement =
                query_with(AssertSqlSafe(statement), arguments);
            #[expect(
                deprecated,
                reason = "SQLx 0.9 has no non-deprecated bound-query stream that returns both affected-row counts and rows."
            )]
            let mut stream = statement.fetch_many(&mut *transaction);
            let mut rows = Vec::new();
            let mut result = if config.result.mode == "artifact" {
                let mut result = BoundedResult::new(DataProviderLimits {
                    max_rows: config.result.max_rows,
                    max_bytes: config.result.max_bytes,
                    ..DataProviderLimits::DEFAULT
                })?;
                result
                    .begin_artifact(
                        self.artifacts
                            .as_deref()
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?,
                        Some("application/x-ndjson".into()),
                    )
                    .await?;
                Some(result)
            } else {
                None
            };
            let mut affected = 0_u64;
            let mut row_count = 0_usize;
            let mut byte_count = 0_usize;
            let read_result = async {
                while let Some(item) = stream.try_next().await.map_err(Self::map_sqlx_error)? {
                    match item {
                        Either::Left(query_result) => {
                            affected = affected
                                .checked_add(D::rows_affected(&query_result))
                                .ok_or_else(|| {
                                    DataErrorClass::LimitExceeded.into_operator_error()
                                })?;
                        }
                        Either::Right(row) => {
                            let row = D::row_json(&row, false)?;
                            let mut line = to_vec(&row.json)
                                .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
                            line.push(b'\n');
                            row_count = row_count.checked_add(1).ok_or_else(|| {
                                DataErrorClass::LimitExceeded.into_operator_error()
                            })?;
                            byte_count = byte_count.checked_add(line.len()).ok_or_else(|| {
                                DataErrorClass::LimitExceeded.into_operator_error()
                            })?;
                            if row_count > config.result.max_rows
                                || byte_count > config.result.max_bytes
                            {
                                return Err(DataErrorClass::LimitExceeded.into_operator_error());
                            }
                            if let Some(result) = result.as_mut() {
                                result
                                    .push_row(
                                        self.artifacts.as_deref().ok_or_else(|| {
                                            DataErrorClass::Unsupported.into_operator_error()
                                        })?,
                                        &line,
                                    )
                                    .await?;
                            } else {
                                rows.push(row.json);
                            }
                        }
                    }
                }
                Ok::<(), OperatorError>(())
            }
            .await;
            drop(stream);
            if let Err(error) = read_result {
                if let (Some(result), Some(store)) = (result.as_mut(), self.artifacts.as_ref())
                    && let Err(cleanup_error) = result.abort_partial(store.as_ref()).await
                {
                    return Err(cleanup_error);
                }
                return Err(error);
            }
            let output = if let (Some(result), Some(store)) = (result, self.artifacts.as_ref()) {
                let artifact = result.finish_artifact(store.as_ref()).await?;
                json!({
                    "artifact": artifact,
                    "affectedRows": affected,
                    "rowCount": row_count,
                    "byteCount": byte_count
                })
            } else {
                json!({
                    "rows": rows,
                    "affectedRows": affected,
                    "rowCount": row_count,
                    "byteCount": byte_count
                })
            };
            Self::commit_write(transaction, config, effect_key, &output, &commit_pending).await?;
            Ok(output)
        }
        .await;
        if result.is_ok() {
            cancellation.disarm();
        }
        result
    }

    async fn transaction(
        &self,
        connection: &mut PoolConnection<D::Database>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_, D>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            deadline,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        let (mut cancellation, mut transaction) = Self::open_session(
            connection,
            config,
            config.transaction.read_only,
            deadline,
            cancel_options,
            discard_on_cancel,
        )
        .await?;
        let mut pending_artifacts = Vec::<(usize, BoundedResult)>::new();
        let result = async {
            if let Some(stored) =
                Self::reserve_ledger_effect(&mut transaction, config, effect_key).await?
            {
                transaction.commit().await.map_err(Self::map_sqlx_error)?;
                return Ok(stored);
            }

            let mut statement_rows =
                Vec::<Vec<SqlResultRow>>::with_capacity(config.statements.len());
            let mut statement_results = Vec::<Value>::with_capacity(config.statements.len());
            let mut total_rows = 0usize;
            let mut total_bytes = 0usize;
            let mut total_affected = 0u64;

            for (statement_index, statement_config) in config.statements.iter().enumerate() {
                let parameters = self
                    .transaction_parameters(&statement_config.params, &statement_rows)
                    .await?;
                let (statement, binding_indices) = D::bind_statement(
                    &statement_config.statement,
                    &config.placeholder_style,
                    &parameters,
                )?;
                let arguments = D::bind_values(&parameters, &binding_indices)?;
                let query =
                    query_with(AssertSqlSafe(statement), arguments);
                #[expect(
                    deprecated,
                    reason = "SQLx 0.9 has no non-deprecated bound-query stream that returns both affected-row counts and rows."
                )]
                let mut stream = query.fetch_many(&mut *transaction);
                let row_limit = statement_config.result.max_rows.min(config.result.max_rows);
                let byte_limit = statement_config
                    .result
                    .max_bytes
                    .min(config.result.max_bytes);
                let mut rows = Vec::<Value>::new();
                let mut typed_rows = Vec::<SqlResultRow>::new();
                let mut row_count = 0usize;
                let mut byte_count = 0usize;
                let mut affected = 0u64;
                let mut artifact = if statement_config.result.mode == "artifact" {
                    let mut artifact = BoundedResult::new(DataProviderLimits {
                        max_rows: row_limit,
                        max_bytes: byte_limit,
                        ..DataProviderLimits::DEFAULT
                    })?;
                    artifact
                        .begin_artifact(
                            self.artifacts
                                .as_deref()
                                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?,
                            Some("application/x-ndjson".into()),
                        )
                        .await?;
                    Some(artifact)
                } else {
                    None
                };
                let read_result = async {
                    while let Some(item) = stream.try_next().await.map_err(Self::map_sqlx_error)? {
                        match item {
                            Either::Left(query_result) => {
                                affected = affected
                                    .checked_add(D::rows_affected(&query_result))
                                    .ok_or_else(|| {
                                        DataErrorClass::LimitExceeded.into_operator_error()
                                    })?;
                            }
                            Either::Right(row) => {
                                let row = D::row_json(&row, true)?;
                                let mut line = to_vec(&row.json)
                                    .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
                                line.push(b'\n');
                                row_count = row_count.checked_add(1).ok_or_else(|| {
                                    DataErrorClass::LimitExceeded.into_operator_error()
                                })?;
                                byte_count =
                                    byte_count.checked_add(line.len()).ok_or_else(|| {
                                        DataErrorClass::LimitExceeded.into_operator_error()
                                    })?;
                                total_rows = total_rows.checked_add(1).ok_or_else(|| {
                                    DataErrorClass::LimitExceeded.into_operator_error()
                                })?;
                                total_bytes =
                                    total_bytes.checked_add(line.len()).ok_or_else(|| {
                                        DataErrorClass::LimitExceeded.into_operator_error()
                                    })?;
                                if row_count > row_limit
                                    || byte_count > byte_limit
                                    || total_rows > config.result.max_rows
                                    || total_bytes > config.result.max_bytes
                                {
                                    return Err(DataErrorClass::LimitExceeded.into_operator_error());
                                }
                                if let Some(artifact) = artifact.as_mut() {
                                    artifact
                                        .push_row(
                                            self.artifacts.as_deref().ok_or_else(|| {
                                                DataErrorClass::Unsupported.into_operator_error()
                                            })?,
                                            &line,
                                        )
                                        .await?;
                                } else {
                                    rows.push(row.json.clone());
                                }
                                typed_rows.push(row);
                            }
                        }
                    }
                    Ok::<(), OperatorError>(())
                }
                .await;
                drop(stream);
                if let Err(error) = read_result {
                    if let (Some(artifact), Some(store)) =
                        (artifact.as_mut(), self.artifacts.as_ref())
                        && let Err(cleanup_error) = artifact.abort_partial(store.as_ref()).await
                    {
                        return Err(cleanup_error);
                    }
                    return Err(error);
                }
                total_affected = total_affected
                    .checked_add(affected)
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                let result = if artifact.is_some() {
                    json!({
                        "rowCount": row_count,
                        "byteCount": byte_count,
                        "affectedRows": affected
                    })
                } else {
                    json!({
                        "rows": rows,
                        "rowCount": row_count,
                        "byteCount": byte_count,
                        "affectedRows": affected
                    })
                };
                statement_rows.push(typed_rows);
                statement_results.push(result);
                if let Some(artifact) = artifact {
                    pending_artifacts.push((statement_index, artifact));
                }
                debug_assert_eq!(statement_index + 1, statement_results.len());
            }

            while let Some((index, artifact)) = pending_artifacts.pop() {
                let store = self
                    .artifacts
                    .as_deref()
                    .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                let reference = artifact.finish_artifact(store).await?;
                statement_results[index]["artifact"] = serde_json::to_value(reference)
                    .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
            }

            let output = json!({
                "results": statement_results,
                "rowCount": total_rows,
                "byteCount": total_bytes,
                "affectedRows": total_affected
            });
            Self::commit_write(transaction, config, effect_key, &output, &commit_pending).await?;
            Ok(output)
        }
        .await;
        if result.is_err()
            && let Some(store) = self.artifacts.as_deref()
        {
            for (_, artifact) in &mut pending_artifacts {
                if let Err(error) = artifact.abort_partial(store).await {
                    cancellation.cancel().await;
                    return Err(error);
                }
            }
        }
        if result.is_ok() {
            cancellation.disarm();
        }
        result
    }

    async fn batch(
        &self,
        connection: &mut PoolConnection<D::Database>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_, D>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            deadline,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        let (mut cancellation, mut transaction) = Self::open_session(
            connection,
            config,
            false,
            deadline,
            cancel_options,
            discard_on_cancel,
        )
        .await?;
        let result = async {
            if let Some(stored) =
                Self::reserve_ledger_effect(&mut transaction, config, effect_key).await?
            {
                transaction.commit().await.map_err(Self::map_sqlx_error)?;
                return Ok(stored);
            }
            let mut affected = 0u64;
            for set in &config.parameter_sets {
                let parameters = self.parameter_set(set).await?;
                let (statement, binding_indices) =
                    D::bind_statement(&config.statement, &config.placeholder_style, &parameters)?;
                let arguments = D::bind_values(&parameters, &binding_indices)?;
                let query_result = query_with(AssertSqlSafe(statement), arguments)
                    .execute(&mut *transaction)
                    .await
                    .map_err(Self::map_sqlx_error)?;
                affected = affected
                    .checked_add(D::rows_affected(&query_result))
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
            }
            let output = json!({"affectedRows": affected});
            Self::commit_write(transaction, config, effect_key, &output, &commit_pending).await?;
            Ok(output)
        }
        .await;
        if result.is_ok() {
            cancellation.disarm();
        }
        result
    }

    async fn parameters(
        &self,
        parameters: &[SqlParameter],
    ) -> Result<Vec<SqlParameterValue>, OperatorError> {
        let mut values = Vec::with_capacity(parameters.len());
        for parameter in parameters {
            values.push(SqlParameterValue {
                name: parameter.name.clone(),
                value: self.prepare_value(&parameter.value).await?,
            });
        }
        Ok(values)
    }

    async fn transaction_parameters(
        &self,
        parameters: &[SqlParameter],
        previous_results: &[Vec<SqlResultRow>],
    ) -> Result<Vec<SqlParameterValue>, OperatorError> {
        let mut values = Vec::with_capacity(parameters.len());
        for parameter in parameters {
            let value = match &parameter.value {
                SqlValue::Reference {
                    statement_index,
                    row_index,
                    column_name,
                } => previous_results
                    .get(*statement_index)
                    .and_then(|rows| rows.get(*row_index))
                    .and_then(|row| row.bindings.get(column_name))
                    .cloned()
                    .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?,
                value => self.prepare_value(value).await?,
            };
            values.push(SqlParameterValue {
                name: parameter.name.clone(),
                value,
            });
        }
        Ok(values)
    }

    async fn parameter_set(
        &self,
        parameters: &BTreeMap<String, SqlValue>,
    ) -> Result<Vec<SqlParameterValue>, OperatorError> {
        let mut values = Vec::with_capacity(parameters.len());
        for (name, value) in parameters {
            values.push(SqlParameterValue {
                name: name.clone(),
                value: self.prepare_value(value).await?,
            });
        }
        Ok(values)
    }

    async fn prepare_value(&self, value: &SqlValue) -> Result<BoundValue, OperatorError> {
        match value {
            SqlValue::Null => Ok(BoundValue::Null),
            SqlValue::Boolean { value } => Ok(BoundValue::Boolean(*value)),
            SqlValue::Integer { value } => value
                .parse::<i64>()
                .map(BoundValue::Integer)
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error()),
            SqlValue::Float { value } => value
                .parse::<f64>()
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())
                .map(|_| BoundValue::Float(value.clone())),
            SqlValue::Decimal { value } => Ok(BoundValue::Decimal(value.clone())),
            SqlValue::Text { value } => Ok(BoundValue::Text(value.clone())),
            SqlValue::Bytes { value } => self.prepare_bytes(value).await.map(BoundValue::Bytes),
            SqlValue::Date { value } => Ok(BoundValue::Date(value.clone())),
            SqlValue::Timestamp { value } => Ok(BoundValue::Timestamp(value.clone())),
            SqlValue::Uuid { value } => {
                let normalized = BoundValue::normalize_uuid(value)?;
                Ok(BoundValue::Uuid(normalized))
            }
            SqlValue::Time { value } => {
                let parsed = NaiveTime::parse_from_str(value, "%H:%M:%S%.f")
                    .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
                Ok(BoundValue::Time(parsed.to_string()))
            }
            SqlValue::TimestampTz { value } => {
                let parsed = DateTime::parse_from_rfc3339(value)
                    .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
                Ok(BoundValue::TimestampTz(parsed.to_rfc3339()))
            }
            SqlValue::Interval { value }
                if value.starts_with('P') || value.starts_with("-P") || value.starts_with("+P") =>
            {
                Ok(BoundValue::Interval(value.clone()))
            }
            SqlValue::Interval { .. } => Err(DataErrorClass::Unsupported.into_operator_error()),
            SqlValue::Array {
                element_type,
                values,
            } => self.prepare_array(element_type, values).await,
            SqlValue::Json { value } => Ok(BoundValue::Json(value.clone())),
            SqlValue::Reference { .. } => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }

    async fn prepare_array(
        &self,
        element_type: &str,
        values: &[SqlValue],
    ) -> Result<BoundValue, OperatorError> {
        let mut encoded = Vec::with_capacity(values.len());
        for value in values {
            let encoded_value = match value {
                SqlValue::Null => None,
                SqlValue::Float { value } => {
                    value
                        .parse::<f64>()
                        .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
                    Some(value.clone())
                }
                SqlValue::Bytes { value } => {
                    Some(D::array_bytes(&self.prepare_bytes(value).await?))
                }
                SqlValue::Json { value } => Some(
                    to_string(value)
                        .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
                ),
                value => BoundValue::array_parameter_text(value)?,
            };
            encoded.push(encoded_value);
        }
        Ok(BoundValue::Array {
            element_type: element_type.to_owned(),
            values: encoded,
        })
    }

    async fn prepare_bytes(&self, payload: &PayloadRef) -> Result<Vec<u8>, OperatorError> {
        match payload {
            PayloadRef::Inline { value } => match value {
                Value::String(value) => Ok(value.as_bytes().to_vec()),
                Value::Array(values) => values
                    .iter()
                    .map(|value| {
                        value
                            .as_u64()
                            .and_then(|value| u8::try_from(value).ok())
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())
                    })
                    .collect(),
                _ => Err(DataErrorClass::Unsupported.into_operator_error()),
            },
            PayloadRef::Artifact {
                reference,
                size_bytes,
                ..
            } => {
                let store = self
                    .artifacts
                    .as_ref()
                    .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                if *size_bytes > MAX_BYTES as u64 {
                    return Err(DataErrorClass::LimitExceeded.into_operator_error());
                }
                let mut stream = store.open_read(reference).await?;
                let mut bytes = Vec::with_capacity(*size_bytes as usize);
                while let Some(chunk) = stream.try_next().await? {
                    if bytes.len().saturating_add(chunk.len()) > *size_bytes as usize
                        || bytes.len().saturating_add(chunk.len()) > MAX_BYTES
                    {
                        return Err(DataErrorClass::LimitExceeded.into_operator_error());
                    }
                    bytes.extend_from_slice(&chunk);
                }
                if bytes.len() as u64 != *size_bytes {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                Ok(bytes)
            }
            _ => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }
    async fn open_session<'c>(
        connection: &'c mut PoolConnection<D::Database>,
        config: &DatabaseConfig,
        read_only: bool,
        deadline: Instant,
        cancel_options: SqlOptionsOf<D>,
        discard_on_cancel: Arc<AtomicBool>,
    ) -> Result<(CancelOnDrop<D>, Transaction<'c, D::Database>), OperatorError> {
        discard_on_cancel.store(true, Ordering::Release);
        let session = D::session_id(&mut *connection).await;
        discard_on_cancel.store(false, Ordering::Release);
        let session = session.map_err(Self::map_sqlx_error)?;
        let cancellation = CancelOnDrop::new(session, cancel_options, discard_on_cancel);
        let transaction = D::begin(&mut *connection, config, read_only, deadline)
            .await
            .map_err(Self::map_sqlx_error)?;
        Ok((cancellation, transaction))
    }

    fn capability_matches(capability: &str, operation: &DatabaseOperation) -> bool {
        matches!(
            (capability, operation),
            (QUERY_CAPABILITY, DatabaseOperation::Query)
                | (EXECUTE_CAPABILITY, DatabaseOperation::Execute)
                | (EXECUTE_CAPABILITY, DatabaseOperation::Transaction)
                | (BATCH_CAPABILITY, DatabaseOperation::Batch)
        )
    }

    fn authorize_capability(capability: &str) -> Result<(), OperatorError> {
        if matches!(
            capability,
            QUERY_CAPABILITY | EXECUTE_CAPABILITY | BATCH_CAPABILITY
        ) {
            Ok(())
        } else {
            Err(OperatorError::capability_missing(capability))
        }
    }

    fn capability_catalog() -> Result<CapabilityProviderCatalog, ConnectorError> {
        #[derive(Deserialize)]
        struct CapabilityDescriptorFile {
            capabilities: Vec<CapabilityDescriptor>,
        }

        let file: CapabilityDescriptorFile = from_str(include_str!(
            "../../../../contracts/1.0.0/capability-descriptors.json"
        ))
        .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
        let capabilities = file
            .capabilities
            .into_iter()
            .filter(|descriptor| {
                matches!(
                    descriptor.name.as_str(),
                    QUERY_CAPABILITY | EXECUTE_CAPABILITY | BATCH_CAPABILITY
                )
            })
            .collect::<Vec<_>>();
        Ok(CapabilityProviderCatalog {
            protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
            contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
            provider: CapabilityProviderIdentity {
                id: PROVIDER_ID.into(),
                version: env!("CARGO_PKG_VERSION").into(),
            },
            capabilities,
        })
    }

    async fn connect_options(
        options: SqlOptionsOf<D>,
        authorizer: &dyn EgressAuthorizer,
        statement_cache_capacity: usize,
    ) -> Result<(SqlOptionsOf<D>, IpAddr), OperatorError> {
        let (host, port) = D::verified_host(&options)
            .ok_or_else(|| DataErrorClass::Credential.into_operator_error())?;
        let ip_address = IpAddr::from_str(host.trim_matches(['[', ']'])).ok();
        let url_host = match ip_address {
            Some(IpAddr::V6(_)) => format!("[{host}]"),
            _ => host.to_owned(),
        };
        let url = Url::parse(&format!("{}://{url_host}:{port}/", D::URL_SCHEME))
            .map_err(|_| Self::egress_pin_missing())?;
        let authorized = authorizer
            .authorize(EgressRequest::new(url, "CONNECT"))
            .await
            .map_err(|_| Self::egress_denied())?;
        let address = ip_address
            .or_else(|| authorized.addresses().first().copied())
            .ok_or_else(Self::egress_pin_missing)?;
        Ok((
            D::pin_address(options, address, statement_cache_capacity),
            address,
        ))
    }

    fn egress_pin_missing() -> OperatorError {
        OperatorError::new(
            "FLEKTOR.EGRESS.PIN_MISSING",
            "authorized DNS addresses are missing or invalid",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    fn egress_denied() -> OperatorError {
        OperatorError::new(
            EGRESS_DENIED,
            "SQL destination is denied by Host egress policy",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    fn invocation_deadline(
        context: &CapabilityInvocationContext,
        binding: &SqlBinding,
        operation_timeout_ms: Option<u64>,
    ) -> Result<Instant, OperatorError> {
        let statement_timeout_ms = operation_timeout_ms
            .map(|requested| requested.min(binding.statement_timeout_ms))
            .unwrap_or(binding.statement_timeout_ms);
        let configured = Instant::now()
            .checked_add(Duration::from_millis(statement_timeout_ms))
            .ok_or_else(|| DataErrorClass::Timeout.into_operator_error())?;
        let Some(deadline_ms) = context.deadline_unix_ms else {
            return Ok(configured);
        };
        let requested = UNIX_EPOCH
            .checked_add(Duration::from_millis(deadline_ms))
            .and_then(|deadline| deadline.duration_since(SystemTime::now()).ok())
            .and_then(|remaining| Instant::now().checked_add(remaining))
            .ok_or_else(|| DataErrorClass::Timeout.into_operator_error())?;
        Ok(configured.min(requested))
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    fn map_sqlx_error(error: SqlxError) -> OperatorError {
        let class = match &error {
            SqlxError::PoolTimedOut => {
                return OperatorError::new(
                    DATA_LIMIT_EXCEEDED,
                    "SQL connection pool capacity is temporarily exhausted",
                )
                .with_kind(ConnectorErrorKind::RateLimited);
            }
            SqlxError::Tls(_) | SqlxError::Configuration(_) => DataErrorClass::Credential,
            SqlxError::Io(error)
                if matches!(
                    error.kind(),
                    ErrorKind::InvalidData | ErrorKind::PermissionDenied
                ) =>
            {
                DataErrorClass::Credential
            }
            SqlxError::Database(error) => D::classify(error.as_ref()),
            _ => DataErrorClass::Transient,
        };
        let message = match class {
            DataErrorClass::LimitExceeded => "SQL connection pool limit was exceeded",
            DataErrorClass::Conflict => "SQL transaction conflicted with another write",
            DataErrorClass::Timeout => "SQL statement exceeded its deadline",
            DataErrorClass::Credential => D::CREDENTIAL_MESSAGE,
            _ => D::FAILURE_MESSAGE,
        };
        OperatorError::new(class.code(), message).with_kind(class.error_kind())
    }

    async fn verify_ledger(
        transaction: &mut Transaction<'_, D::Database>,
    ) -> Result<(), OperatorError> {
        query("SELECT effect_key, result FROM flektor_sql_effects LIMIT 0")
            .execute(&mut **transaction)
            .await
            .map_err(|_| {
                OperatorError::new(
                    DATA_UNSUPPORTED,
                    "SQL ledger table is unavailable; apply the documented provider migration",
                )
                .with_kind(ConnectorErrorKind::Configuration)
            })?;
        Ok(())
    }

    /// Reserves the effect key of a ledger write, or returns the result of an earlier attempt.
    async fn reserve_ledger_effect(
        transaction: &mut Transaction<'_, D::Database>,
        config: &DatabaseConfig,
        effect_key: &str,
    ) -> Result<Option<Value>, OperatorError> {
        if config.idempotency_mode != "ledger" {
            return Ok(None);
        }
        Self::verify_ledger(transaction).await?;
        if effect_key.is_empty() {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        D::reserve_effect(transaction, effect_key)
            .await
            .map_err(Self::map_sqlx_error)
    }

    /// Stores the ledger result and commits. `commit_pending` marks the window in which a timeout
    /// leaves the outcome uncertain.
    async fn commit_write(
        mut transaction: Transaction<'_, D::Database>,
        config: &DatabaseConfig,
        effect_key: &str,
        output: &Value,
        commit_pending: &AtomicBool,
    ) -> Result<(), OperatorError> {
        if config.idempotency_mode == "ledger" {
            D::store_effect(&mut transaction, effect_key, output)
                .await
                .map_err(Self::map_sqlx_error)?;
        }
        commit_pending.store(true, Ordering::Release);
        transaction
            .commit()
            .await
            .map_err(|_| Self::uncertain_write(effect_key))?;
        commit_pending.store(false, Ordering::Release);
        Ok(())
    }

    fn uncertain_write(effect_key: &str) -> OperatorError {
        let mut error = OperatorError::new(
            DATA_TRANSIENT,
            "SQL write outcome is uncertain after transaction commit",
        )
        .with_kind(ConnectorErrorKind::Transient);
        if !effect_key.is_empty() {
            error
                .details
                .insert("effect_key".into(), Value::String(effect_key.to_owned()));
        }
        error
    }
}

#[async_trait]
impl<D> CapabilityInvoker for SqlEngine<D>
where
    D: SqlDialect,
    for<'c> &'c mut SqlConnectionOf<D>: Executor<'c, Database = D::Database>,
{
    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        Self::authorize_capability(capability).ok()?;
        Some(
            self.settings
                .connection_profiles
                .values()
                .map(|binding| usize::try_from(binding.max_connections).unwrap_or(1))
                .min()
                .unwrap_or(1),
        )
    }

    async fn invoke(&self, capability: &str, _input: Value) -> Result<Value, OperatorError> {
        Self::authorize_capability(capability)?;
        Err(OperatorError::new(
            "FLEKTOR.EGRESS.PIN_MISSING",
            "SQL invocation requires host-authorized destination metadata",
        )
        .with_kind(ConnectorErrorKind::Policy))
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        Self::authorize_capability(&request.capability)?;
        self.invoke_request(&request.capability, request.input, &request.context)
            .await
    }

    fn capability_descriptor(&self, _capability: &str) -> Option<&CapabilityDescriptor> {
        None
    }
}

#[derive(Clone)]
pub struct SqlParameterValue {
    pub name: String,
    pub value: BoundValue,
}

#[derive(Clone)]
pub enum BoundValue {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(String),
    Decimal(String),
    Text(String),
    Bytes(Vec<u8>),
    Date(String),
    Timestamp(String),
    Uuid(String),
    Time(String),
    TimestampTz(String),
    Interval(String),
    Array {
        element_type: String,
        values: Vec<Option<String>>,
    },
    Json(Value),
}

impl BoundValue {
    pub(crate) fn normalize_uuid(value: &str) -> Result<String, OperatorError> {
        let compact = value.replace('-', "");
        if compact.len() != 32 || !compact.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let compact = compact.to_ascii_lowercase();
        Ok(format!(
            "{}-{}-{}-{}-{}",
            &compact[0..8],
            &compact[8..12],
            &compact[12..16],
            &compact[16..20],
            &compact[20..32]
        ))
    }

    fn array_parameter_text(value: &SqlValue) -> Result<Option<String>, OperatorError> {
        let value = match value {
            SqlValue::Null => return Ok(None),
            SqlValue::Boolean { value } => value.to_string(),
            SqlValue::Integer { value } => value
                .parse::<i64>()
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?
                .to_string(),
            SqlValue::Float { value } => value.clone(),
            SqlValue::Decimal { value }
            | SqlValue::Text { value }
            | SqlValue::Date { value }
            | SqlValue::Timestamp { value }
            | SqlValue::Time { value }
            | SqlValue::TimestampTz { value }
            | SqlValue::Interval { value } => value.clone(),
            SqlValue::Uuid { value } => Self::normalize_uuid(value)?,
            SqlValue::Bytes { .. }
            | SqlValue::Array { .. }
            | SqlValue::Json { .. }
            | SqlValue::Reference { .. } => {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
        };
        Ok(Some(value))
    }

    /// Returns the JSON text of a column and, when requested, the value that a later statement binds.
    pub(crate) fn capture_text(
        value: String,
        capture_bindings: bool,
        bind: impl FnOnce(String) -> BoundValue,
    ) -> (Value, Option<BoundValue>) {
        if capture_bindings {
            (Value::String(value.clone()), Some(bind(value)))
        } else {
            (Value::String(value), None)
        }
    }

    pub(crate) fn row_decode_error() -> OperatorError {
        DataErrorClass::Unsupported.into_operator_error()
    }

    pub(crate) fn unmapped_column_error(column_type: &str) -> OperatorError {
        let mut error = DataErrorClass::Unsupported.into_operator_error();
        error
            .details
            .insert("column_type".into(), Value::String(column_type.to_owned()));
        error
    }
}

/// Classifies the bytes of unquoted SQL names.
pub(crate) trait SqlNameByte {
    fn starts_name(self) -> bool;
    fn continues_name(self) -> bool;
}

impl SqlNameByte for u8 {
    fn starts_name(self) -> bool {
        self.is_ascii_alphabetic() || self == b'_'
    }

    fn continues_name(self) -> bool {
        self.is_ascii_alphanumeric() || self == b'_'
    }
}

pub struct SqlResultRow {
    pub json: Value,
    pub bindings: BTreeMap<String, BoundValue>,
}

struct CancelOnDrop<D: SqlDialect> {
    session: D::SessionId,
    options: SqlOptionsOf<D>,
    discard_on_cancel: Arc<AtomicBool>,
    armed: bool,
}

impl<D: SqlDialect> CancelOnDrop<D> {
    fn new(
        session: D::SessionId,
        options: SqlOptionsOf<D>,
        discard_on_cancel: Arc<AtomicBool>,
    ) -> Self {
        Self {
            session,
            options,
            discard_on_cancel,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    async fn cancel(&mut self) {
        self.armed = false;
        self.discard_on_cancel.store(true, Ordering::Release);
        Self::cancel_session(self.session, &self.options).await;
    }

    async fn cancel_session(session: D::SessionId, options: &SqlOptionsOf<D>) {
        if let Ok(mut connection) = SqlConnectionOf::<D>::connect_with(options).await {
            let _ = D::cancel_statement(&mut connection, session).await;
            let _ = connection.close().await;
        }
    }
}

impl<D: SqlDialect> Drop for CancelOnDrop<D> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let session = self.session;
        let options = self.options.clone();
        self.discard_on_cancel.store(true, Ordering::Release);
        spawn(async move { Self::cancel_session(session, &options).await });
    }
}

struct PoolConnectionLease<DB: Database> {
    inner: PoolConnection<DB>,
    discard_on_drop: Arc<AtomicBool>,
}

impl<DB: Database> PoolConnectionLease<DB> {
    fn new(inner: PoolConnection<DB>, discard_on_drop: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            discard_on_drop,
        }
    }
}

impl<DB: Database> Deref for PoolConnectionLease<DB> {
    type Target = PoolConnection<DB>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<DB: Database> DerefMut for PoolConnectionLease<DB> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<DB: Database> Drop for PoolConnectionLease<DB> {
    fn drop(&mut self) {
        if self.discard_on_drop.load(Ordering::Acquire) {
            self.inner.close_on_drop();
        }
    }
}

#[cfg(feature = "sql-postgres")]
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use flektor_plugin_sdk::CapabilityInvocationContext;
    use serde_json::json;

    use super::{DataErrorClass, SqlBinding, SqlSettings};
    use crate::provider_sql::postgres::PostgresSqlProvider;

    #[test]
    fn capability_provider_catalog_registers_all_postgres_operations() {
        // Arrange
        let expected = [
            "flektor.sql.batch.v1",
            "flektor.sql.execute.v1",
            "flektor.sql.query.v1",
        ];

        // Act
        let catalog = PostgresSqlProvider::capability_catalog().expect("SQL capability catalog");
        let names = catalog
            .capabilities
            .iter()
            .map(|descriptor| descriptor.name.as_str())
            .collect::<Vec<_>>();

        // Assert
        catalog.validate().expect("valid SQL capability catalog");
        assert_eq!(names, expected);
    }

    #[test]
    fn settings_require_secret_handles_and_bounded_pools() {
        // Arrange
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "database:orders",
            json!({"dsn":"postgres://user:password@db/orders?sslmode=verify-full"}),
        );

        // Act
        let settings = SqlSettings::from_value(json!({"connectionProfiles": profiles}));

        // Assert
        assert!(settings.is_err());
    }

    #[test]
    fn statement_cache_defaults_off_and_rejects_capacity_above_bound() {
        // Arrange
        let defaults = SqlSettings::from_value(json!({
            "connectionProfiles": {"orders": {"dsn": "@secret.ORDERS_DATABASE_URL"}}
        }))
        .expect("secret-handle profile defaults");
        let oversized = SqlSettings::from_value(json!({
            "connectionProfiles": {
                "orders": {
                    "dsn": "@secret.ORDERS_DATABASE_URL",
                    "statementCacheCapacity": 257
                }
            }
        }));

        // Assert
        assert_eq!(
            defaults
                .connection_profiles
                .get("orders")
                .expect("orders profile")
                .statement_cache_capacity,
            0
        );
        assert!(oversized.is_err());
    }

    /// The clock is read inside `invocation_deadline`, so the expected instant is bounded by
    /// readings taken on both sides of the call.
    fn assert_configured_deadline(
        ceiling_ms: u64,
        requested_ms: Option<u64>,
        context: &CapabilityInvocationContext,
        expected_ms: u64,
    ) {
        let binding = SqlBinding {
            dsn: "@secret.ORDERS_DATABASE_URL".into(),
            statement_timeout_ms: ceiling_ms,
            ..SqlBinding::default()
        };
        let expected = Duration::from_millis(expected_ms);

        let before = Instant::now();
        let deadline = PostgresSqlProvider::invocation_deadline(context, &binding, requested_ms)
            .expect("deadline");
        let after = Instant::now();

        assert!(deadline >= before + expected);
        assert!(deadline <= after + expected);
    }

    fn context_with_deadline(deadline_unix_ms: u64) -> CapabilityInvocationContext {
        CapabilityInvocationContext {
            deadline_unix_ms: Some(deadline_unix_ms),
            ..CapabilityInvocationContext::default()
        }
    }

    fn unix_now_ms() -> u64 {
        u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock after the Unix epoch")
                .as_millis(),
        )
        .expect("current time in milliseconds")
    }

    #[test]
    fn operation_timeout_is_clamped_to_binding_deadline() {
        let context = CapabilityInvocationContext::default();

        // REF-08 D1 and D2: below and above the ceiling, without an invocation deadline.
        assert_configured_deadline(100, Some(30), &context, 30);
        assert_configured_deadline(100, Some(500), &context, 100);
        // D4 and D5: no requested bound, and a requested bound equal to the ceiling.
        assert_configured_deadline(100, None, &context, 100);
        assert_configured_deadline(100, Some(100), &context, 100);
    }

    #[test]
    fn remaining_invocation_budget_shortens_both_requested_timeouts() {
        // REF-08 D3: a 100 ms ceiling, requests of 30 and 500 ms, and 10 ms remaining.
        let binding = SqlBinding {
            statement_timeout_ms: 100,
            ..SqlBinding::default()
        };
        for requested_ms in [30, 500] {
            let started = Instant::now();
            let context = context_with_deadline(unix_now_ms() + 10);

            let outcome =
                PostgresSqlProvider::invocation_deadline(&context, &binding, Some(requested_ms));
            let finished = Instant::now();

            match outcome {
                Ok(deadline) => assert!(deadline <= finished + Duration::from_millis(10)),
                // Only reachable if the scheduler suspended this test past the whole budget.
                Err(error) => {
                    assert!(finished.duration_since(started) >= Duration::from_millis(9));
                    assert_eq!(error, DataErrorClass::Timeout.into_operator_error());
                }
            }
        }
    }

    #[test]
    fn expired_invocation_deadline_has_the_data_timeout_class() {
        // REF-08 D6: expired long ago, and expiring at the current millisecond.
        let binding = SqlBinding::default();
        for deadline_unix_ms in [0, 1, unix_now_ms()] {
            let context = context_with_deadline(deadline_unix_ms);

            let error = PostgresSqlProvider::invocation_deadline(&context, &binding, Some(30))
                .expect_err("expired deadline");

            assert_eq!(error, DataErrorClass::Timeout.into_operator_error());
        }
    }

    #[test]
    fn zero_requested_timeout_yields_an_immediate_deadline() {
        // REF-08 D7: `DatabaseConfig::validate` rejects zero before this computation.
        assert_configured_deadline(100, Some(0), &CapabilityInvocationContext::default(), 0);
    }

    #[test]
    fn oversized_requested_timeout_is_clamped_to_the_binding() {
        // REF-08 D8.
        let context = CapabilityInvocationContext::default();
        assert_configured_deadline(100, Some(u64::MAX), &context, 100);
    }

    // Windows cannot represent this wall-clock instant, so the result differs by platform.
    #[cfg(unix)]
    #[test]
    fn oversized_invocation_deadline_keeps_the_configured_timeout() {
        // REF-08 D8.
        assert_configured_deadline(100, Some(30), &context_with_deadline(u64::MAX), 30);
    }
}
