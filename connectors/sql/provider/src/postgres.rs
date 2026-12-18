use std::collections::BTreeMap;
use std::fmt::Write;
use std::io::ErrorKind;
use std::mem::take;
use std::net::IpAddr;
use std::ops::{Deref, DerefMut};
use std::str::{FromStr, from_utf8};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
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
use serde_json::{Map, Value, from_str, from_value, json, to_string, to_vec};
use sqlx::pool::PoolConnection;
use sqlx::postgres::{
    PgArguments, PgConnectOptions, PgPool, PgPoolOptions, PgRow, PgSslMode, Postgres,
    types::PgInterval,
};
use sqlx::types::Json as SqlJson;
use sqlx::{
    Arguments, AssertSqlSafe, Column, Connection, Either, Error as SqlxError, PgConnection, Row,
    Transaction, TypeInfo, ValueRef, query, query_scalar, query_with,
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
const MAX_BYTES: usize = 512 * 1024 * 1024;
const DEFAULT_MAX_CONNECTIONS: u32 = 8;
const DEFAULT_ACQUIRE_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_IDLE_TIMEOUT_MS: u64 = 300_000;
const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 30_000;
const MAX_STATEMENT_CACHE_CAPACITY: usize = 256;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SqlPostgresSettings {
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

impl SqlPostgresSettings {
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

struct WriteExecutionContext<'a> {
    cancel_options: PgConnectOptions,
    deadline: Instant,
    effect_key: &'a str,
    discard_on_cancel: Arc<AtomicBool>,
    commit_pending: Arc<AtomicBool>,
}

struct PostgresPoolRegistry {
    pools: Mutex<BTreeMap<PoolKey, PgPool>>,
}

impl PostgresPoolRegistry {
    fn new() -> Self {
        Self {
            pools: Mutex::new(BTreeMap::new()),
        }
    }

    async fn get_or_create(
        &self,
        key: PoolKey,
        options: PgConnectOptions,
        binding: &SqlBinding,
    ) -> PgPool {
        let mut pools = self.pools.lock().await;
        if let Some(pool) = pools.get(&key) {
            return pool.clone();
        }
        let stale_keys = pools
            .keys()
            .filter(|existing| {
                existing.connection_profile == key.connection_profile && existing.route == key.route
            })
            .cloned()
            .collect::<Vec<_>>();
        let stale_pools = stale_keys
            .into_iter()
            .filter_map(|stale| pools.remove(&stale))
            .collect::<Vec<_>>();
        let pool = PgPoolOptions::new()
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

pub struct PostgresSqlProvider {
    settings: SqlPostgresSettings,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Arc<dyn EgressAuthorizer>,
    artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    pool_manager: Arc<SqlPoolManager>,
    pools: PostgresPoolRegistry,
}

impl PostgresSqlProvider {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        Ok(Self {
            settings: SqlPostgresSettings::from_value(settings)?,
            secrets,
            egress,
            artifacts,
            pool_manager: SqlPoolManager::new(),
            pools: PostgresPoolRegistry::new(),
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
        if !matches!(&config.driver_profile, Some(SqlDriver::Postgres)) {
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
        let options = PgConnectOptions::from_str(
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
        connection: &mut PoolConnection<Postgres>,
        config: &DatabaseConfig,
        cancel_options: PgConnectOptions,
        deadline: Instant,
        discard_on_cancel: Arc<AtomicBool>,
    ) -> Result<Value, OperatorError> {
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<i32, SqlxError> = query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
        Self::set_transaction(&mut transaction, config, true, deadline).await?;
        let parameters = self.parameters(&config.params).await?;
        let (statement, binding_indices) =
            Self::bind_statement(&config.statement, &config.placeholder_style, &parameters)?;
        let mut arguments = Self::bind_values(&parameters, &binding_indices)?;
        let query =
            query_with::<Postgres, PgArguments>(AssertSqlSafe(statement), take(&mut arguments));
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
                let row = Self::row_json(&row, false)?;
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
        connection: &mut PoolConnection<Postgres>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            deadline,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<i32, SqlxError> = query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
        Self::set_transaction(&mut transaction, config, false, deadline).await?;
        let result = async {
            if config.idempotency_mode == "ledger" {
                Self::verify_ledger(&mut transaction).await?;
                if effect_key.is_empty() {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                if let Some(stored) = Self::ledger_result(&mut transaction, effect_key).await? {
                    transaction.commit().await.map_err(Self::map_sqlx_error)?;
                    return Ok(stored);
                }
            }
            let parameters = self.parameters(&config.params).await?;
            let (statement, binding_indices) =
                Self::bind_statement(&config.statement, &config.placeholder_style, &parameters)?;
            let arguments = Self::bind_values(&parameters, &binding_indices)?;
            let statement =
                query_with::<Postgres, PgArguments>(AssertSqlSafe(statement), arguments);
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
                                .checked_add(query_result.rows_affected())
                                .ok_or_else(|| {
                                    DataErrorClass::LimitExceeded.into_operator_error()
                                })?;
                        }
                        Either::Right(row) => {
                            let row = Self::row_json(&row, false)?;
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
            if config.idempotency_mode == "ledger" {
                Self::store_ledger_result(&mut transaction, effect_key, &output).await?;
            }
            commit_pending.store(true, Ordering::Release);
            transaction
                .commit()
                .await
                .map_err(|_| Self::uncertain_write(effect_key))?;
            commit_pending.store(false, Ordering::Release);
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
        connection: &mut PoolConnection<Postgres>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            deadline,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<i32, SqlxError> = query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
        Self::set_transaction(
            &mut transaction,
            config,
            config.transaction.read_only,
            deadline,
        )
        .await?;
        let mut pending_artifacts = Vec::<(usize, BoundedResult)>::new();
        let result = async {
            if config.idempotency_mode == "ledger" {
                Self::verify_ledger(&mut transaction).await?;
                if effect_key.is_empty() {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                if let Some(stored) = Self::ledger_result(&mut transaction, effect_key).await? {
                    transaction.commit().await.map_err(Self::map_sqlx_error)?;
                    return Ok(stored);
                }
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
                let (statement, binding_indices) = Self::bind_statement(
                    &statement_config.statement,
                    &config.placeholder_style,
                    &parameters,
                )?;
                let arguments = Self::bind_values(&parameters, &binding_indices)?;
                let query =
                    query_with::<Postgres, PgArguments>(AssertSqlSafe(statement), arguments);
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
                                    .checked_add(query_result.rows_affected())
                                    .ok_or_else(|| {
                                        DataErrorClass::LimitExceeded.into_operator_error()
                                    })?;
                            }
                            Either::Right(row) => {
                                let row = Self::row_json(&row, true)?;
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
            if config.idempotency_mode == "ledger" {
                Self::store_ledger_result(&mut transaction, effect_key, &output).await?;
            }
            commit_pending.store(true, Ordering::Release);
            transaction
                .commit()
                .await
                .map_err(|_| Self::uncertain_write(effect_key))?;
            commit_pending.store(false, Ordering::Release);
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
        connection: &mut PoolConnection<Postgres>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            deadline,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<i32, SqlxError> = query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
        Self::set_transaction(&mut transaction, config, false, deadline).await?;
        let result = async {
            if config.idempotency_mode == "ledger" {
                Self::verify_ledger(&mut transaction).await?;
                if effect_key.is_empty() {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                if let Some(stored) = Self::ledger_result(&mut transaction, effect_key).await? {
                    transaction.commit().await.map_err(Self::map_sqlx_error)?;
                    return Ok(stored);
                }
            }
            let mut affected = 0u64;
            for set in &config.parameter_sets {
                let parameters = self.parameter_set(set).await?;
                let (statement, binding_indices) = Self::bind_statement(
                    &config.statement,
                    &config.placeholder_style,
                    &parameters,
                )?;
                let arguments = Self::bind_values(&parameters, &binding_indices)?;
                affected = affected
                    .checked_add(
                        query_with::<Postgres, PgArguments>(AssertSqlSafe(statement), arguments)
                            .execute(&mut *transaction)
                            .await
                            .map_err(Self::map_sqlx_error)?
                            .rows_affected(),
                    )
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
            }
            let output = json!({"affectedRows": affected});
            if config.idempotency_mode == "ledger" {
                Self::store_ledger_result(&mut transaction, effect_key, &output).await?;
            }
            commit_pending.store(true, Ordering::Release);
            transaction
                .commit()
                .await
                .map_err(|_| Self::uncertain_write(effect_key))?;
            commit_pending.store(false, Ordering::Release);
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
                let normalized = normalize_uuid(value)?;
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
                SqlValue::Bytes { value } => Some(bytea_text(&self.prepare_bytes(value).await?)),
                SqlValue::Json { value } => Some(
                    to_string(value)
                        .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
                ),
                value => array_parameter_text(value)?,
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
        }
    }
}

fn normalize_uuid(value: &str) -> Result<String, OperatorError> {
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
        SqlValue::Uuid { value } => normalize_uuid(value)?,
        SqlValue::Bytes { .. }
        | SqlValue::Array { .. }
        | SqlValue::Json { .. }
        | SqlValue::Reference { .. } => {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
    };
    Ok(Some(value))
}

#[async_trait]
impl CapabilityInvoker for PostgresSqlProvider {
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
struct SqlParameterValue {
    name: String,
    value: BoundValue,
}

#[derive(Clone)]
enum BoundValue {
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
    fn cast(&self) -> &'static str {
        match self {
            Self::Null => "",
            Self::Boolean(_) => "::boolean",
            Self::Integer(_) => "::bigint",
            Self::Float(_) => "::double precision",
            Self::Decimal(_) => "::numeric",
            Self::Text(_) => "::text",
            Self::Bytes(_) => "::bytea",
            Self::Date(_) => "::date",
            Self::Timestamp(_) => "::timestamp",
            Self::Uuid(_) => "::uuid",
            Self::Time(_) => "::time",
            Self::TimestampTz(_) => "::timestamptz",
            Self::Interval(_) => "::interval",
            Self::Array { element_type, .. } => match element_type.as_str() {
                "boolean" => "::text[]::boolean[]",
                "integer" => "::text[]::bigint[]",
                "float" => "::text[]::double precision[]",
                "decimal" => "::text[]::numeric[]",
                "text" => "::text[]",
                "bytes" => "::text[]::bytea[]",
                "uuid" => "::text[]::uuid[]",
                "date" => "::text[]::date[]",
                "time" => "::text[]::time[]",
                "timestamp" => "::text[]::timestamp[]",
                "timestamp_tz" => "::text[]::timestamptz[]",
                "interval" => "::text[]::interval[]",
                "json" => "::text[]::jsonb[]",
                _ => "",
            },
            Self::Json(_) => "::jsonb",
        }
    }
}

struct SqlResultRow {
    json: Value,
    bindings: BTreeMap<String, BoundValue>,
}

enum SqlLexState {
    Normal,
    Single { backslash_escapes: bool },
    Double,
    LineComment,
    BlockComment(usize),
    DollarQuote(String),
}

impl PostgresSqlProvider {
    fn bind_statement(
        statement: &str,
        style: &str,
        parameters: &[SqlParameterValue],
    ) -> Result<(String, Vec<usize>), OperatorError> {
        let named = parameters
            .iter()
            .enumerate()
            .map(|(index, parameter)| (parameter.name.as_str(), index))
            .collect::<BTreeMap<_, _>>();
        if named.len() != parameters.len() {
            return Err(DataErrorClass::Conflict.into_operator_error());
        }
        let mut output = String::with_capacity(statement.len());
        let mut bind_indexes = Vec::with_capacity(parameters.len());
        let mut assigned = BTreeMap::<usize, usize>::new();
        let mut used = BTreeMap::<usize, ()>::new();
        let mut copy_from = 0usize;
        let mut position = 0usize;
        let bytes = statement.as_bytes();
        let mut state = SqlLexState::Normal;
        let mut positional = 0usize;
        while position < bytes.len() {
            match &mut state {
                SqlLexState::Normal => {
                    if bytes[position] == b'\'' {
                        let backslash_escapes = position > 0
                            && matches!(bytes[position - 1], b'E' | b'e')
                            && (position < 2 || !Self::is_name_continue(bytes[position - 2]));
                        state = SqlLexState::Single { backslash_escapes };
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'"' {
                        state = SqlLexState::Double;
                        position += 1;
                        continue;
                    }
                    if bytes[position..].starts_with(b"--") {
                        state = SqlLexState::LineComment;
                        position += 2;
                        continue;
                    }
                    if bytes[position..].starts_with(b"/*") {
                        state = SqlLexState::BlockComment(1);
                        position += 2;
                        continue;
                    }
                    if bytes[position] == b'$'
                        && let Some((tag, end)) = Self::dollar_quote_tag(bytes, position)
                    {
                        state = SqlLexState::DollarQuote(tag);
                        position = end;
                        continue;
                    }
                    let placeholder = if style == "positional" && bytes[position] == b'?' {
                        let index = positional;
                        positional += 1;
                        Some((index, None, position + 1))
                    } else if style == "named_colon"
                        && bytes[position] == b':'
                        && bytes.get(position.wrapping_sub(1)) != Some(&b':')
                        && bytes.get(position + 1) != Some(&b':')
                        && bytes
                            .get(position + 1)
                            .is_some_and(|byte| Self::is_name_start(*byte))
                    {
                        let name_start = position + 1;
                        let mut end = name_start + 1;
                        while bytes
                            .get(end)
                            .is_some_and(|byte| Self::is_name_continue(*byte))
                        {
                            end += 1;
                        }
                        let name = statement
                            .get(name_start..end)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        let index = *named
                            .get(name)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        Some((index, Some(name), end))
                    } else if style.is_empty()
                        && (bytes[position] == b'?'
                            || (bytes[position] == b':'
                                && bytes.get(position.wrapping_sub(1)) != Some(&b':')
                                && bytes.get(position + 1) != Some(&b':')
                                && bytes
                                    .get(position + 1)
                                    .is_some_and(|byte| Self::is_name_start(*byte))))
                    {
                        return Err(DataErrorClass::Unsupported.into_operator_error());
                    } else {
                        None
                    };
                    if let Some((parameter_index, _name, end)) = placeholder {
                        let parameter = parameters
                            .get(parameter_index)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        output.push_str(&statement[copy_from..position]);
                        used.insert(parameter_index, ());
                        if matches!(parameter.value, BoundValue::Null) {
                            output.push_str("NULL");
                        } else {
                            let bind_index = match assigned.get(&parameter_index) {
                                Some(bind_index) => *bind_index,
                                None => {
                                    bind_indexes.push(parameter_index);
                                    let bind_index = bind_indexes.len();
                                    assigned.insert(parameter_index, bind_index);
                                    bind_index
                                }
                            };
                            output.push('$');
                            output.push_str(&bind_index.to_string());
                            if !statement[end..].starts_with("::") {
                                output.push_str(parameter.value.cast());
                            }
                        }
                        position = end;
                        copy_from = end;
                        continue;
                    }
                    position += 1;
                }
                SqlLexState::Single { backslash_escapes } => {
                    if *backslash_escapes && bytes[position] == b'\\' {
                        position = (position + 2).min(bytes.len());
                    } else if bytes[position] == b'\'' {
                        if bytes.get(position + 1) == Some(&b'\'') {
                            position += 2;
                        } else {
                            state = SqlLexState::Normal;
                            position += 1;
                        }
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::Double => {
                    if bytes[position] == b'"' {
                        if bytes.get(position + 1) == Some(&b'"') {
                            position += 2;
                        } else {
                            state = SqlLexState::Normal;
                            position += 1;
                        }
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::LineComment => {
                    if bytes[position] == b'\n' {
                        state = SqlLexState::Normal;
                    }
                    position += 1;
                }
                SqlLexState::BlockComment(depth) => {
                    if bytes[position..].starts_with(b"/*") {
                        *depth += 1;
                        position += 2;
                    } else if bytes[position..].starts_with(b"*/") {
                        *depth -= 1;
                        position += 2;
                        if *depth == 0 {
                            state = SqlLexState::Normal;
                        }
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::DollarQuote(tag) => {
                    if bytes[position..].starts_with(tag.as_bytes()) {
                        position += tag.len();
                        state = SqlLexState::Normal;
                    } else {
                        position += 1;
                    }
                }
            }
        }
        output.push_str(&statement[copy_from..]);
        if used.len() != parameters.len()
            || (style == "positional" && positional != parameters.len())
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        Ok((output, bind_indexes))
    }

    fn dollar_quote_tag(bytes: &[u8], start: usize) -> Option<(String, usize)> {
        if bytes
            .get(start.wrapping_sub(1))
            .is_some_and(|byte| Self::is_name_continue(*byte) || *byte == b'$')
        {
            return None;
        }
        let mut end = start + 1;
        if bytes.get(end) != Some(&b'$') {
            if !bytes
                .get(end)
                .is_some_and(|byte| Self::is_name_start(*byte))
            {
                return None;
            }
            end += 1;
            while bytes
                .get(end)
                .is_some_and(|byte| Self::is_name_continue(*byte))
            {
                end += 1;
            }
        }
        if bytes.get(end) != Some(&b'$') {
            return None;
        }
        Some((
            String::from_utf8_lossy(&bytes[start..=end]).into_owned(),
            end + 1,
        ))
    }

    fn is_name_start(byte: u8) -> bool {
        byte.is_ascii_alphabetic() || byte == b'_'
    }

    fn is_name_continue(byte: u8) -> bool {
        byte.is_ascii_alphanumeric() || byte == b'_'
    }

    fn bind_values(
        parameters: &[SqlParameterValue],
        indices: &[usize],
    ) -> Result<PgArguments, OperatorError> {
        let mut arguments = PgArguments::default();
        for index in indices {
            let parameter = parameters
                .get(*index)
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            let result = match &parameter.value {
                BoundValue::Null => continue,
                BoundValue::Boolean(value) => arguments.add(*value),
                BoundValue::Integer(value) => arguments.add(*value),
                BoundValue::Float(value) => arguments.add(value.clone()),
                BoundValue::Decimal(value)
                | BoundValue::Text(value)
                | BoundValue::Date(value)
                | BoundValue::Timestamp(value)
                | BoundValue::Uuid(value)
                | BoundValue::Time(value)
                | BoundValue::TimestampTz(value)
                | BoundValue::Interval(value) => arguments.add(value.clone()),
                BoundValue::Array { values, .. } => arguments.add(values.clone()),
                BoundValue::Bytes(value) => arguments.add(value.clone()),
                BoundValue::Json(value) => arguments.add(
                    to_string(value)
                        .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
                ),
            };
            result.map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        }
        Ok(arguments)
    }

    async fn set_transaction(
        transaction: &mut Transaction<'_, Postgres>,
        config: &DatabaseConfig,
        read_only: bool,
        deadline: Instant,
    ) -> Result<(), OperatorError> {
        let isolation = match config.transaction.isolation.as_deref() {
            Some("read_committed") => "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            Some("repeatable_read") => "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            Some("serializable") => "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            _ => "",
        };
        if !isolation.is_empty() {
            query(isolation)
                .execute(&mut **transaction)
                .await
                .map_err(Self::map_sqlx_error)?;
        }
        if read_only {
            query("SET TRANSACTION READ ONLY")
                .execute(&mut **transaction)
                .await
                .map_err(Self::map_sqlx_error)?;
        }
        let remaining_ms = deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .max(1);
        query("SELECT set_config('statement_timeout', $1, true)")
            .bind(format!("{remaining_ms}ms"))
            .execute(&mut **transaction)
            .await
            .map_err(Self::map_sqlx_error)?;
        Ok(())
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
        options: PgConnectOptions,
        authorizer: &dyn EgressAuthorizer,
        statement_cache_capacity: usize,
    ) -> Result<(PgConnectOptions, IpAddr), OperatorError> {
        if options.get_socket().is_some()
            || !matches!(options.get_ssl_mode(), PgSslMode::VerifyFull)
        {
            return Err(DataErrorClass::Credential.into_operator_error());
        }
        let host = options.get_host();
        let port = options.get_port();
        let ip_address = IpAddr::from_str(host.trim_matches(['[', ']'])).ok();
        let url_host = match ip_address {
            Some(IpAddr::V6(_)) => format!("[{host}]"),
            _ => host.to_owned(),
        };
        let url = Url::parse(&format!("postgres://{url_host}:{port}/"))
            .map_err(|_| Self::egress_pin_missing())?;
        let authorized = authorizer
            .authorize(EgressRequest::new(url, "CONNECT"))
            .await
            .map_err(|_| Self::egress_denied())?;
        let address = ip_address
            .or_else(|| authorized.addresses().first().copied())
            .ok_or_else(Self::egress_pin_missing)?;
        Ok((
            options
                .hostaddr(address)
                .statement_cache_capacity(statement_cache_capacity),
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
            SqlxError::Database(error) => match error.code().as_deref() {
                Some("40001" | "40P01" | "23505") => DataErrorClass::Conflict,
                Some("57014") => DataErrorClass::Timeout,
                Some("28000" | "28P01") => DataErrorClass::Credential,
                Some("22P02" | "25006") => DataErrorClass::Unsupported,
                _ => DataErrorClass::Transient,
            },
            _ => DataErrorClass::Transient,
        };
        let message = match class {
            DataErrorClass::LimitExceeded => "SQL connection pool limit was exceeded",
            DataErrorClass::Conflict => "SQL transaction conflicted with another write",
            DataErrorClass::Timeout => "SQL statement exceeded its deadline",
            DataErrorClass::Credential => "SQL credentials were rejected",
            _ => "PostgreSQL operation failed",
        };
        OperatorError::new(class.code(), message).with_kind(class.error_kind())
    }

    async fn verify_ledger(
        transaction: &mut Transaction<'_, Postgres>,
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

    async fn ledger_result(
        transaction: &mut Transaction<'_, Postgres>,
        key: &str,
    ) -> Result<Option<Value>, OperatorError> {
        let inserted: Option<String> = query_scalar(
        "INSERT INTO flektor_sql_effects(effect_key, result) VALUES ($1, 'null'::jsonb) ON CONFLICT DO NOTHING RETURNING effect_key",
    )
    .bind(key)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(Self::map_sqlx_error)?;
        if inserted.is_some() {
            return Ok(None);
        }
        let stored: Option<SqlJson<Value>> =
            query_scalar("SELECT result FROM flektor_sql_effects WHERE effect_key = $1")
                .bind(key)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(Self::map_sqlx_error)?;
        Ok(stored.map(|stored| stored.0))
    }

    async fn store_ledger_result(
        transaction: &mut Transaction<'_, Postgres>,
        key: &str,
        result: &Value,
    ) -> Result<(), OperatorError> {
        query("UPDATE flektor_sql_effects SET result = $2 WHERE effect_key = $1")
            .bind(key)
            .bind(SqlJson(result))
            .execute(&mut **transaction)
            .await
            .map_err(Self::map_sqlx_error)?;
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

struct CancelOnDrop {
    backend_pid: i32,
    options: PgConnectOptions,
    discard_on_cancel: Arc<AtomicBool>,
    armed: bool,
}

impl CancelOnDrop {
    fn new(
        backend_pid: i32,
        options: PgConnectOptions,
        discard_on_cancel: Arc<AtomicBool>,
    ) -> Self {
        Self {
            backend_pid,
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
        if let Ok(mut connection) = PgConnection::connect_with(&self.options).await {
            let _ = query("SELECT pg_cancel_backend($1)")
                .bind(self.backend_pid)
                .execute(&mut connection)
                .await;
            let _ = connection.close().await;
        }
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let backend_pid = self.backend_pid;
        let options = self.options.clone();
        self.discard_on_cancel.store(true, Ordering::Release);
        spawn(async move {
            if let Ok(mut connection) = PgConnection::connect_with(&options).await {
                let _ = query("SELECT pg_cancel_backend($1)")
                    .bind(backend_pid)
                    .execute(&mut connection)
                    .await;
                let _ = connection.close().await;
            }
        });
    }
}

struct PoolConnectionLease {
    inner: PoolConnection<Postgres>,
    discard_on_drop: Arc<AtomicBool>,
}

impl PoolConnectionLease {
    fn new(inner: PoolConnection<Postgres>, discard_on_drop: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            discard_on_drop,
        }
    }
}

impl Deref for PoolConnectionLease {
    type Target = PoolConnection<Postgres>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for PoolConnectionLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl Drop for PoolConnectionLease {
    fn drop(&mut self) {
        if self.discard_on_drop.load(Ordering::Acquire) {
            self.inner.close_on_drop();
        }
    }
}

impl PostgresSqlProvider {
    fn result_string(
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

    fn row_json(row: &PgRow, capture_bindings: bool) -> Result<SqlResultRow, OperatorError> {
        macro_rules! text_array {
            ($column_index:expr, $rust_type:ty, $element_type:literal, $json_value:expr, $text_value:expr) => {{
                let decoded = row
                    .try_get::<Vec<Option<$rust_type>>, _>($column_index)
                    .map_err(|_| Self::row_decode_error())?;
                let json_values = decoded
                    .iter()
                    .map(|value| value.as_ref().map($json_value).unwrap_or(Value::Null))
                    .collect();
                let bindings = capture_bindings.then(|| {
                    decoded
                        .into_iter()
                        .map(|value| value.map(|value| $text_value(&value)))
                        .collect()
                });
                (
                    Value::Array(json_values),
                    bindings.map(|values| BoundValue::Array {
                        element_type: $element_type.into(),
                        values,
                    }),
                )
            }};
        }
        let mut object = Map::with_capacity(row.columns().len());
        let mut bindings = BTreeMap::new();
        for (index, column) in row.columns().iter().enumerate() {
            let name = column.name();
            if object.contains_key(name) {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            let raw = row
                .try_get_raw(index)
                .map_err(|_| DataErrorClass::Transient.into_operator_error())?;
            let (value, binding) = if raw.is_null() {
                (Value::Null, capture_bindings.then_some(BoundValue::Null))
            } else {
                match column.type_info().name() {
                    "BOOL" => {
                        let value = row
                            .try_get::<bool, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Boolean(value)),
                        )
                    }
                    "INT2" => {
                        let value = row
                            .try_get::<i16, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "INT4" => {
                        let value = row
                            .try_get::<i32, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "INT8" => {
                        let value = row
                            .try_get::<i64, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            Value::String(value.to_string()),
                            capture_bindings.then_some(BoundValue::Integer(value)),
                        )
                    }
                    "FLOAT4" => {
                        let value = row
                            .try_get::<f32, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        let json = serde_json::Number::from_f64(f64::from(value))
                            .map(Value::Number)
                            .unwrap_or_else(|| Value::String(value.to_string()));
                        (
                            json,
                            capture_bindings.then(|| BoundValue::Float(value.to_string())),
                        )
                    }
                    "FLOAT8" => {
                        let value = row
                            .try_get::<f64, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        let json = serde_json::Number::from_f64(value)
                            .map(Value::Number)
                            .unwrap_or_else(|| Value::String(value.to_string()));
                        (
                            json,
                            capture_bindings.then(|| BoundValue::Float(value.to_string())),
                        )
                    }
                    "NUMERIC" => {
                        let value = Self::format_numeric(
                            raw.as_bytes().map_err(|_| Self::row_decode_error())?,
                        )?;
                        Self::result_string(value, capture_bindings, BoundValue::Decimal)
                    }
                    "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" | "CHAR" => {
                        let value = row
                            .try_get::<String, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        Self::result_string(value, capture_bindings, BoundValue::Text)
                    }
                    "BYTEA" => {
                        let value = row
                            .try_get::<Vec<u8>, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        let json = Value::String(BASE64_STANDARD.encode(&value));
                        (json, capture_bindings.then_some(BoundValue::Bytes(value)))
                    }
                    "DATE" => {
                        let value = row
                            .try_get::<NaiveDate, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .to_string();
                        Self::result_string(value, capture_bindings, BoundValue::Date)
                    }
                    "TIME" => {
                        let value = row
                            .try_get::<NaiveTime, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .to_string();
                        Self::result_string(value, capture_bindings, BoundValue::Time)
                    }
                    "TIMESTAMP" => {
                        let value = row
                            .try_get::<NaiveDateTime, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .to_string();
                        Self::result_string(value, capture_bindings, BoundValue::Timestamp)
                    }
                    "TIMESTAMPTZ" => {
                        let value = row
                            .try_get::<DateTime<Utc>, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .to_rfc3339();
                        Self::result_string(value, capture_bindings, BoundValue::TimestampTz)
                    }
                    "UUID" => {
                        let bytes = raw.as_bytes().map_err(|_| Self::row_decode_error())?;
                        if bytes.len() != 16 {
                            return Err(Self::row_decode_error());
                        }
                        let mut compact = String::with_capacity(32);
                        for byte in bytes {
                            write!(compact, "{byte:02x}").map_err(|_| Self::row_decode_error())?;
                        }
                        let value = normalize_uuid(&compact)?;
                        Self::result_string(value, capture_bindings, BoundValue::Uuid)
                    }
                    "INTERVAL" => {
                        let value = row
                            .try_get::<PgInterval, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        let value = format!(
                            "{} mons {} days {} microseconds",
                            value.months, value.days, value.microseconds
                        );
                        Self::result_string(value, capture_bindings, BoundValue::Interval)
                    }
                    "JSON" | "JSONB" => {
                        let value = row
                            .try_get::<SqlJson<Value>, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .0;
                        if capture_bindings {
                            (value.clone(), Some(BoundValue::Json(value)))
                        } else {
                            (value, None)
                        }
                    }
                    "BOOL[]" => text_array!(
                        index,
                        bool,
                        "boolean",
                        |value: &bool| json!(value),
                        |value: &bool| value.to_string()
                    ),
                    "INT2[]" => text_array!(
                        index,
                        i16,
                        "integer",
                        |value: &i16| json!(value),
                        |value: &i16| value.to_string()
                    ),
                    "INT4[]" => text_array!(
                        index,
                        i32,
                        "integer",
                        |value: &i32| json!(value),
                        |value: &i32| value.to_string()
                    ),
                    "INT8[]" => text_array!(
                        index,
                        i64,
                        "integer",
                        |value: &i64| Value::String(value.to_string()),
                        |value: &i64| value.to_string()
                    ),
                    "FLOAT4[]" => text_array!(
                        index,
                        f32,
                        "float",
                        |value: &f32| serde_json::Number::from_f64(f64::from(*value))
                            .map(Value::Number)
                            .unwrap_or_else(|| Value::String(value.to_string())),
                        |value: &f32| value.to_string()
                    ),
                    "FLOAT8[]" => text_array!(
                        index,
                        f64,
                        "float",
                        |value: &f64| serde_json::Number::from_f64(*value)
                            .map(Value::Number)
                            .unwrap_or_else(|| Value::String(value.to_string())),
                        |value: &f64| value.to_string()
                    ),
                    "TEXT[]" | "VARCHAR[]" | "BPCHAR[]" | "NAME[]" | "CHAR[]" => text_array!(
                        index,
                        String,
                        "text",
                        |value: &String| Value::String(value.clone()),
                        |value: &String| value.clone()
                    ),
                    "DATE[]" => text_array!(
                        index,
                        NaiveDate,
                        "date",
                        |value: &NaiveDate| Value::String(value.to_string()),
                        |value: &NaiveDate| value.to_string()
                    ),
                    "TIME[]" => text_array!(
                        index,
                        NaiveTime,
                        "time",
                        |value: &NaiveTime| Value::String(value.to_string()),
                        |value: &NaiveTime| value.to_string()
                    ),
                    "TIMESTAMP[]" => text_array!(
                        index,
                        NaiveDateTime,
                        "timestamp",
                        |value: &NaiveDateTime| Value::String(value.to_string()),
                        |value: &NaiveDateTime| value.to_string()
                    ),
                    "TIMESTAMPTZ[]" => text_array!(
                        index,
                        DateTime<Utc>,
                        "timestamp_tz",
                        |value: &DateTime<Utc>| Value::String(value.to_rfc3339()),
                        |value: &DateTime<Utc>| value.to_rfc3339()
                    ),
                    "INTERVAL[]" => text_array!(
                        index,
                        PgInterval,
                        "interval",
                        |value: &PgInterval| Value::String(format_interval(value)),
                        |value: &PgInterval| format_interval(value)
                    ),
                    "NUMERIC[]" => {
                        let raw_bytes = raw.as_bytes().map_err(|_| Self::row_decode_error())?;
                        let items = Self::pg_array_items(raw_bytes, 1700)?;
                        let values = items
                            .into_iter()
                            .map(|item| item.map(Self::format_numeric).transpose())
                            .collect::<Result<Vec<_>, _>>()?;
                        if capture_bindings {
                            let json_values = values
                                .iter()
                                .map(|value| {
                                    value.clone().map(Value::String).unwrap_or(Value::Null)
                                })
                                .collect();
                            (
                                Value::Array(json_values),
                                Some(BoundValue::Array {
                                    element_type: "decimal".into(),
                                    values,
                                }),
                            )
                        } else {
                            let json_values = values
                                .into_iter()
                                .map(|value| value.map(Value::String).unwrap_or(Value::Null))
                                .collect();
                            (Value::Array(json_values), None)
                        }
                    }
                    "UUID[]" => {
                        let raw_bytes = raw.as_bytes().map_err(|_| Self::row_decode_error())?;
                        let items = Self::pg_array_items(raw_bytes, 2950)?;
                        let values = items
                            .into_iter()
                            .map(|item| item.map(uuid_bytes).transpose())
                            .collect::<Result<Vec<_>, _>>()?;
                        if capture_bindings {
                            let json_values = values
                                .iter()
                                .map(|value| {
                                    value.clone().map(Value::String).unwrap_or(Value::Null)
                                })
                                .collect();
                            (
                                Value::Array(json_values),
                                Some(BoundValue::Array {
                                    element_type: "uuid".into(),
                                    values,
                                }),
                            )
                        } else {
                            let json_values = values
                                .into_iter()
                                .map(|value| value.map(Value::String).unwrap_or(Value::Null))
                                .collect();
                            (Value::Array(json_values), None)
                        }
                    }
                    "BYTEA[]" => {
                        let raw_bytes = raw.as_bytes().map_err(|_| Self::row_decode_error())?;
                        let items = Self::pg_array_items(raw_bytes, 17)?;
                        let mut values = capture_bindings.then(|| Vec::with_capacity(items.len()));
                        let mut json_values = Vec::with_capacity(items.len());
                        for item in items {
                            if let Some(bytes) = item {
                                if let Some(values) = values.as_mut() {
                                    values.push(Some(bytea_text(bytes)));
                                }
                                json_values.push(Value::String(BASE64_STANDARD.encode(bytes)));
                            } else {
                                if let Some(values) = values.as_mut() {
                                    values.push(None);
                                }
                                json_values.push(Value::Null);
                            }
                        }
                        (
                            Value::Array(json_values),
                            values.map(|values| BoundValue::Array {
                                element_type: "bytes".into(),
                                values,
                            }),
                        )
                    }
                    "JSON[]" | "JSONB[]" => {
                        let raw_bytes = raw.as_bytes().map_err(|_| Self::row_decode_error())?;
                        let oid = if column.type_info().name() == "JSON[]" {
                            114
                        } else {
                            3802
                        };
                        let items = Self::pg_array_items(raw_bytes, oid)?;
                        let mut json_values = Vec::with_capacity(items.len());
                        let mut bound_values = Vec::with_capacity(items.len());
                        for item in items {
                            let Some(item) = item else {
                                json_values.push(Value::Null);
                                bound_values.push(None);
                                continue;
                            };
                            let item = if oid == 3802 {
                                item.strip_prefix(&[1]).ok_or_else(Self::row_decode_error)?
                            } else {
                                item
                            };
                            let value = serde_json::from_slice::<Value>(item)
                                .map_err(|_| Self::row_decode_error())?;
                            if capture_bindings {
                                bound_values.push(Some(
                                    to_string(&value).map_err(|_| Self::row_decode_error())?,
                                ));
                            }
                            json_values.push(value);
                        }
                        (
                            Value::Array(json_values),
                            capture_bindings.then_some(BoundValue::Array {
                                element_type: "json".into(),
                                values: bound_values,
                            }),
                        )
                    }
                    type_name => return Err(Self::unmapped_column_error(type_name)),
                }
            };
            object.insert(name.to_owned(), value);
            if let Some(binding) = binding {
                bindings.insert(name.to_owned(), binding);
            }
        }
        Ok(SqlResultRow {
            json: Value::Object(object),
            bindings,
        })
    }

    fn row_decode_error() -> OperatorError {
        DataErrorClass::Unsupported.into_operator_error()
    }

    fn pg_array_items(
        bytes: &[u8],
        expected_element_oid: u32,
    ) -> Result<Vec<Option<&[u8]>>, OperatorError> {
        if bytes.len() > MAX_BYTES {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        fn read_i32(bytes: &[u8], offset: &mut usize) -> Result<i32, OperatorError> {
            let end = offset
                .checked_add(4)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(PostgresSqlProvider::row_decode_error)?;
            let value = i32::from_be_bytes(
                bytes[*offset..end]
                    .try_into()
                    .map_err(|_| PostgresSqlProvider::row_decode_error())?,
            );
            *offset = end;
            Ok(value)
        }

        let mut offset = 0usize;
        let dimensions = read_i32(bytes, &mut offset)?;
        let has_null = read_i32(bytes, &mut offset)?;
        let oid_end = offset
            .checked_add(4)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(Self::row_decode_error)?;
        let element_oid = u32::from_be_bytes(
            bytes[offset..oid_end]
                .try_into()
                .map_err(|_| Self::row_decode_error())?,
        );
        offset = oid_end;
        if !(0..=1).contains(&has_null) || element_oid != expected_element_oid {
            return Err(Self::row_decode_error());
        }
        if dimensions == 0 {
            return if offset == bytes.len() {
                Ok(Vec::new())
            } else {
                Err(Self::row_decode_error())
            };
        }
        if dimensions != 1 {
            return Err(Self::row_decode_error());
        }
        let count = read_i32(bytes, &mut offset)?;
        let _lower_bound = read_i32(bytes, &mut offset)?;
        if count < 0 || count as usize > 100_000 {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let mut values = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let length = read_i32(bytes, &mut offset)?;
            if length == -1 {
                values.push(None);
                continue;
            }
            let length = usize::try_from(length).map_err(|_| Self::row_decode_error())?;
            let end = offset
                .checked_add(length)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(Self::row_decode_error)?;
            values.push(Some(&bytes[offset..end]));
            offset = end;
        }
        if offset != bytes.len() {
            return Err(Self::row_decode_error());
        }
        Ok(values)
    }

    fn unmapped_column_error(column_type: &str) -> OperatorError {
        let mut error = DataErrorClass::Unsupported.into_operator_error();
        error
            .details
            .insert("column_type".into(), Value::String(column_type.to_owned()));
        error
    }

    fn format_numeric(bytes: &[u8]) -> Result<String, OperatorError> {
        if bytes.len() < 8 {
            return Err(Self::row_decode_error());
        }
        let count = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
        let weight = i16::from_be_bytes([bytes[2], bytes[3]]) as isize;
        let sign = u16::from_be_bytes([bytes[4], bytes[5]]);
        let scale = u16::from_be_bytes([bytes[6], bytes[7]]) as usize;
        if bytes.len() != 8 + count * 2 || scale > MAX_BYTES {
            return Err(Self::row_decode_error());
        }
        if sign == 0xC000 {
            return Ok("NaN".into());
        }
        if sign != 0 && sign != 0x4000 {
            return Err(Self::row_decode_error());
        }
        let digits = bytes[8..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| u16::from_be_bytes(*chunk) as usize)
            .collect::<Vec<_>>();
        if digits.iter().any(|digit| *digit >= 10_000) {
            return Err(Self::row_decode_error());
        }
        let mut output = String::with_capacity(scale.saturating_add(count.saturating_mul(4)) + 4);
        if sign == 0x4000 && digits.iter().any(|digit| *digit != 0) {
            output.push('-');
        }
        if weight < 0 {
            output.push('0');
        } else {
            for index in 0..=weight as usize {
                let digit = digits.get(index).copied().unwrap_or_default();
                if index == 0 {
                    write!(output, "{digit}").map_err(|_| Self::row_decode_error())?;
                } else {
                    write!(output, "{digit:04}").map_err(|_| Self::row_decode_error())?;
                }
            }
        }
        if scale > 0 {
            output.push('.');
            let groups = scale.div_ceil(4);
            let mut fraction = String::with_capacity(groups * 4);
            for index in 0..groups {
                let digit_index = (weight + 1 + index as isize).max(0) as usize;
                let digit = if weight + 1 + (index as isize) < 0 {
                    0
                } else {
                    digits.get(digit_index).copied().unwrap_or_default()
                };
                write!(fraction, "{digit:04}").map_err(|_| Self::row_decode_error())?;
            }
            output.push_str(&fraction[..scale]);
        }
        Ok(output)
    }
}

fn uuid_bytes(bytes: &[u8]) -> Result<String, OperatorError> {
    if bytes.len() != 16 {
        return Err(DataErrorClass::Unsupported.into_operator_error());
    }
    let mut compact = String::with_capacity(32);
    for byte in bytes {
        write!(compact, "{byte:02x}")
            .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
    }
    normalize_uuid(&compact)
}

fn bytea_text(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(2 + bytes.len().saturating_mul(2));
    output.push_str("\\x");
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

fn format_interval(value: &PgInterval) -> String {
    format!(
        "{} mons {} days {} microseconds",
        value.months, value.days, value.microseconds
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use super::{
        BoundValue, PostgresSqlProvider, SqlBinding, SqlParameterValue, SqlPostgresSettings,
        bytea_text, uuid_bytes,
    };
    use flektor_plugin_sdk::CapabilityInvocationContext;
    use serde_json::json;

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
    fn named_parameters_bind_only_outside_sql_literals_comments_and_identifiers() {
        // Arrange
        let parameters = vec![SqlParameterValue {
            name: "value".into(),
            value: BoundValue::Text("'; DROP TABLE orders; --".into()),
        }];

        // Act
        let (statement, indices) = PostgresSqlProvider::bind_statement(
            "SELECT ':value', \"quoted:name\", :value /* :value /* nested */ */ -- :value\n, $$:value$$",
            "named_colon",
            &parameters,
        )
        .expect("parameterized statement");

        // Assert
        assert!(statement.contains("SELECT ':value', \"quoted:name\", $1::text"));
        assert!(statement.contains("/* :value /* nested */ */ -- :value"));
        assert!(statement.contains("$$:value$$"));
        assert_eq!(indices, vec![0]);

        let (cast_statement, cast_indices) =
            PostgresSqlProvider::bind_statement("SELECT :value::text", "named_colon", &parameters)
                .expect("cast statement");

        assert_eq!(cast_statement, "SELECT $1::text");
        assert_eq!(cast_indices, vec![0]);
    }

    #[test]
    fn lexer_respects_postgres_escape_strings_and_dollar_quote_tags() {
        // Arrange
        let parameters = vec![SqlParameterValue {
            name: "value".into(),
            value: BoundValue::Text("bound".into()),
        }];

        // Act
        let (escaped_string, _) = PostgresSqlProvider::bind_statement(
            r#"SELECT E'escaped\':ignored', 'ordinary\', :value"#,
            "named_colon",
            &parameters,
        )
        .expect("escaped strings");
        let (dollar_quoted, _) = PostgresSqlProvider::bind_statement(
            "SELECT $body$:ignored$body$, :value",
            "named_colon",
            &parameters,
        )
        .expect("dollar quoted body");
        let invalid_dollar_tag = PostgresSqlProvider::dollar_quote_tag(b"$1$", 0);

        // Assert
        assert_eq!(
            escaped_string,
            r#"SELECT E'escaped\':ignored', 'ordinary\', $1::text"#
        );
        assert_eq!(dollar_quoted, "SELECT $body$:ignored$body$, $1::text");
        assert!(invalid_dollar_tag.is_none());
    }

    #[test]
    fn positional_parameters_preserve_order_and_reject_unused_values() {
        // Arrange
        let parameters = vec![
            SqlParameterValue {
                name: "first".into(),
                value: BoundValue::Integer(3),
            },
            SqlParameterValue {
                name: "second".into(),
                value: BoundValue::Boolean(true),
            },
        ];

        // Act
        let (statement, indices) =
            PostgresSqlProvider::bind_statement("SELECT ?, ?", "positional", &parameters)
                .expect("bind");
        let invalid = PostgresSqlProvider::bind_statement("SELECT ?", "positional", &parameters);

        // Assert
        assert_eq!(statement, "SELECT $1::bigint, $2::boolean");
        assert_eq!(indices, vec![0, 1]);
        assert!(invalid.is_err());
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
        let settings = SqlPostgresSettings::from_value(json!({"connectionProfiles": profiles}));

        // Assert
        assert!(settings.is_err());
    }

    #[test]
    fn statement_cache_defaults_off_and_rejects_capacity_above_bound() {
        // Arrange
        let defaults = SqlPostgresSettings::from_value(json!({
            "connectionProfiles": {"orders": {"dsn": "@secret.ORDERS_DATABASE_URL"}}
        }))
        .expect("secret-handle profile defaults");
        let oversized = SqlPostgresSettings::from_value(json!({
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

    #[test]
    fn operation_timeout_is_clamped_to_binding_deadline() {
        // Arrange
        let binding = SqlBinding {
            dsn: "@secret.ORDERS_DATABASE_URL".into(),
            statement_timeout_ms: 100,
            ..SqlBinding::default()
        };
        let context = CapabilityInvocationContext::default();

        // Act
        let lower = PostgresSqlProvider::invocation_deadline(&context, &binding, Some(30))
            .expect("lower operation timeout");
        let higher = PostgresSqlProvider::invocation_deadline(&context, &binding, Some(500))
            .expect("requested timeout is clamped to binding");

        // Assert
        let separation = higher.duration_since(lower);
        assert!(separation >= Duration::from_millis(50));
        assert!(separation < Duration::from_millis(250));
    }

    #[test]
    fn numeric_decoder_keeps_decimal_precision_and_scale() {
        // Arrange
        let bytes = [0, 2, 0, 0, 0, 0, 0, 4, 0, 12, 13, 72];

        // Act
        let decoded = PostgresSqlProvider::format_numeric(&bytes);

        // Assert
        assert_eq!(decoded.expect("numeric"), "12.3400");
    }

    #[test]
    fn postgres_array_decoder_preserves_nulls_and_checks_element_type() {
        // Arrange
        let bytes = [
            0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 23, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 42,
            255, 255, 255, 255,
        ];

        // Act
        let values = PostgresSqlProvider::pg_array_items(&bytes, 23).expect("int4 array");
        let wrong_type = PostgresSqlProvider::pg_array_items(&bytes, 25);

        // Assert
        assert_eq!(values, [Some(&[0, 0, 0, 42][..]), None]);
        assert!(wrong_type.is_err());
    }

    #[test]
    fn uuid_and_bytea_have_stable_array_binding_encodings() {
        // Arrange
        let uuid = [
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc,
            0xde, 0xf0,
        ];
        let bytes = [0x00, 0x7f, 0xff];

        // Act
        let uuid_text = uuid_bytes(&uuid).expect("uuid value");
        let bytea = bytea_text(&bytes);

        // Assert
        assert_eq!(uuid_text, "12345678-9abc-def0-1234-56789abcdef0");
        assert_eq!(bytea, "\\x007fff");
    }
}
