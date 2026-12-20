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
use sqlx::mysql::{
    MySql, MySqlArguments, MySqlConnectOptions, MySqlConnection, MySqlDatabaseError, MySqlPool,
    MySqlPoolOptions, MySqlRow, MySqlSslMode, types::MySqlTime,
};
use sqlx::pool::PoolConnection;
use sqlx::types::Json as SqlJson;
use sqlx::{
    Arguments, AssertSqlSafe, Column, Connection, Either, Error as SqlxError, Row, Transaction,
    TypeInfo, ValueRef, query, query_scalar, query_with,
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
pub struct SqlMysqlSettings {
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

impl SqlMysqlSettings {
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
    cancel_options: MySqlConnectOptions,
    effect_key: &'a str,
    discard_on_cancel: Arc<AtomicBool>,
    commit_pending: Arc<AtomicBool>,
}

struct MySqlPoolRegistry {
    pools: Mutex<BTreeMap<PoolKey, MySqlPool>>,
}

impl MySqlPoolRegistry {
    fn new() -> Self {
        Self {
            pools: Mutex::new(BTreeMap::new()),
        }
    }

    async fn get_or_create(
        &self,
        key: PoolKey,
        options: MySqlConnectOptions,
        binding: &SqlBinding,
    ) -> MySqlPool {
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
        let pool = MySqlPoolOptions::new()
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

pub struct MySqlProvider {
    settings: SqlMysqlSettings,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Arc<dyn EgressAuthorizer>,
    artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    pool_manager: Arc<SqlPoolManager>,
    pools: MySqlPoolRegistry,
}

impl MySqlProvider {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        Ok(Self {
            settings: SqlMysqlSettings::from_value(settings)?,
            secrets,
            egress,
            artifacts,
            pool_manager: SqlPoolManager::new(),
            pools: MySqlPoolRegistry::new(),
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
        if !matches!(&config.driver_profile, Some(SqlDriver::Mysql)) {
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
        let options = MySqlConnectOptions::from_str(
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
        connection: &mut PoolConnection<MySql>,
        config: &DatabaseConfig,
        cancel_options: MySqlConnectOptions,
        discard_on_cancel: Arc<AtomicBool>,
    ) -> Result<Value, OperatorError> {
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<u64, SqlxError> = query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        Self::set_transaction(connection, config, true).await?;
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
        let parameters = self.parameters(&config.params).await?;
        let (statement, binding_indices) =
            Self::bind_statement(&config.statement, &config.placeholder_style, &parameters)?;
        let mut arguments = Self::bind_values(&parameters, &binding_indices)?;
        let query =
            query_with::<MySql, MySqlArguments>(AssertSqlSafe(statement), take(&mut arguments));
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
        connection: &mut PoolConnection<MySql>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<u64, SqlxError> = query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        Self::set_transaction(connection, config, false).await?;
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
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
                query_with::<MySql, MySqlArguments>(AssertSqlSafe(statement), arguments);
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
        connection: &mut PoolConnection<MySql>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<u64, SqlxError> = query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        Self::set_transaction(connection, config, config.transaction.read_only).await?;
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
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
                    query_with::<MySql, MySqlArguments>(AssertSqlSafe(statement), arguments);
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
        connection: &mut PoolConnection<MySql>,
        config: &DatabaseConfig,
        execution: WriteExecutionContext<'_>,
    ) -> Result<Value, OperatorError> {
        let WriteExecutionContext {
            cancel_options,
            effect_key,
            discard_on_cancel,
            commit_pending,
        } = execution;
        discard_on_cancel.store(true, Ordering::Release);
        let backend_pid_result: Result<u64, SqlxError> = query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut **connection)
            .await;
        discard_on_cancel.store(false, Ordering::Release);
        let backend_pid = backend_pid_result.map_err(Self::map_sqlx_error)?;
        let mut cancellation =
            CancelOnDrop::new(backend_pid, cancel_options, Arc::clone(&discard_on_cancel));
        Self::set_transaction(connection, config, false).await?;
        let mut transaction = connection.begin().await.map_err(Self::map_sqlx_error)?;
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
                        query_with::<MySql, MySqlArguments>(AssertSqlSafe(statement), arguments)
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
                SqlValue::Bytes { value } => {
                    Some(BASE64_STANDARD.encode(&self.prepare_bytes(value).await?))
                }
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
impl CapabilityInvoker for MySqlProvider {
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

struct SqlResultRow {
    json: Value,
    bindings: BTreeMap<String, BoundValue>,
}

enum SqlLexState {
    Normal,
    Single { backslash_escapes: bool },
    Double,
    Backtick,
    LineComment,
    BlockComment(usize),
}

impl MySqlProvider {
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
                        state = SqlLexState::Single {
                            backslash_escapes: true,
                        };
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'"' {
                        state = SqlLexState::Double;
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'`' {
                        state = SqlLexState::Backtick;
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'#' || bytes[position..].starts_with(b"--") {
                        state = SqlLexState::LineComment;
                        position += if bytes[position] == b'#' { 1 } else { 2 };
                        continue;
                    }
                    if bytes[position..].starts_with(b"/*") {
                        state = SqlLexState::BlockComment(1);
                        position += 2;
                        continue;
                    }
                    let placeholder = if style == "positional" && bytes[position] == b'?' {
                        let index = positional;
                        positional += 1;
                        Some((index, position + 1))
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
                        Some((index, end))
                    } else if style.is_empty()
                        && (bytes[position] == b'?' || bytes[position] == b':')
                    {
                        return Err(DataErrorClass::Unsupported.into_operator_error());
                    } else {
                        None
                    };
                    if let Some((parameter_index, end)) = placeholder {
                        let parameter = parameters
                            .get(parameter_index)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        output.push_str(&statement[copy_from..position]);
                        used.insert(parameter_index, ());
                        if matches!(parameter.value, BoundValue::Null) {
                            output.push_str("NULL");
                        } else {
                            bind_indexes.push(parameter_index);
                            output.push('?');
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
                    } else if bytes[position] == b'\\' {
                        position = (position + 2).min(bytes.len());
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::Backtick => {
                    if bytes[position] == b'`' {
                        if bytes.get(position + 1) == Some(&b'`') {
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

    fn is_name_start(byte: u8) -> bool {
        byte.is_ascii_alphabetic() || byte == b'_'
    }

    fn is_name_continue(byte: u8) -> bool {
        byte.is_ascii_alphanumeric() || byte == b'_'
    }

    fn bind_values(
        parameters: &[SqlParameterValue],
        indices: &[usize],
    ) -> Result<MySqlArguments, OperatorError> {
        let mut arguments = MySqlArguments::default();
        for index in indices {
            let parameter = parameters
                .get(*index)
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            let result = match &parameter.value {
                BoundValue::Null => arguments.add(Option::<String>::None),
                BoundValue::Boolean(value) => arguments.add(*value),
                BoundValue::Integer(value) => arguments.add(*value),
                BoundValue::Float(value)
                | BoundValue::Decimal(value)
                | BoundValue::Text(value)
                | BoundValue::Date(value)
                | BoundValue::Timestamp(value)
                | BoundValue::Uuid(value)
                | BoundValue::Time(value)
                | BoundValue::TimestampTz(value)
                | BoundValue::Interval(value) => arguments.add(value.clone()),
                BoundValue::Array {
                    element_type,
                    values,
                } => {
                    let values = values
                        .iter()
                        .map(|value| {
                            let Some(value) = value else {
                                return Value::Null;
                            };
                            match element_type.as_str() {
                                "boolean" => value.parse().map(Value::Bool).unwrap_or(Value::Null),
                                "integer" => value
                                    .parse::<i64>()
                                    .map(Value::from)
                                    .unwrap_or(Value::String(value.clone())),
                                "float" => value
                                    .parse::<f64>()
                                    .ok()
                                    .and_then(serde_json::Number::from_f64)
                                    .map(Value::Number)
                                    .unwrap_or(Value::String(value.clone())),
                                "json" => serde_json::from_str(value)
                                    .unwrap_or(Value::String(value.clone())),
                                "decimal" => Value::String(value.clone()),
                                _ => Value::String(value.clone()),
                            }
                        })
                        .collect::<Vec<_>>();
                    arguments.add(SqlJson(Value::Array(values)))
                }
                BoundValue::Bytes(value) => arguments.add(value.clone()),
                BoundValue::Json(value) => arguments.add(SqlJson(value.clone())),
            };
            result.map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        }
        Ok(arguments)
    }

    async fn set_transaction(
        connection: &mut MySqlConnection,
        config: &DatabaseConfig,
        read_only: bool,
    ) -> Result<(), OperatorError> {
        let isolation = match config.transaction.isolation.as_deref() {
            Some("read_committed") => "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            Some("repeatable_read") => "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            Some("serializable") => "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            _ => "",
        };
        if !isolation.is_empty() {
            query(isolation)
                .execute(&mut *connection)
                .await
                .map_err(Self::map_sqlx_error)?;
        }
        if read_only {
            query("SET TRANSACTION READ ONLY")
                .execute(&mut *connection)
                .await
                .map_err(Self::map_sqlx_error)?;
        }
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
        options: MySqlConnectOptions,
        authorizer: &dyn EgressAuthorizer,
        statement_cache_capacity: usize,
    ) -> Result<(MySqlConnectOptions, IpAddr), OperatorError> {
        if options.get_socket().is_some()
            || !matches!(options.get_ssl_mode(), MySqlSslMode::VerifyIdentity)
        {
            return Err(DataErrorClass::Credential.into_operator_error());
        }
        let host = options.get_host().to_owned();
        let port = options.get_port();
        let ip_address = IpAddr::from_str(host.trim_matches(['[', ']'])).ok();
        let url_host = match ip_address {
            Some(IpAddr::V6(_)) => format!("[{host}]"),
            _ => host.clone(),
        };
        let url = Url::parse(&format!("mysql://{url_host}:{port}/"))
            .map_err(|_| Self::egress_pin_missing())?;
        let authorized = authorizer
            .authorize(EgressRequest::new(url, "CONNECT"))
            .await
            .map_err(|_| Self::egress_denied())?;
        let address = ip_address
            .or_else(|| authorized.addresses().first().copied())
            .ok_or_else(Self::egress_pin_missing)?;
        let pinned_host = address.to_string();
        Ok((
            options
                .host(&pinned_host)
                .tls_sni_servername(&host)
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
            SqlxError::Database(error) => match error
                .try_downcast_ref::<MySqlDatabaseError>()
                .map(MySqlDatabaseError::number)
            {
                Some(1062 | 1205 | 1213) => DataErrorClass::Conflict,
                Some(1317 | 3024) => DataErrorClass::Timeout,
                Some(1044 | 1045 | 1698) => DataErrorClass::Credential,
                Some(1264 | 1292 | 1366 | 1406) => DataErrorClass::Unsupported,
                _ => DataErrorClass::Transient,
            },
            _ => DataErrorClass::Transient,
        };
        let message = match class {
            DataErrorClass::LimitExceeded => "SQL connection pool limit was exceeded",
            DataErrorClass::Conflict => "SQL transaction conflicted with another write",
            DataErrorClass::Timeout => "SQL statement exceeded its deadline",
            DataErrorClass::Credential => "SQL credentials or server identity were rejected",
            _ => "MySQL operation failed",
        };
        OperatorError::new(class.code(), message).with_kind(class.error_kind())
    }

    async fn verify_ledger(transaction: &mut Transaction<'_, MySql>) -> Result<(), OperatorError> {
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
        transaction: &mut Transaction<'_, MySql>,
        key: &str,
    ) -> Result<Option<Value>, OperatorError> {
        let inserted = query(
            "INSERT IGNORE INTO flektor_sql_effects(effect_key, result) VALUES (?, JSON_ARRAY())",
        )
        .bind(key)
        .execute(&mut **transaction)
        .await
        .map_err(Self::map_sqlx_error)?;
        if inserted.rows_affected() == 1 {
            return Ok(None);
        }
        let stored: Option<SqlJson<Value>> =
            query_scalar("SELECT result FROM flektor_sql_effects WHERE effect_key = ?")
                .bind(key)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(Self::map_sqlx_error)?;
        Ok(stored.map(|stored| stored.0))
    }

    async fn store_ledger_result(
        transaction: &mut Transaction<'_, MySql>,
        key: &str,
        result: &Value,
    ) -> Result<(), OperatorError> {
        let serialized =
            to_string(result).map_err(|_| DataErrorClass::Internal.into_operator_error())?;
        query("UPDATE flektor_sql_effects SET result = CAST(? AS JSON) WHERE effect_key = ?")
            .bind(serialized)
            .bind(key)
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
    connection_id: u64,
    options: MySqlConnectOptions,
    discard_on_cancel: Arc<AtomicBool>,
    armed: bool,
}

impl CancelOnDrop {
    fn new(
        connection_id: u64,
        options: MySqlConnectOptions,
        discard_on_cancel: Arc<AtomicBool>,
    ) -> Self {
        Self {
            connection_id,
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
        Self::kill(self.connection_id, &self.options).await;
    }

    async fn kill(connection_id: u64, options: &MySqlConnectOptions) {
        if let Ok(mut connection) = MySqlConnection::connect_with(options).await {
            let _ = query(AssertSqlSafe(format!("KILL QUERY {connection_id}")))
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
        let connection_id = self.connection_id;
        let options = self.options.clone();
        self.discard_on_cancel.store(true, Ordering::Release);
        spawn(async move { Self::kill(connection_id, &options).await });
    }
}

struct PoolConnectionLease {
    inner: PoolConnection<MySql>,
    discard_on_drop: Arc<AtomicBool>,
}

impl PoolConnectionLease {
    fn new(inner: PoolConnection<MySql>, discard_on_drop: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            discard_on_drop,
        }
    }
}

impl Deref for PoolConnectionLease {
    type Target = PoolConnection<MySql>;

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

impl MySqlProvider {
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

    fn row_json(row: &MySqlRow, capture_bindings: bool) -> Result<SqlResultRow, OperatorError> {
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
                    "BOOLEAN" => {
                        let value = row
                            .try_get::<bool, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Boolean(value)),
                        )
                    }
                    "TINYINT" => {
                        let value = row
                            .try_get::<i8, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "TINYINT UNSIGNED" => {
                        let value = row
                            .try_get::<u8, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "SMALLINT" => {
                        let value = row
                            .try_get::<i16, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "SMALLINT UNSIGNED" => {
                        let value = row
                            .try_get::<u16, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "MEDIUMINT" | "INT" => {
                        let value = row
                            .try_get::<i32, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "MEDIUMINT UNSIGNED" | "INT UNSIGNED" => {
                        let value = row
                            .try_get::<u32, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "BIGINT" => {
                        let value = row
                            .try_get::<i64, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        Self::result_string(
                            value.to_string(),
                            capture_bindings,
                            BoundValue::Decimal,
                        )
                    }
                    "BIGINT UNSIGNED" => {
                        let value = row
                            .try_get::<u64, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        Self::result_string(
                            value.to_string(),
                            capture_bindings,
                            BoundValue::Decimal,
                        )
                    }
                    "FLOAT" => {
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
                    "DOUBLE" => {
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
                    "DECIMAL" => {
                        let value = row
                            .try_get_unchecked::<String, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        Self::result_string(value, capture_bindings, BoundValue::Decimal)
                    }
                    "CHAR" | "VARCHAR" | "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT"
                    | "ENUM" | "SET" => {
                        let value = row
                            .try_get::<String, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        Self::result_string(value, capture_bindings, BoundValue::Text)
                    }
                    "BINARY" | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB" => {
                        let value = row
                            .try_get::<Vec<u8>, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        (
                            Value::String(BASE64_STANDARD.encode(&value)),
                            capture_bindings.then_some(BoundValue::Bytes(value)),
                        )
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
                            .try_get::<MySqlTime, _>(index)
                            .map_err(|_| Self::row_decode_error())?;
                        let text = value.to_string();
                        if value.is_valid_time_of_day() {
                            Self::result_string(text, capture_bindings, BoundValue::Time)
                        } else {
                            Self::result_string(text, capture_bindings, BoundValue::Interval)
                        }
                    }
                    "DATETIME" => {
                        let value = row
                            .try_get::<NaiveDateTime, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .to_string();
                        Self::result_string(value, capture_bindings, BoundValue::Timestamp)
                    }
                    "TIMESTAMP" => {
                        let value = row
                            .try_get::<DateTime<Utc>, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .to_rfc3339();
                        Self::result_string(value, capture_bindings, BoundValue::TimestampTz)
                    }
                    "JSON" => {
                        let value = row
                            .try_get::<SqlJson<Value>, _>(index)
                            .map_err(|_| Self::row_decode_error())?
                            .0;
                        if capture_bindings {
                            let binding = match &value {
                                Value::Array(items) => BoundValue::Array {
                                    element_type: "json".into(),
                                    values: items.iter().map(|item| to_string(item).ok()).collect(),
                                },
                                _ => BoundValue::Json(value.clone()),
                            };
                            (value, Some(binding))
                        } else {
                            (value, None)
                        }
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

    fn unmapped_column_error(column_type: &str) -> OperatorError {
        let mut error = DataErrorClass::Unsupported.into_operator_error();
        error
            .details
            .insert("column_type".into(), Value::String(column_type.to_owned()));
        error
    }
}
