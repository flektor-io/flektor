//! PostgreSQL-backed SQL loading and finite logical replication windows.
//!
//! The provider owns independent source and destination pools. Connection
//! profiles contain secret handles only, and each pool is keyed by the
//! egress-authorized destination address used to create it.

use sqlx::postgres::PgRow as PostgresPgRow;
use std::collections::BTreeMap;
use std::future::Future;
use std::mem::take;
use std::net::IpAddr;
use std::str::FromStr;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::Instant as TimeInstant;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::ports::{
    ARTIFACT_SCHEMA_VERSION, ArtifactManifest, ArtifactPartition, ArtifactProducer, ArtifactRef,
    ArtifactRetention, ArtifactScope, ArtifactStorePort, ArtifactWriteMetadata, CoreError,
    EgressAuthorizer, EgressRequest, NodeContext, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT,
};
use flektor_contracts::telemetry::metrics::names;
use flektor_host::host_support::data_plane::{
    BatchIdentity, CdcLoadMetadata, CdcWindowCapabilityRequest, CdcWindowResult, DataPlaneCdcPort,
    DataPlaneSecretPort, EmptyWindowOutcome, EmptyWindowPolicy, RetentionPolicy, SourcePosition,
    SourceSnapshot,
};
use flektor_host::host_support::ports::{
    DATA_PLANE_ERRORS, LoadReceipt, LoadStatus, SqlDataPlanePort, SqlLoadRequest, SqlQueryRequest,
};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgArguments, PgConnectOptions, PgPool, PgPoolOptions, PgSslMode, Postgres};
use sqlx::types::Json as SqlJson;
use sqlx::{Arguments, AssertSqlSafe, ConnectOptions, Row, query, query_scalar, query_scalar_with};
use tokio::sync::Mutex;
use tokio::time::timeout_at;
use url::Url;
use zeroize::Zeroizing;

const MAX_PROFILES: usize = 128;
const MAX_POOL_CONNECTIONS: u32 = 16;
const MAX_SQL_ROWS: u64 = 100_000;
const MAX_SQL_BYTES: u64 = 16_777_216;
const ARTIFACT_PART_BYTES: usize = 64 * 1024;
const MAX_ARTIFACT_PARTS: u32 = 10_000;
const MAX_PUBLICATION_TABLES: usize = 2_048;
const STAGING_RETENTION_DAYS: i64 = 1;
const POSTGRES_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

type RecoverySlotState = (Option<String>, Option<String>, String, Option<i32>);

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PostgresDataPlaneSettings {
    pub connection_profiles: BTreeMap<String, PostgresConnectionProfile>,
    #[serde(default)]
    pub cdc_profiles: BTreeMap<String, PostgresCdcProfile>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PostgresConnectionProfile {
    pub dsn_secret_handle: String,
    pub max_connections: u32,
    pub acquire_timeout_ms: u64,
    pub statement_timeout_ms: u64,
}

impl Default for PostgresConnectionProfile {
    fn default() -> Self {
        Self {
            dsn_secret_handle: String::new(),
            max_connections: 8,
            acquire_timeout_ms: 5_000,
            statement_timeout_ms: 30_000,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PostgresCdcProfile {
    pub slot_name: String,
    pub publication_name: String,
    pub destination_profile: String,
    pub destination_table: String,
    pub snapshot_query: Option<String>,
    pub max_changes: u64,
    pub max_window_ms: u64,
    pub max_lag_seconds: u64,
    pub lag_policy: LagPolicy,
}

impl Default for PostgresCdcProfile {
    fn default() -> Self {
        Self {
            slot_name: String::new(),
            publication_name: String::new(),
            destination_profile: String::new(),
            destination_table: String::new(),
            snapshot_query: None,
            max_changes: 10_000,
            max_window_ms: 30_000,
            max_lag_seconds: 300,
            lag_policy: LagPolicy::Warn,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LagPolicy {
    #[default]
    Warn,
    Fail,
}

impl LagPolicy {
    fn exceeded(self, lag_ms: u64, max_lag_seconds: u64) -> bool {
        self == Self::Fail && lag_ms > max_lag_seconds.saturating_mul(1_000)
    }
}

impl PostgresDataPlaneSettings {
    fn valid_profile_name(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    }

    fn valid_secret_handle(value: &str) -> bool {
        value.starts_with("@secret.") && value.len() > "@secret.".len() && value.len() <= 512
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.connection_profiles.is_empty()
            || self.connection_profiles.len() > MAX_PROFILES
            || self.cdc_profiles.len() > MAX_PROFILES
        {
            return Err(DATA_PLANE_ERRORS.classified(
                "BATCH_LIMIT_EXCEEDED",
                "PostgreSQL data-plane profile count is outside its supported limit",
                false,
                true,
            ));
        }
        for (name, profile) in &self.connection_profiles {
            if !Self::valid_profile_name(name)
                || !Self::valid_secret_handle(&profile.dsn_secret_handle)
                || profile.max_connections == 0
                || profile.max_connections > MAX_POOL_CONNECTIONS
                || profile.acquire_timeout_ms == 0
                || profile.acquire_timeout_ms > 300_000
                || profile.statement_timeout_ms == 0
                || profile.statement_timeout_ms > 300_000
            {
                return Err(DATA_PLANE_ERRORS.classified(
                    "DATA_UNSUPPORTED",
                    "PostgreSQL data-plane profile is invalid",
                    false,
                    true,
                ));
            }
        }
        for (name, profile) in &self.cdc_profiles {
            if !Self::valid_profile_name(name)
                || !self.connection_profiles.contains_key(name)
                || !self
                    .connection_profiles
                    .contains_key(&profile.destination_profile)
                || PostgresIdentifier::parse(&profile.slot_name).is_err()
                || PostgresIdentifier::parse(&profile.publication_name).is_err()
                || PostgresIdentifier::parse(&profile.destination_table).is_err()
                || profile.max_changes == 0
                || profile.max_changes > MAX_SQL_ROWS
                || profile.max_window_ms == 0
                || profile.max_window_ms > 300_000
                || profile.max_lag_seconds == 0
                || profile.max_lag_seconds > 86_400
            {
                return Err(DATA_PLANE_ERRORS.classified(
                    "DATA_UNSUPPORTED",
                    "PostgreSQL CDC profile is invalid",
                    false,
                    true,
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PostgresIdentifier(String);

impl PostgresIdentifier {
    fn parse(value: &str) -> Result<Self, CoreError> {
        let mut components = value.split('.');
        let first = components.next().unwrap_or_default();
        let second = components.next();
        let valid = components.next().is_none()
            && !first.is_empty()
            && first.len() <= 63
            && first.bytes().enumerate().all(|(index, byte)| {
                byte.is_ascii_alphanumeric()
                    || (matches!(byte, b'_' | b'$') && index > 0)
                    || (byte == b'_' && index == 0)
            })
            && second.is_none_or(|component| {
                !component.is_empty()
                    && component.len() <= 63
                    && component.bytes().enumerate().all(|(index, byte)| {
                        byte.is_ascii_alphanumeric()
                            || (matches!(byte, b'_' | b'$') && index > 0)
                            || (byte == b'_' && index == 0)
                    })
            });
        if !valid {
            return Err(PostgresSqlDataPlane::unsupported(
                "PostgreSQL identifier path is invalid",
            ));
        }
        Ok(Self(value.into()))
    }

    fn quoted(&self) -> String {
        if let Some((schema, table)) = self.0.split_once('.') {
            format!("\"{schema}\".\"{table}\"")
        } else {
            format!("\"{}\"", self.0)
        }
    }

    fn quote_component(value: &str) -> String {
        format!("\"{}\"", value.replace('"', "\"\""))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PoolKey {
    role: PoolRole,
    profile: String,
    secret_digest: String,
    address: IpAddr,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PoolRole {
    Source,
    Destination,
}

pub struct PostgresSqlDataPlane {
    settings: PostgresDataPlaneSettings,
    secrets: Arc<dyn DataPlaneSecretPort>,
    egress: Arc<dyn EgressAuthorizer>,
    artifacts: Arc<dyn ArtifactStorePort>,
    pools: Mutex<BTreeMap<PoolKey, PgPool>>,
}

impl PostgresSqlDataPlane {
    pub fn new(
        settings: PostgresDataPlaneSettings,
        secrets: Arc<dyn DataPlaneSecretPort>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Arc<dyn ArtifactStorePort>,
    ) -> Result<Self, CoreError> {
        settings.validate()?;
        Ok(Self {
            settings,
            secrets,
            egress,
            artifacts,
            pools: Mutex::new(BTreeMap::new()),
        })
    }

    pub async fn shutdown(&self) {
        let pools = {
            let mut pools = self.pools.lock().await;
            take(&mut *pools).into_values().collect::<Vec<_>>()
        };
        for pool in pools {
            pool.close().await;
        }
    }

    async fn pool(
        &self,
        context: &NodeContext,
        profile_name: &str,
        role: PoolRole,
    ) -> Result<PgPool, CoreError> {
        if context.cancellation.is_cancelled() {
            return Err(PostgresSqlDataPlane::cancelled());
        }
        let profile = self
            .settings
            .connection_profiles
            .get(profile_name)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?;
        let dsn = Zeroizing::new(
            self.secrets
                .resolve(&profile.dsn_secret_handle)
                .map_err(|_| PostgresSqlDataPlane::credential_error())?,
        );
        if dsn.is_empty() || dsn.len() > 16_384 {
            return Err(PostgresSqlDataPlane::credential_error());
        }
        let secret_digest = hex::encode(Sha256::digest(&dsn));
        let connection_string =
            StrFromUtf8(&dsn).map_err(|_| PostgresSqlDataPlane::credential_error())?;
        let mut options = PgConnectOptions::from_str(connection_string)
            .map_err(|_| PostgresSqlDataPlane::credential_error())?;
        options = options.disable_statement_logging();
        if options.get_socket().is_some()
            || !matches!(options.get_ssl_mode(), PgSslMode::VerifyFull)
        {
            return Err(PostgresSqlDataPlane::egress_error());
        }
        let host = options.get_host();
        let port = options.get_port();
        let address = IpAddr::from_str(host.trim_matches(['[', ']'])).ok();
        let host_for_url = match address {
            Some(IpAddr::V6(_)) => format!("[{host}]"),
            _ => host.to_owned(),
        };
        let url = Url::parse(&format!("postgres://{host_for_url}:{port}/"))
            .map_err(|_| PostgresSqlDataPlane::egress_error())?;
        let authorizer = self
            .egress
            .snapshot_for_invocation()
            .unwrap_or_else(|| Arc::clone(&self.egress));
        let authorized = authorizer
            .authorize(EgressRequest::new(url, "CONNECT"))
            .await
            .map_err(|_| PostgresSqlDataPlane::egress_error())?;
        let pinned_address = address
            .or_else(|| authorized.addresses().first().copied())
            .ok_or_else(PostgresSqlDataPlane::egress_error)?;
        let key = PoolKey {
            role,
            profile: profile_name.to_owned(),
            secret_digest,
            address: pinned_address,
        };
        if let Some(pool) = self.pools.lock().await.get(&key).cloned() {
            return Ok(pool);
        }
        let options = options.host(&pinned_address.to_string());
        let pool = PgPoolOptions::new()
            .max_connections(profile.max_connections)
            .acquire_timeout(Duration::from_millis(profile.acquire_timeout_ms))
            .connect_lazy_with(options);
        let mut pools = self.pools.lock().await;
        Ok(pools.entry(key).or_insert_with(|| pool.clone()).clone())
    }

    fn deadline(&self, context: &NodeContext, timeout_ms: u64) -> Instant {
        let requested = Instant::now() + Duration::from_millis(timeout_ms.max(1));
        context
            .execution
            .deadline_at
            .and_then(|deadline| {
                let remaining = deadline.signed_duration_since(Utc::now()).to_std().ok()?;
                Some(requested.min(Instant::now() + remaining))
            })
            .unwrap_or(requested)
    }

    async fn run_with_context<T>(
        &self,
        context: &NodeContext,
        timeout: Duration,
        operation: impl Future<Output = Result<T, CoreError>>,
    ) -> Result<T, CoreError> {
        let deadline = self.deadline(context, timeout.as_millis() as u64);
        tokio::select! {
            _ = context.cancellation.cancelled() => Err(PostgresSqlDataPlane::cancelled()),
            result = timeout_at(TimeInstant::from_std(deadline), operation) => {
                result.map_err(|_| PostgresSqlDataPlane::timeout_error())?
            }
        }
    }

    async fn fetch_rows(
        &self,
        context: &NodeContext,
        request: &SqlQueryRequest,
    ) -> Result<Vec<Value>, CoreError> {
        request.validate()?;
        let profile = self
            .settings
            .connection_profiles
            .get(&request.resource)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?;
        let pool = self
            .pool(context, &request.resource, PoolRole::Source)
            .await?;
        let limit = request.max_rows.saturating_add(1);
        let query_text = request.query.trim().trim_end_matches(';').trim();
        let statement = format!(
            "SELECT to_jsonb(flektor_data_plane_row) FROM ({query_text}) AS flektor_data_plane_row LIMIT {limit}"
        );
        let mut arguments = PgArguments::default();
        for value in &request.parameters {
            arguments
                .add(SqlJson(value.clone()))
                .map_err(|_| PostgresSqlDataPlane::unsupported("SQL parameter encoding failed"))?;
        }
        let timeout = Duration::from_millis(request.timeout_ms.min(profile.statement_timeout_ms));
        let deadline = self.deadline(context, timeout.as_millis() as u64);
        let operation = async {
            let mut transaction = pool
                .begin()
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            query("SET TRANSACTION READ ONLY")
                .execute(&mut *transaction)
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            query_scalar::<Postgres, String>("SELECT set_config('statement_timeout', $1, true)")
                .bind(format!("{}ms", timeout.as_millis()))
                .fetch_one(&mut *transaction)
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            let mut stream = query_scalar_with::<Postgres, SqlJson<Value>, _>(
                AssertSqlSafe(statement.as_str()),
                arguments,
            )
            .fetch(&mut *transaction);
            let mut rows = Vec::new();
            let mut byte_size = 2u64;
            while let Some(row) = stream
                .try_next()
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?
            {
                if rows.len() as u64 == request.max_rows {
                    return Err(PostgresSqlDataPlane::limit_error(
                        "SQL query exceeded its row limit",
                    ));
                }
                let row_size = serde_json::to_vec(&row)
                    .map_err(|_| PostgresSqlDataPlane::unsupported("SQL result encoding failed"))?
                    .len() as u64;
                byte_size = byte_size
                    .checked_add(row_size + u64::from(!rows.is_empty()))
                    .ok_or_else(|| {
                        PostgresSqlDataPlane::limit_error("SQL result size overflowed")
                    })?;
                if byte_size > request.max_bytes {
                    return Err(PostgresSqlDataPlane::limit_error(
                        "SQL query exceeded its byte limit",
                    ));
                }
                rows.push(row.0);
            }
            drop(stream);
            transaction
                .commit()
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            Ok(rows)
        };
        tokio::select! {
            _ = context.cancellation.cancelled() => Err(PostgresSqlDataPlane::cancelled()),
            result = timeout_at(TimeInstant::from_std(deadline), operation) => {
                result.map_err(|_| PostgresSqlDataPlane::timeout_error())?
            }
        }
    }

    async fn write_rows_artifact(
        &self,
        context: &NodeContext,
        metadata: ArtifactWriteMetadata,
        rows: &[Value],
    ) -> Result<ArtifactRef, CoreError> {
        metadata.validate()?;
        if metadata.format != SNAPSHOT_JSON_FORMAT
            || metadata.content_type != SNAPSHOT_JSON_CONTENT_TYPE
        {
            return Err(PostgresSqlDataPlane::unsupported(
                "PostgreSQL data-plane artifacts require snapshot_json",
            ));
        }
        let bytes = serde_json::to_vec(rows)
            .map_err(|_| PostgresSqlDataPlane::unsupported("snapshot artifact encoding failed"))?;
        if bytes.is_empty()
            || bytes.len() as u64 > metadata.max_bytes
            || bytes.len() as u64 > MAX_SQL_BYTES
        {
            return Err(PostgresSqlDataPlane::limit_error(
                "snapshot artifact exceeded its configured byte limit",
            ));
        }
        let handle = self
            .artifacts
            .begin_write(context, metadata.clone())
            .await?;
        let write_result = async {
            for (ordinal, chunk) in (0u32..).zip(bytes.chunks(ARTIFACT_PART_BYTES)) {
                if ordinal >= metadata.max_parts || ordinal >= MAX_ARTIFACT_PARTS {
                    return Err(PostgresSqlDataPlane::limit_error(
                        "snapshot artifact exceeded its part limit",
                    ));
                }
                self.artifacts
                    .write_part(context, &handle, chunk.to_vec())
                    .await?;
            }
            let manifest = ArtifactManifest {
                schema_version: ARTIFACT_SCHEMA_VERSION,
                content_type: metadata.content_type,
                format: metadata.format.clone(),
                schema_fingerprint: metadata.schema_fingerprint,
                partitions: vec![ArtifactPartition {
                    digest: format!("sha256:{}", hex::encode(Sha256::digest(&bytes))),
                    byte_size: bytes.len() as u64,
                    format: metadata.format,
                    statistics: BTreeMap::from([
                        ("rowCount".into(), rows.len().to_string()),
                        ("encoding".into(), "json-array".into()),
                    ]),
                }],
            };
            self.artifacts
                .finish_write(context, &handle, manifest)
                .await
        }
        .await;
        if write_result.is_err() {
            let _ = self.artifacts.cancel_write(context, &handle).await;
        }
        write_result
    }

    async fn read_snapshot_rows(
        &self,
        context: &NodeContext,
        artifact: &ArtifactRef,
        expected_schema: &str,
    ) -> Result<(Vec<Value>, String), CoreError> {
        artifact.validate()?;
        if artifact.format != SNAPSHOT_JSON_FORMAT
            || artifact.content_type != SNAPSHOT_JSON_CONTENT_TYPE
            || artifact.schema_fingerprint != expected_schema
            || artifact.byte_size > MAX_SQL_BYTES
        {
            return Err(PostgresSqlDataPlane::unsupported(
                "SQL load requires a bounded snapshot_json artifact with the expected schema",
            ));
        }
        let digest = self.artifacts.content_digest(context, artifact).await?;
        let mut stream = self.artifacts.open_read(context, artifact).await?;
        let mut bytes = Vec::with_capacity(artifact.byte_size as usize);
        while let Some(chunk) = stream.try_next().await? {
            let new_size = bytes.len().checked_add(chunk.len()).ok_or_else(|| {
                PostgresSqlDataPlane::limit_error("load artifact size overflowed")
            })?;
            if new_size > MAX_SQL_BYTES as usize || new_size as u64 > artifact.byte_size {
                return Err(PostgresSqlDataPlane::limit_error(
                    "load artifact exceeded its declared size",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() as u64 != artifact.byte_size {
            return Err(PostgresSqlDataPlane::unsupported(
                "load artifact size did not match its manifest",
            ));
        }
        let rows: Vec<Value> = serde_json::from_slice(&bytes).map_err(|_| {
            PostgresSqlDataPlane::unsupported("load artifact is not a snapshot_json row array")
        })?;
        if rows.iter().any(|row| !row.is_object()) {
            return Err(PostgresSqlDataPlane::unsupported(
                "snapshot_json rows must be objects",
            ));
        }
        Ok((rows, digest))
    }

    async fn ensure_operational_tables(&self, pool: &PgPool) -> Result<(), CoreError> {
        let exists: bool = query_scalar("SELECT to_regclass('public.flektor_load_receipts') IS NOT NULL AND to_regclass('public.flektor_load_staging_batches') IS NOT NULL AND to_regclass('public.flektor_load_staging_rows') IS NOT NULL AND to_regclass('public.flektor_data_plane_fencing') IS NOT NULL AND to_regclass('public.flektor_cdc_retention_gaps') IS NOT NULL AND to_regclass('public.flektor_cdc_windows') IS NOT NULL")
            .fetch_one(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if !exists {
            return Err(PostgresSqlDataPlane::unsupported(
                "PostgreSQL data-plane tables are not installed",
            ));
        }
        Ok(())
    }

    async fn cleanup_staging(&self, pool: &PgPool) -> Result<(), CoreError> {
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        query(
            "WITH expired AS (SELECT batch_key FROM public.flektor_load_staging_batches WHERE staged_at < now() - ($1 * interval '1 day') ORDER BY staged_at LIMIT 1000) DELETE FROM public.flektor_load_staging_rows AS row USING expired WHERE row.batch_key = expired.batch_key",
        )
        .bind(STAGING_RETENTION_DAYS)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        query(
            "WITH expired AS (SELECT batch_key FROM public.flektor_load_staging_batches WHERE staged_at < now() - ($1 * interval '1 day') ORDER BY staged_at LIMIT 1000) DELETE FROM public.flektor_load_staging_batches AS batch USING expired WHERE batch.batch_key = expired.batch_key",
        )
        .bind(STAGING_RETENTION_DAYS)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        transaction
            .commit()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())
    }

    async fn register_fencing_token(
        pool: &PgPool,
        destination: &str,
        target_table: &str,
        fencing_token: i64,
    ) -> Result<(), CoreError> {
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let scope = format!("{destination}:{target_table}");
        query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(&scope)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let registered: Option<i64> = query_scalar("INSERT INTO public.flektor_data_plane_fencing (destination, target_table, max_fencing_token) VALUES ($1, $2, $3) ON CONFLICT (destination, target_table) DO UPDATE SET max_fencing_token = EXCLUDED.max_fencing_token WHERE public.flektor_data_plane_fencing.max_fencing_token <= EXCLUDED.max_fencing_token RETURNING max_fencing_token")
            .bind(destination)
            .bind(target_table)
            .bind(fencing_token)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if registered != Some(fencing_token) {
            transaction
                .rollback()
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            return Err(PostgresSqlDataPlane::conflict_error(
                "SQL load fencing token is stale",
            ));
        }
        transaction
            .commit()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())
    }

    async fn validate_fencing_token(
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        destination: &str,
        target_table: &str,
        fencing_token: i64,
    ) -> Result<(), CoreError> {
        let registered: Option<i64> = query_scalar("SELECT max_fencing_token FROM public.flektor_data_plane_fencing WHERE destination = $1 AND target_table = $2 FOR UPDATE")
            .bind(destination)
            .bind(target_table)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if registered != Some(fencing_token) {
            return Err(PostgresSqlDataPlane::conflict_error(
                "SQL load fencing token is stale",
            ));
        }
        Ok(())
    }

    async fn observed_cdc_revision(
        pool: &PgPool,
        request: &CdcWindowCapabilityRequest,
    ) -> Result<i64, CoreError> {
        query_scalar("SELECT COALESCE(max(checkpoint_revision), 0) FROM public.flektor_cdc_windows WHERE subscription_id = $1 AND pipeline_id = $2 AND shard = $3 AND slot_advanced_at IS NOT NULL")
            .bind(&request.subscription_id)
            .bind(&request.pipeline_id)
            .bind(&request.shard)
            .fetch_one(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())
    }

    async fn last_checkpoint_lsn(
        pool: &PgPool,
        request: &CdcWindowCapabilityRequest,
    ) -> Result<Option<String>, CoreError> {
        query_scalar("SELECT end_lsn::text FROM public.flektor_cdc_windows WHERE subscription_id = $1 AND pipeline_id = $2 AND shard = $3 AND source_profile = $4 AND slot_advanced_at IS NOT NULL ORDER BY checkpoint_revision DESC LIMIT 1")
            .bind(&request.subscription_id)
            .bind(&request.pipeline_id)
            .bind(&request.shard)
            .bind(&request.source_profile)
            .fetch_optional(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())
    }

    async fn pending_cdc_window(
        pool: &PgPool,
        request: &CdcWindowCapabilityRequest,
    ) -> Result<Option<CdcWindowResult>, CoreError> {
        let value: Option<SqlJson<Value>> = query_scalar("SELECT window_result FROM public.flektor_cdc_windows WHERE subscription_id = $1 AND pipeline_id = $2 AND shard = $3 AND slot_advanced_at IS NULL ORDER BY start_lsn, batch_key LIMIT 1")
            .bind(&request.subscription_id)
            .bind(&request.pipeline_id)
            .bind(&request.shard)
            .fetch_optional(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        value
            .map(|value| {
                serde_json::from_value(value.0).map_err(|_| PostgresSqlDataPlane::transient_error())
            })
            .transpose()
    }

    fn retention_policy_key(policy: &RetentionPolicy) -> Option<&'static str> {
        match policy {
            RetentionPolicy::Fail => Some("fail"),
            RetentionPolicy::ReseedFromSnapshot => Some("reseed_from_snapshot"),
            RetentionPolicy::SkipWithRecord => Some("skip_with_record"),
        }
    }

    fn retention_policy_from_key(value: &str) -> Result<RetentionPolicy, CoreError> {
        match value {
            "fail" => Ok(RetentionPolicy::Fail),
            "reseed_from_snapshot" => Ok(RetentionPolicy::ReseedFromSnapshot),
            "skip_with_record" => Ok(RetentionPolicy::SkipWithRecord),
            _ => Err(PostgresSqlDataPlane::transient_error()),
        }
    }

    async fn pending_retention_gap(
        pool: &PgPool,
        request: &CdcWindowCapabilityRequest,
    ) -> Result<Option<(String, String, String)>, CoreError> {
        let row = query("SELECT start_lsn::text, restart_lsn::text, policy FROM public.flektor_cdc_retention_gaps WHERE subscription_id = $1 AND pipeline_id = $2 AND shard = $3 AND source_profile = $4 AND pending_recovery ORDER BY gap_id LIMIT 1")
            .bind(&request.subscription_id)
            .bind(&request.pipeline_id)
            .bind(&request.shard)
            .bind(&request.source_profile)
            .fetch_optional(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        row.map(|row| {
            Ok((
                row.try_get("start_lsn")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
                row.try_get("restart_lsn")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
                row.try_get("policy")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
            ))
        })
        .transpose()
    }

    async fn record_retention_gap(
        pool: &PgPool,
        request: &CdcWindowCapabilityRequest,
        start_lsn: &str,
        restart_lsn: &str,
        pending_recovery: bool,
    ) -> Result<(), CoreError> {
        let policy = Self::retention_policy_key(&request.retention_policy)
            .ok_or_else(|| PostgresSqlDataPlane::retention_error(&request.retention_policy))?;
        query("INSERT INTO public.flektor_cdc_retention_gaps (subscription_id, pipeline_id, shard, source_profile, start_lsn, restart_lsn, policy, pending_recovery) VALUES ($1, $2, $3, $4, $5::pg_lsn, $6::pg_lsn, $7, $8) ON CONFLICT (subscription_id, pipeline_id, shard, source_profile) WHERE pending_recovery DO UPDATE SET start_lsn = EXCLUDED.start_lsn, restart_lsn = EXCLUDED.restart_lsn, policy = EXCLUDED.policy, pending_recovery = EXCLUDED.pending_recovery, recorded_at = now()")
            .bind(&request.subscription_id)
            .bind(&request.pipeline_id)
            .bind(&request.shard)
            .bind(&request.source_profile)
            .bind(start_lsn)
            .bind(restart_lsn)
            .bind(policy)
            .bind(pending_recovery)
            .execute(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        Ok(())
    }

    async fn register_cdc_window(
        pool: &PgPool,
        request: &CdcWindowCapabilityRequest,
        configuration: &PostgresCdcProfile,
        start_lsn: &str,
        end_lsn: &str,
        result: &CdcWindowResult,
    ) -> Result<CdcWindowResult, CoreError> {
        let metadata = &result.cdc;
        let serialized = serde_json::to_value(result)
            .map_err(|_| PostgresSqlDataPlane::unsupported("CDC window result encoding failed"))?;
        query("INSERT INTO public.flektor_cdc_windows (batch_key, subscription_id, pipeline_id, shard, source_profile, destination, start_lsn, end_lsn, cdc_epoch, expected_state_revision, lag_ms, lag_bytes, change_count, empty_window_outcome, window_result) VALUES ($1, $2, $3, $4, $5, $6, $7::pg_lsn, $8::pg_lsn, $9, $10, $11, $12, $13, $14, $15) ON CONFLICT (batch_key) DO NOTHING")
            .bind(&result.batch_key)
            .bind(&request.subscription_id)
            .bind(&request.pipeline_id)
            .bind(&request.shard)
            .bind(&request.source_profile)
            .bind(&configuration.destination_profile)
            .bind(start_lsn)
            .bind(end_lsn)
            .bind(metadata.epoch)
            .bind(metadata.expected_state_revision)
            .bind(metadata.lag_ms.min(i64::MAX as u64) as i64)
            .bind(metadata.lag_bytes.min(i64::MAX as u64) as i64)
            .bind(metadata.change_count.min(i64::MAX as u64) as i64)
            .bind(metadata.empty_window_outcome.map(|outcome| match outcome {
                EmptyWindowOutcome::Suspend => "suspend",
                EmptyWindowOutcome::Complete => "complete",
            }))
            .bind(SqlJson(serialized))
            .execute(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let row = query("SELECT subscription_id, pipeline_id, shard, source_profile, destination, start_lsn::text, end_lsn::text, cdc_epoch, expected_state_revision, change_count, empty_window_outcome, window_result FROM public.flektor_cdc_windows WHERE batch_key = $1")
            .bind(&result.batch_key)
            .fetch_optional(pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?
            .ok_or_else(PostgresSqlDataPlane::transient_error)?;
        let recorded = (
            row.try_get::<String, _>("subscription_id"),
            row.try_get::<String, _>("pipeline_id"),
            row.try_get::<String, _>("shard"),
            row.try_get::<String, _>("source_profile"),
            row.try_get::<String, _>("destination"),
            row.try_get::<String, _>("start_lsn"),
            row.try_get::<String, _>("end_lsn"),
            row.try_get::<i64, _>("cdc_epoch"),
            row.try_get::<i64, _>("expected_state_revision"),
            row.try_get::<i64, _>("change_count"),
            row.try_get::<Option<String>, _>("empty_window_outcome"),
            row.try_get::<SqlJson<Value>, _>("window_result"),
        );
        let (
            Ok(subscription_id),
            Ok(pipeline_id),
            Ok(shard),
            Ok(source_profile),
            Ok(destination),
            Ok(recorded_start),
            Ok(recorded_end),
            Ok(epoch),
            Ok(revision),
            Ok(change_count),
            Ok(empty_outcome),
            Ok(stored_result),
        ) = recorded
        else {
            return Err(PostgresSqlDataPlane::transient_error());
        };
        let expected_empty_outcome = metadata.empty_window_outcome.map(|outcome| match outcome {
            EmptyWindowOutcome::Suspend => "suspend",
            EmptyWindowOutcome::Complete => "complete",
        });
        if subscription_id != request.subscription_id
            || pipeline_id != request.pipeline_id
            || shard != request.shard
            || source_profile != request.source_profile
            || destination != configuration.destination_profile
            || recorded_start != start_lsn
            || recorded_end != end_lsn
            || epoch != metadata.epoch
            || revision != metadata.expected_state_revision
            || change_count != metadata.change_count.min(i64::MAX as u64) as i64
            || empty_outcome.as_deref() != expected_empty_outcome
        {
            return Err(PostgresSqlDataPlane::conflict_error(
                "CDC batch key is already bound to different window metadata",
            ));
        }
        let stored_result: CdcWindowResult = serde_json::from_value(stored_result.0)
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        Ok(stored_result)
    }

    fn profile_for_cdc(&self, source_profile: &str) -> Result<&PostgresCdcProfile, CoreError> {
        self.settings
            .cdc_profiles
            .get(source_profile)
            .ok_or_else(|| {
                PostgresSqlDataPlane::unsupported("PostgreSQL CDC profile is not configured")
            })
    }
}

#[async_trait]
impl SqlDataPlanePort for PostgresSqlDataPlane {
    async fn query_with_context(
        &self,
        context: &NodeContext,
        request: SqlQueryRequest,
    ) -> Result<Value, CoreError> {
        let timeout = self
            .settings
            .connection_profiles
            .get(&request.resource)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?
            .statement_timeout_ms;
        let rows = self
            .run_with_context(
                context,
                Duration::from_millis(timeout),
                self.fetch_rows(context, &request),
            )
            .await?;
        Ok(json!({"rows": rows, "rowCount": rows.len()}))
    }

    async fn extract_with_context(
        &self,
        context: &NodeContext,
        request: SqlQueryRequest,
    ) -> Result<ArtifactRef, CoreError> {
        let timeout = self
            .settings
            .connection_profiles
            .get(&request.resource)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?
            .statement_timeout_ms;
        self.run_with_context(context, Duration::from_millis(timeout), async {
            let metadata = request.artifact.clone().ok_or_else(|| {
                PostgresSqlDataPlane::unsupported("SQL extraction requires artifact metadata")
            })?;
            let rows = self.fetch_rows(context, &request).await?;
            self.write_rows_artifact(context, metadata, &rows).await
        })
        .await
    }

    async fn begin_load_with_context(
        &self,
        context: &NodeContext,
        request: SqlLoadRequest,
    ) -> Result<(), CoreError> {
        let timeout = self
            .settings
            .connection_profiles
            .get(&request.destination)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?
            .statement_timeout_ms;
        self.run_with_context(context, Duration::from_millis(timeout), async {
            request.validate()?;
            PostgresIdentifier::parse(&request.table)?;
            let pool = self
                .pool(context, &request.destination, PoolRole::Destination)
                .await?;
            self.ensure_operational_tables(&pool).await?;
            Self::register_fencing_token(
                &pool,
                &request.destination,
                &request.table,
                request.fencing_token,
            )
            .await?;
            self.cleanup_staging(&pool).await
        })
        .await
    }

    async fn write_load_with_context(
        &self,
        context: &NodeContext,
        request: SqlLoadRequest,
        artifact: ArtifactRef,
    ) -> Result<(), CoreError> {
        let timeout = self
            .settings
            .connection_profiles
            .get(&request.destination)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?
            .statement_timeout_ms;
        self.run_with_context(context, Duration::from_millis(timeout), async {
        request.validate()?;
        let (rows, digest) = self
            .read_snapshot_rows(context, &artifact, &request.schema_fingerprint)
            .await?;
        let pool = self
            .pool(context, &request.destination, PoolRole::Destination)
            .await?;
        self.ensure_operational_tables(&pool).await?;
        let mut transaction = pool.begin().await.map_err(|_| PostgresSqlDataPlane::transient_error())?;
        Self::validate_fencing_token(
            &mut transaction,
            &request.destination,
            &request.table,
            request.fencing_token,
        )
        .await?;
        query(
            "INSERT INTO public.flektor_load_staging_batches (batch_key, destination, target_table, fencing_token, schema_fingerprint, content_digest, bytes_written, rows_written) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (batch_key) DO UPDATE SET destination = EXCLUDED.destination, target_table = EXCLUDED.target_table, fencing_token = EXCLUDED.fencing_token, schema_fingerprint = EXCLUDED.schema_fingerprint, content_digest = EXCLUDED.content_digest, bytes_written = EXCLUDED.bytes_written, rows_written = EXCLUDED.rows_written, staged_at = now()",
        )
        .bind(&request.batch_key)
        .bind(&request.destination)
        .bind(&request.table)
        .bind(request.fencing_token)
        .bind(&request.schema_fingerprint)
        .bind(&digest)
        .bind(artifact.byte_size as i64)
        .bind(rows.len() as i64)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        query("DELETE FROM public.flektor_load_staging_rows WHERE batch_key = $1")
            .bind(&request.batch_key)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        for (ordinal, row) in rows.iter().enumerate() {
            query("INSERT INTO public.flektor_load_staging_rows (batch_key, row_ordinal, row_data) VALUES ($1, $2, $3)")
                .bind(&request.batch_key)
                .bind(ordinal as i64)
                .bind(SqlJson(row))
                .execute(&mut *transaction)
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        }
        transaction.commit().await.map_err(|_| PostgresSqlDataPlane::transient_error())
        })
        .await
    }

    async fn commit_load_with_context(
        &self,
        context: &NodeContext,
        request: SqlLoadRequest,
    ) -> Result<LoadReceipt, CoreError> {
        let timeout = self
            .settings
            .connection_profiles
            .get(&request.destination)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?
            .statement_timeout_ms;
        self.run_with_context(context, Duration::from_millis(timeout), async {
        request.validate()?;
        let pool = self
            .pool(context, &request.destination, PoolRole::Destination)
            .await?;
        self.ensure_operational_tables(&pool).await?;
        let mut transaction = pool.begin().await.map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let staged = query("SELECT destination, target_table, fencing_token, schema_fingerprint, content_digest, bytes_written, rows_written FROM public.flektor_load_staging_batches WHERE batch_key = $1 FOR UPDATE")
            .bind(&request.batch_key)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?
            .ok_or_else(|| PostgresSqlDataPlane::unsupported("SQL load staging batch does not exist"))?;
        let destination: String = staged
            .try_get("destination")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let target_table: String = staged
            .try_get("target_table")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let fencing_token: i64 = staged
            .try_get("fencing_token")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let schema_fingerprint: String = staged
            .try_get("schema_fingerprint")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let content_digest: String = staged
            .try_get("content_digest")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let bytes_written: i64 = staged
            .try_get("bytes_written")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let rows_written: i64 = staged
            .try_get("rows_written")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if destination != request.destination
            || target_table != request.table
            || fencing_token != request.fencing_token
            || schema_fingerprint != request.schema_fingerprint
        {
            transaction
                .rollback()
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            return Err(PostgresSqlDataPlane::conflict_error(
                "SQL load request does not match its staged batch",
            ));
        }
        let fencing_scope = format!("{destination}:{target_table}");
        query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(&fencing_scope)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let existing = query("SELECT destination, target_table, fencing_token, schema_fingerprint, content_digest, bytes_written, rows_written FROM public.flektor_load_receipts WHERE batch_key = $1 FOR UPDATE")
            .bind(&request.batch_key)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if let Some(existing) = existing {
            let receipt_digest: String = existing
                .try_get("content_digest")
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            if receipt_digest != content_digest {
                transaction
                    .rollback()
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                return Err(PostgresSqlDataPlane::conflict_error(
                    "batch key was committed with different content",
                ));
            }
            let receipt = Self::receipt_from_row(&request, &existing, LoadStatus::AlreadyCommitted)?;
            transaction.commit().await.map_err(|_| PostgresSqlDataPlane::transient_error())?;
            return Ok(receipt);
        }
        Self::validate_fencing_token(
            &mut transaction,
            &destination,
            &target_table,
            fencing_token,
        )
        .await?;
        let rows: SqlJson<Value> = query_scalar("SELECT COALESCE(jsonb_agg(row_data ORDER BY row_ordinal), '[]'::jsonb) FROM public.flektor_load_staging_rows WHERE batch_key = $1")
            .bind(&request.batch_key)
            .fetch_one(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let target = PostgresIdentifier::parse(&target_table)?.quoted();
        let insert = format!(
            "INSERT INTO {target} SELECT * FROM jsonb_populate_recordset(NULL::{target}, $1)"
        );
        query(AssertSqlSafe(insert.as_str()))
            .bind(rows)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::unsupported("SQL load rows do not match the destination table"))?;
        query("INSERT INTO public.flektor_load_receipts (batch_key, destination, target_table, fencing_token, schema_fingerprint, content_digest, bytes_written, rows_written) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
            .bind(&request.batch_key)
            .bind(&destination)
            .bind(&target_table)
            .bind(fencing_token)
            .bind(&schema_fingerprint)
            .bind(&content_digest)
            .bind(bytes_written)
            .bind(rows_written)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        transaction.commit().await.map_err(|_| PostgresSqlDataPlane::transient_error())?;
        Ok(LoadReceipt {
            batch_key: request.batch_key,
            status: LoadStatus::Committed,
            rows_written: rows_written.max(0) as u64,
            bytes_written: bytes_written.max(0) as u64,
            destination: request.destination,
            schema_fingerprint: request.schema_fingerprint,
            fencing_token: request.fencing_token,
            quarantined_rows: request.quarantined_rows,
            dead_letter_artifact: request.dead_letter_artifact,
        })
        })
        .await
    }

    async fn abort_load(&self, request: SqlLoadRequest) -> Result<(), CoreError> {
        self.abort_load_with_context(&NodeContext::new(), request)
            .await
    }

    async fn abort_load_with_context(
        &self,
        context: &NodeContext,
        request: SqlLoadRequest,
    ) -> Result<(), CoreError> {
        let timeout = self
            .settings
            .connection_profiles
            .get(&request.destination)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?
            .statement_timeout_ms;
        self.run_with_context(context, Duration::from_millis(timeout), async {
            let pool = self
                .pool(context, &request.destination, PoolRole::Destination)
                .await?;
            self.ensure_operational_tables(&pool).await?;
            Self::delete_staged_batch(&pool, &request.batch_key).await
        })
        .await
    }
}

impl PostgresSqlDataPlane {
    async fn delete_staged_batch(pool: &PgPool, batch_key: &str) -> Result<(), CoreError> {
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        Self::delete_staged_rows(&mut transaction, batch_key).await?;
        transaction
            .commit()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())
    }

    async fn delete_staged_rows(
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        batch_key: &str,
    ) -> Result<(), CoreError> {
        query("DELETE FROM public.flektor_load_staging_rows WHERE batch_key = $1")
            .bind(batch_key)
            .execute(&mut **transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        query("DELETE FROM public.flektor_load_staging_batches WHERE batch_key = $1")
            .bind(batch_key)
            .execute(&mut **transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        Ok(())
    }
    fn receipt_from_row(
        request: &SqlLoadRequest,
        row: &PostgresPgRow,
        status: LoadStatus,
    ) -> Result<LoadReceipt, CoreError> {
        let destination: String = row
            .try_get("destination")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let target_table: String = row
            .try_get("target_table")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let fencing_token: i64 = row
            .try_get("fencing_token")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let schema_fingerprint: String = row
            .try_get("schema_fingerprint")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let rows_written: i64 = row
            .try_get("rows_written")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let bytes_written: i64 = row
            .try_get("bytes_written")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if destination != request.destination
            || target_table != request.table
            || schema_fingerprint != request.schema_fingerprint
            || fencing_token > request.fencing_token
        {
            return Err(PostgresSqlDataPlane::conflict_error(
                "batch key was committed with a different destination",
            ));
        }
        Ok(LoadReceipt {
            batch_key: request.batch_key.clone(),
            status,
            rows_written: rows_written.max(0) as u64,
            bytes_written: bytes_written.max(0) as u64,
            destination,
            schema_fingerprint,
            fencing_token,
            quarantined_rows: request.quarantined_rows,
            dead_letter_artifact: request.dead_letter_artifact.clone(),
        })
    }
}

impl PostgresSqlDataPlane {
    fn cdc_artifact_metadata(
        context: &NodeContext,
        request: &CdcWindowCapabilityRequest,
        destination_profile: &str,
        schema_fingerprint: &str,
        start_lsn: &str,
        end_lsn: &str,
    ) -> Result<ArtifactWriteMetadata, CoreError> {
        let scope = ArtifactScope::new(
            context.execution.scope.organization_id.clone(),
            context.execution.scope.project_id.clone(),
        )?;
        let metadata = ArtifactWriteMetadata {
            scope,
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: schema_fingerprint.into(),
            producer: ArtifactProducer {
                workflow_id: context.execution.workflow_id.clone(),
                version: context.execution.version.clone(),
                execution_id: context.execution.execution.execution_id.to_string(),
                node_id: context.execution.invocation_id.clone(),
                attempt: context.execution.attempt.max(0) as u32,
            },
            retention: ArtifactRetention {
                class: "workflow".into(),
                expires_at: None,
            },
            idempotency_key: format!(
                "cdc:{}:{}:{}:{}:{}:{}",
                request.subscription_id,
                request.pipeline_id,
                request.shard,
                destination_profile,
                start_lsn,
                end_lsn
            ),
            max_bytes: MAX_SQL_BYTES,
            max_parts: MAX_ARTIFACT_PARTS,
        };
        metadata.validate()?;
        Ok(metadata)
    }

    fn json_schema_fingerprint(rows: &[Value]) -> Result<String, CoreError> {
        let mut fields = BTreeMap::<String, &'static str>::new();
        for row in rows {
            let object = row.as_object().ok_or_else(|| {
                PostgresSqlDataPlane::unsupported("snapshot row must be a JSON object")
            })?;
            for (name, value) in object {
                fields
                    .entry(name.clone())
                    .and_modify(|kind| {
                        if *kind != Self::json_value_kind(value) {
                            *kind = "mixed";
                        }
                    })
                    .or_insert_with(|| Self::json_value_kind(value));
            }
        }
        let bytes = serde_json::to_vec(&fields)
            .map_err(|_| PostgresSqlDataPlane::unsupported("CDC schema encoding failed"))?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }

    fn json_value_kind(value: &Value) -> &'static str {
        match value {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Number(_) => "number",
            Value::String(_) => "string",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        }
    }
}

pub struct PostgresCdcSource {
    sql: Arc<PostgresSqlDataPlane>,
}

impl PostgresCdcSource {
    pub fn new(sql: Arc<PostgresSqlDataPlane>) -> Self {
        Self { sql }
    }
}

#[async_trait]
impl DataPlaneCdcPort for PostgresCdcSource {
    async fn read_window(
        &self,
        context: &NodeContext,
        request: CdcWindowCapabilityRequest,
    ) -> Result<CdcWindowResult, CoreError> {
        if request.subscription_id.trim().is_empty()
            || request.pipeline_id.trim().is_empty()
            || request.source_profile.trim().is_empty()
            || request.shard.trim().is_empty()
            || request.max_changes == 0
        {
            return Err(PostgresSqlDataPlane::unsupported(
                "CDC window request identity or change limit is invalid",
            ));
        }
        let configuration = self.sql.profile_for_cdc(&request.source_profile)?;
        let profile = self
            .sql
            .settings
            .connection_profiles
            .get(&request.source_profile)
            .ok_or_else(PostgresSqlDataPlane::credential_error)?;
        let window_timeout = Duration::from_millis(
            configuration
                .max_window_ms
                .min(profile.statement_timeout_ms),
        );
        let operation = async {
            let source_pool = self
                .sql
                .pool(context, &request.source_profile, PoolRole::Source)
                .await?;
            self.sql.ensure_operational_tables(&source_pool).await?;
            if let Some(pending) =
                PostgresSqlDataPlane::pending_cdc_window(&source_pool, &request).await?
            {
                return Ok(pending);
            }
            if let Some((start_lsn, restart_lsn, policy_key)) =
                PostgresSqlDataPlane::pending_retention_gap(&source_pool, &request).await?
            {
                let mut recovery_request = request.clone();
                recovery_request.retention_policy =
                    PostgresSqlDataPlane::retention_policy_from_key(&policy_key)?;
                return self
                    .sql
                    .recover_retention_gap(
                        context,
                        &recovery_request,
                        configuration,
                        &start_lsn,
                        &restart_lsn,
                    )
                    .await;
            }
            let expected_state_revision =
                PostgresSqlDataPlane::observed_cdc_revision(&source_pool, &request).await?;
            let epoch = expected_state_revision.checked_add(1).ok_or_else(|| {
                PostgresSqlDataPlane::conflict_error("CDC source epoch overflowed")
            })?;
            let publication = &configuration.publication_name;
            let slot_state = query("SELECT confirmed_flush_lsn::text AS confirmed, restart_lsn::text AS restart, wal_status FROM pg_catalog.pg_replication_slots WHERE slot_name = $1 AND plugin = 'pgoutput'")
            .bind(&configuration.slot_name)
            .fetch_optional(&source_pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            let Some(slot_state) = slot_state else {
                let start_lsn = PostgresSqlDataPlane::last_checkpoint_lsn(&source_pool, &request)
                    .await?
                    .unwrap_or_else(|| "0/0".into());
                let restart_lsn: String = query_scalar("SELECT pg_current_wal_lsn()::text")
                    .fetch_one(&source_pool)
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                let pending_recovery = !matches!(request.retention_policy, RetentionPolicy::Fail);
                PostgresSqlDataPlane::record_retention_gap(
                    &source_pool,
                    &request,
                    &start_lsn,
                    &restart_lsn,
                    pending_recovery,
                )
                .await?;
                return self
                    .sql
                    .recover_retention_gap(
                        context,
                        &request,
                        configuration,
                        &start_lsn,
                        &restart_lsn,
                    )
                    .await;
            };
            let start_lsn: Option<String> = slot_state
                .try_get("confirmed")
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            let restart_lsn: Option<String> = slot_state
                .try_get("restart")
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            let wal_status: String = slot_state
                .try_get("wal_status")
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            let start_lsn = start_lsn
                .or_else(|| restart_lsn.clone())
                .unwrap_or_else(|| "0/0".into());
            if wal_status == "lost" {
                let restart_lsn = restart_lsn.unwrap_or_else(|| start_lsn.clone());
                let pending_recovery = !matches!(request.retention_policy, RetentionPolicy::Fail);
                PostgresSqlDataPlane::record_retention_gap(
                    &source_pool,
                    &request,
                    &start_lsn,
                    &restart_lsn,
                    pending_recovery,
                )
                .await?;
                return self
                    .sql
                    .recover_retention_gap(
                        context,
                        &request,
                        configuration,
                        &start_lsn,
                        &restart_lsn,
                    )
                    .await;
            }
            let max_changes = request.max_changes.min(configuration.max_changes);
            let deadline = self
                .sql
                .deadline(context, window_timeout.as_millis() as u64);
            let read_messages = async {
                let mut stream = query("SELECT lsn::text AS lsn, data FROM pg_logical_slot_peek_binary_changes($1::name, NULL, $2::integer, 'proto_version', '1', 'publication_names', $3)")
                .bind(&configuration.slot_name)
                    .bind(max_changes as i32)
                .bind(publication)
                .fetch(&source_pool);
                let mut messages = Vec::with_capacity(max_changes.min(1024) as usize);
                let mut total_bytes = 0usize;
                let mut end_lsn = start_lsn.clone();
                while let Some(row) = stream
                    .try_next()
                    .await
                    .map_err(|_| PostgresSqlDataPlane::retention_error(&request.retention_policy))?
                {
                    let lsn: String = row
                        .try_get("lsn")
                        .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                    let data: Vec<u8> = row
                        .try_get("data")
                        .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                    total_bytes = total_bytes
                        .checked_add(data.len())
                        .filter(|size| *size <= MAX_SQL_BYTES as usize)
                        .ok_or_else(|| {
                            PostgresSqlDataPlane::limit_error(
                                "pgoutput window exceeded its byte limit",
                            )
                        })?;
                    end_lsn = lsn;
                    messages.push(data);
                }
                Ok::<_, CoreError>((messages, end_lsn))
            };
            let (messages, end_lsn) = tokio::select! {
                _ = context.cancellation.cancelled() => return Err(PostgresSqlDataPlane::cancelled()),
                result = timeout_at(TimeInstant::from_std(deadline), read_messages) => {
                    result.map_err(|_| PostgresSqlDataPlane::timeout_error())??
                }
            };
            let mut decoder = PgOutputDecoder::new(MAX_SQL_BYTES as usize);
            let changes = decoder.decode_window(&messages)?;
            if changes.len() as u64 > max_changes {
                return Err(PostgresSqlDataPlane::limit_error(
                    "pgoutput window exceeded its change limit",
                ));
            }
            let current_lsn: String = query_scalar("SELECT pg_current_wal_lsn()::text")
                .fetch_one(&source_pool)
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            let lag_bytes = PgOutputDecoder::lsn_to_u64(&current_lsn)
                .zip(PgOutputDecoder::lsn_to_u64(&end_lsn))
                .map_or(0, |(current, end)| current.saturating_sub(end));
            let lag_ms = decoder
                .latest_commit_at()
                .map(|commit| {
                    Utc::now()
                        .signed_duration_since(commit)
                        .num_milliseconds()
                        .max(0) as u64
                })
                .unwrap_or_default();
            metrics::histogram!(names::DATA_PLANE_CDC_LAG_SECONDS).record(lag_ms as f64 / 1_000.0);
            metrics::histogram!(names::DATA_PLANE_CDC_LAG_BYTES).record(lag_bytes as f64);
            if configuration
                .lag_policy
                .exceeded(lag_ms, configuration.max_lag_seconds)
            {
                return Err(DATA_PLANE_ERRORS.classified(
                    "DATA_LIMIT_EXCEEDED",
                    "PostgreSQL CDC window exceeded its configured lag limit",
                    false,
                    true,
                ));
            }
            let schema_fingerprint = decoder.schema_fingerprint()?;
            let rows = changes
                .iter()
                .map(|change| change.as_json(&decoder.relations))
                .collect::<Vec<_>>();
            let artifact = self
                .sql
                .write_rows_artifact(
                    context,
                    PostgresSqlDataPlane::cdc_artifact_metadata(
                        context,
                        &request,
                        &configuration.destination_profile,
                        &schema_fingerprint,
                        &start_lsn,
                        &end_lsn,
                    )?,
                    &rows,
                )
                .await?;
            let batch = BatchIdentity {
                pipeline_id: request.pipeline_id.clone(),
                logical_partition: request.shard.clone(),
                source_snapshot: SourceSnapshot::NotAvailable {
                    reason: "PostgreSQL logical replication window".into(),
                },
                start_position: PgOutputDecoder::source_position(
                    &start_lsn,
                    &request.source_profile,
                ),
                end_position: PgOutputDecoder::source_position(&end_lsn, &request.source_profile),
                destination_profile: configuration.destination_profile.clone(),
            };
            let batch_key = batch.batch_key()?;
            let cdc = CdcLoadMetadata {
                subscription_id: request.subscription_id.clone(),
                pipeline_id: request.pipeline_id.clone(),
                shard: request.shard.clone(),
                epoch,
                end_position: serde_json::to_value(batch.end_position.clone()).map_err(|_| {
                    PostgresSqlDataPlane::unsupported("CDC end position encoding failed")
                })?,
                expected_state_revision,
                lag_ms,
                lag_bytes,
                change_count: rows.len() as u64,
                empty_window_outcome: if rows.is_empty() {
                    Some(match request.empty_window {
                        EmptyWindowPolicy::Suspend => EmptyWindowOutcome::Suspend,
                        EmptyWindowPolicy::Complete => EmptyWindowOutcome::Complete,
                    })
                } else {
                    None
                },
            };
            let result = CdcWindowResult {
                artifact,
                batch,
                batch_key,
                cdc,
            };
            PostgresSqlDataPlane::register_cdc_window(
                &source_pool,
                &request,
                configuration,
                &start_lsn,
                &end_lsn,
                &result,
            )
            .await
        };
        self.sql
            .run_with_context(context, window_timeout, operation)
            .await
    }

    async fn checkpoint(
        &self,
        context: &NodeContext,
        cdc: &CdcLoadMetadata,
        receipt: &LoadReceipt,
    ) -> Result<i64, CoreError> {
        if !matches!(
            receipt.status,
            LoadStatus::Committed | LoadStatus::AlreadyCommitted
        ) {
            return Err(PostgresSqlDataPlane::conflict_error(
                "CDC slot cannot advance without a committed load receipt",
            ));
        }
        let end: SourcePosition = serde_json::from_value(cdc.end_position.clone())
            .map_err(|_| PostgresSqlDataPlane::unsupported("CDC end position is invalid"))?;
        let source_profile = end
            .source_version
            .strip_prefix("postgresql-pgoutput-v1:")
            .filter(|name| PostgresDataPlaneSettings::valid_profile_name(name))
            .ok_or_else(|| {
                PostgresSqlDataPlane::unsupported("CDC source profile is missing from its position")
            })?;
        let profile = self.sql.profile_for_cdc(source_profile)?;
        receipt.validate()?;
        if receipt.destination != profile.destination_profile
            || receipt.fencing_token < 0
            || cdc.pipeline_id.trim().is_empty()
            || cdc.subscription_id.trim().is_empty()
            || cdc.shard.trim().is_empty()
        {
            return Err(PostgresSqlDataPlane::conflict_error(
                "CDC checkpoint receipt does not match the configured destination",
            ));
        }
        let pool = self
            .sql
            .pool(context, source_profile, PoolRole::Source)
            .await?;
        self.sql.ensure_operational_tables(&pool).await?;
        let destination_pool = self
            .sql
            .pool(context, &profile.destination_profile, PoolRole::Destination)
            .await?;
        self.sql
            .ensure_operational_tables(&destination_pool)
            .await?;
        let stored_receipt = query("SELECT destination, target_table, fencing_token, schema_fingerprint, rows_written, bytes_written FROM public.flektor_load_receipts WHERE batch_key = $1")
            .bind(&receipt.batch_key)
            .fetch_optional(&destination_pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?
            .ok_or_else(|| PostgresSqlDataPlane::conflict_error("CDC checkpoint load receipt is not durable"))?;
        let receipt_destination: String = stored_receipt
            .try_get("destination")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let target_table: String = stored_receipt
            .try_get("target_table")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let fencing_token: i64 = stored_receipt
            .try_get("fencing_token")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let schema_fingerprint: String = stored_receipt
            .try_get("schema_fingerprint")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let rows_written: i64 = stored_receipt
            .try_get("rows_written")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let bytes_written: i64 = stored_receipt
            .try_get("bytes_written")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if receipt_destination != receipt.destination
            || target_table != profile.destination_table
            || fencing_token != receipt.fencing_token
            || schema_fingerprint != receipt.schema_fingerprint
            || rows_written.max(0) as u64 != receipt.rows_written
            || bytes_written.max(0) as u64 != receipt.bytes_written
        {
            return Err(PostgresSqlDataPlane::conflict_error(
                "CDC checkpoint receipt does not match its durable load",
            ));
        }
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let pending = query("SELECT subscription_id, pipeline_id, shard, source_profile, destination, end_lsn::text, cdc_epoch, expected_state_revision, checkpoint_revision, checkpointed_at, slot_advanced_at FROM public.flektor_cdc_windows WHERE batch_key = $1 FOR UPDATE")
            .bind(&receipt.batch_key)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?
            .ok_or_else(|| PostgresSqlDataPlane::conflict_error("CDC checkpoint window is not registered"))?;
        let subscription_id: String = pending
            .try_get("subscription_id")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let pipeline_id: String = pending
            .try_get("pipeline_id")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let shard: String = pending
            .try_get("shard")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let recorded_source: String = pending
            .try_get("source_profile")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let destination: String = pending
            .try_get("destination")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let recorded_end: String = pending
            .try_get("end_lsn")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let epoch: i64 = pending
            .try_get("cdc_epoch")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let expected_revision: i64 = pending
            .try_get("expected_state_revision")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let checkpoint_revision: i64 = pending
            .try_get("checkpoint_revision")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let checkpointed_at: Option<DateTime<Utc>> = pending
            .try_get("checkpointed_at")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let slot_advanced_at: Option<DateTime<Utc>> = pending
            .try_get("slot_advanced_at")
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if subscription_id != cdc.subscription_id
            || pipeline_id != cdc.pipeline_id
            || shard != cdc.shard
            || recorded_source != source_profile
            || destination != receipt.destination
            || recorded_end != end.watermark
            || epoch != cdc.epoch
            || expected_revision != cdc.expected_state_revision
        {
            return Err(PostgresSqlDataPlane::conflict_error(
                "CDC checkpoint metadata does not match its registered window",
            ));
        }
        if slot_advanced_at.is_some() {
            transaction
                .commit()
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
            return Ok(checkpoint_revision);
        }
        let current_revision: i64 = query_scalar("SELECT COALESCE(max(checkpoint_revision), 0) FROM public.flektor_cdc_windows WHERE subscription_id = $1 AND pipeline_id = $2 AND shard = $3 AND slot_advanced_at IS NOT NULL")
            .bind(&cdc.subscription_id)
            .bind(&cdc.pipeline_id)
            .bind(&cdc.shard)
            .fetch_one(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        if current_revision != expected_revision {
            return Err(PostgresSqlDataPlane::conflict_error(
                "CDC checkpoint revision is stale",
            ));
        }
        let next_revision = expected_revision.checked_add(1).ok_or_else(|| {
            PostgresSqlDataPlane::conflict_error("CDC checkpoint revision overflowed")
        })?;
        if checkpointed_at.is_none() {
            query("UPDATE public.flektor_cdc_windows SET checkpointed_at = now(), checkpoint_revision = $2 WHERE batch_key = $1")
                .bind(&receipt.batch_key)
                .bind(next_revision)
                .execute(&mut *transaction)
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        } else if checkpoint_revision != next_revision {
            return Err(PostgresSqlDataPlane::conflict_error(
                "CDC checkpoint revision does not match the pending durable checkpoint",
            ));
        }
        transaction
            .commit()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let advanced_lsn: String = query_scalar(
            "SELECT end_lsn::text FROM pg_replication_slot_advance($1::name, $2::pg_lsn)",
        )
        .bind(&profile.slot_name)
        .bind(&end.watermark)
        .fetch_one(&pool)
        .await
        .map_err(|_| PostgresSqlDataPlane::retention_error(&RetentionPolicy::Fail))?;
        let advanced = PgOutputDecoder::lsn_to_u64(&advanced_lsn)
            .ok_or_else(PostgresSqlDataPlane::transient_error)?;
        let requested = PgOutputDecoder::lsn_to_u64(&end.watermark)
            .ok_or_else(|| PostgresSqlDataPlane::unsupported("CDC end LSN is invalid"))?;
        if advanced < requested {
            return Err(PostgresSqlDataPlane::transient_error());
        }
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        query("UPDATE public.flektor_cdc_windows SET slot_advanced_at = COALESCE(slot_advanced_at, now()) WHERE batch_key = $1")
            .bind(&receipt.batch_key)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        query("UPDATE public.flektor_cdc_retention_gaps SET pending_recovery = false, recorded_at = now() WHERE subscription_id = $1 AND pipeline_id = $2 AND shard = $3 AND source_profile = $4 AND pending_recovery")
            .bind(&cdc.subscription_id)
            .bind(&cdc.pipeline_id)
            .bind(&cdc.shard)
            .bind(source_profile)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        transaction
            .commit()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        Ok(next_revision)
    }
}

impl PostgresSqlDataPlane {
    async fn publication_tables(
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        publication: &str,
    ) -> Result<Vec<(String, String)>, CoreError> {
        let mut rows = query("SELECT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname = $1 ORDER BY schemaname, tablename")
            .bind(publication)
            .fetch(&mut **transaction);
        let mut tables = Vec::new();
        while let Some(row) = rows
            .try_next()
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?
        {
            if tables.len() >= MAX_PUBLICATION_TABLES {
                return Err(PostgresSqlDataPlane::limit_error(
                    "PostgreSQL publication exceeds its table limit",
                ));
            }
            tables.push((
                row.try_get("schemaname")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
                row.try_get("tablename")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
            ));
        }
        Ok(tables)
    }

    async fn recovery_slot_state(
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        slot_name: &str,
    ) -> Result<Option<(Option<String>, Option<String>, String, Option<i32>)>, CoreError> {
        let row = query("SELECT confirmed_flush_lsn::text AS confirmed, restart_lsn::text AS restart, wal_status, active_pid FROM pg_catalog.pg_replication_slots WHERE slot_name = $1 AND plugin = 'pgoutput'")
            .bind(slot_name)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        row.map(|row| {
            Ok((
                row.try_get("confirmed")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
                row.try_get("restart")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
                row.try_get("wal_status")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
                row.try_get("active_pid")
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?,
            ))
        })
        .transpose()
    }

    async fn recreate_recovery_slot(
        transaction: &mut sqlx::Transaction<'_, Postgres>,
        slot_name: &str,
        state: Option<&RecoverySlotState>,
    ) -> Result<String, CoreError> {
        if let Some((_, _, _, Some(_))) = state {
            return Err(PostgresSqlDataPlane::conflict_error(
                "PostgreSQL CDC slot is active and cannot be recovered",
            ));
        }
        if state.is_some() {
            query("SELECT pg_catalog.pg_drop_replication_slot($1)")
                .bind(slot_name)
                .execute(&mut **transaction)
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        }
        query_scalar(
            "SELECT lsn::text FROM pg_catalog.pg_create_logical_replication_slot($1, 'pgoutput')",
        )
        .bind(slot_name)
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| PostgresSqlDataPlane::transient_error())
    }

    async fn recover_retention_gap(
        &self,
        context: &NodeContext,
        request: &CdcWindowCapabilityRequest,
        configuration: &PostgresCdcProfile,
        start_lsn: &str,
        restart_lsn: &str,
    ) -> Result<CdcWindowResult, CoreError> {
        match request.retention_policy {
            RetentionPolicy::Fail => Err(PostgresSqlDataPlane::retention_error(
                &request.retention_policy,
            )),
            RetentionPolicy::SkipWithRecord => {
                let pool = self
                    .pool(context, &request.source_profile, PoolRole::Source)
                    .await?;
                let mut transaction = pool
                    .begin()
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                let scope = format!("{}:{}", request.source_profile, configuration.slot_name);
                query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                    .bind(scope)
                    .execute(&mut *transaction)
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                let state =
                    Self::recovery_slot_state(&mut transaction, &configuration.slot_name).await?;
                let should_recreate = state
                    .as_ref()
                    .is_none_or(|(_, _, status, _)| status == "lost");
                let end_lsn = if should_recreate {
                    Self::recreate_recovery_slot(
                        &mut transaction,
                        &configuration.slot_name,
                        state.as_ref(),
                    )
                    .await?
                } else {
                    state
                        .as_ref()
                        .and_then(|(confirmed, restart, _, _)| {
                            confirmed.clone().or_else(|| restart.clone())
                        })
                        .unwrap_or_else(|| restart_lsn.to_owned())
                };
                transaction
                    .commit()
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                self.window_result(
                    context,
                    request,
                    configuration,
                    start_lsn,
                    &end_lsn,
                    Vec::new(),
                    None,
                )
                .await
            }
            RetentionPolicy::ReseedFromSnapshot => {
                let query_text = configuration.snapshot_query.as_deref().ok_or_else(|| {
                    PostgresSqlDataPlane::unsupported("CDC snapshot query is not configured")
                })?;
                let profile = self
                    .settings
                    .connection_profiles
                    .get(&request.source_profile)
                    .ok_or_else(PostgresSqlDataPlane::credential_error)?;
                if profile.max_connections < 2 {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "PostgreSQL CDC snapshot reseeding requires two source connections",
                    ));
                }
                let pool = self
                    .pool(context, &request.source_profile, PoolRole::Source)
                    .await?;
                let mut transaction = pool
                    .begin()
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                query_scalar::<Postgres, String>(
                    "SELECT set_config('statement_timeout', $1, true)",
                )
                .bind(format!("{}ms", configuration.max_window_ms))
                .fetch_one(&mut *transaction)
                .await
                .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                let scope = format!("{}:{}", request.source_profile, configuration.slot_name);
                query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                    .bind(scope)
                    .execute(&mut *transaction)
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                let tables =
                    Self::publication_tables(&mut transaction, &configuration.publication_name)
                        .await?;
                if tables.is_empty() {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "PostgreSQL CDC reseed publication has no tables",
                    ));
                }
                for (schema, table) in &tables {
                    let qualified = format!(
                        "{}.{}",
                        PostgresIdentifier::quote_component(schema),
                        PostgresIdentifier::quote_component(table)
                    );
                    let statement = format!("LOCK TABLE {qualified} IN SHARE MODE");
                    query(AssertSqlSafe(statement.as_str()))
                        .execute(&mut *transaction)
                        .await
                        .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                }
                let locked_tables =
                    Self::publication_tables(&mut transaction, &configuration.publication_name)
                        .await?;
                if locked_tables != tables {
                    return Err(PostgresSqlDataPlane::conflict_error(
                        "PostgreSQL CDC publication changed during snapshot reseeding",
                    ));
                }
                let state =
                    Self::recovery_slot_state(&mut transaction, &configuration.slot_name).await?;
                let end_lsn = Self::recreate_recovery_slot(
                    &mut transaction,
                    &configuration.slot_name,
                    state.as_ref(),
                )
                .await?;
                let rows = self
                    .fetch_rows(
                        context,
                        &SqlQueryRequest {
                            resource: request.source_profile.clone(),
                            query: query_text.into(),
                            parameters: Vec::new(),
                            max_rows: MAX_SQL_ROWS,
                            max_bytes: MAX_SQL_BYTES,
                            timeout_ms: configuration.max_window_ms,
                            artifact: None,
                        },
                    )
                    .await?;
                transaction
                    .commit()
                    .await
                    .map_err(|_| PostgresSqlDataPlane::transient_error())?;
                self.window_result(
                    context,
                    request,
                    configuration,
                    start_lsn,
                    &end_lsn,
                    rows,
                    Some(format!("reseed:{end_lsn}")),
                )
                .await
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "A CDC window result binds the request, profile, LSN bounds, rows, and snapshot identity into one artifact, so each input stays explicit."
    )]
    async fn window_result(
        &self,
        context: &NodeContext,
        request: &CdcWindowCapabilityRequest,
        configuration: &PostgresCdcProfile,
        start_lsn: &str,
        end_lsn: &str,
        rows: Vec<Value>,
        snapshot_id: Option<String>,
    ) -> Result<CdcWindowResult, CoreError> {
        let schema_fingerprint = Self::json_schema_fingerprint(&rows)?;
        let artifact = self
            .write_rows_artifact(
                context,
                Self::cdc_artifact_metadata(
                    context,
                    request,
                    &configuration.destination_profile,
                    &schema_fingerprint,
                    start_lsn,
                    end_lsn,
                )?,
                &rows,
            )
            .await?;
        let batch = BatchIdentity {
            pipeline_id: request.pipeline_id.clone(),
            logical_partition: request.shard.clone(),
            source_snapshot: snapshot_id.map_or_else(
                || SourceSnapshot::NotAvailable {
                    reason: if matches!(request.retention_policy, RetentionPolicy::SkipWithRecord) {
                        "PostgreSQL CDC retention gap skipped".into()
                    } else {
                        "PostgreSQL logical replication window".into()
                    },
                },
                |id| SourceSnapshot::Snapshot {
                    id,
                    taken_at: Utc::now().to_rfc3339(),
                },
            ),
            start_position: PgOutputDecoder::source_position(start_lsn, &request.source_profile),
            end_position: PgOutputDecoder::source_position(end_lsn, &request.source_profile),
            destination_profile: configuration.destination_profile.clone(),
        };
        let batch_key = batch.batch_key()?;
        let source_pool = self
            .pool(context, &request.source_profile, PoolRole::Source)
            .await?;
        self.ensure_operational_tables(&source_pool).await?;
        let expected_state_revision = Self::observed_cdc_revision(&source_pool, request).await?;
        let current_lsn: String = query_scalar("SELECT pg_current_wal_lsn()::text")
            .fetch_one(&source_pool)
            .await
            .map_err(|_| PostgresSqlDataPlane::transient_error())?;
        let lag_bytes = PgOutputDecoder::lsn_to_u64(&current_lsn)
            .zip(PgOutputDecoder::lsn_to_u64(end_lsn))
            .map_or(0, |(current, end)| current.saturating_sub(end));
        let cdc = CdcLoadMetadata {
            subscription_id: request.subscription_id.clone(),
            pipeline_id: request.pipeline_id.clone(),
            shard: request.shard.clone(),
            epoch: expected_state_revision.checked_add(1).ok_or_else(|| {
                PostgresSqlDataPlane::conflict_error("CDC source epoch overflowed")
            })?,
            end_position: serde_json::to_value(batch.end_position.clone()).map_err(|_| {
                PostgresSqlDataPlane::unsupported("CDC end position encoding failed")
            })?,
            expected_state_revision,
            lag_ms: 0,
            lag_bytes,
            change_count: rows.len() as u64,
            empty_window_outcome: if rows.is_empty() {
                Some(match request.empty_window {
                    EmptyWindowPolicy::Suspend => EmptyWindowOutcome::Suspend,
                    EmptyWindowPolicy::Complete => EmptyWindowOutcome::Complete,
                })
            } else {
                None
            },
        };
        let result = CdcWindowResult {
            artifact,
            batch,
            batch_key,
            cdc,
        };
        Self::register_cdc_window(
            &source_pool,
            request,
            configuration,
            start_lsn,
            end_lsn,
            &result,
        )
        .await
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgOutputChange {
    Insert {
        relation_id: u32,
        new_tuple: Vec<Value>,
    },
    Update {
        relation_id: u32,
        old_tuple: Option<Vec<Value>>,
        new_tuple: Vec<Value>,
    },
    Delete {
        relation_id: u32,
        old_tuple: Vec<Value>,
    },
    Truncate {
        relation_ids: Vec<u32>,
        cascade: bool,
        restart_identity: bool,
    },
}

impl PgOutputChange {
    fn as_json(&self, relations: &BTreeMap<u32, RelationMetadata>) -> Value {
        match self {
            Self::Insert {
                relation_id,
                new_tuple,
            } => {
                json!({"operation":"insert","relationId":relation_id,"relation":relations.get(relation_id).map(RelationMetadata::identity),"new":new_tuple})
            }
            Self::Update {
                relation_id,
                old_tuple,
                new_tuple,
            } => {
                json!({"operation":"update","relationId":relation_id,"relation":relations.get(relation_id).map(RelationMetadata::identity),"old":old_tuple,"new":new_tuple})
            }
            Self::Delete {
                relation_id,
                old_tuple,
            } => {
                json!({"operation":"delete","relationId":relation_id,"relation":relations.get(relation_id).map(RelationMetadata::identity),"old":old_tuple})
            }
            Self::Truncate {
                relation_ids,
                cascade,
                restart_identity,
            } => {
                json!({"operation":"truncate","relationIds":relation_ids,"relations":relation_ids.iter().filter_map(|id| relations.get(id).map(RelationMetadata::identity)).collect::<Vec<_>>(),"cascade":cascade,"restartIdentity":restart_identity})
            }
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct RelationColumn {
    name: String,
    type_oid: u32,
}

#[derive(Clone, Debug, Serialize)]
struct RelationMetadata {
    namespace: String,
    relation: String,
    columns: Vec<RelationColumn>,
}

impl RelationMetadata {
    fn identity(&self) -> Value {
        json!({"schema":self.namespace,"name":self.relation})
    }
}

#[derive(Default)]
pub struct PgOutputDecoder {
    max_message_bytes: usize,
    relations: BTreeMap<u32, RelationMetadata>,
    transaction_open: bool,
    changes: Vec<PgOutputChange>,
    latest_commit_at: Option<DateTime<Utc>>,
}

impl PgOutputDecoder {
    pub fn new(max_message_bytes: usize) -> Self {
        Self {
            max_message_bytes,
            ..Self::default()
        }
    }

    pub fn latest_commit_at(&self) -> Option<DateTime<Utc>> {
        self.latest_commit_at
    }

    pub fn schema_fingerprint(&self) -> Result<String, CoreError> {
        let bytes = serde_json::to_vec(&self.relations)
            .map_err(|_| PostgresSqlDataPlane::unsupported("CDC schema encoding failed"))?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }

    fn source_position(lsn: &str, source_profile: &str) -> SourcePosition {
        SourcePosition {
            watermark: lsn.into(),
            tie_breaker: lsn.into(),
            source_version: format!("postgresql-pgoutput-v1:{source_profile}"),
        }
    }

    fn postgres_commit_time(timestamp_micros: i64) -> Result<DateTime<Utc>, CoreError> {
        let unix_micros = timestamp_micros
            .checked_add(POSTGRES_EPOCH_UNIX_MICROS)
            .ok_or_else(|| {
                PostgresSqlDataPlane::unsupported("pgoutput commit timestamp is invalid")
            })?;
        DateTime::from_timestamp_micros(unix_micros).ok_or_else(|| {
            PostgresSqlDataPlane::unsupported("pgoutput commit timestamp is invalid")
        })
    }

    fn lsn_to_u64(lsn: &str) -> Option<u64> {
        let (high, low) = lsn.split_once('/')?;
        Some((u64::from_str_radix(high, 16).ok()? << 32) | u64::from_str_radix(low, 16).ok()?)
    }

    fn decode_pg_text(type_oid: u32, value: &str) -> Value {
        match type_oid {
            16 => Value::Bool(value == "t"),
            20 | 21 | 23 | 26 => value
                .parse::<i64>()
                .map_or_else(|_| Value::String(value.into()), Value::from),
            700 | 701 => value
                .parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map_or_else(|| Value::String(value.into()), Value::Number),
            114 | 3802 => {
                serde_json::from_str(value).unwrap_or_else(|_| Value::String(value.into()))
            }
            _ => Value::String(value.into()),
        }
    }

    pub fn decode_window(
        &mut self,
        messages: &[Vec<u8>],
    ) -> Result<Vec<PgOutputChange>, CoreError> {
        let total_bytes = messages
            .iter()
            .try_fold(0usize, |total, message| total.checked_add(message.len()))
            .ok_or_else(|| PostgresSqlDataPlane::limit_error("pgoutput window size overflowed"))?;
        if total_bytes > MAX_SQL_BYTES as usize {
            return Err(PostgresSqlDataPlane::limit_error(
                "pgoutput window exceeded its byte limit",
            ));
        }
        self.relations.clear();
        self.transaction_open = false;
        self.changes.clear();
        self.latest_commit_at = None;
        for message in messages {
            if message.len() > self.max_message_bytes {
                return Err(PostgresSqlDataPlane::limit_error(
                    "pgoutput message exceeded its byte limit",
                ));
            }
            self.decode_message(message)?;
        }
        if self.transaction_open {
            return Err(PostgresSqlDataPlane::unsupported(
                "pgoutput window ended inside a transaction",
            ));
        }
        Ok(take(&mut self.changes))
    }

    fn decode_message(&mut self, bytes: &[u8]) -> Result<(), CoreError> {
        let Some((&tag, body)) = bytes.split_first() else {
            return Err(PostgresSqlDataPlane::unsupported(
                "pgoutput message is empty",
            ));
        };
        let mut cursor = DecoderCursor::new(body);
        match tag {
            b'B' => {
                let _final_lsn = cursor.u64()?;
                let _commit_timestamp = cursor.i64()?;
                let _xid = cursor.u32()?;
                cursor.finish()?;
                if self.transaction_open {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput transactions cannot be nested",
                    ));
                }
                self.transaction_open = true;
            }
            b'C' => {
                let _flags = cursor.u8()?;
                let _commit_lsn = cursor.u64()?;
                let _end_lsn = cursor.u64()?;
                let commit_timestamp = cursor.i64()?;
                cursor.finish()?;
                if !self.transaction_open {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput commit has no matching begin",
                    ));
                }
                self.latest_commit_at = Some(Self::postgres_commit_time(commit_timestamp)?);
                self.transaction_open = false;
            }
            b'R' => {
                let relation_id = cursor.u32()?;
                let namespace = cursor.cstring()?;
                let relation = cursor.cstring()?;
                let _replica_identity = cursor.u8()?;
                let count = usize::from(cursor.u16()?);
                if count > 1664 {
                    return Err(PostgresSqlDataPlane::limit_error(
                        "pgoutput relation column count exceeded PostgreSQL limits",
                    ));
                }
                let mut columns = Vec::with_capacity(count);
                for _ in 0..count {
                    let _flags = cursor.u8()?;
                    let name = cursor.cstring()?;
                    let type_oid = cursor.u32()?;
                    let _type_modifier = cursor.i32()?;
                    columns.push(RelationColumn { name, type_oid });
                }
                cursor.finish()?;
                self.relations.insert(
                    relation_id,
                    RelationMetadata {
                        namespace,
                        relation,
                        columns,
                    },
                );
            }
            b'I' => {
                self.require_transaction()?;
                let relation_id = cursor.u32()?;
                if cursor.u8()? != b'N' {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput insert tuple marker is invalid",
                    ));
                }
                let tuple = self.decode_tuple(&mut cursor, relation_id)?;
                cursor.finish()?;
                self.changes.push(PgOutputChange::Insert {
                    relation_id,
                    new_tuple: tuple,
                });
            }
            b'U' => {
                self.require_transaction()?;
                let relation_id = cursor.u32()?;
                let marker = cursor.u8()?;
                let old_tuple = if matches!(marker, b'K' | b'O') {
                    Some(self.decode_tuple(&mut cursor, relation_id)?)
                } else if marker == b'N' {
                    None
                } else {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput update tuple marker is invalid",
                    ));
                };
                if old_tuple.is_none() && marker != b'N' || old_tuple.is_some() && marker == b'N' {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput update tuple marker is invalid",
                    ));
                }
                if marker != b'N' && cursor.u8()? != b'N' {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput update new tuple marker is invalid",
                    ));
                }
                let new_tuple = self.decode_tuple(&mut cursor, relation_id)?;
                cursor.finish()?;
                self.changes.push(PgOutputChange::Update {
                    relation_id,
                    old_tuple,
                    new_tuple,
                });
            }
            b'D' => {
                self.require_transaction()?;
                let relation_id = cursor.u32()?;
                if !matches!(cursor.u8()?, b'K' | b'O') {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput delete tuple marker is invalid",
                    ));
                }
                let old_tuple = self.decode_tuple(&mut cursor, relation_id)?;
                cursor.finish()?;
                self.changes.push(PgOutputChange::Delete {
                    relation_id,
                    old_tuple,
                });
            }
            b'T' => {
                self.require_transaction()?;
                let count = cursor.u32()? as usize;
                if count > 65_535 {
                    return Err(PostgresSqlDataPlane::limit_error(
                        "pgoutput truncate relation count exceeded its limit",
                    ));
                }
                let options = cursor.u8()?;
                if options & !0x03 != 0 {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput truncate flags are unsupported",
                    ));
                }
                let mut relation_ids = Vec::with_capacity(count);
                for _ in 0..count {
                    relation_ids.push(cursor.u32()?);
                }
                cursor.finish()?;
                self.changes.push(PgOutputChange::Truncate {
                    relation_ids,
                    cascade: options & 0x01 != 0,
                    restart_identity: options & 0x02 != 0,
                });
            }
            _ => {
                return Err(PostgresSqlDataPlane::unsupported(
                    "pgoutput message type is unknown",
                ));
            }
        }
        Ok(())
    }

    fn require_transaction(&self) -> Result<(), CoreError> {
        if self.transaction_open {
            Ok(())
        } else {
            Err(PostgresSqlDataPlane::unsupported(
                "pgoutput change is outside a transaction",
            ))
        }
    }

    fn decode_tuple(
        &self,
        cursor: &mut DecoderCursor<'_>,
        relation_id: u32,
    ) -> Result<Vec<Value>, CoreError> {
        let relation = self.relations.get(&relation_id).ok_or_else(|| {
            PostgresSqlDataPlane::unsupported("pgoutput relation metadata is missing")
        })?;
        let columns = &relation.columns;
        let count = usize::from(cursor.u16()?);
        if count != columns.len() {
            return Err(PostgresSqlDataPlane::unsupported(
                "pgoutput tuple does not match relation metadata",
            ));
        }
        let mut values = Vec::with_capacity(count);
        for column in columns {
            let kind = cursor.u8()?;
            let value = match kind {
                b'n' => Value::Null,
                b'u' => json!({"unchangedToast": true}),
                b't' => {
                    let len = cursor.u32()? as usize;
                    let value = cursor.bytes(len)?;
                    let string = StrFromUtf8(value).map_err(|_| {
                        PostgresSqlDataPlane::unsupported("pgoutput text value is not UTF-8")
                    })?;
                    Self::decode_pg_text(column.type_oid, string)
                }
                _ => {
                    return Err(PostgresSqlDataPlane::unsupported(
                        "pgoutput tuple value type is unknown",
                    ));
                }
            };
            values.push(json!({"name": column.name, "value": value}));
        }
        Ok(values)
    }
}

struct DecoderCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> DecoderCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }
    fn bytes(&mut self, len: usize) -> Result<&'a [u8], CoreError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| PostgresSqlDataPlane::limit_error("pgoutput offset overflowed"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"))?;
        self.offset = end;
        Ok(value)
    }
    fn u8(&mut self) -> Result<u8, CoreError> {
        self.bytes(1)?
            .first()
            .copied()
            .ok_or_else(|| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"))
    }
    fn u16(&mut self) -> Result<u16, CoreError> {
        Ok(u16::from_be_bytes(self.bytes(2)?.try_into().map_err(
            |_| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"),
        )?))
    }
    fn u32(&mut self) -> Result<u32, CoreError> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into().map_err(
            |_| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"),
        )?))
    }
    fn u64(&mut self) -> Result<u64, CoreError> {
        Ok(u64::from_be_bytes(self.bytes(8)?.try_into().map_err(
            |_| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"),
        )?))
    }
    fn i32(&mut self) -> Result<i32, CoreError> {
        Ok(i32::from_be_bytes(self.bytes(4)?.try_into().map_err(
            |_| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"),
        )?))
    }
    fn i64(&mut self) -> Result<i64, CoreError> {
        Ok(i64::from_be_bytes(self.bytes(8)?.try_into().map_err(
            |_| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"),
        )?))
    }
    fn cstring(&mut self) -> Result<String, CoreError> {
        let remainder = self
            .bytes
            .get(self.offset..)
            .ok_or_else(|| PostgresSqlDataPlane::unsupported("pgoutput message is truncated"))?;
        let end = remainder
            .iter()
            .position(|byte| *byte == 0)
            .ok_or_else(|| PostgresSqlDataPlane::unsupported("pgoutput string is unterminated"))?;
        let value = StrFromUtf8(&remainder[..end])
            .map_err(|_| PostgresSqlDataPlane::unsupported("pgoutput string is not UTF-8"))?
            .to_owned();
        self.offset += end + 1;
        Ok(value)
    }
    fn finish(&self) -> Result<(), CoreError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(PostgresSqlDataPlane::unsupported(
                "pgoutput message contains trailing bytes",
            ))
        }
    }
}

impl PostgresSqlDataPlane {
    fn cancelled() -> CoreError {
        DATA_PLANE_ERRORS.classified(
            "DATA_CANCELLED",
            "PostgreSQL data-plane operation was cancelled",
            true,
            false,
        )
    }

    fn timeout_error() -> CoreError {
        DATA_PLANE_ERRORS.classified(
            "DATA_TRANSIENT",
            "PostgreSQL data-plane operation exceeded its deadline",
            true,
            false,
        )
    }

    fn transient_error() -> CoreError {
        DATA_PLANE_ERRORS.classified(
            "DATA_TRANSIENT",
            "PostgreSQL data-plane operation failed",
            true,
            false,
        )
    }

    fn egress_error() -> CoreError {
        DATA_PLANE_ERRORS.classified(
            "EGRESS_DENIED",
            "PostgreSQL destination is denied by Host egress policy",
            false,
            true,
        )
    }

    fn credential_error() -> CoreError {
        DATA_PLANE_ERRORS.classified(
            "DATA_CREDENTIAL",
            "PostgreSQL data-plane credential is unavailable",
            false,
            true,
        )
    }

    fn unsupported(message: &str) -> CoreError {
        DATA_PLANE_ERRORS.classified("DATA_UNSUPPORTED", message, false, true)
    }

    fn limit_error(message: &str) -> CoreError {
        DATA_PLANE_ERRORS.classified("BATCH_LIMIT_EXCEEDED", message, false, true)
    }

    fn conflict_error(message: &str) -> CoreError {
        DATA_PLANE_ERRORS.classified("DATA_CONFLICT", message, false, true)
    }

    fn retention_error(_policy: &RetentionPolicy) -> CoreError {
        DATA_PLANE_ERRORS.classified(
            "DATA_CONFLICT",
            "PostgreSQL logical replication slot no longer retains the required position",
            false,
            true,
        )
    }
}

#[cfg(test)]
#[path = "postgres_tests.rs"]
mod tests;
