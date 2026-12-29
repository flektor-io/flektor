use std::collections::{BTreeMap, BTreeSet};
use std::io::Error as ClippyStdIoError;
use std::io::Result as IoResult;
use std::io::{Read, Write};
use std::mem::take as MemTake;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::str::from_utf8;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::sleep as TimeSleep;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flektor_contracts::ports::{EgressAuthorizer, EgressPolicy, EgressRequest};
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, CapabilityDescriptor,
    CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
    CapabilityInvokerProvider, CapabilityProviderCatalog, CapabilityProviderIdentity,
    ConnectorError, ConnectorErrorKind, DataErrorClass, EGRESS_DENIED, OperatorError, SecretHandle,
    SecretHandleResolver, StaticConnectorPackage,
};
use metrics::counter;
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::cluster::{ClusterClient, ClusterClientBuilder};
use redis::cluster_async::ClusterConnection;
use redis::io::AsyncDNSResolver;
use redis::{
    AsyncConnectionConfig, Client, Cmd, ErrorKind, Pipeline, RedisError, RedisFuture, Script,
    TlsCertificates, Value as RedisValue,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_slice, from_str, from_value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, Notify, Semaphore};
use tokio::time::{Instant, timeout_at};
use url::Url;
use zeroize::Zeroizing;

use crate::package;
use crate::provider_cache::config::CacheCodecConfig;
use crate::provider_cache::definition::CACHE_CAPABILITY;

const PROVIDER_ID: &str = "flektor-provider-cache-redis";
const DEFAULT_TTL_MS: u64 = 3_600_000;
const MAX_TTL_MS: u64 = 2_592_000_000;
const DEFAULT_MAX_VALUE_BYTES: usize = 1_048_576;
const MAX_VALUE_BYTES: usize = 67_108_864;
const MAX_BINDINGS: usize = 128;
const MAX_CLUSTER_SEEDS: usize = 8;
const MAX_CLUSTER_NODES: usize = 64;
const MAX_CLUSTER_RETRIES: u32 = 3;
const MAX_CLUSTER_CONNECTION_ATTEMPTS: usize = 3;
// Redis refreshes slots after redirects and node failures; rebuild a cluster handle after this age.
const CLUSTER_TOPOLOGY_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const MAX_BINDING_BYTES: usize = 128;
const MAX_USER_KEY_BYTES: usize = 65_536;
const DEFAULT_MAX_BATCH_BYTES: usize = 8 * 1_048_576;
const MAX_BATCH_BYTES: usize = 64 * 1_048_576;
const MAX_NAMESPACES: usize = 64;
const MAX_COUNTER_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
const MAX_IN_FLIGHT: usize = 256;
const DEFAULT_IN_FLIGHT: usize = 32;
const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 3_000;
const DEFAULT_COMMAND_TIMEOUT_MS: u64 = 2_000;
const MAX_TIMEOUT_MS: u64 = 30_000;
const CLUSTER_EGRESS_DENIED: &str = "FLEKTOR_EGRESS_DENIED";
const CLUSTER_EGRESS_PIN_MISSING: &str = "FLEKTOR_EGRESS_PIN_MISSING";
const CLUSTER_NODE_LIMIT: &str = "FLEKTOR_CLUSTER_NODE_LIMIT";
const ENVELOPE_MAGIC: &[u8; 8] = b"FLKCACHE";
const ENVELOPE_HEADER_BYTES: usize = 52;
// Redis Cluster scripts use keys sharing the binding hash tag, keeping each script in one slot.
const READ_BOUNDED_SCRIPT: &str = r#"
local length = redis.call('STRLEN', KEYS[1])
if length == 0 and redis.call('EXISTS', KEYS[1]) == 0 then return false end
if length > tonumber(ARGV[1]) then return redis.error_reply('FLEKTOR_CACHE_LIMIT') end
return redis.call('GET', KEYS[1])
"#;
const REPAIR_IF_MATCH_SCRIPT: &str = r#"
local current = redis.call('GET', KEYS[1])
if current == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  return 1
end
return 0
"#;
const DELETE_IF_MATCH_SCRIPT: &str = r#"
local current = redis.call('GET', KEYS[1])
if current == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"#;
const SET_CLEAR_CACHE_SIDECARS_SCRIPT: &str = r#"
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
redis.call('DEL', KEYS[2], KEYS[3])
return 'OK'
"#;
const GET_OR_SET_CLEAR_CACHE_SIDECARS_SCRIPT: &str = r#"
local length = redis.call('STRLEN', KEYS[1])
if length > tonumber(ARGV[3]) then return redis.error_reply('FLEKTOR_CACHE_LIMIT') end
if redis.call('EXISTS', KEYS[1]) == 1 then
  return {1, redis.call('GET', KEYS[1])}
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
redis.call('DEL', KEYS[2], KEYS[3])
return {0, ARGV[1]}
"#;
const DELETE_CACHE_ENTRY_SCRIPT: &str = r#"
local existed = redis.call('EXISTS', KEYS[1])
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
return existed
"#;

mod redis_operations;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RedisCacheSettings {
    pub bindings: BTreeMap<String, CacheBinding>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct CacheBinding {
    #[serde(default = "default_topology")]
    pub topology: String,
    pub url_handle: String,
    #[serde(default)]
    pub seed_url_handles: Vec<String>,
    pub username_handle: Option<String>,
    pub password_handle: Option<String>,
    pub root_ca_handle: Option<String>,
    pub default_ttl_ms: u64,
    pub max_ttl_ms: u64,
    pub max_value_bytes: usize,
    pub max_batch_bytes: usize,
    pub max_in_flight: usize,
    pub connect_timeout_ms: u64,
    pub command_timeout_ms: u64,
    pub namespaces: Vec<String>,
}

impl Default for CacheBinding {
    fn default() -> Self {
        Self {
            topology: default_topology(),
            url_handle: String::new(),
            seed_url_handles: Vec::new(),
            username_handle: None,
            password_handle: None,
            root_ca_handle: None,
            default_ttl_ms: DEFAULT_TTL_MS,
            max_ttl_ms: MAX_TTL_MS,
            max_value_bytes: DEFAULT_MAX_VALUE_BYTES,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
            max_in_flight: DEFAULT_IN_FLIGHT,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            command_timeout_ms: DEFAULT_COMMAND_TIMEOUT_MS,
            namespaces: Vec::new(),
        }
    }
}

fn default_topology() -> String {
    "standalone".into()
}

impl RedisCacheSettings {
    pub fn from_value(value: Value) -> Result<Self, OperatorError> {
        let settings: Self =
            from_value(value).map_err(|_| DataErrorClass::Credential.into_operator_error())?;
        settings.validate()?;
        Ok(settings)
    }

    fn validate(&self) -> Result<(), OperatorError> {
        if self.bindings.is_empty() || self.bindings.len() > MAX_BINDINGS {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        for (name, binding) in &self.bindings {
            let valid_topology = matches!(binding.topology.as_str(), "standalone" | "cluster");
            if !valid_topology {
                return Err(DataErrorClass::Credential.into_operator_error());
            }
            if binding.topology == "cluster" && binding.seed_url_handles.len() >= MAX_CLUSTER_SEEDS
            {
                return Err(DataErrorClass::LimitExceeded.into_operator_error());
            }
            if binding.topology == "standalone" && !binding.seed_url_handles.is_empty() {
                return Err(DataErrorClass::Credential.into_operator_error());
            }
            if name.trim().is_empty()
                || name.len() > MAX_BINDING_BYTES
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
                || binding.default_ttl_ms == 0
                || binding.max_ttl_ms < binding.default_ttl_ms
                || binding.max_ttl_ms > MAX_TTL_MS
                || binding.max_value_bytes == 0
                || binding.max_value_bytes > MAX_VALUE_BYTES
                || binding.max_batch_bytes == 0
                || binding.max_batch_bytes > MAX_BATCH_BYTES
                || binding.max_in_flight == 0
                || binding.max_in_flight > MAX_IN_FLIGHT
                || binding.connect_timeout_ms == 0
                || binding.connect_timeout_ms > MAX_TIMEOUT_MS
                || binding.command_timeout_ms == 0
                || binding.command_timeout_ms > MAX_TIMEOUT_MS
                || binding.password_handle.is_none()
                || binding.namespaces.len() > MAX_NAMESPACES
                || binding.namespaces.iter().any(|namespace| {
                    namespace.trim().is_empty()
                        || namespace.len() > 128
                        || namespace.bytes().any(|byte| byte.is_ascii_control())
                })
            {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            let namespace_count = binding.namespaces.iter().collect::<BTreeSet<_>>().len();
            if namespace_count != binding.namespaces.len() {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            SecretHandle::parse(&binding.url_handle)?;
            for handle in &binding.seed_url_handles {
                SecretHandle::parse(handle)?;
            }
            if let Some(handle) = &binding.username_handle {
                SecretHandle::parse(handle)?;
            }
            if let Some(handle) = &binding.password_handle {
                SecretHandle::parse(handle)?;
            }
            if let Some(handle) = &binding.root_ca_handle {
                SecretHandle::parse(handle)?;
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct CacheCommand {
    operation: String,
    key: String,
    keys: Vec<String>,
    values: Vec<Value>,
    provider: Option<String>,
    value: Option<Value>,
    codec: Option<CacheCodecConfig>,
    ttl_ms: i64,
    delta: Option<i64>,
    min_value: Option<i64>,
    max_value: Option<i64>,
    expected_digest: Option<String>,
    namespace: Option<String>,
    effect_key: Option<String>,
    negative_cache_ttl_ms: Option<i64>,
    stale_for_ms: Option<i64>,
}

struct RedisCacheOperation<'a> {
    key: &'a str,
    keys: Vec<String>,
    key_bytes: Vec<usize>,
    namespace_key: Option<String>,
    binding: &'a CacheBinding,
    value: Option<Value>,
    values: Vec<Value>,
    delta: Option<i64>,
    min_value: Option<i64>,
    max_value: Option<i64>,
    expected_digest: Option<String>,
    effect_key: Option<String>,
    negative_cache_ttl_ms: Option<u64>,
    stale_for_ms: Option<u64>,
    operation: &'a str,
    codec: CacheCodec,
    ttl_ms: u64,
    deadline: Instant,
}

impl Default for CacheCommand {
    fn default() -> Self {
        Self {
            operation: "get".into(),
            key: String::new(),
            keys: Vec::new(),
            values: Vec::new(),
            provider: None,
            value: None,
            codec: None,
            ttl_ms: 0,
            delta: None,
            min_value: None,
            max_value: None,
            expected_digest: None,
            namespace: None,
            effect_key: None,
            negative_cache_ttl_ms: None,
            stale_for_ms: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct CacheCodec {
    compression: u8,
    encoding: u8,
    envelope: u8,
}

impl CacheCodec {
    fn from_config(config: Option<&CacheCodecConfig>) -> Result<Self, OperatorError> {
        let Some(config) = config else {
            return Ok(Self {
                compression: 0,
                encoding: 0,
                envelope: 0,
            });
        };
        config.validate()?;
        let compression = u8::from(config.compression.trim().eq_ignore_ascii_case("gzip"));
        let encoding = u8::from(config.encoding.trim().eq_ignore_ascii_case("base64"));
        let envelope = u8::from(config.envelope.trim().eq_ignore_ascii_case("data"));
        Ok(Self {
            compression,
            encoding,
            envelope,
        })
    }
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    max_bytes: usize,
    exceeded: bool,
}

impl BoundedBuffer {
    fn new(max_bytes: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(max_bytes.min(8 * 1024)),
            max_bytes,
            exceeded: false,
        }
    }
}

impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> IoResult<usize> {
        if bytes.len() > self.max_bytes.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(ClippyStdIoError::other(
                "cache value exceeds configured limit",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

struct StoredEnvelope;

impl StoredEnvelope {
    fn encode(
        value: &Value,
        codec: CacheCodec,
        max_bytes: usize,
    ) -> Result<Vec<u8>, OperatorError> {
        let max_body_bytes = max_bytes.saturating_sub(ENVELOPE_HEADER_BYTES);
        let mut raw = BoundedBuffer::new(max_body_bytes);
        if codec.envelope == 1 {
            raw.write_all(b"{\"data\":")
                .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
        }
        serde_json::to_writer(&mut raw, value).map_err(|_| {
            if raw.exceeded {
                DataErrorClass::LimitExceeded.into_operator_error()
            } else {
                DataErrorClass::Unsupported.into_operator_error()
            }
        })?;
        if codec.envelope == 1 {
            raw.write_all(b"}")
                .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
        }
        let compressed = if codec.compression == 1 {
            let mut encoder = GzEncoder::new(
                BoundedBuffer::new(max_body_bytes),
                flate2::Compression::default(),
            );
            encoder
                .write_all(&raw.bytes)
                .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
            let compressed = encoder
                .finish()
                .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
            compressed.bytes
        } else {
            raw.bytes
        };
        let body = if codec.encoding == 1 {
            let encoded_len = compressed
                .len()
                .checked_add(2)
                .and_then(|length| length.checked_div(3))
                .and_then(|length| length.checked_mul(4))
                .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
            if encoded_len > max_bytes.saturating_sub(ENVELOPE_HEADER_BYTES) {
                return Err(DataErrorClass::LimitExceeded.into_operator_error());
            }
            let mut encoded = vec![0; encoded_len];
            let written = BASE64_STANDARD
                .encode_slice(compressed, &mut encoded)
                .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
            encoded.truncate(written);
            encoded
        } else {
            compressed
        };
        let envelope_len = ENVELOPE_HEADER_BYTES
            .checked_add(body.len())
            .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
        if envelope_len > max_bytes {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let digest = Sha256::digest(&body);
        let mut stored = Vec::with_capacity(envelope_len);
        stored.extend_from_slice(ENVELOPE_MAGIC);
        stored.extend_from_slice(&[1, codec.compression, codec.encoding, codec.envelope]);
        stored.extend_from_slice(&(body.len() as u64).to_be_bytes());
        stored.extend_from_slice(&digest);
        stored.extend_from_slice(&body);
        Ok(stored)
    }

    fn decode(stored: &[u8], max_bytes: usize) -> Result<Value, OperatorError> {
        if stored.len() < ENVELOPE_HEADER_BYTES
            || stored.len() > max_bytes
            || &stored[..8] != ENVELOPE_MAGIC
            || stored[8] != 1
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let codec = CacheCodec {
            compression: stored[9],
            encoding: stored[10],
            envelope: stored[11],
        };
        if codec.compression > 1 || codec.encoding > 1 || codec.envelope > 1 {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let length = u64::from_be_bytes(
            stored[12..20]
                .try_into()
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
        );
        let body = &stored[ENVELOPE_HEADER_BYTES..];
        if usize::try_from(length).ok() != Some(body.len()) {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let digest = Sha256::digest(body);
        if digest.as_slice() != &stored[20..ENVELOPE_HEADER_BYTES] {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let encoded = if codec.encoding == 1 {
            BASE64_STANDARD
                .decode(body)
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?
        } else {
            body.to_vec()
        };
        let decoded = if codec.compression == 1 {
            let decoder = GzDecoder::new(encoded.as_slice());
            let mut output = Vec::new();
            decoder
                .take(max_bytes.saturating_add(1) as u64)
                .read_to_end(&mut output)
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
            if output.len() > max_bytes {
                return Err(DataErrorClass::LimitExceeded.into_operator_error());
            }
            output
        } else {
            encoded
        };
        let value: Value = from_str(
            from_utf8(&decoded).map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
        )
        .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        if codec.envelope == 1 {
            return value
                .as_object()
                .and_then(|object| object.get("data"))
                .cloned()
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error());
        }
        Ok(value)
    }
}

struct CacheAdmission {
    accepting: AtomicBool,
    active: AtomicUsize,
    drained: Notify,
}

impl CacheAdmission {
    fn new() -> Self {
        Self {
            accepting: AtomicBool::new(true),
            active: AtomicUsize::new(0),
            drained: Notify::new(),
        }
    }

    fn enter(&self) -> Result<CacheAdmissionPermit<'_>, OperatorError> {
        if !self.accepting.load(Ordering::Acquire) {
            return Err(DataErrorClass::Transient.into_operator_error());
        }
        self.active.fetch_add(1, Ordering::AcqRel);
        if !self.accepting.load(Ordering::Acquire) {
            self.release();
            return Err(DataErrorClass::Transient.into_operator_error());
        }
        Ok(CacheAdmissionPermit { admission: self })
    }

    fn release(&self) {
        if self.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drained.notify_waiters();
        }
    }

    async fn drain(&self, grace: Duration) -> Result<(), OperatorError> {
        self.accepting.store(false, Ordering::Release);
        let deadline = Instant::now() + grace;
        while self.active.load(Ordering::Acquire) != 0 {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.active.load(Ordering::Acquire) == 0 {
                break;
            }
            timeout_at(deadline, notified)
                .await
                .map_err(|_| DataErrorClass::Timeout.into_operator_error())?;
        }
        Ok(())
    }
}

struct CacheAdmissionPermit<'a> {
    admission: &'a CacheAdmission,
}

impl Drop for CacheAdmissionPermit<'_> {
    fn drop(&mut self) {
        self.admission.release();
    }
}

struct BindingConnection {
    current: Mutex<Option<(Vec<u8>, Arc<PinnedConnectionManager>)>>,
    in_flight: Arc<Semaphore>,
}

struct PinnedConnectionManager {
    client: RedisClient,
    current: Mutex<Option<(RedisConnection, Instant)>>,
}

impl PinnedConnectionManager {
    fn new(client: RedisClient) -> Self {
        Self {
            client,
            current: Mutex::new(None),
        }
    }

    async fn connect(&self) -> Result<RedisConnection, OperatorError> {
        self.client.connect().await
    }

    async fn connection(&self, deadline: Instant) -> Result<RedisConnection, OperatorError> {
        let mut current = self.current.lock().await;
        if let Some((connection, refreshed_at)) = current.as_ref()
            && (!self.client.is_cluster()
                || refreshed_at.elapsed() < CLUSTER_TOPOLOGY_REFRESH_INTERVAL)
        {
            self.client.ensure_authorized()?;
            return Ok(connection.clone());
        }
        *current = None;
        let mut backoff = Duration::from_millis(25);
        loop {
            match timeout_at(deadline, self.connect()).await {
                Err(_) => return Err(DataErrorClass::Timeout.into_operator_error()),
                Ok(Ok(connection)) => {
                    *current = Some((connection.clone(), Instant::now()));
                    return Ok(connection);
                }
                Ok(Err(error)) if error.code == "DATA_TRANSIENT" && Instant::now() < deadline => {
                    if timeout_at(deadline, TimeSleep(backoff)).await.is_err() {
                        return Err(DataErrorClass::Timeout.into_operator_error());
                    }
                    backoff = backoff.saturating_mul(2).min(Duration::from_millis(250));
                }
                Ok(Err(error)) => return Err(error),
            }
        }
    }

    async fn reconnect(&self) -> Result<(), OperatorError> {
        *self.current.lock().await = None;
        let connection = self.connect().await?;
        *self.current.lock().await = Some((connection, Instant::now()));
        Ok(())
    }
}

#[derive(Clone)]
enum RedisClient {
    Standalone {
        client: Client,
        resolver: AuthorizedDnsResolver,
        connect_timeout: Duration,
        command_timeout: Duration,
    },
    Cluster {
        client: ClusterClient,
        resolver: ClusterNodeResolver,
    },
}

impl RedisClient {
    async fn connect(&self) -> Result<RedisConnection, OperatorError> {
        match self {
            Self::Standalone {
                client,
                resolver,
                connect_timeout,
                command_timeout,
            } => {
                let config = AsyncConnectionConfig::new()
                    .set_connection_timeout(Some(*connect_timeout))
                    .set_response_timeout(Some(*command_timeout))
                    .set_dns_resolver(resolver.clone());
                client
                    .get_multiplexed_async_connection_with_config(&config)
                    .await
                    .map(RedisConnection::Standalone)
                    .map_err(RedisCacheProvider::map_redis_error)
            }
            Self::Cluster { client, resolver } => {
                let connection = client
                    .get_async_connection()
                    .await
                    .map_err(RedisCacheProvider::map_redis_error)?;
                resolver.ensure_authorized()?;
                Ok(RedisConnection::Cluster(connection))
            }
        }
    }

    fn is_cluster(&self) -> bool {
        matches!(self, Self::Cluster { .. })
    }

    fn ensure_authorized(&self) -> Result<(), OperatorError> {
        match self {
            Self::Standalone { .. } => Ok(()),
            Self::Cluster { resolver, .. } => resolver.ensure_authorized(),
        }
    }
}

#[derive(Clone)]
enum RedisConnection {
    Standalone(MultiplexedConnection),
    Cluster(ClusterConnection),
}

impl ConnectionLike for RedisConnection {
    fn req_packed_command<'a>(&'a mut self, command: &'a Cmd) -> RedisFuture<'a, RedisValue> {
        match self {
            Self::Standalone(connection) => connection.req_packed_command(command),
            Self::Cluster(connection) => connection.req_packed_command(command),
        }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<RedisValue>> {
        match self {
            Self::Standalone(connection) => connection.req_packed_commands(pipeline, offset, count),
            Self::Cluster(connection) => connection.req_packed_commands(pipeline, offset, count),
        }
    }

    fn get_db(&self) -> i64 {
        match self {
            Self::Standalone(connection) => connection.get_db(),
            Self::Cluster(connection) => connection.get_db(),
        }
    }
}

impl BindingConnection {
    fn new(max_in_flight: usize) -> Self {
        Self {
            current: Mutex::new(None),
            in_flight: Arc::new(Semaphore::new(max_in_flight)),
        }
    }
}

struct ConnectionRegistry {
    bindings: Mutex<BTreeMap<String, Arc<BindingConnection>>>,
}

impl ConnectionRegistry {
    fn new() -> Self {
        Self {
            bindings: Mutex::new(BTreeMap::new()),
        }
    }

    async fn state(&self, name: &str, max_in_flight: usize) -> Arc<BindingConnection> {
        let mut bindings = self.bindings.lock().await;
        Arc::clone(
            bindings
                .entry(name.to_owned())
                .or_insert_with(|| Arc::new(BindingConnection::new(max_in_flight))),
        )
    }

    async fn close(&self) {
        let bindings = {
            let mut bindings = self.bindings.lock().await;
            MemTake(&mut *bindings).into_values().collect::<Vec<_>>()
        };
        drop(bindings);
    }
}

#[derive(Clone)]
enum AuthorizedDnsResolver {
    Standalone {
        host: String,
        port: u16,
        addresses: Vec<SocketAddr>,
    },
    Cluster(ClusterNodeResolver),
}

#[derive(Clone)]
struct ClusterNodeResolver {
    authorizer: Arc<dyn EgressAuthorizer>,
    nodes: Arc<Mutex<BTreeSet<(String, u16)>>>,
    denied: Arc<AtomicBool>,
}

impl ClusterNodeResolver {
    fn new(authorizer: Arc<dyn EgressAuthorizer>) -> Self {
        Self {
            authorizer,
            nodes: Arc::new(Mutex::new(BTreeSet::new())),
            denied: Arc::new(AtomicBool::new(false)),
        }
    }

    fn ensure_authorized(&self) -> Result<(), OperatorError> {
        if self.denied.load(Ordering::Acquire) {
            Err(RedisCacheProvider::egress_denied())
        } else {
            Ok(())
        }
    }

    fn redis_error(marker: &'static str) -> RedisError {
        RedisError::from((
            ErrorKind::InvalidClientConfig,
            "Redis cluster destination is unavailable",
            marker.to_owned(),
        ))
    }

    async fn resolve(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Box<dyn Iterator<Item = SocketAddr> + Send>, RedisError> {
        if self.denied.load(Ordering::Acquire) {
            return Err(Self::redis_error(CLUSTER_EGRESS_DENIED));
        }
        if host.trim().is_empty() || port == 0 {
            return Err(Self::redis_error(CLUSTER_EGRESS_PIN_MISSING));
        }
        let mut url = Url::parse("rediss://127.0.0.1")
            .map_err(|_| Self::redis_error(CLUSTER_EGRESS_PIN_MISSING))?;
        url.set_host(Some(host))
            .map_err(|_| Self::redis_error(CLUSTER_EGRESS_PIN_MISSING))?;
        url.set_port(Some(port))
            .map_err(|_| Self::redis_error(CLUSTER_EGRESS_PIN_MISSING))?;
        let authorized = match self
            .authorizer
            .authorize(EgressRequest::new(url, "CONNECT"))
            .await
        {
            Ok(authorized) => authorized,
            Err(_) => {
                self.denied.store(true, Ordering::Release);
                return Err(Self::redis_error(CLUSTER_EGRESS_DENIED));
            }
        };
        let addresses = authorized
            .addresses()
            .iter()
            .copied()
            .map(|address| SocketAddr::new(address, port))
            .collect::<Vec<_>>();
        if addresses.is_empty() {
            return Err(Self::redis_error(CLUSTER_EGRESS_PIN_MISSING));
        }
        let canonical_host = host
            .trim_matches(['[', ']'])
            .trim_end_matches('.')
            .to_ascii_lowercase();
        let mut nodes = self.nodes.lock().await;
        if !nodes.contains(&(canonical_host.clone(), port)) && nodes.len() >= MAX_CLUSTER_NODES {
            return Err(Self::redis_error(CLUSTER_NODE_LIMIT));
        }
        nodes.insert((canonical_host, port));
        drop(nodes);
        Ok(Box::new(addresses.into_iter()))
    }
}

impl AsyncDNSResolver for AuthorizedDnsResolver {
    fn resolve<'a, 'b: 'a>(
        &'a self,
        host: &'b str,
        port: u16,
    ) -> RedisFuture<'a, Box<dyn Iterator<Item = SocketAddr> + Send + 'a>> {
        Box::pin(async move {
            match self {
                Self::Standalone {
                    host: authorized_host,
                    port: authorized_port,
                    addresses,
                } => {
                    if !host.eq_ignore_ascii_case(authorized_host) || port != *authorized_port {
                        return Err(RedisError::from((
                            ErrorKind::InvalidClientConfig,
                            "Redis reconnect destination differs from the authorized origin",
                        )));
                    }
                    Ok(Box::new(addresses.iter().copied())
                        as Box<dyn Iterator<Item = SocketAddr> + Send + 'a>)
                }
                Self::Cluster(resolver) => resolver.resolve(host, port).await,
            }
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RedisTopology {
    Standalone,
    Cluster,
}

struct ResolvedEndpoint {
    url: Url,
    addresses: Vec<SocketAddr>,
}

struct ResolvedBinding {
    topology: RedisTopology,
    endpoints: Vec<ResolvedEndpoint>,
    username: Option<Zeroizing<String>>,
    password: Option<Zeroizing<String>>,
    root_ca: Option<Zeroizing<Vec<u8>>>,
    egress_authorizer: Arc<dyn EgressAuthorizer>,
    fingerprint: Vec<u8>,
}

pub struct RedisCacheProvider {
    settings: RedisCacheSettings,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Arc<dyn EgressAuthorizer>,
    connections: ConnectionRegistry,
    admission: CacheAdmission,
}

impl RedisCacheProvider {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
    ) -> Result<Self, OperatorError> {
        Ok(Self {
            settings: RedisCacheSettings::from_value(settings)?,
            secrets,
            egress,
            connections: ConnectionRegistry::new(),
            admission: CacheAdmission::new(),
        })
    }

    pub fn configured_package(settings: Value) -> Result<StaticConnectorPackage, OperatorError> {
        RedisCacheSettings::from_value(settings)?;
        Ok(package())
    }

    pub fn into_capability_provider(
        self: Arc<Self>,
    ) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(Self::capability_catalog()?, self)
    }

    pub fn quiesce(&self) {
        self.admission.accepting.store(false, Ordering::Release);
    }

    pub async fn shutdown(&self, grace: Duration) -> Result<(), OperatorError> {
        self.admission.drain(grace).await?;
        self.connections.close().await;
        Ok(())
    }

    async fn invoke_request(
        &self,
        capability: &str,
        input: Value,
        context: Option<&CapabilityInvocationContext>,
    ) -> Result<Value, OperatorError> {
        if capability != CACHE_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        let _active = self.admission.enter()?;
        let command: CacheCommand =
            from_value(input).map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        let operation = command.operation.trim().to_ascii_lowercase();
        if !matches!(
            operation.as_str(),
            "get"
                | "set"
                | "delete"
                | "exists"
                | "get_or_set"
                | "increment"
                | "decrement"
                | "get_counter"
                | "set_if_absent"
                | "compare_and_set"
                | "mget"
                | "mset"
                | "mdelete"
                | "ttl"
                | "touch"
                | "invalidate_namespace"
                | "get_stale"
                | "set_negative"
                | "release_refresh"
        ) {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let batch = matches!(operation.as_str(), "mget" | "mset" | "mdelete");
        if (batch
            && (command.keys.is_empty()
                || command.keys.len() > MAX_IN_FLIGHT
                || command.keys.iter().any(|key| {
                    key.is_empty() || key.len() > MAX_USER_KEY_BYTES || key.contains('\0')
                })
                || (operation == "mset" && command.values.len() != command.keys.len())
                || (operation != "mset" && !command.values.is_empty())))
            || (!batch
                && operation != "invalidate_namespace"
                && (command.key.is_empty()
                    || command.key.len() > MAX_USER_KEY_BYTES
                    || command.key.contains('\0')))
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        if command
            .effect_key
            .as_ref()
            .is_some_and(|effect_key| effect_key.is_empty() || effect_key.len() > 512)
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let (binding_name, binding) = self.binding(command.provider.as_deref())?;
        if command
            .namespace
            .as_ref()
            .is_some_and(|namespace| !binding.namespaces.contains(namespace))
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        if operation == "invalidate_namespace" && command.namespace.is_none() {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        if operation == "compare_and_set" && command.expected_digest.is_none() {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        if matches!(operation.as_str(), "set_if_absent" | "compare_and_set")
            && command.value.is_none()
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        if batch && command.keys.len() > binding.max_in_flight {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let codec = CacheCodec::from_config(command.codec.as_ref())?;
        let deadline = Self::deadline(context, binding.command_timeout_ms)?;
        let result = match timeout_at(
            deadline,
            self.invoke_with_binding(
                binding_name,
                binding,
                command,
                &operation,
                codec,
                deadline,
                context,
            ),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(DataErrorClass::Timeout.into_operator_error()),
        };
        let outcome = match &result {
            Ok(value) if value.get("conflict").and_then(Value::as_bool) == Some(true) => "conflict",
            Ok(value) if value.get("hit").and_then(Value::as_bool) == Some(true) => "hit",
            Ok(value) if value.get("hit").and_then(Value::as_bool) == Some(false) => "miss",
            Ok(_) => "success",
            Err(_) => "error",
        };
        Self::record_operation(Self::metric_operation(&operation), outcome);
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "These explicit invocation fields configure separate binding, operation, deadline, and caller-context policies."
    )]
    async fn invoke_with_binding(
        &self,
        binding_name: &str,
        binding: &CacheBinding,
        command: CacheCommand,
        operation: &str,
        codec: CacheCodec,
        deadline: Instant,
        context: Option<&CapabilityInvocationContext>,
    ) -> Result<Value, OperatorError> {
        let resolved = self.resolve_binding_with_context(binding, context).await?;
        let state = self
            .connections
            .state(binding_name, binding.max_in_flight)
            .await;
        let mut current = state.current.lock().await;
        let manager = if current
            .as_ref()
            .is_some_and(|(fingerprint, _)| *fingerprint == resolved.fingerprint)
        {
            current
                .as_ref()
                .map(|(_, manager)| manager.clone())
                .ok_or_else(|| DataErrorClass::Internal.into_operator_error())?
        } else {
            let client = resolved.client(
                Duration::from_millis(binding.connect_timeout_ms),
                Duration::from_millis(binding.command_timeout_ms),
                binding.max_in_flight,
            )?;
            let manager = Arc::new(PinnedConnectionManager::new(client));
            *current = Some((resolved.fingerprint.clone(), manager.clone()));
            manager
        };
        drop(current);
        let permit_count = if matches!(operation, "mget" | "mset" | "mdelete") {
            command.keys.len()
        } else {
            1
        };
        let permit_count = u32::try_from(permit_count)
            .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
        let permit = timeout_at(
            deadline,
            Arc::clone(&state.in_flight).acquire_many_owned(permit_count),
        )
        .await
        .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
        .map_err(|_| DataErrorClass::Transient.into_operator_error())?;
        let mut connection = timeout_at(deadline, manager.connection(deadline))
            .await
            .map_err(|_| DataErrorClass::Timeout.into_operator_error())??;
        let namespace_key = command
            .namespace
            .as_deref()
            .map(|namespace| Self::namespace_key(binding_name, namespace));
        let generation = if namespace_key.is_some() && operation != "invalidate_namespace" {
            let key = namespace_key.as_deref().unwrap_or_default();
            let generation: Option<String> = timeout_at(
                deadline,
                redis::cmd("GET").arg(key).query_async(&mut connection),
            )
            .await
            .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
            .map_err(Self::map_redis_error)?;
            generation
                .map(|value| value.parse::<u64>())
                .transpose()
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?
        } else {
            None
        };
        let with_generation = |key: &str| {
            let base = if matches!(operation, "increment" | "decrement" | "get_counter") {
                Self::counter_key(binding_name, key)
            } else {
                Self::key(binding_name, key)
            };
            match (namespace_key.is_some(), generation) {
                (true, Some(generation)) => format!("{base}:g:{generation}"),
                (true, None) => format!("{base}:g:0"),
                (false, _) => base,
            }
        };
        let redis_key = if operation == "invalidate_namespace" {
            namespace_key.clone().unwrap_or_default()
        } else {
            with_generation(&command.key)
        };
        let redis_keys = command
            .keys
            .iter()
            .map(|key| with_generation(key))
            .collect();
        let ttl_ms = if operation == "set" && command.stale_for_ms.is_some() {
            let base = if command.ttl_ms <= 0 {
                binding.default_ttl_ms
            } else {
                command.ttl_ms as u64
            };
            let stale = command.stale_for_ms.unwrap_or_default() as u64;
            let combined = base
                .checked_add(stale)
                .and_then(|ttl| i64::try_from(ttl).ok())
                .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
            Self::ttl(binding, combined)?
        } else if matches!(
            operation,
            "set"
                | "get_or_set"
                | "set_if_absent"
                | "compare_and_set"
                | "increment"
                | "decrement"
                | "mset"
                | "touch"
        ) {
            Self::ttl(binding, command.ttl_ms)?
        } else if operation == "set_negative" {
            let requested = command
                .negative_cache_ttl_ms
                .filter(|ttl| *ttl > 0)
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            Self::ttl(binding, requested)?
        } else if operation == "get_stale" {
            if command
                .negative_cache_ttl_ms
                .is_some_and(|ttl| ttl <= 0 || ttl as u64 > binding.max_ttl_ms)
                || command
                    .stale_for_ms
                    .is_some_and(|ttl| ttl <= 0 || ttl as u64 > binding.max_ttl_ms)
            {
                return Err(DataErrorClass::LimitExceeded.into_operator_error());
            }
            binding.default_ttl_ms
        } else if operation == "invalidate_namespace" {
            binding.max_ttl_ms
        } else {
            binding.default_ttl_ms
        };
        let mut value = self
            .execute_command(
                &mut connection,
                RedisCacheOperation {
                    key: &redis_key,
                    keys: redis_keys,
                    key_bytes: command.keys.iter().map(String::len).collect(),
                    namespace_key,
                    binding,
                    value: command.value,
                    values: command.values,
                    delta: command.delta,
                    min_value: command.min_value,
                    max_value: command.max_value,
                    expected_digest: command.expected_digest,
                    effect_key: command.effect_key,
                    negative_cache_ttl_ms: command.negative_cache_ttl_ms.map(|ttl| ttl as u64),
                    stale_for_ms: command.stale_for_ms.map(|ttl| ttl as u64),
                    operation,
                    codec,
                    ttl_ms,
                    deadline,
                },
            )
            .await;
        if let Err(error) = manager.client.ensure_authorized() {
            value = Err(error);
        }
        if value
            .as_ref()
            .is_err_and(|error| matches!(error.code.as_str(), "DATA_TRANSIENT" | "DATA_TIMEOUT"))
            && Instant::now() < deadline
        {
            let _ = timeout_at(deadline, manager.reconnect()).await;
        }
        drop(permit);
        value
    }

    #[cfg(test)]
    async fn resolve_binding(
        &self,
        binding: &CacheBinding,
    ) -> Result<ResolvedBinding, OperatorError> {
        self.resolve_binding_with_context(binding, None).await
    }

    async fn resolve_binding_with_context(
        &self,
        binding: &CacheBinding,
        context: Option<&CapabilityInvocationContext>,
    ) -> Result<ResolvedBinding, OperatorError> {
        let topology = match binding.topology.as_str() {
            "standalone" => RedisTopology::Standalone,
            "cluster" => RedisTopology::Cluster,
            _ => return Err(DataErrorClass::Unsupported.into_operator_error()),
        };
        let username = binding
            .username_handle
            .as_deref()
            .map(|handle| Self::resolve_text_handle(handle, self.secrets.as_ref()))
            .transpose()?;
        let password = binding
            .password_handle
            .as_deref()
            .map(|handle| Self::resolve_text_handle(handle, self.secrets.as_ref()))
            .transpose()?;
        let root_ca = binding
            .root_ca_handle
            .as_deref()
            .map(|handle| Self::resolve_handle(handle, self.secrets.as_ref()))
            .transpose()?;
        if root_ca
            .as_ref()
            .is_some_and(|certificate| certificate.len() > 1_048_576)
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        // Each invocation needs its own tenant policy snapshot for seed and redirect checks.
        let authorizer = if let Some(context) =
            context.filter(|context| !context.egress_policy_json.is_empty())
        {
            let policy: EgressPolicy =
                from_slice(&context.egress_policy_json).map_err(|_| Self::egress_denied())?;
            self.egress
                .for_policy(&policy)
                .ok_or_else(Self::egress_denied)?
        } else {
            self.egress
                .snapshot_for_invocation()
                .unwrap_or_else(|| Arc::clone(&self.egress))
        };
        let mut handles = Vec::with_capacity(1 + binding.seed_url_handles.len());
        handles.push(binding.url_handle.as_str());
        handles.extend(binding.seed_url_handles.iter().map(String::as_str));
        let mut endpoints = Vec::with_capacity(handles.len());
        let mut endpoint_keys = BTreeSet::new();
        for handle in handles {
            let endpoint_secret = Self::resolve_handle(handle, self.secrets.as_ref())?;
            if endpoint_secret.len() > 4_096 {
                return Err(DataErrorClass::LimitExceeded.into_operator_error());
            }
            let endpoint_text = from_utf8(&endpoint_secret)
                .map_err(|_| DataErrorClass::Credential.into_operator_error())?;
            let endpoint = Url::parse(endpoint_text)
                .map_err(|_| DataErrorClass::Credential.into_operator_error())?;
            if endpoint.scheme() != "rediss"
                || endpoint.host_str().is_none_or(str::is_empty)
                || !endpoint.username().is_empty()
                || endpoint.password().is_some()
                || endpoint.query().is_some()
                || endpoint.fragment().is_some()
                || (!endpoint.path().is_empty()
                    && endpoint.path() != "/"
                    && endpoint.path().strip_prefix('/').is_none_or(|database| {
                        database.parse::<u16>().map_or(true, |index| index > 255)
                    }))
            {
                return Err(DataErrorClass::Credential.into_operator_error());
            }
            let database = endpoint.path().trim_matches('/');
            if topology == RedisTopology::Cluster && !database.is_empty() && database != "0" {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            let port = endpoint.port().unwrap_or(6379);
            let host = endpoint.host_str().unwrap_or_default().to_ascii_lowercase();
            if !endpoint_keys.insert((host, port)) {
                continue;
            }
            let mut egress_url = endpoint.clone();
            egress_url
                .set_username("")
                .map_err(|_| Self::egress_denied())?;
            egress_url
                .set_password(None)
                .map_err(|_| Self::egress_denied())?;
            let authorized = authorizer
                .authorize(EgressRequest::new(egress_url, "CONNECT"))
                .await
                .map_err(|_| Self::egress_denied())?;
            let literal_ip = endpoint
                .host_str()
                .and_then(|host| host.parse::<IpAddr>().ok());
            let addresses = if let Some(address) = literal_ip {
                vec![SocketAddr::new(address, port)]
            } else {
                authorized
                    .addresses()
                    .iter()
                    .copied()
                    .map(|address| SocketAddr::new(address, port))
                    .collect::<Vec<_>>()
            };
            if addresses.is_empty() {
                return Err(Self::egress_pin_missing());
            }
            endpoints.push(ResolvedEndpoint {
                url: endpoint,
                addresses,
            });
            drop(endpoint_secret);
        }
        let mut hasher = Sha256::new();
        hasher.update(match topology {
            RedisTopology::Standalone => b"standalone".as_slice(),
            RedisTopology::Cluster => b"cluster".as_slice(),
        });
        for endpoint in &endpoints {
            hasher.update(endpoint.url.as_str().as_bytes());
            for address in &endpoint.addresses {
                match address.ip() {
                    IpAddr::V4(address) => hasher.update(address.octets()),
                    IpAddr::V6(address) => hasher.update(address.octets()),
                }
                hasher.update(address.port().to_be_bytes());
            }
        }
        if let Some(username) = &username {
            hasher.update(username.as_bytes());
        }
        if let Some(password) = &password {
            hasher.update(password.as_bytes());
        }
        if let Some(root_ca) = &root_ca {
            hasher.update(root_ca.as_slice());
        }
        let fingerprint = hasher.finalize().to_vec();
        Ok(ResolvedBinding {
            topology,
            endpoints,
            username,
            password,
            root_ca,
            egress_authorizer: authorizer,
            fingerprint,
        })
    }

    fn resolve_handle(
        handle: &str,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<Zeroizing<Vec<u8>>, OperatorError> {
        SecretHandle::parse(handle)?
            .resolve(secrets)
            .map(Zeroizing::new)
    }

    fn resolve_text_handle(
        handle: &str,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<Zeroizing<String>, OperatorError> {
        let bytes = Self::resolve_handle(handle, secrets)?;
        let value =
            from_utf8(&bytes).map_err(|_| DataErrorClass::Credential.into_operator_error())?;
        if value.is_empty() || value.bytes().any(|byte| byte.is_ascii_control()) {
            return Err(DataErrorClass::Credential.into_operator_error());
        }
        Ok(Zeroizing::new(value.to_owned()))
    }

    fn binding(&self, requested: Option<&str>) -> Result<(&str, &CacheBinding), OperatorError> {
        if let Some(name) = requested.filter(|name| !name.trim().is_empty()) {
            return self
                .settings
                .bindings
                .get_key_value(name)
                .map(|(name, binding)| (name.as_str(), binding))
                .ok_or_else(|| DataErrorClass::Credential.into_operator_error());
        }
        if self.settings.bindings.len() == 1 {
            return self
                .settings
                .bindings
                .first_key_value()
                .map(|(name, binding)| (name.as_str(), binding))
                .ok_or_else(|| DataErrorClass::Internal.into_operator_error());
        }
        Err(DataErrorClass::Credential.into_operator_error())
    }

    fn key(binding: &str, user_key: &str) -> String {
        let key_part = if user_key.len() > 512 {
            format!(
                "sha256:{}",
                hex::encode(Sha256::digest(user_key.as_bytes()))
            )
        } else {
            format!("key:{user_key}")
        };
        format!("flektor:cache:v1:{binding}:{key_part}")
    }

    fn namespace_key(binding: &str, namespace: &str) -> String {
        let digest = hex::encode(Sha256::digest(namespace.as_bytes()));
        format!("flektor:cache:v1:{binding}:namespace:{digest}:generation")
    }

    fn counter_key(binding: &str, user_key: &str) -> String {
        let key_part = if user_key.len() > 512 {
            format!(
                "sha256:{}",
                hex::encode(Sha256::digest(user_key.as_bytes()))
            )
        } else {
            format!("key:{user_key}")
        };
        format!("flektor:cache:v1:{binding}:counter:{key_part}")
    }

    fn ttl(binding: &CacheBinding, requested: i64) -> Result<u64, OperatorError> {
        let ttl = if requested <= 0 {
            binding.default_ttl_ms
        } else {
            requested as u64
        };
        if ttl == 0 || ttl > binding.max_ttl_ms || ttl > MAX_TTL_MS {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        Ok(ttl)
    }

    fn deadline(
        context: Option<&CapabilityInvocationContext>,
        command_timeout_ms: u64,
    ) -> Result<Instant, OperatorError> {
        let configured = Instant::now()
            .checked_add(Duration::from_millis(command_timeout_ms))
            .ok_or_else(|| DataErrorClass::Timeout.into_operator_error())?;
        let Some(deadline_ms) = context.and_then(|context| context.deadline_unix_ms) else {
            return Ok(configured);
        };
        let requested = UNIX_EPOCH
            .checked_add(Duration::from_millis(deadline_ms))
            .and_then(|deadline| deadline.duration_since(SystemTime::now()).ok())
            .and_then(|remaining| Instant::now().checked_add(remaining))
            .ok_or_else(|| DataErrorClass::Timeout.into_operator_error())?;
        Ok(configured.min(requested))
    }

    async fn execute_command(
        &self,
        manager: &mut RedisConnection,
        command: RedisCacheOperation<'_>,
    ) -> Result<Value, OperatorError> {
        if !matches!(
            command.operation,
            "get" | "exists" | "delete" | "set" | "get_or_set"
        ) {
            return redis_operations::execute(self, manager, command).await;
        }
        let RedisCacheOperation {
            key,
            binding,
            value,
            operation,
            codec,
            ttl_ms,
            deadline,
            ..
        } = command;
        match operation {
            "get" => {
                self.get(manager, key, binding.max_value_bytes, deadline)
                    .await
            }
            "exists" => {
                let exists: bool =
                    timeout_at(deadline, redis::cmd("EXISTS").arg(key).query_async(manager))
                        .await
                        .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
                        .map_err(Self::map_redis_error)?;
                Ok(json!({"exists": exists}))
            }
            "delete" => {
                let deleted: u64 = timeout_at(
                    deadline,
                    Script::new(DELETE_CACHE_ENTRY_SCRIPT)
                        .key(key)
                        .key(redis_operations::sidecar_key(key, "negative"))
                        .key(redis_operations::sidecar_key(key, "refresh"))
                        .invoke_async(manager),
                )
                .await
                .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
                .map_err(Self::map_redis_error)?;
                Ok(json!({"deleted": deleted != 0}))
            }
            "set" => {
                let value =
                    value.ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                let encoded = StoredEnvelope::encode(&value, codec, binding.max_value_bytes)?;
                Self::set(manager, key, &encoded, ttl_ms, deadline).await?;
                Ok(json!({"stored": true}))
            }
            "get_or_set" => {
                let value =
                    value.ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                let encoded = StoredEnvelope::encode(&value, codec, binding.max_value_bytes)?;
                let response: (i64, Vec<u8>) = timeout_at(
                    deadline,
                    Script::new(GET_OR_SET_CLEAR_CACHE_SIDECARS_SCRIPT)
                        .key(key)
                        .key(redis_operations::sidecar_key(key, "negative"))
                        .key(redis_operations::sidecar_key(key, "refresh"))
                        .arg(&encoded)
                        .arg(ttl_ms)
                        .arg(binding.max_value_bytes)
                        .invoke_async(manager),
                )
                .await
                .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
                .map_err(Self::map_redis_error)?;
                let (existing, bytes) = response;
                match StoredEnvelope::decode(&bytes, binding.max_value_bytes) {
                    Ok(value) => Ok(json!({"hit": existing == 1, "value": value})),
                    Err(_) => {
                        counter!("flektor_cache_provider_corrupt_envelopes_total").increment(1);
                        if existing == 1 {
                            let _: i64 = timeout_at(
                                deadline,
                                Script::new(REPAIR_IF_MATCH_SCRIPT)
                                    .key(key)
                                    .arg(&bytes)
                                    .arg(&encoded)
                                    .arg(ttl_ms)
                                    .invoke_async(manager),
                            )
                            .await
                            .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
                            .map_err(Self::map_redis_error)?;
                        }
                        Ok(json!({"hit": false, "value": value}))
                    }
                }
            }
            _ => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }

    async fn get(
        &self,
        manager: &mut RedisConnection,
        key: &str,
        max_value_bytes: usize,
        deadline: Instant,
    ) -> Result<Value, OperatorError> {
        let bytes: Option<Vec<u8>> = timeout_at(
            deadline,
            Script::new(READ_BOUNDED_SCRIPT)
                .key(key)
                .arg(max_value_bytes)
                .invoke_async(manager),
        )
        .await
        .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
        .map_err(Self::map_redis_error)?;
        let Some(bytes) = bytes else {
            return Ok(json!({"hit": false}));
        };
        match StoredEnvelope::decode(&bytes, max_value_bytes) {
            Ok(value) => Ok(json!({"hit": true, "value": value})),
            Err(_) => {
                let _: u64 = timeout_at(
                    deadline,
                    Script::new(DELETE_IF_MATCH_SCRIPT)
                        .key(key)
                        .arg(&bytes)
                        .invoke_async(manager),
                )
                .await
                .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
                .map_err(Self::map_redis_error)?;
                counter!("flektor_cache_provider_corrupt_envelopes_total").increment(1);
                Ok(json!({"hit": false}))
            }
        }
    }

    async fn set(
        manager: &mut RedisConnection,
        key: &str,
        value: &[u8],
        ttl_ms: u64,
        deadline: Instant,
    ) -> Result<(), OperatorError> {
        let _: String = timeout_at(
            deadline,
            Script::new(SET_CLEAR_CACHE_SIDECARS_SCRIPT)
                .key(key)
                .key(redis_operations::sidecar_key(key, "negative"))
                .key(redis_operations::sidecar_key(key, "refresh"))
                .arg(value)
                .arg(ttl_ms)
                .invoke_async(manager),
        )
        .await
        .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
        .map_err(Self::map_redis_error)?;
        Ok(())
    }

    fn metric_operation(operation: &str) -> &'static str {
        match operation {
            "get" => "get",
            "set" => "set",
            "delete" => "delete",
            "exists" => "exists",
            "get_or_set" => "get_or_set",
            "increment" => "increment",
            "decrement" => "decrement",
            "get_counter" => "get_counter",
            "set_if_absent" => "set_if_absent",
            "compare_and_set" => "compare_and_set",
            "mget" => "mget",
            "mset" => "mset",
            "mdelete" => "mdelete",
            "ttl" => "ttl",
            "touch" => "touch",
            "invalidate_namespace" => "invalidate_namespace",
            "get_stale" => "cache_aside",
            "set_negative" => "cache_aside",
            _ => "get_or_set",
        }
    }

    fn record_operation(operation: &'static str, outcome: &'static str) {
        counter!("flektor_cache_provider_operations_total", "operation" => operation, "outcome" => outcome)
            .increment(1);
    }

    fn egress_denied() -> OperatorError {
        OperatorError::new(
            EGRESS_DENIED,
            "Redis destination is denied by Host egress policy",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    fn egress_pin_missing() -> OperatorError {
        OperatorError::new(
            "FLEKTOR.EGRESS.PIN_MISSING",
            "authorized Redis DNS addresses are missing or invalid",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    fn map_redis_error(error: RedisError) -> OperatorError {
        let detail = error.detail().unwrap_or_default();
        if detail.contains(CLUSTER_EGRESS_DENIED) {
            return Self::egress_denied();
        }
        if detail.contains(CLUSTER_EGRESS_PIN_MISSING) {
            return Self::egress_pin_missing();
        }
        if detail.contains(CLUSTER_NODE_LIMIT) {
            return DataErrorClass::LimitExceeded.into_operator_error();
        }
        if error.is_timeout() {
            return DataErrorClass::Timeout.into_operator_error();
        }
        if detail == "FLEKTOR_CACHE_LIMIT" {
            return DataErrorClass::LimitExceeded.into_operator_error();
        }
        if detail == "FLEKTOR_CACHE_COUNTER" {
            return DataErrorClass::Unsupported.into_operator_error();
        }
        match error.kind() {
            ErrorKind::AuthenticationFailed => DataErrorClass::Credential.into_operator_error(),
            ErrorKind::InvalidClientConfig => DataErrorClass::Credential.into_operator_error(),
            _ => DataErrorClass::Transient.into_operator_error(),
        }
    }

    /// The capabilities that this provider offers, before any connection is configured.
    pub fn capability_catalog() -> Result<CapabilityProviderCatalog, ConnectorError> {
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
            .filter(|descriptor| descriptor.name == CACHE_CAPABILITY)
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
}

impl ResolvedBinding {
    fn client(
        &self,
        connect_timeout: Duration,
        command_timeout: Duration,
        max_in_flight: usize,
    ) -> Result<RedisClient, OperatorError> {
        let endpoints = self
            .endpoints
            .iter()
            .map(|resolved| {
                let mut endpoint = resolved.url.clone();
                if let Some(username) = &self.username {
                    endpoint
                        .set_username(username.as_str())
                        .map_err(|_| DataErrorClass::Credential.into_operator_error())?;
                }
                if let Some(password) = &self.password {
                    endpoint
                        .set_password(Some(password.as_str()))
                        .map_err(|_| DataErrorClass::Credential.into_operator_error())?;
                }
                Ok(Zeroizing::new(endpoint.to_string()))
            })
            .collect::<Result<Vec<_>, OperatorError>>()?;
        let root_cert = self
            .root_ca
            .as_ref()
            .map(|certificate| certificate.to_vec());
        match self.topology {
            RedisTopology::Standalone => {
                let endpoint = self
                    .endpoints
                    .first()
                    .ok_or_else(|| DataErrorClass::Internal.into_operator_error())?;
                let credentialed_url = endpoints
                    .first()
                    .ok_or_else(|| DataErrorClass::Internal.into_operator_error())?;
                let client = Client::build_with_tls(
                    credentialed_url.as_str(),
                    TlsCertificates {
                        client_tls: None,
                        root_cert,
                    },
                )
                .map_err(RedisCacheProvider::map_redis_error)?;
                let resolver = AuthorizedDnsResolver::Standalone {
                    host: endpoint.url.host_str().unwrap_or_default().to_owned(),
                    port: endpoint.url.port().unwrap_or(6379),
                    addresses: endpoint.addresses.clone(),
                };
                Ok(RedisClient::Standalone {
                    client,
                    resolver,
                    connect_timeout,
                    command_timeout,
                })
            }
            RedisTopology::Cluster => {
                let seed_urls = endpoints
                    .iter()
                    .map(|endpoint| endpoint.as_str())
                    .collect::<Vec<_>>();
                let resolver = ClusterNodeResolver::new(Arc::clone(&self.egress_authorizer));
                let max_connection_attempts = NonZeroUsize::new(MAX_CLUSTER_CONNECTION_ATTEMPTS)
                    .ok_or_else(|| DataErrorClass::Internal.into_operator_error())?;
                let client = ClusterClientBuilder::new(seed_urls)
                    .retries(MAX_CLUSTER_RETRIES)
                    .min_retry_wait(25)
                    .max_retry_wait(250)
                    .connection_timeout(connect_timeout)
                    .response_timeout(command_timeout)
                    .overall_response_timeout(Some(command_timeout))
                    .max_connection_attempts(max_connection_attempts)
                    .connection_concurrency_limit(max_in_flight)
                    .certs(TlsCertificates {
                        client_tls: None,
                        root_cert,
                    })
                    .async_dns_resolver(AuthorizedDnsResolver::Cluster(resolver.clone()))
                    .build()
                    .map_err(RedisCacheProvider::map_redis_error)?;
                Ok(RedisClient::Cluster { client, resolver })
            }
        }
    }
}

#[async_trait]
impl CapabilityInvoker for RedisCacheProvider {
    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        (capability == CACHE_CAPABILITY).then(|| {
            self.settings
                .bindings
                .values()
                .map(|binding| binding.max_in_flight)
                .min()
                .unwrap_or(DEFAULT_IN_FLIGHT)
        })
    }

    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.invoke_request(capability, input, None).await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.invoke_request(&request.capability, request.input, Some(&request.context))
            .await
    }
}

#[cfg(test)]
mod tests {

    use flate2::write::GzEncoder as WriteGzEncoder;
    use futures::future::join_all as FutureJoinAll;
    use std::collections::{BTreeMap, BTreeSet};
    use std::env::var;
    use std::io::{Error as IoError, ErrorKind as IoErrorKind, Write};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
    use std::process::Command;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tokio::task::yield_now as TaskYieldNow;

    use async_trait::async_trait;
    use flektor_contracts::ports::{
        AuthorizedUrl, EgressAuthorizer, EgressError, EgressPolicy, EgressRequest, EgressResolver,
        OriginRule, PolicyEgressAuthorizer, SwappableEgressAuthorizer,
    };
    use flektor_plugin_sdk::{
        CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
        CapabilityProvider, EGRESS_DENIED, OperatorError, SecretHandleResolver,
    };
    use redis::io::AsyncDNSResolver;
    use redis::{Client, ErrorKind, RedisError, ServerErrorKind};
    use serde_json::{Value, json, to_vec};
    use sha2::{Digest, Sha256};
    use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
    use testcontainers_modules::testcontainers::{GenericImage, ImageExt, runners::AsyncRunner};
    use tokio::time::Instant;

    use super::{
        AuthorizedDnsResolver, BoundedBuffer, CLUSTER_EGRESS_DENIED, CLUSTER_NODE_LIMIT,
        CacheAdmission, CacheBinding, CacheCodec, CacheCodecConfig, ClusterNodeResolver,
        ConnectionRegistry, DEFAULT_IN_FLIGHT, DEFAULT_MAX_VALUE_BYTES, ENVELOPE_HEADER_BYTES,
        MAX_BINDINGS, MAX_CLUSTER_NODES, MAX_CLUSTER_SEEDS, MAX_TIMEOUT_MS, MAX_TTL_MS,
        MAX_VALUE_BYTES, PinnedConnectionManager, RedisCacheProvider, RedisCacheSettings,
        RedisClient, RedisTopology, StoredEnvelope,
    };
    use crate::definition::CACHE_CAPABILITY;

    const REDIS_TEST_IMAGE_TAG: &str =
        "7.4-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe";

    #[derive(Default)]
    struct TestSecrets(BTreeMap<String, Vec<u8>>);

    impl SecretHandleResolver for TestSecrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            self.0
                .get(handle)
                .cloned()
                .ok_or_else(|| OperatorError::new("secret.not_found", "unknown test handle"))
        }
    }

    struct TestResolver(Vec<IpAddr>);

    #[async_trait]
    impl EgressResolver for TestResolver {
        async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
            Ok(self.0.clone())
        }
    }

    struct DenyEgress;

    #[async_trait]
    impl EgressAuthorizer for DenyEgress {
        async fn authorize(&self, _request: EgressRequest) -> Result<AuthorizedUrl, EgressError> {
            Err(EgressError::OriginNotAllowed("cache.test".into()))
        }

        async fn authorize_redirect(
            &self,
            _from: &AuthorizedUrl,
            _to: url::Url,
        ) -> Result<AuthorizedUrl, EgressError> {
            Err(EgressError::RedirectNotAuthorized)
        }
    }

    fn test_secrets(endpoint: &str) -> Arc<TestSecrets> {
        Arc::new(TestSecrets(BTreeMap::from([
            ("@secret.REDIS_URL".into(), endpoint.as_bytes().to_vec()),
            ("@secret.REDIS_PASSWORD".into(), b"test-password".to_vec()),
        ])))
    }

    fn provider_with_egress(
        endpoint: &str,
        egress: Arc<dyn EgressAuthorizer>,
    ) -> RedisCacheProvider {
        RedisCacheProvider::configured(
            json!({
                "bindings": {
                    "primary": {
                        "urlHandle": "@secret.REDIS_URL",
                        "passwordHandle": "@secret.REDIS_PASSWORD"
                    }
                }
            }),
            test_secrets(endpoint),
            egress,
        )
        .expect("valid test Redis settings")
    }

    fn allow_egress(host: &str, port: u16, addresses: Vec<IpAddr>) -> Arc<dyn EgressAuthorizer> {
        Arc::new(SwappableEgressAuthorizer::new(
            EgressPolicy {
                allowed_origins: BTreeSet::from([OriginRule::new("rediss", host, Some(port))]),
                allow_private_networks: true,
                ..Default::default()
            },
            TestResolver(addresses),
        ))
    }

    fn sealed_envelope(codec: [u8; 3], body: &[u8]) -> Vec<u8> {
        let mut stored = Vec::with_capacity(ENVELOPE_HEADER_BYTES + body.len());
        stored.extend_from_slice(b"FLKCACHE");
        stored.extend_from_slice(&[1, codec[0], codec[1], codec[2]]);
        stored.extend_from_slice(&(body.len() as u64).to_be_bytes());
        stored.extend_from_slice(&Sha256::digest(body));
        stored.extend_from_slice(body);
        stored
    }

    #[test]
    fn settings_require_secret_handles_and_enforce_limits() {
        // Arrange
        let valid = json!({
            "bindings": {
                "primary": {
                    "urlHandle": "@secret.REDIS_URL",
                    "passwordHandle": "@secret.REDIS_PASSWORD"
                }
            }
        });
        let literal = json!({
            "bindings": {
                "primary": {"urlHandle": "rediss://127.0.0.1:6379"}
            }
        });
        let invalid_ttl = json!({
            "bindings": {
                "primary": {
                    "urlHandle": "@secret.REDIS_URL",
                    "maxTtlMs": 2_592_000_001u64
                }
            }
        });
        let missing_password = json!({
            "bindings": {
                "primary": {"urlHandle": "@secret.REDIS_URL"}
            }
        });
        let valid_cluster = json!({
            "bindings": {
                "primary": {
                    "topology": "cluster",
                    "urlHandle": "@secret.REDIS_URL",
                    "seedUrlHandles": ["@secret.REDIS_SEED"],
                    "passwordHandle": "@secret.REDIS_PASSWORD"
                }
            }
        });

        // Act
        let parsed = RedisCacheSettings::from_value(valid);
        let rejected_literal = RedisCacheSettings::from_value(literal);
        let rejected_ttl = RedisCacheSettings::from_value(invalid_ttl);
        let rejected_missing_password = RedisCacheSettings::from_value(missing_password);
        let parsed_cluster = RedisCacheSettings::from_value(valid_cluster);

        // Assert
        assert!(parsed.is_ok());
        assert!(rejected_literal.is_err());
        assert!(rejected_ttl.is_err());
        assert!(rejected_missing_password.is_err());
        assert_eq!(
            parsed.expect("standalone configuration").bindings["primary"].topology,
            "standalone"
        );
        assert_eq!(
            parsed_cluster.expect("cluster configuration").bindings["primary"].seed_url_handles,
            vec!["@secret.REDIS_SEED"]
        );
    }

    #[test]
    fn settings_reject_empty_excessive_and_invalid_bindings() {
        // Arrange
        let empty = json!({"bindings":{}});
        let mut excessive_bindings = serde_json::Map::new();
        for index in 0..=MAX_BINDINGS {
            excessive_bindings.insert(
                format!("binding-{index}"),
                json!({
                    "urlHandle":"@secret.REDIS_URL",
                    "passwordHandle":"@secret.REDIS_PASSWORD"
                }),
            );
        }
        let excessive = json!({"bindings":excessive_bindings});
        let valid_binding = json!({
            "urlHandle":"@secret.REDIS_URL",
            "passwordHandle":"@secret.REDIS_PASSWORD"
        });
        let mut long_name = serde_json::Map::new();
        long_name.insert("x".repeat(129), valid_binding.clone());
        let excessive_seeds = (0..MAX_CLUSTER_SEEDS)
            .map(|index| format!("@secret.REDIS_SEED_{index}"))
            .collect::<Vec<_>>();
        let invalid_bindings = vec![
            json!({" ":valid_binding}),
            json!({"cache/name":valid_binding}),
            Value::Object(long_name),
            json!({"primary": {"urlHandle":"bad", "passwordHandle":"@secret.PW"}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"bad"}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "usernameHandle":"bad"}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "rootCaHandle":"bad"}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "defaultTtlMs":0}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "defaultTtlMs":20, "maxTtlMs":10}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "maxTtlMs":MAX_TTL_MS + 1}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "maxValueBytes":0}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "maxValueBytes":MAX_VALUE_BYTES + 1}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "maxInFlight":0}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "maxInFlight":257}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "connectTimeoutMs":0}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "connectTimeoutMs":MAX_TIMEOUT_MS + 1}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "commandTimeoutMs":0}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "commandTimeoutMs":MAX_TIMEOUT_MS + 1}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "topology":"sentinel"}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "seedUrlHandles":["@secret.SEED"]}}),
            json!({"primary": {"urlHandle":"@secret.URL", "passwordHandle":"@secret.PW", "topology":"cluster", "seedUrlHandles":excessive_seeds}}),
        ];

        // Act
        let empty_result = RedisCacheSettings::from_value(empty);
        let excessive_result = RedisCacheSettings::from_value(excessive);
        let invalid_results = invalid_bindings
            .into_iter()
            .map(|bindings| RedisCacheSettings::from_value(json!({"bindings":bindings})))
            .collect::<Vec<_>>();

        // Assert
        assert!(empty_result.is_err());
        assert!(excessive_result.is_err());
        assert!(invalid_results.iter().all(Result::is_err));
    }

    #[test]
    fn codec_config_is_normalized_and_envelope_choices_round_trip() {
        // Arrange
        let defaults: CacheCodecConfig = serde_json::from_value(json!({})).expect("codec defaults");
        let configured = CacheCodecConfig {
            compression: " GZIP ".into(),
            encoding: " Base64 ".into(),
            envelope: " DATA ".into(),
        };
        let invalid = CacheCodecConfig {
            compression: "zstd".into(),
            ..Default::default()
        };
        let value = json!({"payload":"a value that compresses", "revision":3});

        // Act
        let default_codec = CacheCodec::from_config(None).expect("default codec");
        let configured_codec = CacheCodec::from_config(Some(&configured)).expect("valid codec");
        let invalid_codec = CacheCodec::from_config(Some(&invalid));
        let encoded = StoredEnvelope::encode(&value, configured_codec, DEFAULT_MAX_VALUE_BYTES)
            .expect("encoded configured codec");
        let decoded = StoredEnvelope::decode(&encoded, DEFAULT_MAX_VALUE_BYTES);

        // Assert
        assert!(default_codec == CacheCodec::from_config(Some(&defaults)).expect("defaults"));
        assert!(
            configured_codec
                == CacheCodec {
                    compression: 1,
                    encoding: 1,
                    envelope: 1
                }
        );
        assert!(invalid_codec.is_err());
        assert_eq!(decoded.expect("decoded value"), value);
    }

    #[test]
    fn redis_v1_envelope_header_layout_is_stable() {
        // Arrange
        let value = json!("v1");
        let codec = CacheCodec {
            compression: 0,
            encoding: 0,
            envelope: 0,
        };

        // Act
        let encoded = StoredEnvelope::encode(&value, codec, DEFAULT_MAX_VALUE_BYTES)
            .expect("encoded envelope");

        // Assert
        assert_eq!(ENVELOPE_HEADER_BYTES, 52);
        assert_eq!(encoded.len(), ENVELOPE_HEADER_BYTES + 4);
        assert_eq!(&encoded[..8], b"FLKCACHE");
        assert_eq!(&encoded[8..12], &[1, 0, 0, 0]);
        assert_eq!(&encoded[12..20], &4_u64.to_be_bytes());
        assert_eq!(&encoded[20..52], &Sha256::digest(&encoded[52..])[..]);
        assert_eq!(
            StoredEnvelope::decode(&encoded, DEFAULT_MAX_VALUE_BYTES).expect("decoded envelope"),
            value
        );
    }

    #[test]
    fn bounded_buffer_stops_before_exceeding_its_limit() {
        // Arrange
        let mut buffer = BoundedBuffer::new(2);

        // Act
        let first_write = buffer.write_all(b"ab");
        let oversized_write = buffer.write_all(b"c");
        let flush = buffer.flush();

        // Assert
        assert!(first_write.is_ok());
        assert!(oversized_write.is_err());
        assert!(flush.is_ok());
        assert!(buffer.exceeded);
        assert_eq!(buffer.bytes, b"ab");
    }

    #[test]
    fn envelope_rejects_invalid_flags_encodings_compression_and_json() {
        // Arrange
        let invalid_flags = sealed_envelope([2, 0, 0], b"{}");
        let invalid_base64 = sealed_envelope([0, 1, 0], b"!");
        let invalid_gzip = sealed_envelope([1, 0, 0], b"not-gzip");
        let invalid_utf8 = sealed_envelope([0, 0, 0], &[0xff]);
        let invalid_json = sealed_envelope([0, 0, 0], b"{");
        let missing_data = sealed_envelope([0, 0, 1], b"{}");
        let mut bad_length = sealed_envelope([0, 0, 0], b"{}");
        bad_length[19] ^= 1;
        let oversized_value = json!("0123456789");
        let oversized_encoding = StoredEnvelope::encode(
            &oversized_value,
            CacheCodec {
                compression: 0,
                encoding: 1,
                envelope: 0,
            },
            64,
        );
        let mut compressed = WriteGzEncoder::new(Vec::new(), flate2::Compression::default());
        compressed.write_all(&vec![b'x'; 4096]).expect("gzip body");
        let compressed_overflow =
            sealed_envelope([1, 0, 0], &compressed.finish().expect("compressed body"));

        // Act
        let decoded = [
            StoredEnvelope::decode(&invalid_flags, DEFAULT_MAX_VALUE_BYTES),
            StoredEnvelope::decode(&invalid_base64, DEFAULT_MAX_VALUE_BYTES),
            StoredEnvelope::decode(&invalid_gzip, DEFAULT_MAX_VALUE_BYTES),
            StoredEnvelope::decode(&invalid_utf8, DEFAULT_MAX_VALUE_BYTES),
            StoredEnvelope::decode(&invalid_json, DEFAULT_MAX_VALUE_BYTES),
            StoredEnvelope::decode(&missing_data, DEFAULT_MAX_VALUE_BYTES),
            StoredEnvelope::decode(&bad_length, DEFAULT_MAX_VALUE_BYTES),
            StoredEnvelope::decode(&compressed_overflow, 128),
        ];

        // Assert
        assert!(oversized_encoding.is_err());
        assert!(decoded.iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn admission_drain_waits_for_active_invocations_and_quiesce_rejects_new_ones() {
        // Arrange
        let admission = CacheAdmission::new();
        let permit = admission.enter().expect("active invocation permit");
        let draining = admission.drain(Duration::from_secs(5));
        tokio::pin!(draining);

        // Act
        tokio::select! {
            biased;
            result = &mut draining => panic!("drain ended before the invocation: {result:?}"),
            _ = TaskYieldNow() => {}
        }
        drop(permit);
        let drained = draining.await;
        let rejected = admission.enter();

        // Assert
        assert!(drained.is_ok());
        assert!(rejected.is_err());
    }

    #[tokio::test]
    async fn admission_drain_reports_timeout_when_an_invocation_remains_active() {
        // Arrange
        let admission = CacheAdmission::new();
        let permit = admission.enter().expect("active invocation permit");

        // Act
        let drained = admission.drain(Duration::ZERO).await;
        drop(permit);

        // Assert
        assert_eq!(
            drained.expect_err("zero grace expires").code,
            "DATA_TIMEOUT"
        );
    }

    #[tokio::test]
    async fn connection_registry_reuses_states_and_closes_all_bindings() {
        // Arrange
        let registry = ConnectionRegistry::new();

        // Act
        let primary = registry.state("primary", 2).await;
        let reused = registry.state("primary", 8).await;
        let secondary = registry.state("secondary", 2).await;
        registry.close().await;
        let reopened = registry.state("primary", 2).await;

        // Assert
        assert!(Arc::ptr_eq(&primary, &reused));
        assert!(!Arc::ptr_eq(&primary, &secondary));
        assert!(!Arc::ptr_eq(&primary, &reopened));
        assert_eq!(primary.in_flight.available_permits(), 2);
    }

    #[tokio::test]
    async fn authorized_dns_resolver_pins_the_authorized_host_and_port() {
        // Arrange
        let resolver = AuthorizedDnsResolver::Standalone {
            host: "cache.test".into(),
            port: 6379,
            addresses: vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6379)],
        };

        // Act
        let resolved = resolver
            .resolve("CACHE.TEST", 6379)
            .await
            .expect("authorized destination");
        let addresses = resolved.collect::<Vec<_>>();
        let wrong_host = resolver.resolve("other.test", 6379).await;
        let wrong_port = resolver.resolve("cache.test", 6380).await;

        // Assert
        assert_eq!(
            addresses,
            vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6379)]
        );
        assert_eq!(
            wrong_host.err().expect("host mismatch").kind(),
            ErrorKind::InvalidClientConfig
        );
        assert_eq!(
            wrong_port.err().expect("port mismatch").kind(),
            ErrorKind::InvalidClientConfig
        );
    }

    #[tokio::test]
    async fn cluster_dns_resolver_authorizes_each_node_and_stops_after_a_denial() {
        // Arrange
        let resolver = ClusterNodeResolver::new(allow_egress(
            "cache.test",
            6379,
            vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        ));

        // Act
        let authorized = resolver
            .resolve("cache.test", 6379)
            .await
            .expect("authorized cluster node")
            .collect::<Vec<_>>();
        let denied = resolver
            .resolve("unlisted-node.test", 6379)
            .await
            .err()
            .expect("unlisted cluster node must be denied");
        let subsequent = resolver.ensure_authorized();

        // Assert
        assert_eq!(
            authorized,
            vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6379)]
        );
        assert_eq!(denied.detail(), Some(CLUSTER_EGRESS_DENIED));
        assert_eq!(
            subsequent.expect_err("denial stays fail-closed").code,
            EGRESS_DENIED
        );
    }

    #[tokio::test]
    async fn cluster_dns_resolver_bounds_the_number_of_nodes() {
        // Arrange
        let resolver = ClusterNodeResolver::new(allow_egress(
            "cache.test",
            6379,
            vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        ));
        {
            let mut nodes = resolver.nodes.lock().await;
            nodes.extend((0..MAX_CLUSTER_NODES).map(|index| (format!("node-{index}.test"), 6379)));
        }

        // Act
        let error = resolver
            .resolve("cache.test", 6379)
            .await
            .err()
            .expect("node beyond the limit is rejected");

        // Assert
        assert_eq!(error.detail(), Some(CLUSTER_NODE_LIMIT));
    }

    #[tokio::test]
    async fn connection_manager_retries_after_transient_redis_restart() {
        // Arrange
        if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP cache manager recovery: set FLEKTOR_TEST_SERVICES=1");
            return;
        }
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP cache manager recovery: Docker is unavailable");
            return;
        }
        let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .expect("reserve Redis manager test port")
            .local_addr()
            .expect("read Redis manager test port")
            .port();
        let container = GenericImage::new("redis", REDIS_TEST_IMAGE_TAG)
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
            .with_mapped_port(port, 6379.tcp())
            .with_cmd(["redis-server", "--port", "6379"])
            .start()
            .await
            .expect("start plain Redis manager fixture");
        let resolver = AuthorizedDnsResolver::Standalone {
            host: "127.0.0.1".into(),
            port,
            addresses: vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)],
        };
        let manager = PinnedConnectionManager::new(RedisClient::Standalone {
            client: Client::open(format!("redis://127.0.0.1:{port}")).expect("Redis client"),
            resolver,
            connect_timeout: Duration::from_millis(100),
            command_timeout: Duration::from_secs(1),
        });

        // Act
        let expired = manager
            .connection(Instant::now() - Duration::from_secs(1))
            .await;
        let mut first = manager
            .connection(Instant::now() + Duration::from_secs(3))
            .await
            .expect("initial Redis connection");
        let _: String = redis::cmd("PING")
            .query_async(&mut first)
            .await
            .expect("initial Redis ping");
        manager
            .reconnect()
            .await
            .expect("reconnect while Redis is ready");
        container
            .stop_with_timeout(Some(0))
            .await
            .expect("stop Redis");
        let unavailable = manager.reconnect().await;
        let outage_retry = manager
            .connection(Instant::now() + Duration::from_millis(250))
            .await;
        container.start().await.expect("restart Redis");
        let mut recovered = manager
            .connection(Instant::now() + Duration::from_secs(3))
            .await
            .expect("manager retries until Redis is ready");
        let recovered_ping: String = redis::cmd("PING")
            .query_async(&mut recovered)
            .await
            .expect("recovered Redis ping");

        // Assert
        assert_eq!(
            expired.err().expect("expired deadline").code,
            "DATA_TIMEOUT"
        );
        assert_eq!(
            outage_retry.err().expect("bounded outage retry").code,
            "DATA_TIMEOUT"
        );
        assert!(matches!(
            unavailable
                .expect_err("connection is unavailable")
                .code
                .as_str(),
            "DATA_TRANSIENT" | "DATA_TIMEOUT"
        ));
        assert_eq!(recovered_ping, "PONG");
    }

    #[tokio::test]
    async fn redis_binding_enforces_the_invocation_egress_policy() {
        let provider = provider_with_egress(
            "rediss://cache.test:6379",
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        );
        let binding = provider.binding(Some("primary")).expect("binding").1;
        assert!(provider.resolve_binding(binding).await.is_ok());
        let allowed = CapabilityInvocationContext {
            egress_policy_json: to_vec(&EgressPolicy {
                allowed_origins: BTreeSet::from([OriginRule::new(
                    "rediss",
                    "cache.test",
                    Some(6379),
                )]),
                allow_private_networks: true,
                ..Default::default()
            })
            .expect("allowed policy"),
            ..Default::default()
        };
        assert!(
            provider
                .resolve_binding_with_context(binding, Some(&allowed))
                .await
                .is_ok()
        );
        let denied = CapabilityInvocationContext {
            egress_policy_json: to_vec(&EgressPolicy {
                deny_by_default: true,
                ..Default::default()
            })
            .expect("policy"),
            ..Default::default()
        };
        let result = provider
            .resolve_binding_with_context(binding, Some(&denied))
            .await;
        assert_eq!(
            result.err().expect("tenant policy denies Redis").code,
            EGRESS_DENIED
        );
        let invalid = CapabilityInvocationContext {
            egress_policy_json: b"invalid".to_vec(),
            ..Default::default()
        };
        assert!(
            provider
                .resolve_binding_with_context(binding, Some(&invalid))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn binding_resolution_pins_dns_and_hashes_all_credential_inputs() {
        // Arrange
        let port = 6387;
        let addresses = vec![
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6("::1".parse().expect("IPv6")),
        ];
        let values = BTreeMap::from([
            (
                "@secret.REDIS_URL".into(),
                format!("rediss://cache.test:{port}/2").into_bytes(),
            ),
            ("@secret.REDIS_USER".into(), b"cache-user".to_vec()),
            ("@secret.REDIS_PASSWORD".into(), b"cache-password".to_vec()),
            (
                "@secret.REDIS_CA".into(),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/ca-cert.pem")
                    .to_vec(),
            ),
        ]);
        let secrets = Arc::new(TestSecrets(values));
        let provider = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.REDIS_URL",
                "usernameHandle":"@secret.REDIS_USER",
                "passwordHandle":"@secret.REDIS_PASSWORD",
                "rootCaHandle":"@secret.REDIS_CA"
            }}}),
            secrets,
            allow_egress("cache.test", port, addresses.clone()),
        )
        .expect("test provider");
        let (_, binding) = provider.binding(Some("primary")).expect("binding");

        // Act
        let resolved = provider
            .resolve_binding(binding)
            .await
            .expect("authorized binding");
        let client = resolved.client(
            Duration::from_secs(3),
            Duration::from_secs(3),
            DEFAULT_IN_FLIGHT,
        );

        // Assert
        assert_eq!(
            resolved.endpoints[0].addresses,
            vec![
                SocketAddr::new(addresses[0], port),
                SocketAddr::new(addresses[1], port),
            ]
        );
        assert_eq!(
            resolved.username.as_deref().map(String::as_str),
            Some("cache-user")
        );
        assert!(client.is_ok());
        assert_eq!(resolved.fingerprint.len(), 32);
    }

    #[tokio::test]
    async fn cluster_binding_authorizes_seed_endpoints_and_builds_bounded_client() {
        // Arrange
        let port = 6387;
        let addresses = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
        let values = BTreeMap::from([
            (
                "@secret.REDIS_URL".into(),
                format!("rediss://cache.test:{port}/0").into_bytes(),
            ),
            (
                "@secret.REDIS_SEED".into(),
                format!("rediss://seed.test:{port}/0").into_bytes(),
            ),
            ("@secret.REDIS_PASSWORD".into(), b"cache-password".to_vec()),
        ]);
        let egress = Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy {
                allowed_origins: BTreeSet::from([
                    OriginRule::new("rediss", "cache.test", Some(port)),
                    OriginRule::new("rediss", "seed.test", Some(port)),
                ]),
                allow_private_networks: true,
                ..Default::default()
            },
            TestResolver(addresses.clone()),
        ));
        let provider = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "topology":"cluster",
                "urlHandle":"@secret.REDIS_URL",
                "seedUrlHandles":["@secret.REDIS_SEED"],
                "passwordHandle":"@secret.REDIS_PASSWORD"
            }}}),
            Arc::new(TestSecrets(values)),
            egress,
        )
        .expect("cluster provider settings");
        let binding = provider.binding(Some("primary")).expect("binding").1;

        // Act
        let resolved = provider
            .resolve_binding(binding)
            .await
            .expect("all cluster seeds authorized");
        let client = resolved
            .client(Duration::from_secs(3), Duration::from_secs(2), 8)
            .expect("cluster client");

        // Assert
        assert_eq!(resolved.topology, RedisTopology::Cluster);
        assert_eq!(resolved.endpoints.len(), 2);
        assert!(
            resolved.endpoints.iter().all(|endpoint| {
                endpoint.addresses == vec![SocketAddr::new(addresses[0], port)]
            })
        );
        assert!(matches!(client, RedisClient::Cluster { .. }));
    }

    #[tokio::test]
    async fn binding_resolution_rejects_bad_endpoints_egress_and_secret_values() {
        // Arrange
        let denied = provider_with_egress("rediss://cache.test:6379", Arc::new(DenyEgress));
        let denied_binding = denied.binding(Some("primary")).expect("binding").1;
        let invalid_endpoint = provider_with_egress(
            "redis://cache.test:6379",
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        );
        let invalid_binding = invalid_endpoint
            .binding(Some("primary"))
            .expect("binding")
            .1;
        let invalid_secret_values = BTreeMap::from([
            (
                "@secret.REDIS_URL".into(),
                b"rediss://cache.test:6379".to_vec(),
            ),
            ("@secret.REDIS_PASSWORD".into(), vec![0xff]),
        ]);
        let invalid_secret = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.REDIS_URL",
                "passwordHandle":"@secret.REDIS_PASSWORD"
            }}}),
            Arc::new(TestSecrets(invalid_secret_values)),
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        )
        .expect("test provider");
        let secret_binding = invalid_secret.binding(Some("primary")).expect("binding").1;

        // Act
        let denied_result = denied.resolve_binding(denied_binding).await;
        let endpoint_result = invalid_endpoint.resolve_binding(invalid_binding).await;
        let secret_result = invalid_secret.resolve_binding(secret_binding).await;

        // Assert
        assert_eq!(
            denied_result.err().expect("egress denial").code,
            EGRESS_DENIED
        );
        assert!(endpoint_result.is_err());
        assert!(secret_result.is_err());
    }

    #[tokio::test]
    async fn binding_resolution_rejects_endpoint_bounds_and_text_credentials() {
        // Arrange
        let allowed = allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
        let invalid_endpoints = [
            "not-a-url",
            "rediss://user@cache.test:6379",
            "rediss://:embedded-password@cache.test:6379",
            "rediss://cache.test:6379?database=1",
            "rediss://cache.test:6379#fragment",
            "rediss://cache.test:6379/256",
            "redis://cache.test:6379",
        ];
        let oversized_ca_values = BTreeMap::from([
            (
                "@secret.REDIS_URL".into(),
                b"rediss://cache.test:6379".to_vec(),
            ),
            ("@secret.REDIS_PASSWORD".into(), b"test-password".to_vec()),
            ("@secret.REDIS_CA".into(), vec![b'x'; 1_048_577]),
        ]);
        let oversized_ca_provider = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.REDIS_URL",
                "passwordHandle":"@secret.REDIS_PASSWORD",
                "rootCaHandle":"@secret.REDIS_CA"
            }}}),
            Arc::new(TestSecrets(oversized_ca_values)),
            Arc::clone(&allowed),
        )
        .expect("test provider");
        let oversized_ca_binding = oversized_ca_provider
            .binding(Some("primary"))
            .expect("binding")
            .1;
        let oversized_endpoint = "rediss://cache.test:6379".to_owned() + &"x".repeat(4_100);

        // Act
        let endpoint_results = FutureJoinAll(invalid_endpoints.into_iter().map(|endpoint| async {
            let provider = provider_with_egress(endpoint, Arc::clone(&allowed));
            let binding = provider.binding(Some("primary")).expect("binding").1;
            provider.resolve_binding(binding).await
        }))
        .await;
        let oversized_endpoint_provider = provider_with_egress(&oversized_endpoint, allowed);
        let oversized_endpoint_binding = oversized_endpoint_provider
            .binding(Some("primary"))
            .expect("binding")
            .1;
        let oversized_endpoint_result = oversized_endpoint_provider
            .resolve_binding(oversized_endpoint_binding)
            .await;
        let oversized_ca_result = oversized_ca_provider
            .resolve_binding(oversized_ca_binding)
            .await;
        let invalid_user_values = BTreeMap::from([
            (
                "@secret.REDIS_URL".into(),
                b"rediss://cache.test:6379".to_vec(),
            ),
            ("@secret.REDIS_USER".into(), b"\n".to_vec()),
            ("@secret.REDIS_PASSWORD".into(), b"test-password".to_vec()),
        ]);
        let invalid_user_provider = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.REDIS_URL",
                "usernameHandle":"@secret.REDIS_USER",
                "passwordHandle":"@secret.REDIS_PASSWORD"
            }}}),
            Arc::new(TestSecrets(invalid_user_values)),
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        )
        .expect("test provider");
        let invalid_user_binding = invalid_user_provider
            .binding(Some("primary"))
            .expect("binding")
            .1;
        let invalid_user_result = invalid_user_provider
            .resolve_binding(invalid_user_binding)
            .await;
        let empty_password_values = BTreeMap::from([
            (
                "@secret.REDIS_URL".into(),
                b"rediss://cache.test:6379".to_vec(),
            ),
            ("@secret.REDIS_PASSWORD".into(), Vec::new()),
        ]);
        let empty_password_provider = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.REDIS_URL",
                "passwordHandle":"@secret.REDIS_PASSWORD"
            }}}),
            Arc::new(TestSecrets(empty_password_values)),
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        )
        .expect("test provider");
        let empty_password_binding = empty_password_provider
            .binding(Some("primary"))
            .expect("binding")
            .1;
        let empty_password_result = empty_password_provider
            .resolve_binding(empty_password_binding)
            .await;
        let default_port_provider = provider_with_egress(
            "rediss://cache.test",
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        );
        let default_port_binding = default_port_provider
            .binding(Some("primary"))
            .expect("binding")
            .1;
        let missing_secret_provider = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.MISSING_URL",
                "passwordHandle":"@secret.REDIS_PASSWORD"
            }}}),
            Arc::new(TestSecrets::default()),
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        )
        .expect("valid handle configuration");
        let missing_secret_binding = missing_secret_provider
            .binding(Some("primary"))
            .expect("binding")
            .1;
        let default_port = default_port_provider
            .resolve_binding(default_port_binding)
            .await
            .expect("default Redis port is authorized");
        let missing_secret = missing_secret_provider
            .resolve_binding(missing_secret_binding)
            .await;

        // Assert
        assert!(endpoint_results.iter().all(Result::is_err));
        assert_eq!(
            oversized_endpoint_result
                .err()
                .expect("endpoint length limit")
                .code,
            "DATA_LIMIT_EXCEEDED"
        );
        assert_eq!(
            oversized_ca_result
                .err()
                .expect("certificate length limit")
                .code,
            "DATA_LIMIT_EXCEEDED"
        );
        assert!(invalid_user_result.is_err());
        assert!(empty_password_result.is_err());
        assert_eq!(default_port.endpoints[0].url.port(), None);
        assert_eq!(default_port.endpoints[0].addresses[0].port(), 6379);
        assert!(missing_secret.is_err());
    }

    #[tokio::test]
    async fn binding_selection_requires_an_explicit_name_when_ambiguous() {
        // Arrange
        let provider = RedisCacheProvider::configured(
            json!({"bindings":{
                "primary":{"urlHandle":"@secret.REDIS_URL","passwordHandle":"@secret.REDIS_PASSWORD"},
                "secondary":{"urlHandle":"@secret.REDIS_URL","passwordHandle":"@secret.REDIS_PASSWORD"}
            }}),
            test_secrets("rediss://cache.test:6379"),
            Arc::new(DenyEgress),
        )
        .expect("test provider");

        // Act
        let explicit = provider.binding(Some("primary"));
        let blank = provider.binding(Some(" "));
        let ambiguous = provider.binding(None);

        // Assert
        assert!(explicit.is_ok());
        assert!(blank.is_err());
        assert!(ambiguous.is_err());
    }

    #[test]
    fn invocation_deadline_uses_the_earliest_configured_or_requested_bound() {
        // Arrange
        let future_deadline = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_millis() as u64
            + 150;
        let context = CapabilityInvocationContext {
            deadline_unix_ms: Some(future_deadline),
            ..Default::default()
        };

        // Act
        let requested =
            RedisCacheProvider::deadline(Some(&context), 5_000).expect("valid requested deadline");
        let configured =
            RedisCacheProvider::deadline(None, 5_000).expect("configured command timeout");

        // Assert
        assert!(requested < configured);
    }

    #[test]
    fn redis_provider_package_and_catalog_keep_the_cache_capability_identity() {
        // Arrange
        let settings = json!({"bindings":{"primary":{
            "urlHandle":"@secret.REDIS_URL",
            "passwordHandle":"@secret.REDIS_PASSWORD"
        }}});
        let package = RedisCacheProvider::configured_package(settings.clone());
        let provider = RedisCacheProvider::configured(
            settings,
            test_secrets("rediss://cache.test:6379"),
            Arc::new(DenyEgress),
        )
        .expect("test provider");

        // Act
        let capability_provider = Arc::new(provider)
            .into_capability_provider()
            .expect("capability provider");
        let catalog = capability_provider.catalog();

        // Assert
        assert!(package.is_ok());
        assert_eq!(catalog.provider.id, "flektor-provider-cache-redis");
        assert_eq!(catalog.capabilities.len(), 1);
        assert_eq!(catalog.capabilities[0].name, CACHE_CAPABILITY);
    }

    #[tokio::test]
    async fn provider_rejects_invalid_calls_expired_deadlines_and_quiesced_invocations() {
        // Arrange
        let provider = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.REDIS_URL",
                "passwordHandle":"@secret.REDIS_PASSWORD"
            }}}),
            test_secrets("rediss://cache.test:6379"),
            Arc::new(DenyEgress),
        )
        .expect("test provider");

        // Act
        let wrong_capability = provider.invoke("other.capability.v1", json!({})).await;
        let unsupported_operation = provider
            .invoke(CACHE_CAPABILITY, json!({"operation":"scan","key":"orders"}))
            .await;
        let empty_key = provider
            .invoke(CACHE_CAPABILITY, json!({"operation":"get"}))
            .await;
        let nul_key = provider
            .invoke(
                CACHE_CAPABILITY,
                json!({"operation":"get","key":"orders\0:1"}),
            )
            .await;
        let long_key = provider
            .invoke(
                CACHE_CAPABILITY,
                json!({"operation":"get","key":"k".repeat(65_537)}),
            )
            .await;
        let malformed_command = provider
            .invoke(CACHE_CAPABILITY, json!({"operation":7,"key":"k"}))
            .await;
        let invalid_codec = provider
            .invoke(
                CACHE_CAPABILITY,
                json!({"operation":"get","key":"k","codec":{"encoding":"hex"}}),
            )
            .await;
        let unknown_binding = provider
            .invoke(
                CACHE_CAPABILITY,
                json!({"operation":"get","provider":"missing","key":"k"}),
            )
            .await;
        let expired_deadline = provider
            .invoke_with_context(CapabilityInvocationRequest {
                capability: CACHE_CAPABILITY.into(),
                operation: "get".into(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input: json!({"operation":"get","key":"k"}),
                context: CapabilityInvocationContext {
                    deadline_unix_ms: Some(1),
                    ..Default::default()
                },
            })
            .await;
        provider.quiesce();
        let quiesced = provider
            .invoke(CACHE_CAPABILITY, json!({"operation":"get","key":"k"}))
            .await;
        let bounded = RedisCacheProvider::configured(
            json!({"bindings":{"primary":{
                "urlHandle":"@secret.REDIS_URL",
                "passwordHandle":"@secret.REDIS_PASSWORD",
                "maxInFlight":1
            }}}),
            test_secrets("rediss://cache.test:6379"),
            allow_egress("cache.test", 6379, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        )
        .expect("bounded test provider");
        let state = bounded.connections.state("primary", 1).await;
        let held_permit = state
            .in_flight
            .clone()
            .acquire_owned()
            .await
            .expect("hold the only in-flight permit");
        let deadline_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_millis() as u64
            + 25;
        let bounded_wait = bounded
            .invoke_with_context(CapabilityInvocationRequest {
                capability: CACHE_CAPABILITY.into(),
                operation: "get".into(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input: json!({"operation":"get","key":"bounded"}),
                context: CapabilityInvocationContext {
                    deadline_unix_ms: Some(deadline_unix_ms),
                    ..Default::default()
                },
            })
            .await;
        drop(held_permit);
        state.in_flight.close();
        let closed_limit = bounded
            .invoke(CACHE_CAPABILITY, json!({"operation":"get","key":"closed"}))
            .await;

        // Assert
        assert!(wrong_capability.is_err());
        assert!(unsupported_operation.is_err());
        assert!(empty_key.is_err());
        assert!(nul_key.is_err());
        assert!(long_key.is_err());
        assert!(malformed_command.is_err());
        assert!(invalid_codec.is_err());
        assert!(unknown_binding.is_err());
        assert_eq!(
            expired_deadline.expect_err("expired deadline").code,
            "DATA_TIMEOUT"
        );
        assert_eq!(
            quiesced.expect_err("quiesced provider").code,
            "DATA_TRANSIENT"
        );
        assert_eq!(
            bounded_wait
                .expect_err("in-flight wait reached its deadline")
                .code,
            "DATA_TIMEOUT"
        );
        assert_eq!(
            closed_limit
                .expect_err("closed in-flight semaphore rejects calls")
                .code,
            "DATA_TRANSIENT"
        );
    }

    #[test]
    fn operation_metrics_and_redis_errors_use_bounded_typed_classifications() {
        // Arrange
        let timeout_error = RedisError::from(IoError::new(IoErrorKind::TimedOut, "timed out"));
        let limit_error = RedisError::from((
            ErrorKind::Server(ServerErrorKind::ResponseError),
            "Redis script error",
            "FLEKTOR_CACHE_LIMIT".into(),
        ));
        let credential_error = RedisError::from((ErrorKind::AuthenticationFailed, "bad auth"));
        let config_error = RedisError::from((ErrorKind::InvalidClientConfig, "bad config"));
        let transient_error = RedisError::from((ErrorKind::Io, "connection dropped"));
        let egress_error = ClusterNodeResolver::redis_error(CLUSTER_EGRESS_DENIED);
        let node_limit_error = ClusterNodeResolver::redis_error(CLUSTER_NODE_LIMIT);

        // Act
        let operation_names = [
            "get",
            "set",
            "delete",
            "exists",
            "get_or_set",
            "increment",
            "decrement",
            "get_counter",
            "set_if_absent",
            "compare_and_set",
            "mget",
            "mset",
            "mdelete",
            "ttl",
            "touch",
            "invalidate_namespace",
            "get_stale",
            "set_negative",
            "unknown",
        ];
        let operations = operation_names.map(RedisCacheProvider::metric_operation);
        let classifications = [
            RedisCacheProvider::map_redis_error(timeout_error),
            RedisCacheProvider::map_redis_error(limit_error),
            RedisCacheProvider::map_redis_error(credential_error),
            RedisCacheProvider::map_redis_error(config_error),
            RedisCacheProvider::map_redis_error(transient_error),
            RedisCacheProvider::map_redis_error(egress_error),
            RedisCacheProvider::map_redis_error(node_limit_error),
        ];

        // Assert
        assert_eq!(
            operations,
            [
                "get",
                "set",
                "delete",
                "exists",
                "get_or_set",
                "increment",
                "decrement",
                "get_counter",
                "set_if_absent",
                "compare_and_set",
                "mget",
                "mset",
                "mdelete",
                "ttl",
                "touch",
                "invalidate_namespace",
                "cache_aside",
                "cache_aside",
                "get_or_set",
            ]
        );
        assert_eq!(classifications[0].code, "DATA_TIMEOUT");
        assert_eq!(classifications[1].code, "DATA_LIMIT_EXCEEDED");
        assert_eq!(classifications[2].code, "DATA_CREDENTIAL");
        assert_eq!(classifications[3].code, "DATA_CREDENTIAL");
        assert_eq!(classifications[4].code, "DATA_TRANSIENT");
        assert_eq!(classifications[5].code, EGRESS_DENIED);
        assert_eq!(classifications[6].code, "DATA_LIMIT_EXCEEDED");
        RedisCacheProvider::record_operation("get", "miss");
    }

    #[test]
    fn codec_round_trip_preserves_values_and_bounds_serialization() {
        // Arrange
        let input = json!({"user": "cache", "count": 7});
        let codec = CacheCodec {
            compression: 1,
            encoding: 1,
            envelope: 1,
        };
        let max_bytes = 1024;

        // Act
        let encoded = StoredEnvelope::encode(&input, codec, max_bytes).expect("encoded envelope");
        let decoded = StoredEnvelope::decode(&encoded, max_bytes).expect("decoded envelope");
        let oversized = StoredEnvelope::encode(&json!("x".repeat(512)), codec, 128);

        // Assert
        assert_eq!(decoded, input);
        assert!(encoded.len() >= ENVELOPE_HEADER_BYTES);
        assert!(oversized.is_err());
    }

    #[test]
    fn truncated_unknown_and_digest_mismatch_envelopes_are_rejected() {
        // Arrange
        let value = json!({"status": "ready"});
        let codec = CacheCodec {
            compression: 0,
            encoding: 0,
            envelope: 0,
        };
        let encoded = StoredEnvelope::encode(&value, codec, DEFAULT_MAX_VALUE_BYTES)
            .expect("encoded envelope");
        let mut corrupted = encoded.clone();
        corrupted[20] ^= 0x80;
        let mut unknown_version = encoded.clone();
        unknown_version[8] = 2;

        // Act
        let truncated_result = StoredEnvelope::decode(&encoded[..encoded.len() - 1], 1024);
        let digest_result = StoredEnvelope::decode(&corrupted, 1024);
        let version_result = StoredEnvelope::decode(&unknown_version, 1024);

        // Assert
        assert!(truncated_result.is_err());
        assert!(digest_result.is_err());
        assert!(version_result.is_err());
    }

    #[test]
    fn cache_key_hashes_oversized_keys_and_separates_bindings() {
        // Arrange
        let long_key = "k".repeat(513);
        let hash_alias = format!(
            "sha256:{}",
            hex::encode(Sha256::digest(long_key.as_bytes()))
        );

        // Act
        let first = RedisCacheProvider::key("primary", &long_key);
        let second = RedisCacheProvider::key("secondary", &long_key);
        let untrusted_alias = RedisCacheProvider::key("primary", &hash_alias);

        // Assert
        assert!(first.starts_with("flektor:cache:v1:primary:sha256:"));
        assert_ne!(first, second);
        assert_ne!(first, untrusted_alias);
        assert!(first.len() < 128);
    }

    #[test]
    fn ttl_uses_default_for_non_positive_values_and_rejects_values_over_maximum() {
        // Arrange
        let binding = CacheBinding {
            default_ttl_ms: 3_600_000,
            max_ttl_ms: 86_400_000,
            ..Default::default()
        };

        // Act
        let defaulted = RedisCacheProvider::ttl(&binding, 0);
        let bounded = RedisCacheProvider::ttl(&binding, 86_400_001);
        let custom = RedisCacheProvider::ttl(&binding, 1_000);

        // Assert
        assert_eq!(defaulted.expect("default TTL"), binding.default_ttl_ms);
        assert!(bounded.is_err());
        assert_eq!(custom.expect("custom TTL"), 1_000);
    }

    #[test]
    fn corrupt_payloads_are_never_returned_as_values() {
        // Arrange
        let invalid: Value = json!({"hit": false});
        let raw = serde_json::to_vec(&invalid).expect("json value");

        // Act
        let decoded = StoredEnvelope::decode(&raw, DEFAULT_MAX_VALUE_BYTES);

        // Assert
        assert!(decoded.is_err());
    }
}
