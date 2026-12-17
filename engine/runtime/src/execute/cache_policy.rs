//! Executes a node's declared result-cache policy around its operator.

use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::{ExecutionContext, NODE_CACHE_METADATA_KEY, NodeContext};
use crate::domain::error::{CoreError, ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::{
    CacheErrorPolicy, CacheKeyScope, CachePolicy, NodeDefinition, Output, ResolvedInput, RunOutcome,
};
use crate::domain::runtime::SecretMode;
use crate::domain::state::{NodeCacheReason, NodeCacheRecord, NodeCacheResult};
use crate::domain::utils::{CanonicalJson, JsonMap};
use crate::domain::workflow::{DocumentHash, SchemaMode, SchemaValidator};
use crate::execute::executor::ExecutorError;
use crate::execution_platform::DEFAULT_PLATFORM;
use crate::expression_engine::{Env, ExpressionResolver, StatusLookup};
use chrono::{DateTime, Duration as ChronoDuration};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
#[cfg(feature = "node-cache-compression")]
use std::io::Read;
use std::sync::PoisonError as SyncPoisonError;
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::Duration as TimeDuration;
use std::time::Instant;
use tokio::sync::Mutex as AsyncMutex;
#[cfg(feature = "node-cache-compression")]
use zstd::stream::encode_all as StreamEncodeAll;

const ENVELOPE_VERSION: u8 = 1;
#[cfg(feature = "node-cache-compression")]
const COMPRESS_AFTER_BYTES: usize = 4096;
const RAW_PREFIX: u8 = b'J';
#[cfg(feature = "node-cache-compression")]
const ZSTD_PREFIX: u8 = b'Z';
const MAX_DECODED_ENVELOPE_BYTES: usize = 16 * 1024 * 1024;

static SINGLE_FLIGHT: OnceLock<StdMutex<HashMap<String, Weak<AsyncMutex<()>>>>> = OnceLock::new();

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CacheEnvelope {
    v: u8,
    output: Output,
    output_digest: String,
    stored_at_ms: i64,
    origin_execution_id: String,
}

struct PolicyEnvironment {
    event: Value,
    context: Value,
    outputs: HashMap<String, Value>,
    errors: HashMap<String, Value>,
    statuses: NodeStatuses,
    variables: JsonMap,
    config: JsonMap,
    consts: JsonMap,
    cache_generation: i64,
    execution: ExecutionContext,
    strict_null_comparisons: bool,
}

struct NodeStatuses(HashMap<String, String>);

impl StatusLookup for NodeStatuses {
    fn status(&self, name: &str) -> String {
        self.0.get(name).cloned().unwrap_or_default()
    }
}

impl PolicyEnvironment {
    fn new(input: &ResolvedInput, context: &NodeContext) -> Self {
        let mut execution = context.execution.clone();
        if !input.snapshot.node_cache.is_empty() {
            execution.metadata.insert(
                NODE_CACHE_METADATA_KEY.into(),
                Value::Object(input.snapshot.node_cache.clone().into_iter().collect()),
            );
        }
        Self {
            event: Value::Object(input.snapshot.event.clone()),
            context: Value::Object(input.snapshot.context.clone()),
            outputs: input
                .snapshot
                .node_outputs
                .iter()
                .map(|(name, output)| (name.clone(), Value::Object(output.clone())))
                .collect(),
            errors: HashMap::new(),
            statuses: NodeStatuses(
                input
                    .snapshot
                    .node_statuses
                    .iter()
                    .map(|(name, status)| (name.clone(), status.to_string()))
                    .collect(),
            ),
            variables: input.snapshot.variables.clone(),
            config: input.snapshot.config.clone(),
            consts: input.snapshot.consts.clone(),
            cache_generation: input.cache_generation,
            execution,
            strict_null_comparisons: input.snapshot.strict_null_comparisons,
        }
    }

    fn env(&self) -> Env<'_> {
        Env {
            event: &self.event,
            context: &self.context,
            outputs: &self.outputs,
            errors: &self.errors,
            statuses: &self.statuses,
            secrets: SecretMode::Deny,
            cache_generation: self.cache_generation,
            variables: &self.variables,
            config: &self.config,
            consts: &self.consts,
            execution: &self.execution,
            item: None,
            accumulator: None,
            current_output: None,
            strict_null_comparisons: self.strict_null_comparisons,
            ..Env::empty()
        }
    }
}

pub(super) async fn run(
    context: &NodeContext,
    node: &NodeDefinition,
    input: ResolvedInput,
    runtime: &NodeRuntime,
    operator: Box<dyn NodeOperator>,
    output_validator: Option<&SchemaValidator>,
    schema_mode: SchemaMode,
) -> Result<(RunOutcome, Option<NodeCacheRecord>), ExecutorError> {
    if runtime.ports.node_cache_policy_disabled {
        return run_operator(context, input, runtime, operator)
            .await
            .map(|outcome| (outcome, None));
    }
    let Some(policy) = node.policies.cache.as_ref() else {
        return run_operator(context, input, runtime, operator)
            .await
            .map(|outcome| (outcome, None));
    };
    let provider = runtime
        .cache
        .as_ref()
        .cloned()
        .ok_or_else(|| classified_cache_error("node cache provider is not configured"))?;
    let environment = PolicyEnvironment::new(&input, context);

    if let Some(condition) = policy.condition.as_ref()
        && !evaluate_bool(condition, &environment, None)?
    {
        record_cache_result("bypass");
        return run_operator_with_record(
            context,
            input,
            runtime,
            operator,
            cache_record(NodeCacheResult::Bypass, Some(NodeCacheReason::Condition)),
        )
        .await;
    }

    if input
        .secret_scope
        .as_ref()
        .is_some_and(|scope| !scope.is_empty())
    {
        record_cache_result("skipped");
        return run_operator_with_record(
            context,
            input,
            runtime,
            operator,
            cache_record(NodeCacheResult::Skipped, Some(NodeCacheReason::Secret)),
        )
        .await;
    }

    let key_value = evaluate(&policy.key, &environment, None)?;
    let key = storage_key(context, node, policy, &key_value)?;
    let lock = policy
        .single_flight_enabled()
        .then(|| single_flight_lock(&key));
    let _flight_guard = match lock.as_ref() {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };

    let lookup_enabled = policy
        .lookup_when
        .as_ref()
        .map(|expression| evaluate_bool(expression, &environment, None))
        .transpose()?
        .unwrap_or(true);
    let mut record = if lookup_enabled {
        let started = Instant::now();
        let result = provider.get(context, &key).await;
        record_lookup_latency(started.elapsed());
        match result {
            Ok(Some(bytes)) => match decode_envelope(&bytes) {
                Ok(envelope) => {
                    record_cache_result("hit");
                    return Ok((
                        RunOutcome::Complete(envelope.output),
                        Some(NodeCacheRecord {
                            result: NodeCacheResult::Hit,
                            reason: None,
                            stored_at_ms: Some(envelope.stored_at_ms),
                            origin_execution_id: Some(envelope.origin_execution_id),
                            error_code: None,
                        }),
                    ));
                }
                Err(_) => {
                    record_cache_result("bypass");
                    if policy.effective_on_error() == CacheErrorPolicy::Fail {
                        return Err(classified_cache_error("node cache entry is invalid"));
                    }
                    let record = NodeCacheRecord {
                        result: NodeCacheResult::Bypass,
                        reason: Some(NodeCacheReason::Error),
                        stored_at_ms: None,
                        origin_execution_id: None,
                        error_code: Some("invalid_envelope".into()),
                    };
                    return run_operator_with_record(context, input, runtime, operator, record)
                        .await;
                }
            },
            Ok(None) => {
                record_cache_result("miss");
                cache_record(NodeCacheResult::Miss, None)
            }
            Err(_) => {
                record_cache_result("bypass");
                if policy.effective_on_error() == CacheErrorPolicy::Fail {
                    return Err(classified_cache_error("node cache lookup failed"));
                }
                let record = NodeCacheRecord {
                    result: NodeCacheResult::Bypass,
                    reason: Some(NodeCacheReason::Error),
                    stored_at_ms: None,
                    origin_execution_id: None,
                    error_code: Some("provider_error".into()),
                };
                return run_operator_with_record(context, input, runtime, operator, record).await;
            }
        }
    } else {
        record_cache_result("skipped");
        cache_record(NodeCacheResult::Skipped, Some(NodeCacheReason::LookupWhen))
    };

    let outcome = run_operator(context, input, runtime, operator).await?;
    let RunOutcome::Complete(output) = &outcome else {
        return Ok((outcome, Some(record)));
    };
    match prepare_store(
        context,
        node,
        policy,
        output,
        &environment,
        output_validator,
        schema_mode,
    ) {
        StoreResult::Prepared {
            bytes,
            ttl,
            stored_at_ms,
        } if policy.effective_on_error() == CacheErrorPolicy::Fail
            || policy.single_flight_enabled() =>
        {
            match provider.set(context, &key, bytes, ttl).await {
                Ok(()) => {
                    record.stored_at_ms = Some(stored_at_ms);
                    record.origin_execution_id =
                        Some(context.execution.execution.execution_id.to_string());
                }
                Err(_) if policy.effective_on_error() == CacheErrorPolicy::Fail => {
                    return Err(classified_cache_error("node cache store failed"));
                }
                Err(_) => {
                    record.result = NodeCacheResult::Bypass;
                    record.reason = Some(NodeCacheReason::Error);
                    record.error_code = Some("provider_error".into());
                    record_cache_result("bypass");
                }
            }
        }
        StoreResult::Prepared { bytes, ttl, .. } => {
            let provider = Arc::clone(&provider);
            let context = context.clone();
            let key = key.clone();
            let platform = runtime.execution_platform().unwrap_or(&DEFAULT_PLATFORM);
            let _handle = platform.spawn(
                async move {
                    if provider.set(&context, &key, bytes, ttl).await.is_err() {
                        record_cache_result("bypass");
                        tracing::warn!(error_code = "provider_error", "node cache store failed");
                    }
                }
                .boxed(),
            );
        }
        StoreResult::Skipped(reason) => {
            if lookup_enabled {
                record.result = NodeCacheResult::Skipped;
                record.reason = Some(reason);
                record_cache_result("skipped");
            } else {
                record.stored_at_ms = None;
                record.origin_execution_id = None;
            }
        }
        StoreResult::Error(error_code) => {
            if policy.effective_on_error() == CacheErrorPolicy::Fail {
                return Err(classified_cache_error("node cache store failed"));
            }
            record.result = NodeCacheResult::Bypass;
            record.reason = Some(NodeCacheReason::Error);
            record.error_code = Some(error_code.into());
            record_cache_result("bypass");
        }
    }
    Ok((outcome, Some(record)))
}

enum StoreResult {
    Prepared {
        bytes: Vec<u8>,
        ttl: ChronoDuration,
        stored_at_ms: i64,
    },
    Skipped(NodeCacheReason),
    Error(&'static str),
}

fn prepare_store(
    context: &NodeContext,
    node: &NodeDefinition,
    policy: &CachePolicy,
    output: &Output,
    environment: &PolicyEnvironment,
    output_validator: Option<&SchemaValidator>,
    schema_mode: SchemaMode,
) -> StoreResult {
    if output_validator.is_some_and(|validator| {
        validator
            .validate_with_mode(&Value::Object(output.values.clone()), schema_mode)
            .is_err()
    }) {
        return StoreResult::Skipped(NodeCacheReason::OutputValidation);
    }
    if let Some(expression) = policy.store_when.as_ref() {
        let current_output = Value::Object(output.values.clone());
        match evaluate_bool(expression, environment, Some((&node.id, &current_output))) {
            Ok(true) => {}
            Ok(false) => return StoreResult::Skipped(NodeCacheReason::StoreWhen),
            Err(_) => return StoreResult::Error("expression_error"),
        }
    }

    let ttl_seconds = if let Some(expression) = policy.expires_at.as_ref() {
        let current_output = Value::Object(output.values.clone());
        let value = match evaluate(expression, environment, Some((&node.id, &current_output))) {
            Ok(value) => value,
            Err(_) => return StoreResult::Error("expression_error"),
        };
        let Some(expiry_ms) = timestamp_millis(&value) else {
            return StoreResult::Skipped(NodeCacheReason::Expiry);
        };
        let now_ms = context.authority_now().timestamp_millis();
        let remaining_ms = expiry_ms.saturating_sub(now_ms);
        if remaining_ms <= 0 {
            return StoreResult::Skipped(NodeCacheReason::Expiry);
        }
        if remaining_ms < 1000 {
            return StoreResult::Skipped(NodeCacheReason::Expiry);
        }
        let maximum_ms = i64::try_from(policy.effective_max_ttl_seconds())
            .unwrap_or(i64::MAX)
            .saturating_mul(1000);
        (remaining_ms.min(maximum_ms) / 1000).max(1) as u64
    } else {
        let Some(ttl) = policy.ttl_seconds.filter(|ttl| *ttl > 0) else {
            return StoreResult::Skipped(NodeCacheReason::Ttl);
        };
        ttl.min(policy.effective_max_ttl_seconds())
    };

    let stored_at_ms = context.authority_now().timestamp_millis();
    let mut envelope = CacheEnvelope {
        v: ENVELOPE_VERSION,
        output: output.clone(),
        output_digest: String::new(),
        stored_at_ms,
        origin_execution_id: context.execution.execution.execution_id.to_string(),
    };
    let Ok(bytes) = encode_envelope(&mut envelope) else {
        return StoreResult::Error("encoding_error");
    };
    if bytes.len() as u64 > policy.effective_max_value_bytes() {
        return StoreResult::Skipped(NodeCacheReason::Oversize);
    }
    let ttl = ChronoDuration::seconds(i64::try_from(ttl_seconds).unwrap_or(i64::MAX));
    StoreResult::Prepared {
        bytes,
        ttl,
        stored_at_ms,
    }
}

async fn run_operator(
    context: &NodeContext,
    input: ResolvedInput,
    runtime: &NodeRuntime,
    operator: Box<dyn NodeOperator>,
) -> Result<RunOutcome, ExecutorError> {
    operator
        .run(context, input, runtime)
        .await
        .map_err(|error| match error {
            Error::Classified(failure) => ExecutorError::Classified(failure),
            other => ExecutorError::Failed(other.to_string()),
        })
}

async fn run_operator_with_record(
    context: &NodeContext,
    input: ResolvedInput,
    runtime: &NodeRuntime,
    operator: Box<dyn NodeOperator>,
    record: NodeCacheRecord,
) -> Result<(RunOutcome, Option<NodeCacheRecord>), ExecutorError> {
    run_operator(context, input, runtime, operator)
        .await
        .map(|outcome| (outcome, Some(record)))
}

fn evaluate(
    expression: &Value,
    environment: &PolicyEnvironment,
    current_output: Option<(&str, &Value)>,
) -> Result<Value, ExecutorError> {
    let env = environment.env();
    let env = current_output.map_or(env, |(node, output)| env.with_current_output(node, output));
    ExpressionResolver::resolve_owned(expression, &env)
        .map_err(|_| ExecutorError::Failed("node cache expression failed".into()))
}

fn evaluate_bool(
    expression: &Value,
    environment: &PolicyEnvironment,
    current_output: Option<(&str, &Value)>,
) -> Result<bool, ExecutorError> {
    evaluate(expression, environment, current_output)?
        .as_bool()
        .ok_or_else(|| ExecutorError::Failed("node cache condition must be boolean".into()))
}

fn storage_key(
    context: &NodeContext,
    node: &NodeDefinition,
    policy: &CachePolicy,
    key: &Value,
) -> Result<String, ExecutorError> {
    let owner = match policy.effective_scope() {
        CacheKeyScope::Node => DocumentHash::node_fingerprint(node)
            .map_err(|_| ExecutorError::Failed("node cache fingerprint failed".into()))?,
        CacheKeyScope::Shared => {
            let namespace = policy
                .namespace
                .as_deref()
                .filter(|namespace| valid_namespace(namespace))
                .ok_or_else(|| ExecutorError::Failed("invalid node cache namespace".into()))?;
            namespace.to_owned()
        }
    };
    let canonical = CanonicalJson::to_vec(key)
        .map_err(|_| ExecutorError::Failed("node cache key is invalid".into()))?;
    let digest = hex::encode(Sha256::digest(canonical));
    let scope = &context.execution.scope;
    let encoding_profile = if cfg!(feature = "node-cache-compression") {
        "zstd"
    } else {
        "raw"
    };
    Ok(format!(
        "flektor:nodecache:v1:{}:{}:{}:{}:{}",
        scope.canonical_key(),
        scope.organization_id,
        encoding_profile,
        owner,
        digest
    ))
}

fn valid_namespace(namespace: &str) -> bool {
    let mut characters = namespace.chars();
    characters
        .next()
        .is_some_and(|character| character.is_ascii_alphabetic())
        && namespace.len() <= 128
        && characters.all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-')
        })
}

fn encode_envelope(envelope: &mut CacheEnvelope) -> Result<Vec<u8>, CoreError> {
    let output_bytes =
        CanonicalJson::serialize(&envelope.output).map_err(|_| CoreError::InvalidCommand {
            reason: "node cache output cannot be encoded".into(),
        })?;
    envelope.output_digest = hex::encode(Sha256::digest(output_bytes));
    let payload = serde_json::to_vec(envelope).map_err(|_| CoreError::InvalidCommand {
        reason: "node cache envelope cannot be encoded".into(),
    })?;
    if payload.len() > MAX_DECODED_ENVELOPE_BYTES {
        return Err(CoreError::InvalidCommand {
            reason: "node cache envelope exceeds its decoded limit".into(),
        });
    }
    #[cfg(feature = "node-cache-compression")]
    if payload.len() > COMPRESS_AFTER_BYTES {
        let compressed =
            StreamEncodeAll(payload.as_slice(), 0).map_err(|_| CoreError::InvalidCommand {
                reason: "node cache envelope cannot be compressed".into(),
            })?;
        let mut encoded = Vec::with_capacity(compressed.len().saturating_add(1));
        encoded.push(ZSTD_PREFIX);
        encoded.extend(compressed);
        return Ok(encoded);
    }
    let mut encoded = Vec::with_capacity(payload.len().saturating_add(1));
    encoded.push(RAW_PREFIX);
    encoded.extend(payload);
    Ok(encoded)
}

fn decode_envelope(bytes: &[u8]) -> Result<CacheEnvelope, CoreError> {
    let (prefix, payload) = bytes
        .split_first()
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "node cache entry is empty".into(),
        })?;
    let decoded = match prefix {
        &RAW_PREFIX => payload.to_vec(),
        #[cfg(feature = "node-cache-compression")]
        &ZSTD_PREFIX => {
            let decoder = zstd::stream::read::Decoder::new(payload).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "node cache entry cannot be decompressed".into(),
                }
            })?;
            let mut decoded = Vec::new();
            decoder
                .take(MAX_DECODED_ENVELOPE_BYTES as u64 + 1)
                .read_to_end(&mut decoded)
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "node cache entry cannot be decompressed".into(),
                })?;
            decoded
        }
        _ => {
            return Err(CoreError::InvalidCommand {
                reason: "node cache entry has an unknown encoding".into(),
            });
        }
    };
    if decoded.len() > MAX_DECODED_ENVELOPE_BYTES {
        return Err(CoreError::InvalidCommand {
            reason: "node cache entry exceeds its decoded limit".into(),
        });
    }
    let envelope: CacheEnvelope =
        serde_json::from_slice(&decoded).map_err(|_| CoreError::InvalidCommand {
            reason: "node cache entry is malformed".into(),
        })?;
    if envelope.v != ENVELOPE_VERSION {
        return Err(CoreError::InvalidCommand {
            reason: "node cache entry version is unsupported".into(),
        });
    }
    let output_bytes =
        CanonicalJson::serialize(&envelope.output).map_err(|_| CoreError::InvalidCommand {
            reason: "node cache output is malformed".into(),
        })?;
    let digest = hex::encode(Sha256::digest(output_bytes));
    if digest != envelope.output_digest {
        return Err(CoreError::InvalidCommand {
            reason: "node cache output digest does not match".into(),
        });
    }
    Ok(envelope)
}

fn timestamp_millis(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(timestamp) => DateTime::parse_from_rfc3339(timestamp)
            .ok()
            .map(|timestamp| timestamp.timestamp_millis()),
        _ => None,
    }
}

fn single_flight_lock(key: &str) -> Arc<AsyncMutex<()>> {
    let locks = SINGLE_FLIGHT.get_or_init(|| StdMutex::new(HashMap::new()));
    let mut locks = locks.lock().unwrap_or_else(SyncPoisonError::into_inner);
    locks.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(AsyncMutex::new(()));
    locks.insert(key.to_owned(), Arc::downgrade(&lock));
    lock
}

fn classified_cache_error(message: &'static str) -> ExecutorError {
    ExecutorError::Classified(Box::new(NodeFailure::new(
        ErrorCode::CapabilityIncompatible,
        message,
        FailureBehavior::Fail,
    )))
}

fn cache_record(result: NodeCacheResult, reason: Option<NodeCacheReason>) -> NodeCacheRecord {
    NodeCacheRecord {
        result,
        reason,
        stored_at_ms: None,
        origin_execution_id: None,
        error_code: None,
    }
}

fn record_cache_result(result: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!("flektor_node_cache_total", "result" => result).increment(1);
    let _ = result;
}

fn record_lookup_latency(duration: TimeDuration) {
    #[cfg(feature = "metrics")]
    metrics::histogram!("flektor_node_cache_lookup_seconds").record(duration.as_secs_f64());
    let _ = duration;
}

#[cfg(test)]
mod tests {
    use super::{
        CacheEnvelope, PolicyEnvironment, StoreResult, decode_envelope, encode_envelope, evaluate,
        prepare_store, run, storage_key,
    };
    use crate::contracts::ports::{CacheProvider, Error, NodeOperator, NodeRuntime, RuntimePorts};
    use crate::domain::context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope};
    use crate::domain::error::CoreError;
    use crate::domain::node::{
        CacheErrorPolicy, CacheKeyScope, CachePolicy, ExecutionSnapshot, NodeDefinition, Output,
        ResolvedInput, RunOutcome,
    };
    use crate::domain::runtime::{SecretScope, SecretString};
    use crate::domain::state::{AttemptRecord, NodeCacheReason, NodeCacheResult};
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::{SchemaLimits, SchemaMode, SchemaValidator};
    use async_trait::async_trait;
    use chrono::Duration as ChronoDuration;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::task::yield_now as TaskYieldNow;

    #[derive(Default)]
    struct MemoryCache(Mutex<HashMap<String, Vec<u8>>>);

    #[async_trait]
    impl CacheProvider for MemoryCache {
        async fn get(
            &self,
            _context: &NodeContext,
            key: &str,
        ) -> Result<Option<Vec<u8>>, CoreError> {
            Ok(self.0.lock().expect("cache lock").get(key).cloned())
        }

        async fn set(
            &self,
            _context: &NodeContext,
            key: &str,
            value: Vec<u8>,
            _ttl: ChronoDuration,
        ) -> Result<(), CoreError> {
            self.0
                .lock()
                .expect("cache lock")
                .insert(key.to_owned(), value);
            Ok(())
        }

        async fn delete(&self, _context: &NodeContext, key: &str) -> Result<bool, CoreError> {
            Ok(self.0.lock().expect("cache lock").remove(key).is_some())
        }

        async fn exists(&self, _context: &NodeContext, key: &str) -> Result<bool, CoreError> {
            Ok(self.0.lock().expect("cache lock").contains_key(key))
        }
    }

    struct FailingCache;

    struct FailingStoreCache;

    #[async_trait]
    impl CacheProvider for FailingCache {
        async fn get(
            &self,
            _context: &NodeContext,
            _key: &str,
        ) -> Result<Option<Vec<u8>>, CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "cache unavailable".into(),
            })
        }

        async fn set(
            &self,
            _context: &NodeContext,
            _key: &str,
            _value: Vec<u8>,
            _ttl: ChronoDuration,
        ) -> Result<(), CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "cache unavailable".into(),
            })
        }

        async fn delete(&self, _context: &NodeContext, _key: &str) -> Result<bool, CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "cache unavailable".into(),
            })
        }

        async fn exists(&self, _context: &NodeContext, _key: &str) -> Result<bool, CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "cache unavailable".into(),
            })
        }
    }

    #[async_trait]
    impl CacheProvider for FailingStoreCache {
        async fn get(
            &self,
            _context: &NodeContext,
            _key: &str,
        ) -> Result<Option<Vec<u8>>, CoreError> {
            Ok(None)
        }

        async fn set(
            &self,
            _context: &NodeContext,
            _key: &str,
            _value: Vec<u8>,
            _ttl: ChronoDuration,
        ) -> Result<(), CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "cache unavailable".into(),
            })
        }

        async fn delete(&self, _context: &NodeContext, _key: &str) -> Result<bool, CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "cache unavailable".into(),
            })
        }

        async fn exists(&self, _context: &NodeContext, _key: &str) -> Result<bool, CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "cache unavailable".into(),
            })
        }
    }

    struct CountingOperator {
        spec: NodeDefinition,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl NodeOperator for CountingOperator {
        fn spec(&self) -> &NodeDefinition {
            &self.spec
        }

        async fn run(
            &self,
            _context: &NodeContext,
            _input: ResolvedInput,
            _runtime: &NodeRuntime,
        ) -> Result<RunOutcome, Error> {
            TaskYieldNow().await;
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(RunOutcome::Complete(Output {
                values: JsonMap::from_iter([("answer".into(), json!(42))]),
                ..Output::default()
            }))
        }
    }

    fn cached_node() -> NodeDefinition {
        let mut node = serde_json::from_value::<NodeDefinition>(json!({
            "id": "evaluate", "operation": "core.mapping", "input": {}
        }))
        .expect("node");
        node.policies.cache = Some(CachePolicy {
            key: json!("applicant-42"),
            ttl_seconds: Some(60),
            condition: None,
            scope: None,
            namespace: None,
            on_error: None,
            max_value_bytes: None,
            store_when: None,
            expires_at: None,
            max_ttl_seconds: None,
            lookup_when: None,
            single_flight: Some(true),
        });
        node
    }

    fn resolved_input(node: &NodeDefinition) -> ResolvedInput {
        ResolvedInput {
            node: Arc::new(node.clone()),
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        }
    }

    #[test]
    fn cache_envelopes_round_trip_small_and_large_outputs() {
        let mut small = CacheEnvelope {
            v: 1,
            output: Output {
                values: JsonMap::from_iter([("answer".into(), json!(42))]),
                ..Output::default()
            },
            output_digest: String::new(),
            stored_at_ms: 10,
            origin_execution_id: "execution-1".into(),
        };
        let encoded = encode_envelope(&mut small).expect("encode");
        assert_eq!(
            decode_envelope(&encoded).expect("decode").output.values["answer"],
            42
        );

        let mut large = CacheEnvelope {
            output: Output {
                values: JsonMap::from_iter([("body".into(), json!("x".repeat(8192)))]),
                ..Output::default()
            },
            ..small
        };
        let encoded = encode_envelope(&mut large).expect("encode large");
        #[cfg(feature = "node-cache-compression")]
        assert_eq!(encoded[0], b'Z');
        #[cfg(not(feature = "node-cache-compression"))]
        assert_eq!(encoded[0], b'J');
        assert_eq!(
            decode_envelope(&encoded)
                .expect("decode large")
                .output
                .values["body"],
            "x".repeat(8192)
        );
    }

    #[test]
    fn cache_hit_attempt_fixture_preserves_source_and_trace_metadata() {
        let attempt: AttemptRecord = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/node-cache-attempt.json"
        ))
        .expect("cache attempt fixture");

        assert_eq!(attempt.source.as_deref(), Some("cache"));
        assert_eq!(
            attempt.cache.expect("cache trace").result,
            NodeCacheResult::Hit
        );

        let old_attempt: AttemptRecord = serde_json::from_value(json!({
            "attempt": 1,
            "status": "succeeded",
            "at": "2026-12-03T00:00:00Z"
        }))
        .expect("pre-cache attempt remains readable");
        assert!(old_attempt.source.is_none());
        assert!(old_attempt.cache.is_none());
    }

    #[test]
    fn cache_key_scopes_node_fingerprint_and_shared_namespace() {
        let scope = ProductScope::new("org", "project", "prod").expect("scope");
        let context = NodeContext {
            execution: ExecutionContext {
                execution: ExecutionRef::new("execution-1", "run-1").expect("execution"),
                scope: scope.clone(),
                ..Default::default()
            },
            ..Default::default()
        };
        let node = serde_json::from_value::<NodeDefinition>(json!({
            "id": "evaluate", "operation": "core.mapping", "input": {}
        }))
        .expect("node");
        let value = json!({"applicant": 42});
        let node_policy = CachePolicy {
            key: value.clone(),
            ttl_seconds: Some(60),
            condition: None,
            scope: None,
            namespace: None,
            on_error: None,
            max_value_bytes: None,
            store_when: None,
            expires_at: None,
            max_ttl_seconds: None,
            lookup_when: None,
            single_flight: None,
        };
        let node_key = storage_key(&context, &node, &node_policy, &value).expect("node key");
        let shared_policy = CachePolicy {
            scope: Some(CacheKeyScope::Shared),
            namespace: Some("decision-reuse".into()),
            ..node_policy
        };
        let shared_key = storage_key(&context, &node, &shared_policy, &value).expect("shared key");
        assert!(node_key.contains("org/project/prod:org:"));
        assert!(shared_key.contains(":decision-reuse:"));
        assert_ne!(node_key, shared_key);
    }

    #[tokio::test]
    async fn a_cache_hit_reuses_the_journalable_output_without_running_the_operator() {
        let node = cached_node();
        let context = NodeContext {
            execution: ExecutionContext {
                execution: ExecutionRef::new("execution-1", "run-1").expect("execution"),
                now: Some(chrono::Utc::now()),
                ..Default::default()
            },
            ..Default::default()
        };
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));

        let first = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("first run");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(first.1.expect("cache trace").result, NodeCacheResult::Miss);

        let second = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("cache hit");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(second.1.expect("cache trace").result, NodeCacheResult::Hit);
        assert!(
            matches!(second.0, RunOutcome::Complete(Output { values, .. }) if values["answer"] == 42)
        );
    }

    #[tokio::test]
    async fn disabling_node_cache_policy_runs_the_operator_without_lookup_or_record() {
        let node = cached_node();
        let context = NodeContext::new();
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider),
            ports: RuntimePorts {
                node_cache_policy_disabled: true,
                ..RuntimePorts::default()
            },
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));

        let result = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("cache-disabled run");

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(result.1.is_none());
    }

    #[tokio::test]
    async fn zero_ttl_runs_the_operator_without_storing_a_result() {
        let mut node = cached_node();
        let policy = node.policies.cache.as_mut().expect("cache policy");
        policy.ttl_seconds = Some(0);
        policy.single_flight = Some(true);
        let context = NodeContext::new();
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider.clone()),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));

        for _ in 0..2 {
            let result = run(
                &context,
                &node,
                resolved_input(&node),
                &runtime,
                Box::new(CountingOperator {
                    spec: node.clone(),
                    calls: Arc::clone(&calls),
                }),
                None,
                SchemaMode::Enforce,
            )
            .await
            .expect("zero-TTL run");
            let record = result.1.expect("cache trace");
            assert_eq!(record.result, NodeCacheResult::Skipped);
            assert_eq!(record.reason, Some(NodeCacheReason::Ttl));
        }

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(provider.0.lock().expect("cache lock").is_empty());
    }

    #[tokio::test]
    async fn secret_scoped_outputs_are_not_stored() {
        let node = cached_node();
        let context = NodeContext::new();
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider.clone()),
            ..Default::default()
        };
        let scope = SecretScope::new(HashMap::from([(
            "TOKEN".into(),
            SecretString::new("secret-value"),
        )]));
        let mut input = resolved_input(&node);
        input.secret_scope = Some(Arc::new(scope));
        let calls = Arc::new(AtomicUsize::new(0));

        let result = run(
            &context,
            &node,
            input,
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("secret-scoped run");

        let record = result.1.expect("cache trace");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(record.result, NodeCacheResult::Skipped);
        assert_eq!(record.reason, Some(NodeCacheReason::Secret));
        assert!(provider.0.lock().expect("cache lock").is_empty());
    }

    #[tokio::test]
    async fn false_store_condition_skips_the_write() {
        let mut node = cached_node();
        let policy = node.policies.cache.as_mut().expect("cache policy");
        policy.store_when = Some(json!({"$eq": [1, 2]}));
        policy.single_flight = Some(true);
        let context = NodeContext::new();
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider.clone()),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));

        let result = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("conditional-store run");

        let record = result.1.expect("cache trace");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(record.result, NodeCacheResult::Skipped);
        assert_eq!(record.reason, Some(NodeCacheReason::StoreWhen));
        assert!(provider.0.lock().expect("cache lock").is_empty());
    }

    #[tokio::test]
    async fn false_lookup_condition_bypasses_cache_and_runs_the_operator() {
        let mut node = cached_node();
        node.policies
            .cache
            .as_mut()
            .expect("cache policy")
            .condition = Some(json!(false));
        let context = NodeContext::new();
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider.clone()),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let result = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("condition bypass run");

        let record = result.1.expect("cache trace");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(record.result, NodeCacheResult::Bypass);
        assert_eq!(record.reason, Some(NodeCacheReason::Condition));
        assert!(provider.0.lock().expect("cache lock").is_empty());
    }

    #[tokio::test]
    async fn lookup_when_false_skips_reads_but_still_stores_successful_outputs() {
        let mut node = cached_node();
        let policy = node.policies.cache.as_mut().expect("cache policy");
        policy.lookup_when = Some(json!(false));
        policy.single_flight = Some(true);
        let context = NodeContext::new();
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider.clone()),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let result = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("lookup-disabled run");

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            result.1.expect("cache trace").reason,
            Some(NodeCacheReason::LookupWhen)
        );
        assert_eq!(provider.0.lock().expect("cache lock").len(), 1);
    }

    #[tokio::test]
    async fn concurrent_single_flight_misses_only_run_the_operator_once() {
        let node = cached_node();
        let context = NodeContext::new();
        let provider = Arc::new(MemoryCache::default());
        let runtime = NodeRuntime {
            cache: Some(provider),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let first = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        );
        let second = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        );
        let (first, second) = tokio::join!(first, second);

        assert!(first.is_ok());
        assert!(second.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn node_cache_hit_metadata_is_available_to_later_expressions() {
        let node = cached_node();
        let context = NodeContext::new();
        let mut input = resolved_input(&node);
        let mut snapshot = ExecutionSnapshot::default();
        snapshot
            .node_cache
            .insert("evaluate".into(), json!({"hit": true}));
        input.snapshot = Arc::new(snapshot);
        let environment = PolicyEnvironment::new(&input, &context);

        assert_eq!(
            evaluate(&json!("@node.evaluate.cache.hit"), &environment, None)
                .expect("cache-hit metadata expression"),
            json!(true)
        );
    }

    #[tokio::test]
    async fn provider_errors_bypass_by_default_and_fail_when_requested() {
        let node = cached_node();
        let context = NodeContext::new();
        let runtime = NodeRuntime {
            cache: Some(Arc::new(FailingCache)),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));

        let bypass = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await
        .expect("default bypass");
        let record = bypass.1.expect("bypass trace");
        assert_eq!(record.result, NodeCacheResult::Bypass);
        assert_eq!(record.error_code.as_deref(), Some("provider_error"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let mut fail_node = cached_node();
        fail_node
            .policies
            .cache
            .as_mut()
            .expect("cache policy")
            .on_error = Some(CacheErrorPolicy::Fail);
        let failed = run(
            &context,
            &fail_node,
            resolved_input(&fail_node),
            &runtime,
            Box::new(CountingOperator {
                spec: fail_node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await;

        assert!(failed.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn store_errors_fail_only_when_the_policy_requests_it() {
        let mut node = cached_node();
        node.policies.cache.as_mut().expect("cache policy").on_error = Some(CacheErrorPolicy::Fail);
        let context = NodeContext::new();
        let runtime = NodeRuntime {
            cache: Some(Arc::new(FailingStoreCache)),
            ..Default::default()
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let result = run(
            &context,
            &node,
            resolved_input(&node),
            &runtime,
            Box::new(CountingOperator {
                spec: node.clone(),
                calls: Arc::clone(&calls),
            }),
            None,
            SchemaMode::Enforce,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn expiry_skips_missing_and_past_values_and_caps_future_ttl() {
        let node = cached_node();
        let context = NodeContext::new();
        let input = resolved_input(&node);
        let environment = PolicyEnvironment::new(&input, &context);
        let output = Output {
            values: JsonMap::from_iter([("answer".into(), json!(42))]),
            ..Output::default()
        };

        for expiry in [json!(null), json!(0)] {
            let mut policy = node.policies.cache.clone().expect("cache policy");
            policy.ttl_seconds = None;
            policy.expires_at = Some(expiry);
            assert!(matches!(
                prepare_store(
                    &context,
                    &node,
                    &policy,
                    &output,
                    &environment,
                    None,
                    SchemaMode::Enforce,
                ),
                StoreResult::Skipped(NodeCacheReason::Expiry)
            ));
        }

        let mut policy = node.policies.cache.clone().expect("cache policy");
        policy.ttl_seconds = None;
        policy.expires_at = Some(json!(chrono::Utc::now().timestamp_millis() + 120_000));
        policy.max_ttl_seconds = Some(30);
        match prepare_store(
            &context,
            &node,
            &policy,
            &output,
            &environment,
            None,
            SchemaMode::Enforce,
        ) {
            StoreResult::Prepared { ttl, .. } => assert_eq!(ttl.num_seconds(), 30),
            StoreResult::Skipped(reason) => panic!("unexpected skip: {reason:?}"),
            StoreResult::Error(error) => panic!("unexpected error: {error}"),
        }
    }

    #[test]
    fn oversized_and_schema_invalid_outputs_are_not_stored() {
        let node = cached_node();
        let context = NodeContext::new();
        let input = resolved_input(&node);
        let environment = PolicyEnvironment::new(&input, &context);
        let output = Output {
            values: JsonMap::from_iter([("answer".into(), json!(42))]),
            ..Output::default()
        };

        let mut policy = node.policies.cache.clone().expect("cache policy");
        policy.max_value_bytes = Some(1);
        assert!(matches!(
            prepare_store(
                &context,
                &node,
                &policy,
                &output,
                &environment,
                None,
                SchemaMode::Enforce,
            ),
            StoreResult::Skipped(NodeCacheReason::Oversize)
        ));

        let schema = JsonMap::from_iter([
            ("type".into(), json!("object")),
            ("required".into(), json!(["ok"])),
        ]);
        let validator =
            SchemaValidator::compile(&schema, SchemaLimits::default()).expect("output schema");
        policy.max_value_bytes = None;
        assert!(matches!(
            prepare_store(
                &context,
                &node,
                &policy,
                &output,
                &environment,
                Some(&validator),
                SchemaMode::Enforce,
            ),
            StoreResult::Skipped(NodeCacheReason::OutputValidation)
        ));
    }
}
