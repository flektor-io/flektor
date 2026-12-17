use std::collections::BTreeMap;
use std::sync::OnceLock;

use metrics::{counter, histogram};
use redis::{Pipeline, Script};
use serde_json::{Value, json};
use sha2::Digest;
use tokio::time::{Instant, timeout_at};

use super::{
    CacheBinding, CacheCodec, DataErrorClass, MAX_BATCH_BYTES, MAX_COUNTER_SAFE_INTEGER,
    OperatorError, RedisCacheOperation, RedisCacheProvider, RedisConnection, StoredEnvelope,
};

const INCREMENT_SCRIPT: &str = r#"
local effect_enabled = ARGV[6] == '1'
if effect_enabled then
  local previous = redis.call('GET', KEYS[2])
  if previous then return {2, previous} end
end
local current = redis.call('GET', KEYS[1])
local old = 0
if current then
  old = tonumber(current)
  if not old or old ~= math.floor(old) or math.abs(old) > 9007199254740991 then
    return redis.error_reply('FLEKTOR_CACHE_COUNTER')
  end
end
local result = old + tonumber(ARGV[1]) * tonumber(ARGV[2])
if math.abs(result) > 9007199254740991 or result < tonumber(ARGV[4]) or result > tonumber(ARGV[5]) then
  return {0, old}
end
if current then
  local remaining = redis.call('PTTL', KEYS[1])
  redis.call('SET', KEYS[1], string.format('%.0f', result))
  if remaining >= 0 then redis.call('PEXPIRE', KEYS[1], remaining) end
else
  redis.call('SET', KEYS[1], string.format('%.0f', result), 'PX', ARGV[3])
end
if effect_enabled then
  redis.call('SET', KEYS[2], string.format('%.0f', result), 'PX', ARGV[7])
end
return {1, result}
"#;

const SET_IF_ABSENT_SCRIPT: &str = r#"
local result = redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2], 'NX')
if not result then return 0 end
redis.call('DEL', KEYS[2], KEYS[3])
return 1
"#;

const COMPARE_AND_SET_SCRIPT: &str = r#"
local current = redis.call('GET', KEYS[1])
if ARGV[1] == '' then
  if current then return 0 end
else
  if not current or string.sub(current, 21, 52) ~= ARGV[1] then return 0 end
end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
redis.call('DEL', KEYS[2], KEYS[3])
return 1
"#;

const INVALIDATE_NAMESPACE_SCRIPT: &str = r#"
if ARGV[2] == '1' then
  local previous = redis.call('GET', KEYS[2])
  if previous then return previous end
end
local generation = redis.call('INCR', KEYS[1])
if ARGV[2] == '1' then redis.call('SET', KEYS[2], generation, 'PX', ARGV[1]) end
return generation
"#;

const GET_STALE_SCRIPT: &str = r#"
if redis.call('EXISTS', KEYS[2]) == 1 then return {-1, false, -2} end
local current = redis.call('GET', KEYS[1])
if not current then return {0, false, -2} end
local remaining = redis.call('PTTL', KEYS[1])
local stale_for = tonumber(ARGV[1])
if stale_for > 0 and remaining >= 0 and remaining <= stale_for then
  local lock_ttl = math.min(stale_for, 30000)
  local acquired = redis.call('SET', KEYS[3], '1', 'NX', 'PX', lock_ttl)
  return {acquired and 2 or 1, current, remaining}
end
return {3, current, remaining}
"#;

const SET_NEGATIVE_SCRIPT: &str = r#"
redis.call('DEL', KEYS[1])
redis.call('SET', KEYS[2], '1', 'PX', ARGV[1])
redis.call('DEL', KEYS[3])
return 1
"#;

const RELEASE_REFRESH_SCRIPT: &str = r#"
return redis.call('DEL', KEYS[1])
"#;
const BATCH_SET_SCRIPT: &str = r#"
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
redis.call('DEL', KEYS[2], KEYS[3])
return 1
"#;
const BATCH_DELETE_SCRIPT: &str = r#"
local existed = redis.call('EXISTS', KEYS[1])
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
return existed
"#;

const BATCH_READ_SCRIPT: &str = r#"
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'string' then return {3, false} end
local length = redis.call('STRLEN', KEYS[1])
if length == 0 and redis.call('EXISTS', KEYS[1]) == 0 then return {0, false} end
if length > tonumber(ARGV[1]) then return {2, false} end
return {1, redis.call('GET', KEYS[1])}
"#;
const DEDUP_WINDOW_MS: u64 = 2_592_000_000;

pub(super) async fn execute(
    _provider: &RedisCacheProvider,
    manager: &mut RedisConnection,
    command: RedisCacheOperation<'_>,
) -> Result<Value, OperatorError> {
    let RedisCacheOperation {
        key,
        keys,
        key_bytes,
        namespace_key,
        binding,
        value,
        values,
        delta,
        min_value,
        max_value,
        expected_digest,
        effect_key,
        negative_cache_ttl_ms,
        stale_for_ms,
        operation,
        codec,
        ttl_ms,
        deadline,
    } = command;
    match operation {
        "increment" | "decrement" => {
            increment(
                manager,
                key,
                delta,
                min_value,
                max_value,
                effect_key.as_deref(),
                ttl_ms,
                operation == "decrement",
                deadline,
            )
            .await
        }
        "get_counter" => get_counter(manager, key, deadline).await,
        "set_if_absent" => {
            let value = value.ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            let encoded = StoredEnvelope::encode(&value, codec, binding.max_value_bytes)?;
            let negative_key = sidecar_key(key, "negative");
            let refresh_key = sidecar_key(key, "refresh");
            let result: i64 = timeout_at(
                deadline,
                Script::new(SET_IF_ABSENT_SCRIPT)
                    .key(key)
                    .key(negative_key)
                    .key(refresh_key)
                    .arg(&encoded)
                    .arg(ttl_ms)
                    .invoke_async(manager),
            )
            .await
            .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
            .map_err(RedisCacheProvider::map_redis_error)?;
            Ok(json!({"stored": result == 1}))
        }
        "compare_and_set" => {
            let value = value.ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            let expected_digest = expected_digest
                .as_deref()
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            let expected = decode_expected_digest(expected_digest)?;
            let encoded = StoredEnvelope::encode(&value, codec, binding.max_value_bytes)?;
            let digest = format!("sha256:{}", hex::encode(&encoded[20..52]));
            let negative_key = sidecar_key(key, "negative");
            let refresh_key = sidecar_key(key, "refresh");
            let stored: i64 = timeout_at(
                deadline,
                Script::new(COMPARE_AND_SET_SCRIPT)
                    .key(key)
                    .key(negative_key)
                    .key(refresh_key)
                    .arg(expected)
                    .arg(&encoded)
                    .arg(ttl_ms)
                    .invoke_async(manager),
            )
            .await
            .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
            .map_err(RedisCacheProvider::map_redis_error)?;
            if stored == 0 {
                counter!("flektor_cache_provider_conflicts_total").increment(1);
            }
            Ok(json!({
                "stored": stored == 1,
                "digest": (stored == 1).then_some(digest),
                "conflict": stored == 0
            }))
        }
        "mget" => batch_get(manager, &keys, &key_bytes, binding, deadline).await,
        "mset" => {
            batch_set(
                manager, &keys, &key_bytes, &values, codec, binding, ttl_ms, deadline,
            )
            .await
        }
        "mdelete" => batch_delete(manager, &keys, &key_bytes, binding, deadline).await,
        "ttl" => lifetime(manager, key, deadline).await,
        "touch" => touch(manager, key, ttl_ms, deadline).await,
        "invalidate_namespace" => {
            let namespace_key = namespace_key
                .as_deref()
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            invalidate_namespace(manager, namespace_key, effect_key.as_deref(), deadline).await
        }
        "get_stale" => {
            get_stale(
                manager,
                key,
                stale_for_ms.unwrap_or_default(),
                binding,
                deadline,
            )
            .await
        }
        "set_negative" => {
            let negative_ttl_ms = negative_cache_ttl_ms
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            set_negative(manager, key, negative_ttl_ms, deadline).await
        }
        "release_refresh" => release_refresh(manager, key, deadline).await,
        _ => Err(DataErrorClass::Unsupported.into_operator_error()),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Each input is an independent validated counter option or execution bound passed to the Redis operation."
)]
async fn increment(
    manager: &mut RedisConnection,
    key: &str,
    delta: Option<i64>,
    minimum: Option<i64>,
    maximum: Option<i64>,
    effect_key: Option<&str>,
    ttl_ms: u64,
    decrement: bool,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let delta = delta
        .filter(|value| *value > 0 && *value <= MAX_COUNTER_SAFE_INTEGER)
        .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
    let minimum = minimum.unwrap_or(-MAX_COUNTER_SAFE_INTEGER);
    let maximum = maximum.unwrap_or(MAX_COUNTER_SAFE_INTEGER);
    if minimum > maximum
        || !(-MAX_COUNTER_SAFE_INTEGER..=MAX_COUNTER_SAFE_INTEGER).contains(&minimum)
        || !(-MAX_COUNTER_SAFE_INTEGER..=MAX_COUNTER_SAFE_INTEGER).contains(&maximum)
    {
        return Err(DataErrorClass::Unsupported.into_operator_error());
    }
    let counter_key = key.to_owned();
    let effect_record_key = effect_key.map(|effect| effect_record_key(&counter_key, effect));
    let effect_enabled = i64::from(effect_record_key.is_some());
    let result: (i64, i64) = timeout_at(
        deadline,
        Script::new(INCREMENT_SCRIPT)
            .key(&counter_key)
            .key(
                effect_record_key
                    .as_deref()
                    .unwrap_or(counter_key.as_bytes()),
            )
            .arg(delta)
            .arg(if decrement { -1 } else { 1 })
            .arg(ttl_ms)
            .arg(minimum)
            .arg(maximum)
            .arg(effect_enabled)
            .arg(DEDUP_WINDOW_MS)
            .invoke_async(manager),
    )
    .await
    .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
    .map_err(RedisCacheProvider::map_redis_error)?;
    if result.0 == 0 {
        counter!("flektor_cache_provider_conflicts_total").increment(1);
        return Err(DataErrorClass::LimitExceeded.into_operator_error());
    }
    Ok(json!({"value": result.1, "deduplicated": result.0 == 2}))
}

async fn get_counter(
    manager: &mut RedisConnection,
    key: &str,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let counter_key = key.to_owned();
    let value: Option<String> = timeout_at(
        deadline,
        redis::cmd("GET").arg(counter_key).query_async(manager),
    )
    .await
    .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
    .map_err(RedisCacheProvider::map_redis_error)?;
    let value = value
        .map(|value| value.parse::<i64>())
        .transpose()
        .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
    if value.is_some_and(|value| {
        !(-MAX_COUNTER_SAFE_INTEGER..=MAX_COUNTER_SAFE_INTEGER).contains(&value)
    }) {
        return Err(DataErrorClass::Unsupported.into_operator_error());
    }
    Ok(json!({"value": value}))
}

async fn batch_get(
    manager: &mut RedisConnection,
    keys: &[String],
    key_bytes: &[usize],
    binding: &CacheBinding,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let batch_limit = binding.max_batch_bytes.min(MAX_BATCH_BYTES);
    let mut used = 0usize;
    let mut valid = vec![false; keys.len()];
    let mut valid_count = 0usize;
    let mut results = vec![json!({"ok": false, "error": "DATA_LIMIT_EXCEEDED"}); keys.len()];
    for (index, key_size) in key_bytes.iter().enumerate() {
        if used.saturating_add(*key_size) > batch_limit {
            continue;
        }
        used += key_size;
        valid[index] = true;
        valid_count += 1;
    }
    if valid_count == 0 {
        return Ok(json!({"results": results}));
    }
    let share = (batch_limit - used) / valid_count;
    let max_entry_bytes = share.min(binding.max_value_bytes);
    let slots = group_valid_slots(keys, &valid);
    for indexes in slots.values() {
        let mut pipeline = Pipeline::new();
        for index in indexes {
            pipeline
                .cmd("EVAL")
                .arg(BATCH_READ_SCRIPT)
                .arg(1)
                .arg(&keys[*index])
                .arg(max_entry_bytes);
        }
        let replies: Vec<(i64, Option<Vec<u8>>)> =
            timeout_at(deadline, pipeline.query_async(manager))
                .await
                .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
                .map_err(RedisCacheProvider::map_redis_error)?;
        for (index, (status, bytes)) in indexes.iter().zip(replies) {
            results[*index] = match status {
                0 => json!({"ok": true, "hit": false}),
                2 => json!({"ok": false, "error": "DATA_LIMIT_EXCEEDED"}),
                3 => json!({"ok": false, "error": "DATA_UNSUPPORTED"}),
                1 => match bytes
                    .as_deref()
                    .ok_or_else(|| DataErrorClass::Internal.into_operator_error())
                    .and_then(|bytes| StoredEnvelope::decode(bytes, max_entry_bytes))
                {
                    Ok(value) => json!({"ok": true, "hit": true, "value": value}),
                    Err(error) => json!({"ok": false, "error": error.code}),
                },
                _ => json!({"ok": false, "error": "DATA_UNSUPPORTED"}),
            };
        }
    }
    record_batch_size("mget", keys.len());
    Ok(json!({"results": results}))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Batch keys, encoded sizes, values, codec, binding policy, TTL, and deadline are independent validated inputs."
)]
async fn batch_set(
    manager: &mut RedisConnection,
    keys: &[String],
    key_bytes: &[usize],
    values: &[Value],
    codec: CacheCodec,
    binding: &CacheBinding,
    ttl_ms: u64,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let mut used = 0usize;
    let batch_limit = binding.max_batch_bytes.min(MAX_BATCH_BYTES);
    let mut results = vec![Value::Null; keys.len()];
    let mut accepted = BTreeMap::<u16, Vec<(usize, Vec<u8>)>>::new();
    for (index, ((key, key_size), value)) in keys.iter().zip(key_bytes).zip(values).enumerate() {
        let encoded = match StoredEnvelope::encode(value, codec, binding.max_value_bytes) {
            Ok(encoded) => encoded,
            Err(error) => {
                results[index] = json!({"ok": false, "error": error.code});
                continue;
            }
        };
        if used.saturating_add(*key_size).saturating_add(encoded.len()) > batch_limit {
            results[index] = json!({"ok": false, "error": "DATA_LIMIT_EXCEEDED"});
            continue;
        }
        used += key_size + encoded.len();
        accepted
            .entry(redis_slot(key))
            .or_default()
            .push((index, encoded));
    }
    for group in accepted.values() {
        let mut pipeline = Pipeline::new();
        for (index, encoded) in group {
            let command = pipeline.cmd("EVAL");
            command
                .arg(BATCH_SET_SCRIPT)
                .arg(3)
                .arg(&keys[*index])
                .arg(sidecar_key(&keys[*index], "negative"))
                .arg(sidecar_key(&keys[*index], "refresh"))
                .arg(encoded)
                .arg(ttl_ms);
        }
        let replies: Vec<i64> = timeout_at(deadline, pipeline.query_async(manager))
            .await
            .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
            .map_err(RedisCacheProvider::map_redis_error)?;
        for ((index, _), reply) in group.iter().zip(replies) {
            results[*index] = json!({"ok": true, "stored": reply == 1});
        }
    }
    for result in &mut results {
        if result.is_null() {
            *result = json!({"ok": false, "error": "DATA_TRANSIENT"});
        }
    }
    record_batch_size("mset", keys.len());
    Ok(json!({"results": results}))
}

async fn batch_delete(
    manager: &mut RedisConnection,
    keys: &[String],
    key_bytes: &[usize],
    binding: &CacheBinding,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let mut used = 0usize;
    let mut results = vec![Value::Null; keys.len()];
    let mut accepted = BTreeMap::<u16, Vec<usize>>::new();
    for (index, key_size) in key_bytes.iter().enumerate() {
        if used.saturating_add(*key_size) > binding.max_batch_bytes.min(MAX_BATCH_BYTES) {
            results[index] = json!({"ok": false, "error": "DATA_LIMIT_EXCEEDED"});
            continue;
        }
        used += key_size;
        accepted
            .entry(redis_slot(&keys[index]))
            .or_default()
            .push(index);
    }
    for indexes in accepted.values() {
        let mut pipeline = Pipeline::new();
        for index in indexes {
            let command = pipeline.cmd("EVAL");
            command
                .arg(BATCH_DELETE_SCRIPT)
                .arg(3)
                .arg(&keys[*index])
                .arg(sidecar_key(&keys[*index], "negative"))
                .arg(sidecar_key(&keys[*index], "refresh"));
        }
        let replies: Vec<i64> = timeout_at(deadline, pipeline.query_async(manager))
            .await
            .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
            .map_err(RedisCacheProvider::map_redis_error)?;
        for (index, deleted) in indexes.iter().zip(replies) {
            results[*index] = json!({"ok": true, "deleted": deleted == 1});
        }
    }
    record_batch_size("mdelete", keys.len());
    Ok(json!({"results": results}))
}

async fn lifetime(
    manager: &mut RedisConnection,
    key: &str,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let ttl: i64 = timeout_at(deadline, redis::cmd("PTTL").arg(key).query_async(manager))
        .await
        .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
        .map_err(RedisCacheProvider::map_redis_error)?;
    Ok(json!({
        "exists": ttl != -2,
        "ttlMs": (ttl >= 0).then_some(ttl),
        "expires": ttl >= 0
    }))
}

async fn touch(
    manager: &mut RedisConnection,
    key: &str,
    ttl_ms: u64,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let touched: bool = timeout_at(
        deadline,
        redis::cmd("PEXPIRE")
            .arg(key)
            .arg(ttl_ms)
            .query_async(manager),
    )
    .await
    .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
    .map_err(RedisCacheProvider::map_redis_error)?;
    Ok(json!({"touched": touched}))
}

async fn invalidate_namespace(
    manager: &mut RedisConnection,
    namespace_key: &str,
    effect_key: Option<&str>,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let record_key = effect_key.map(|effect| effect_record_key(namespace_key, effect));
    let effect_enabled = i64::from(record_key.is_some());
    let generation: i64 = timeout_at(
        deadline,
        Script::new(INVALIDATE_NAMESPACE_SCRIPT)
            .key(namespace_key)
            .key(record_key.as_deref().unwrap_or(namespace_key.as_bytes()))
            .arg(DEDUP_WINDOW_MS)
            .arg(effect_enabled)
            .invoke_async(manager),
    )
    .await
    .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
    .map_err(RedisCacheProvider::map_redis_error)?;
    Ok(json!({"generation": generation}))
}

async fn get_stale(
    manager: &mut RedisConnection,
    key: &str,
    stale_for_ms: u64,
    binding: &CacheBinding,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let negative_key = sidecar_key(key, "negative");
    let refresh_key = sidecar_key(key, "refresh");
    let response: (i64, Option<Vec<u8>>, i64) = timeout_at(
        deadline,
        Script::new(GET_STALE_SCRIPT)
            .key(key)
            .key(negative_key)
            .key(refresh_key)
            .arg(stale_for_ms)
            .invoke_async(manager),
    )
    .await
    .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
    .map_err(RedisCacheProvider::map_redis_error)?;
    let (status, bytes, _) = response;
    match status {
        -1 => Ok(json!({"hit": false, "negative": true})),
        0 => Ok(json!({"hit": false, "negative": false})),
        1..=3 => {
            let bytes = bytes.ok_or_else(|| DataErrorClass::Internal.into_operator_error())?;
            match StoredEnvelope::decode(&bytes, binding.max_value_bytes) {
                Ok(value) => Ok(json!({
                    "hit": true,
                    "value": value,
                    "stale": status == 1 || status == 2,
                    "refresh": status == 2
                })),
                Err(_) => {
                    counter!("flektor_cache_provider_corrupt_envelopes_total").increment(1);
                    Ok(json!({"hit": false, "negative": false}))
                }
            }
        }
        _ => Err(DataErrorClass::Internal.into_operator_error()),
    }
}

async fn set_negative(
    manager: &mut RedisConnection,
    key: &str,
    ttl_ms: u64,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let negative_key = sidecar_key(key, "negative");
    let refresh_key = sidecar_key(key, "refresh");
    let _: i64 = timeout_at(
        deadline,
        Script::new(SET_NEGATIVE_SCRIPT)
            .key(key)
            .key(negative_key)
            .key(refresh_key)
            .arg(ttl_ms)
            .invoke_async(manager),
    )
    .await
    .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
    .map_err(RedisCacheProvider::map_redis_error)?;
    Ok(json!({"stored": true}))
}

async fn release_refresh(
    manager: &mut RedisConnection,
    key: &str,
    deadline: Instant,
) -> Result<Value, OperatorError> {
    let lock_key = sidecar_key(key, "refresh");
    let _: i64 = timeout_at(
        deadline,
        Script::new(RELEASE_REFRESH_SCRIPT)
            .key(lock_key)
            .invoke_async(manager),
    )
    .await
    .map_err(|_| DataErrorClass::Timeout.into_operator_error())?
    .map_err(RedisCacheProvider::map_redis_error)?;
    Ok(json!({"released": true}))
}

fn decode_expected_digest(digest: &str) -> Result<Vec<u8>, OperatorError> {
    if digest.is_empty() {
        return Ok(Vec::new());
    }
    let hex = digest
        .strip_prefix("sha256:")
        .filter(|hex| hex.len() == 64)
        .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
    hex::decode(hex).map_err(|_| DataErrorClass::Unsupported.into_operator_error())
}

fn effect_record_key(key: &str, effect_key: &str) -> Vec<u8> {
    sidecar_key(
        key,
        &format!(
            "effect:{}",
            hex::encode(sha2::Sha256::digest(effect_key.as_bytes()))
        ),
    )
}

pub(super) fn sidecar_key(key: &str, kind: &str) -> Vec<u8> {
    // Existing v1 data keys have no Redis Cluster hash tag. Generate a short tag whose slot
    // matches the data key so multi-key scripts stay atomic without changing persisted key paths.
    let tag = hash_tag_for_slot(redis_slot(key));
    let key_digest = hex::encode(sha2::Sha256::digest(key.as_bytes()));
    let mut sidecar = Vec::with_capacity(96 + kind.len());
    sidecar.extend_from_slice(b"flektor:cache:v1:{");
    sidecar.extend_from_slice(&tag);
    sidecar.extend_from_slice(b"}:sidecar:");
    sidecar.extend_from_slice(key_digest.as_bytes());
    sidecar.push(b':');
    sidecar.extend_from_slice(kind.as_bytes());
    sidecar
}

fn hash_tag_for_slot(slot: u16) -> [u8; 2] {
    static TAGS_BY_SLOT: OnceLock<Vec<[u8; 2]>> = OnceLock::new();
    TAGS_BY_SLOT.get_or_init(|| {
        let mut tags = vec![[0_u8; 2]; 16_384];
        let mut populated = vec![false; 16_384];
        for candidate in 0..=u16::MAX {
            let tag = candidate.to_be_bytes();
            if tag.contains(&b'{') || tag.contains(&b'}') {
                continue;
            }
            let target = usize::from(redis_slot_bytes(&tag));
            if !populated[target] {
                tags[target] = tag;
                populated[target] = true;
            }
        }
        debug_assert!(populated.iter().all(|present| *present));
        tags
    })[usize::from(slot)]
}

fn record_batch_size(operation: &str, count: usize) {
    histogram!(
        "flektor_cache_provider_batch_size",
        "operation" => operation.to_owned()
    )
    .record(count as f64);
}

#[cfg(test)]
fn group_slots(keys: &[String]) -> BTreeMap<u16, Vec<usize>> {
    let mut groups = BTreeMap::<u16, Vec<usize>>::new();
    for (index, key) in keys.iter().enumerate() {
        groups.entry(redis_slot(key)).or_default().push(index);
    }
    groups
}

fn group_valid_slots(keys: &[String], valid: &[bool]) -> BTreeMap<u16, Vec<usize>> {
    let mut groups = BTreeMap::<u16, Vec<usize>>::new();
    for (index, key) in keys.iter().enumerate() {
        if valid[index] {
            groups.entry(redis_slot(key)).or_default().push(index);
        }
    }
    groups
}

fn redis_slot(key: &str) -> u16 {
    redis_slot_bytes(key.as_bytes())
}

fn redis_slot_bytes(bytes: &[u8]) -> u16 {
    let hash_tag = bytes
        .iter()
        .position(|byte| *byte == b'{')
        .and_then(|start| {
            bytes[start + 1..]
                .iter()
                .position(|byte| *byte == b'}')
                .map(|end| &bytes[start + 1..start + 1 + end])
        })
        .filter(|tag| !tag.is_empty())
        .unwrap_or(bytes);
    hash_tag.iter().fold(0u16, |crc, byte| {
        let mut value = crc ^ (u16::from(*byte) << 8);
        for _ in 0..8 {
            value = if value & 0x8000 != 0 {
                (value << 1) ^ 0x1021
            } else {
                value << 1
            };
        }
        value
    }) % 16_384
}

#[cfg(test)]
mod tests {
    use super::{group_slots, hash_tag_for_slot, redis_slot, redis_slot_bytes, sidecar_key};

    #[test]
    fn computes_redis_cluster_slots_from_hash_tags() {
        let key_one = "flektor:cache:v1:{primary}:key:one".to_owned();
        let key_two = "flektor:cache:v1:{primary}:key:two".to_owned();
        let key_three = "flektor:cache:v1:{secondary}:key:three".to_owned();

        assert_eq!(redis_slot(&key_one), redis_slot(&key_two));
        assert_ne!(redis_slot(&key_one), redis_slot(&key_three));
        assert_eq!(group_slots(&[key_one.clone(), key_two]).len(), 1);
        assert_eq!(group_slots(&[key_one, key_three]).len(), 2);
    }

    #[test]
    fn sidecar_hash_tags_preserve_the_existing_data_key_slot() {
        let keys = [
            "flektor:cache:v1:primary:key:plain",
            "flektor:cache:v1:primary:key:with{tag}inside",
            "flektor:cache:v1:primary:key:binary-safe-💾",
        ];
        for key in keys {
            let sidecar = sidecar_key(key, "refresh");
            assert_eq!(redis_slot(key), redis_slot_bytes(&sidecar));
        }
        for slot in 0..16_384 {
            assert_eq!(redis_slot_bytes(&hash_tag_for_slot(slot)), slot);
        }
    }
}
