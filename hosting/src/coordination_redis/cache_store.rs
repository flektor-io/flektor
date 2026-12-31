use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, LazyLock},
};

use async_trait::async_trait;
use chrono::Duration as ChronoDuration;
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{CacheControlPort, CacheProvider};
use flektor_contracts::telemetry::{
    DistributedControlOperation, DistributedControlOutcome, Metrics,
};
use redis::Script;
use sha2::{Digest, Sha256};

use crate::coordination_redis::{RedisControlError, RedisControlPlane};

pub const MAX_REDIS_CACHE_VALUE_BYTES: usize = 16 * 1024 * 1024;
const MAX_REDIS_CACHE_TTL_MS: i64 = 365 * 24 * 60 * 60 * 1_000;
const CONTROL_RETENTION_MS: i64 = MAX_REDIS_CACHE_TTL_MS + 24 * 60 * 60 * 1_000;
const MAX_INDEX_MEMBERS: usize = 4_096;
const ENVELOPE_MAGIC: &[u8; 5] = b"FLKC\x01";
const ENVELOPE_HEADER_BYTES: usize = 5 + 8 + 32;

const GENERATION_SOURCE: &str = r#"
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
if current < 0 or current >= 9007199254740990 then return redis.error_reply('generation exhausted') end
current = current + 1
redis.call('SET', KEYS[1], tostring(current), 'PX', tonumber(ARGV[1]))
return current
"#;

const INDEX_MEMBER_SOURCE: &str = r#"
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 0
  and redis.call('SCARD', KEYS[1]) >= tonumber(ARGV[2]) then
  return 0
end
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))
return 1
"#;

static GENERATION_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(GENERATION_SOURCE));
static INDEX_MEMBER_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(INDEX_MEMBER_SOURCE));

pub(crate) fn scripts() -> [&'static Script; 2] {
    [&GENERATION_SCRIPT, &INDEX_MEMBER_SCRIPT]
}

pub struct RedisCacheProvider {
    plane: Arc<RedisControlPlane>,
}

impl RedisCacheProvider {
    #[must_use]
    pub fn new(plane: Arc<RedisControlPlane>) -> Self {
        Self { plane }
    }

    fn key(&self, context: &NodeContext, key: &str) -> Result<String, CoreError> {
        Ok(self.plane.key("cache", &Self::scope(context)?, key))
    }

    fn scope(context: &NodeContext) -> Result<String, CoreError> {
        serde_json::to_string(&context.execution.scope).map_err(|_| CoreError::InvalidCommand {
            reason: "Redis cache scope is invalid".into(),
        })
    }

    fn envelope(value: &[u8]) -> Result<Vec<u8>, CoreError> {
        if value.len() > MAX_REDIS_CACHE_VALUE_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "Redis cache value exceeds the configured limit".into(),
            });
        }
        let mut envelope = Vec::with_capacity(ENVELOPE_HEADER_BYTES + value.len());
        envelope.extend_from_slice(ENVELOPE_MAGIC);
        envelope.extend_from_slice(&(value.len() as u64).to_be_bytes());
        envelope.extend_from_slice(&Sha256::digest(value));
        envelope.extend_from_slice(value);
        Ok(envelope)
    }

    fn decode_envelope(envelope: &[u8]) -> Option<Vec<u8>> {
        if envelope.len() < ENVELOPE_HEADER_BYTES || !envelope.starts_with(ENVELOPE_MAGIC) {
            return None;
        }
        let length = u64::from_be_bytes(envelope[5..13].try_into().ok()?);
        let length = usize::try_from(length).ok()?;
        if length > MAX_REDIS_CACHE_VALUE_BYTES
            || envelope.len() != ENVELOPE_HEADER_BYTES.checked_add(length)?
        {
            return None;
        }
        let digest = Sha256::digest(&envelope[ENVELOPE_HEADER_BYTES..]);
        if envelope[13..ENVELOPE_HEADER_BYTES] != digest[..] {
            return None;
        }
        Some(envelope[ENVELOPE_HEADER_BYTES..].to_vec())
    }

    fn map_error(error: RedisControlError) -> CoreError {
        match error {
            RedisControlError::Configuration
            | RedisControlError::SecretResolution
            | RedisControlError::Unavailable
            | RedisControlError::UnsupportedVersion
            | RedisControlError::ScriptLoad
            | RedisControlError::InvalidResponse => CoreError::Store {
                reason: "Redis cache control is unavailable".into(),
            },
        }
    }

    fn ttl_millis(ttl: ChronoDuration) -> Result<i64, CoreError> {
        let millis = ttl.num_milliseconds();
        if millis <= 0 || millis > MAX_REDIS_CACHE_TTL_MS {
            return Err(CoreError::InvalidCommand {
                reason: "Redis cache TTL is outside the supported range".into(),
            });
        }
        Ok(millis)
    }
}

#[async_trait]
impl CacheProvider for RedisCacheProvider {
    async fn get(&self, context: &NodeContext, key: &str) -> Result<Option<Vec<u8>>, CoreError> {
        let redis_key = self.key(context, key)?;
        let mut command = redis::cmd("GET");
        command.arg(&redis_key);
        let envelope: Option<Vec<u8>> = match self.plane.command(&mut command).await {
            Ok(envelope) => envelope,
            Err(error) => {
                Metrics::distributed_control_operation(
                    DistributedControlOperation::Cache,
                    DistributedControlOutcome::Error,
                );
                return Err(Self::map_error(error));
            }
        };
        let Some(envelope) = envelope else {
            Metrics::distributed_control_operation(
                DistributedControlOperation::Cache,
                DistributedControlOutcome::Miss,
            );
            return Ok(None);
        };
        if let Some(value) = Self::decode_envelope(&envelope) {
            Metrics::distributed_control_operation(
                DistributedControlOperation::Cache,
                DistributedControlOutcome::Hit,
            );
            return Ok(Some(value));
        }
        let mut delete = redis::cmd("DEL");
        delete.arg(redis_key);
        let _: i64 = match self.plane.command(&mut delete).await {
            Ok(removed) => removed,
            Err(error) => {
                Metrics::distributed_control_operation(
                    DistributedControlOperation::Cache,
                    DistributedControlOutcome::Error,
                );
                return Err(Self::map_error(error));
            }
        };
        Metrics::distributed_control_operation(
            DistributedControlOperation::Cache,
            DistributedControlOutcome::Miss,
        );
        Ok(None)
    }

    async fn set(
        &self,
        context: &NodeContext,
        key: &str,
        value: Vec<u8>,
        ttl: ChronoDuration,
    ) -> Result<(), CoreError> {
        let ttl = Self::ttl_millis(ttl)?;
        let envelope = Self::envelope(&value)?;
        let mut command = redis::cmd("SET");
        command
            .arg(self.key(context, key)?)
            .arg(envelope)
            .arg("PX")
            .arg(ttl);
        let _: String = match self.plane.command(&mut command).await {
            Ok(stored) => stored,
            Err(error) => {
                Metrics::distributed_control_operation(
                    DistributedControlOperation::Cache,
                    DistributedControlOutcome::Error,
                );
                return Err(Self::map_error(error));
            }
        };
        Metrics::distributed_control_operation(
            DistributedControlOperation::Cache,
            DistributedControlOutcome::Success,
        );
        Ok(())
    }

    async fn delete(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        let mut command = redis::cmd("DEL");
        command.arg(self.key(context, key)?);
        let removed: i64 = match self.plane.command(&mut command).await {
            Ok(removed) => removed,
            Err(error) => {
                Metrics::distributed_control_operation(
                    DistributedControlOperation::Cache,
                    DistributedControlOutcome::Error,
                );
                return Err(Self::map_error(error));
            }
        };
        Metrics::distributed_control_operation(
            DistributedControlOperation::Cache,
            DistributedControlOutcome::Success,
        );
        Ok(removed != 0)
    }

    async fn exists(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        let mut command = redis::cmd("EXISTS");
        command.arg(self.key(context, key)?);
        let exists: i64 = match self.plane.command(&mut command).await {
            Ok(exists) => exists,
            Err(error) => {
                Metrics::distributed_control_operation(
                    DistributedControlOperation::Cache,
                    DistributedControlOutcome::Error,
                );
                return Err(Self::map_error(error));
            }
        };
        Metrics::distributed_control_operation(
            DistributedControlOperation::Cache,
            if exists == 0 {
                DistributedControlOutcome::Miss
            } else {
                DistributedControlOutcome::Hit
            },
        );
        Ok(exists != 0)
    }
}

pub struct RedisCacheControl {
    plane: Arc<RedisControlPlane>,
}

type CacheControlFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

impl RedisCacheControl {
    #[must_use]
    pub fn new(plane: Arc<RedisControlPlane>) -> Self {
        Self { plane }
    }

    fn key(&self, context: &NodeContext, family: &str, key: &str) -> Result<String, CoreError> {
        let scope = RedisCacheProvider::scope(context)?;
        Ok(self.plane.key(family, &scope, key))
    }

    pub async fn invalidate_generation(
        &self,
        context: &NodeContext,
        generation_key: &str,
    ) -> Result<i64, CoreError> {
        let key = self.key(context, "cache_generation", generation_key)?;
        let args = [CONTROL_RETENTION_MS.to_string()];
        self.plane
            .invoke(&GENERATION_SCRIPT, &[key], &args)
            .await
            .map_err(RedisCacheProvider::map_error)
    }

    pub async fn set_disabled(
        &self,
        context: &NodeContext,
        node: &str,
        disabled: bool,
    ) -> Result<(), CoreError> {
        let key = self.key(context, "cache_disabled", node)?;
        if disabled {
            self.set_ttl_value(&key, "1", CONTROL_RETENTION_MS).await
        } else {
            let mut command = redis::cmd("DEL");
            command.arg(key);
            let _: i64 = self
                .plane
                .command(&mut command)
                .await
                .map_err(RedisCacheProvider::map_error)?;
            Ok(())
        }
    }

    pub async fn mark_soft_miss(&self, context: &NodeContext, key: &str) -> Result<(), CoreError> {
        let redis_key = self.key(context, "cache_soft_miss", key)?;
        self.set_ttl_value(&redis_key, "1", 60_000).await
    }

    pub async fn invalidate_index(
        &self,
        context: &NodeContext,
        index: &str,
    ) -> Result<i64, CoreError> {
        let generation = self.invalidate_generation(context, index).await?;
        let index_key = self.key(context, "cache_index", index)?;
        let mut members = redis::cmd("SMEMBERS");
        members.arg(&index_key);
        let keys: Vec<String> = self
            .plane
            .command(&mut members)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        if keys.len() > MAX_INDEX_MEMBERS {
            return Err(CoreError::Store {
                reason: "Redis cache index exceeds its bound".into(),
            });
        }
        for chunk in keys.chunks(256) {
            let mut delete = redis::cmd("DEL");
            delete.arg(chunk);
            let _: i64 = self
                .plane
                .command(&mut delete)
                .await
                .map_err(RedisCacheProvider::map_error)?;
        }
        let mut delete_index = redis::cmd("DEL");
        delete_index.arg(index_key);
        let _: i64 = self
            .plane
            .command(&mut delete_index)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        Metrics::distributed_control_operation(
            DistributedControlOperation::Cache,
            DistributedControlOutcome::Success,
        );
        Ok(generation)
    }

    async fn set_ttl_value(&self, key: &str, value: &str, ttl_ms: i64) -> Result<(), CoreError> {
        let mut command = redis::cmd("SET");
        command.arg(key).arg(value).arg("PX").arg(ttl_ms);
        let _: String = self
            .plane
            .command(&mut command)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        Ok(())
    }

    async fn generation_value(&self, key: String) -> Result<i64, CoreError> {
        let mut initialize = redis::cmd("SET");
        initialize
            .arg(&key)
            .arg("0")
            .arg("NX")
            .arg("PX")
            .arg(CONTROL_RETENTION_MS);
        let _: Option<String> = self
            .plane
            .command(&mut initialize)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        let mut read = redis::cmd("GET");
        read.arg(&key);
        let value: Option<String> = self
            .plane
            .command(&mut read)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        let generation = value
            .as_deref()
            .ok_or_else(|| CoreError::Store {
                reason: "Redis cache generation is unavailable".into(),
            })?
            .parse::<i64>()
            .map_err(|_| CoreError::Store {
                reason: "Redis cache generation is invalid".into(),
            })?;
        if generation < 0 {
            return Err(CoreError::Store {
                reason: "Redis cache generation is invalid".into(),
            });
        }
        let mut expire = redis::cmd("PEXPIRE");
        expire.arg(key).arg(CONTROL_RETENTION_MS);
        let _: i64 = self
            .plane
            .command(&mut expire)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        Ok(generation)
    }

    async fn disabled(&self, key: String) -> Result<bool, CoreError> {
        let mut command = redis::cmd("GET");
        command.arg(key);
        let value: Option<String> = self
            .plane
            .command(&mut command)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        match value.as_deref() {
            None | Some("0") => Ok(false),
            Some("1") => Ok(true),
            Some(_) => Err(CoreError::Store {
                reason: "Redis cache control value is invalid".into(),
            }),
        }
    }

    async fn soft_miss(&self, key: String) -> Result<bool, CoreError> {
        let mut command = redis::cmd("EXISTS");
        command.arg(key);
        let exists: i64 = self
            .plane
            .command(&mut command)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        Ok(exists != 0)
    }

    async fn add_index_member(&self, index: String, key: String) -> Result<(), CoreError> {
        let args = [
            key,
            MAX_INDEX_MEMBERS.to_string(),
            CONTROL_RETENTION_MS.to_string(),
        ];
        let result: i64 = self
            .plane
            .invoke(&INDEX_MEMBER_SCRIPT, &[index], &args)
            .await
            .map_err(RedisCacheProvider::map_error)?;
        if result == 0 {
            return Err(CoreError::Store {
                reason: "Redis cache index is full".into(),
            });
        }
        Ok(())
    }
}

impl CacheControlPort for RedisCacheControl {
    fn generation<'a>(
        &'a self,
        context: &'a NodeContext,
        generation_key: &'a str,
    ) -> CacheControlFuture<'a, Result<i64, CoreError>> {
        Box::pin(async move {
            self.generation_value(self.key(context, "cache_generation", generation_key)?)
                .await
        })
    }

    fn is_disabled<'a>(
        &'a self,
        context: &'a NodeContext,
        node: &'a str,
    ) -> CacheControlFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            self.disabled(self.key(context, "cache_disabled", node)?)
                .await
        })
    }

    fn is_soft_miss<'a>(
        &'a self,
        context: &'a NodeContext,
        key: &'a str,
    ) -> CacheControlFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            self.soft_miss(self.key(context, "cache_soft_miss", key)?)
                .await
        })
    }

    fn add_member<'a>(
        &'a self,
        context: &'a NodeContext,
        index: &'a str,
        key: &'a str,
    ) -> CacheControlFuture<'a, Result<(), CoreError>> {
        Box::pin(async move {
            let cache_key = self.key(context, "cache", key)?;
            let index_key = self.key(context, "cache_index", index)?;
            let result = self.add_index_member(index_key, cache_key).await;
            Metrics::distributed_control_operation(
                DistributedControlOperation::Cache,
                if result.is_ok() {
                    DistributedControlOutcome::Success
                } else {
                    DistributedControlOutcome::Error
                },
            );
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_REDIS_CACHE_VALUE_BYTES, RedisCacheProvider};

    #[test]
    fn cache_envelope_round_trips_and_rejects_truncated_values() {
        // Arrange
        let value = b"cached response";
        let envelope = RedisCacheProvider::envelope(value).expect("valid envelope");

        // Act
        let decoded = RedisCacheProvider::decode_envelope(&envelope);
        let truncated = RedisCacheProvider::decode_envelope(&envelope[..envelope.len() - 1]);

        // Assert
        assert_eq!(decoded.as_deref(), Some(value.as_slice()));
        assert!(truncated.is_none());
    }

    #[test]
    fn cache_envelope_rejects_corrupted_digest_and_oversized_values() {
        // Arrange
        let value = b"cached response";
        let mut envelope = RedisCacheProvider::envelope(value).expect("valid envelope");
        envelope[13] ^= 1;

        // Act
        let decoded = RedisCacheProvider::decode_envelope(&envelope);
        let oversized = RedisCacheProvider::envelope(&vec![0; MAX_REDIS_CACHE_VALUE_BYTES + 1]);

        // Assert
        assert!(decoded.is_none());
        assert!(oversized.is_err());
    }
}
