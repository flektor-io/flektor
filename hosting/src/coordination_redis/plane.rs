use redis::aio::ConnectionManagerConfig as AioConnectionManagerConfig;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use std::fmt::Debug as FmtDebug;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::ResourceLifecycle;
use flektor_plugin_sdk::SecretHandleResolver;
use redis::aio::ConnectionLike as RedisAsyncConnectionLike;
use redis::{FromRedisValue, Script, Value, aio::ConnectionManager};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::Semaphore;
use zeroize::Zeroizing;

use crate::coordination_redis::RedisOptions;
use crate::coordination_redis::cache_store;
use crate::coordination_redis::circuit_breaker;
use crate::coordination_redis::flow_control;
use crate::coordination_redis::workflow_circuit_breaker;

pub const MIN_SUPPORTED_REDIS_VERSION: (u16, u16, u16) = (7, 0, 0);

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum RedisControlError {
    #[error("Redis control-plane configuration is invalid")]
    Configuration,
    #[error("Redis secret handle could not be resolved")]
    SecretResolution,
    #[error("Redis control plane is unavailable")]
    Unavailable,
    #[error("Redis server version is not supported")]
    UnsupportedVersion,
    #[error("Redis control scripts could not be loaded")]
    ScriptLoad,
    #[error("Redis response is invalid")]
    InvalidResponse,
}

#[derive(Clone)]
enum RedisConnection {
    Standalone(ConnectionManager),
    Cluster(ClusterConnection),
}

pub struct RedisControlPlane {
    connection: RedisConnection,
    prefix: String,
    pool_size: usize,
    in_flight: Semaphore,
    command_timeout: Duration,
}

impl RedisControlPlane {
    pub async fn connect(
        options: RedisOptions,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<Arc<Self>, RedisControlError> {
        options
            .validate()
            .map_err(|_| RedisControlError::Configuration)?;
        let mut endpoint = options.endpoint().clone();
        if let Some(handle) = options.password_handle() {
            let secret = Zeroizing::new(
                secrets
                    .resolve(handle)
                    .map_err(|_| RedisControlError::SecretResolution)?,
            );
            let password = Zeroizing::new(
                String::from_utf8(secret.to_vec())
                    .map_err(|_| RedisControlError::SecretResolution)?,
            );
            if let Some(username) = options.username()
                && endpoint.set_username(username).is_err()
            {
                return Err(RedisControlError::Configuration);
            }
            endpoint
                .set_password(Some(&password))
                .map_err(|_| RedisControlError::Configuration)?;
        }
        let mut connection = if options.cluster_mode() {
            let client = ClusterClient::builder([endpoint.as_str()])
                .connection_timeout(options.connect_timeout())
                .response_timeout(options.command_timeout())
                .overall_response_timeout(Some(options.command_timeout()))
                .build()
                .map_err(|_| RedisControlError::Configuration)?;
            endpoint.set_password(None).ok();
            RedisConnection::Cluster(
                client
                    .get_async_connection()
                    .await
                    .map_err(|_| RedisControlError::Unavailable)?,
            )
        } else {
            let client = redis::Client::open(endpoint.as_str())
                .map_err(|_| RedisControlError::Configuration)?;
            endpoint.set_password(None).ok();
            let manager_config = AioConnectionManagerConfig::new()
                .set_connection_timeout(Some(options.connect_timeout()))
                .set_response_timeout(Some(options.command_timeout()));
            RedisConnection::Standalone(
                ConnectionManager::new_with_config(client, manager_config)
                    .await
                    .map_err(|_| RedisControlError::Unavailable)?,
            )
        };
        let version = TimeTimeout(options.command_timeout(), async {
            match &mut connection {
                RedisConnection::Standalone(connection) => Self::server_version(connection).await,
                RedisConnection::Cluster(connection) => Self::server_version(connection).await,
            }
        })
        .await
        .map_err(|_| RedisControlError::Unavailable)??;
        if version < MIN_SUPPORTED_REDIS_VERSION {
            return Err(RedisControlError::UnsupportedVersion);
        }

        let scripts = Self::control_scripts();
        for script in scripts {
            TimeTimeout(options.command_timeout(), async {
                match &mut connection {
                    RedisConnection::Standalone(connection) => {
                        Self::load_script(connection, script).await
                    }
                    RedisConnection::Cluster(connection) => {
                        Self::load_script(connection, script).await
                    }
                }
            })
            .await
            .map_err(|_| RedisControlError::Unavailable)??;
        }

        Ok(Arc::new(Self {
            connection,
            prefix: format!("flektor:v1:{}:{}:", options.profile(), options.scope()),
            pool_size: options.pool_size(),
            in_flight: Semaphore::new(options.pool_size()),
            command_timeout: options.command_timeout(),
        }))
    }

    pub(crate) fn key(&self, family: &str, scope: &str, key: &str) -> String {
        let scope_hash = Self::digest(scope.as_bytes());
        let key_hash = Self::digest(key.as_bytes());
        self.key_with_scope_digest(family, &scope_hash, &key_hash)
    }

    pub(crate) fn key_with_scope_digest(
        &self,
        family: &str,
        scope_digest: &str,
        key_digest: &str,
    ) -> String {
        format!("{}{family}:{{{scope_digest}}}:{key_digest}", self.prefix)
    }

    pub(crate) fn family_pattern(&self, family: &str) -> String {
        format!("{}{}:*", self.prefix, family)
    }

    pub(crate) fn digest(value: &[u8]) -> String {
        hex::encode(Sha256::digest(value))
    }

    pub(crate) async fn invoke<T>(
        &self,
        script: &Script,
        keys: &[String],
        args: &[String],
    ) -> Result<T, RedisControlError>
    where
        T: redis::FromRedisValue,
    {
        let mut invocation = script.prepare_invoke();
        for key in keys {
            invocation.key(key);
        }
        for arg in args {
            invocation.arg(arg);
        }
        TimeTimeout(self.command_timeout, async {
            let _permit = self
                .in_flight
                .acquire()
                .await
                .map_err(|_| RedisControlError::Unavailable)?;
            let mut connection = self.connection.clone();
            match &mut connection {
                RedisConnection::Standalone(connection) => invocation
                    .invoke_async(connection)
                    .await
                    .map_err(|_| RedisControlError::Unavailable),
                RedisConnection::Cluster(connection) => invocation
                    .invoke_async(connection)
                    .await
                    .map_err(|_| RedisControlError::Unavailable),
            }
        })
        .await
        .map_err(|_| RedisControlError::Unavailable)?
    }

    pub(crate) async fn invoke_many<T>(
        &self,
        script: &Script,
        calls: &[(String, Vec<String>)],
    ) -> Result<Vec<T>, RedisControlError>
    where
        T: redis::FromRedisValue,
    {
        if calls.is_empty() {
            return Ok(Vec::new());
        }
        let mut pipeline = redis::pipe();
        for (key, args) in calls {
            let mut invocation = script.prepare_invoke();
            invocation.key(key);
            for arg in args {
                invocation.arg(arg);
            }
            pipeline.invoke_script(&invocation);
        }
        TimeTimeout(self.command_timeout, async {
            let _permit = self
                .in_flight
                .acquire()
                .await
                .map_err(|_| RedisControlError::Unavailable)?;
            let mut connection = self.connection.clone();
            let result = match &mut connection {
                RedisConnection::Standalone(connection) => pipeline.query_async(connection).await,
                RedisConnection::Cluster(connection) => pipeline.query_async(connection).await,
            };
            match result {
                Ok(results) => Ok(results),
                Err(error)
                    if error.kind()
                        == redis::ErrorKind::Server(redis::ServerErrorKind::NoScript) =>
                {
                    match &mut connection {
                        RedisConnection::Standalone(connection) => {
                            Self::load_script(connection, script).await?;
                            pipeline
                                .query_async(connection)
                                .await
                                .map_err(|_| RedisControlError::Unavailable)
                        }
                        RedisConnection::Cluster(connection) => {
                            Self::load_script(connection, script).await?;
                            pipeline
                                .query_async(connection)
                                .await
                                .map_err(|_| RedisControlError::Unavailable)
                        }
                    }
                }
                Err(_) => Err(RedisControlError::Unavailable),
            }
        })
        .await
        .map_err(|_| RedisControlError::Unavailable)?
    }

    pub(crate) async fn command<T>(&self, command: &mut redis::Cmd) -> Result<T, RedisControlError>
    where
        T: redis::FromRedisValue,
    {
        TimeTimeout(self.command_timeout, async {
            let _permit = self
                .in_flight
                .acquire()
                .await
                .map_err(|_| RedisControlError::Unavailable)?;
            let mut connection = self.connection.clone();
            match &mut connection {
                RedisConnection::Standalone(connection) => command
                    .query_async(connection)
                    .await
                    .map_err(|_| RedisControlError::Unavailable),
                RedisConnection::Cluster(connection) => command
                    .query_async(connection)
                    .await
                    .map_err(|_| RedisControlError::Unavailable),
            }
        })
        .await
        .map_err(|_| RedisControlError::Unavailable)?
    }

    async fn load_script<C>(connection: &mut C, script: &Script) -> Result<(), RedisControlError>
    where
        C: RedisAsyncConnectionLike,
    {
        let loaded_hash: String = script
            .load_async(connection)
            .await
            .map_err(|_| RedisControlError::ScriptLoad)?;
        if loaded_hash != script.get_hash() {
            return Err(RedisControlError::ScriptLoad);
        }
        Ok(())
    }

    async fn server_version<C>(connection: &mut C) -> Result<(u16, u16, u16), RedisControlError>
    where
        C: RedisAsyncConnectionLike,
    {
        let info: Value = redis::cmd("INFO")
            .arg("server")
            .query_async(connection)
            .await
            .map_err(|_| RedisControlError::Unavailable)?;
        Self::parse_server_versions(info)
    }

    fn parse_server_versions(response: Value) -> Result<(u16, u16, u16), RedisControlError> {
        match response {
            Value::Map(nodes) => {
                let mut minimum: Option<(u16, u16, u16)> = None;
                for (_, node_response) in nodes {
                    let version = Self::parse_server_info(node_response)?;
                    minimum = Some(minimum.map_or(version, |current| current.min(version)));
                }
                minimum.ok_or(RedisControlError::InvalidResponse)
            }
            response => Self::parse_server_info(response),
        }
    }

    fn parse_server_info(response: Value) -> Result<(u16, u16, u16), RedisControlError> {
        let info =
            String::from_redis_value(response).map_err(|_| RedisControlError::InvalidResponse)?;
        let value = info
            .lines()
            .find_map(|line| line.strip_prefix("redis_version:"))
            .ok_or(RedisControlError::InvalidResponse)?;
        Self::parse_version(value).ok_or(RedisControlError::InvalidResponse)
    }

    fn parse_version(value: &str) -> Option<(u16, u16, u16)> {
        let mut components = value.split('.');
        Some((
            components.next()?.parse().ok()?,
            components.next()?.parse().ok()?,
            components.next()?.split('-').next()?.parse().ok()?,
        ))
    }

    fn control_scripts() -> Vec<&'static Script> {
        let mut scripts = Vec::new();
        scripts.extend(flow_control::scripts());
        scripts.extend(cache_store::scripts());
        scripts.extend(circuit_breaker::scripts());
        scripts.extend(workflow_circuit_breaker::scripts());
        scripts
    }

    async fn check_health(&self) -> Result<(), CoreError> {
        let _permit = self
            .in_flight
            .acquire()
            .await
            .map_err(|_| Self::unavailable())?;
        let mut connection = self.connection.clone();
        let connection = &mut connection;
        match connection {
            RedisConnection::Standalone(connection) => {
                Self::check_connection_health(connection).await
            }
            RedisConnection::Cluster(connection) => Self::check_connection_health(connection).await,
        }
    }

    async fn check_connection_health<C>(connection: &mut C) -> Result<(), CoreError>
    where
        C: RedisAsyncConnectionLike,
    {
        let ping: String = redis::cmd("PING")
            .query_async(connection)
            .await
            .map_err(|_| Self::unavailable())?;
        if ping != "PONG" {
            return Err(Self::unavailable());
        }
        let version = Self::server_version(connection)
            .await
            .map_err(|_| Self::unavailable())?;
        if version < MIN_SUPPORTED_REDIS_VERSION {
            return Err(Self::unavailable());
        }
        let scripts = Self::control_scripts();
        let hashes = scripts
            .iter()
            .map(|script| script.get_hash())
            .collect::<Vec<_>>();
        let mut command = redis::cmd("SCRIPT");
        command.arg("EXISTS").arg(&hashes);
        let loaded: Vec<i64> = command
            .query_async(connection)
            .await
            .map_err(|_| Self::unavailable())?;
        if loaded.len() != hashes.len() {
            return Err(Self::unavailable());
        }
        for (script, exists) in scripts.iter().zip(loaded) {
            if exists != 1 {
                Self::load_script(connection, script)
                    .await
                    .map_err(|_| Self::unavailable())?;
            }
        }
        Ok(())
    }

    fn unavailable() -> CoreError {
        CoreError::Store {
            reason: "Redis control plane is unavailable".into(),
        }
    }
}

#[async_trait]
impl ResourceLifecycle for RedisControlPlane {
    fn name(&self) -> &str {
        "redis-control-plane"
    }

    fn quiesce(&self) {}

    async fn health(&self) -> Result<(), CoreError> {
        TimeTimeout(self.command_timeout, self.check_health())
            .await
            .map_err(|_| Self::unavailable())?
    }
}

impl FmtDebug for RedisControlPlane {
    fn fmt(&self, f: &mut FmtFormatter<'_>) -> FmtResult {
        f.debug_struct("RedisControlPlane")
            .field("prefix", &self.prefix)
            .field("pool_size", &self.pool_size)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use redis::Value;

    use super::{RedisControlError, RedisControlPlane};

    #[test]
    fn standalone_info_response_reports_its_redis_version() {
        let response = server_info("7.4.1");

        assert_eq!(
            RedisControlPlane::parse_server_versions(response),
            Ok((7, 4, 1))
        );
    }

    #[test]
    fn cluster_info_response_requires_every_node_to_meet_the_minimum_version() {
        let response = Value::Map(vec![
            (
                Value::BulkString(b"127.0.0.1:6379".to_vec()),
                server_info("7.4.1"),
            ),
            (
                Value::BulkString(b"127.0.0.1:6380".to_vec()),
                server_info("7.0.15"),
            ),
        ]);

        assert_eq!(
            RedisControlPlane::parse_server_versions(response),
            Ok((7, 0, 15))
        );
        assert_eq!(
            RedisControlPlane::parse_server_versions(Value::Map(Vec::new())),
            Err(RedisControlError::InvalidResponse)
        );
    }

    fn server_info(version: &str) -> Value {
        Value::BulkString(format!("# Server\r\nredis_version:{version}\r\n").into_bytes())
    }
}
