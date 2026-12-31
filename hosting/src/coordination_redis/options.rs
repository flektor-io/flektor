use std::fmt::Debug as FmtDebug;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
use std::time::Duration;

use thiserror::Error;
use url::Url;

pub const MIN_REDIS_TIMEOUT: Duration = Duration::from_millis(1);
pub const DEFAULT_REDIS_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
pub const MAX_REDIS_CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
pub const DEFAULT_REDIS_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
pub const MAX_REDIS_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_REDIS_POOL_SIZE: usize = 16;
pub const MAX_REDIS_POOL_SIZE: usize = 256;
const MAX_REDIS_PROFILE_BYTES: usize = 64;
const MAX_REDIS_SCOPE_BYTES: usize = 128;
const MAX_REDIS_SECRET_REFERENCE_BYTES: usize = 1024;

#[derive(Clone)]
pub struct RedisOptions {
    endpoint: Url,
    profile: String,
    scope: String,
    username: Option<String>,
    password_handle: Option<String>,
    production: bool,
    cluster_mode: bool,
    pool_size: usize,
    connect_timeout: Duration,
    command_timeout: Duration,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum RedisOptionsError {
    #[error("Redis endpoint must be a redis:// or rediss:// URL without inline credentials")]
    Endpoint,
    #[error("Redis profile or scope identifier is invalid")]
    Scope,
    #[error("Redis secret handle is invalid")]
    SecretHandle,
    #[error("Redis pool size is outside the supported range")]
    PoolSize,
    #[error("Redis timeout is outside the supported range")]
    Timeout,
    #[error("production Redis requires TLS and a secret handle")]
    ProductionSecurity,
}

impl RedisOptions {
    pub fn new(endpoint: impl AsRef<str>) -> Result<Self, RedisOptionsError> {
        let endpoint = Url::parse(endpoint.as_ref()).map_err(|_| RedisOptionsError::Endpoint)?;
        if !matches!(endpoint.scheme(), "redis" | "rediss")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(RedisOptionsError::Endpoint);
        }
        let path = endpoint.path();
        if !path.is_empty() && path != "/" {
            let database = path.strip_prefix('/').ok_or(RedisOptionsError::Endpoint)?;
            if database.is_empty()
                || database.parse::<u16>().is_err()
                || database.parse::<u16>().is_ok_and(|database| database > 255)
            {
                return Err(RedisOptionsError::Endpoint);
            }
        }
        let value = Self {
            endpoint,
            profile: "durable-production".into(),
            scope: "default".into(),
            username: None,
            password_handle: None,
            production: false,
            cluster_mode: false,
            pool_size: DEFAULT_REDIS_POOL_SIZE,
            connect_timeout: DEFAULT_REDIS_CONNECT_TIMEOUT,
            command_timeout: DEFAULT_REDIS_COMMAND_TIMEOUT,
        };
        value.validate()?;
        Ok(value)
    }

    #[must_use]
    pub fn with_scope(mut self, profile: impl Into<String>, scope: impl Into<String>) -> Self {
        self.profile = profile.into();
        self.scope = scope.into();
        self
    }

    #[must_use]
    pub fn with_username(mut self, username: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self
    }

    #[must_use]
    pub fn with_password_handle(mut self, handle: impl Into<String>) -> Self {
        self.password_handle = Some(handle.into());
        self
    }

    #[must_use]
    pub fn for_production(mut self) -> Self {
        self.production = true;
        self
    }

    /// Connects to a Redis Cluster using this endpoint as its discovery seed.
    #[must_use]
    pub fn with_cluster_mode(mut self) -> Self {
        self.cluster_mode = true;
        self
    }

    pub fn with_pool_size(mut self, pool_size: usize) -> Result<Self, RedisOptionsError> {
        self.pool_size = pool_size;
        self.validate()?;
        Ok(self)
    }

    pub fn with_timeouts(
        mut self,
        connect_timeout: Duration,
        command_timeout: Duration,
    ) -> Result<Self, RedisOptionsError> {
        self.connect_timeout = connect_timeout;
        self.command_timeout = command_timeout;
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<(), RedisOptionsError> {
        if self.cluster_mode && !matches!(self.endpoint.path(), "" | "/" | "/0") {
            return Err(RedisOptionsError::Endpoint);
        }
        if !Self::valid_identifier(&self.profile, MAX_REDIS_PROFILE_BYTES)
            || !Self::valid_identifier(&self.scope, MAX_REDIS_SCOPE_BYTES)
        {
            return Err(RedisOptionsError::Scope);
        }
        if self.pool_size == 0 || self.pool_size > MAX_REDIS_POOL_SIZE {
            return Err(RedisOptionsError::PoolSize);
        }
        if !(MIN_REDIS_TIMEOUT..=MAX_REDIS_CONNECT_TIMEOUT).contains(&self.connect_timeout)
            || !(MIN_REDIS_TIMEOUT..=MAX_REDIS_COMMAND_TIMEOUT).contains(&self.command_timeout)
        {
            return Err(RedisOptionsError::Timeout);
        }
        if self
            .password_handle
            .as_deref()
            .is_some_and(|handle| !Self::valid_secret_reference(handle))
        {
            return Err(RedisOptionsError::SecretHandle);
        }
        if self.username.is_some() && self.password_handle.is_none() {
            return Err(RedisOptionsError::ProductionSecurity);
        }
        if self.username.as_deref().is_some_and(|username| {
            username.trim().is_empty()
                || username.len() > 128
                || username.bytes().any(|byte| byte.is_ascii_control())
        }) {
            return Err(RedisOptionsError::ProductionSecurity);
        }
        if self.production && (self.endpoint.scheme() != "rediss" || self.password_handle.is_none())
        {
            return Err(RedisOptionsError::ProductionSecurity);
        }
        Ok(())
    }

    /// A reference such as `env:NAME` or `vault:path#field`, which the Host resolver reads.
    fn valid_secret_reference(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= MAX_REDIS_SECRET_REFERENCE_BYTES
            && !value.bytes().any(|byte| byte.is_ascii_control())
    }

    fn valid_identifier(value: &str, max_bytes: usize) -> bool {
        !value.is_empty()
            && value.len() <= max_bytes
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'/')
            })
    }
}

impl RedisOptions {
    pub(crate) fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    pub(crate) fn profile(&self) -> &str {
        &self.profile
    }

    pub(crate) fn scope(&self) -> &str {
        &self.scope
    }

    pub(crate) fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }

    pub(crate) fn password_handle(&self) -> Option<&str> {
        self.password_handle.as_deref()
    }

    pub(crate) const fn cluster_mode(&self) -> bool {
        self.cluster_mode
    }

    pub(crate) const fn pool_size(&self) -> usize {
        self.pool_size
    }

    pub(crate) const fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    pub(crate) const fn command_timeout(&self) -> Duration {
        self.command_timeout
    }
}

impl FmtDebug for RedisOptions {
    fn fmt(&self, f: &mut FmtFormatter<'_>) -> FmtResult {
        f.debug_struct("RedisOptions")
            .field("endpoint", &self.endpoint)
            .field("profile", &self.profile)
            .field("scope", &self.scope)
            .field("username", &self.username.as_ref().map(|_| "<configured>"))
            .field(
                "password_handle",
                &self.password_handle.as_ref().map(|_| "<secret handle>"),
            )
            .field("production", &self.production)
            .field("cluster_mode", &self.cluster_mode)
            .field("pool_size", &self.pool_size)
            .field("connect_timeout", &self.connect_timeout)
            .field("command_timeout", &self.command_timeout)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_REDIS_COMMAND_TIMEOUT, DEFAULT_REDIS_CONNECT_TIMEOUT, DEFAULT_REDIS_POOL_SIZE,
        MAX_REDIS_POOL_SIZE, RedisOptions, RedisOptionsError,
    };
    use std::time::Duration;

    #[test]
    fn redis_options_default_to_bounded_async_settings() {
        // Arrange
        let options = RedisOptions::new("redis://localhost:6379/0").expect("valid endpoint");

        // Act
        let debug = format!("{options:?}");

        // Assert
        assert!(debug.contains(&DEFAULT_REDIS_POOL_SIZE.to_string()));
        assert!(debug.contains(&format!("{:?}", DEFAULT_REDIS_CONNECT_TIMEOUT)));
        assert!(debug.contains(&format!("{:?}", DEFAULT_REDIS_COMMAND_TIMEOUT)));
    }

    #[test]
    fn redis_options_reject_inline_credentials_and_unbounded_settings() {
        // Arrange
        let endpoint = RedisOptions::new("redis://user:secret@localhost:6379/0");
        let pool = RedisOptions::new("redis://localhost:6379/0")
            .expect("valid endpoint")
            .with_pool_size(MAX_REDIS_POOL_SIZE + 1);
        let timeout = RedisOptions::new("redis://localhost:6379/0")
            .expect("valid endpoint")
            .with_timeouts(Duration::ZERO, Duration::from_secs(1));

        // Act
        let errors = [
            endpoint.unwrap_err(),
            pool.unwrap_err(),
            timeout.unwrap_err(),
        ];

        // Assert
        assert!(errors.contains(&RedisOptionsError::Endpoint));
        assert!(errors.contains(&RedisOptionsError::PoolSize));
        assert!(errors.contains(&RedisOptionsError::Timeout));
    }

    #[test]
    fn production_options_require_tls_and_a_password_secret_handle() {
        // Arrange
        let plain = RedisOptions::new("redis://localhost:6379/0")
            .expect("valid endpoint")
            .for_production();
        let tls_without_secret = RedisOptions::new("rediss://localhost:6379/0")
            .expect("valid endpoint")
            .for_production();
        let secured = RedisOptions::new("rediss://localhost:6379/0")
            .expect("valid endpoint")
            .with_password_handle("redis/password")
            .for_production();
        let username_without_secret = RedisOptions::new("redis://localhost:6379/0")
            .expect("valid endpoint")
            .with_username("service-user");

        // Act
        let errors = [
            plain.validate(),
            tls_without_secret.validate(),
            username_without_secret.validate(),
        ];

        // Assert
        assert!(errors.iter().all(Result::is_err));
        assert!(secured.validate().is_ok());
    }

    #[test]
    fn redis_options_debug_redacts_secret_handles() {
        // Arrange
        let options = RedisOptions::new("rediss://localhost:6379/0")
            .expect("valid endpoint")
            .with_password_handle("production/redis/password");

        // Act
        let debug = format!("{options:?}");

        // Assert
        assert!(!debug.contains("production/redis/password"));
        assert!(debug.contains("<secret handle>"));
    }
}
