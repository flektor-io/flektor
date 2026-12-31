use std::collections::BTreeSet;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::SecretRef;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

use crate::host::sections::SectionContext;

/// A part of the Host coordination that Redis can hold.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum HostCoordinationComponent {
    /// Admissions of flow-control policies.
    FlowControl,
    /// The Host cache and the node cache controls.
    Cache,
    /// Circuit breakers of operations.
    CircuitBreaker,
    /// Circuit breakers of workflows.
    WorkflowCircuitBreaker,
}

/// The coordination backend.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostCoordinationOptions {
    /// Standalone Redis 7.0 or later.
    #[non_exhaustive]
    #[serde(rename_all = "camelCase")]
    Redis {
        /// A `redis://` or `rediss://` URL without credentials.
        endpoint: String,
        /// The ACL user. It requires `password`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        username: Option<String>,
        /// The reference of the password.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password: Option<SecretRef>,
        /// Separates the keys of deployments that share a server.
        namespace: String,
        /// The parts that Redis holds. Empty or absent selects all of them.
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        components: BTreeSet<HostCoordinationComponent>,
        /// Maximum number of commands in flight.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pool_size: Option<usize>,
        /// Connection deadline.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        connect_timeout_ms: Option<u64>,
        /// Deadline of each command.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_timeout_ms: Option<u64>,
    },
}

impl HostCoordinationOptions {
    /// Reports whether Redis, and not the storage, holds the flow-control admissions.
    pub(crate) fn holds_flow_control(&self) -> bool {
        match self {
            Self::Redis { components, .. } => {
                components.is_empty()
                    || components.contains(&HostCoordinationComponent::FlowControl)
            }
        }
    }

    /// Adds the provider to the adapters of the Host.
    #[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
    pub(crate) async fn compose(
        &self,
        adapters: AdapterBundle,
        context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        redis::RedisSection::compose(self, adapters, context).await
    }

    /// Fails because this build has no Redis provider.
    #[cfg(not(all(feature = "redis", not(target_arch = "wasm32"))))]
    pub(crate) async fn compose(
        &self,
        _adapters: AdapterBundle,
        _context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        Err(CoreError::CapabilityUnavailable {
            capability: "redis coordination".into(),
        })
    }
}

#[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
mod redis {
    use std::net::IpAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::ports::{
        CacheControlPort, CacheProvider, CircuitBreakerStore, FlowControlStorePort,
        WorkflowCircuitBreakerStore,
    };
    use flektor_host::coordination_redis::{
        DEFAULT_REDIS_COMMAND_TIMEOUT, DEFAULT_REDIS_CONNECT_TIMEOUT, RedisCacheControl,
        RedisCacheProvider, RedisCircuitBreakerStore, RedisControlError, RedisControlPlane,
        RedisFlowControlStore, RedisOptions, RedisOptionsError, RedisWorkflowCircuitBreaker,
    };
    use flektor_host::host::AdapterBundle;
    use url::{Host, Url};

    use super::{HostCoordinationComponent, HostCoordinationOptions};
    use crate::host::sections::SectionContext;

    pub(super) struct RedisSection;

    impl RedisSection {
        pub(super) async fn compose(
            options: &HostCoordinationOptions,
            mut adapters: AdapterBundle,
            context: &SectionContext<'_>,
        ) -> Result<AdapterBundle, CoreError> {
            let redis = Self::redis_options(options, context.production)?;
            let HostCoordinationOptions::Redis { components, .. } = options;
            let selected = |component| components.is_empty() || components.contains(&component);
            let plane = RedisControlPlane::connect(redis, context.secrets.as_ref())
                .await
                .map_err(Self::control_error)?;
            if selected(HostCoordinationComponent::FlowControl) {
                let store: Arc<dyn FlowControlStorePort> =
                    Arc::new(RedisFlowControlStore::new(Arc::clone(&plane)));
                adapters = adapters.port("flow_control", store);
            }
            if selected(HostCoordinationComponent::Cache) {
                let cache: Arc<dyn CacheProvider> =
                    Arc::new(RedisCacheProvider::new(Arc::clone(&plane)));
                let control: Arc<dyn CacheControlPort> =
                    Arc::new(RedisCacheControl::new(Arc::clone(&plane)));
                adapters = adapters.port("cache", cache).port("cache_control", control);
            }
            if selected(HostCoordinationComponent::CircuitBreaker) {
                let mut breaker = RedisCircuitBreakerStore::new(Arc::clone(&plane));
                if let Some(decisions) = &context.decisions {
                    breaker = breaker.with_decision_store(Arc::clone(decisions));
                }
                let breaker: Arc<dyn CircuitBreakerStore> = Arc::new(breaker);
                adapters = adapters.port("circuit_breaker", breaker);
            }
            if selected(HostCoordinationComponent::WorkflowCircuitBreaker) {
                let breaker: Arc<dyn WorkflowCircuitBreakerStore> =
                    Arc::new(RedisWorkflowCircuitBreaker::new(Arc::clone(&plane)));
                adapters = adapters.port("workflow_circuit_breaker", breaker);
            }
            Ok(adapters.resource(plane))
        }

        /// Validates the section without connecting.
        pub(super) fn redis_options(
            options: &HostCoordinationOptions,
            production: bool,
        ) -> Result<RedisOptions, CoreError> {
            let HostCoordinationOptions::Redis {
                endpoint,
                username,
                password,
                namespace,
                pool_size,
                connect_timeout_ms,
                command_timeout_ms,
                ..
            } = options;
            Self::require_tls_outside_loopback(endpoint)?;
            let mut redis = RedisOptions::new(endpoint)
                .map_err(Self::option_error)?
                .with_scope("host", namespace.clone());
            if let Some(username) = username {
                redis = redis.with_username(username.clone());
            }
            if let Some(password) = password {
                redis = redis.with_password_handle(password.reference.clone());
            }
            if production {
                redis = redis.for_production();
            }
            if let Some(pool_size) = *pool_size {
                redis = redis
                    .with_pool_size(pool_size)
                    .map_err(Self::option_error)?;
            }
            redis = redis
                .with_timeouts(
                    connect_timeout_ms.map_or(DEFAULT_REDIS_CONNECT_TIMEOUT, Duration::from_millis),
                    command_timeout_ms.map_or(DEFAULT_REDIS_COMMAND_TIMEOUT, Duration::from_millis),
                )
                .map_err(Self::option_error)?;
            redis.validate().map_err(Self::option_error)?;
            Ok(redis)
        }

        /// Plaintext is accepted only for a server on the same machine.
        fn require_tls_outside_loopback(endpoint: &str) -> Result<(), CoreError> {
            let url = Url::parse(endpoint)
                .map_err(|_| Self::option_error(RedisOptionsError::Endpoint))?;
            // `redis` is not a special URL scheme, so an IPv4 address is parsed as a domain.
            let loopback = match url.host() {
                Some(Host::Domain(name)) => {
                    name == "localhost" || name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
                }
                Some(Host::Ipv4(ip)) => ip.is_loopback(),
                Some(Host::Ipv6(ip)) => ip.is_loopback(),
                None => false,
            };
            if url.scheme() == "redis" && !loopback {
                return Err(CoreError::InvalidCommand {
                    reason: "coordination.endpoint must use rediss:// outside loopback".into(),
                });
            }
            Ok(())
        }

        fn option_error(error: RedisOptionsError) -> CoreError {
            CoreError::InvalidCommand {
                reason: format!("coordination: {error}"),
            }
        }

        fn control_error(error: RedisControlError) -> CoreError {
            CoreError::Store {
                reason: format!("coordination: {error}"),
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use serde_json::json;

        use super::{HostCoordinationOptions, RedisSection};

        fn options(value: serde_json::Value) -> HostCoordinationOptions {
            serde_json::from_value(value).expect("coordination options")
        }

        #[test]
        fn plaintext_is_accepted_only_for_loopback_outside_production() {
            // Arrange
            let local = options(json!({
                "backend": "redis", "endpoint": "redis://127.0.0.1:6379/0", "namespace": "a"
            }));
            let remote = options(json!({
                "backend": "redis", "endpoint": "redis://redis:6379/0", "namespace": "a"
            }));
            let secured = options(json!({
                "backend": "redis", "endpoint": "rediss://redis:6379/0", "namespace": "a",
                "password": { "type": "secret_ref", "ref": "vault:redis/a#password" }
            }));

            // Act
            let results = [
                RedisSection::redis_options(&local, false),
                RedisSection::redis_options(&local, true),
                RedisSection::redis_options(&remote, false),
                RedisSection::redis_options(&secured, true),
            ];

            // Assert
            assert_eq!(
                results.map(|result| result.is_ok()),
                [true, false, false, true]
            );
        }

        #[test]
        fn the_namespace_is_required_and_components_are_closed() {
            // Arrange
            let without_namespace = json!({ "backend": "redis", "endpoint": "redis://localhost" });
            let unknown_component = json!({
                "backend": "redis", "endpoint": "redis://localhost", "namespace": "a",
                "components": ["locks"]
            });

            // Act
            let results = [without_namespace, unknown_component]
                .map(serde_json::from_value::<HostCoordinationOptions>);

            // Assert
            assert!(results.iter().all(Result::is_err));
        }
    }
}
