use std::{sync::Arc, time::Duration};

use crate::storage_postgres_implementation::{
    PostgresPromiseStore, PostgresPromiseWakeResource, PostgresStorage, PromiseEscrowKey,
    PromiseLimits,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::DurablePromisePort;

use crate::core_runtime::internal::PromiseLimitsConfig;

use super::{AdapterBundle, HostBuilder};

impl AdapterBundle {
    /// Adds the PostgreSQL promise provider, configured limits, and durable wake consumer.
    ///
    /// Pass the promise settings of the runtime that receives this bundle.
    pub fn postgres_promises(
        self,
        storage: PostgresStorage,
        escrow_key: PromiseEscrowKey,
        config: &PromiseLimitsConfig,
    ) -> Result<Self, CoreError> {
        let promises: Arc<dyn DurablePromisePort> = Arc::new(PostgresPromiseStore::with_limits(
            storage.clone(),
            escrow_key,
            Self::promise_limits(config)?,
        )?);
        let wake_resource = Arc::new(PostgresPromiseWakeResource::new(storage)?);
        Ok(self.port("promises", promises).resource(wake_resource))
    }

    fn promise_limits(config: &PromiseLimitsConfig) -> Result<PromiseLimits, CoreError> {
        let max_pending_per_execution =
            u32::try_from(config.max_pending_per_execution).map_err(|_| {
                CoreError::PromiseLimitExceeded {
                    max: u32::MAX as usize,
                }
            })?;
        let max_pending_per_scope = u32::try_from(config.max_pending_per_scope).map_err(|_| {
            CoreError::PromiseLimitExceeded {
                max: u32::MAX as usize,
            }
        })?;
        PromiseLimits::new(
            Duration::from_millis(config.max_ttl_ms),
            max_pending_per_execution,
            max_pending_per_scope,
        )
    }
}

impl HostBuilder {
    /// Installs the PostgreSQL promise provider, configured limits, and durable wake consumer.
    ///
    /// Pass the same promise settings supplied to `FlektorRuntime::from_host_with_runtime_config`.
    /// The wake consumer writes promise wakes to the PostgreSQL job outbox; the configured job
    /// relay remains responsible for publishing those jobs to the worker queue.
    pub fn postgres_promises(
        self,
        storage: PostgresStorage,
        escrow_key: PromiseEscrowKey,
        config: &PromiseLimitsConfig,
    ) -> Result<Self, CoreError> {
        self.adapters(AdapterBundle::new().postgres_promises(storage, escrow_key, config)?)
    }
}

#[cfg(test)]
mod tests {
    use crate::core_runtime::internal::PromiseLimitsConfig;

    use super::AdapterBundle;

    #[test]
    fn postgres_promise_limits_follow_runtime_configuration() {
        // Arrange
        let config = PromiseLimitsConfig {
            max_ttl_ms: 3_600_000,
            max_pending_per_execution: 25,
            max_pending_per_scope: 1_000,
            ..PromiseLimitsConfig::default()
        };

        // Act
        let limits = AdapterBundle::promise_limits(&config).expect("configured promise limits");

        // Assert
        assert_eq!(limits.max_ttl.as_millis(), 3_600_000);
        assert_eq!(limits.max_pending_per_execution, 25);
        assert_eq!(limits.max_pending_per_scope, 1_000);
    }

    #[test]
    fn postgres_promise_limits_reject_values_above_provider_bounds() {
        // Arrange
        let config = PromiseLimitsConfig {
            max_pending_per_execution: u64::from(u32::MAX) + 1,
            ..PromiseLimitsConfig::default()
        };

        // Act
        let result = AdapterBundle::promise_limits(&config);

        // Assert
        assert!(result.is_err());
    }
}
