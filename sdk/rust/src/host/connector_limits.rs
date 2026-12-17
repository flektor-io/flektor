//! Downward connector ceilings and retention windows read from the live runtime configuration.
//!
//! The ceilings come from `connectors.<id>.*` and can only be lower than the maximum each operator
//! descriptor declares. A descriptor and its digest never change: an invocation whose
//! configuration exceeds a configured ceiling is rejected here, before it reaches the provider.
//! Every read goes through the shared [`RuntimeConfigManager`], so a reload takes effect on the
//! next operation.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::contracts::domain::state::{
    DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S, DEFAULT_PUBLICATION_TERMINAL_RETENTION_S,
    RetentionPolicy,
};
use crate::core_runtime::internal::DEFAULT_DATAFRAME_MAX_THREADS;
use crate::core_runtime::internal::RuntimeConfigManager;
use crate::plugins::api::OperatorError;

/// Operator configuration fields bounded by a ceiling, paired with their registry key suffix.
const BOUNDED_FIELDS: [(&str, &str); 13] = [
    ("maxTimeoutMs", "timeoutMs"),
    ("maxOutputBytes", "maxOutputBytes"),
    ("maxLogBytes", "maxLogBytes"),
    ("maxBytes", "maxBytes"),
    ("maxTokens", "maxTokens"),
    ("maxRows", "maxRows"),
    ("maxRows", "result.max_rows"),
    ("maxRows", "limits.maxRows"),
    ("maxRows", "maxChanges"),
    ("maxBytes", "result.max_bytes"),
    ("maxBytes", "limits.maxBytes"),
    // A data capability may explicitly request a pool size when the host supports one.
    ("maxConnections", "maxConnections"),
    ("maxThreads", "limits.maxThreads"),
];

/// Compares an operator configuration with the ceilings of the effective runtime configuration and
/// resolves the retention windows that depend on it.
///
/// Connectors without a registered ceiling are always admitted. Rejections name the registry key
/// and the connector but never echo the offending value.
#[derive(Clone)]
#[non_exhaustive]
pub struct ConnectorLimitPolicy {
    config: Arc<RuntimeConfigManager>,
}

impl ConnectorLimitPolicy {
    #[must_use]
    pub fn new(config: Arc<RuntimeConfigManager>) -> Self {
        Self { config }
    }

    pub async fn admit(&self, connector_id: &str, config: &Value) -> Result<(), OperatorError> {
        for (suffix, field) in BOUNDED_FIELDS {
            let Some(requested) = value_at_path(config, field).and_then(Value::as_u64) else {
                continue;
            };
            let path = format!("connectors.{connector_id}.{suffix}");
            let Some(ceiling) = self.config.integer_at(&path).await else {
                continue;
            };
            if requested > ceiling {
                return Err(OperatorError::invalid(format!(
                    "{connector_id} {field} exceeds the configured ceiling {path}",
                )));
            }
        }
        if connector_id == "flektor-dataframe"
            && value_at_path(config, "limits.maxThreads").is_none()
            && self
                .config
                .integer_at("connectors.flektor-dataframe.maxThreads")
                .await
                .is_some_and(|ceiling| ceiling < DEFAULT_DATAFRAME_MAX_THREADS)
        {
            return Err(OperatorError::invalid(
                "flektor-dataframe limits.maxThreads is required by the configured thread ceiling",
            ));
        }
        Ok(())
    }

    /// Window in seconds a host ledger keeps an idempotency entry for an operator whose
    /// descriptor declares `explicit_seconds`; the descriptor value is a floor.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "read point for the ledger and publication writers, which the repository does not contain yet"
        )
    )]
    pub async fn idempotency_retention_seconds(&self, explicit_seconds: Option<u64>) -> u64 {
        let configured = self
            .config
            .integer_at("retention.connectorIdempotencyS")
            .await
            .unwrap_or(DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S);
        RetentionPolicy::idempotency_window(configured, explicit_seconds)
    }

    /// Window a terminal publication stays before it can be purged.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "read point for the ledger and publication writers, which the repository does not contain yet"
        )
    )]
    pub async fn publication_terminal_retention(&self) -> Duration {
        let seconds = self
            .config
            .integer_at("retention.publicationTerminalS")
            .await
            .unwrap_or(DEFAULT_PUBLICATION_TERMINAL_RETENTION_S);
        Duration::from_secs(seconds)
    }
}

fn value_at_path<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.')
        .try_fold(value, |value, segment| value.get(segment))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;

    use super::ConnectorLimitPolicy;
    use crate::contracts::configuration::RuntimeConfigSnapshot;
    use crate::core_runtime::internal::EngineRuntimeConfig;
    use crate::core_runtime::internal::RuntimeConfigManager;

    fn policy(config: EngineRuntimeConfig) -> (ConnectorLimitPolicy, Arc<RuntimeConfigManager>) {
        let manager = RuntimeConfigManager::from_config(config).expect("manager");
        (ConnectorLimitPolicy::new(Arc::clone(&manager)), manager)
    }

    fn docker_timeout(ceiling_ms: u64) -> EngineRuntimeConfig {
        let mut config = EngineRuntimeConfig::default();
        assert!(
            config
                .connectors
                .set("connectors.flektor-docker.maxTimeoutMs", ceiling_ms)
        );
        config
    }

    #[tokio::test]
    async fn connector_ceiling_below_descriptor_rejects_an_excessive_timeout() {
        // Arrange
        let (policy, _manager) = policy(docker_timeout(1_000));

        // Act
        let error = policy
            .admit("flektor-docker", &json!({"timeoutMs": 1_001}))
            .await
            .expect_err("timeout above the configured ceiling");

        // Assert
        assert!(
            error
                .message
                .contains("connectors.flektor-docker.maxTimeoutMs")
        );
        assert!(!error.message.contains("1001"));
    }

    #[tokio::test]
    async fn connector_ceiling_admits_values_at_or_below_the_limit() {
        // Arrange
        let (policy, _manager) = policy(docker_timeout(1_000));

        // Act
        let at_limit = policy
            .admit("flektor-docker", &json!({"timeoutMs": 1_000}))
            .await;
        let below = policy
            .admit("flektor-docker", &json!({"timeoutMs": 1}))
            .await;
        let absent = policy.admit("flektor-docker", &json!({})).await;

        // Assert
        assert!(at_limit.is_ok());
        assert!(below.is_ok());
        assert!(absent.is_ok());
    }

    #[tokio::test]
    async fn connector_without_a_registered_ceiling_is_admitted() {
        // Arrange
        let (policy, _manager) = policy(EngineRuntimeConfig::default());

        // Act
        let admitted = policy
            .admit("flektor-decision-table", &json!({"timeoutMs": u64::MAX}))
            .await;

        // Assert
        assert!(admitted.is_ok());
    }

    #[tokio::test]
    async fn output_ceilings_are_enforced_per_connector() {
        // Arrange
        let mut config = EngineRuntimeConfig::default();
        assert!(
            config
                .connectors
                .set("connectors.flektor-kubernetes.maxLogBytes", 2_048)
        );
        let (policy, _manager) = policy(config);

        // Act
        let logs = policy
            .admit("flektor-kubernetes", &json!({"maxLogBytes": 2_049}))
            .await;

        // Assert
        assert!(logs.is_err());
    }

    #[tokio::test]
    async fn a_reloaded_ceiling_applies_to_the_next_admission() {
        // Arrange
        let (connector_policy, manager) = policy(EngineRuntimeConfig::default());
        let before = connector_policy
            .admit("flektor-docker", &json!({"timeoutMs": 2_000}))
            .await;
        let lowered = docker_timeout(1_000);
        let values = serde_json::to_value(&lowered)
            .expect("json")
            .as_object()
            .expect("object")
            .clone();
        let snapshot = RuntimeConfigSnapshot::new("lowered", values);

        // Act
        let changed = manager.apply(snapshot).await.expect("reload");
        let after = connector_policy
            .admit("flektor-docker", &json!({"timeoutMs": 2_000}))
            .await;

        // Assert
        assert!(before.is_ok());
        assert!(changed);
        assert!(after.is_err());

        // Data-provider ceilings share the same live policy and accept their nested request
        // shapes, including SQL's snake_case result contract.
        let (data_policy, data_manager) = policy(EngineRuntimeConfig::default());
        let before_data_reload = data_policy
            .admit("flektor-sql", &json!({"result":{"max_rows": 10_000}}))
            .await;
        let mut lowered_data = EngineRuntimeConfig::default();
        assert!(
            lowered_data
                .connectors
                .set("connectors.flektor-sql.maxRows", 1_000)
        );
        let values = serde_json::to_value(&lowered_data)
            .expect("json")
            .as_object()
            .expect("object")
            .clone();
        let snapshot = RuntimeConfigSnapshot::new("lowered-data", values);
        let changed_data = data_manager.apply(snapshot).await.expect("data reload");
        let after_data_reload = data_policy
            .admit("flektor-sql", &json!({"result":{"max_rows": 10_000}}))
            .await;

        // Assert
        assert!(before_data_reload.is_ok());
        assert!(changed_data);
        assert!(after_data_reload.is_err());
    }

    #[tokio::test]
    async fn data_provider_ceiling_bounds_rows_bytes_timeout_and_connections() {
        // Arrange
        let (policy, manager) = policy(EngineRuntimeConfig::default());
        let mut values = serde_json::to_value(EngineRuntimeConfig::default()).expect("config json");
        let connectors = values
            .get_mut("connectors")
            .and_then(serde_json::Value::as_object_mut)
            .expect("connectors object");
        for package_id in [
            "flektor-sql",
            "flektor-cache",
            "flektor-dataframe",
            "flektor-data-plane",
        ] {
            connectors.insert(
                package_id.into(),
                json!({
                    "maxTimeoutMs": 1_000,
                    "maxRows": 1_000,
                    "maxBytes": 1_024,
                    "maxConnections": 1
                }),
            );
        }
        let snapshot = RuntimeConfigSnapshot::new(
            "lowered-data-provider-ceilings",
            values.as_object().expect("config object").clone(),
        );

        // Act
        let changed = manager.apply(snapshot).await.expect("reload");
        let requests = [
            ("flektor-sql", json!({"timeoutMs": 1_001})),
            ("flektor-sql", json!({"result":{"max_rows": 1_001}})),
            ("flektor-sql", json!({"result":{"max_bytes": 2_048}})),
            ("flektor-sql", json!({"maxConnections": 2})),
            ("flektor-cache", json!({"timeoutMs": 1_001})),
            ("flektor-cache", json!({"maxRows": 1_001})),
            ("flektor-cache", json!({"maxBytes": 2_048})),
            ("flektor-cache", json!({"maxConnections": 2})),
            ("flektor-dataframe", json!({"timeoutMs": 1_001})),
            ("flektor-dataframe", json!({"limits":{"maxRows": 1_001}})),
            ("flektor-dataframe", json!({"limits":{"maxBytes": 2_048}})),
            ("flektor-dataframe", json!({"maxConnections": 2})),
            ("flektor-data-plane", json!({"timeoutMs": 1_001})),
            ("flektor-data-plane", json!({"maxChanges": 1_001})),
            ("flektor-data-plane", json!({"maxBytes": 2_048})),
            ("flektor-data-plane", json!({"maxConnections": 2})),
        ];
        let mut rejected = Vec::with_capacity(requests.len());
        for (connector, request) in requests {
            rejected.push(policy.admit(connector, &request).await.is_err());
        }

        // Assert
        assert!(changed);
        assert!(rejected.into_iter().all(|rejected| rejected));
    }

    #[tokio::test]
    async fn dataframe_thread_ceiling_requires_and_bounds_an_explicit_plan_limit() {
        // Arrange
        let mut config = EngineRuntimeConfig::default();
        assert!(
            config
                .connectors
                .set("connectors.flektor-dataframe.maxThreads", 4)
        );
        let (policy, _manager) = policy(config);

        // Act
        let missing = policy
            .admit("flektor-dataframe", &json!({"limits": {}}))
            .await;
        let over = policy
            .admit("flektor-dataframe", &json!({"limits": {"maxThreads": 5}}))
            .await;
        let at_limit = policy
            .admit("flektor-dataframe", &json!({"limits": {"maxThreads": 4}}))
            .await;

        // Assert
        assert!(missing.is_err());
        assert!(over.is_err());
        assert!(at_limit.is_ok());
    }

    #[tokio::test]
    async fn explicit_descriptor_retention_is_a_floor_for_the_live_configured_window() {
        // Arrange
        let mut config = EngineRuntimeConfig::default();
        config.retention.connector_idempotency_s = 3_600;
        config.retention.publication_terminal_s = 7_200;
        let (policy, _manager) = policy(config);

        // Act
        let floored = policy.idempotency_retention_seconds(Some(604_800)).await;
        let configured = policy.idempotency_retention_seconds(None).await;
        let publication = policy.publication_terminal_retention().await;

        // Assert
        assert_eq!(floored, 604_800);
        assert_eq!(configured, 3_600);
        assert_eq!(publication, Duration::from_secs(7_200));
    }
}
