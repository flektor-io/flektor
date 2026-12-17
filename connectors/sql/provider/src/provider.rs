use std::future::pending;
use std::sync::Arc;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep_until as TimeSleepUntil;

use async_trait::async_trait;
use flektor_plugin_sdk::{
    CapabilityRequirement, DataProviderCall, DataProviderLimits, Invocation, OperatorError,
    OperatorHandler, OperatorOutput, OperatorRegistration, StaticConnectorPackage, WriteIdentity,
};
use serde_json::Value;

use crate::provider_sql::config::{DatabaseConfig, DatabaseOperation};
use crate::provider_sql::definition::{
    BATCH_CAPABILITY, BATCH_KIND, EXECUTE_CAPABILITY, EXECUTE_KIND, KIND, OWNER, QUERY_CAPABILITY,
    descriptor, manifest, validator,
};
#[cfg(all(feature = "sql-mysql", not(feature = "sql-postgres")))]
use crate::provider_sql::mysql::SqlMysqlSettings;
#[cfg(feature = "sql-postgres")]
use crate::provider_sql::postgres::SqlPostgresSettings;

pub use pool::{Database, SqlPoolManager, SqlPoolPermit};

mod pool {

    use flektor_plugin_sdk::OperatorError;
    use tokio::time::Instant as TimeInstant;
    use tokio::time::timeout as TimeTimeout;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Notify;

    #[derive(Default)]
    pub struct SqlPoolManager {
        quiescing: AtomicBool,
        active: AtomicUsize,
        notify: Notify,
    }

    pub struct SqlPoolPermit {
        manager: Arc<SqlPoolManager>,
    }

    impl Drop for SqlPoolPermit {
        fn drop(&mut self) {
            self.manager.active.fetch_sub(1, Ordering::AcqRel);
            self.manager.notify.notify_waiters();
        }
    }

    impl SqlPoolManager {
        pub fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        pub fn quiesce(&self) {
            self.quiescing.store(true, Ordering::Release);
        }

        pub fn is_quiescing(&self) -> bool {
            self.quiescing.load(Ordering::Acquire)
        }

        pub fn acquire(self: &Arc<Self>) -> Result<SqlPoolPermit, OperatorError> {
            if self.is_quiescing() {
                return Err(OperatorError::invalid("SQL pool is quiescing"));
            }
            self.active.fetch_add(1, Ordering::AcqRel);
            if self.is_quiescing() {
                self.active.fetch_sub(1, Ordering::AcqRel);
                return Err(OperatorError::invalid("SQL pool is quiescing"));
            }
            Ok(SqlPoolPermit {
                manager: Arc::clone(self),
            })
        }

        pub async fn pool_count(&self) -> usize {
            self.active.load(Ordering::Acquire)
        }

        pub async fn shutdown(&self, grace: Duration) -> Result<(), OperatorError> {
            self.quiesce();
            let deadline = TimeInstant::now() + grace;
            while self.active.load(Ordering::Acquire) != 0 {
                let remaining = deadline.saturating_duration_since(TimeInstant::now());
                if remaining.is_zero() {
                    return Err(OperatorError::invalid(
                        "SQL pool shutdown timed out with active operations",
                    ));
                }
                TimeTimeout(remaining, self.notify.notified())
                    .await
                    .map_err(|_| OperatorError::invalid("SQL pool shutdown timed out"))?;
            }
            Ok(())
        }
    }

    pub struct Database {
        pool_manager: Arc<SqlPoolManager>,
    }

    impl Database {
        pub fn new() -> Self {
            Self {
                pool_manager: SqlPoolManager::new(),
            }
        }

        pub fn with_pool_manager(pool_manager: Arc<SqlPoolManager>) -> Self {
            Self { pool_manager }
        }

        pub fn quiesce(&self) {
            self.pool_manager.quiesce();
        }

        pub async fn shutdown(&self, grace: Duration) -> Result<(), OperatorError> {
            self.pool_manager.shutdown(grace).await
        }
    }

    impl Default for Database {
        fn default() -> Self {
            Self::new()
        }
    }
}

struct SqlHandler {
    pool_manager: Arc<SqlPoolManager>,
}

#[async_trait]
impl OperatorHandler for SqlHandler {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: SQL config serializes as an object."
    )]
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let _permit = self.pool_manager.acquire()?;
        let input = invocation
            .input
            .as_object()
            .ok_or_else(|| OperatorError::invalid("SQL input must be an object"))?;
        let config: DatabaseConfig =
            serde_json::from_value(Value::Object(input.clone())).map_err(|_| {
                OperatorError::invalid(format!("{KIND} config: {error}", error = "<redacted>"))
            })?;
        config.validate()?;
        let capability = match config.operation {
            DatabaseOperation::Query => QUERY_CAPABILITY,
            DatabaseOperation::Execute | DatabaseOperation::Transaction => EXECUTE_CAPABILITY,
            DatabaseOperation::Batch => BATCH_CAPABILITY,
        };
        let write_identity =
            WriteIdentity::from_invocation(&invocation, "flektor.sql", capability)?;
        let mut request = serde_json::to_value(&config).map_err(|_| {
            OperatorError::invalid(format!("SQL request: {error}", error = "<redacted>"))
        })?;
        let object = request
            .as_object_mut()
            .expect("SQL config serializes as an object");
        object.insert(
            "invocation_id".into(),
            Value::String(write_identity.invocation_id),
        );
        object.insert(
            "effect_key".into(),
            Value::String(write_identity.effect_key),
        );
        let services = &invocation.services;
        let deadline = async {
            if let Some(deadline) = services.deadline {
                TimeSleepUntil(TimeInstant::from_std(deadline)).await;
            } else {
                pending::<()>().await;
            }
        };
        let requirement = CapabilityRequirement::standard(capability)?;
        let output = DataProviderCall::run(
            &services.cancellation,
            deadline,
            services.capabilities.invoke_required(&requirement, request),
        )
        .await?;
        invocation.services.check_cancelled()?;
        DataProviderLimits::validate_payload(
            &output,
            invocation.services.limits.max_payload_bytes,
        )?;
        Ok(OperatorOutput {
            output,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

pub struct SqlProvider;

impl SqlProvider {
    pub fn registration(kind: &'static str, capability: &'static str) -> OperatorRegistration {
        registration_with_manager(kind, capability, SqlPoolManager::new())
    }

    pub fn registrations() -> Vec<OperatorRegistration> {
        registrations()
    }

    pub fn package() -> StaticConnectorPackage {
        package()
    }

    #[cfg(any(feature = "sql-postgres", feature = "sql-mysql"))]
    pub fn configured_package(settings: Value) -> Result<StaticConnectorPackage, OperatorError> {
        #[cfg(feature = "sql-postgres")]
        SqlPostgresSettings::from_value(settings)?;
        #[cfg(all(feature = "sql-mysql", not(feature = "sql-postgres")))]
        SqlMysqlSettings::from_value(settings)?;
        Ok(package())
    }
}

fn registration_with_manager(
    kind: &'static str,
    capability: &'static str,
    pool_manager: Arc<SqlPoolManager>,
) -> OperatorRegistration {
    OperatorRegistration::new(
        descriptor(kind, capability),
        Arc::new(SqlHandler { pool_manager }),
    )
    .with_validator(Arc::new(validator))
}

fn registrations() -> Vec<OperatorRegistration> {
    let pool_manager = SqlPoolManager::new();
    [
        (KIND, QUERY_CAPABILITY),
        (EXECUTE_KIND, EXECUTE_CAPABILITY),
        (BATCH_KIND, BATCH_CAPABILITY),
    ]
    .into_iter()
    .map(|(kind, capability)| {
        registration_with_manager(kind, capability, Arc::clone(&pool_manager))
    })
    .collect()
}

fn package() -> StaticConnectorPackage {
    StaticConnectorPackage::from_registrations_with_manifest(
        manifest(),
        registrations(),
        Arc::new(validator),
    )
}

#[cfg(test)]
mod tests {

    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::{Value, json};

    use flektor_plugin_sdk::{
        CancellationContext, CapabilityInvoker, ConnectorPackage, ConnectorServices,
        DATA_CANCELLED, DATA_UNSUPPORTED, DataErrorClass, Invocation, OperatorError,
        RedactionProbe,
    };
    use std::sync::Mutex;
    use tokio::sync::Notify;

    use crate::provider_sql::provider::{
        BATCH_CAPABILITY, BATCH_KIND, EXECUTE_CAPABILITY, EXECUTE_KIND, KIND, OWNER,
        QUERY_CAPABILITY, SqlPoolManager, package, registration_with_manager,
    };

    #[test]
    fn provider_package_preserves_sql_operations() {
        let package = package();

        assert!(package.validate().is_ok());
        assert_eq!(package.manifest().package_id, OWNER);
        assert_eq!(package.operators().len(), 3);
    }

    #[tokio::test]
    async fn pool_manager_counts_operations_and_drains_on_shutdown() {
        let manager = SqlPoolManager::new();
        let permit = manager.acquire().expect("permit");
        assert_eq!(manager.pool_count().await, 1);
        assert!(manager.shutdown(Duration::from_millis(1)).await.is_err());
        drop(permit);
        assert_eq!(manager.pool_count().await, 0);
        manager
            .shutdown(Duration::from_millis(50))
            .await
            .expect("shutdown");
    }

    struct PendingCapability {
        active: Arc<AtomicUsize>,
        started: Arc<Notify>,
    }

    struct ActiveCall(Arc<AtomicUsize>);

    impl Drop for ActiveCall {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::AcqRel);
        }
    }

    #[async_trait]
    impl CapabilityInvoker for PendingCapability {
        async fn invoke(&self, _: &str, _: Value) -> Result<Value, OperatorError> {
            self.active.fetch_add(1, Ordering::AcqRel);
            let _active = ActiveCall(Arc::clone(&self.active));
            self.started.notify_one();
            pending::<Result<Value, OperatorError>>().await
        }
    }

    #[tokio::test]
    async fn sql_provider_releases_pool_and_backend_resources_on_cancellation() {
        // Arrange
        let manager = SqlPoolManager::new();
        let active = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let capability = Arc::new(PendingCapability {
            active: Arc::clone(&active),
            started: Arc::clone(&started),
        });
        let cancellation = Arc::new(CancellationContext::default());
        let registration = registration_with_manager(KIND, QUERY_CAPABILITY, manager.clone());
        let invocation = Invocation {
            invocation_id: "sql-cancelled-invocation".into(),
            idempotency_key: "sql-cancelled-effect".into(),
            input: json!({
                "connectionProfile": "database:orders",
                "driverProfile": "postgres",
                "statement": "select 1"
            }),
            services: ConnectorServices {
                cancellation: cancellation.clone(),
                capabilities: capability,
                ..Default::default()
            },
            ..Default::default()
        };
        let started_wait = started.notified();
        let task = tokio::spawn(async move { registration.handler.invoke(invocation).await });
        started_wait.await;

        // Act
        cancellation.cancel();
        let result = task.await.expect("provider task joins");

        // Assert
        assert_eq!(
            result.expect_err("operation is cancelled").code,
            DATA_CANCELLED
        );
        assert_eq!(active.load(Ordering::Acquire), 0);
        assert_eq!(manager.pool_count().await, 0);
    }

    struct CountingCapability(Arc<AtomicUsize>);

    #[async_trait]
    impl CapabilityInvoker for CountingCapability {
        async fn invoke(&self, _: &str, _: Value) -> Result<Value, OperatorError> {
            self.0.fetch_add(1, Ordering::AcqRel);
            Ok(json!({"rowsAffected": 1}))
        }
    }

    struct RecordingCapability(Mutex<Vec<Value>>);

    #[async_trait]
    impl CapabilityInvoker for RecordingCapability {
        async fn invoke(&self, _: &str, input: Value) -> Result<Value, OperatorError> {
            self.0.lock().expect("requests").push(input);
            Ok(json!({"rowsAffected": 1}))
        }
    }

    #[tokio::test]
    async fn sql_operations_forward_invocation_identity_to_the_capability() {
        // Arrange
        let capability = Arc::new(RecordingCapability(Mutex::new(Vec::new())));
        let operations = [
            (KIND, QUERY_CAPABILITY, "query", "select 1"),
            (
                EXECUTE_KIND,
                EXECUTE_CAPABILITY,
                "execute",
                "insert into orders(id) values (?)",
            ),
            (
                BATCH_KIND,
                BATCH_CAPABILITY,
                "batch",
                "insert into orders(id) values (?)",
            ),
        ];

        // Act
        for (kind, capability_name, operation, statement) in operations {
            let registration =
                registration_with_manager(kind, capability_name, SqlPoolManager::new());
            registration
                .handler
                .invoke(Invocation {
                    invocation_id: format!("invocation-{operation}"),
                    idempotency_key: format!("effect-{operation}"),
                    input: json!({
                        "operation": operation,
                        "connectionProfile": "database:orders",
                        "driverProfile": "postgres",
                        "statement": statement
                    }),
                    services: ConnectorServices {
                        capabilities: capability.clone(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .await
                .expect("operation forwards");
        }

        // Assert
        let requests = capability.0.lock().expect("requests");
        assert_eq!(requests.len(), 3);
        assert!(requests.iter().all(|request| {
            request["invocation_id"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
                && request["effect_key"]
                    .as_str()
                    .is_some_and(|value| !value.is_empty())
        }));
    }

    #[tokio::test]
    async fn sql_operations_without_identity_are_rejected_before_provider_io() {
        // Arrange
        let calls = Arc::new(AtomicUsize::new(0));
        let operations = [
            (KIND, QUERY_CAPABILITY, "query", "select 1"),
            (
                EXECUTE_KIND,
                EXECUTE_CAPABILITY,
                "execute",
                "insert into orders(id) values (?)",
            ),
            (
                BATCH_KIND,
                BATCH_CAPABILITY,
                "batch",
                "insert into orders(id) values (?)",
            ),
        ];
        let mut errors = Vec::with_capacity(operations.len());
        let mut pool_counts = Vec::with_capacity(operations.len());
        for (kind, capability, operation, statement) in operations {
            let manager = SqlPoolManager::new();
            let registration = registration_with_manager(kind, capability, manager.clone());
            let invocation = Invocation {
                input: json!({
                    "operation": operation,
                    "connectionProfile": "database:orders",
                    "driverProfile": "postgres",
                    "statement": statement
                }),
                services: ConnectorServices {
                    capabilities: Arc::new(CountingCapability(Arc::clone(&calls))),
                    ..Default::default()
                },
                ..Default::default()
            };

            // Act
            errors.push(
                registration
                    .handler
                    .invoke(invocation)
                    .await
                    .expect_err("identity is required before provider IO"),
            );
            pool_counts.push(manager.pool_count().await);
        }

        // Assert
        assert!(errors.iter().all(|error| error.code == DATA_UNSUPPORTED));
        assert_eq!(calls.load(Ordering::Acquire), 0);
        assert!(pool_counts.into_iter().all(|count| count == 0));
    }

    struct SentinelCapability;

    #[async_trait]
    impl CapabilityInvoker for SentinelCapability {
        async fn invoke(&self, _: &str, _: Value) -> Result<Value, OperatorError> {
            Err(OperatorError::capability_provider_failed(
                "SENTINEL_SQL_PROVIDER_RESPONSE",
            ))
        }
    }

    #[tokio::test]
    async fn forwarded_provider_diagnostics_redact_display_debug_and_log_output() {
        // Arrange
        let registration = registration_with_manager(KIND, QUERY_CAPABILITY, SqlPoolManager::new());
        let invocation = Invocation {
            invocation_id: "sql-redaction-invocation".into(),
            idempotency_key: "sql-redaction-effect".into(),
            input: json!({"connectionProfile": "database:orders", "driverProfile": "postgres", "statement": "select 7"}),
            services: ConnectorServices {
                capabilities: Arc::new(SentinelCapability),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let error = registration
            .handler
            .invoke(invocation)
            .await
            .expect_err("sentinel provider failure");
        let display = error.to_string();
        let debug = format!("{error:?}");
        let captured_log = format!("SQL provider failed: {error:?}");
        let probe = RedactionProbe::new("SENTINEL_SQL_PROVIDER_RESPONSE");

        // Assert
        assert_eq!(error.code, DataErrorClass::Transient.code());
        assert!(!probe.detects_leak(&display));
        assert!(!probe.detects_leak(&debug));
        assert!(!probe.detects_leak(&captured_log));
    }
}
