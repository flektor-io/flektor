#[cfg(not(feature = "dataframe"))]
use std::future::pending;
use std::sync::Arc;

use async_trait::async_trait;
#[cfg(not(feature = "dataframe"))]
use flektor_plugin_sdk::CapabilityRequirement;
#[cfg(not(feature = "dataframe"))]
use flektor_plugin_sdk::DataProviderCall;
use flektor_plugin_sdk::{
    DataProviderLimits, Invocation, OperatorError, OperatorHandler, OperatorOutput,
    OperatorRegistration, StaticConnectorPackage,
};
use serde_json::Value;
#[cfg(not(feature = "dataframe"))]
use tokio::time::{Instant as TokioInstant, sleep_until};

#[cfg(feature = "dataframe")]
use super::polars_engine::PolarsEngine;
use crate::provider_dataframe::config::DataFrameConfig;
#[cfg(not(feature = "dataframe"))]
use crate::provider_dataframe::definition::CAPABILITY;
use crate::provider_dataframe::definition::{KIND, OWNER, descriptor, manifest, validator};

#[derive(Default)]
struct DataFrameHandler;

#[async_trait]
impl OperatorHandler for DataFrameHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let input = invocation
            .input
            .as_object()
            .ok_or_else(|| OperatorError::invalid("dataframe input must be an object"))?;
        let config: DataFrameConfig = serde_json::from_value(Value::Object(input.clone()))
            .map_err(|_error| {
                OperatorError::invalid(format!("{KIND} config: {error}", error = "<redacted>"))
            })?;
        config.validate()?;
        #[cfg(not(feature = "dataframe"))]
        let services = &invocation.services;
        #[cfg(not(feature = "dataframe"))]
        let deadline = async {
            if let Some(deadline) = services.deadline {
                sleep_until(TokioInstant::from_std(deadline)).await;
            } else {
                pending::<()>().await;
            }
        };
        #[cfg(feature = "dataframe")]
        let output = PolarsEngine::execute(&invocation, &config).await?;
        #[cfg(not(feature = "dataframe"))]
        let output = DataProviderCall::run(
            &services.cancellation,
            deadline,
            services.capabilities.invoke_required(
                &CapabilityRequirement::standard(CAPABILITY)?,
                Value::Object(input.clone()),
            ),
        )
        .await?;
        #[cfg(not(feature = "dataframe"))]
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

pub struct DataFrameProvider;

impl DataFrameProvider {
    pub fn registration() -> OperatorRegistration {
        registration()
    }

    pub fn package() -> StaticConnectorPackage {
        package()
    }
}

fn registration() -> OperatorRegistration {
    OperatorRegistration::new(descriptor(), Arc::new(DataFrameHandler))
        .with_validator(Arc::new(validator))
}

fn package() -> StaticConnectorPackage {
    StaticConnectorPackage::from_registrations_with_manifest(
        manifest(),
        vec![registration()],
        Arc::new(validator),
    )
}

#[cfg(test)]
mod tests {

    #[cfg(not(feature = "dataframe"))]
    use std::future::pending;
    #[cfg(not(feature = "dataframe"))]
    use std::sync::Arc;
    #[cfg(not(feature = "dataframe"))]
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(not(feature = "dataframe"))]
    use crate::provider_dataframe::provider::DataFrameHandler;
    use crate::provider_dataframe::provider::{OWNER, package, validator};
    #[cfg(not(feature = "dataframe"))]
    use async_trait::async_trait;

    use flektor_plugin_sdk::ConnectorPackage;
    #[cfg(not(feature = "dataframe"))]
    use flektor_plugin_sdk::{
        CancellationContext, CapabilityInvoker, ConnectorErrorKind, ConnectorServices,
        DATA_CANCELLED, DataErrorClass, Invocation, OperatorError, OperatorHandler, RedactionProbe,
    };
    #[cfg(not(feature = "dataframe"))]
    use tokio::sync::Notify;

    use serde_json::json;

    #[cfg(not(feature = "dataframe"))]
    fn valid_capability_input() -> serde_json::Value {
        json!({
            "source": {
                "type":"inline",
                "format":"csv",
                "payload":{"kind":"inline", "value":"id,value\\n1,book\\n"},
                "csvOptions": {
                    "delimiter":",",
                    "quote":"\\\"",
                    "hasHeader":true,
                    "schema":[
                        {"name":"id", "dataType":"i64"},
                        {"name":"value", "dataType":"string"}
                    ],
                    "nullValues":[""],
                    "maxFieldBytes":64,
                    "maxRowBytes":128
                }
            },
            "output":{"format":"csv"},
            "transformations":[],
            "limits":{"maxRows":10},
            "onLimit":"error"
        })
    }

    #[test]
    fn provider_package_exposes_one_dataframe_operation() {
        let package = package();

        assert!(package.validate().is_ok());
        assert_eq!(package.operators().len(), 1);
        assert_eq!(package.manifest().package_id, OWNER);
    }

    #[test]
    fn provider_validator_rejects_an_untyped_source() {
        let result = validator(&serde_json::from_value(json!({"source":{}})).expect("object"));

        assert!(result.is_err());
    }

    #[cfg(not(feature = "dataframe"))]
    struct SentinelDataFrameCapability;

    #[cfg(not(feature = "dataframe"))]
    #[async_trait]
    impl CapabilityInvoker for SentinelDataFrameCapability {
        async fn invoke(
            &self,
            _capability: &str,
            _input: serde_json::Value,
        ) -> Result<serde_json::Value, OperatorError> {
            Err(OperatorError::new("DATAFRAME_BACKEND", "row-sentinel")
                .with_kind(ConnectorErrorKind::Transient))
        }
    }

    #[cfg(not(feature = "dataframe"))]
    #[tokio::test]
    async fn forwarded_dataframe_diagnostics_redact_row_sentinels() {
        // Arrange
        let invocation = Invocation {
            input: valid_capability_input(),
            services: ConnectorServices {
                capabilities: Arc::new(SentinelDataFrameCapability),
                ..Default::default()
            },
            ..Default::default()
        };
        let probe = RedactionProbe::new("row-sentinel");

        // Act
        let error = DataFrameHandler
            .invoke(invocation)
            .await
            .expect_err("backend failure");
        let diagnostics = format!("{error} {error:?} dataframe trace: {error:?}");

        // Assert
        assert_eq!(error.code, DataErrorClass::Transient.code());
        assert!(!probe.detects_leak(&diagnostics));
    }

    #[cfg(not(feature = "dataframe"))]
    struct PendingCapability {
        active: Arc<AtomicUsize>,
        started: Arc<Notify>,
    }

    #[cfg(not(feature = "dataframe"))]
    struct ActiveCall(Arc<AtomicUsize>);

    #[cfg(not(feature = "dataframe"))]
    impl Drop for ActiveCall {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::AcqRel);
        }
    }

    #[cfg(not(feature = "dataframe"))]
    #[async_trait]
    impl CapabilityInvoker for PendingCapability {
        async fn invoke(
            &self,
            _: &str,
            _: serde_json::Value,
        ) -> Result<serde_json::Value, OperatorError> {
            self.active.fetch_add(1, Ordering::AcqRel);
            let _active = ActiveCall(Arc::clone(&self.active));
            self.started.notify_one();
            pending::<Result<serde_json::Value, OperatorError>>().await
        }
    }

    #[cfg(not(feature = "dataframe"))]
    #[tokio::test]
    async fn dataframe_provider_drops_backend_call_on_cancellation() {
        // Arrange
        let active = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let capability = Arc::new(PendingCapability {
            active: Arc::clone(&active),
            started: Arc::clone(&started),
        });
        let cancellation = Arc::new(CancellationContext::default());
        let invocation = Invocation {
            input: valid_capability_input(),
            services: ConnectorServices {
                cancellation: Arc::clone(&cancellation),
                capabilities: capability,
                ..Default::default()
            },
            ..Default::default()
        };
        let started_wait = started.notified();
        let task = tokio::spawn(async move { DataFrameHandler.invoke(invocation).await });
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
    }
}
