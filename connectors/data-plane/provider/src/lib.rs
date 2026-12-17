#![allow(unexpected_cfgs)]

use tokio::time::Instant as TimeInstant;
use tokio::time::sleep_until as TimeSleepUntil;
extern crate self as provider_data_plane;

#[cfg(feature = "data-plane-postgres")]
pub mod postgres;
#[cfg(feature = "data-plane-postgres")]
pub mod quality;

use std::future::pending;
use std::sync::Arc;

use async_trait::async_trait;
use flektor_data_plane::{
    CDC_WINDOW_CAPABILITY, CDC_WINDOW_KIND, LOAD_CAPABILITY, LOAD_KIND, OWNER, QUALITY_CAPABILITY,
    QUALITY_KIND, descriptor, validate_input,
};
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, DataErrorClass,
    DataProviderCall, DataProviderLimits, Invocation, OperatorError, OperatorHandler,
    OperatorOutput, OperatorRegistration, StaticConnectorPackage, WriteIdentity,
};
use serde_json::Value;

struct CapabilityHandler {
    capability: &'static str,
    kind: &'static str,
}

#[async_trait]
impl OperatorHandler for CapabilityHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        validate_input(self.kind, &invocation.input)?;
        let identity = if self.kind == LOAD_KIND {
            Some(WriteIdentity::from_invocation(
                &invocation,
                "flektor.data_plane",
                self.capability,
            )?)
        } else {
            None
        };
        let mut request = invocation.input;
        if let Some(identity) = identity {
            let object = request
                .as_object_mut()
                .ok_or_else(|| DataErrorClass::Internal.into_operator_error())?;
            object.insert("invocationId".into(), Value::String(identity.invocation_id));
            object.insert("effectKey".into(), Value::String(identity.effect_key));
        }
        let services = &invocation.services;
        let deadline = async {
            if let Some(deadline) = services.deadline {
                TimeSleepUntil(TimeInstant::from_std(deadline)).await;
            } else {
                pending::<()>().await;
            }
        };
        let requirement = CapabilityRequirement::standard(self.capability)?;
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

fn registration(
    kind: &'static str,
    label: &'static str,
    description: &'static str,
    capability: &'static str,
) -> OperatorRegistration {
    OperatorRegistration::new(
        descriptor(kind, label, description, capability),
        Arc::new(CapabilityHandler { capability, kind }),
    )
    .with_validator(Arc::new(move |config| {
        validate_input(kind, &Value::Object(config.clone()))
            .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
    }))
}

pub struct DataPlaneProvider;

impl DataPlaneProvider {
    pub fn registration() -> Vec<OperatorRegistration> {
        vec![
            registration(
                QUALITY_KIND,
                "Data quality",
                "Evaluates bounded tabular quality and materializes an artifact through the host data-plane capability.",
                QUALITY_CAPABILITY,
            ),
            registration(
                LOAD_KIND,
                "Idempotent data load",
                "Commits a batch through the host ledger and optionally advances a CDC checkpoint.",
                LOAD_CAPABILITY,
            ),
            registration(
                CDC_WINDOW_KIND,
                "CDC window",
                "Reads a bounded fenced CDC window through the host data-plane capability.",
                CDC_WINDOW_CAPABILITY,
            ),
        ]
    }

    pub fn package() -> StaticConnectorPackage {
        let mut manifest =
            ConnectorPackageManifest::new(OWNER, "flektor.data_plane", env!("CARGO_PKG_VERSION"));
        manifest.capabilities.extend([
            QUALITY_CAPABILITY.into(),
            LOAD_CAPABILITY.into(),
            CDC_WINDOW_CAPABILITY.into(),
            "bounded".into(),
        ]);
        manifest.required_services.push("data_plane".into());
        manifest.permissions.extend([
            "data_plane.quality".into(),
            "data_plane.load".into(),
            "data_plane.cdc".into(),
        ]);
        StaticConnectorPackage::from_registrations_with_manifest(
            manifest,
            Self::registration(),
            Arc::new(|_| Ok(())),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::provider_data_plane::{DataPlaneProvider, LOAD_KIND};
    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CancellationContext, CapabilityInvoker, ConnectorErrorKind, ConnectorPackage,
        ConnectorServices, DATA_CANCELLED, DATA_UNSUPPORTED, DataErrorClass, Invocation,
        OperatorError, RedactionProbe,
    };
    use serde_json::{Value, json};
    use tokio::sync::Notify;

    #[test]
    fn package_preserves_all_data_plane_operations() {
        let package = DataPlaneProvider::package();

        assert!(package.validate().is_ok());
        assert_eq!(package.operators().len(), 3);
    }

    struct SentinelDataPlaneCapability;

    #[async_trait]
    impl CapabilityInvoker for SentinelDataPlaneCapability {
        async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
            Err(OperatorError::new("DATA_PLANE_BACKEND", "dsn-sentinel")
                .with_kind(ConnectorErrorKind::Transient))
        }
    }

    #[tokio::test]
    async fn forwarded_data_plane_diagnostics_redact_dsn_sentinels() {
        // Arrange
        let registration = DataPlaneProvider::registration()
            .into_iter()
            .next()
            .expect("quality registration");
        let invocation = Invocation {
            input: json!({"source":{"type":"artifact", "ref":"data-1"}, "schema":{"type":"object"}}),
            services: ConnectorServices {
                capabilities: Arc::new(SentinelDataPlaneCapability),
                ..Default::default()
            },
            ..Default::default()
        };
        let probe = RedactionProbe::new("dsn-sentinel");

        // Act
        let error = registration
            .handler
            .invoke(invocation)
            .await
            .expect_err("backend failure");
        let diagnostics = format!("{error} {error:?} data-plane metric: {error:?}");

        // Assert
        assert_eq!(error.code, DataErrorClass::Transient.code());
        assert!(!probe.detects_leak(&diagnostics));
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
    async fn data_plane_provider_drops_backend_call_on_cancellation() {
        // Arrange
        let active = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let capability = Arc::new(PendingCapability {
            active: Arc::clone(&active),
            started: Arc::clone(&started),
        });
        let cancellation = Arc::new(CancellationContext::default());
        let registration = DataPlaneProvider::registration()
            .into_iter()
            .next()
            .expect("quality registration");
        let invocation = Invocation {
            input: json!({"source":{"type":"artifact", "ref":"data-1"}, "schema":{"type":"object"}}),
            services: ConnectorServices {
                cancellation: Arc::clone(&cancellation),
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
    }

    struct CountingCapability(Arc<AtomicUsize>);

    #[async_trait]
    impl CapabilityInvoker for CountingCapability {
        async fn invoke(&self, _: &str, _: Value) -> Result<Value, OperatorError> {
            self.0.fetch_add(1, Ordering::AcqRel);
            Ok(json!({"status":"committed"}))
        }
    }

    #[tokio::test]
    async fn data_plane_load_without_identity_is_rejected_before_provider_io() {
        // Arrange
        let calls = Arc::new(AtomicUsize::new(0));
        let registration = DataPlaneProvider::registration()
            .into_iter()
            .find(|registration| registration.descriptor.kind == LOAD_KIND)
            .expect("load registration");
        let invocation = Invocation {
            input: json!({
                "batch":{"id":"batch-1"},
                "artifact":{"digest":"sha256:artifact"},
                "destination":{"profile":"warehouse", "table":"orders", "connectionString":"@secret.PG_URL"}
            }),
            services: ConnectorServices {
                capabilities: Arc::new(CountingCapability(Arc::clone(&calls))),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let error = registration
            .handler
            .invoke(invocation)
            .await
            .expect_err("identity is required before a load");

        // Assert
        assert_eq!(error.code, DATA_UNSUPPORTED);
        assert_eq!(calls.load(Ordering::Acquire), 0);
    }
}
