#![allow(unexpected_cfgs)]

use std::future::Future as FutureFuture;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep_until as TimeSleepUntil;
extern crate self as provider_messaging;

use std::future::pending;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use flektor_messaging::{
    ACK_CAPABILITY, AckConfig, AckMode, CONSUME_CAPABILITY, ConsumeWindowConfig, OWNER,
    PUBLISH_BATCH_CAPABILITY, PUBLISH_BATCH_KIND, PUBLISH_CAPABILITY, PUBLISH_KIND,
    PublishBatchConfig, PublishConfig, ack_descriptor, consume_descriptor,
    publish_batch_descriptor, publish_descriptor,
};
use flektor_plugin_sdk::{
    CancellationContext, CapabilityRequirement, ConnectorError, ConnectorErrorKind,
    ConnectorPackageManifest, Invocation, OperatorError, OperatorHandler, OperatorOutput,
    OperatorRegistration, StaticConnectorPackage, effect_key,
};
use serde_json::{Value, json};

#[cfg(feature = "messaging-amqp")]
mod amqp;
#[cfg(any(
    feature = "messaging-amqp",
    feature = "messaging-kafka",
    feature = "messaging-sqs"
))]
mod broker;
#[cfg(any(
    feature = "messaging-amqp",
    feature = "messaging-kafka",
    feature = "messaging-sqs"
))]
mod claim_check;
#[cfg(feature = "messaging-kafka")]
mod kafka;
#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
mod payload;
#[cfg(feature = "messaging-sqs")]
mod sqs;
#[cfg(any(
    feature = "messaging-amqp",
    feature = "messaging-kafka",
    feature = "messaging-sqs"
))]
mod upload;

#[cfg(feature = "messaging-kafka")]
pub use kafka::{
    KafkaBinding, KafkaMessagingProvider, KafkaMessagingSettings, KafkaSecurity,
    KafkaSubscriptionBinding,
};

#[cfg(feature = "messaging-amqp")]
pub use amqp::{AmqpBinding, AmqpMessagingProvider, AmqpMessagingSettings};

#[cfg(feature = "messaging-sqs")]
pub use sqs::{SqsBinding, SqsMessagingProvider, SqsMessagingSettings};

async fn run_messaging_call<T, F>(
    cancellation: &CancellationContext,
    deadline: Option<Instant>,
    operation: F,
) -> Result<T, OperatorError>
where
    F: FutureFuture<Output = Result<T, OperatorError>>,
{
    let deadline_wait = async {
        if let Some(deadline) = deadline {
            TimeSleepUntil(TimeInstant::from_std(deadline)).await;
        } else {
            pending::<()>().await;
        }
    };
    tokio::select! {
        biased;
        result = operation => result,
        () = cancellation.cancelled() => Err(OperatorError::new(
            "MESSAGING_CANCELLED",
            "Messaging operation was cancelled",
        ).with_kind(ConnectorErrorKind::Cancelled)),
        () = deadline_wait => Err(OperatorError::new(
            "MESSAGING_TIMEOUT",
            "Messaging operation deadline elapsed",
        ).with_kind(ConnectorErrorKind::Timeout)),
    }
}

struct PublishHandler;

#[async_trait]
impl OperatorHandler for PublishHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        if let Err(error) = invocation.services.check_cancelled() {
            return Err(match error.kind {
                ConnectorErrorKind::Cancelled => OperatorError::new(
                    "MESSAGING_CANCELLED",
                    "Messaging publish was cancelled before send",
                )
                .with_kind(ConnectorErrorKind::Cancelled),
                _ => OperatorError::new(
                    "MESSAGING_TIMEOUT",
                    "Messaging publish deadline elapsed before send",
                )
                .with_kind(ConnectorErrorKind::Timeout),
            });
        }
        let config: PublishConfig =
            serde_json::from_value(invocation.input.clone()).map_err(|_error| {
                OperatorError::invalid(format!(
                    "MESSAGING publish input: {error}",
                    error = "<redacted>"
                ))
            })?;
        config.validate()?;
        let key = effect_key(
            "",
            "flektor.messaging",
            PUBLISH_KIND,
            &invocation.idempotency_key,
        );
        let requirement = CapabilityRequirement::standard(PUBLISH_CAPABILITY)?;
        let input = json!({
            "resource": config.resource,
            "destination": config.destination,
            "key": config.key,
            "headers": config.headers,
            "partitioner": config.partitioner,
            "partition": config.partition,
            "payload": config.payload,
            "effect_key": key.clone()
        });
        let capability_call = invocation
            .services
            .capabilities
            .invoke_required(&requirement, input);
        let value = match run_messaging_call(
            &invocation.services.cancellation,
            invocation.services.deadline,
            capability_call,
        )
        .await
        {
            Ok(value) => value,
            Err(error)
                if error.code == "MESSAGING_CANCELLED" || error.code == "MESSAGING_TIMEOUT" =>
            {
                let mut uncertain = OperatorError::new(
                    "MESSAGING_OUTCOME_UNCERTAIN",
                    "The broker may have accepted the message; reconcile by effect key before retrying",
                )
                .with_kind(ConnectorErrorKind::Conflict);
                uncertain.details.insert("effectKey".into(), json!(key));
                return Err(uncertain);
            }
            Err(error) => return Err(error),
        };
        Ok(OperatorOutput {
            output: value,
            ..Default::default()
        })
    }
}

struct PublishBatchHandler;

#[async_trait]
impl OperatorHandler for PublishBatchHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let config: PublishBatchConfig =
            serde_json::from_value(invocation.input.clone()).map_err(|_error| {
                OperatorError::invalid(format!(
                    "MESSAGING batch publish input: {error}",
                    error = "<redacted>"
                ))
            })?;
        config.validate()?;
        let effect_keys = config
            .messages
            .iter()
            .enumerate()
            .map(|(index, _)| {
                let identity = format!("batch:{index}:{}", invocation.idempotency_key);
                effect_key("", "flektor.messaging", PUBLISH_BATCH_KIND, &identity)
            })
            .collect::<Vec<_>>();
        let messages = config
            .messages
            .into_iter()
            .zip(effect_keys.iter())
            .map(|(message, effect_key)| {
                json!({
                    "destination": message.destination,
                    "key": message.key,
                    "headers": message.headers,
                    "partitioner": message.partitioner,
                    "partition": message.partition,
                    "payload": message.payload,
                    "effect_key": effect_key,
                })
            })
            .collect::<Vec<_>>();
        let requirement = CapabilityRequirement::standard(PUBLISH_BATCH_CAPABILITY)?;
        let capability_call = invocation.services.capabilities.invoke_required(
            &requirement,
            json!({"resource": config.resource, "messages": messages}),
        );
        let output = match run_messaging_call(
            &invocation.services.cancellation,
            invocation.services.deadline,
            capability_call,
        )
        .await
        {
            Ok(output) => output,
            Err(error)
                if error.code == "MESSAGING_CANCELLED" || error.code == "MESSAGING_TIMEOUT" =>
            {
                let mut uncertain = OperatorError::new(
                    "MESSAGING_OUTCOME_UNCERTAIN",
                    "the batch may contain accepted messages; reconcile by effect key before retrying",
                )
                .with_kind(ConnectorErrorKind::Conflict);
                uncertain
                    .details
                    .insert("effectKeys".into(), json!(effect_keys));
                return Err(uncertain);
            }
            Err(error) => return Err(error),
        };
        Ok(OperatorOutput {
            output,
            ..Default::default()
        })
    }
}

struct ConsumeHandler;

#[async_trait]
impl OperatorHandler for ConsumeHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let config: ConsumeWindowConfig = serde_json::from_value(invocation.input.clone())
            .map_err(|_error| {
                OperatorError::invalid(format!(
                    "MESSAGING consume input: {error}",
                    error = "<redacted>"
                ))
            })?;
        config.validate()?;
        if config.ack_mode == AckMode::OnSuccess
            && invocation
                .metadata
                .get("__flektor.host.executionAuthority")
                .and_then(Value::as_str)
                != Some("volatile")
        {
            return Err(OperatorError::new(
                "MESSAGING_ACK_MODE_REQUIRES_STATELESS",
                "weak messaging acknowledgement requires a stateless Host",
            )
            .with_kind(ConnectorErrorKind::Policy));
        }
        let requirement = CapabilityRequirement::standard(CONSUME_CAPABILITY)?;
        let capability_call = invocation.services.capabilities.invoke_required(
            &requirement,
            serde_json::to_value(config).map_err(|_error| {
                OperatorError::invalid(format!(
                    "MESSAGING consume serialization: {error}",
                    error = "<redacted>"
                ))
            })?,
        );
        let value = run_messaging_call(
            &invocation.services.cancellation,
            invocation.services.deadline,
            capability_call,
        )
        .await?;
        Ok(OperatorOutput {
            output: value,
            ..Default::default()
        })
    }
}

struct AckHandler;

#[async_trait]
impl OperatorHandler for AckHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let config: AckConfig =
            serde_json::from_value(invocation.input.clone()).map_err(|_error| {
                OperatorError::invalid(format!(
                    "MESSAGING ACK input: {error}",
                    error = "<redacted>"
                ))
            })?;
        config.validate()?;
        let requirement = CapabilityRequirement::standard(ACK_CAPABILITY)?;
        let capability_call = invocation.services.capabilities.invoke_required(
            &requirement,
            serde_json::to_value(config).map_err(|_error| {
                OperatorError::invalid(format!(
                    "MESSAGING ACK serialization: {error}",
                    error = "<redacted>"
                ))
            })?,
        );
        let value = run_messaging_call(
            &invocation.services.cancellation,
            invocation.services.deadline,
            capability_call,
        )
        .await?;
        Ok(OperatorOutput {
            output: value,
            ..Default::default()
        })
    }
}

fn validate_publish(input: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<PublishConfig>(Value::Object(input.clone()))
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        .and_then(|config| {
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        })
}

fn validate_publish_batch(input: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<PublishBatchConfig>(Value::Object(input.clone()))
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        .and_then(|config| {
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        })
}

fn validate_consume(input: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<ConsumeWindowConfig>(Value::Object(input.clone()))
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        .and_then(|config| {
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        })
}

fn validate_ack(input: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<AckConfig>(Value::Object(input.clone()))
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        .and_then(|config| {
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        })
}

pub struct MessagingProvider;

impl MessagingProvider {
    pub fn registration() -> Vec<OperatorRegistration> {
        let publish = OperatorRegistration::new(publish_descriptor(), Arc::new(PublishHandler))
            .with_validator(Arc::new(validate_publish));
        let publish_batch =
            OperatorRegistration::new(publish_batch_descriptor(), Arc::new(PublishBatchHandler))
                .with_validator(Arc::new(validate_publish_batch));
        let consume = OperatorRegistration::new(consume_descriptor(), Arc::new(ConsumeHandler))
            .with_validator(Arc::new(validate_consume));
        let ack = OperatorRegistration::new(ack_descriptor(), Arc::new(AckHandler))
            .with_validator(Arc::new(validate_ack));
        vec![publish, publish_batch, consume, ack]
    }

    pub fn package() -> StaticConnectorPackage {
        let mut manifest =
            ConnectorPackageManifest::new(OWNER, "flektor.messaging", env!("CARGO_PKG_VERSION"));
        manifest.capabilities.extend([
            PUBLISH_CAPABILITY.into(),
            PUBLISH_BATCH_CAPABILITY.into(),
            CONSUME_CAPABILITY.into(),
            ACK_CAPABILITY.into(),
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
    use std::collections::BTreeMap;
    use std::future::pending;
    use std::sync::Arc;

    use crate::provider_messaging::AckHandler;
    use crate::provider_messaging::ConsumeHandler;
    use crate::provider_messaging::MessagingProvider;
    use crate::provider_messaging::PublishBatchHandler;
    use crate::provider_messaging::PublishHandler;
    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CancellationContext, CapabilityInvoker, ConnectorPackage, ConnectorServices, Invocation,
        OperatorError, OperatorHandler,
    };
    use serde_json::{Value, json};
    use tokio::{spawn, sync::Notify};

    struct PendingCapability {
        started: Notify,
    }

    #[async_trait]
    impl CapabilityInvoker for PendingCapability {
        async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
            self.started.notify_one();
            pending::<Result<Value, OperatorError>>().await
        }
    }

    struct ImmediateCapability(Value);

    #[async_trait]
    impl CapabilityInvoker for ImmediateCapability {
        async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
            Ok(self.0.clone())
        }
    }

    struct EchoCapability;

    #[async_trait]
    impl CapabilityInvoker for EchoCapability {
        async fn invoke(&self, _capability: &str, input: Value) -> Result<Value, OperatorError> {
            Ok(input)
        }
    }

    struct FailedCapability(&'static str);

    #[async_trait]
    impl CapabilityInvoker for FailedCapability {
        async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
            Err(OperatorError::new(
                self.0,
                "provider rejected the operation",
            ))
        }
    }

    #[test]
    fn package_preserves_publish_and_consume_operations() {
        let package = MessagingProvider::package();

        assert!(package.validate().is_ok());
        assert_eq!(package.operators().len(), 4);
    }

    #[tokio::test]
    async fn publish_forwards_validated_input_and_returns_the_provider_receipt() {
        // Arrange
        let receipt = json!({
            "topic": "orders.created",
            "partition": 2,
            "offset": 19,
            "timestampMs": 1_760_000_000_000_i64,
            "effectKey": format!("fx:v1:{}", "a".repeat(52))
        });
        let invocation = Invocation {
            input: json!({
                "resource": "orders",
                "destination": "orders.created",
                "payload": {"kind": "inline", "value": {"orderId": 7}}
            }),
            services: ConnectorServices {
                capabilities: Arc::new(ImmediateCapability(receipt.clone())),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let output = PublishHandler
            .invoke(invocation)
            .await
            .expect("publish receipt");

        // Assert
        assert_eq!(output.output, receipt);
    }

    #[tokio::test]
    async fn batch_publish_forwards_ordered_messages_with_distinct_stable_effect_keys() {
        let invocation = Invocation {
            idempotency_key: "batch-run-7".into(),
            input: json!({
                "resource": "orders",
                "messages": [
                    {"destination": "orders.created", "payload": {"kind": "inline", "value": {"orderId": 7}}},
                    {"destination": "orders.created", "payload": {"kind": "inline", "value": {"orderId": 8}}}
                ]
            }),
            services: ConnectorServices {
                capabilities: Arc::new(EchoCapability),
                ..Default::default()
            },
            ..Default::default()
        };

        let output = PublishBatchHandler
            .invoke(invocation)
            .await
            .expect("batch publish capability handoff");
        let messages = output.output["messages"]
            .as_array()
            .expect("ordered batch messages");

        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0]["destination"], "orders.created");
        assert_eq!(messages[1]["destination"], "orders.created");
        assert_ne!(messages[0]["effect_key"], messages[1]["effect_key"]);
    }

    #[tokio::test]
    async fn consume_forwards_a_validated_finite_window() {
        // Arrange
        let window = json!({"messages": [], "nextCursor": null});
        let invocation = Invocation {
            input: json!({
                "subscription": "orders",
                "max_messages": 10,
                "max_bytes": 4096,
                "max_wait_ms": 1000,
                "lease_ms": 5000
            }),
            services: ConnectorServices {
                capabilities: Arc::new(ImmediateCapability(window.clone())),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let output = ConsumeHandler
            .invoke(invocation)
            .await
            .expect("consume window");

        // Assert
        assert_eq!(output.output, window);
    }

    #[tokio::test]
    async fn weak_ack_is_rejected_without_stateless_host_authority() {
        // Arrange
        let invocation = Invocation {
            input: json!({
                "subscription": "orders",
                "max_messages": 1,
                "max_bytes": 1024,
                "max_wait_ms": 100,
                "lease_ms": 5000,
                "ack_mode": "on_success"
            }),
            ..Default::default()
        };

        // Act
        let error = ConsumeHandler
            .invoke(invocation)
            .await
            .expect_err("weak ACK requires volatile Host authority");

        // Assert
        assert_eq!(error.code, "MESSAGING_ACK_MODE_REQUIRES_STATELESS");
    }

    #[tokio::test]
    async fn weak_ack_is_forwarded_with_stateless_host_authority() {
        // Arrange
        let window = json!({"messages": []});
        let invocation = Invocation {
            input: json!({
                "subscription": "orders",
                "max_messages": 1,
                "max_bytes": 1024,
                "max_wait_ms": 100,
                "lease_ms": 5000,
                "ack_mode": "on_success"
            }),
            metadata: BTreeMap::from([(
                "__flektor.host.executionAuthority".into(),
                Value::String("volatile".into()),
            )]),
            services: ConnectorServices {
                capabilities: Arc::new(ImmediateCapability(window.clone())),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let output = ConsumeHandler
            .invoke(invocation)
            .await
            .expect("weak ACK in stateless Host");

        // Assert
        assert_eq!(output.output, window);
    }

    #[tokio::test]
    async fn ack_invokes_the_provider_capability_for_valid_receipts() {
        // Arrange
        let report = json!({"acknowledged": 1, "committedOffsets": []});
        let invocation = Invocation {
            input: json!({
                "receipts": [{
                    "receiptId": "receipt-1",
                    "topic": "orders",
                    "partition": 0,
                    "offset": 3,
                    "leaseExpiresAt": 1_760_000_000_000_u64,
                    "deliveryId": "sub:orders:0:3",
                    "attempt": 1,
                    "ack": "strong"
                }]
            }),
            services: ConnectorServices {
                capabilities: Arc::new(ImmediateCapability(report.clone())),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let output = AckHandler.invoke(invocation).await.expect("ACK report");

        // Assert
        assert_eq!(output.output, report);
    }

    #[tokio::test]
    async fn ack_without_a_bound_capability_fails_instead_of_succeeding_as_a_noop() {
        // Arrange
        let invocation = Invocation {
            input: json!({
                "receipts": [{
                    "receiptId": "receipt-1",
                    "topic": "orders",
                    "partition": 0,
                    "offset": 3,
                    "leaseExpiresAt": 1_760_000_000_000_u64,
                    "deliveryId": "sub:orders:0:3",
                    "attempt": 1,
                    "ack": "strong"
                }]
            }),
            ..Default::default()
        };

        // Act
        let error = AckHandler
            .invoke(invocation)
            .await
            .expect_err("missing ACK provider must fail");

        // Assert
        assert_eq!(error.code, "FLEKTOR.CAPABILITY.MISSING");
    }

    #[tokio::test]
    async fn ack_preserves_the_provider_lease_error_code() {
        // Arrange
        let invocation = Invocation {
            input: json!({
                "receipts": [{
                    "receiptId": "receipt-1",
                    "topic": "orders",
                    "partition": 0,
                    "offset": 3,
                    "leaseExpiresAt": 1_760_000_000_000_u64,
                    "deliveryId": "sub:orders:0:3",
                    "attempt": 1,
                    "ack": "strong"
                }]
            }),
            services: ConnectorServices {
                capabilities: Arc::new(FailedCapability("MESSAGING_LEASE_EXPIRED")),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let error = AckHandler
            .invoke(invocation)
            .await
            .expect_err("expired lease");

        // Assert
        assert_eq!(error.code, "MESSAGING_LEASE_EXPIRED");
    }

    #[tokio::test]
    async fn publish_rejects_invalid_input_before_provider_handoff() {
        // Arrange
        let invocation = Invocation {
            input: json!({"resource": "orders"}),
            ..Default::default()
        };

        // Act
        let error = PublishHandler
            .invoke(invocation)
            .await
            .expect_err("invalid publish input");

        // Assert
        assert!(error.code.starts_with("FLEKTOR."));
    }

    #[tokio::test]
    async fn publish_cancellation_before_provider_handoff_has_a_distinct_code() {
        // Arrange
        let cancellation = Arc::new(CancellationContext::default());
        cancellation.cancel();
        let invocation = Invocation {
            input: json!({}),
            services: ConnectorServices {
                cancellation,
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let error = PublishHandler
            .invoke(invocation)
            .await
            .expect_err("cancelled invocation");

        // Assert
        assert_eq!(error.code, "MESSAGING_CANCELLED");
    }

    #[tokio::test]
    async fn publish_cancellation_after_provider_handoff_returns_an_uncertain_effect() {
        // Arrange
        let capability = Arc::new(PendingCapability {
            started: Notify::new(),
        });
        let cancellation = Arc::new(CancellationContext::default());
        let invocation = Invocation {
            idempotency_key: "publish-cancellation-effect".into(),
            input: json!({
                "resource": "orders",
                "destination": "orders.created",
                "payload": {"kind": "inline", "value": {"orderId": 7}}
            }),
            services: ConnectorServices {
                cancellation: Arc::clone(&cancellation),
                capabilities: capability.clone(),
                ..Default::default()
            },
            ..Default::default()
        };
        let publish = spawn(async move { PublishHandler.invoke(invocation).await });

        // Act
        capability.started.notified().await;
        cancellation.cancel();
        let error = publish
            .await
            .expect("publish task")
            .expect_err("cancelled after capability handoff");

        // Assert
        assert_eq!(error.code, "MESSAGING_OUTCOME_UNCERTAIN");
        assert!(error.details.contains_key("effectKey"));
    }

    #[tokio::test]
    async fn consume_cancellation_after_provider_handoff_returns_cancelled() {
        // Arrange
        let capability = Arc::new(PendingCapability {
            started: Notify::new(),
        });
        let cancellation = Arc::new(CancellationContext::default());
        let invocation = Invocation {
            input: json!({
                "subscription": "orders",
                "max_messages": 10,
                "max_bytes": 4096,
                "max_wait_ms": 1000,
                "lease_ms": 5000
            }),
            services: ConnectorServices {
                cancellation: Arc::clone(&cancellation),
                capabilities: capability.clone(),
                ..Default::default()
            },
            ..Default::default()
        };
        let consume = spawn(async move { ConsumeHandler.invoke(invocation).await });

        // Act
        capability.started.notified().await;
        cancellation.cancel();
        let error = consume
            .await
            .expect("consume task")
            .expect_err("cancelled after provider handoff");

        // Assert
        assert_eq!(error.code, "MESSAGING_CANCELLED");
    }
}
