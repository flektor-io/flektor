//! Message publication and finite consumption windows with leased receipts.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
extern crate self as messaging;

use std::collections::{BTreeMap, BTreeSet};

use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorErrorKind, EffectClass, EffectDeclaration,
    IdempotencyDeclaration, IdempotencySupport, OperatorDescriptor, OperatorError, PayloadRef,
};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;

pub const PUBLISH_KIND: &str = "FLEKTOR.MESSAGING:PUBLISH";
pub const PUBLISH_BATCH_KIND: &str = "FLEKTOR.MESSAGING:PUBLISH_BATCH";
pub const CONSUME_WINDOW_KIND: &str = "FLEKTOR.MESSAGING:CONSUME_WINDOW";
pub const ACK_KIND: &str = "FLEKTOR.MESSAGING:ACK";
pub const OWNER: &str = "flektor-messaging";
pub const PUBLISH_CAPABILITY: &str = "flektor.messaging.publish.v1";
pub const PUBLISH_BATCH_CAPABILITY: &str = "flektor.messaging.publish_batch.v1";
pub const CONSUME_CAPABILITY: &str = "flektor.messaging.consume.v1";
pub const ACK_CAPABILITY: &str = "flektor.messaging.ack.v1";
const MAX_APPLICATION_HEADERS: usize = 16;
const MAX_APPLICATION_HEADER_NAME_BYTES: usize = 64;
const MAX_APPLICATION_HEADER_VALUE_BYTES: usize = 1024;
const MAX_APPLICATION_HEADER_BYTES: usize = 16 * 1024;
const MAX_BATCH_MESSAGES: usize = 100;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub struct PublishConfig {
    pub resource: String,
    pub destination: String,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    #[serde(deserialize_with = "deserialize_unique_headers")]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub partitioner: PublishPartitioner,
    #[serde(default)]
    pub partition: Option<i32>,
    pub payload: PayloadRef,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub struct PublishBatchConfig {
    pub resource: String,
    pub messages: Vec<PublishBatchMessage>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub struct PublishBatchMessage {
    pub destination: String,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default, deserialize_with = "deserialize_unique_headers")]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub partitioner: PublishPartitioner,
    #[serde(default)]
    pub partition: Option<i32>,
    pub payload: PayloadRef,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishPartitioner {
    #[default]
    KeyHash,
    RoundRobin,
    Explicit,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ConsumeWindowConfig {
    pub subscription: String,
    pub max_messages: usize,
    pub max_bytes: usize,
    pub max_wait_ms: u64,
    #[serde(default = "default_lease_ms")]
    pub lease_ms: u64,
    #[serde(default)]
    pub payload_mode: String,
    #[serde(default)]
    pub ack_mode: AckMode,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AckMode {
    #[default]
    Explicit,
    OnSuccess,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ConsumeReceipt {
    pub receipt_id: String,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub lease_expires_at: u64,
    pub delivery_id: String,
    pub attempt: u32,
    pub ack: AckStrength,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AckStrength {
    Strong,
    Weak,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ConsumedMessage {
    pub receipt: ConsumeReceipt,
    pub payload: PayloadRef,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AckConfig {
    pub receipts: Vec<ConsumeReceipt>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AckReport {
    pub acknowledged: usize,
    pub committed_offsets: Vec<CommittedOffset>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CommittedOffset {
    pub topic: String,
    pub partition: i32,
    pub next_offset: i64,
}

fn default_lease_ms() -> u64 {
    120_000
}

fn bounded_name(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.contains(['\0', '/', '\\'])
}

fn deserialize_unique_headers<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct HeaderMapVisitor;

    impl<'de> Visitor<'de> for HeaderMapVisitor {
        type Value = BTreeMap<String, String>;

        fn expecting(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
            formatter.write_str("a map with unique application header names")
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut names = BTreeSet::new();
            let mut headers = BTreeMap::new();
            while let Some((name, value)) = map.next_entry::<String, String>()? {
                if !names.insert(name.to_ascii_lowercase()) {
                    return Err(de::Error::custom("duplicate application header name"));
                }
                headers.insert(name, value);
            }
            Ok(headers)
        }
    }

    deserializer.deserialize_map(HeaderMapVisitor)
}

fn valid_application_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_APPLICATION_HEADER_NAME_BYTES
        && !name.to_ascii_lowercase().starts_with("flektor-")
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn validate_publish_fields(
    destination: &str,
    key: Option<&str>,
    headers: &BTreeMap<String, String>,
    partitioner: PublishPartitioner,
    partition: Option<i32>,
    payload: &PayloadRef,
) -> Result<(), OperatorError> {
    if !bounded_name(destination) || key.is_some_and(|value| value.len() > 1024) {
        return Err(OperatorError::invalid(
            "MESSAGING destination or key is invalid",
        ));
    }
    let mut names = BTreeSet::new();
    let header_bytes = headers.iter().try_fold(0_usize, |total, (name, value)| {
        if !valid_application_header_name(name)
            || value.len() > MAX_APPLICATION_HEADER_VALUE_BYTES
            || !names.insert(name.to_ascii_lowercase())
        {
            return None;
        }
        total.checked_add(name.len())?.checked_add(value.len())
    });
    if headers.len() > MAX_APPLICATION_HEADERS
        || header_bytes.is_none_or(|bytes| bytes > MAX_APPLICATION_HEADER_BYTES)
    {
        return Err(OperatorError::new(
            "FLEKTOR.MESSAGING.INVALID_HEADERS",
            "application headers are invalid or exceed their configured limits",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    if partition.is_some_and(|partition| partition < 0)
        || (partitioner == PublishPartitioner::Explicit) != partition.is_some()
    {
        return Err(OperatorError::invalid(
            "MESSAGING partition selection is invalid",
        ));
    }
    payload.validate()
}

impl PublishConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if !bounded_name(&self.resource) {
            return Err(OperatorError::invalid("MESSAGING resource is invalid"));
        }
        validate_publish_fields(
            &self.destination,
            self.key.as_deref(),
            &self.headers,
            self.partitioner,
            self.partition,
            &self.payload,
        )
    }
}

impl PublishBatchMessage {
    fn validate(&self) -> Result<(), OperatorError> {
        validate_publish_fields(
            &self.destination,
            self.key.as_deref(),
            &self.headers,
            self.partitioner,
            self.partition,
            &self.payload,
        )
    }
}

impl PublishBatchConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if !bounded_name(&self.resource)
            || self.messages.is_empty()
            || self.messages.len() > MAX_BATCH_MESSAGES
        {
            return Err(OperatorError::invalid(
                "MESSAGING batch count or resource is invalid",
            ));
        }
        let mut total_bytes = 0_usize;
        for message in &self.messages {
            message.validate()?;
            let message_bytes = match &message.payload {
                PayloadRef::Inline { value } => serde_json::to_vec(value)
                    .map_err(|_| OperatorError::invalid("MESSAGING batch payload is invalid"))?
                    .len(),
                PayloadRef::Artifact { size_bytes, .. } => usize::try_from(*size_bytes)
                    .map_err(|_| OperatorError::invalid("MESSAGING batch payload is too large"))?,
                _ => {
                    return Err(OperatorError::invalid(
                        "MESSAGING batch payload is not supported",
                    ));
                }
            };
            total_bytes = total_bytes
                .checked_add(message_bytes)
                .ok_or_else(|| OperatorError::invalid("MESSAGING batch payload is too large"))?;
            if total_bytes > MAX_BATCH_BYTES {
                return Err(OperatorError::invalid(
                    "MESSAGING batch payload is too large",
                ));
            }
        }
        Ok(())
    }
}

impl ConsumeWindowConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if !bounded_name(&self.subscription)
            || self.max_messages == 0
            || self.max_messages > 10_000
            || self.max_bytes == 0
            || self.max_bytes > 512 * 1024 * 1024
            || self.max_wait_ms == 0
            || self.max_wait_ms > 120_000
            || self.lease_ms == 0
            || self.lease_ms > 120_000
        {
            return Err(OperatorError::invalid(
                "MESSAGING consume window bounds are invalid",
            ));
        }
        if !matches!(self.payload_mode.as_str(), "" | "inline_or_artifact") {
            return Err(OperatorError::invalid("MESSAGING payloadMode is invalid"));
        }
        Ok(())
    }
}

impl AckConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.receipts.is_empty() || self.receipts.len() > 10_000 {
            return Err(OperatorError::invalid(
                "MESSAGING ACK receipt count is invalid",
            ));
        }
        if self.receipts.iter().any(|receipt| {
            receipt.receipt_id.trim().is_empty()
                || receipt.receipt_id.len() > 256
                || receipt.topic.trim().is_empty()
                || receipt.topic.len() > 249
                || receipt.partition < 0
                || receipt.offset < 0
                || receipt.lease_expires_at == 0
                || receipt.delivery_id.trim().is_empty()
                || receipt.delivery_id.len() > 512
                || receipt.attempt == 0
        }) {
            return Err(OperatorError::invalid("MESSAGING ACK receipt is invalid"));
        }
        Ok(())
    }
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned messaging capability."
)]
fn descriptor(kind: &str, capability: &str, config: &serde_json::Value) -> OperatorDescriptor {
    OperatorDescriptor {
        kind: kind.into(),
        schema_version: 2,
        label: kind.into(),
        description: "Bounded provider-neutral messaging operation.".into(),
        category: "optional".into(),
        icon: String::new(),
        config_schema: config.as_object().cloned().unwrap_or_default(),
        output_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"terminal":false})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec![capability.into()],
        required_ports: vec![],
        required_assets: vec![],
        capability_requirements: vec![
            CapabilityRequirement::standard(capability).expect("versioned messaging capability"),
        ],
        idempotency: IdempotencyDeclaration {
            support: IdempotencySupport::HostLedgered,
            forward_field: Some("effect_key".into()),
            retention_seconds: Some(604_800),
        },
        effect: Some(if matches!(kind, PUBLISH_KIND | PUBLISH_BATCH_KIND) {
            EffectDeclaration {
                class: Some(EffectClass::AtLeastOnce),
                key_placement: Some(
                    "Provider effect-key header or attribute and message key".into(),
                ),
                ..Default::default()
            }
        } else {
            EffectDeclaration::fixed(EffectClass::Idempotent)
        }),
        ..Default::default()
    }
}

pub fn publish_descriptor() -> OperatorDescriptor {
    descriptor(
        PUBLISH_KIND,
        PUBLISH_CAPABILITY,
        &json!({
            "type": "object",
            "required": ["resource", "destination", "payload"],
            "properties": {
                "resource": {"type": "string", "minLength": 1, "maxLength": 256},
                "destination": {"type": "string", "minLength": 1, "maxLength": 256},
                "key": {"type": ["string", "null"], "maxLength": 1024},
                "headers": {
                    "type": "object",
                    "maxProperties": MAX_APPLICATION_HEADERS,
                    "propertyNames": {"pattern": "^[!#$%&'*+-.^_`|~0-9A-Za-z]{1,64}$"},
                    "additionalProperties": {"type": "string", "maxLength": MAX_APPLICATION_HEADER_VALUE_BYTES}
                },
                "partitioner": {"type": "string", "enum": ["key_hash", "round_robin", "explicit"], "default": "key_hash"},
                "partition": {"type": "integer", "minimum": 0},
                "payload": {"type": "object"}
            },
            "additionalProperties": false
        }),
    )
}

pub fn publish_batch_descriptor() -> OperatorDescriptor {
    descriptor(
        PUBLISH_BATCH_KIND,
        PUBLISH_BATCH_CAPABILITY,
        &json!({
            "type": "object",
            "required": ["resource", "messages"],
            "properties": {
                "resource": {"type": "string", "minLength": 1, "maxLength": 256},
                "messages": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": MAX_BATCH_MESSAGES,
                    "items": {
                        "type": "object",
                        "required": ["destination", "payload"],
                        "properties": {
                            "destination": {"type": "string", "minLength": 1, "maxLength": 256},
                            "key": {"type": ["string", "null"], "maxLength": 1024},
                            "headers": {
                                "type": "object",
                                "maxProperties": MAX_APPLICATION_HEADERS,
                                "propertyNames": {"pattern": "^[!#$%&'*+-.^_`|~0-9A-Za-z]{1,64}$"},
                                "additionalProperties": {"type": "string", "maxLength": MAX_APPLICATION_HEADER_VALUE_BYTES}
                            },
                            "partitioner": {"type": "string", "enum": ["key_hash", "round_robin", "explicit"], "default": "key_hash"},
                            "partition": {"type": "integer", "minimum": 0},
                            "payload": {"type": "object"}
                        },
                        "additionalProperties": false
                    }
                }
            },
            "additionalProperties": false
        }),
    )
}

pub fn consume_descriptor() -> OperatorDescriptor {
    descriptor(
        CONSUME_WINDOW_KIND,
        CONSUME_CAPABILITY,
        &json!({
            "type": "object",
            "required": ["subscription", "maxMessages", "maxBytes", "maxWaitMs"],
            "properties": {
                "subscription": {"type": "string", "minLength": 1, "maxLength": 256},
                "maxMessages": {"type": "integer", "minimum": 1, "maximum": 10_000},
                "maxBytes": {"type": "integer", "minimum": 1, "maximum": 536_870_912},
                "maxWaitMs": {"type": "integer", "minimum": 1, "maximum": 120_000},
                "leaseMs": {"type": "integer", "minimum": 1, "maximum": 120_000, "default": 120_000},
                "payloadMode": {"type": "string", "enum": ["", "inline_or_artifact"], "default": ""},
                "ackMode": {"type": "string", "enum": ["explicit", "on_success"], "default": "explicit"}
            },
            "additionalProperties": false
        }),
    )
}

pub fn ack_descriptor() -> OperatorDescriptor {
    descriptor(
        ACK_KIND,
        ACK_CAPABILITY,
        &json!({
            "type": "object",
            "required": ["receipts"],
            "properties": {
                "receipts": {"type": "array", "minItems": 1, "maxItems": 10000}
            }
        }),
    )
}

pub struct MessagingConnector;

#[cfg(test)]
mod tests {
    use flektor_plugin_sdk::PayloadRef;

    use crate::messaging::{
        ACK_CAPABILITY, AckConfig, AckMode, AckStrength, ConsumeReceipt, ConsumeWindowConfig,
        PublishBatchConfig, PublishConfig, PublishPartitioner, ack_descriptor,
    };

    #[test]
    fn consume_window_rejects_zero_message_bound() {
        let config = ConsumeWindowConfig {
            subscription: "orders".into(),
            max_messages: 0,
            max_bytes: 1024,
            max_wait_ms: 1000,
            lease_ms: 1000,
            payload_mode: String::new(),
            ack_mode: AckMode::Explicit,
        };

        let result = config.validate();

        assert!(result.is_err());
    }

    #[test]
    fn publish_config_rejects_unknown_header() {
        let config = PublishConfig {
            resource: "resource:broker".into(),
            destination: "orders".into(),
            key: None,
            headers: [("flektor-custom".into(), "secret".into())]
                .into_iter()
                .collect(),
            partitioner: PublishPartitioner::KeyHash,
            partition: None,
            payload: PayloadRef::inline(serde_json::json!("payload")).expect("payload"),
        };

        let result = config.validate();

        assert!(result.is_err());
    }

    #[test]
    fn publish_config_accepts_bounded_application_headers_and_partition_modes() {
        let config: PublishConfig = serde_json::from_value(serde_json::json!({
            "resource": "orders",
            "destination": "orders.created",
            "headers": {"x-correlation-id": "trace-7", "type": "created"},
            "key": "order-7",
            "partitioner": "explicit",
            "partition": 2,
            "payload": {"kind": "inline", "value": {"orderId": 7}}
        }))
        .expect("bounded application header request");

        assert!(config.validate().is_ok());
        assert_eq!(config.partitioner, PublishPartitioner::Explicit);
    }

    #[test]
    fn batch_config_validates_per_message_headers_and_partitioning() {
        let config: PublishBatchConfig = serde_json::from_value(serde_json::json!({
            "resource": "orders",
            "messages": [{
                "destination": "orders.created",
                "key": "order-7",
                "headers": {"x-trace": "trace-7"},
                "partitioner": "explicit",
                "partition": 2,
                "payload": {"kind": "inline", "value": {"orderId": 7}}
            }]
        }))
        .expect("bounded messaging batch");

        assert!(config.validate().is_ok());
    }

    #[test]
    fn invalid_header_errors_do_not_echo_values() {
        let secret = "sensitive-header-value";
        let config: PublishConfig = serde_json::from_value(serde_json::json!({
            "resource": "orders",
            "destination": "orders.created",
            "headers": {"flektor-private": secret},
            "payload": {"kind": "inline", "value": {"orderId": 7}}
        }))
        .expect("header values remain opaque during parsing");

        let error = config.validate().expect_err("reserved prefix");

        assert!(!error.message.contains(secret));
    }

    #[test]
    fn publish_config_rejects_case_insensitive_duplicate_headers() {
        let parsed = serde_json::from_str::<PublishConfig>(
            r#"{"resource":"orders","destination":"orders.created","headers":{"X-Trace":"a","x-trace":"b"},"payload":{"kind":"inline","value":1}}"#,
        );

        assert!(parsed.is_err());
    }

    #[test]
    fn consume_window_defaults_ack_mode_to_explicit() {
        // Arrange
        let value = serde_json::json!({
            "subscription": "orders",
            "maxMessages": 10,
            "maxBytes": 1024,
            "maxWaitMs": 1000
        });

        // Act
        let config: ConsumeWindowConfig = serde_json::from_value(value).expect("default ACK mode");

        // Assert
        assert_eq!(config.ack_mode, AckMode::Explicit);
    }

    #[test]
    fn ack_config_requires_a_bounded_nonempty_receipt_batch() {
        // Arrange
        let empty = AckConfig {
            receipts: Vec::new(),
        };

        // Act
        let result = empty.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn ack_receipt_uses_a_stable_camel_case_wire_shape() {
        // Arrange
        let receipt = ConsumeReceipt {
            receipt_id: "process-1:receipt-7".into(),
            topic: "orders".into(),
            partition: 2,
            offset: 19,
            lease_expires_at: 1_760_000_000_000,
            delivery_id: "orders-worker:orders:2:19".into(),
            attempt: 3,
            ack: AckStrength::Strong,
        };

        // Act
        let serialized = serde_json::to_value(receipt).expect("receipt JSON");

        // Assert
        assert_eq!(
            serialized,
            serde_json::json!({
                "receiptId": "process-1:receipt-7",
                "topic": "orders",
                "partition": 2,
                "offset": 19,
                "leaseExpiresAt": 1_760_000_000_000_u64,
                "deliveryId": "orders-worker:orders:2:19",
                "attempt": 3,
                "ack": "strong"
            })
        );
    }

    #[test]
    fn ack_descriptor_requires_the_versioned_ack_capability() {
        // Arrange
        let descriptor = ack_descriptor();

        // Act
        let required = descriptor
            .capability_requirements
            .iter()
            .map(|requirement| requirement.name.as_str())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(required, [ACK_CAPABILITY]);
    }
}
