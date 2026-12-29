//! Declarative quality checks, idempotent loads, and bounded change-data-capture windows.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

extern crate self as data_plane;

use flektor_plugin_sdk::{
    CapabilityRequirement, EffectClass, EffectDeclaration, OperatorDescriptor, OperatorError,
    SecretHandle,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

pub const OWNER: &str = "flektor-data-plane";
pub const QUALITY_KIND: &str = "FLEKTOR.DATA_PLANE:QUALITY";
pub const LOAD_KIND: &str = "FLEKTOR.DATA_PLANE:LOAD";
pub const CDC_WINDOW_KIND: &str = "FLEKTOR.DATA_PLANE:CDC_WINDOW";

pub const QUALITY_CAPABILITY: &str = "flektor.data_plane.quality.v1";
pub const LOAD_CAPABILITY: &str = "flektor.data_plane.load.v1";
pub const CDC_WINDOW_CAPABILITY: &str = "flektor.data_plane.cdc_window.v1";

pub const MAX_INLINE_SOURCE_BYTES: usize = 4 * 1024 * 1024;

pub struct DataPlaneConnector;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QualityConfig {
    pub source: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine: Option<QuarantineConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuarantineConfig {
    pub profile: String,
    pub key: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoadConfig {
    pub batch: Value,
    pub artifact: Value,
    pub destination: DestinationConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<QualityLoadConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cdc: Option<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DestinationConfig {
    pub profile: String,
    pub table: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_string: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QualityLoadConfig {
    pub invalid_rows: Value,
    pub gate: QualityGateConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_artifact: Option<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QualityGateConfig {
    pub name: String,
    pub action: QualityAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_invalid_rows: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QualityAction {
    Fail,
    Warn,
    Quarantine,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CdcWindowConfig {
    pub subscription_id: String,
    pub pipeline_id: String,
    pub source_profile: String,
    pub shard: String,
    pub max_changes: u64,
    #[serde(default)]
    pub retention_policy: RetentionPolicy,
    #[serde(default)]
    pub empty_window: EmptyWindowPolicy,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EmptyWindowPolicy {
    #[default]
    Suspend,
    Complete,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionPolicy {
    #[default]
    Fail,
    ReseedFromSnapshot,
    SkipWithRecord,
}

impl QualityConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.source.is_null() {
            return Err(OperatorError::invalid("QUALITY source is required"));
        }
        if self.schema_ref.is_some() == self.schema.is_some() {
            return Err(OperatorError::invalid(
                "QUALITY requires exactly one of schemaRef or schema",
            ));
        }
        if let Some(quarantine) = &self.quarantine {
            validate_non_empty(&quarantine.profile, "QUALITY quarantine profile")?;
            validate_non_empty(&quarantine.key, "QUALITY quarantine key")?;
        }
        reject_oversized_inline(&self.source, "QUALITY source")
    }
}

impl LoadConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.batch.is_null() {
            return Err(OperatorError::invalid("LOAD batch is required"));
        }
        if self.artifact.is_null() {
            return Err(OperatorError::invalid("LOAD artifact is required"));
        }
        validate_non_empty(&self.destination.profile, "LOAD destination profile")?;
        validate_non_empty(&self.destination.table, "LOAD destination table")?;
        if let Some(connection_string) = &self.destination.connection_string {
            validate_secret_reference(connection_string)?;
        }
        if let Some(quality) = &self.quality {
            validate_non_empty(&quality.gate.name, "LOAD quality gate name")?;
            let invalid_rows = quality
                .invalid_rows
                .as_u64()
                .ok_or_else(|| OperatorError::invalid("LOAD invalidRows must be an integer"))?;
            if matches!(quality.gate.action, QualityAction::Quarantine)
                && quality
                    .gate
                    .max_invalid_rows
                    .is_some_and(|limit| invalid_rows > limit)
                && quality.dead_letter_artifact.is_none()
            {
                return Err(OperatorError::invalid(
                    "LOAD quarantine requires deadLetterArtifact",
                ));
            }
        }
        Ok(())
    }
}

impl CdcWindowConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        validate_non_empty(&self.subscription_id, "CDC_WINDOW subscriptionId")?;
        validate_non_empty(&self.pipeline_id, "CDC_WINDOW pipelineId")?;
        validate_non_empty(&self.source_profile, "CDC_WINDOW sourceProfile")?;
        validate_non_empty(&self.shard, "CDC_WINDOW shard")?;
        if self.max_changes == 0 {
            return Err(OperatorError::invalid(
                "CDC_WINDOW maxChanges must be positive",
            ));
        }
        Ok(())
    }
}

pub fn validate_input(kind: &str, input: &Value) -> Result<(), OperatorError> {
    let object = input
        .as_object()
        .ok_or_else(|| OperatorError::invalid(format!("{kind} input must be an object")))?;
    match kind {
        QUALITY_KIND => serde_json::from_value::<QualityConfig>(Value::Object(object.clone()))
            .map_err(|_error| {
                OperatorError::invalid(format!("{kind} config: {error}", error = "<redacted>"))
            })?
            .validate(),
        LOAD_KIND => serde_json::from_value::<LoadConfig>(Value::Object(object.clone()))
            .map_err(|_error| {
                OperatorError::invalid(format!("{kind} config: {error}", error = "<redacted>"))
            })?
            .validate(),
        CDC_WINDOW_KIND => serde_json::from_value::<CdcWindowConfig>(Value::Object(object.clone()))
            .map_err(|_error| {
                OperatorError::invalid(format!("{kind} config: {error}", error = "<redacted>"))
            })?
            .validate(),
        _ => Err(OperatorError::invalid("unknown data-plane operator")),
    }
}

fn validate_non_empty(value: &str, field: &str) -> Result<(), OperatorError> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(OperatorError::invalid(format!("{field} must not be empty")));
    }
    Ok(())
}

fn validate_secret_reference(value: &str) -> Result<(), OperatorError> {
    SecretHandle::parse(value)?;
    Ok(())
}

fn reject_oversized_inline(value: &Value, field: &str) -> Result<(), OperatorError> {
    let bytes = serde_json::to_vec(value).map_err(|error| {
        OperatorError::new("FLEKTOR.DATA_PLANE.INPUT_ENCODE_FAILED", error.to_string())
    })?;
    if bytes.len() > MAX_INLINE_SOURCE_BYTES {
        return Err(OperatorError::new(
            "FLEKTOR.DATA_PLANE.PAYLOAD_TOO_LARGE",
            format!("{field} exceeds the inline data-plane limit"),
        ));
    }
    Ok(())
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned data-plane capability."
)]
pub fn descriptor(
    kind: &str,
    label: &str,
    description: &str,
    capability: &str,
) -> OperatorDescriptor {
    let (config_schema, output_schema) = match kind {
        QUALITY_KIND => (
            json!({
                "type": "object",
                "required": ["source"],
                "properties": {
                    "source": {},
                    "schemaRef": {},
                    "schema": {"type": "object"},
                    "quarantine": {"type": "object"}
                }
            }),
            json!({"type": "object", "required": ["artifact", "invalidRows"]}),
        ),
        LOAD_KIND => (
            json!({
                "type": "object",
                "required": ["batch", "artifact", "destination"],
                "properties": {
                    "batch": {"type": "object"},
                    "artifact": {},
                    "destination": {"type": "object"},
                    "quality": {"type": "object"},
                    "cdc": {"type": ["object", "null"]}
                }
            }),
            json!({"type": "object", "required": ["batchKey", "status"]}),
        ),
        CDC_WINDOW_KIND => (
            json!({
                "type": "object",
                "required": ["subscriptionId", "pipelineId", "sourceProfile", "shard", "maxChanges"],
                "properties": {
                    "subscriptionId": {"type": "string"},
                    "pipelineId": {"type": "string"},
                    "sourceProfile": {"type": "string"},
                    "shard": {"type": "string"},
                    "maxChanges": {"type": "integer", "minimum": 1},
                    "retentionPolicy": {"enum": ["fail", "reseed_from_snapshot", "skip_with_record"]},
                    "emptyWindow": {"enum": ["suspend", "complete"]}
                }
            }),
            json!({"type": "object", "required": ["artifact", "batchKey", "batch", "cdc"]}),
        ),
        _ => unreachable!("descriptor kind is static"),
    };
    let effect = match kind {
        QUALITY_KIND => EffectDeclaration::fixed(EffectClass::AtLeastOnce),
        LOAD_KIND => EffectDeclaration {
            class: Some(EffectClass::IdempotentByKey),
            key_placement: Some("durable load ledger batch identity".into()),
            ..Default::default()
        },
        CDC_WINDOW_KIND => EffectDeclaration::fixed(EffectClass::Idempotent),
        _ => unreachable!("descriptor kind is static"),
    };
    OperatorDescriptor {
        kind: kind.into(),
        schema_version: 3,
        label: label.into(),
        description: description.into(),
        category: "data".into(),
        icon: "database".into(),
        config_schema: config_schema.as_object().cloned().unwrap_or_default(),
        output_schema: output_schema.as_object().cloned().unwrap_or_default(),
        graph_rules: json!({"terminal": false})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec![capability.into(), "bounded".into()],
        capability_requirements: vec![
            CapabilityRequirement::standard(capability).expect("versioned data-plane capability"),
        ],
        effect: Some(effect),
        required_ports: vec!["data_plane".into()],
        required_assets: Vec::new(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use flektor_plugin_sdk::DescriptorDigest;

    use super::{DestinationConfig, QualityLoadConfig};
    use crate::data_plane::{
        CDC_WINDOW_CAPABILITY, CDC_WINDOW_KIND, CdcWindowConfig, LOAD_CAPABILITY, LOAD_KIND,
        LoadConfig, QUALITY_CAPABILITY, QUALITY_KIND, QualityAction, QualityConfig,
        QualityGateConfig, descriptor,
    };
    use serde_json::json;

    #[test]
    fn quality_requires_exactly_one_schema_source() {
        let config = QualityConfig {
            source: json!({"rows": []}),
            schema_ref: None,
            schema: None,
            quarantine: None,
        };

        let result = config.validate();

        assert!(result.is_err());
    }

    #[test]
    fn effect_metadata_is_digest_bound_to_descriptor_schema_v2() {
        // Arrange
        let descriptors = [
            descriptor(
                QUALITY_KIND,
                "Quality",
                "Quality operation",
                QUALITY_CAPABILITY,
            ),
            descriptor(LOAD_KIND, "Load", "Load operation", LOAD_CAPABILITY),
            descriptor(
                CDC_WINDOW_KIND,
                "CDC window",
                "CDC window operation",
                CDC_WINDOW_CAPABILITY,
            ),
        ];
        let previous = descriptors
            .iter()
            .cloned()
            .map(|mut descriptor| {
                descriptor.effect = None;
                descriptor.effect_variants.clear();
                descriptor
            })
            .collect::<Vec<_>>();

        // Act
        let current_digest =
            DescriptorDigest::from_descriptors(&descriptors).expect("current descriptor digests");
        let previous_digest =
            DescriptorDigest::from_descriptors(&previous).expect("previous descriptor digests");

        // Assert
        assert!(
            descriptors
                .iter()
                .all(|descriptor| descriptor.schema_version == 3)
        );
        assert_ne!(current_digest, previous_digest);
    }

    #[test]
    fn load_requires_secret_reference_for_connection_string() {
        let config = LoadConfig {
            batch: json!({"id": "batch"}),
            artifact: json!({"digest": "sha256:artifact"}),
            destination: DestinationConfig {
                profile: "warehouse".into(),
                table: "orders".into(),
                connection_string: Some("postgres://inline".into()),
            },
            quality: None,
            cdc: None,
        };

        let result = config.validate();

        assert!(result.is_err());
    }

    #[test]
    fn cdc_window_rejects_zero_change_bound() {
        let config = CdcWindowConfig {
            subscription_id: "subscription".into(),
            pipeline_id: "pipeline".into(),
            source_profile: "source".into(),
            shard: "0".into(),
            max_changes: 0,
            retention_policy: Default::default(),
            empty_window: Default::default(),
        };

        let result = config.validate();

        assert!(result.is_err());
    }

    #[test]
    fn load_accepts_quarantine_with_dead_letter_artifact() {
        let config = LoadConfig {
            batch: json!({"id": "batch"}),
            artifact: json!({"digest": "sha256:artifact"}),
            destination: DestinationConfig {
                profile: "warehouse".into(),
                table: "orders".into(),
                connection_string: Some("@secret.PG_URL".into()),
            },
            quality: Some(QualityLoadConfig {
                invalid_rows: json!(2),
                gate: QualityGateConfig {
                    name: "quality".into(),
                    action: QualityAction::Quarantine,
                    max_invalid_rows: Some(1),
                },
                dead_letter_artifact: Some(json!({"digest": "sha256:dlq"})),
            }),
            cdc: None,
        };

        let result = config.validate();

        assert!(result.is_ok());
    }
}
