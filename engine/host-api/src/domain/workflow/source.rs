use crate::domain::context::ProductScope;
use crate::domain::error::CoreError;
use crate::domain::utils::Component;
use crate::domain::workflow::ValueExpression;

use serde::{Deserialize, Serialize};
use thiserror::Error;
/// Current schema version for serialized source-binding records.
pub const SOURCE_BINDING_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
/// Invalid or unsupported persisted source-binding data.
pub enum SourceBindingRecordError {
    /// The record uses a schema version not supported by this runtime.
    #[error("unsupported source binding schema {actual}")]
    UnsupportedSchema { actual: u32 },
    /// The enabled flag conflicts with the persisted binding status.
    #[error("source binding status does not match its enabled state")]
    StatusMismatch,
    /// The source binding itself violates a domain invariant.
    #[error(transparent)]
    BindingInvalid(#[from] CoreError),
}

impl From<SourceBindingRecordError> for CoreError {
    fn from(error: SourceBindingRecordError) -> Self {
        Self::InvalidCommand {
            reason: match error {
                SourceBindingRecordError::BindingInvalid(source) => source.to_string(),
                other => other.to_string(),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Stable identity and revision of a source binding.
pub struct SourceBindingRef {
    /// Product scope containing the binding.
    pub scope: ProductScope,
    /// Stable source-binding identifier.
    pub binding_id: String,
    /// Positive revision of the binding.
    pub revision: u64,
}

impl SourceBindingRef {
    /// Validates the product scope, identifier, and positive revision.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate(&self.binding_id, "binding_id")?;
        if self.revision == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "source binding revision must be positive".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
/// Destination selected by a registered workflow source binding.
pub enum SourceBindingTarget {
    /// Delivers events to a workflow event wait.
    EventWait {
        /// Name of the event accepted by the wait.
        #[serde(rename = "eventName")]
        event_name: String,
        /// Correlation expression used to select the event instance.
        #[serde(rename = "correlationKey")]
        correlation_key: String,
        /// Digest of the event catalog used to validate the binding.
        #[serde(rename = "catalogDigest")]
        catalog_digest: String,
    },
    /// Starts a workflow through one of its declared triggers.
    WorkflowTrigger {
        /// Identifier of the workflow trigger.
        #[serde(rename = "triggerId")]
        trigger_id: String,
    },
    /// Invokes a command on a keyed entity.
    EntityCommand {
        /// Organization that owns the entity.
        #[serde(rename = "organizationId")]
        organization_id: String,
        /// Project that owns the entity.
        #[serde(rename = "projectId")]
        project_id: String,
        /// Entity namespace.
        namespace: String,
        /// Environment containing the entity.
        environment: String,
        /// Service that owns the command handler.
        service: String,
        /// Entity command handler to invoke.
        handler: String,
        /// Expression that resolves the entity key from the source payload.
        key: ValueExpression,
    },
}

impl SourceBindingTarget {
    /// Validates identifiers and digests required by this destination.
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::EventWait {
                event_name,
                correlation_key,
                catalog_digest,
            } => {
                Component::validate(event_name, "event_name")?;
                Component::validate(correlation_key, "correlation_key")?;
                if !catalog_digest.starts_with("sha256:")
                    || catalog_digest.len() != "sha256:".len() + 64
                    || !catalog_digest["sha256:".len()..]
                        .chars()
                        .all(|character| character.is_ascii_hexdigit())
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "event wait catalog digest must be sha256:<64 hex chars>".into(),
                    });
                }
            }
            Self::WorkflowTrigger { trigger_id } => {
                Component::validate(trigger_id, "trigger_id")?;
            }
            Self::EntityCommand {
                organization_id,
                project_id,
                namespace,
                environment,
                service,
                handler,
                key: _,
            } => {
                Component::validate(organization_id, "organization_id")?;
                Component::validate(project_id, "project_id")?;
                Component::validate(namespace, "namespace")?;
                Component::validate(environment, "environment")?;
                Component::validate(service, "service")?;
                Component::validate(handler, "handler")?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Versioned mapping from a named source to a workflow or entity destination.
pub struct SourceBinding {
    /// Product scope containing the binding.
    pub scope: ProductScope,
    /// Stable identifier of the binding within its scope.
    pub binding_id: String,
    /// Kind of event or source connected to the binding.
    pub source_kind: String,
    /// Topic or source name that produces input for the binding.
    pub topic: String,
    /// Monotonically increasing revision of the binding.
    pub revision: u64,
    /// Workflow or entity destination for matching source input.
    pub target: SourceBindingTarget,
    /// Whether this binding currently accepts source input.
    pub enabled: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Lifecycle state persisted for a source binding.
pub enum SourceBindingStatus {
    /// The binding is enabled and accepts source input.
    Active,
    /// The binding is disabled but can be reactivated.
    Disabled,
    /// The binding has been permanently retired.
    Retired,
}

impl SourceBinding {
    /// Validates the scope, identity, source, revision, and destination.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate(&self.binding_id, "binding_id")?;
        Component::validate(&self.source_kind, "source_kind")?;
        Component::validate(&self.topic, "topic")?;
        if self.revision == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "source binding revision must be positive".into(),
            });
        }
        self.target.validate()
    }

    /// Returns the stable identifier and revision for this binding.
    pub fn reference(&self) -> SourceBindingRef {
        SourceBindingRef {
            scope: self.scope.clone(),
            binding_id: self.binding_id.clone(),
            revision: self.revision,
        }
    }

    /// Returns the scope and binding identifier used as its storage key.
    pub fn key(&self) -> (ProductScope, String) {
        (self.scope.clone(), self.binding_id.clone())
    }

    /// Returns whether another record represents the same binding revision.
    pub fn same_revision(&self, other: &Self) -> bool {
        self.key() == other.key() && self.revision == other.revision
    }

    /// Validates that a replacement keeps identity and advances its revision.
    pub fn can_replace(&self, previous: &Self) -> Result<(), CoreError> {
        self.validate()?;
        previous.validate()?;
        if self.key() != previous.key() {
            return Err(CoreError::InvalidCommand {
                reason: "source binding replacement must keep its identity".into(),
            });
        }
        if self.revision <= previous.revision {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Persisted source binding with an explicit lifecycle status.
pub struct SourceBindingRecord {
    /// Schema version used to encode this record.
    pub schema_version: u32,
    /// Source binding configuration and revision.
    pub binding: SourceBinding,
    status: SourceBindingStatus,
}

impl SourceBindingRecord {
    /// Creates a record whose initial status matches the binding's enabled flag.
    pub fn new(binding: SourceBinding) -> Self {
        let status = if binding.enabled {
            SourceBindingStatus::Active
        } else {
            SourceBindingStatus::Disabled
        };
        Self {
            schema_version: SOURCE_BINDING_SCHEMA_VERSION,
            binding,
            status,
        }
    }

    /// Returns the current lifecycle status.
    pub fn status(&self) -> SourceBindingStatus {
        self.status
    }

    /// Applies a status transition if the expected revision still matches.
    pub fn transition_status(
        &mut self,
        expected_revision: u64,
        status: SourceBindingStatus,
    ) -> Result<(), CoreError> {
        if self.binding.revision != expected_revision {
            return Err(CoreError::ExecutionConflict);
        }
        if self.status() == status {
            return Ok(());
        }
        self.binding.revision = expected_revision
            .checked_add(1)
            .ok_or(CoreError::ExecutionConflict)?;
        self.binding.enabled = status == SourceBindingStatus::Active;
        self.status = status;
        Ok(())
    }

    /// Validates the schema version, status consistency, and source binding.
    pub fn validate(&self) -> Result<(), SourceBindingRecordError> {
        if self.schema_version != SOURCE_BINDING_SCHEMA_VERSION {
            return Err(SourceBindingRecordError::UnsupportedSchema {
                actual: self.schema_version,
            });
        }
        if self.binding.enabled != (self.status == SourceBindingStatus::Active) {
            return Err(SourceBindingRecordError::StatusMismatch);
        }
        self.binding
            .validate()
            .map_err(SourceBindingRecordError::BindingInvalid)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::error::CoreError;
    use crate::domain::workflow::{
        SOURCE_BINDING_SCHEMA_VERSION, SourceBinding, SourceBindingRecord,
        SourceBindingRecordError, SourceBindingStatus, SourceBindingTarget,
    };

    fn binding(revision: u64) -> SourceBinding {
        SourceBinding {
            scope: ProductScope::default(),
            binding_id: "orders-source".into(),
            source_kind: "queue".into(),
            topic: "orders".into(),
            revision,
            target: SourceBindingTarget::EventWait {
                event_name: "order.created".into(),
                correlation_key: "order-1".into(),
                catalog_digest: format!("sha256:{}", "a".repeat(64)),
            },
            enabled: true,
        }
    }

    #[test]
    fn source_binding_record_round_trips_and_validates() {
        let record = SourceBindingRecord::new(binding(1));

        let encoded = serde_json::to_vec(&record).expect("record serialization");
        let decoded: SourceBindingRecord =
            serde_json::from_slice(&encoded).expect("record deserialization");

        assert_eq!(decoded, record);
        assert_eq!(record.schema_version, SOURCE_BINDING_SCHEMA_VERSION);
        assert!(record.validate().is_ok());
    }

    #[test]
    fn a_binding_replacement_requires_a_newer_revision() {
        let previous = binding(2);
        let replacement = binding(2);

        let result = replacement.can_replace(&previous);

        assert!(result.is_err());
    }

    #[test]
    fn invalid_bindings_are_rejected_before_registration() {
        let invalid = binding(0);

        let result = invalid.validate();

        assert!(result.is_err());
    }

    #[test]
    fn source_binding_record_requires_a_status() {
        // Arrange
        let active = SourceBindingRecord::new(binding(1));
        let mut value = serde_json::to_value(active).expect("record serialization");
        value
            .as_object_mut()
            .expect("record object")
            .remove("status");

        // Act
        let decoded = serde_json::from_value::<SourceBindingRecord>(value);

        // Assert
        assert!(decoded.is_err());
    }

    #[test]
    fn source_binding_record_validation_reports_a_typed_status_mismatch() {
        // Arrange
        let active = SourceBindingRecord::new(binding(1));
        let mut value = serde_json::to_value(active).expect("record serialization");
        value["binding"]["enabled"] = serde_json::Value::Bool(false);
        let record: SourceBindingRecord =
            serde_json::from_value(value).expect("record remains structurally valid");

        // Act
        let error = record.validate().expect_err("status must match enabled");

        // Assert
        assert!(matches!(error, SourceBindingRecordError::StatusMismatch));
        assert_eq!(
            error.to_string(),
            "source binding status does not match its enabled state"
        );
    }

    #[test]
    fn status_transitions_use_compare_and_swap_and_preserve_retirement() {
        // Arrange
        let initial_binding = binding(1);
        let initial_target = initial_binding.target.clone();
        let mut record = SourceBindingRecord::new(initial_binding);

        // Act
        record
            .transition_status(1, SourceBindingStatus::Retired)
            .expect("retire binding");

        // Assert
        assert_eq!(record.binding.revision, 2);
        assert!(!record.binding.enabled);
        assert_eq!(record.status(), SourceBindingStatus::Retired);
        assert_eq!(record.binding.target, initial_target);
        assert_eq!(
            record.transition_status(1, SourceBindingStatus::Active),
            Err(CoreError::ExecutionConflict)
        );
    }

    #[test]
    fn retired_status_round_trips() {
        // Arrange
        let mut record = SourceBindingRecord::new(binding(1));
        record
            .transition_status(1, SourceBindingStatus::Retired)
            .expect("retire binding");

        // Act
        let encoded = serde_json::to_vec(&record).expect("record serialization");
        let decoded: SourceBindingRecord =
            serde_json::from_slice(&encoded).expect("record deserialization");

        // Assert
        assert_eq!(decoded.status(), SourceBindingStatus::Retired);
        assert_eq!(decoded, record);
    }

    #[test]
    fn source_binding_fixture_round_trips_without_wire_drift() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../contracts/1.0.0/fixtures/source-binding.json"
        ))
        .expect("source binding fixture");
        let record: SourceBindingRecord =
            serde_json::from_value(fixture["record"].clone()).expect("record");

        assert!(record.validate().is_ok());
        assert_eq!(
            serde_json::to_value(record).expect("encoded record"),
            fixture["record"]
        );
    }
}
