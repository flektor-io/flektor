use serde::{Deserialize, Serialize};

use crate::domain::context::{InvocationTarget, ProductScope, Scope};
use crate::domain::error::{CoreError, ValidationIssue, ValidationReport};
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::definition::validate_version_tag;
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionError, DefinitionLifecycle, DefinitionTrustPolicy,
    DefinitionTrustRootPort, EventCatalog, ExecutionBinding, InvocationTrigger, MigrationMap,
    RemoteReference, WorkflowProgram,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRegistration {
    pub scope: ProductScope,
    pub definition_id: String,
    pub version: Version,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_ref: Option<RemoteReference>,
    pub artifact: DefinitionArtifact,
    #[serde(default)]
    pub lifecycle: DefinitionLifecycle,
    pub program: WorkflowProgram,
    #[serde(default)]
    pub invocation_triggers: Vec<InvocationTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_map: Option<MigrationMap>,
}

impl WorkflowRegistration {
    /// Validates a registration and its relationship to the referenced program.
    ///
    /// This checks local scope, artifact integrity, provenance, graph identity,
    /// canonical bytes, event-catalog bindings, and trigger shape. It does not
    /// replace infrastructure policy or registry conflict checks.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError`] when the registration is malformed, the artifact
    /// does not match the program, or event bindings are inconsistent.
    ///
    /// # Panics
    ///
    /// This method does not panic for deserialized registration values.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate(&self.definition_id, "definition_id")?;
        if let Some(version_tag) = &self.version_tag {
            validate_version_tag(version_tag).map_err(|error| CoreError::PolicyRejected {
                reason: error.to_string(),
            })?;
        }
        if let Some(source_ref) = &self.source_ref {
            source_ref
                .validate()
                .map_err(|error| CoreError::PolicyRejected {
                    reason: error.to_string(),
                })?;
            let sanitized = source_ref
                .sanitized()
                .map_err(|error| CoreError::PolicyRejected {
                    reason: error.to_string(),
                })?;
            if &sanitized != source_ref {
                return Err(CoreError::PolicyRejected {
                    reason: "remote source reference must be sanitized before registration".into(),
                });
            }
            if self.artifact.provenance.source != "remote"
                || self.artifact.provenance.source_ref.as_deref()
                    != Some(source_ref.source_ref.as_str())
                || self.artifact.provenance.immutable_reference.is_none()
                || self.artifact.provenance.resolved_revision.is_none()
            {
                return Err(CoreError::PolicyRejected {
                    reason: "remote registration requires resolved provenance".into(),
                });
            }
        }
        self.artifact
            .validate()
            .map_err(|error| CoreError::PolicyRejected {
                reason: error.to_string(),
            })?;
        match &self.program {
            WorkflowProgram::Graph { document } => {
                if document.workflow.id != self.definition_id {
                    return Err(CoreError::InvalidCommand {
                        reason: "graph registration id does not match document".into(),
                    });
                }
                document
                    .guard_canonical_shape()
                    .map_err(|reason| CoreError::InvalidCommand { reason })?;
                if let Some(migration_map) = &self.migration_map {
                    migration_map
                        .validate_destination(document)
                        .map_err(|error| CoreError::InvalidCommand {
                            reason: error.to_string(),
                        })?;
                }
                let expected = DefinitionArtifact::from_workflow_document(
                    document,
                    self.artifact.provenance.clone(),
                );
                if expected.digest != self.artifact.digest
                    || expected.canonical_bytes != self.artifact.canonical_bytes
                {
                    return Err(CoreError::PolicyRejected {
                        reason: "graph program does not match definition artifact".into(),
                    });
                }
                if let Some(snapshot) = &document.event_catalog {
                    snapshot.validate().map_err(|error| {
                        CoreError::Validation(Box::new(ValidationReport::new(vec![
                            ValidationIssue::error(
                                "event_catalog",
                                error.code(),
                                error.to_string(),
                            ),
                        ])))
                    })?;
                    let issues = snapshot.catalog.validate_document_bindings(document);
                    if !issues.is_empty() {
                        return Err(CoreError::Validation(Box::new(ValidationReport::new(
                            issues,
                        ))));
                    }
                } else {
                    let missing = EventCatalog::document_event_bindings(document)
                        .into_iter()
                        .filter(|(_, name)| {
                            !name.starts_with("node.") && !name.starts_with("__flektor_")
                        })
                        .map(|(path, name)| {
                            ValidationIssue::error(
                                path,
                                "missing_event_catalog",
                                format!("event {name:?} requires a registered event catalog"),
                            )
                        })
                        .collect::<Vec<_>>();
                    if !missing.is_empty() {
                        return Err(CoreError::Validation(Box::new(ValidationReport::new(
                            missing,
                        ))));
                    }
                }
            }
            WorkflowProgram::Extension { owner_key } => {
                if self.migration_map.is_some() {
                    return Err(CoreError::InvalidCommand {
                        reason: "migration maps are supported only for Graph workflows".into(),
                    });
                }
                if owner_key == "graph"
                    || owner_key.is_empty()
                    || owner_key.len() > 128
                    || owner_key.trim() != owner_key
                    || !owner_key.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-._".contains(&byte)
                    })
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "extension workflow owner key is invalid".into(),
                    });
                }
            }
        }
        for trigger in &self.invocation_triggers {
            trigger.validate_domain()?;
        }
        Ok(())
    }

    pub async fn promote(
        &mut self,
        policy: DefinitionTrustPolicy,
        roots: Option<&dyn DefinitionTrustRootPort>,
    ) -> Result<(), DefinitionError> {
        self.lifecycle = self
            .artifact
            .verify_trust(&self.scope, policy, roots)
            .await?;
        Ok(())
    }

    pub fn binding(&self) -> Result<ExecutionBinding, DefinitionError> {
        let binding = ExecutionBinding::new(
            self.scope.clone(),
            self.definition_id.clone(),
            self.version,
            self.artifact.digest.clone(),
        )?;
        match &self.version_tag {
            Some(tag) => binding.with_version_tag(tag.clone()),
            None => Ok(binding),
        }
    }

    pub fn target(
        &self,
        key: impl Into<String>,
        operation: impl Into<String>,
    ) -> Result<InvocationTarget, DefinitionError> {
        let target_scope = Scope::new(self.scope.environment.clone())
            .map_err(|error| DefinitionError::InvalidScope(error.to_string()))?;
        self.binding()?;
        Ok(InvocationTarget::WorkflowInstance {
            namespace: self.scope.canonical_key(),
            workflow_id: self.definition_id.clone(),
            version: self.version,
            key: key.into(),
            operation: operation.into(),
            scope: Some(target_scope),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{
        CoreError, DefinitionError, DefinitionLifecycle, DefinitionTrustPolicy, InvocationTarget,
        InvocationTrigger, ProductScope, Scope, Version, WorkflowProgram, WorkflowRegistration,
    };
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, TriggerSource, ValueExpression, WorkflowDocument,
    };
    #[cfg(feature = "remote-url")]
    use crate::domain::workflow::{RemoteReference, RemoteReferenceType};
    use serde_json::json;

    fn document() -> WorkflowDocument {
        WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping"}]
        }))
    }

    fn graph_registration() -> WorkflowRegistration {
        let document = document();
        WorkflowRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "orders".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: DefinitionLifecycle::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map: None,
        }
    }

    #[test]
    fn a_matching_graph_registration_validates() {
        // Arrange
        let registration = graph_registration();

        // Act
        let result = registration.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[cfg(feature = "remote-url")]
    #[test]
    fn a_remote_registration_requires_resolved_provenance() {
        let mut registration = graph_registration();
        registration.source_ref = Some(RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/workflow".into(),
            parameters: Default::default(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        });

        let result = registration.validate();

        assert!(matches!(
            result,
            Err(CoreError::PolicyRejected { reason: message })
                if message == "remote registration requires resolved provenance"
        ));
    }

    #[test]
    fn a_blank_definition_id_is_rejected() {
        // Arrange
        let registration = WorkflowRegistration {
            definition_id: "  ".into(),
            ..graph_registration()
        };

        // Act
        let result = registration.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn a_graph_whose_document_id_differs_from_the_definition_id_is_rejected() {
        // Arrange
        let registration = WorkflowRegistration {
            definition_id: "other".into(),
            ..graph_registration()
        };

        // Act
        let result = registration.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn a_graph_whose_artifact_does_not_match_the_document_is_rejected() {
        // Arrange
        let mut registration = graph_registration();
        let other = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "mapping"},
                {"id": "second", "operation": "mapping"}
            ]
        }));
        registration.program = WorkflowProgram::Graph { document: other };

        // Act
        let result = registration.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::PolicyRejected { .. })));
    }

    #[test]
    fn an_invalid_artifact_is_reported_as_a_policy_rejection() {
        // Arrange
        let mut registration = graph_registration();
        registration.artifact.canonical_bytes = Vec::new();

        // Act
        let result = registration.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::PolicyRejected { .. })));
    }

    #[test]
    fn an_invalid_scope_is_rejected() {
        // Arrange
        let registration = WorkflowRegistration {
            scope: ProductScope {
                organization_id: "  ".into(),
                project_id: "project".into(),
                environment: "prod".into(),
            },
            ..graph_registration()
        };

        // Act
        let result = registration.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn the_binding_carries_the_scope_identity_and_digest() {
        // Arrange
        let registration = graph_registration();

        // Act
        let binding = registration.binding().expect("binding");

        // Assert
        assert_eq!(binding.definition_id, "orders");
        assert_eq!(binding.digest, registration.artifact.digest);
        assert_eq!(binding.registry_key(), "org/project/prod/orders@1.0.0");
    }

    #[test]
    fn the_target_addresses_a_keyed_workflow_instance_in_the_scope_namespace() {
        // Arrange
        let registration = graph_registration();

        // Act
        let target = registration.target("cart-1", "status").expect("target");

        // Assert
        assert!(matches!(
            &target,
            InvocationTarget::WorkflowInstance { namespace, key, operation, .. }
                if namespace == "org/project/prod" && key == "cart-1" && operation == "status"
        ));
        assert_eq!(target.scope().map(Scope::as_str), Some("prod"));
    }

    #[test]
    fn the_target_reports_an_invalid_scope_environment() {
        // Arrange
        let registration = WorkflowRegistration {
            scope: ProductScope {
                organization_id: "org".into(),
                project_id: "project".into(),
                environment: "  ".into(),
            },
            ..graph_registration()
        };

        // Act
        let result = registration.target("cart-1", "status");

        // Assert
        assert!(matches!(result, Err(DefinitionError::InvalidScope(_))));
    }

    #[tokio::test]
    async fn promote_records_the_verified_lifecycle() {
        // Arrange
        let mut registration = graph_registration();

        // Act
        let result = registration
            .promote(DefinitionTrustPolicy::Optional, None)
            .await;

        // Assert
        assert!(result.is_ok());
        assert_eq!(registration.lifecycle, DefinitionLifecycle::Validated);
    }

    #[tokio::test]
    async fn promote_reports_a_missing_signature_when_trust_is_required() {
        // Arrange
        let mut registration = graph_registration();

        // Act
        let result = registration
            .promote(DefinitionTrustPolicy::Required, None)
            .await;

        // Assert
        assert_eq!(result, Err(DefinitionError::SignatureRequired));
    }

    #[test]
    fn a_registration_round_trips_through_camel_case_json() {
        // Arrange
        let registration = graph_registration();

        // Act
        let encoded = serde_json::to_value(&registration).expect("serialize");
        let decoded: WorkflowRegistration =
            serde_json::from_value(encoded.clone()).expect("deserialize");

        // Assert
        assert_eq!(encoded["definitionId"], json!("orders"));
        assert_eq!(decoded, registration);
    }

    #[test]
    fn an_invalid_invocation_trigger_is_rejected() {
        // Arrange
        let mut registration = graph_registration();
        registration.invocation_triggers.push(InvocationTrigger {
            id: "  ".into(),
            source: TriggerSource::Schedule {
                schedule_id: "nightly".into(),
            },
            target: InvocationTarget::default(),
            key: None,
            input: ValueExpression::Literal(json!({})),
            idempotency: ValueExpression::Literal(json!("k")),
            cancel_on: None,
            cancel_previous: None,
            flow_control: None,
            batch: None,
        });

        // Act
        let result = registration.validate();

        // Assert
        assert!(result.is_err());
    }
}
