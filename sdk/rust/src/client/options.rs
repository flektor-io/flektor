use serde_json::Value;
use uuid::Uuid;

use crate::WorkflowRef;
use flektor_contracts::domain::state::FeatureDecisionSnapshot;

use super::{FlektorError, RuntimeProfileSelector, Scope, StartRequest, WorkflowRegistration};

/// Selects a registered workflow or an identifier resolved in the session scope.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
/// Workflow selection accepted by the client start APIs.
pub enum WorkflowTarget {
    /// Selects a registered workflow by namespace, environment, and version selector.
    Registered(WorkflowRef),
    /// Selects a workflow using its identifier in the session scope.
    Id(String),
}

impl WorkflowTarget {
    pub(super) fn resolve(
        self,
        default_scope: &Scope,
        requested_scope: Option<&Scope>,
    ) -> Result<(String, Option<WorkflowRef>, Scope), FlektorError> {
        match self {
            Self::Registered(reference) => {
                reference
                    .validate()
                    .map_err(|error| FlektorError::InvalidWorkflowDefinition(error.into()))?;
                let reference_scope = Scope::new(
                    &default_scope.organization,
                    &reference.namespace,
                    &reference.environment,
                );
                if requested_scope.is_some_and(|scope| scope != &reference_scope) {
                    return Err(FlektorError::InvalidWorkflowDefinition(
                        "workflow reference scope does not match start options scope".into(),
                    ));
                }
                Ok((
                    reference.workflow_id.clone(),
                    Some(reference),
                    reference_scope,
                ))
            }
            Self::Id(workflow_id) => {
                if workflow_id.trim().is_empty() || workflow_id.trim() != workflow_id {
                    return Err(FlektorError::InvalidWorkflowDefinition(
                        "workflow id must be non-empty and trimmed".into(),
                    ));
                }
                Ok((
                    workflow_id,
                    None,
                    requested_scope
                        .cloned()
                        .unwrap_or_else(|| default_scope.clone()),
                ))
            }
        }
    }
}

impl From<WorkflowRef> for WorkflowTarget {
    fn from(reference: WorkflowRef) -> Self {
        Self::Registered(reference)
    }
}

impl From<&WorkflowRef> for WorkflowTarget {
    fn from(reference: &WorkflowRef) -> Self {
        Self::Registered(reference.clone())
    }
}

impl From<WorkflowRegistration> for WorkflowTarget {
    fn from(registration: WorkflowRegistration) -> Self {
        Self::Registered(registration.reference)
    }
}

impl From<&WorkflowRegistration> for WorkflowTarget {
    fn from(registration: &WorkflowRegistration) -> Self {
        Self::Registered(registration.reference.clone())
    }
}

impl From<String> for WorkflowTarget {
    fn from(workflow_id: String) -> Self {
        Self::Id(workflow_id)
    }
}

impl From<&str> for WorkflowTarget {
    fn from(workflow_id: &str) -> Self {
        Self::Id(workflow_id.to_owned())
    }
}

/// Controls execution scope, runtime selection, replay inputs, identifiers, and result capture.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
/// Options that control execution scope, identity, and result capture for a start request.
pub struct StartOptions {
    /// Scope that overrides the client's default scope.
    pub scope: Option<Scope>,
    /// Runtime profile selected for this execution.
    pub profile: Option<RuntimeProfileSelector>,
    /// Immutable feature decision snapshot pinned to this execution.
    pub feature_decision_snapshot: Option<FeatureDecisionSnapshot>,
    /// Caller-provided idempotency key for deduplicating start requests.
    pub idempotency_key: Option<String>,
    /// Caller-provided identifier for correlating the request.
    pub request_id: Option<String>,
    /// Caller-provided execution identifier.
    pub execution_id: Option<String>,
    /// Caller-provided initial run identifier.
    pub run_id: Option<String>,
    /// Includes node outputs in captured execution results.
    pub include_node_outputs: bool,
    /// A workflow timeout override that can only shorten `workflow.timeoutMs`.
    pub timeout_ms: Option<u64>,
}

impl StartOptions {
    pub(super) fn into_request(self, workflow: String, input: Value, scope: Scope) -> StartRequest {
        let request_id = self
            .request_id
            .unwrap_or_else(|| format!("flektor-rust-sdk-start-{}", Uuid::new_v4()));
        let idempotency_key = self
            .idempotency_key
            .unwrap_or_else(|| format!("flektor-rust-sdk-start-{}", Uuid::new_v4()));
        let execution_id = self
            .execution_id
            .unwrap_or_else(|| format!("flektor-{}", Uuid::new_v4()));
        let run_id = self.run_id.unwrap_or_else(|| "run-0".to_owned());
        StartRequest {
            workflow,
            input,
            scope,
            request_id,
            idempotency_key,
            execution_id,
            run_id,
            profile: self.profile,
            feature_decision_snapshot: self.feature_decision_snapshot,
            timeout_ms: self.timeout_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::WorkflowRef;
    use crate::client::{FlektorError, Scope, StartOptions, WorkflowRegistration, WorkflowTarget};

    #[test]
    fn workflow_target_uses_reference_scope_and_rejects_conflicts() {
        // Arrange
        let reference = WorkflowRef::in_scope("commerce", "production", "orders", "2.0.0");
        let target = WorkflowTarget::from(reference.clone());
        assert_eq!(WorkflowTarget::from(&reference), target);
        let default_scope = Scope::new("test-org", "test-project", "test");

        // Act
        let resolved = target.resolve(&default_scope, None);
        let conflicting = WorkflowTarget::from(reference).resolve(
            &default_scope,
            Some(&Scope::new("test-org", "commerce", "staging")),
        );

        // Assert
        let (workflow_id, resolved_reference, scope) = resolved.expect("valid reference");
        assert_eq!(workflow_id, "orders");
        assert_eq!(
            resolved_reference
                .expect("reference is preserved")
                .version
                .as_deref(),
            Some("2.0.0")
        );
        assert_eq!(scope, Scope::new("test-org", "commerce", "production"));
        assert!(matches!(
            conflicting,
            Err(FlektorError::InvalidWorkflowDefinition(_))
        ));
    }

    #[test]
    fn start_options_create_identifiers_once_for_the_request() {
        // Arrange
        let options = StartOptions::default();
        let scope = Scope::new("test-org", "billing", "staging");

        // Act
        let request = options.into_request("charge".into(), json!({"amount": 5}), scope);
        let retry = request.clone();

        // Assert
        assert!(!request.request_id.is_empty());
        assert!(!request.idempotency_key.is_empty());
        assert!(!request.execution_id.is_empty());
        assert_eq!(request.request_id, retry.request_id);
        assert_eq!(request.idempotency_key, retry.idempotency_key);
        assert_eq!(request.execution_id, retry.execution_id);
    }

    #[test]
    fn workflow_registration_target_uses_its_pinned_reference() {
        // Arrange
        let registration = WorkflowRegistration {
            workflow_id: "orders".into(),
            workflow_version: "3.0.0".into(),
            reference: WorkflowRef::in_scope("commerce", "prod", "orders", "3.0.0"),
            digest: "digest".into(),
            status: "registered".into(),
            duplicate: false,
            outcome: "Created".into(),
        };

        // Act
        let (workflow_id, reference, scope) = WorkflowTarget::from(&registration)
            .resolve(&Scope::new("test-org", "test-project", "test"), None)
            .expect("registration reference resolves");

        // Assert
        assert_eq!(workflow_id, "orders");
        assert_eq!(
            reference
                .expect("registration is pinned")
                .version
                .as_deref(),
            Some("3.0.0")
        );
        assert_eq!(scope, Scope::new("test-org", "commerce", "prod"));
    }
}
