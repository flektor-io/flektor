use crate::domain::error::{CoreError, ErrorCode, StructuredError, ValidationReport};
use crate::domain::utils::Version;
use async_trait::async_trait;
use serde_json::Value;

use crate::domain::context::{InvocationTarget, ProductScope};
use crate::domain::workflow::{
    RegistrationDecision, TagHistoryEntry, TagUpdate, VersionDisableUpdate, VersionSelector,
    WorkflowTagMutation, WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionsQuery,
};
use crate::domain::workflow::{WorkflowReceipt, WorkflowRegistration};

#[async_trait]
pub trait WorkflowRegistryPort: Send + Sync {
    async fn register(
        &self,
        registration: WorkflowRegistration,
    ) -> Result<RegistrationDecision, WorkflowRegistryError>;
    async fn lookup(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        version: &Version,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError>;
    async fn lookup_selector(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        match selector {
            VersionSelector::Version(version) => self.lookup(scope, definition_id, &version).await,
            VersionSelector::Latest | VersionSelector::Deployment | VersionSelector::Tag(_) => {
                Err(WorkflowRegistryError::NotFound)
            }
        }
    }
    async fn lookup_for_start(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        self.lookup_selector(scope, definition_id, selector).await
    }
    async fn update_tag(
        &self,
        _scope: &ProductScope,
        _mutation: WorkflowTagMutation,
    ) -> Result<TagUpdate, WorkflowRegistryError> {
        Err(WorkflowRegistryError::UnsupportedTarget(
            "workflow tag updates are unsupported".into(),
        ))
    }
    async fn set_version_disabled(
        &self,
        _scope: &ProductScope,
        _mutation: WorkflowVersionMutation,
    ) -> Result<VersionDisableUpdate, WorkflowRegistryError> {
        Err(WorkflowRegistryError::UnsupportedTarget(
            "workflow version state updates are unsupported".into(),
        ))
    }
    async fn tag_history(
        &self,
        _scope: &ProductScope,
        _definition_id: &str,
        _tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, WorkflowRegistryError> {
        Err(WorkflowRegistryError::UnsupportedTarget(
            "workflow tag history is unsupported".into(),
        ))
    }
    async fn list_versions(
        &self,
        _scope: &ProductScope,
        _query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, WorkflowRegistryError> {
        Err(WorkflowRegistryError::UnsupportedTarget(
            "workflow version listing is unsupported".into(),
        ))
    }
    async fn submit(
        &self,
        target: InvocationTarget,
        input: Value,
        idempotency_key: String,
    ) -> Result<WorkflowReceipt, WorkflowRegistryError>;
}

#[cfg(test)]
mod tests {
    use super::{WorkflowRegistryError, WorkflowRegistryPort};
    use crate::domain::context::{InvocationTarget, ProductScope};
    use crate::domain::error::ErrorCode;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        RegistrationDecision, RegistryMutationContext, WorkflowReceipt, WorkflowRegistration,
        WorkflowTagMutation,
    };
    use async_trait::async_trait;
    use serde_json::Value;

    struct LegacyRegistry;

    #[async_trait]
    impl WorkflowRegistryPort for LegacyRegistry {
        async fn register(
            &self,
            _registration: WorkflowRegistration,
        ) -> Result<RegistrationDecision, WorkflowRegistryError> {
            Err(WorkflowRegistryError::UnsupportedTarget("register".into()))
        }

        async fn lookup(
            &self,
            _scope: &ProductScope,
            _definition_id: &str,
            _version: &Version,
        ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
            Ok(None)
        }

        async fn submit(
            &self,
            _target: InvocationTarget,
            _input: Value,
            _idempotency_key: String,
        ) -> Result<WorkflowReceipt, WorkflowRegistryError> {
            Err(WorkflowRegistryError::UnsupportedTarget("submit".into()))
        }
    }

    #[test]
    fn registration_conflict_keeps_its_stable_catalog_code() {
        // Arrange
        let error = WorkflowRegistryError::RegistrationConflict;

        // Act
        let core = error.into_core_error();
        let code = ErrorCode::from(&core);
        let back = WorkflowRegistryError::from_core_error(core);

        // Assert
        assert_eq!(code.as_str(), "WORKFLOW_REGISTRATION_CONFLICT");
        assert_eq!(code.category(), Some("conflict"));
        assert!(!code.is_retryable());
        assert_eq!(back, WorkflowRegistryError::RegistrationConflict);
    }

    #[tokio::test]
    async fn update_tag_default_remains_unsupported_for_legacy_implementors() {
        // Arrange
        let registry = LegacyRegistry;
        let scope = ProductScope::default();
        let mutation = WorkflowTagMutation {
            workflow_id: "orders".into(),
            tag: "production".into(),
            expected_version: None,
            target_version: Version::init(),
            expected_revision: 0,
            context: RegistryMutationContext {
                actor: "operator".into(),
                reason: "release".into(),
                command_id: "move-1".into(),
                at: chrono::Utc::now(),
            },
        };

        // Act
        let result = registry.update_tag(&scope, mutation).await;

        // Assert
        assert!(matches!(
            result,
            Err(WorkflowRegistryError::UnsupportedTarget(_))
        ));
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WorkflowRegistryError {
    #[error("workflow registration already exists with a different fingerprint")]
    RegistrationConflict,
    #[error("workflow registration failed definition validation or trust")]
    RegistrationRejected,
    #[error("operator {kind} is not allowed for organization {organization}")]
    OperatorDenied { kind: String, organization: String },
    /// Any other refusal, with the stable code of its cause.
    #[error("[{code}] <redacted>")]
    Rejected { code: ErrorCode, reason: String },
    #[error("workflow definition failed semantic validation")]
    DefinitionValidation(ValidationReport),
    #[error("workflow registration not found")]
    NotFound,
    #[error("workflow {workflow_id} version {version} is disabled")]
    VersionDisabled {
        workflow_id: String,
        version: Version,
    },
    #[error("workflow version is still selected by a tag")]
    TagInUse,
    #[error("administrative revision conflict: expected {expected}, actual {actual}")]
    AdminRevisionConflict { expected: u64, actual: u64 },
    #[error("workflow registry revision is exhausted")]
    RevisionExhausted,
    #[error("workflow instance already started with a different request")]
    WorkflowAlreadyStarted,
    #[error("workflow registry lock is poisoned")]
    LockPoisoned,
    #[error("workflow registry persistence failed: <redacted>")]
    Persistence(String),
    #[error("workflow target is unsupported: <redacted>")]
    UnsupportedTarget(String),
}

impl WorkflowRegistryError {
    pub fn from_core_error(error: CoreError) -> Self {
        use crate::domain::error::CoreError;

        match error {
            CoreError::Validation(report) => Self::DefinitionValidation(*report),
            CoreError::WorkflowVersionDisabled {
                workflow_id,
                version,
            } => match version.parse() {
                Ok(version) => Self::VersionDisabled {
                    workflow_id,
                    version,
                },
                Err(_) => Self::Persistence("disabled workflow version is invalid".into()),
            },
            CoreError::WorkflowVersionTagInUse => Self::TagInUse,
            CoreError::WorkflowRegistrationConflict => Self::RegistrationConflict,
            CoreError::AdminRevisionConflict { expected, actual } => {
                Self::AdminRevisionConflict { expected, actual }
            }
            CoreError::CommandNotFound { .. } => Self::NotFound,
            CoreError::UnsupportedTarget { target } => Self::UnsupportedTarget(target),
            CoreError::TenantOperatorDenied { kind, organization } => {
                Self::OperatorDenied { kind, organization }
            }
            CoreError::Store { reason } => Self::Persistence(reason),
            other => Self::Rejected {
                code: ErrorCode::from(&other),
                reason: other.detail(),
            },
        }
    }

    pub fn into_core_error(self) -> CoreError {
        match self {
            Self::DefinitionValidation(report) => CoreError::Validation(Box::new(report)),
            Self::VersionDisabled {
                workflow_id,
                version,
            } => CoreError::WorkflowVersionDisabled {
                workflow_id,
                version: version.to_string(),
            },
            Self::TagInUse => CoreError::WorkflowVersionTagInUse,
            Self::RegistrationConflict => CoreError::WorkflowRegistrationConflict,
            Self::AdminRevisionConflict { expected, actual } => {
                CoreError::AdminRevisionConflict { expected, actual }
            }
            Self::UnsupportedTarget(target) => CoreError::UnsupportedTarget { target },
            Self::OperatorDenied { kind, organization } => {
                CoreError::TenantOperatorDenied { kind, organization }
            }
            Self::Rejected { code, reason } => {
                CoreError::Structured(Box::new(StructuredError::new(code.as_str(), reason)))
            }
            Self::RegistrationRejected => CoreError::PolicyRejected {
                reason: "workflow registry mutation was rejected".into(),
            },
            Self::NotFound => CoreError::CommandNotFound {
                identifier: "workflow version".into(),
            },
            Self::Persistence(error) => CoreError::Store { reason: error },
            other => CoreError::Store {
                reason: other.to_string(),
            },
        }
    }
}
