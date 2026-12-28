use crate::domain::error::CoreError;
use crate::domain::workflow::{SourceBinding, SourceBindingTarget};
use crate::expressions::EVENT_EXPR;

pub struct SourceBindingExpressionValidator;

impl SourceBindingExpressionValidator {
    pub fn validate(binding: &SourceBinding) -> Result<(), CoreError> {
        if let SourceBindingTarget::EntityCommand { key, .. } = &binding.target {
            EVENT_EXPR
                .check(&key.raw(), "entity_command.key")
                .map_err(|diagnostic| CoreError::InvalidCommand {
                    reason: diagnostic.to_string(),
                })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::SourceBindingExpressionValidator;
    use crate::domain::context::ProductScope;
    use crate::domain::workflow::{SourceBinding, SourceBindingTarget, ValueExpression};

    #[test]
    fn source_binding_validation_rejects_references_outside_the_event_profile() {
        // Arrange
        let binding = SourceBinding {
            scope: ProductScope::default(),
            binding_id: "command".into(),
            source_kind: "entity".into(),
            topic: "entity.command".into(),
            revision: 1,
            target: SourceBindingTarget::EntityCommand {
                organization_id: "org".into(),
                project_id: "project".into(),
                namespace: "namespace".into(),
                environment: "production".into(),
                service: "orders".into(),
                handler: "create".into(),
                key: ValueExpression::Path("@context.request".into()),
            },
            enabled: true,
        };

        // Act
        let result = SourceBindingExpressionValidator::validate(&binding);

        // Assert
        assert!(result.is_err());
    }
}
