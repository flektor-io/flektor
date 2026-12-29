use serde_json::Value;

use crate::{AtReference, DiagnosticCode, ExpressionDiagnostic, ReferenceKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Allowed references and resource limits for an expression context.
pub struct ContextProfile {
    name: &'static str,
    roots: &'static [ReferenceKind],
}

/// General expression context used by workflow expressions.
pub const GENERAL: ContextProfile = ContextProfile {
    name: "general",
    roots: &[
        ReferenceKind::Event,
        ReferenceKind::Error,
        ReferenceKind::Context,
        ReferenceKind::Variables,
        ReferenceKind::Config,
        ReferenceKind::Consts,
        ReferenceKind::Secret,
        ReferenceKind::NodeOutput,
        ReferenceKind::NodeError,
        ReferenceKind::NodeStatus,
        ReferenceKind::NodeCache,
        ReferenceKind::Execution,
        ReferenceKind::Item,
        ReferenceKind::Accumulator,
        ReferenceKind::Outcome,
    ],
};

/// Event expression context with a restricted set of data references.
pub const EVENT_EXPR: ContextProfile = ContextProfile {
    name: "eventExpr",
    roots: &[ReferenceKind::Event, ReferenceKind::Consts],
};

/// Trigger context used to validate invocation-trigger expressions.
pub const TRIGGER: ContextProfile = ContextProfile {
    name: "trigger",
    roots: &[
        ReferenceKind::Event,
        ReferenceKind::Context,
        ReferenceKind::Consts,
        ReferenceKind::NodeOutput,
        ReferenceKind::NodeError,
        ReferenceKind::NodeStatus,
        ReferenceKind::NodeCache,
    ],
};

impl ContextProfile {
    /// Returns the stable profile name used in expression diagnostics.
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// Reports whether this profile allows the requested reference kind.
    pub fn allows(&self, kind: &ReferenceKind) -> bool {
        self.roots.iter().any(|allowed| allowed == kind)
    }

    /// Validates the expression shape, references, and limits for this profile.
    pub fn check(&self, value: &Value, path: &str) -> Result<(), ExpressionDiagnostic> {
        match value {
            Value::String(text) => self.check_reference(text, path),
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    self.check(item, &format!("{path}[{index}]"))?;
                }
                Ok(())
            }
            Value::Object(map) => {
                for (key, item) in map {
                    self.check(item, &format!("{path}.{key}"))?;
                }
                Ok(())
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
        }
    }

    fn check_reference(&self, text: &str, path: &str) -> Result<(), ExpressionDiagnostic> {
        let trimmed = text.trim();
        if !trimmed.starts_with('@') {
            return Ok(());
        }
        let Ok(reference) = AtReference::parse(trimmed) else {
            return Ok(());
        };
        if self.allows(&reference.kind) {
            return Ok(());
        }
        Err(
            ExpressionDiagnostic::new(DiagnosticCode::ForbiddenReference, path)
                .with_reference(trimmed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{DiagnosticCode, EVENT_EXPR, GENERAL, ReferenceKind, TRIGGER};
    use serde_json::json;

    #[test]
    fn a_profile_reports_its_name_and_ignores_unparseable_references() {
        // Arrange
        let value = json!({"note": "@nope.field"});

        // Act
        let name = GENERAL.name();
        let checked = GENERAL.check(&value, "input");

        // Assert
        assert_eq!(name, "general");
        assert!(checked.is_ok());
    }

    #[test]
    fn the_event_profile_only_admits_event_and_consts() {
        // Arrange
        let roots = [
            ReferenceKind::Event,
            ReferenceKind::Consts,
            ReferenceKind::NodeOutput,
            ReferenceKind::Context,
            ReferenceKind::Execution,
            ReferenceKind::Secret,
        ];

        // Act
        let allowed = roots.each_ref().map(|root| EVENT_EXPR.allows(root));

        // Assert
        assert_eq!(allowed, [true, true, false, false, false, false]);
    }

    #[test]
    fn a_forbidden_root_is_rejected_with_its_path_and_redacted_reference() {
        // Arrange
        let expression = json!({"$eq": ["@event.kind", "@secret.TOKEN.value"]});
        let diagnostic = EVENT_EXPR
            .check(&expression, "filter")
            // Act
            .expect_err("un secreto no cabe en EventExpr");

        // Assert
        assert_eq!(diagnostic.code, DiagnosticCode::ForbiddenReference);
        assert_eq!(&*diagnostic.path, "filter.$eq[1]");
        assert_eq!(diagnostic.reference.as_deref(), Some("@secret.<redacted>"));
    }

    #[test]
    fn an_event_only_expression_passes_the_restricted_profile() {
        // Arrange
        let expression = json!({"$eq": ["@event.order.total", 100]});

        // Act
        let checked = EVENT_EXPR.check(&expression, "filter");

        // Assert
        assert!(checked.is_ok());
    }

    #[test]
    fn the_general_profile_admits_every_root() {
        // Arrange
        let expression = json!({
            "a": "@node.x.output.y",
            "b": "@secret.token",
            "c": "@execution.id"
        });

        // Act
        let checked = GENERAL.check(&expression, "input");

        // Assert
        assert!(checked.is_ok());
    }

    #[test]
    fn the_trigger_profile_denies_secrets_but_allows_node_output() {
        // Arrange
        let roots = [ReferenceKind::NodeOutput, ReferenceKind::Secret];

        // Act
        let allowed = roots.each_ref().map(|root| TRIGGER.allows(root));

        // Assert
        assert_eq!(allowed, [true, false]);
    }

    #[test]
    fn plain_data_is_never_a_reference() {
        // Arrange
        let expression = json!({"text": "no soy una referencia", "n": 1});

        // Act
        let checked = GENERAL.check(&expression, "input");

        // Assert
        assert!(checked.is_ok());
    }
}
