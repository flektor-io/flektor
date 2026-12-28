use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::ExprError;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Stable classification codes for expression parsing and evaluation failures.
pub enum DiagnosticCode {
    /// The expression does not match the supported expression syntax.
    #[default]
    MalformedExpression,
    /// The expression names an operator that is not registered.
    UnknownOperator,
    /// An operator received unsupported arguments.
    InvalidArity,
    /// An expression value has an incompatible type.
    InvalidType,
    /// Strict null mode rejected a missing or null comparison operand.
    StrictNullOperand,
    /// The expression attempts to read a forbidden reference.
    ForbiddenReference,
    /// An expression exceeded a configured evaluation limit.
    LimitExceeded,
    /// Evaluation failed for a reason not covered by another code.
    EvaluationFailed,
    /// A function call names no function declared in the definition.
    FunctionUndeclared,
    /// A function call uses an unsupported number of arguments.
    FunctionArity,
    /// A function name is not a literal string.
    FunctionNameDynamic,
    /// A function is not available in the selected authoring profile.
    FunctionUnavailable,
    /// A declared function has no registered implementation.
    FunctionUnregistered,
    /// A registered function returned a failure.
    FunctionFailed,
    /// Function resolution exceeded the configured round limit.
    FunctionRoundsExceeded,
    /// Replay required a function result absent from the journal.
    FunctionReplayDiverged,
    /// Decimal input could not be parsed.
    #[cfg(feature = "decimal")]
    DecimalSyntax,
    /// Decimal evaluation exceeded its numeric range.
    #[cfg(feature = "decimal")]
    DecimalOverflow,
    /// Decimal division used a zero divisor.
    #[cfg(feature = "decimal")]
    DecimalDivisionByZero,
    /// A decimal operation was outside its mathematical domain.
    #[cfg(feature = "decimal")]
    DecimalDomainError,
    /// Decimal evaluation exceeded a precision, scale, or exponent limit.
    #[cfg(feature = "decimal")]
    DecimalLimitExceeded,
    /// Decimal input or output used an unsupported type.
    #[cfg(feature = "decimal")]
    DecimalTypeError,
    /// Decimal evaluation failed for another reason.
    #[cfg(feature = "decimal")]
    DecimalEvaluationFailed,
}

impl DiagnosticCode {
    /// Returns the stable snake-case wire name for this code.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MalformedExpression => "malformed_expression",
            Self::UnknownOperator => "unknown_operator",
            Self::InvalidArity => "invalid_arity",
            Self::InvalidType => "invalid_type",
            Self::StrictNullOperand => "strict_null_operand",
            Self::ForbiddenReference => "forbidden_reference",
            Self::LimitExceeded => "limit_exceeded",
            Self::EvaluationFailed => "evaluation_failed",
            Self::FunctionUndeclared => "function_undeclared",
            Self::FunctionArity => "function_arity",
            Self::FunctionNameDynamic => "function_name_dynamic",
            Self::FunctionUnavailable => "function_unavailable",
            Self::FunctionUnregistered => "function_unregistered",
            Self::FunctionFailed => "function_failed",
            Self::FunctionRoundsExceeded => "function_rounds_exceeded",
            Self::FunctionReplayDiverged => "function_replay_diverged",
            #[cfg(feature = "decimal")]
            Self::DecimalSyntax => "decimal_syntax",
            #[cfg(feature = "decimal")]
            Self::DecimalOverflow => "decimal_overflow",
            #[cfg(feature = "decimal")]
            Self::DecimalDivisionByZero => "decimal_division_by_zero",
            #[cfg(feature = "decimal")]
            Self::DecimalDomainError => "decimal_domain_error",
            #[cfg(feature = "decimal")]
            Self::DecimalLimitExceeded => "decimal_limit_exceeded",
            #[cfg(feature = "decimal")]
            Self::DecimalTypeError => "decimal_type_error",
            #[cfg(feature = "decimal")]
            Self::DecimalEvaluationFailed => "decimal_evaluation_failed",
        }
    }
}

impl Display for DiagnosticCode {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Safe, structured diagnostic produced by expression evaluation.
pub struct ExpressionDiagnostic {
    /// Stable classification for the expression failure.
    pub code: DiagnosticCode,
    /// Expression path that contains the failure.
    pub path: Box<str>,
    /// Operator associated with the failure, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<Box<str>>,
    /// Expected JSON type, when type validation failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_type: Option<Box<str>>,
    /// Actual JSON type, when type validation failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_type: Option<Box<str>>,
    /// Redacted reference that caused the failure, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<Box<str>>,
}

impl ExpressionDiagnostic {
    /// Creates a diagnostic for an expression path.
    pub fn new(code: DiagnosticCode, path: impl Into<String>) -> Self {
        Self {
            code,
            path: path.into().into_boxed_str(),
            ..Self::default()
        }
    }

    /// Associates the diagnostic with an operator name.
    pub fn with_operator(mut self, operator: impl Into<String>) -> Self {
        self.operator = Some(operator.into().into_boxed_str());
        self
    }

    /// Adds expected and actual JSON type names.
    pub fn with_types(mut self, expected: impl Into<String>, actual: impl Into<String>) -> Self {
        self.expected_type = Some(expected.into().into_boxed_str());
        self.actual_type = Some(actual.into().into_boxed_str());
        self
    }

    /// Associates a reference after redacting its nested path segments.
    pub fn with_reference(mut self, reference: &str) -> Self {
        self.reference = Some(ExpressionDiagnostic::redact_reference(reference).into_boxed_str());
        self
    }

    /// Converts an expression error into a safe diagnostic at the supplied path.
    pub fn from_error(error: &ExprError, path: impl Into<String>) -> Self {
        let mut diagnostic = Self::new(error.code(), path);
        if let Some(operator) = error.operator() {
            diagnostic.operator = Some(operator.into());
        }
        diagnostic
    }
}

impl Display for ExpressionDiagnostic {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "{} at {}", self.code, self.path)?;
        if let Some(operator) = &self.operator {
            write!(formatter, " in {operator}")?;
        }
        if let (Some(expected), Some(actual)) = (&self.expected_type, &self.actual_type) {
            write!(formatter, ": expected {expected}, got {actual}")?;
        }
        Ok(())
    }
}

impl ExpressionDiagnostic {
    /// Redacts nested path segments from a reference while preserving its root.
    pub fn redact_reference(reference: &str) -> String {
        let trimmed = reference.trim();
        let head = trimmed
            .split(['.', '['])
            .next()
            .unwrap_or_default()
            .to_string();
        if head.len() == trimmed.len() {
            head
        } else {
            format!("{head}.<redacted>")
        }
    }

    /// Returns the JSON type name used in user-facing diagnostics.
    pub fn type_name(value: &serde_json::Value) -> &'static str {
        match value {
            serde_json::Value::Null => "null",
            serde_json::Value::Bool(_) => "boolean",
            serde_json::Value::Number(_) => "number",
            serde_json::Value::String(_) => "string",
            serde_json::Value::Array(_) => "array",
            serde_json::Value::Object(_) => "object",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DiagnosticCode, ExprError, ExpressionDiagnostic};
    use serde_json::json;

    #[test]
    fn every_diagnostic_code_renders_its_wire_name() {
        // Arrange
        let codes = [
            DiagnosticCode::MalformedExpression,
            DiagnosticCode::UnknownOperator,
            DiagnosticCode::InvalidArity,
            DiagnosticCode::InvalidType,
            DiagnosticCode::ForbiddenReference,
            DiagnosticCode::LimitExceeded,
            DiagnosticCode::EvaluationFailed,
            #[cfg(feature = "decimal")]
            DiagnosticCode::DecimalSyntax,
            #[cfg(feature = "decimal")]
            DiagnosticCode::DecimalOverflow,
            #[cfg(feature = "decimal")]
            DiagnosticCode::DecimalDivisionByZero,
            #[cfg(feature = "decimal")]
            DiagnosticCode::DecimalDomainError,
            #[cfg(feature = "decimal")]
            DiagnosticCode::DecimalLimitExceeded,
            #[cfg(feature = "decimal")]
            DiagnosticCode::DecimalTypeError,
            #[cfg(feature = "decimal")]
            DiagnosticCode::DecimalEvaluationFailed,
        ];

        // Act
        let names = codes.map(DiagnosticCode::as_str);

        // Assert
        assert_eq!(
            names,
            [
                "malformed_expression",
                "unknown_operator",
                "invalid_arity",
                "invalid_type",
                "forbidden_reference",
                "limit_exceeded",
                "evaluation_failed",
                #[cfg(feature = "decimal")]
                "decimal_syntax",
                #[cfg(feature = "decimal")]
                "decimal_overflow",
                #[cfg(feature = "decimal")]
                "decimal_division_by_zero",
                #[cfg(feature = "decimal")]
                "decimal_domain_error",
                #[cfg(feature = "decimal")]
                "decimal_limit_exceeded",
                #[cfg(feature = "decimal")]
                "decimal_type_error",
                #[cfg(feature = "decimal")]
                "decimal_evaluation_failed"
            ]
        );
    }

    #[test]
    fn codes_are_stable_snake_case() {
        // Arrange
        let codes = [
            DiagnosticCode::InvalidArity,
            DiagnosticCode::ForbiddenReference,
        ];

        // Act
        let rendered = codes.map(DiagnosticCode::as_str);

        // Assert
        assert_eq!(rendered, ["invalid_arity", "forbidden_reference"]);
    }

    #[test]
    fn a_reference_never_carries_its_tail_into_a_diagnostic() {
        // Arrange
        let diagnostic = ExpressionDiagnostic::new(DiagnosticCode::ForbiddenReference, "input.x")
            // Act
            .with_reference("@secret.STRIPE_KEY.value");

        // Assert
        assert_eq!(diagnostic.reference.as_deref(), Some("@secret.<redacted>"));
    }

    #[test]
    fn a_bare_root_reference_is_kept_whole() {
        // Arrange
        let diagnostic = ExpressionDiagnostic::new(DiagnosticCode::ForbiddenReference, "input.x")
            // Act
            .with_reference("@secret");

        // Assert
        assert_eq!(diagnostic.reference.as_deref(), Some("@secret"));
    }

    #[test]
    fn type_names_cover_every_json_shape() {
        // Arrange
        let values = [
            json!(null),
            json!(true),
            json!(1),
            json!("a"),
            json!([]),
            json!({}),
        ];

        // Act
        let names = values.each_ref().map(ExpressionDiagnostic::type_name);

        // Assert
        assert_eq!(
            names,
            ["null", "boolean", "number", "string", "array", "object"]
        );
    }

    #[test]
    fn the_display_form_never_includes_a_value() {
        // Arrange
        let diagnostic = ExpressionDiagnostic::new(DiagnosticCode::InvalidType, "input.total")
            .with_operator("$sum")
            .with_types("number", "string");

        // Act
        let rendered = diagnostic.to_string();

        // Assert
        assert_eq!(
            rendered,
            "invalid_type at input.total in $sum: expected number, got string"
        );
    }

    #[test]
    fn an_error_carries_its_operator_into_the_diagnostic() {
        // Arrange
        let error = ExprError::NotACollection {
            operator: "$sum".into(),
        };

        // Act
        let diagnostic = ExpressionDiagnostic::from_error(&error, "input.items");

        // Assert
        assert_eq!(diagnostic.code, DiagnosticCode::InvalidType);
        assert_eq!(diagnostic.operator.as_deref(), Some("$sum"));
        assert_eq!(&*diagnostic.path, "input.items");
    }
}
