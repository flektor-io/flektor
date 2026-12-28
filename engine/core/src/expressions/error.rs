use thiserror::Error;

use crate::{DiagnosticCode, FunctionCall};

#[derive(Debug, Error)]
/// Failure returned while parsing or evaluating a workflow expression.
pub enum ExprError {
    /// An operator expected an array or collection value.
    #[error("{operator} requires a collection")]
    NotACollection {
        /// Operator that received a non-collection value.
        operator: String,
    },
    /// A collection value was not numeric where a number was required.
    #[error("collection item {index} is not numeric")]
    NonNumericItem {
        /// Zero-based index of the value that was not numeric.
        index: usize,
    },
    /// An arithmetic accumulation exceeded the supported numeric range.
    #[error("numeric accumulation overflow")]
    NumericOverflow,
    /// A collection exceeded the configured operator item limit.
    #[error("{operator} received {items} items, above the {limit} limit")]
    CollectionTooLarge {
        /// Operator that received the collection.
        operator: String,
        /// Number of items in the collection.
        items: usize,
        /// Maximum accepted number of items.
        limit: usize,
    },
    /// An expression evaluation budget was exhausted.
    #[error("expression {budget} budget exceeded")]
    BudgetExceeded {
        /// Name of the exhausted evaluation budget.
        budget: &'static str,
    },
    /// A configured expression budget exceeds the supported maximum.
    #[error("expression {budget} budget maximum is {maximum}")]
    BudgetLimitTooHigh {
        /// Name of the budget that was configured.
        budget: &'static str,
        /// Largest supported value for the budget.
        maximum: usize,
    },
    /// The encoded expression result size overflowed its counter.
    #[error("expression output size overflow")]
    OutputSizeOverflow,
    /// The expression references an operator that is not registered.
    #[error("unknown expression operator {operator}")]
    UnknownOperator {
        /// Name of the operator that was not registered.
        operator: String,
    },
    /// The operator was called with an unsupported number or shape of arguments.
    #[error("{operator} requires {expected}")]
    OperatorArity {
        /// Operator that received the invalid arguments.
        operator: &'static str,
        /// Expected argument form.
        expected: &'static str,
    },
    /// A required operator field is missing or invalid.
    #[error("{operator} field {field} {issue}")]
    OperatorField {
        /// Operator whose field failed validation.
        operator: &'static str,
        /// Name of the invalid field.
        field: String,
        /// Short description of the field issue.
        issue: &'static str,
    },
    /// A strict-null comparison or truthiness operation received a null operand.
    #[error("strict null operand rejected")]
    StrictNullOperand {
        /// Operator that rejected the operand.
        operator: &'static str,
    },
    /// An expression error with details redacted from its display form.
    #[error("<redacted>")]
    Message(String),
    /// An expression reference points to a key that is not present.
    #[error("path key \"<redacted>\" not found")]
    MissingPathKey {
        /// Object key that was not present.
        key: String,
    },
    /// An expression reference points to an array index that is not present.
    #[error("path index {index} not found")]
    MissingPathIndex {
        /// Zero-based array index that was not present.
        index: usize,
    },
    /// Function calls the synchronous evaluator could not resolve yet.
    #[error("application function results are pending")]
    FunctionsPending(Vec<FunctionCall>),
    /// A function call names no function declared by the workflow.
    #[error("application function is not declared")]
    FunctionUndeclared,
    /// A function call does not match its declared arity.
    #[error("application function argument count does not match its declaration")]
    FunctionArity,
    /// A function name is not a string literal.
    #[error("application function name must be a string literal")]
    FunctionNameDynamic,
    /// A function is absent from the offline authoring profile.
    #[error("application function is unavailable in the authoring profile")]
    FunctionUnavailable,
    /// A function did not return a result and has a stable failure code.
    #[error("application function failed: {code}")]
    FunctionFailed {
        /// Application-stable error code, when supplied.
        code: String,
    },
    /// The asynchronous function resolution loop exhausted its round limit.
    #[error("application function resolution rounds exceeded")]
    FunctionRoundsExceeded,
    /// Replay required a function result not present in the journal.
    #[error("application function result is missing from replay journal")]
    FunctionReplayDiverged,
}

impl ExprError {
    pub(super) fn msg(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }

    pub(super) fn no_current_item() -> Self {
        Self::msg("@item is only available inside a loop body or an array operator")
    }

    /// Returns the message together with the text that the display form hides.
    ///
    /// The text can name a reference or an operator field, so it belongs to the workflow author.
    pub fn detail(&self) -> String {
        match self {
            Self::Message(message) => message.clone(),
            Self::MissingPathKey { key } => ["path key \"", key, "\" not found"].concat(),
            other => other.to_string(),
        }
    }

    /// Maps this expression error to its stable diagnostic category.
    pub fn code(&self) -> DiagnosticCode {
        match self {
            Self::NotACollection { .. } | Self::NonNumericItem { .. } => {
                DiagnosticCode::InvalidType
            }
            Self::NumericOverflow => DiagnosticCode::EvaluationFailed,
            Self::CollectionTooLarge { .. }
            | Self::BudgetExceeded { .. }
            | Self::BudgetLimitTooHigh { .. }
            | Self::OutputSizeOverflow => DiagnosticCode::LimitExceeded,
            Self::UnknownOperator { .. } => DiagnosticCode::UnknownOperator,
            Self::OperatorArity { .. } => DiagnosticCode::InvalidArity,
            Self::OperatorField { .. } => DiagnosticCode::InvalidType,
            Self::StrictNullOperand { .. } => DiagnosticCode::StrictNullOperand,
            Self::FunctionsPending(_) => DiagnosticCode::EvaluationFailed,
            Self::FunctionUndeclared => DiagnosticCode::FunctionUndeclared,
            Self::FunctionArity => DiagnosticCode::FunctionArity,
            Self::FunctionNameDynamic => DiagnosticCode::FunctionNameDynamic,
            Self::FunctionUnavailable => DiagnosticCode::FunctionUnavailable,
            Self::FunctionFailed { code } if code == "FUNCTION_UNREGISTERED" => {
                DiagnosticCode::FunctionUnregistered
            }
            Self::FunctionFailed { .. } => DiagnosticCode::FunctionFailed,
            Self::FunctionRoundsExceeded => DiagnosticCode::FunctionRoundsExceeded,
            Self::FunctionReplayDiverged => DiagnosticCode::FunctionReplayDiverged,
            Self::Message(message) => ExprError::classify_message(message),
            Self::MissingPathKey { .. } | Self::MissingPathIndex { .. } => {
                DiagnosticCode::EvaluationFailed
            }
        }
    }

    /// Returns the operator name associated with this error, when available.
    pub fn operator(&self) -> Option<&str> {
        match self {
            Self::NotACollection { operator } | Self::CollectionTooLarge { operator, .. } => {
                Some(operator)
            }
            Self::NonNumericItem { .. }
            | Self::NumericOverflow
            | Self::BudgetExceeded { .. }
            | Self::BudgetLimitTooHigh { .. }
            | Self::OutputSizeOverflow
            | Self::Message(_)
            | Self::MissingPathKey { .. }
            | Self::MissingPathIndex { .. }
            | Self::FunctionsPending(_)
            | Self::FunctionUndeclared
            | Self::FunctionArity
            | Self::FunctionNameDynamic
            | Self::FunctionUnavailable
            | Self::FunctionFailed { .. }
            | Self::FunctionRoundsExceeded
            | Self::FunctionReplayDiverged => None,
            Self::StrictNullOperand { operator } => Some(operator),
            Self::UnknownOperator { operator } => Some(operator),
            Self::OperatorArity { operator, .. } | Self::OperatorField { operator, .. } => {
                Some(operator)
            }
        }
    }
}

impl ExprError {
    fn classify_message(message: &str) -> DiagnosticCode {
        let lowered = message.to_ascii_lowercase();
        #[cfg(feature = "decimal")]
        if lowered.starts_with("decimal syntax") {
            DiagnosticCode::DecimalSyntax
        } else if lowered.starts_with("decimal overflow") {
            DiagnosticCode::DecimalOverflow
        } else if lowered.starts_with("decimal division by zero") {
            DiagnosticCode::DecimalDivisionByZero
        } else if lowered.starts_with("decimal domain") {
            DiagnosticCode::DecimalDomainError
        } else if lowered.starts_with("decimal limit")
            || lowered.starts_with("decimal exponent limit")
            || lowered.starts_with("decimal precision limit")
            || lowered.starts_with("decimal scale limit")
        {
            DiagnosticCode::DecimalLimitExceeded
        } else if lowered.starts_with("decimal type") {
            DiagnosticCode::DecimalTypeError
        } else if lowered.starts_with("decimal") {
            DiagnosticCode::DecimalEvaluationFailed
        } else if lowered.contains("unsupported operator") || lowered.contains("unknown operator") {
            DiagnosticCode::UnknownOperator
        } else if lowered.contains("requires") || lowered.contains("argument") {
            DiagnosticCode::InvalidArity
        } else if lowered.contains("secret") {
            DiagnosticCode::ForbiddenReference
        } else if lowered.contains("must be") || lowered.contains("is not") {
            DiagnosticCode::InvalidType
        } else {
            DiagnosticCode::EvaluationFailed
        }
        #[cfg(not(feature = "decimal"))]
        if lowered.contains("unsupported operator") || lowered.contains("unknown operator") {
            DiagnosticCode::UnknownOperator
        } else if lowered.contains("requires") || lowered.contains("argument") {
            DiagnosticCode::InvalidArity
        } else if lowered.contains("secret") {
            DiagnosticCode::ForbiddenReference
        } else if lowered.contains("must be") || lowered.contains("is not") {
            DiagnosticCode::InvalidType
        } else {
            DiagnosticCode::EvaluationFailed
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ExprError;
    use crate::DiagnosticCode;

    #[test]
    fn every_expression_error_maps_to_a_diagnostic_code() {
        // Arrange
        let errors = [
            ExprError::NotACollection {
                operator: "$sum".into(),
            },
            ExprError::NonNumericItem { index: 0 },
            ExprError::NumericOverflow,
            ExprError::CollectionTooLarge {
                operator: "$sum".into(),
                items: 2,
                limit: 1,
            },
            ExprError::msg("unsupported operator \"$x\""),
            ExprError::msg("requires an argument"),
            ExprError::msg("this secret cannot be read here"),
            ExprError::msg("value is not numeric"),
            ExprError::msg("something else"),
        ];

        // Act
        let codes: Vec<DiagnosticCode> = errors.iter().map(ExprError::code).collect();

        // Assert
        assert_eq!(codes[0], DiagnosticCode::InvalidType);
        assert_eq!(codes[1], DiagnosticCode::InvalidType);
        assert_eq!(codes[2], DiagnosticCode::EvaluationFailed);
        assert_eq!(codes[3], DiagnosticCode::LimitExceeded);
        assert_eq!(codes[4], DiagnosticCode::UnknownOperator);
        assert_eq!(codes[5], DiagnosticCode::InvalidArity);
        assert_eq!(codes[6], DiagnosticCode::ForbiddenReference);
        assert_eq!(codes[7], DiagnosticCode::InvalidType);
        assert_eq!(codes[8], DiagnosticCode::EvaluationFailed);
    }

    #[cfg(feature = "decimal")]
    #[test]
    fn unrelated_limit_messages_keep_their_existing_diagnostic_code() {
        assert_eq!(
            ExprError::msg("unrelated operation limit exceeded").code(),
            DiagnosticCode::EvaluationFailed
        );
    }

    #[test]
    fn only_the_operator_errors_report_the_operator_that_failed() {
        // Arrange
        let with_operator = ExprError::NotACollection {
            operator: "$sum".into(),
        };
        let too_large = ExprError::CollectionTooLarge {
            operator: "$avg".into(),
            items: 2,
            limit: 1,
        };
        let without = ExprError::NumericOverflow;

        // Act
        let first = with_operator.operator();
        let second = too_large.operator();
        let none = without.operator();

        // Assert
        assert_eq!(first, Some("$sum"));
        assert_eq!(second, Some("$avg"));
        assert!(none.is_none());
    }

    #[test]
    fn every_expression_error_renders_a_message() {
        // Arrange
        let errors = [
            ExprError::NotACollection {
                operator: "$sum".into(),
            },
            ExprError::NonNumericItem { index: 1 },
            ExprError::NumericOverflow,
            ExprError::CollectionTooLarge {
                operator: "$sum".into(),
                items: 2,
                limit: 1,
            },
            ExprError::msg("plain"),
        ];

        // Act
        let rendered: Vec<String> = errors.iter().map(ToString::to_string).collect();

        // Assert
        assert!(rendered.iter().all(|message| !message.is_empty()));
        assert_eq!(rendered[4], "<redacted>");
    }
}
