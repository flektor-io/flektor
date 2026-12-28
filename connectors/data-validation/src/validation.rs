use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hasher};
use std::io::{self, Error, ErrorKind, Write};
use std::sync::{Arc, Mutex, PoisonError};

use flektor_plugin_sdk::OperatorError;
use flektor_plugin_sdk::json_schema::{
    SchemaIssue, SchemaLimits, SchemaValidationError, SchemaValidationReport, SchemaValidator,
};
use serde::Serialize;
use serde_json::Value;
use serde_json::to_writer;

const COMPILED_SCHEMA_CACHE_CAPACITY: usize = 128;

/// Describes the result of validating one value against a compiled schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValidationOutcome {
    Valid,
    Invalid(SchemaValidationReport),
}

/// Identifies whether a schema came from the operator input or the Host resolver.
#[derive(Clone, Copy)]
pub enum SchemaSource<'a> {
    Inline(&'a Value),
    Resolved(&'a Value),
}

impl<'a> SchemaSource<'a> {
    fn value(self) -> &'a Value {
        match self {
            Self::Inline(value) | Self::Resolved(value) => value,
        }
    }
}

struct CompiledSchemaEntry {
    fingerprint: u64,
    schema: Value,
    limits: SchemaLimits,
    validator: Arc<SchemaValidator>,
}

/// Shares recently compiled schemas across invocations with a fixed memory bound.
#[derive(Default)]
pub struct CompiledSchemaCache {
    entries: Mutex<VecDeque<CompiledSchemaEntry>>,
}

impl CompiledSchemaCache {
    /// Returns the number of validators currently retained by the cache.
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Reports whether the cache contains no compiled validators.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn compile(
        &self,
        schema: &Value,
        limits: SchemaLimits,
    ) -> Result<Arc<SchemaValidator>, Vec<SchemaIssue>> {
        let fingerprint =
            SchemaFingerprint::calculate(schema, limits.max_schema_bytes).map_err(|()| {
                vec![SchemaIssue::new(
                    "schema",
                    "schema_limit",
                    "schema exceeds max_schema_bytes",
                )]
            })?;
        {
            let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(index) = entries.iter().position(|entry| {
                entry.fingerprint == fingerprint
                    && entry.schema == *schema
                    && entry.limits == limits
            }) && let Some(entry) = entries.remove(index)
            {
                let validator = Arc::clone(&entry.validator);
                entries.push_back(entry);
                return Ok(validator);
            }
        }

        let validator = Arc::new(SchemaValidator::compile_value(schema, limits)?);
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = entries.iter().find(|entry| {
            entry.fingerprint == fingerprint && entry.schema == *schema && entry.limits == limits
        }) {
            return Ok(Arc::clone(&entry.validator));
        }
        if entries.len() == COMPILED_SCHEMA_CACHE_CAPACITY {
            entries.pop_front();
        }
        entries.push_back(CompiledSchemaEntry {
            fingerprint,
            schema: schema.clone(),
            limits,
            validator: Arc::clone(&validator),
        });
        Ok(validator)
    }
}

impl<'a> SchemaSource<'a> {
    /// Validates a value and checks invocation controls during instance traversal.
    pub fn validate(
        self,
        value: &Value,
        cache: &CompiledSchemaCache,
        control: &mut dyn FnMut() -> Result<(), SchemaValidationError>,
    ) -> Result<ValidationOutcome, OperatorError> {
        let limits = SchemaLimits::default();
        let validator = cache
            .compile(self.value(), limits)
            .map_err(SchemaValidation::schema_error)?;
        let report = validator
            .validate_report_with_control(value, control)
            .map_err(SchemaValidation::validation_error)?;
        if report.is_valid() {
            Ok(ValidationOutcome::Valid)
        } else {
            Ok(ValidationOutcome::Invalid(report))
        }
    }
}

/// Applies the shared profile and maps internal failures to connector error codes.
pub struct SchemaValidation;

impl SchemaValidation {
    /// Validates a schema and reports the first violation from the shared profile.
    pub fn validate_value(value: &Value, schema: &Value) -> Result<(), OperatorError> {
        let cache = CompiledSchemaCache::default();
        let mut control = || Ok(());
        match SchemaSource::Inline(schema).validate(value, &cache, &mut control)? {
            ValidationOutcome::Valid => Ok(()),
            ValidationOutcome::Invalid(report) => {
                let message = report.violations.first().map_or_else(
                    || "value does not satisfy the schema".to_string(),
                    |violation| violation.detail.clone(),
                );
                Err(OperatorError::new("FLEKTOR.VALIDATION.FAILED", message))
            }
        }
    }

    fn schema_error(issues: Vec<SchemaIssue>) -> OperatorError {
        let issue = issues.into_iter().next();
        let code = match issue.as_ref().map(|issue| issue.code.as_str()) {
            Some("schema_limit") => "FLEKTOR.VALIDATION.LIMIT_EXCEEDED",
            _ => "FLEKTOR.VALIDATION.SCHEMA_INVALID",
        };
        let message = issue.map_or_else(
            || "schema is invalid or outside the supported profile".to_string(),
            |issue| issue.message,
        );
        OperatorError::new(code, message)
    }

    fn validation_error(error: SchemaValidationError) -> OperatorError {
        match error {
            SchemaValidationError::InstanceTooLarge | SchemaValidationError::StepBudgetExceeded => {
                OperatorError::new(
                    "FLEKTOR.VALIDATION.LIMIT_EXCEEDED",
                    "validation exceeded a configured resource limit",
                )
            }
            SchemaValidationError::Cancelled => {
                OperatorError::new("FLEKTOR.OPERATOR.CANCELLED", "validation was cancelled")
            }
            SchemaValidationError::DeadlineExceeded => OperatorError::new(
                "FLEKTOR.OPERATOR.TIMEOUT",
                "validation deadline was exceeded",
            ),
            _ => OperatorError::invalid("validation failed"),
        }
    }
}

struct SchemaFingerprint {
    hasher: DefaultHasher,
    bytes: usize,
    limit: usize,
}

impl SchemaFingerprint {
    fn calculate<T: Serialize>(value: &T, limit: usize) -> Result<u64, ()> {
        let mut fingerprint = Self {
            hasher: DefaultHasher::new(),
            bytes: 0,
            limit,
        };
        to_writer(&mut fingerprint, value).map_err(|_| ())?;
        Ok(fingerprint.hasher.finish())
    }
}

impl Write for SchemaFingerprint {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.len() > self.limit.saturating_sub(self.bytes) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "schema exceeds the configured byte limit",
            ));
        }
        self.bytes += buffer.len();
        self.hasher.write(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{CompiledSchemaCache, SchemaSource, SchemaValidation, ValidationOutcome};
    use flektor_plugin_sdk::json_schema::{SchemaLimits, SchemaValidationError, SchemaValidator};

    #[test]
    fn shared_profile_accepts_matching_values() {
        // Arrange
        let schema = json!({"type": "object", "required": ["name"], "properties": {"name": {"type": "string"}}});
        let value = json!({"name": "Ada"});

        // Act
        let result = SchemaValidation::validate_value(&value, &schema);

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn shared_profile_reports_required_violation_detail() {
        // Arrange
        let schema = json!({"type": "object", "required": ["name"]});
        let value = json!({});

        // Act
        let result = SchemaValidation::validate_value(&value, &schema);

        // Assert
        let error = result.expect_err("required property is missing");
        assert_eq!(error.code, "FLEKTOR.VALIDATION.FAILED");
        assert_eq!(error.message, "required property is missing");
    }

    #[test]
    fn shared_profile_reports_type_violation_detail() {
        // Arrange
        let schema = json!({"type": "string"});
        let value = json!(7);

        // Act
        let result = SchemaValidation::validate_value(&value, &schema);

        // Assert
        let error = result.expect_err("type mismatch");
        assert_eq!(error.code, "FLEKTOR.VALIDATION.FAILED");
        assert_eq!(error.message, "expected string, got number");
    }

    #[test]
    fn unsupported_keywords_are_rejected_by_the_shared_profile() {
        // Arrange
        let schema = json!({"format": "idn-email"});
        let value = json!("person@example.test");

        // Act
        let result = SchemaValidation::validate_value(&value, &schema);

        // Assert
        let error = result.expect_err("unsupported schema format");
        assert_eq!(error.code, "FLEKTOR.VALIDATION.SCHEMA_INVALID");
        assert!(error.message.contains("not supported"));
    }

    #[test]
    fn compiled_schema_cache_reuses_and_bounds_entries() {
        // Arrange
        let cache = CompiledSchemaCache::default();
        let schema = json!({"type":"integer"});
        let value = json!("not an integer");
        let mut control = || Ok(());

        // Act
        let first = SchemaSource::Inline(&schema)
            .validate(&value, &cache, &mut control)
            .expect("cached validation");
        let second = SchemaSource::Resolved(&schema)
            .validate(&value, &cache, &mut control)
            .expect("reused validation");
        let uncached = SchemaSource::Inline(&schema)
            .validate(&value, &CompiledSchemaCache::default(), &mut control)
            .expect("uncached validation");

        // Assert
        assert_eq!(first, second);
        assert_eq!(second, uncached);
        assert!(matches!(first, ValidationOutcome::Invalid(_)));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn compiled_schema_cache_evicts_oldest_entries_at_its_capacity() {
        // Arrange
        let cache = CompiledSchemaCache::default();
        let value = json!(1);
        let mut control = || Ok(());

        // Act
        for index in 0..129 {
            let schema = json!({"const": index});
            let _ = SchemaSource::Inline(&schema).validate(&value, &cache, &mut control);
        }

        // Assert
        assert_eq!(cache.len(), 128);
    }

    #[test]
    fn bounded_validator_reports_typed_instance_and_step_limits() {
        // Arrange
        let schema = json!({"type":"string"});
        let limits = SchemaLimits {
            max_instance_bytes: 1,
            ..SchemaLimits::default()
        };
        let validator = SchemaValidator::compile_value(&schema, limits).expect("compiles");

        // Act
        let oversized = validator.validate_report(&json!("large"));
        let limits = SchemaLimits {
            max_validation_steps: 0,
            ..SchemaLimits::default()
        };
        let step_limited = SchemaValidator::compile_value(&schema, limits)
            .expect("compiles")
            .validate_report(&json!("x"));

        // Assert
        assert_eq!(oversized, Err(SchemaValidationError::InstanceTooLarge));
        assert_eq!(step_limited, Err(SchemaValidationError::StepBudgetExceeded));
    }
}
