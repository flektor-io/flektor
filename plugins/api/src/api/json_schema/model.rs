use std::collections::HashMap;

use regex_lite::Regex;
use serde_json::Value;

/// Maximum accepted nesting depth while compiling a schema.
pub const MAX_SCHEMA_DEPTH: usize = 64;
/// Maximum serialized byte size accepted for a schema document.
pub const MAX_SCHEMA_BYTES: usize = 1024 * 1024;
/// Maximum nesting depth while resolving local schema references.
pub const MAX_REF_DEPTH: usize = 16;
/// Maximum serialized byte size accepted for a JSON instance.
pub const MAX_INSTANCE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum validation work units for one JSON instance.
pub const MAX_VALIDATION_STEPS: usize = 1_000_000;
/// Maximum diagnostics retained for one validation report.
pub const MAX_SCHEMA_ERRORS: usize = 32;

/// Selects whether instance validation violations are enforced or observed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchemaMode {
    #[default]
    /// Return validation diagnostics without requiring the instance to pass.
    Observe,
    /// Treat any validation diagnostic as a failed validation.
    Enforce,
}

/// Bounds recursive schema compilation and retained validator data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SchemaLimits {
    /// Maximum schema nesting accepted during compilation.
    pub max_depth: usize,
    /// Maximum number of properties in one object schema.
    pub max_properties: usize,
    /// Maximum number of values in one enum constraint.
    pub max_enum_values: usize,
    /// Maximum number of bytes in a regular expression pattern.
    pub max_pattern_len: usize,
    /// Maximum serialized schema size in bytes.
    pub max_schema_bytes: usize,
    /// Maximum local `$ref` traversal depth.
    pub max_ref_depth: usize,
    /// Maximum serialized instance size in bytes.
    pub max_instance_bytes: usize,
    /// Maximum validation work units per instance.
    pub max_validation_steps: usize,
    /// Maximum retained diagnostics per validation report.
    pub max_errors: usize,
}

impl Default for SchemaLimits {
    fn default() -> Self {
        Self {
            max_depth: MAX_SCHEMA_DEPTH,
            max_properties: 256,
            max_enum_values: 128,
            max_pattern_len: 512,
            max_schema_bytes: MAX_SCHEMA_BYTES,
            max_ref_depth: MAX_REF_DEPTH,
            max_instance_bytes: MAX_INSTANCE_BYTES,
            max_validation_steps: MAX_VALIDATION_STEPS,
            max_errors: MAX_SCHEMA_ERRORS,
        }
    }
}

/// Describes the first instance rule that a compiled schema rejects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaViolation {
    /// JSON Pointer to the schema or instance location associated with the violation.
    pub pointer: String,
    /// Stable name of the profile rule that rejected the value.
    pub rule: &'static str,
    /// Human-readable explanation that does not include the rejected value.
    pub detail: String,
}

/// Bounded diagnostics produced by validating one JSON instance.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchemaValidationReport {
    /// Validation violations retained up to the configured error limit.
    pub violations: Vec<SchemaViolation>,
    /// Whether additional violations were omitted after reaching the configured limit.
    pub truncated: bool,
}

impl SchemaValidationReport {
    /// Reports whether the instance satisfied the compiled schema.
    pub fn is_valid(&self) -> bool {
        self.violations.is_empty() && !self.truncated
    }
}

/// Identifies why a bounded schema validation could not finish normally.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchemaValidationError {
    /// The JSON instance exceeded its configured size limit.
    InstanceTooLarge,
    /// Validation exhausted the configured work budget.
    StepBudgetExceeded,
    /// The validation control callback requested cancellation.
    Cancelled,
    /// The validation control callback reported that its deadline elapsed.
    DeadlineExceeded,
}

/// Compiles the supported Flektor profile and validates JSON instances against it.
#[derive(Clone, Debug)]
pub struct SchemaValidator {
    pub(crate) compiled: Value,
    pub(crate) limits: SchemaLimits,
    pub(crate) mode: SchemaMode,
    pub(crate) patterns: Vec<(String, Regex)>,
    pub(crate) pattern_index: HashMap<String, usize>,
}
