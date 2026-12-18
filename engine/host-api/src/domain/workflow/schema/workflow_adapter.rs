use serde_json::Value;

use crate::domain::error::ValidationIssue;
use crate::domain::utils::JsonMap;
use crate::json_schema::{self, SchemaIssue};

pub use crate::json_schema::{SchemaLimits, SchemaMode, SchemaViolation};

#[derive(Clone, Debug, PartialEq)]
pub struct SchemaValidator {
    inner: json_schema::SchemaValidator,
}

impl SchemaValidator {
    pub fn compile(schema: &JsonMap, limits: SchemaLimits) -> Result<Self, Vec<ValidationIssue>> {
        json_schema::SchemaValidator::compile(schema, limits)
            .map(|inner| Self { inner })
            .map_err(SchemaIssueAdapter::map)
    }

    pub fn mode(&self) -> SchemaMode {
        self.inner.mode()
    }

    pub fn with_mode(mut self, mode: SchemaMode) -> Self {
        self.inner = self.inner.with_mode(mode);
        self
    }

    pub fn limits(&self) -> SchemaLimits {
        self.inner.limits()
    }

    pub fn coerce_and_validate(&self, value: &Value) -> Result<Value, SchemaViolation> {
        self.inner.coerce_and_validate(value)
    }

    pub fn validate(&self, value: &Value) -> Result<(), SchemaViolation> {
        self.inner.validate(value)
    }

    pub fn validate_with_mode(
        &self,
        value: &Value,
        mode: SchemaMode,
    ) -> Result<(), SchemaViolation> {
        self.inner.validate_with_mode(value, mode)
    }

    pub fn coerce_and_validate_with_mode(
        &self,
        value: &Value,
        mode: SchemaMode,
    ) -> Result<Value, SchemaViolation> {
        self.inner.coerce_and_validate_with_mode(value, mode)
    }

    pub fn validate_schema_document(schema: &JsonMap) -> Result<(), Vec<ValidationIssue>> {
        json_schema::SchemaValidator::validate_schema_document(schema)
            .map_err(SchemaIssueAdapter::map)
    }

    pub fn validate_instance(
        schema: &JsonMap,
        instance: &Value,
        base_path: &str,
    ) -> Vec<ValidationIssue> {
        SchemaIssueAdapter::map(json_schema::SchemaValidator::validate_instance(
            schema, instance, base_path,
        ))
    }
}

impl From<SchemaIssue> for ValidationIssue {
    fn from(issue: SchemaIssue) -> Self {
        Self::error(issue.pointer, issue.code, issue.message)
    }
}

struct SchemaIssueAdapter;

impl SchemaIssueAdapter {
    fn map(issues: Vec<SchemaIssue>) -> Vec<ValidationIssue> {
        issues.into_iter().map(ValidationIssue::from).collect()
    }
}
