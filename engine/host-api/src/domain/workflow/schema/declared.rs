use crate::domain::error::ValidationIssue;
use crate::domain::workflow::WorkflowDocument;

use super::{SchemaLimits, SchemaValidator};

impl SchemaValidator {
    pub fn validate_declared_schemas(document: &WorkflowDocument) -> Vec<ValidationIssue> {
        let mut issues = Vec::new();
        if let Some(schema) = document.workflow.input_schema.as_ref()
            && let Err(schema_issues) = Self::compile(schema, SchemaLimits::default())
        {
            issues.extend(Self::prefix_schema_issues(
                schema_issues,
                "workflow.input_schema",
            ));
        }
        for (index, node) in document.nodes.iter().enumerate() {
            if let Some(schema) = node.output_schema.as_ref()
                && let Err(schema_issues) = Self::compile(schema, SchemaLimits::default())
            {
                issues.extend(Self::prefix_schema_issues(
                    schema_issues,
                    &format!("nodes[{index}].output_schema"),
                ));
            }
        }
        for (moment, hook) in document.hooks.iter() {
            if let Some(schema) = hook.output_schema.as_ref()
                && let Err(schema_issues) = Self::compile(schema, SchemaLimits::default())
            {
                issues.extend(Self::prefix_schema_issues(
                    schema_issues,
                    &(format!("hooks.{moment:?}").to_ascii_lowercase() + ".output_schema"),
                ));
            }
        }
        for (index, function) in document.functions.iter().enumerate() {
            if let Some(schemas) = &function.args_schema {
                for (argument_index, schema) in schemas.iter().enumerate() {
                    issues.extend(Self::validate_function_schema(
                        schema,
                        &format!("functions[{index}].argsSchema[{argument_index}]"),
                    ));
                }
            }
            if let Some(schema) = &function.result_schema {
                issues.extend(Self::validate_function_schema(
                    schema,
                    &format!("functions[{index}].resultSchema"),
                ));
            }
        }
        issues
    }

    fn validate_function_schema(schema: &serde_json::Value, path: &str) -> Vec<ValidationIssue> {
        match schema {
            serde_json::Value::Bool(_) => Vec::new(),
            serde_json::Value::Object(schema) => Self::validate_schema_document(schema)
                .err()
                .map(|issues| Self::prefix_schema_issues(issues, path))
                .unwrap_or_default(),
            _ => vec![ValidationIssue::error(
                path,
                "invalid_schema",
                "function schemas must be JSON Schema objects or booleans",
            )],
        }
    }

    fn prefix_schema_issues(issues: Vec<ValidationIssue>, prefix: &str) -> Vec<ValidationIssue> {
        issues
            .into_iter()
            .map(|mut issue| {
                issue.path = format!("{prefix}.{}", issue.path.trim_start_matches("schema."));
                issue
            })
            .collect()
    }
}
