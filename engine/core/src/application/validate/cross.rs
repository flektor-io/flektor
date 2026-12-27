use serde_json::Value;
use std::collections::BTreeSet;
use std::iter::Peekable;
use std::mem::take as MemTake;
use std::str::Chars;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::{IssueCollector, ValidationIssue};
use crate::domain::node::NodeDefinition;
use crate::domain::utils::JsonMap;
use crate::expressions::{AtReference, ReferenceKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lookup {
    Found,
    Missing { closed: bool },
    Unknown,
    Structural,
}

pub(super) struct CrossSchemaValidator;

#[derive(Default)]
struct ReferenceCounts {
    checked: usize,
    not_checkable: usize,
}

impl CrossSchemaValidator {
    pub(super) fn collect(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        registry: &dyn OperatorRegistry,
    ) {
        Self::collect_scoped_impl(out, nodes, registry, None);
    }

    pub(super) fn collect_scoped(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        registry: &dyn OperatorRegistry,
        selected: &BTreeSet<String>,
    ) {
        Self::collect_scoped_impl(out, nodes, registry, Some(selected));
    }

    pub(super) fn stats(
        nodes: &[NodeDefinition],
        registry: &dyn OperatorRegistry,
        selected: &BTreeSet<String>,
    ) -> (usize, usize) {
        let mut discarded = IssueCollector::new();
        let (checked, not_checkable) =
            Self::collect_scoped_impl(&mut discarded, nodes, registry, Some(selected));
        (checked, not_checkable)
    }

    pub(super) fn summary_counts(issues: &[ValidationIssue]) -> (usize, usize) {
        let Some(message) = issues
            .iter()
            .find(|issue| issue.code == "cross_schema_summary")
            .map(|issue| issue.message.as_str())
        else {
            return (0, 0);
        };
        let Some(message) = message.strip_prefix("cross-schema validation checked ") else {
            return (0, 0);
        };
        let Some((checked, not_checkable)) = message.split_once(" reference(s); ") else {
            return (0, 0);
        };
        let Some(not_checkable) = not_checkable.strip_suffix(" reference(s) were not checkable")
        else {
            return (0, 0);
        };
        (
            checked.parse().unwrap_or_default(),
            not_checkable.parse().unwrap_or_default(),
        )
    }

    fn collect_scoped_impl(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        registry: &dyn OperatorRegistry,
        selected: Option<&BTreeSet<String>>,
    ) -> (usize, usize) {
        let mut counts = ReferenceCounts::default();

        for (index, node) in nodes.iter().enumerate() {
            if selected.is_some_and(|selected| !selected.contains(&node.id)) {
                continue;
            }

            let input = Value::Object(node.input.clone());
            let path = format!("nodes[{index}].input");
            Self::walk_references(&input, None, &path, nodes, registry, out, &mut counts);
        }

        if counts.checked > 0 || counts.not_checkable > 0 {
            out.info(
            "definition",
            "cross_schema_summary",
            format!(
                "cross-schema validation checked {} reference(s); {} reference(s) were not checkable",
                counts.checked, counts.not_checkable
            ),
        );
        }

        (counts.checked, counts.not_checkable)
    }

    fn walk_references(
        value: &Value,
        expected: Option<&str>,
        path: &str,
        nodes: &[NodeDefinition],
        registry: &dyn OperatorRegistry,
        out: &mut IssueCollector,
        counts: &mut ReferenceCounts,
    ) {
        if let Value::String(reference) = value {
            Self::resolve_node_reference(reference, expected, path, nodes, registry, out, counts);
            return;
        }

        match value {
            Value::Object(object) => {
                if let Some((operator, operands, expected)) = Self::operator_expression(object) {
                    for (index, operand) in operands.into_iter().enumerate() {
                        Self::walk_references(
                            operand,
                            Some(expected),
                            &format!("{path}.{operator}[{index}]"),
                            nodes,
                            registry,
                            out,
                            counts,
                        );
                    }
                    return;
                }
                for (key, child) in object {
                    Self::walk_references(
                        child,
                        None,
                        &format!("{path}.{key}"),
                        nodes,
                        registry,
                        out,
                        counts,
                    );
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    Self::walk_references(
                        child,
                        expected,
                        &format!("{path}[{index}]"),
                        nodes,
                        registry,
                        out,
                        counts,
                    );
                }
            }
            _ => {}
        }
    }

    fn resolve_node_reference(
        reference: &str,
        expected: Option<&str>,
        path: &str,
        nodes: &[NodeDefinition],
        registry: &dyn OperatorRegistry,
        out: &mut IssueCollector,
        counts: &mut ReferenceCounts,
    ) {
        let Ok(parsed) = AtReference::parse(reference) else {
            return;
        };
        if parsed.kind != ReferenceKind::NodeOutput {
            return;
        }
        let (Some(node), Some(json_path)) = (parsed.node, parsed.json_path.as_deref()) else {
            return;
        };
        let Some(source) = nodes.iter().find(|source_node| source_node.id == node) else {
            return;
        };
        let descriptor = if source.output_schema.is_none() {
            registry
                .descriptor_for(&source.execution_kind())
                .filter(|descriptor| !descriptor.output_schema.is_empty())
        } else {
            None
        };
        let schema = source.output_schema.as_ref().or_else(|| {
            descriptor
                .as_ref()
                .map(|descriptor| &descriptor.output_schema)
        });
        let Some(schema) = schema else {
            counts.not_checkable += 1;
            out.info(
                path,
                "cross_schema_uncheckable",
                format!(
                    "output of node '{node}' has no declared schema; reference was not checkable"
                ),
            );
            return;
        };

        match Self::lookup_schema(schema, json_path) {
            Lookup::Found => {
                counts.checked += 1;
                if let Some(expected) = expected {
                    Self::check_type(schema, json_path, expected, path, out);
                }
            }
            Lookup::Missing { closed } => {
                counts.checked += 1;
                let (severity, code) = if closed {
                    ("error", "cross_schema_missing_closed")
                } else {
                    ("warning", "cross_schema_missing_open")
                };
                let message =
                    format!("output field '{json_path}' is not declared by node '{node}'");
                if severity == "error" {
                    out.error(path, code, message);
                } else {
                    out.warning(path, code, message);
                }
            }
            Lookup::Unknown => {
                counts.not_checkable += 1;
                out.info(
                path,
                "cross_schema_uncheckable",
                format!(
                    "output path '{json_path}' of node '{node}' cannot be checked with the declared schema"
                ),
            );
            }
            Lookup::Structural => {
                counts.checked += 1;
                out.error(
                path,
                "cross_schema_structural_mismatch",
                format!(
                    "output path '{json_path}' of node '{node}' indexes a value with incompatible structure"
                ),
            );
            }
        }
    }

    fn operator_expression(object: &JsonMap) -> Option<(&str, Vec<&Value>, &'static str)> {
        if object.len() != 1 {
            return None;
        }
        let (operator, operands) = object.iter().next()?;
        let expected = Self::expected_for_operator(operator)?;
        let operands = match operands {
            Value::Array(items) => items.iter().collect::<Vec<_>>(),
            value => vec![value],
        };
        Some((operator, operands, expected))
    }

    fn expected_for_operator(operator: &str) -> Option<&'static str> {
        match operator.to_ascii_lowercase().as_str() {
            "$lt" | "$gt" | "$lte" | "$gte" | "$tonumber" | "$add" | "$sub" | "$mul" | "$div" => {
                Some("numeric")
            }
            "$upper" | "$lower" | "$replace" | "$contains" | "$split" | "$trim" => Some("string"),
            "$length" | "$first" | "$last" | "$map" => Some("array_or_string"),
            "$merge" => Some("object"),
            _ => None,
        }
    }
}

enum SchemaRef<'a> {
    Map(&'a JsonMap),
    Value(&'a Value),
}

impl<'a> SchemaRef<'a> {
    fn object(self) -> Option<&'a JsonMap> {
        match self {
            Self::Map(map) => Some(map),
            Self::Value(value) => value.as_object(),
        }
    }
}

impl CrossSchemaValidator {
    fn lookup_schema(schema: &JsonMap, path: &str) -> Lookup {
        let mut current = SchemaRef::Map(schema);
        for token in Self::schema_tokens(path) {
            match Self::lookup_token(current, &token) {
                Ok(next) => current = next,
                Err(lookup) => return lookup,
            }
        }
        Lookup::Found
    }

    fn lookup_token<'a>(current: SchemaRef<'a>, token: &str) -> Result<SchemaRef<'a>, Lookup> {
        let Some(object) = current.object() else {
            return Err(Lookup::Unknown);
        };
        if token.starts_with('[') {
            if object.get("type").and_then(Value::as_str) != Some("array") {
                return Err(if object.get("type").is_some() {
                    Lookup::Structural
                } else {
                    Lookup::Unknown
                });
            }
            let Some(items) = object.get("items") else {
                return Err(Lookup::Unknown);
            };
            return Ok(SchemaRef::Value(items));
        }
        let is_object = object.get("type").and_then(Value::as_str) == Some("object")
            || object.contains_key("properties");
        if !is_object {
            return Err(if object.get("type").is_some() {
                Lookup::Structural
            } else {
                Lookup::Unknown
            });
        }
        if let Some(properties) = object.get("properties").and_then(Value::as_object)
            && let Some(next) = properties.get(token)
        {
            return Ok(SchemaRef::Value(next));
        }
        Err(Lookup::Missing {
            closed: object.get("additionalProperties").and_then(Value::as_bool) == Some(false),
        })
    }

    fn check_type(
        schema: &JsonMap,
        path: &str,
        expected: &str,
        issue_path: &str,
        out: &mut IssueCollector,
    ) {
        let Some(schema) = Self::schema_at(schema, path) else {
            return;
        };
        let Some(actual) = schema.get("type").and_then(Value::as_str) else {
            return;
        };
        let compatible = match expected {
            "numeric" => matches!(actual, "number" | "integer" | "string"),
            "string" => actual == "string",
            "array_or_string" => matches!(actual, "array" | "string"),
            "object" => actual == "object",
            _ => true,
        };
        if !compatible {
            out.error(
                issue_path,
                "cross_schema_type_mismatch",
                format!(
                    "reference '{path}' has type '{actual}', incompatible with '{expected}' use"
                ),
            );
        }
    }

    fn schema_at<'a>(schema: &'a JsonMap, path: &str) -> Option<&'a JsonMap> {
        let mut current = SchemaRef::Map(schema);
        for token in Self::schema_tokens(path) {
            current = Self::schema_step(current, &token)?;
        }
        current.object()
    }

    fn schema_step<'a>(current: SchemaRef<'a>, token: &str) -> Option<SchemaRef<'a>> {
        let object = current.object()?;
        if token.starts_with('[') {
            Some(SchemaRef::Value(object.get("items")?))
        } else {
            Some(SchemaRef::Value(object.get("properties")?.get(token)?))
        }
    }

    fn schema_tokens(path: &str) -> Vec<String> {
        let mut tokens = Vec::new();
        let mut chars = path.strip_prefix("$.").unwrap_or(path).chars().peekable();
        let mut current = String::new();
        while let Some(char) = chars.next() {
            match char {
                '.' => {
                    if !current.is_empty() {
                        tokens.push(MemTake(&mut current));
                    }
                }
                '[' => {
                    if !current.is_empty() {
                        tokens.push(MemTake(&mut current));
                    }
                    tokens.push(Self::read_bracket_index(&mut chars));
                }
                _ => current.push(char),
            }
        }
        if !current.is_empty() {
            tokens.push(current);
        }
        tokens
    }

    fn read_bracket_index(chars: &mut Peekable<Chars<'_>>) -> String {
        let mut index = String::from("[");
        for next in chars.by_ref() {
            index.push(next);
            if next == ']' {
                break;
            }
        }
        index
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::BuiltinRegistry;
    use crate::domain::workflow::WorkflowDocument;
    use crate::validate::cross::{CrossSchemaValidator, IssueCollector, Lookup};
    use serde_json::Value;
    use serde_json::json;

    fn test_document(value: &Value) -> WorkflowDocument {
        let mut root = value
            .as_object()
            .cloned()
            .expect("workflow document object");
        root.insert("api_version".into(), json!("1.0.0"));
        root.insert("workflow".into(), json!({"id": "cross"}));
        serde_json::from_value(Value::Object(root)).expect("workflow document")
    }

    #[test]
    fn closed_schema_missing_field_is_error_and_open_schema_is_warning() {
        // Arrange
        let source = json!({
            "id": "source",
            "operation": "custom",
            "input": {},
            "output_schema": {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "string"
                    }
                },
                "additionalProperties": false
            }
        });
        let consumer = json!({
            "id": "consumer",
            "operation": "custom",
            "input": {
                "id": "@node.source.output.typo"
            }
        });
        let document = test_document(&json!({"nodes": [source, consumer]}));
        let registry = BuiltinRegistry::new();
        let mut issues = IssueCollector::new();
        // Act
        CrossSchemaValidator::collect(&mut issues, &document.nodes, &registry);
        // Assert
        assert!(
            issues
                .as_slice()
                .iter()
                .any(|issue| issue.code == "cross_schema_missing_closed")
        );
    }

    #[test]
    fn type_mismatch_is_only_error_for_inequivalent_use() {
        // Arrange
        let source = json!({
            "id": "source",
            "operation": "custom",
            "input": {},
            "output_schema": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "array"
                    }
                },
                "additionalProperties": false
            }
        });
        let consumer = json!({
            "id": "consumer",
            "operation": "custom",
            "input": {
                "x": {
                    "$upper": "@node.source.output.name"
                }
            }
        });
        let document = test_document(&json!({"nodes": [source, consumer]}));
        let registry = BuiltinRegistry::new();
        let mut issues = IssueCollector::new();
        // Act
        CrossSchemaValidator::collect(&mut issues, &document.nodes, &registry);
        // Assert
        assert!(
            issues
                .as_slice()
                .iter()
                .any(|issue| issue.code == "cross_schema_type_mismatch")
        );
    }

    #[test]
    fn schema_tokens_support_array_paths() {
        // Arrange
        let schema = json!({"type":"object", "properties":{"items":{"type":"array", "items":{"type":"object", "properties":{"id":{"type":"string"}}}}}});

        // Act
        let lookup =
            CrossSchemaValidator::lookup_schema(schema.as_object().unwrap(), "$.items[0].id");

        // Assert
        assert_eq!(lookup, Lookup::Found);
    }
}
