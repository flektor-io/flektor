use flektor_plugin_sdk::json_schema::SchemaLimits;
use flektor_contracts::domain::workflow::graph::{
    ComparisonOptions, DefinitionDiff, DefinitionDiffError, DiffEdge,
};
use serde_json::Map;

const COMPARISON_SCHEMA_VERSION: &str = "1";
const DEFAULT_MAX_COMPARISON_CHANGES: usize = 500;
const MAX_COMPARISON_CHANGES: usize = 10_000;
const REDACTED_COMPARISON_VALUE: &str = "[REDACTED]";
const WORKFLOW_ID_MISMATCH_CODE: &str = "WORKFLOW_ID_MISMATCH";

/// Options for the cross-SDK semantic definition comparison.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ComparisonRequestOptions {
    /// Detect a removed and added node as a rename when their identities match.
    pub detect_renames: bool,
    /// Include changed values in the result. Sensitive paths remain redacted.
    pub include_values: bool,
    /// Paths whose values must remain redacted when values are included.
    pub sensitive_paths: BTreeSet<String>,
    /// Maximum number of detailed changes to return, up to 10,000.
    pub max_changes: usize,
}
impl Default for ComparisonRequestOptions {
    fn default() -> Self {
        Self {
            detect_renames: true,
            include_values: false,
            sensitive_paths: BTreeSet::new(),
            max_changes: DEFAULT_MAX_COMPARISON_CHANGES,
        }
    }
}

/// A bounded semantic comparison result with its result-schema version.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "camelCase")]
pub struct DefinitionComparison {
    /// Version of the serialized comparison result.
    pub schema_version: String,
    /// Whether the detailed `diff.changes` list was truncated.
    pub truncated: bool,
    /// Domain semantic comparison, using the stable serialized domain shape.
    pub diff: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum DefinitionComparisonErrorKind {
    InvalidBaseDocument,
    InvalidTargetDocument,
    InputTooLarge,
    InvalidOptions,
    WorkflowIdMismatch,
    ComparisonFailed,
}

/// A typed error returned while parsing or comparing authoring documents.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DefinitionComparisonError {
    kind: DefinitionComparisonErrorKind,
    report: Option<Report>,
}

impl DefinitionComparisonError {
    fn new(kind: DefinitionComparisonErrorKind) -> Self {
        Self { kind, report: None }
    }

    fn with_report(kind: DefinitionComparisonErrorKind, report: Report) -> Self {
        Self {
            kind,
            report: Some(report),
        }
    }

    /// Returns the stable error code for this comparison failure.
    pub fn code(&self) -> &'static str {
        match self.kind {
            DefinitionComparisonErrorKind::InvalidBaseDocument
            | DefinitionComparisonErrorKind::InvalidTargetDocument
            | DefinitionComparisonErrorKind::ComparisonFailed => "INVALID_WORKFLOW",
            DefinitionComparisonErrorKind::InputTooLarge => "RESOURCE_LIMIT_EXCEEDED",
            DefinitionComparisonErrorKind::InvalidOptions => "INVALID_INPUT",
            DefinitionComparisonErrorKind::WorkflowIdMismatch => WORKFLOW_ID_MISMATCH_CODE,
        }
    }

    /// Returns the parse diagnostics when an input document was invalid.
    pub fn report(&self) -> Option<&Report> {
        self.report.as_ref()
    }

    /// Returns a value-free message suitable for logs and external boundaries.
    pub fn message(&self) -> &'static str {
        match self.kind {
            DefinitionComparisonErrorKind::InvalidBaseDocument => {
                "Base workflow document is invalid"
            }
            DefinitionComparisonErrorKind::InvalidTargetDocument => {
                "Target workflow document is invalid"
            }
            DefinitionComparisonErrorKind::InputTooLarge => {
                "Workflow comparison input exceeds the configured size limit"
            }
            DefinitionComparisonErrorKind::InvalidOptions => {
                "Workflow comparison options are invalid"
            }
            DefinitionComparisonErrorKind::WorkflowIdMismatch => {
                "Base and target workflow IDs must match"
            }
            DefinitionComparisonErrorKind::ComparisonFailed => {
                "Workflow definitions could not be compared"
            }
        }
    }
}

impl Display for DefinitionComparisonError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.message())
    }
}

impl StdError for DefinitionComparisonError {}

/// Compares two JSON or YAML authoring documents using Flektor's domain diff.
///
/// The function enforces the authoring input-size bound before parsing, redacts
/// changed values by default, and returns the detailed changes in a versioned
/// result envelope. `include_values` opts into values, while `sensitive_paths`
/// continue to be redacted by the domain comparison.
pub fn compare_definitions(
    base: &str,
    target: &str,
    options: &ComparisonRequestOptions,
) -> Result<DefinitionComparison, DefinitionComparisonError> {
    let max_input_bytes = SchemaLimits::default().max_instance_bytes;
    if base.len() > max_input_bytes || target.len() > max_input_bytes {
        return Err(DefinitionComparisonError::new(
            DefinitionComparisonErrorKind::InputTooLarge,
        ));
    }
    if options.max_changes > MAX_COMPARISON_CHANGES {
        return Err(DefinitionComparisonError::new(
            DefinitionComparisonErrorKind::InvalidOptions,
        ));
    }

    let base_workflow = Workflow::parse(base.as_bytes()).map_err(|report| {
        DefinitionComparisonError::with_report(
            DefinitionComparisonErrorKind::InvalidBaseDocument,
            report,
        )
    })?;
    let target_workflow = Workflow::parse(target.as_bytes()).map_err(|report| {
        DefinitionComparisonError::with_report(
            DefinitionComparisonErrorKind::InvalidTargetDocument,
            report,
        )
    })?;
    let base = AuthoringConverter::convert(base_workflow.workflow())
        .map_err(|_| DefinitionComparisonError::new(DefinitionComparisonErrorKind::ComparisonFailed))?;
    let target = AuthoringConverter::convert(target_workflow.workflow())
        .map_err(|_| DefinitionComparisonError::new(DefinitionComparisonErrorKind::ComparisonFailed))?;
    let comparison_options = ComparisonOptions {
        detect_renames: options.detect_renames,
        redact_sensitive_values: options.include_values,
        sensitive_paths: options.sensitive_paths.clone(),
    };
    let mut diff = DefinitionDiff::compare_with_options(&base, &target, &comparison_options)
        .map_err(|error| match error {
            DefinitionDiffError::WorkflowIdMismatch { .. } => {
                DefinitionComparisonError::new(DefinitionComparisonErrorKind::WorkflowIdMismatch)
            }
            _ => DefinitionComparisonError::new(DefinitionComparisonErrorKind::ComparisonFailed),
        })?;

    let truncated = diff.changes.len() > options.max_changes;
    diff.changes.truncate(options.max_changes);
    if !options.include_values {
        redact_diff_values(&mut diff);
    } else {
        redact_sensitive_edge_values(&mut diff.edges_added, &options.sensitive_paths);
        redact_sensitive_edge_values(&mut diff.edges_removed, &options.sensitive_paths);
    }
    let diff = serde_json::to_value(diff)
        .map_err(|_| DefinitionComparisonError::new(DefinitionComparisonErrorKind::ComparisonFailed))?;

    Ok(DefinitionComparison {
        schema_version: COMPARISON_SCHEMA_VERSION.to_owned(),
        truncated,
        diff,
    })
}

fn redact_diff_values(diff: &mut DefinitionDiff) {
    for change in &mut diff.changes {
        change.message = format!("{} changed", change.path);
        redact_optional_value(&mut change.before);
        redact_optional_value(&mut change.after);
    }
    for edge in diff.edges_added.iter_mut().chain(&mut diff.edges_removed) {
        if let Some(condition) = &mut edge.condition {
            redact_map(condition);
        }
    }
}

fn redact_optional_value(value: &mut Option<Value>) {
    if value.is_some() {
        *value = Some(Value::String(REDACTED_COMPARISON_VALUE.to_owned()));
    }
}

fn redact_map(values: &mut Map<String, Value>) {
    for value in values.values_mut() {
        redact_json_value(value);
    }
}

fn redact_json_value(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(redact_json_value),
        Value::Object(items) => items.values_mut().for_each(redact_json_value),
        _ => *value = Value::String(REDACTED_COMPARISON_VALUE.to_owned()),
    }
}

fn redact_sensitive_edge_values(edges: &mut [DiffEdge], sensitive_paths: &BTreeSet<String>) {
    for edge in edges {
        let Some(condition) = &mut edge.condition else {
            continue;
        };
        let path = format!("edges.{}.{}.condition", edge.source, edge.target);
        for (key, value) in condition {
            redact_sensitive_value(value, &format!("{path}.{}", camel_key(key)), sensitive_paths);
        }
    }
}

fn redact_sensitive_value(value: &mut Value, path: &str, sensitive_paths: &BTreeSet<String>) {
    let is_sensitive = sensitive_paths.iter().any(|pattern| {
        let pattern = pattern.trim_end_matches(".*");
        path == pattern || path.starts_with(&format!("{pattern}."))
    });
    if is_sensitive {
        *value = Value::String(REDACTED_COMPARISON_VALUE.to_owned());
        return;
    }
    match value {
        Value::Object(object) => {
            for (key, child) in object {
                redact_sensitive_value(child, &format!("{path}.{}", camel_key(key)), sensitive_paths);
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter_mut().enumerate() {
                redact_sensitive_value(child, &format!("{path}[{index}]"), sensitive_paths);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn camel_key(value: &str) -> String {
    let mut result = String::with_capacity(value.len());
    let mut uppercase = false;
    for character in value.chars() {
        if character == '_' {
            uppercase = true;
        } else if uppercase {
            result.extend(character.to_uppercase());
            uppercase = false;
        } else {
            result.push(character);
        }
    }
    result
}

#[cfg(test)]
mod comparison_tests {
    use flektor_plugin_sdk::json_schema::SchemaLimits;
    use super::{ComparisonRequestOptions, compare_definitions};
    use std::collections::BTreeSet;
    use serde::Deserialize;
    use serde_json::{Value, json};

    #[derive(Deserialize)]
    struct ComparisonCase {
        id: String,
        base: Value,
        target: Value,
        #[serde(default)]
        options: ComparisonRequestOptions,
        #[serde(default)]
        expected: Option<Value>,
    }

    #[derive(Deserialize)]
    struct ComparisonCorpus {
        cases: Vec<ComparisonCase>,
    }

    #[test]
    fn shared_comparison_corpus_is_bounded_redacted_and_deterministic() {
        let corpus: ComparisonCorpus = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/authoring-definition-diff.json"
        ))
        .expect("definition comparison corpus");
        assert_eq!(corpus.cases.len(), 13);

        for case in corpus.cases {
            let base = serde_json::to_string(&case.base).expect("base document JSON");
            let target = serde_json::to_string(&case.target).expect("target document JSON");
            let result = compare_definitions(&base, &target, &case.options)
                .unwrap_or_else(|error| panic!("comparison fixture {}: {error}", case.id));
            let encoded = serde_json::to_value(result).expect("comparison JSON");
            if let Some(expected) = &case.expected {
                assert_eq!(&encoded, expected, "fixture {}", case.id);
            }
            assert_eq!(encoded["schemaVersion"], "1", "fixture {}", case.id);
            assert!(encoded["diff"]["changes"].as_array().is_some());
            assert!(
                encoded["diff"]["changes"].as_array().expect("changes").len()
                    <= case.options.max_changes,
                "fixture {} exceeded its change limit",
                case.id
            );
            if case.id == "unchanged" {
                assert_eq!(encoded["diff"]["changed"], false);
                assert_eq!(encoded["diff"]["changes"], json!([]));
            }
            if case.id == "truncated-change-list" {
                assert_eq!(encoded["truncated"], true);
            }
            if case.id == "sensitive-path-with-values-enabled" {
                let serialized = encoded.to_string();
                assert!(!serialized.contains("PRIVATE_BASE"), "{serialized}");
                assert!(!serialized.contains("PRIVATE_TARGET"), "{serialized}");
                assert!(serialized.contains("[REDACTED]"));
            }
            if case.id == "default-redaction" {
                let serialized = encoded.to_string();
                assert!(!serialized.contains("PRIVATE_BASE_SENTINEL"), "{serialized}");
                assert!(!serialized.contains("PRIVATE_TARGET_SENTINEL"), "{serialized}");
                assert!(serialized.contains("[REDACTED]"));
            }
        }
    }

    #[test]
    fn mismatched_workflow_ids_return_the_stable_value_free_code() {
        let base = r#"{"apiVersion":"1.0.0","workflow":{"id":"private-a","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping"}]}"#;
        let target = r#"{"apiVersion":"1.0.0","workflow":{"id":"private-b","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping"}]}"#;
        let error = compare_definitions(base, target, &ComparisonRequestOptions::default())
            .expect_err("workflow ID mismatch");
        assert_eq!(error.code(), "WORKFLOW_ID_MISMATCH");
        assert_eq!(error.message(), "Base and target workflow IDs must match");
        assert!(!error.to_string().contains("private-"));
    }

    #[test]
    fn edge_condition_values_are_redacted_by_default_and_at_sensitive_paths() {
        let base = r#"{"apiVersion":"1.0.0","workflow":{"id":"orders","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping"},{"id":"finish","operation":"core.mapping"}]}"#;
        let target = r#"{"apiVersion":"1.0.0","workflow":{"id":"orders","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping"},{"id":"finish","operation":"core.mapping"}],"edges":[{"from":"start","to":"finish","when":{"secret":"PRIVATE_EDGE_SENTINEL"}}]}"#;

        let default = compare_definitions(base, target, &ComparisonRequestOptions::default())
            .expect("default edge redaction");
        let default = serde_json::to_value(default).expect("default comparison JSON");
        assert!(!default.to_string().contains("PRIVATE_EDGE_SENTINEL"));
        assert_eq!(
            default["diff"]["edgesAdded"][0]["condition"]["secret"],
            "[REDACTED]"
        );

        let options = ComparisonRequestOptions {
            include_values: true,
            sensitive_paths: BTreeSet::from(["edges.start.finish.condition.secret".to_owned()]),
            ..ComparisonRequestOptions::default()
        };
        let comparison = compare_definitions(base, target, &options)
            .expect("sensitive edge path redaction");
        let comparison = serde_json::to_value(comparison).expect("sensitive comparison JSON");
        let encoded = comparison.to_string();
        assert!(!encoded.contains("PRIVATE_EDGE_SENTINEL"));
        assert_eq!(
            comparison["diff"]["edgesAdded"][0]["condition"]["secret"],
            "[REDACTED]"
        );
        assert_eq!(
            comparison["diff"]["changes"][0]["after"]["condition"]["secret"],
            "[REDACTED]"
        );
    }

    #[test]
    fn comparison_checks_input_and_option_limits_before_work() {
        let document = r#"{"apiVersion":"1.0.0","workflow":{"id":"orders","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping"}]}"#;
        let oversized = format!(
            "{}{}",
            document,
            " ".repeat(SchemaLimits::default().max_instance_bytes + 1)
        );
        let too_large = compare_definitions(
            &oversized,
            document,
            &ComparisonRequestOptions::default(),
        )
        .expect_err("oversized input");
        assert_eq!(too_large.code(), "RESOURCE_LIMIT_EXCEEDED");

        let invalid_options = ComparisonRequestOptions {
            max_changes: 10_001,
            ..ComparisonRequestOptions::default()
        };
        let invalid = compare_definitions(document, document, &invalid_options)
            .expect_err("oversized result limit");
        assert_eq!(invalid.code(), "INVALID_INPUT");
    }
}
