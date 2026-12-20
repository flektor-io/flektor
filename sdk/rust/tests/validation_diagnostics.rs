use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::BTreeMap;

use flektor_core::application::semantic::{AuthoringWorkflow, ResourceLimits};
use flektor_sdk::{AuthoringProfile, Workflow};
use serde::Deserialize;
use serde_json::Value;

const CORPUS: &str = include_str!("../../../contracts/1.0.0/fixtures/validation-diagnostics.json");
const RULES: &str =
    include_str!("../../../contracts/1.0.0/fixtures/validation-diagnostics-rules.json");

#[derive(Deserialize)]
struct ValidationDiagnosticCorpus {
    cases: Vec<ValidationDiagnosticCase>,
}

#[derive(Deserialize)]
struct DiagnosticLocationRules {
    rules: Vec<DiagnosticLocationRule>,
}

#[derive(Deserialize)]
struct DiagnosticLocationRule {
    code: String,
    location: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ValidationDiagnosticCase {
    id: String,
    module: String,
    input: Value,
    #[serde(default)]
    raw_input: Option<String>,
    #[serde(default)]
    resource_limits: ResourceLimitOverrides,
    #[serde(default)]
    resolved_includes: CollectionsBTreeMap<String, Value>,
    #[serde(default)]
    merge_includes: bool,
    #[serde(default)]
    profile: Option<AuthoringProfile>,
    #[serde(default)]
    strict: bool,
    expected: Vec<ExpectedDiagnostic>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResourceLimitOverrides {
    max_document_bytes: Option<usize>,
    max_json_depth: Option<usize>,
    max_nodes: Option<usize>,
    max_edges: Option<usize>,
    max_fan_out: Option<usize>,
    max_diagnostics: Option<usize>,
}

impl ResourceLimitOverrides {
    fn apply(&self) -> ResourceLimits {
        let mut limits = ResourceLimits::default();
        if let Some(value) = self.max_document_bytes {
            limits.max_document_bytes = value;
        }
        if let Some(value) = self.max_json_depth {
            limits.max_json_depth = value;
        }
        if let Some(value) = self.max_nodes {
            limits.max_nodes = value;
        }
        if let Some(value) = self.max_edges {
            limits.max_edges = value;
        }
        if let Some(value) = self.max_fan_out {
            limits.max_fan_out = value;
        }
        if let Some(value) = self.max_diagnostics {
            limits.max_diagnostics = value;
        }
        limits
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedDiagnostic {
    code: String,
    severity: String,
    node: Option<String>,
    field: Option<String>,
    path: Option<String>,
    subject: Option<String>,
    suggestion: bool,
    #[serde(default)]
    suggestions: Vec<String>,
    docs: Option<String>,
}

struct DiagnosticQualityCheck;

impl DiagnosticQualityCheck {
    fn assert_graph_case(
        case: &ValidationDiagnosticCase,
        rules: &DiagnosticLocationRules,
    ) -> Result<(), String> {
        // Arrange
        let limits = case.resource_limits.apply();
        let bytes = match case.raw_input.as_deref() {
            Some(raw_input) => raw_input.as_bytes().to_vec(),
            None => serde_json::to_vec(&case.input)
                .map_err(|error| format!("{} input cannot serialize: {error}", case.id))?,
        };

        // Act
        let diagnostics = match AuthoringWorkflow::parse(&bytes, limits) {
            Err(diagnostics) => diagnostics,
            Ok(mut document) => {
                let mut diagnostics = if case.merge_includes {
                    let resolved = case
                        .resolved_includes
                        .iter()
                        .map(|(name, value)| {
                            let bytes = serde_json::to_vec(value).map_err(|error| {
                                format!("{} include {name} cannot serialize: {error}", case.id)
                            })?;
                            let document = AuthoringWorkflow::parse(&bytes, limits).map_err(
                                |diagnostics| {
                                    format!(
                                        "{} include {name} did not parse: {diagnostics:?}",
                                        case.id
                                    )
                                },
                            )?;
                            Ok((name.clone(), document))
                        })
                        .collect::<Result<BTreeMap<_, _>, String>>()?;
                    document.merge_resolved_includes(&resolved)
                } else {
                    Vec::new()
                };
                diagnostics.extend(document.validate(limits));
                diagnostics
            }
        };

        // Assert
        let mut matched = vec![false; diagnostics.len()];
        for expected in &case.expected {
            assert_eq!(expected.severity, "error", "{} severity", case.id);
            let index = diagnostics
                .iter()
                .enumerate()
                .find(|(index, diagnostic)| !matched[*index] && diagnostic.code == expected.code)
                .map(|(index, _)| index)
                .unwrap_or_else(|| {
                    panic!("{} is missing {}: {diagnostics:?}", case.id, expected.code)
                });
            matched[index] = true;
            let diagnostic = &diagnostics[index];
            assert_eq!(
                diagnostic.path,
                expected.path.as_deref().unwrap_or_default(),
                "{} path",
                case.id
            );
            if let Some(node) = &expected.node {
                assert_eq!(
                    diagnostic.subject.as_deref(),
                    Some(node.as_str()),
                    "{} node",
                    case.id
                );
            }
            let rule = rules
                .rules
                .iter()
                .find(|rule| rule.code == expected.code)
                .unwrap_or_else(|| {
                    panic!("{} has no location rule for {}", case.id, expected.code)
                });
            match rule.location.as_str() {
                "required" => {
                    assert_ne!(
                        diagnostic.path, "$",
                        "{} requires a location",
                        expected.code
                    );
                    assert!(
                        expected
                            .field
                            .as_ref()
                            .is_some_and(|field| diagnostic.path.ends_with(field))
                    );
                }
                "optional" => {
                    if let Some(field) = &expected.field {
                        assert!(diagnostic.path.ends_with(field));
                    }
                }
                "none" => {
                    assert_eq!(
                        diagnostic.path, "$",
                        "{} has no local location",
                        expected.code
                    );
                    assert!(expected.node.is_none());
                    assert!(expected.field.is_none());
                }
                location => panic!("{} has unsupported location rule {location}", expected.code),
            }
            assert_eq!(
                diagnostic.expected.is_some(),
                expected.suggestion,
                "{} suggestion",
                case.id
            );
            if expected.suggestion {
                let suggestion = diagnostic.expected.as_deref().unwrap_or_default();
                assert!(
                    !suggestion.trim().is_empty(),
                    "{} has empty remediation",
                    expected.code
                );
                assert!(
                    suggestion.len() >= 20,
                    "{} remediation is not actionable",
                    expected.code
                );
            }
            assert!(
                !diagnostic
                    .reference
                    .as_deref()
                    .unwrap_or_default()
                    .contains("USER_VALUE_SENTINEL")
            );
            assert!(
                !diagnostic
                    .expected
                    .as_deref()
                    .unwrap_or_default()
                    .contains("USER_VALUE_SENTINEL")
            );
            let serialized = serde_json::to_string(diagnostic)
                .map_err(|error| format!("{} diagnostic cannot serialize: {error}", case.id))?;
            assert!(!serialized.contains("USER_VALUE_SENTINEL"));
        }
        if case.strict {
            assert_eq!(
                matched.iter().filter(|matched| **matched).count(),
                diagnostics.len(),
                "{} has unexpected diagnostics: {diagnostics:?}",
                case.id
            );
        }
        Ok(())
    }

    fn assert_authoring_semantic_case(case: &ValidationDiagnosticCase) -> Result<(), String> {
        let bytes = serde_json::to_vec(&case.input)
            .map_err(|error| format!("{} input cannot serialize: {error}", case.id))?;
        let report = Workflow::validate_semantic_bytes(&bytes, case.profile.as_ref());
        let mut matched = vec![false; report.diagnostics.len()];
        for expected in &case.expected {
            let index = report
                .diagnostics
                .iter()
                .enumerate()
                .find(|(index, diagnostic)| !matched[*index] && diagnostic.code == expected.code)
                .map(|(index, _)| index)
                .unwrap_or_else(|| {
                    panic!(
                        "{} is missing {}: {:?}",
                        case.id, expected.code, report.diagnostics
                    )
                });
            matched[index] = true;
            let diagnostic = &report.diagnostics[index];
            let severity = serde_json::to_value(diagnostic)
                .map_err(|error| format!("{} diagnostic cannot serialize: {error}", case.id))?;
            assert_eq!(
                severity["severity"], expected.severity,
                "{} severity",
                case.id
            );
            assert_eq!(
                diagnostic.path,
                expected.path.as_deref().unwrap_or_default(),
                "{} path",
                case.id
            );
            if let Some(subject) = &expected.subject {
                assert_eq!(
                    diagnostic.subject.as_deref(),
                    Some(subject.as_str()),
                    "{} subject",
                    case.id
                );
            }
            assert_eq!(
                diagnostic.expected.is_some(),
                expected.suggestion,
                "{} suggestion",
                case.id
            );
            if !expected.suggestions.is_empty() {
                assert_eq!(
                    diagnostic.suggestions, expected.suggestions,
                    "{} suggestions",
                    case.id
                );
            }
            if let Some(docs) = &expected.docs {
                assert_eq!(
                    diagnostic.docs.as_deref(),
                    Some(docs.as_str()),
                    "{} docs",
                    case.id
                );
            }
            let serialized = serde_json::to_string(diagnostic)
                .map_err(|error| format!("{} diagnostic cannot serialize: {error}", case.id))?;
            assert!(!serialized.contains("USER_VALUE_SENTINEL"));
        }
        if case.strict {
            assert_eq!(
                matched.iter().filter(|matched| **matched).count(),
                report.diagnostics.len(),
                "{} has unexpected diagnostics: {:?}",
                case.id,
                report.diagnostics
            );
        }
        Ok(())
    }
}

#[test]
fn graph_diagnostics_keep_stable_codes_locations_and_actionable_suggestions() {
    // Arrange
    let corpus: ValidationDiagnosticCorpus =
        serde_json::from_str(CORPUS).expect("diagnostic corpus");
    let rules: DiagnosticLocationRules =
        serde_json::from_str(RULES).expect("diagnostic location rules");
    let cases = corpus
        .cases
        .iter()
        .filter(|case| case.module == "graph")
        .collect::<Vec<_>>();

    // Act
    for case in &cases {
        assert_eq!(
            DiagnosticQualityCheck::assert_graph_case(case, &rules),
            Ok(()),
            "{}",
            case.id
        );
    }

    // Assert
    assert!(!cases.is_empty());
    assert!(cases.iter().all(|case| case.strict));
}

#[test]
fn bpmn_cases_are_skipped_until_the_prd_defines_a_parser() {
    // Arrange
    let corpus: ValidationDiagnosticCorpus =
        serde_json::from_str(CORPUS).expect("diagnostic corpus");

    // Act
    let ignored = corpus
        .cases
        .iter()
        .filter(|case| case.module == "bpmn")
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(ignored.len(), 1);
    assert_eq!(ignored[0].id, "bpmn-awaits-prd-50");
    assert!(ignored[0].expected.is_empty());
}

#[test]
fn offline_authoring_semantic_diagnostics_match_the_shared_fixture() {
    let corpus: ValidationDiagnosticCorpus =
        serde_json::from_str(CORPUS).expect("diagnostic corpus");
    let cases = corpus
        .cases
        .iter()
        .filter(|case| case.module == "authoring_semantic")
        .collect::<Vec<_>>();

    for case in &cases {
        assert_eq!(
            DiagnosticQualityCheck::assert_authoring_semantic_case(case),
            Ok(()),
            "{}",
            case.id
        );
    }

    assert!(!cases.is_empty());
    assert!(cases.iter().all(|case| case.strict));
}
