//! Typed and catalog-aware validation of workflow definitions.
//!
//! Public reports preserve structured diagnostics; control-node shape rules
//! are implemented in the adjacent validator module.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use serde::Deserialize;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::{FlektorError, ValidationReport};
use crate::domain::workflow::WorkflowDocument;
use crate::validate::catalog::CatalogValidator;

#[derive(Deserialize)]
struct RetryErrorCatalog {
    errors: Vec<RetryErrorCatalogEntry>,
}

#[derive(Deserialize)]
struct RetryErrorCatalogEntry {
    code: String,
    category: String,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: retry error catalog is valid JSON."
)]
fn retry_error_catalog() -> &'static (BTreeSet<String>, BTreeSet<String>) {
    static CATALOG: OnceLock<(BTreeSet<String>, BTreeSet<String>)> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let catalog: RetryErrorCatalog =
            serde_json::from_str(include_str!("../../../resources/errors.json"))
                .expect("retry error catalog is valid JSON");
        let codes = catalog
            .errors
            .iter()
            .map(|entry| entry.code.clone())
            .collect();
        let categories = catalog
            .errors
            .iter()
            .map(|entry| entry.category.clone())
            .collect();
        (codes, categories)
    })
}

pub struct DefinitionValidator<'a> {
    registry: &'a dyn OperatorRegistry,
}
impl<'a> DefinitionValidator<'a> {
    pub fn new(registry: &'a dyn OperatorRegistry) -> Self {
        Self { registry }
    }

    pub fn report(&self, document: &WorkflowDocument) -> ValidationReport {
        ValidationReport::new(Self::collect_definition_issues(document, self.registry))
    }

    pub fn catalog_report(&self, document: &WorkflowDocument) -> ValidationReport {
        ValidationReport::new(CatalogValidator::collect(document, self.registry))
    }

    pub fn validate(&self, document: &WorkflowDocument) -> Result<(), Box<FlektorError>> {
        Self::validate_definition_typed(document, self.registry)
    }
}

mod validator;

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{
        BuiltinRegistry, CatalogEntry, EffectClass, EffectDeclaration, ImplementationState,
        OperatorDescriptor, OperatorRegistry,
    };
    use crate::domain::context::WorkerSelector;
    use crate::domain::error::{IssueCollector, ValidationIssue};
    use crate::domain::node::{
        CircuitBreakerPolicy, HookMoment, LifecycleHooks, NodeCacheContract, NodeDefinition,
        NodePolicies, OnBudgetExhausted, OnSkip, Operation, Precondition, ReadinessFormula,
        RepeatMode, RepeatPolicy, RetryPolicy,
    };
    use crate::domain::utils::Version;
    use crate::domain::workflow::{ConstEntry, Edge, Endpoint};
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::operators::BuiltinOperators;
    use crate::validate::DefinitionValidator;
    use crate::validate::context::Scope;
    use crate::validate::context::ValidationContext;
    use crate::validate::cross::CrossSchemaValidator;
    use crate::validate::document::WorkflowDocumentValidationExt;
    use crate::validate::expressions::ExpressionSyntaxValidator;
    use crate::validate::readiness::ReadinessValidator;
    use crate::validate::response_node::ResponseNodeValidator;
    use crate::validate::{
        CacheContractValidator, CollaborativeMerger, DeepValidator, DocumentOperation,
        DocumentOperationKind, EventValidator, MergeConflictKind, ValidatedDocumentCache,
        WorkflowDocumentIntoValidatedExt,
    };
    use serde_json::Value;
    use serde_json::json;
    use std::collections::{BTreeMap, BTreeSet, HashSet};
    use std::sync::Arc;

    fn registry() -> BuiltinRegistry {
        BuiltinOperators::with_builtins().expect("builtin registry")
    }

    #[test]
    fn cache_policy_validation_rejects_secrets_and_time_but_allows_self_output() {
        let policy = |key: Value, store_when: Option<Value>| {
            let mut value = json!({"key": key, "ttl_seconds": 60});
            if let Some(store_when) = store_when {
                value["store_when"] = store_when;
            }
            value
        };
        let document = |cache: Value| {
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "cache-policy-validation".into(),
                    entry: vec!["evaluate".into()],
                    event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    ..Workflow::default()
                },
                vec![NodeDefinition {
                    id: "evaluate".into(),
                    operation: Operation::Mapping,
                    policies: serde_json::from_value(json!({"cache": cache}))
                        .expect("cache policy"),
                    ..NodeDefinition::default()
                }],
            )
        };
        let registry = registry();

        let impure = DefinitionValidator::collect_definition_issues(
            &document(policy(json!({"$now": []}), None)),
            &registry,
        );
        assert!(impure.iter().any(|issue| {
            issue.code == "cache_nondeterministic_expression" && issue.path.ends_with(".key")
        }));

        let secret = DefinitionValidator::collect_definition_issues(
            &document(policy(json!("@secret.customer"), None)),
            &registry,
        );
        assert!(
            secret
                .iter()
                .any(|issue| issue.code == "cache_secret_reference")
        );

        let self_reference = DefinitionValidator::collect_definition_issues(
            &document(policy(json!("@node.evaluate.output.id"), None)),
            &registry,
        );
        assert!(
            self_reference.iter().any(|issue| {
                issue.code == "cache_self_reference" && issue.path.ends_with(".key")
            })
        );

        let output_condition = DefinitionValidator::collect_definition_issues(
            &document(policy(
                json!("@event.applicantId"),
                Some(json!({"$eq": ["@node.evaluate.output.statusCode", 200]})),
            )),
            &registry,
        );
        assert!(
            output_condition
                .iter()
                .all(|issue| issue.code != "cache_self_reference")
        );
    }

    #[test]
    fn definition_validation_reports_missing_entry_and_secret_correlation_issues() {
        // Arrange
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "validation-tests".into(),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                input: serde_json::Map::from_iter([(
                    "correlationKey".into(),
                    json!("@secret.token"),
                )]),
                ..NodeDefinition::default()
            }],
        );

        // Act
        let issues = DefinitionValidator::collect_definition_issues(&document, &registry());

        // Assert
        assert!(issues.iter().any(|issue| issue.code == "missing_entry"));
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_secret_reference")
        );
        assert_eq!(
            DefinitionValidator::validate_secret_correlation_key(&document.nodes[0]),
            Err("correlationKey")
        );
    }

    #[test]
    fn definition_validator_reports_and_validates_like_the_typed_path() {
        // Arrange
        let registry = registry();
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow::default(),
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }],
        );
        let validator = DefinitionValidator::new(&registry);

        let report = validator.report(&document);
        // Act
        let typed = validator.validate(&document);

        // Assert
        assert_eq!(
            report.issues,
            DefinitionValidator::collect_definition_issues(&document, &registry)
        );
        assert_eq!(
            typed.is_ok(),
            !report.issues.iter().any(ValidationIssue::is_error)
        );
    }

    #[test]
    fn catalog_report_keeps_its_own_query_and_shape() {
        // Arrange
        let registry = registry();
        registry
            .register_catalog(CatalogEntry::new(
                OperatorDescriptor {
                    kind: "FLEKTOR.DATA:VALIDATE".into(),
                    schema_version: 1,
                    config_schema: serde_json::json!({
                        "type": "object",
                        "properties": {"schema": {"type": "object"}}
                    })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                    output_schema: serde_json::json!({"type": "object"})
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
                    ..Default::default()
                },
                ImplementationState::Available,
            ))
            .expect("metadata descriptor");
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "catalog-validation".into(),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "validate".into(),
                operation: Operation::Custom("FLEKTOR.DATA:VALIDATE".into()),
                input: serde_json::Map::from_iter([("schema".into(), json!(true))]),
                ..NodeDefinition::default()
            }],
        );
        let validator = DefinitionValidator::new(&registry);

        // Act
        let catalog = validator.catalog_report(&document);

        // Assert
        assert!(
            !catalog.issues.is_empty(),
            "catalog validation must flag the non-object schema input"
        );
        assert!(
            catalog
                .issues
                .iter()
                .all(|issue| issue.path.starts_with("nodes[0].input"))
        );
    }

    #[test]
    fn typed_validation_accepts_a_minimal_started_mapping_workflow() {
        // Arrange
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "valid-validation".into(),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["mapping".into()],
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }],
        );
        let registry = registry();

        // Act
        let result = DefinitionValidator::validate_definition_typed(&document, &registry);

        // Assert
        assert!(result.is_ok(), "valid workflow rejected: {result:?}");
    }

    #[test]
    fn definition_validation_reports_unknown_references_and_duplicate_ids() {
        // Arrange
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                entry: vec!["first".into()],
                ..Workflow::default()
            },
            vec![
                NodeDefinition {
                    id: "first".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "first".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
            ],
        );
        let mut document = document;
        document.edges = vec![Edge {
            from: Endpoint::node("missing"),
            to: Endpoint::node("first"),
            on: None,
            when: None,
            error: None,
        }];

        // Act
        let issues = DefinitionValidator::collect_definition_issues(&document, &registry());

        // Assert
        assert!(issues.iter().any(|issue| issue.code == "duplicate_id"));
        assert!(issues.iter().any(|issue| issue.code == "unknown_reference"));
    }

    #[test]
    fn typed_validation_rejects_an_empty_node_definition() {
        // Arrange
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow::default(),
            vec![NodeDefinition::default()],
        );

        // Act
        let result = DefinitionValidator::validate_definition_typed(&document, &registry());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn control_node_validation_reports_invalid_shapes_across_control_types() {
        // Arrange
        let cases = [
            (
                Operation::Lock,
                json!({"mode": "invalid", "ttl": true, "wait": {}}),
                ["invalid_control_input"].as_slice(),
            ),
            (
                Operation::Signal,
                json!({"target": "wrong", "signal": 7, "payload": []}),
                ["invalid_control_input"].as_slice(),
            ),
            (
                Operation::Promise,
                json!({"mode": "invalid", "combinator": "invalid", "of": []}),
                ["invalid_control_input"].as_slice(),
            ),
            (
                Operation::ForEach,
                json!({"as": "", "body": [], "maxConcurrency": 0, "onError": "invalid"}),
                ["invalid_control_input"].as_slice(),
            ),
            (
                Operation::Try,
                json!({"body": [], "compensate": {}}),
                ["invalid_control_input"].as_slice(),
            ),
            (
                Operation::ContinueAsNew,
                json!({"event": [], "carryState": ["x", "x", ""]}),
                ["invalid_control_input"].as_slice(),
            ),
        ];

        // Act
        let reports = cases
            .into_iter()
            .map(|(node_type, input, expected_codes)| {
                let mut collector = IssueCollector::new();
                DefinitionValidator::collect_control_node_issues(
                    &mut collector,
                    &NodeDefinition {
                        id: "control".into(),
                        operation: node_type,
                        input: input.as_object().cloned().unwrap_or_default(),
                        ..NodeDefinition::default()
                    },
                    "nodes[0]",
                );
                let issues = collector.into_issues();
                (issues, expected_codes)
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(reports.iter().all(|(issues, expected_codes)| {
            !issues.is_empty()
                && issues
                    .iter()
                    .all(|issue| expected_codes.contains(&issue.code.as_str()))
        }));
    }

    #[test]
    fn human_tasks_and_nested_for_each_limits_report_specific_issues() {
        // Arrange
        let mut human = IssueCollector::new();
        let human_input = json!({
            "taskId": "@run.task",
            "title": "",
            "form": [{"name": "field"}, {"name": "field"}, {}]
        });
        DefinitionValidator::collect_human_task_issues(
            &mut human,
            human_input.as_object().expect("human input"),
            "nodes[0]",
        );
        let mut nested = IssueCollector::new();
        let body = vec![json!({
            "id": "inner", "operation": "for_each",
            "input": {
                "maxConcurrency": 17,
                "body": [{"id": "inner", "operation": "for_each", "input": {"maxConcurrency": 17}}]
            }
        })];

        DefinitionValidator::validate_nested_for_each_limits(&mut nested, &body, "nodes[0]", 17);
        let human_issues = human.into_issues();
        // Act
        let nested_issues = nested.into_issues();

        // Assert
        assert!(
            human_issues
                .iter()
                .any(|issue| issue.code == "invalid_human_task_id")
        );
        assert!(
            human_issues
                .iter()
                .any(|issue| issue.code == "invalid_human_task_form")
        );
        assert!(
            nested_issues
                .iter()
                .any(|issue| issue.code == "nested_for_each_limit_exceeded")
        );
    }

    #[test]
    fn post_human_task_validation_rejects_missing_compensation_and_bypass_edges() {
        // Arrange
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "post-gate-validation".into(),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["submit".into()],
                ..Workflow::default()
            },
            vec![
                NodeDefinition {
                    id: "submit".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "approve".into(),
                    operation: Operation::HumanTask,
                    input: json!({
                        "taskId": "approve",
                        "title": "Approve",
                        "mode": "post",
                        "step": {"node_id": "submit"},
                        "form": [{"name": "approved", "type": "boolean"}]
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "bypass".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
            ],
        );
        let mut document = document;
        document.edges = vec![Edge {
            from: Endpoint::node("submit"),
            to: Endpoint::node("bypass"),
            on: None,
            when: None,
            error: None,
        }];

        // Act
        let issues = DefinitionValidator::collect_definition_issues(&document, &registry());

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "post_gate_missing_compensation")
        );
        assert!(issues.iter().any(|issue| issue.code == "post_gate_bypass"));
    }

    #[test]
    fn node_validation_reports_kind_timeout_retry_breaker_and_repeat_issues() {
        // Arrange
        let cases = [
            NodeDefinition {
                id: "unknown".into(),
                operation: Operation::Custom("missing.operator".into()),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "invalid-policies".into(),
                operation: Operation::Mapping,
                policies: NodePolicies {
                    timeout: Some(0),
                    retries: Some(RetryPolicy {
                        max_attempts: 11,
                        backoff_ms: 0,
                        backoff_multiplier: Some(0.5),
                        ..serde_json::from_value(json!({"max_attempts": 11, "backoff_ms": 0}))
                            .expect("retry")
                    }),
                    circuit_breaker: Some(CircuitBreakerPolicy {
                        group: String::new(),
                        threshold: 0,
                        open_for_ms: 0,
                        key: None,
                    }),
                    repeat: Some(RepeatPolicy {
                        mode: RepeatMode::Until,
                        condition: json!({"literal": true}).as_object().unwrap().clone(),
                        interval_ms: 0,
                        limit: 0,
                        ..serde_json::from_value(json!({
                            "mode": "until",
                            "condition": {"literal": true},
                            "interval_ms": 0,
                            "limit": 0
                        }))
                        .expect("repeat")
                    }),
                    ..NodePolicies::default()
                },
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "extension".into(),
                operation: Operation::Custom("http.request".into()),
                ..NodeDefinition::default()
            },
        ];

        // Act
        let issues = cases
            .iter()
            .enumerate()
            .flat_map(|(index, node)| {
                let mut collector = IssueCollector::new();
                DefinitionValidator::collect_node_issues(&mut collector, node, index, &registry());
                collector.into_issues()
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(issues.iter().any(|issue| matches!(
            issue.code.as_str(),
            "unknown_kind" | "extension_not_installed"
        )));
        assert!(issues.iter().any(|issue| issue.code == "invalid_timeout"));
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_retry_policy")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_circuit_breaker_policy")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_repeat_policy")
        );
    }

    #[test]
    fn retry_policy_validates_catalog_exclusions_and_predicate_references() {
        // Arrange
        let cases = [
            json!({
                "max_attempts": 2,
                "backoff_ms": 1,
                "non_retryable": ["UNKNOWN_CODE"]
            }),
            json!({
                "max_attempts": 2,
                "backoff_ms": 1,
                "non_retryable": ["category:unknown"]
            }),
            json!({
                "max_attempts": 2,
                "backoff_ms": 1,
                "retry_if": {"plain": true}
            }),
            json!({
                "max_attempts": 2,
                "backoff_ms": 1,
                "retry_if": {"$eq": ["@secret.KEY", true]}
            }),
        ];
        let valid = RetryPolicy {
            max_attempts: 2,
            backoff_ms: 1,
            max_backoff_ms: None,
            backoff_multiplier: None,
            retry_on: None,
            on_max_attempts: Default::default(),
            max_next_delay_ms: None,
            expiration_ms: Some(10_000),
            non_retryable: Some(vec![
                "EXECUTION_CONFLICT".into(),
                "category:conflict".into(),
            ]),
            retry_if: Some(
                json!({"$eq": ["@error.code", "EXECUTION_CONFLICT"]})
                    .as_object()
                    .expect("predicate")
                    .clone(),
            ),
        };

        // Act
        let invalid_issues = cases
            .iter()
            .map(|value| {
                let retries: RetryPolicy = serde_json::from_value(value.clone()).expect("policy");
                let node = NodeDefinition {
                    id: "retry".into(),
                    operation: Operation::Mapping,
                    policies: NodePolicies {
                        retries: Some(retries),
                        ..NodePolicies::default()
                    },
                    ..NodeDefinition::default()
                };
                let mut collector = IssueCollector::new();
                DefinitionValidator::collect_node_issues(&mut collector, &node, 0, &registry());
                collector.into_issues()
            })
            .collect::<Vec<_>>();
        let mut collector = IssueCollector::new();
        let valid_node = NodeDefinition {
            id: "retry".into(),
            operation: Operation::Mapping,
            policies: NodePolicies {
                retries: Some(valid),
                ..NodePolicies::default()
            },
            ..NodeDefinition::default()
        };
        DefinitionValidator::collect_node_issues(&mut collector, &valid_node, 0, &registry());

        // Assert
        assert!(invalid_issues.iter().all(|issues| {
            issues
                .iter()
                .any(|issue| issue.code == "invalid_retry_policy")
        }));
        assert!(
            !collector
                .into_issues()
                .iter()
                .any(|issue| issue.code == "invalid_retry_policy")
        );
    }

    #[test]
    fn control_validation_accepts_valid_inputs_and_rejects_nested_limit_edges() {
        // Arrange
        let valid = [
            (
                Operation::Lock,
                json!({"key": "resource", "ttl": 10, "wait": "1s"}),
            ),
            (
                Operation::Signal,
                json!({"target": {}, "signal": "refresh", "payload": {}}),
            ),
            (
                Operation::Promise,
                json!({"mode": "await", "name": "result"}),
            ),
            (
                Operation::ForEach,
                json!({"items": {"$ref": "items"}, "as": "item", "body": [{"id": "step", "operation": "mapping"}], "maxConcurrency": 2}),
            ),
            (
                Operation::ForEach,
                json!({
                    "combinations": {"mode": "cartesian", "dimensions": [[1, 2], ["a", "b"]]},
                    "as": "item",
                    "body": [{"id": "step", "operation": "mapping"}],
                    "maxConcurrency": 2,
                    "aggregate": {"mode": "join", "source": "results"}
                }),
            ),
            (
                Operation::Try,
                json!({"body": [{"id": "step", "operation": "mapping"}], "compensate": []}),
            ),
            (
                Operation::ContinueAsNew,
                json!({"event": {}, "carryState": ["region"]}),
            ),
            (
                Operation::HumanTask,
                json!({"taskId": "review", "title": "Review", "form": [{"name": "decision"}]}),
            ),
        ];

        // Act
        let reports = valid
            .into_iter()
            .map(|(node_type, input)| {
                let mut collector = IssueCollector::new();
                DefinitionValidator::collect_control_node_issues(
                    &mut collector,
                    &NodeDefinition {
                        id: "control".into(),
                        operation: node_type,
                        input: input.as_object().unwrap().clone(),
                        ..NodeDefinition::default()
                    },
                    "nodes[0]",
                );
                collector.into_issues()
            })
            .collect::<Vec<_>>();
        let mut nested = IssueCollector::new();
        DefinitionValidator::validate_nested_for_each_limits(
            &mut nested,
            &[json!({"id": "inner", "operation": "for_each", "input": {"maxConcurrency": 0}})],
            "nodes[0]",
            1,
        );

        // Assert
        assert!(reports.iter().all(Vec::is_empty));
        assert!(
            nested
                .into_issues()
                .iter()
                .any(|issue| issue.code == "nested_for_each_limit_exceeded")
        );
    }

    #[test]
    fn for_each_validation_rejects_invalid_combinations_and_aggregates() {
        let cases = [
            (
                json!({
                    "items": [],
                    "combinations": {"mode": "list", "input": []},
                    "as": "item",
                    "body": [{"id": "step", "operation": "mapping"}],
                    "maxConcurrency": 1
                }),
                "mutually exclusive",
            ),
            (
                json!({
                    "combinations": {"mode": "cartesian", "dimensions": [[1]]},
                    "as": "item",
                    "body": [{"id": "step", "operation": "mapping"}],
                    "maxConcurrency": 1
                }),
                "at least two dimensions",
            ),
            (
                json!({
                    "combinations": {"mode": "list", "input": [[1], 2]},
                    "as": "item",
                    "body": [{"id": "step", "operation": "mapping"}],
                    "maxConcurrency": 1
                }),
                "entries must be arrays",
            ),
            (
                json!({
                    "items": [],
                    "as": "item",
                    "body": [{"id": "step", "operation": "mapping"}],
                    "maxConcurrency": 1,
                    "aggregate": {"mode": "join", "source": "results", "index": 0}
                }),
                "only valid for pick",
            ),
        ];

        for (input, message) in cases {
            let mut collector = IssueCollector::new();
            DefinitionValidator::collect_control_node_issues(
                &mut collector,
                &NodeDefinition {
                    id: "control".into(),
                    operation: Operation::ForEach,
                    input: input.as_object().expect("for_each input").clone(),
                    ..NodeDefinition::default()
                },
                "nodes[0]",
            );
            assert!(
                collector
                    .into_issues()
                    .iter()
                    .any(|issue| issue.message.contains(message)),
                "missing validation message: {message}"
            );
        }
    }

    #[test]
    fn incremental_validation_replaces_changed_input_issues_and_handles_empty_targets() {
        // Arrange
        let base = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow::default(),
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                input: serde_json::Map::from_iter([("value".into(), json!({"$bad": true}))]),
                ..NodeDefinition::default()
            }],
        );
        let target = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow::default(),
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                input: serde_json::Map::from_iter([("value".into(), json!(true))]),
                ..NodeDefinition::default()
            }],
        );
        // Act
        let base_issues = DefinitionValidator::collect_definition_issues(&base, &registry());

        let incremental = DefinitionValidator::collect_incremental_definition_issues(
            &base,
            &target,
            &BTreeSet::from(["mapping".into()]),
            &base_issues,
            &registry(),
        );
        let empty = DefinitionValidator::collect_incremental_definition_issues(
            &base,
            &WorkflowDocument::default(),
            &BTreeSet::new(),
            &base_issues,
            &registry(),
        );

        // Assert
        assert!(
            !incremental
                .iter()
                .any(|issue| issue.code == "invalid_expression")
        );
        assert!(empty.is_empty());
    }

    #[test]
    fn invalid_control_inputs_are_reported_for_each_control_family() {
        // Arrange
        let cases = [
            (Operation::Lock, json!({"key": "", "mode": "bad", "ttl": 0})),
            (
                Operation::Signal,
                json!({"target": [], "signal": "", "payload": []}),
            ),
            (
                Operation::Promise,
                json!({"mode": "bad", "combinator": "bad", "of": "no"}),
            ),
            (
                Operation::ForEach,
                json!({"items": [], "as": "", "maxConcurrency": 0, "body": []}),
            ),
            (Operation::Try, json!({"body": {}, "compensate": {}})),
            (Operation::Try, json!({"body": [], "finally": false})),
            (
                Operation::ContinueAsNew,
                json!({"event": [], "carryState": ["", ""]}),
            ),
            (
                Operation::HumanTask,
                json!({"taskId": "", "title": "", "form": {}, "assignee": [], "reminder": []}),
            ),
        ];

        // Act
        let reports = cases
            .into_iter()
            .map(|(operation, input)| {
                let mut collector = IssueCollector::new();
                DefinitionValidator::collect_control_node_issues(
                    &mut collector,
                    &NodeDefinition {
                        id: "control".into(),
                        operation,
                        input: input.as_object().cloned().unwrap_or_default(),
                        ..Default::default()
                    },
                    "nodes[0]",
                );
                collector.into_issues()
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(reports.iter().all(|issues| !issues.is_empty()));
        assert!(
            reports
                .iter()
                .flatten()
                .any(|issue| issue.code == "invalid_control_input")
        );
    }

    #[test]
    fn control_validation_covers_nested_limits_human_forms_and_secret_aliases() {
        // Arrange
        let cases = [
            (
                Operation::ForEach,
                json!({
                    "items": [], "as": "item", "maxConcurrency": 2, "onError": "bad",
                    "body": [{"id": "inner", "operation": "for_each", "input": {"maxConcurrency": 200, "body": []}}]
                }),
            ),
            (
                Operation::HumanTask,
                json!({
                    "taskId": "@run.id", "title": "Review",
                    "form": [{"name": "x"}, {"name": "x"}, {"type": "string"}]
                }),
            ),
            (
                Operation::ContinueAsNew,
                json!({"event": [], "carryState": "not-an-array"}),
            ),
            (
                Operation::Promise,
                json!({"mode": "create", "combinator": "all", "of": []}),
            ),
            (Operation::Try, json!({"body": [], "compensate": false})),
            (
                Operation::Lock,
                json!({"key": "x", "ttl": true, "wait": " "}),
            ),
        ];
        let snake = NodeDefinition {
            id: "snake".into(),
            input: [
                ("correlation_key".into(), json!("@secret.token")),
                ("correlationKey".into(), json!("safe")),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };

        // Act
        let reports = cases
            .into_iter()
            .map(|(operation, input)| {
                let mut collector = IssueCollector::new();
                DefinitionValidator::collect_control_node_issues(
                    &mut collector,
                    &NodeDefinition {
                        id: "control".into(),
                        operation,
                        input: input.as_object().cloned().unwrap_or_default(),
                        ..Default::default()
                    },
                    "nodes[0]",
                );
                collector.into_issues()
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(reports.iter().all(|issues| !issues.is_empty()));
        assert_eq!(
            DefinitionValidator::validate_secret_correlation_key(&snake),
            Err("correlation_key")
        );
    }

    #[test]
    fn validator_helpers_cover_empty_paths_repeat_edges_and_recursive_limits() {
        // Arrange
        let registry = registry();
        let empty =
            DefinitionValidator::collect_definition_issues(&WorkflowDocument::default(), &registry);
        let target = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Default::default()
            },
            vec![
                NodeDefinition {
                    id: "source".into(),
                    operation: Operation::Mapping,
                    output_schema: Some(
                        json!({"type": "object", "properties": {"known": {"type": "string"}}, "additionalProperties": false})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                    ..Default::default()
                },
                NodeDefinition {
                    id: "changed".into(),
                    operation: Operation::Mapping,
                    input: serde_json::Map::from_iter([(
                        "value".into(),
                        json!("@node.source.output.missing"),
                    )]),
                    ..Default::default()
                },
            ],
        );
        let changed = BTreeSet::from(["changed".to_string()]);
        let issue = |path: &str, code: &str| ValidationIssue::error(path, code, "message");
        let dependency_issue = issue("nodes[1].input.value", "cross_schema_missing_closed");
        let unrelated_issue = issue("nodes[0].input.value", "unknown_kind");
        let repeat: RepeatPolicy = serde_json::from_value(json!({
            "mode": "until",
            "condition": {"$upper": "@secret.token"},
            "interval_ms": 0,
            "limit": 0
        }))
        .expect("repeat");
        let end = NodeDefinition {
            id: "end".into(),
            operation: Operation::End,
            policies: NodePolicies {
                repeat: Some(repeat),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut repeat_issues = IssueCollector::new();
        DefinitionValidator::collect_node_issues(&mut repeat_issues, &end, 0, &registry);
        let mut human_issues = IssueCollector::new();
        DefinitionValidator::collect_human_task_issues(
            &mut human_issues,
            json!({"taskId": "review", "title": "Review"})
                .as_object()
                .expect("human input"),
            "nodes[0]",
        );
        let nested_body = vec![
            Value::Null,
            json!({"id": "step", "operation": "mapping"}),
            json!({
                "id": "inner", "operation": "for_each",
                "input": {
                    "maxConcurrency": 2,
                    "body": [
                        Value::Bool(false),
                        {"id": "inner", "operation": "for_each", "input": {"maxConcurrency": 2, "body": []}}
                    ]
                }
            }),
        ];
        let mut nested_issues = IssueCollector::new();
        DefinitionValidator::validate_nested_for_each_limits(
            &mut nested_issues,
            &nested_body,
            "nodes[0]",
            2,
        );
        let safe = NodeDefinition {
            input: serde_json::Map::from_iter([("correlationKey".into(), json!("safe"))]),
            ..Default::default()
        };
        let short = NodeDefinition {
            input: serde_json::Map::from_iter([("correlation_key".into(), json!("@secret"))]),
            ..Default::default()
        };
        let mut duration_issues = IssueCollector::new();
        DefinitionValidator::validate_positive_duration(
            &mut duration_issues,
            &json!({"ttl": 1, "wait": "1s"}).as_object().unwrap().clone(),
            "nodes[0]",
            "ttl",
        );

        // Act
        let filtered = DefinitionValidator::collect_incremental_definition_issues(
            &target,
            &target,
            &changed,
            &[dependency_issue.clone(), unrelated_issue.clone()],
            &registry,
        );
        let dependency =
            DefinitionValidator::is_input_dependent_issue(&dependency_issue, &target, &changed);
        let summary = DefinitionValidator::is_input_dependent_issue(
            &issue("definition", "cross_schema_summary"),
            &target,
            &changed,
        );
        let unknown_output = DefinitionValidator::is_input_dependent_issue(
            &issue("definition", "unknown_node_output_ref"),
            &target,
            &changed,
        );
        let unrelated =
            DefinitionValidator::is_input_dependent_issue(&unrelated_issue, &target, &changed);
        let repeat_issues = repeat_issues.into_issues();
        let human_issues = human_issues.into_issues();
        let nested_issues = nested_issues.into_issues();

        // Assert
        assert!(empty.iter().any(|item| item.code == "empty_nodes"));
        assert!(dependency);
        assert!(summary);
        assert!(unknown_output);
        assert!(!unrelated);
        assert!(
            filtered
                .iter()
                .any(|item| item.code == "cross_schema_missing_closed")
        );
        assert!(filtered.iter().any(|item| item.code == "unknown_kind"));
        assert!(
            repeat_issues
                .iter()
                .any(|item| item.code == "repeat_on_terminal_node")
        );
        assert!(
            repeat_issues
                .iter()
                .any(|item| item.code == "invalid_secret_reference")
        );
        assert!(human_issues.is_empty());
        assert!(nested_issues.is_empty());
        assert!(duration_issues.into_issues().is_empty());
        assert_eq!(
            DefinitionValidator::validate_secret_correlation_key(&safe),
            Ok(())
        );
        assert_eq!(
            DefinitionValidator::validate_secret_correlation_key(&short),
            Ok(())
        );
        assert_eq!(OnBudgetExhausted::default().label(), "fail");
    }

    #[test]
    fn definition_validation_exercises_deep_graph_metrics_response_and_cache_edges() {
        // Arrange
        let start = NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            input: serde_json::Map::from_iter([("password".into(), json!("hardcoded-password"))]),
            output_schema: Some(
                json!({
                    "type": "object",
                    "properties": {"total": {"type": "number"}},
                    "additionalProperties": false
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
            ..Default::default()
        };
        let finish = NodeDefinition {
            id: "finish".into(),
            operation: Operation::End,
            input: serde_json::Map::from_iter([("kind".into(), json!("http"))]),
            output_schema: Some(
                json!({
                    "type": "object",
                    "properties": {"total": {"type": "number"}},
                    "additionalProperties": false
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
            ..Default::default()
        };
        let cycle_a = NodeDefinition {
            id: "cycle-a".into(),
            operation: Operation::Mapping,
            ..Default::default()
        };
        let cycle_b = NodeDefinition {
            id: "cycle-b".into(),
            operation: Operation::Mapping,
            ..Default::default()
        };
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "deep-validation".into(),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["start".into()],
                response_node: Some("finish".into()),
                output_mode: Some("none".into()),
                metrics_policy: Some(serde_json::from_value(json!({
                    "metrics": {
                        "bad-name": {"kind": "histogram", "unit": "1", "value": "@secret.KEY"},
                        "missing": {"kind": "counter", "unit": "1", "value": "@node.unknown.output.value"}
                    }
                })).unwrap()),
                on_budget_exhausted: Some(OnBudgetExhausted::Degrade { node: "finish".into() }),
                ..Default::default()
            },
            vec![start, finish, cycle_a, cycle_b],
        );
        let mut document = document;
        document.edges = vec![
            Edge {
                from: Endpoint::node("start"),
                to: Endpoint::node("finish"),
                on: None,
                when: None,
                error: None,
            },
            Edge {
                from: Endpoint::node("cycle-b"),
                to: Endpoint::node("cycle-a"),
                on: None,
                when: None,
                error: None,
            },
            Edge {
                from: Endpoint::node("cycle-a"),
                to: Endpoint::node("cycle-b"),
                on: None,
                when: None,
                error: None,
            },
        ];
        let registry = registry();
        let cache = NodeDefinition {
            id: "cache".into(),
            operation: Operation::Custom("FLEKTOR.CACHE:OPERATION".into()),
            input: serde_json::Map::from_iter([(
                "key".into(),
                json!("@execution.cache_generation"),
            )]),
            cache: Some(NodeCacheContract {
                modes: vec!["generation".into()],
                generation_key: "generation".into(),
                default_effect: "invalid".into(),
                ..Default::default()
            }),
            ..Default::default()
        };

        // Act
        let issues = DefinitionValidator::collect_definition_issues(&document, &registry);
        let mut cache_issues = IssueCollector::new();
        CacheContractValidator::collect(&mut cache_issues, &[cache]);
        let cache_issues = cache_issues.into_issues();

        // Assert
        for code in [
            "incompatible_output_mode",
            "cycle_detected",
            "unreachable_node",
            "possible_hardcoded_secret",
            "METRICS_DESCRIPTOR_INVALID",
            "METRICS_SOURCE_FORBIDDEN",
        ] {
            assert!(
                issues.iter().any(|issue| issue.code == code),
                "missing {code}"
            );
        }
        assert!(issues.iter().all(|issue| !issue.path.is_empty()));
        assert!(
            cache_issues
                .iter()
                .any(|issue| issue.code == "invalid_default_effect")
        );
    }

    #[test]
    fn response_saga_cross_schema_and_validated_document_paths_are_exercised() {
        // Arrange
        let business = NodeDefinition {
            id: "business".into(),
            operation: Operation::Mapping,
            policies: NodePolicies {
                compensate_with: Some("undo".into()),
                ..Default::default()
            },
            output_schema: Some(
                json!({
                    "type": "object",
                    "properties": {
                        "name": {"type": "array"},
                        "items": {"type": "array", "items": {"type": "object", "properties": {"id": {"type": "string"}}}}
                    },
                    "additionalProperties": false
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
            ..Default::default()
        };
        let response = NodeDefinition {
            id: "response".into(),
            operation: Operation::End,
            input: serde_json::Map::from_iter([("kind".into(), json!("http"))]),
            ..Default::default()
        };
        let consumer = NodeDefinition {
            id: "consumer".into(),
            operation: Operation::Mapping,
            input: serde_json::Map::from_iter([
                ("missing".into(), json!("@node.business.output.unknown")),
                (
                    "upper".into(),
                    json!({"$upper": "@node.business.output.name"}),
                ),
                (
                    "array_id".into(),
                    json!("@node.business.output.items[0].id"),
                ),
            ]),
            ..Default::default()
        };
        let undo = NodeDefinition {
            id: "undo".into(),
            operation: Operation::Mapping,
            ..Default::default()
        };
        let other_undo = NodeDefinition {
            id: "other-undo".into(),
            operation: Operation::Mapping,
            policies: NodePolicies {
                compensate_with: Some("undo".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "response-validation".into(),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["business".into()],
                response_node: Some("undo".into()),
                ..Default::default()
            },
            vec![business, response, consumer, undo, other_undo],
        );
        let mut document = document;
        document.edges = vec![Edge {
            from: Endpoint::node("business"),
            to: Endpoint::node("response"),
            on: None,
            when: None,
            error: None,
        }];
        let registry = registry();
        let valid_document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "validated".into(),
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["start".into()],
                input_schema: Some(
                    json!({"type": "object", "properties": {"id": {"type": "string"}}})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "start".into(),
                operation: Operation::Mapping,
                output_schema: Some(
                    json!({"type": "object", "properties": {"ok": {"type": "boolean"}}})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            }],
        );

        // Act
        let issues = DefinitionValidator::collect_definition_issues(&document, &registry);
        let validated = valid_document
            .clone()
            .into_validated(&registry)
            .expect("validated");
        let serialized = serde_json::to_value(&validated).expect("serialized");
        let cache = ValidatedDocumentCache::new(1);
        let first = cache
            .get_or_validate(&valid_document, &registry)
            .expect("cache miss");
        let second = cache
            .get_or_validate(&valid_document, &registry)
            .expect("cache hit");
        cache.set_capacity(0);
        cache.clear();

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "response_node_is_compensator")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "cross_schema_missing_closed")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "cross_schema_type_mismatch")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "ambiguous_compensation")
        );
        assert!(serialized.get("workflow").is_some());
        assert!(validated.input_validator().is_some());
        assert!(validated.output_validator("start").is_some());
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(cache.stats().entries, 0);
    }

    #[test]
    fn auxiliary_validation_boundaries_cover_cross_expression_event_and_trigger_paths() {
        // Arrange
        let schema = |additional_properties| {
            json!({
                "type": "object",
                "properties": {
                    "known": {"type": "string"},
                    "object": {"type": "object"},
                    "arr": {"type": "array", "items": {"type": "array"}}
                },
                "additionalProperties": additional_properties
            })
            .as_object()
            .unwrap()
            .clone()
        };
        let nodes = vec![
            NodeDefinition {
                id: "closed".into(),
                operation: Operation::Mapping,
                output_schema: Some(schema(false)),
                ..Default::default()
            },
            NodeDefinition {
                id: "open".into(),
                operation: Operation::Mapping,
                output_schema: Some(schema(true)),
                ..Default::default()
            },
            NodeDefinition {
                id: "opaque".into(),
                operation: Operation::Custom("unknown.connector".into()),
                ..Default::default()
            },
            NodeDefinition {
                id: "consumer".into(),
                operation: Operation::Mapping,
                input: serde_json::Map::from_iter([
                    (
                        "closed_missing".into(),
                        json!("@node.closed.output.missing"),
                    ),
                    ("open_missing".into(), json!("@node.open.output.missing")),
                    ("structural".into(), json!("@node.closed.output.object[0]")),
                    ("array".into(), json!("@node.closed.output.arr[0]")),
                    ("upper".into(), json!({"$upper": "@node.closed.output.arr"})),
                    ("opaque".into(), json!("@node.opaque.output.value")),
                ]),
                ..Default::default()
            },
        ];
        let mut cross = IssueCollector::new();
        CrossSchemaValidator::collect(&mut cross, &nodes, &registry());
        let cross = cross.into_issues();
        let names: HashSet<&str> = nodes.iter().map(|node| node.id.as_str()).collect();
        let mut metrics = IssueCollector::new();
        DeepValidator::collect_metrics_policy_issues(
            &mut metrics,
            &WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    metrics_policy: Some(serde_json::from_value(json!({
                    "metrics": {
                        "bad-name": {"kind": "histogram", "unit": "1", "value": "@secret.KEY"},
                        "missing": {"kind": "counter", "unit": "1", "value": "@node.unknown.output.value"}
                    }
                })).unwrap()),
                    ..Default::default()
                },
                nodes.clone(),
            ),
            &names,
        );
        let expression_values = [
            json!({"plain": true}),
            json!({"$eq": 1}),
            json!({"$concat": []}),
            json!({"$if": [true, 1]}),
            json!({"$merge": 1}),
            json!({"$sum": {"vars": {"$upper": []}}}),
        ];
        let event = serde_json::Map::from_iter([("id".into(), json!("event-1"))]);
        let no_mapping = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Default::default()
            },
            vec![NodeDefinition::default()],
        );
        let invalid_event = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                event_schema: Some(
                    json!({"type": "object", "required": ["missing"]})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            },
            vec![NodeDefinition::default()],
        );
        let bad_mapping = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                event_mapping: Some(
                    json!({"nested": {"$concat": ["@node.other.output", ["@secret.value", "@consts.safe"]]}})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            },
            vec![NodeDefinition::default()],
        );
        let invalid_formulas = [
            ReadinessFormula::event_with_id("", "node.source.succeeded"),
            ReadinessFormula::event_with_id("id", " "),
            ReadinessFormula::event_with_id("id-2", "node..succeeded"),
            ReadinessFormula::event_with_id("id-3", "node.source"),
            ReadinessFormula::event_with_id("id-4", "node.source.started"),
        ];

        // Act
        let cross_codes = cross
            .iter()
            .map(|issue| issue.code.as_str())
            .collect::<Vec<_>>();
        let expression_results = expression_values
            .into_iter()
            .map(|value| ExpressionSyntaxValidator::validate(&value, "input"))
            .collect::<Vec<_>>();
        let unchanged = EventValidator::prepare_workflow_event(&no_mapping, &event);
        let invalid = EventValidator::prepare_workflow_event(&invalid_event, &event);
        let missing_schema =
            EventValidator::prepare_workflow_event(&WorkflowDocument::default(), &event);
        let schema_issues =
            EventValidator::validate_event_schema_definition(&WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    event_schema: Some(json!({"type": "string"}).as_object().unwrap().clone()),
                    ..Default::default()
                },
                vec![NodeDefinition::default()],
            ));
        let mapping_issues = EventValidator::validate_event_mapping_references(&bad_mapping);
        let readiness_results = invalid_formulas
            .iter()
            .enumerate()
            .map(|(index, formula)| {
                ReadinessValidator::validate(formula, &format!("edges[{index}]"))
            })
            .collect::<Vec<_>>();
        let audit = ReadinessValidator::validate(
            &ReadinessFormula::event("node.source.compensating"),
            "edges[0]",
        );
        let readiness_index = BTreeMap::from([
            (
                "a".into(),
                ReadinessFormula::event_with_id("same", "node.source.succeeded"),
            ),
            (
                "b".into(),
                ReadinessFormula::event_with_id("same", "node.source.failed"),
            ),
        ]);
        let duplicates = ReadinessValidator::duplicate_ids(&readiness_index);

        // Assert
        assert!(cross_codes.contains(&"cross_schema_missing_closed"));
        assert!(cross_codes.contains(&"cross_schema_missing_open"));
        assert!(cross_codes.contains(&"cross_schema_structural_mismatch"));
        assert!(cross_codes.contains(&"cross_schema_type_mismatch"));
        assert!(cross_codes.contains(&"cross_schema_uncheckable"));
        assert_eq!(CrossSchemaValidator::summary_counts(&cross), (5, 1));
        let metric_issues = metrics.into_issues();
        assert!(
            metric_issues
                .iter()
                .any(|issue| issue.code == "METRICS_DESCRIPTOR_INVALID")
        );
        assert!(
            metric_issues
                .iter()
                .any(|issue| issue.code == "METRICS_SOURCE_FORBIDDEN")
        );
        assert!(expression_results[0].is_ok());
        assert!(expression_results[1..].iter().all(Result::is_err));
        assert_eq!(unchanged.unwrap(), event);
        assert!(invalid.is_err());
        assert!(missing_schema.is_ok());
        assert!(
            schema_issues
                .iter()
                .any(|issue| issue.code == "invalid_type")
        );
        assert!(
            mapping_issues
                .iter()
                .any(|issue| issue.code == "invalid_event_mapping_ref")
        );
        assert!(readiness_results.iter().all(Result::is_err));
        assert!(audit.is_ok());
        assert_eq!(duplicates.len(), 1);
    }

    #[test]
    fn deep_and_response_validation_cover_preconditions_scopes_and_reachability() {
        // Arrange
        let first = NodeDefinition {
            id: "first".into(),
            operation: Operation::Mapping,
            output_schema: Some(
                json!({"type": "object", "properties": {"ok": {"type": "boolean"}}})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
            ..Default::default()
        };
        let ordered = NodeDefinition {
            id: "ordered".into(),
            operation: Operation::Mapping,
            preconditions: vec![Precondition {
                condition: json!({"$eq": ["@node.first.output.ok", true]})
                    .as_object()
                    .unwrap()
                    .clone(),
                negate: false,
                id: None,
            }],
            ..Default::default()
        };
        let invalid = NodeDefinition {
            id: "invalid".into(),
            input: serde_json::Map::from_iter([(
                "missing".into(),
                json!("@node.unknown.output.value"),
            )]),
            preconditions: vec![
                Precondition {
                    condition: serde_json::Map::new(),
                    negate: false,
                    id: None,
                },
                Precondition {
                    condition: json!({"$upper": "@secret.token"})
                        .as_object()
                        .unwrap()
                        .clone(),
                    negate: false,
                    id: None,
                },
                Precondition {
                    condition: json!({"$eq": ["@node.invalid.output.value", true]})
                        .as_object()
                        .unwrap()
                        .clone(),
                    negate: false,
                    id: None,
                },
                Precondition {
                    condition: json!({"$eq": ["@node.first.output.ok", true]})
                        .as_object()
                        .unwrap()
                        .clone(),
                    negate: false,
                    id: None,
                },
            ],
            ..Default::default()
        };
        let terminal = NodeDefinition {
            id: "terminal".into(),
            operation: Operation::End,
            input: serde_json::Map::from_iter([("kind".into(), json!("http"))]),
            ..Default::default()
        };
        let orphan = NodeDefinition {
            id: "orphan".into(),
            operation: Operation::Mapping,
            ..Default::default()
        };
        let nodes = vec![first, ordered, invalid, terminal, orphan];
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                entry: vec!["first".into()],
                output_mode: Some("none".into()),
                metrics_policy: Some(serde_json::from_value(json!({
                    "metrics": {
                        "bad-name": {"kind": "histogram", "unit": "1", "value": "@secret.KEY"},
                        "missing": {"kind": "counter", "unit": "1", "value": "@node.unknown.output.value"}
                    }
                })).unwrap()),
                ..Default::default()
            },
            nodes.clone(),
        );
        document.edges = vec![
            Edge {
                from: Endpoint::node("first"),
                to: Endpoint::node("ordered"),
                on: None,
                when: None,
                error: None,
            },
            Edge {
                from: Endpoint::node("missing"),
                to: Endpoint::node("orphan"),
                on: None,
                when: None,
                error: None,
            },
        ];
        let registry = registry();
        let names: HashSet<&str> = nodes.iter().map(|node| node.id.as_str()).collect();
        let name_set: BTreeSet<String> = nodes.iter().map(|node| node.id.clone()).collect();
        let context = ValidationContext::new(&document, &names, &registry);
        let changed = BTreeSet::from(["terminal".to_string()]);
        let mut deep = IssueCollector::new();
        let mut scoped = IssueCollector::new();
        let mut unknown = IssueCollector::new();
        let mut metrics = IssueCollector::new();

        let response_unknown = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                entry: vec!["first".into()],
                response_node: Some("missing".into()),
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "first".into(),
                operation: Operation::Mapping,
                ..Default::default()
            }],
        );
        let response_unknown_names = HashSet::from(["first"]);
        let response_unknown_context =
            ValidationContext::new(&response_unknown, &response_unknown_names, &registry);
        let response_unreachable = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                entry: vec!["first".into()],
                response_node: Some("target".into()),
                ..Default::default()
            },
            vec![
                NodeDefinition {
                    id: "first".into(),
                    operation: Operation::Mapping,
                    ..Default::default()
                },
                NodeDefinition {
                    id: "target".into(),
                    operation: Operation::Mapping,
                    ..Default::default()
                },
            ],
        );
        let mut response_unreachable = response_unreachable;
        response_unreachable.edges = vec![Edge {
            from: Endpoint::node("other"),
            to: Endpoint::node("target"),
            on: None,
            when: None,
            error: None,
        }];
        let response_unreachable_names = HashSet::from(["first", "target"]);
        let response_unreachable_context = ValidationContext::new(
            &response_unreachable,
            &response_unreachable_names,
            &registry,
        );
        let response_conditional = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                entry: vec!["first".into()],
                response_node: Some("target".into()),
                ..Default::default()
            },
            vec![
                NodeDefinition {
                    id: "first".into(),
                    operation: Operation::Mapping,
                    policies: NodePolicies {
                        on_skip: Some(OnSkip::MarkSuccess),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                NodeDefinition {
                    id: "target".into(),
                    operation: Operation::Mapping,
                    ..Default::default()
                },
            ],
        );
        let mut response_conditional = response_conditional;
        response_conditional.edges = vec![Edge {
            from: Endpoint::node("first"),
            to: Endpoint::node("target"),
            on: None,
            when: Some(json!({"$eq": [1, 1]}).as_object().unwrap().clone()),
            error: None,
        }];
        let response_conditional_names = HashSet::from(["first", "target"]);
        let response_conditional_context = ValidationContext::new(
            &response_conditional,
            &response_conditional_names,
            &registry,
        );

        // Act
        DeepValidator::collect(&mut deep, &context);
        DeepValidator::collect_scoped_input_issues(
            &mut scoped,
            &document,
            &nodes,
            &BTreeSet::from(["invalid".into(), "terminal".into()]),
            &Scope::for_names(&changed),
        );
        DeepValidator::collect_unknown_node_output_refs(&mut unknown, &nodes, &name_set);
        DeepValidator::collect_metrics_policy_issues(&mut metrics, &document, &names);
        let mut response_unknown_issues = IssueCollector::new();
        ResponseNodeValidator::collect(&mut response_unknown_issues, &response_unknown_context);
        let mut response_unreachable_issues = IssueCollector::new();
        ResponseNodeValidator::collect(
            &mut response_unreachable_issues,
            &response_unreachable_context,
        );
        let mut response_conditional_issues = IssueCollector::new();
        ResponseNodeValidator::collect(
            &mut response_conditional_issues,
            &response_conditional_context,
        );

        // Assert
        let deep_codes = deep
            .into_issues()
            .into_iter()
            .map(|issue| issue.code)
            .collect::<Vec<_>>();
        assert!(deep_codes.contains(&"unknown_node_output_ref".into()));
        assert!(deep_codes.contains(&"invalid_precondition_dependency".into()));
        assert!(deep_codes.contains(&"invalid_expression".into()));
        assert!(deep_codes.contains(&"invalid_secret_reference".into()));
        assert!(deep_codes.contains(&"incompatible_output_mode".into()));
        assert!(deep_codes.contains(&"unreachable_node".into()));
        assert!(
            scoped
                .into_issues()
                .iter()
                .any(|issue| issue.code == "incompatible_output_mode")
        );
        assert!(
            unknown
                .into_issues()
                .iter()
                .any(|issue| issue.code == "unknown_node_output_ref")
        );
        let metric_codes = metrics
            .into_issues()
            .into_iter()
            .map(|issue| issue.code)
            .collect::<Vec<_>>();
        assert!(metric_codes.contains(&"METRICS_DESCRIPTOR_INVALID".into()));
        assert!(metric_codes.contains(&"METRICS_SOURCE_FORBIDDEN".into()));
        assert!(
            response_unknown_issues
                .into_issues()
                .iter()
                .any(|issue| issue.code == "unknown_reference")
        );
        assert!(
            response_unreachable_issues
                .into_issues()
                .iter()
                .any(|issue| issue.code == "unreachable_response_node")
        );
        let response_codes = response_conditional_issues
            .into_issues()
            .into_iter()
            .map(|issue| issue.code)
            .collect::<Vec<_>>();
        assert!(response_codes.contains(&"conditionally_reachable_response_node".into()));
        assert!(response_codes.contains(&"mark_success_response_node".into()));
    }

    #[test]
    fn document_validation_covers_templates_consts_hooks_selectors_and_identity_guards() {
        // Arrange
        let bad_selector = WorkerSelector {
            required_labels: BTreeMap::from([("".into(), "".into())]),
            ..Default::default()
        };
        let hook = NodeDefinition {
            id: "hook".into(),
            operation: Operation::End,
            policies: NodePolicies {
                compensate_with: Some("same".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let document = WorkflowDocument {
            api_version: Version::new(1, 0, 0),
            workflow: Workflow {
                id: "document-guards".into(),
                entry: vec!["same".into()],
                queue: Some(" ".into()),
                placement: Some(bad_selector.clone()),
                response_node: Some("missing".into()),
                ..Default::default()
            },
            event_catalog: None,
            consts: vec![ConstEntry(serde_json::Map::from_iter([
                ("first".into(), json!(1)),
                ("second".into(), json!(2)),
            ]))],
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            hooks: LifecycleHooks {
                init: Some(Box::new(hook)),
                ..Default::default()
            },
            node_templates: Default::default(),
            edges: Vec::new(),
            edges_exhaustive: None,
            nodes: vec![
                NodeDefinition {
                    id: "same".into(),
                    operation: Operation::Mapping,
                    input: serde_json::Map::from_iter([(
                        "outcome".into(),
                        json!("@outcome.value"),
                    )]),
                    placement: Some(bad_selector),
                    ..Default::default()
                },
                NodeDefinition {
                    id: "same".into(),
                    operation: Operation::Mapping,
                    ..Default::default()
                },
            ],
        };
        let template_invalid = WorkflowDocument::from_json_str(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "template", "entry": ["node"]},
                "node_templates": {
                    "mapped": {
                        "template": {"operation": "mapping", "input": {"value": "@with.missing"}},
                        "input_schema": {}
                    }
                },
                "nodes": [{"id": "node", "template": "mapped", "with": {"value": "ok"}}]
            }"#,
        )
        .expect("invalid template document parses");
        let template_valid = WorkflowDocument::from_json_str(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "template", "entry": ["node"]},
                "node_templates": {
                    "mapped": {
                        "template": {"operation": "mapping", "input": {"value": "@with.value"}},
                        "input_schema": {}
                    }
                },
                "nodes": [{"id": "node", "template": "mapped", "with": {"value": "ok"}}]
            }"#,
        )
        .expect("valid template document parses");

        // Act
        let result = document.validate();
        let invalid_template_result = template_invalid.validate();
        let valid_template_result = template_valid.validate();

        // Assert
        let issues = result.expect_err("document guards must be reported").issues;
        let codes = issues
            .iter()
            .map(|issue| issue.code.as_str())
            .collect::<Vec<_>>();
        assert!(codes.contains(&"invalid_constant_entry"));
        assert!(codes.contains(&"duplicate_id"));
        assert!(codes.contains(&"invalid_worker_selector"));
        assert!(codes.contains(&"invalid_named_queue"));
        assert!(codes.contains(&"hook_end_not_allowed"));
        assert!(codes.contains(&"hook_compensation_not_allowed"));
        assert!(codes.contains(&"outcome_reference_outside_hook"));
        assert!(codes.contains(&"unknown_response_node"));
        assert!(invalid_template_result.is_err());
        assert!(valid_template_result.is_ok());
        assert!(issues.iter().all(|issue| !issue.path.is_empty()));
    }

    #[test]
    fn scoped_cache_validation_and_document_collaboration_cover_remaining_edges() {
        // Arrange
        let cache_node = |id: &str, operation: &str, identity: Option<Value>| NodeDefinition {
            id: id.into(),
            operation: Operation::Custom("FLEKTOR.CACHE:OPERATION".into()),
            input: serde_json::Map::from_iter([("operation".into(), json!(operation))]),
            cache: Some(NodeCacheContract {
                identity: identity.map(Some).unwrap_or(None),
                generation_key: "users".into(),
                modes: vec!["generation".into()],
                ..Default::default()
            }),
            ..Default::default()
        };
        let nodes = vec![
            cache_node("ignored", "GET", Some(json!("static"))),
            cache_node("set", " set ", Some(json!("static"))),
            cache_node(
                "delete",
                "DELETE",
                Some(json!({"nested": [false, {"key": "static"}]})),
            ),
            cache_node(
                "valid",
                "GET",
                Some(json!(["users", "@execution.cache_generation"])),
            ),
            NodeDefinition {
                id: "not-cache".into(),
                operation: Operation::Mapping,
                ..Default::default()
            },
        ];
        let selected = BTreeSet::from([
            "set".to_string(),
            "delete".to_string(),
            "valid".to_string(),
            "not-cache".to_string(),
        ]);
        let mut scoped = IssueCollector::new();
        let base = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "collaboration-base".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            vec![
                NodeDefinition {
                    id: "start".into(),
                    operation: Operation::Mapping,
                    ..Default::default()
                },
                NodeDefinition {
                    id: "source".into(),
                    operation: Operation::Mapping,
                    ..Default::default()
                },
            ],
        );
        let registry = registry();
        let add = DocumentOperation {
            operation_id: "01-add".into(),
            actor_id: "actor".into(),
            sequence: 1,
            parent_revision: 0,
            kind: DocumentOperationKind::AddNode {
                name: "next".into(),
                node_type: "mapping".into(),
                input: serde_json::Map::from_iter([("value".into(), json!(1))]),
            },
        };
        let update = DocumentOperation {
            operation_id: "02-update".into(),
            actor_id: "actor".into(),
            sequence: 2,
            parent_revision: 1,
            kind: DocumentOperationKind::UpdateInput {
                name: "next".into(),
                input: serde_json::Map::from_iter([("value".into(), json!(2))]),
            },
        };

        // Act
        CacheContractValidator::collect_scoped_cache_input_issues(&mut scoped, &nodes, &selected);
        let after_add = CollaborativeMerger::apply(&base, 0, &[add], &registry).expect("add node");
        let after_update = CollaborativeMerger::apply(&after_add.document, 1, &[update], &registry)
            .expect("update node");
        let after_connect = CollaborativeMerger::apply(
            &after_update.document,
            2,
            &[DocumentOperation {
                operation_id: "03-connect".into(),
                actor_id: "actor".into(),
                sequence: 3,
                parent_revision: 2,
                kind: DocumentOperationKind::Connect {
                    source: "source".into(),
                    target: "next".into(),
                    handle: "succeeded".into(),
                    matcher: None,
                },
            }],
            &registry,
        )
        .expect("connect nodes");
        let after_disconnect = CollaborativeMerger::apply(
            &after_connect.document,
            3,
            &[DocumentOperation {
                operation_id: "04-disconnect".into(),
                actor_id: "actor".into(),
                sequence: 4,
                parent_revision: 3,
                kind: DocumentOperationKind::Disconnect {
                    source: "source".into(),
                    target: "next".into(),
                    handle: "succeeded".into(),
                    edge_index: 0,
                },
            }],
            &registry,
        )
        .expect("disconnect edge");
        let after_remove = CollaborativeMerger::apply(
            &after_disconnect.document,
            4,
            &[DocumentOperation {
                operation_id: "05-remove".into(),
                actor_id: "actor".into(),
                sequence: 5,
                parent_revision: 4,
                kind: DocumentOperationKind::RemoveNode {
                    name: "next".into(),
                },
            }],
            &registry,
        )
        .expect("remove node");
        let failed = CollaborativeMerger::apply(
            &after_remove.document,
            5,
            &[DocumentOperation {
                operation_id: "06-failed".into(),
                actor_id: "actor".into(),
                sequence: 6,
                parent_revision: 5,
                kind: DocumentOperationKind::UpdateInput {
                    name: "missing".into(),
                    input: serde_json::Map::new(),
                },
            }],
            &registry,
        )
        .expect("failed mutation is a conflict");

        // Assert
        let scoped_issues = scoped.into_issues();
        assert!(
            scoped_issues
                .iter()
                .any(|issue| issue.code == "cache_generation_required")
        );
        assert_eq!(scoped_issues.len(), 1);
        assert!(after_add.document.node("next").is_some());
        assert_eq!(
            after_update.document.node("next").unwrap().input["value"],
            2
        );
        assert_eq!(after_connect.document.edges.len(), 1);
        assert!(after_disconnect.document.edges.is_empty());
        assert!(after_remove.document.node("next").is_none());
        assert!(
            failed
                .conflicts
                .iter()
                .any(|conflict| conflict.kind == MergeConflictKind::ApplicationError)
        );
    }

    #[test]
    fn validated_document_cache_covers_eviction_global_hooks_and_canonical_paths() {
        // Arrange
        let document = |id: &str, node: &str| WorkflowDocument {
            api_version: Version::new(1, 0, 0),
            workflow: Workflow {
                id: id.into(),
                entry: vec![node.into()],
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                input_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Default::default()
            },
            event_catalog: None,
            consts: Vec::new(),
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            hooks: LifecycleHooks {
                success: Some(Box::new(NodeDefinition {
                    id: "success-hook".into(),
                    operation: Operation::Mapping,
                    output_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    ..Default::default()
                })),
                ..Default::default()
            },
            node_templates: Default::default(),
            edges: Vec::new(),
            edges_exhaustive: None,
            nodes: vec![NodeDefinition {
                id: node.into(),
                operation: Operation::Mapping,
                output_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Default::default()
            }],
        };
        let first_document = document("cache-first", "first");
        let second_document = document("cache-second", "second");
        let registry = registry();
        let cache = ValidatedDocumentCache::new(1);

        // Act
        let first = cache
            .get_or_validate(&first_document, &registry)
            .expect("first validation");
        let second = cache
            .get_or_validate(&second_document, &registry)
            .expect("second validation");
        let stats = cache.stats();
        let global = ValidatedDocumentCache::global()
            .get_or_validate(&second_document, &registry)
            .expect("global validation");
        let document_copy = first.as_ref().clone().into_document();
        cache.set_capacity(0);
        cache.clear();

        // Assert
        assert_eq!(stats.misses, 2);
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.entries, 1);
        assert_eq!(first.definition_hash().len(), 64);
        assert_eq!(second.document().workflow.id, "cache-second");
        assert_eq!(first.catalog_fingerprint(), registry.catalog_fingerprint());
        assert_eq!(document_copy.workflow.id, "cache-first");
        assert!(first.input_validator().is_some());
        assert!(first.output_validator("first").is_some());
        assert!(first.hook_output_validator(HookMoment::Success).is_some());
        assert!(first.hook_output_validator(HookMoment::Init).is_none());
        assert_eq!(global.document().workflow.id, "cache-second");
        assert_eq!(cache.stats().entries, 0);
    }
}
