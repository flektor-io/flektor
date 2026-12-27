use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::authoring_semantic;
use flektor_contracts::domain::workflow::{Endpoint, WorkflowFunction};
use flektor_core::application::semantic::{AuthoringNode, AuthoringWorkflow, OperationCatalog};
use flektor_core::expressions::{
    AtReference, ExprError, ExprPlan, ExpressionDependency, REFERENCE_PREFIXES, ReferenceError,
    ReferenceKind,
};
use flektor_plugin_sdk::json_schema::{SchemaLimits, SchemaValidationError, SchemaValidator};
use url::Url;

use super::{AuthoringProfile, Diagnostic, DiagnosticSeverity};

const MAX_SUGGESTIONS: usize = 5;
const MAX_SUGGESTION_DISTANCE: usize = 4;
pub(super) const VALID_EDGE_OUTCOMES: [&str; 4] = ["failed", "succeeded", "skipped", "timed_out"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Depth of authoring workflow validation.
pub enum ValidationLevel {
    /// Checks document structure and authoring invariants.
    Structural,
    /// Also checks operations against the registered catalog.
    Catalog,
    /// Also checks semantic dependencies and reference relationships.
    Semantic,
}

#[derive(Clone, Copy, Default)]
struct ReferenceScope {
    item: bool,
    accumulator: bool,
    error: bool,
    outcome: bool,
}

#[derive(Clone, Debug)]
enum CompileFailure {
    UnknownOperator(String),
    InvalidShape {
        operator: Option<String>,
        expected: Option<String>,
    },
}

#[derive(Clone, Debug)]
struct NodeReferenceUse {
    current: usize,
    referenced: usize,
    path: String,
    subject: String,
}

pub(super) fn validate(
    document: &AuthoringWorkflow,
    catalog: &OperationCatalog,
    profile: Option<&AuthoringProfile>,
) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    if let Some(profile) = profile
        && profile
            .catalog_digest()
            .is_some_and(|digest| digest != catalog.digest.as_str())
    {
        diagnostics.push(
            Diagnostic::new("catalog_digest_mismatch", "profile.catalogDigest")
                .with_expected("the operation-catalog digest used by this validator")
                .with_docs("features/24#contract-owners")
                .with_severity(DiagnosticSeverity::Error),
        );
    }
    validate_input_schemas(document, catalog, &mut diagnostics);
    validate_functions(document, profile, &mut diagnostics);

    let node_index = document
        .nodes
        .iter()
        .enumerate()
        .map(|(index, node)| (node.id.as_str(), index))
        .collect::<BTreeMap<_, _>>();
    let mut compile_cache =
        BTreeMap::<String, Result<Vec<ExpressionDependency>, CompileFailure>>::new();
    let mut node_references = Vec::new();

    for (index, node) in document.nodes.iter().enumerate() {
        let path = format!("nodes[{index}].input");
        validate_expression_source(
            &node.input,
            &path,
            Some(index),
            ReferenceScope::default(),
            &node_index,
            profile,
            &mut compile_cache,
            &mut node_references,
            &mut diagnostics,
        );
        if let Some(precondition) = &node.precondition {
            validate_expression_source(
                precondition,
                &format!("nodes[{index}].precondition"),
                Some(index),
                ReferenceScope::default(),
                &node_index,
                profile,
                &mut compile_cache,
                &mut node_references,
                &mut diagnostics,
            );
        }
        if let Some(retries) = &node.retries
            && let Some(retry_if) = &retries.retry_if
        {
            validate_expression_source(
                &Value::Object(retry_if.clone()),
                &format!("nodes[{index}].retries.retryIf"),
                Some(index),
                ReferenceScope {
                    error: true,
                    ..ReferenceScope::default()
                },
                &node_index,
                profile,
                &mut compile_cache,
                &mut node_references,
                &mut diagnostics,
            );
        }
        if let Some(repeat) = &node.repeat {
            validate_serialized_source(
                repeat,
                &format!("nodes[{index}].repeat"),
                Some(index),
                ReferenceScope::default(),
                &node_index,
                profile,
                &mut compile_cache,
                &mut node_references,
                &mut diagnostics,
            );
        }
        if !node.with.is_empty() {
            validate_expression_source(
                &Value::Object(node.with.clone().into_iter().collect()),
                &format!("nodes[{index}].with"),
                Some(index),
                ReferenceScope::default(),
                &node_index,
                profile,
                &mut compile_cache,
                &mut node_references,
                &mut diagnostics,
            );
        }
        if let Some(profile) = profile {
            validate_profile_node(node, index, catalog, profile, &mut diagnostics);
        }
    }

    if let Some(consts) = &document.consts {
        for (index, entry) in consts.iter().enumerate() {
            for (name, value) in entry {
                validate_expression_source(
                    value,
                    &format!("consts[{index}].{name}"),
                    None,
                    ReferenceScope::default(),
                    &node_index,
                    profile,
                    &mut compile_cache,
                    &mut node_references,
                    &mut diagnostics,
                );
            }
        }
    }
    for (index, entry) in document.lets.iter().enumerate() {
        for (name, value) in entry {
            validate_expression_source(
                value,
                &format!("lets[{index}].{name}"),
                None,
                ReferenceScope::default(),
                &node_index,
                profile,
                &mut compile_cache,
                &mut node_references,
                &mut diagnostics,
            );
        }
    }

    for (index, edge) in document.edges.iter().enumerate() {
        if let Some(condition) = &edge.when {
            validate_expression_source(
                &Value::Object(condition.clone()),
                &format!("edges[{index}].when"),
                None,
                ReferenceScope::default(),
                &node_index,
                profile,
                &mut compile_cache,
                &mut node_references,
                &mut diagnostics,
            );
        }
    }

    for (index, trigger) in document.workflow.invocation_triggers.iter().enumerate() {
        validate_serialized_source(
            trigger,
            &format!("workflow.invocationTriggers[{index}]"),
            None,
            ReferenceScope::default(),
            &node_index,
            profile,
            &mut compile_cache,
            &mut node_references,
            &mut diagnostics,
        );
    }

    for (index, defer) in document.defers.iter().enumerate() {
        validate_serialized_source(
            &defer.input,
            &format!("defers[{index}].input"),
            None,
            ReferenceScope::default(),
            &node_index,
            profile,
            &mut compile_cache,
            &mut node_references,
            &mut diagnostics,
        );
        validate_serialized_source(
            &defer.idempotency,
            &format!("defers[{index}].idempotency"),
            None,
            ReferenceScope::default(),
            &node_index,
            profile,
            &mut compile_cache,
            &mut node_references,
            &mut diagnostics,
        );
    }

    for (fragment_name, fragment) in &document.fragments {
        for (index, node) in fragment.nodes.iter().enumerate() {
            let path = format!("fragments[{fragment_name}].nodes[{index}].input");
            validate_expression_source(
                &node.input,
                &path,
                None,
                ReferenceScope::default(),
                &node_index,
                profile,
                &mut compile_cache,
                &mut node_references,
                &mut diagnostics,
            );
        }
    }

    validate_reference_order(document, &node_index, &node_references, &mut diagnostics);
    diagnostics
}

fn validate_functions(
    document: &AuthoringWorkflow,
    profile: Option<&AuthoringProfile>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let mut declared_names = BTreeSet::new();
    for (index, function) in document.functions.iter().enumerate() {
        if let Err(reason) = function.validate() {
            diagnostics.push(
                Diagnostic::new(
                    "invalid_function_declaration",
                    format!("functions[{index}]"),
                )
                .with_expected(reason)
                .with_docs("features/03#expression-functions")
                .with_severity(DiagnosticSeverity::Error),
            );
        }
        if !declared_names.insert(function.name.as_str()) {
            diagnostics.push(
                Diagnostic::new(
                    "duplicate_function_declaration",
                    format!("functions[{index}]"),
                )
                .with_subject(function.name.clone())
                .with_severity(DiagnosticSeverity::Error),
            );
        }
        if profile
            .and_then(AuthoringProfile::functions)
            .is_some_and(|available| {
                !available.iter().any(|candidate| {
                    candidate.name == function.name
                        && candidate.version == function.version
                        && candidate.args == function.args
                })
            })
        {
            diagnostics.push(
                Diagnostic::new("function_unavailable", format!("functions[{index}]"))
                    .with_subject(function.name.clone())
                    .with_expected(
                        "a function name, version, and arity included in the authoring profile",
                    )
                    .with_docs("features/03#expression-functions")
                    .with_severity(DiagnosticSeverity::Error),
            );
        }
    }
    if let Some(profile_functions) = profile.and_then(AuthoringProfile::functions) {
        let mut names = BTreeSet::new();
        for (index, function) in profile_functions.iter().enumerate() {
            if function.validate().is_err() || !names.insert(function.name.as_str()) {
                diagnostics.push(
                    Diagnostic::new(
                        "invalid_function_profile",
                        format!("profile.functions[{index}]"),
                    )
                    .with_subject(function.name.clone())
                    .with_severity(DiagnosticSeverity::Error),
                );
            }
        }
    }
    if let Ok(value) = serde_json::to_value(document) {
        walk_function_calls(&value, "document", &document.functions, diagnostics);
    }
}

fn walk_function_calls(
    value: &Value,
    path: &str,
    declarations: &[WorkflowFunction],
    diagnostics: &mut Vec<Diagnostic>,
) {
    match value {
        Value::Object(object) => {
            if object.len() == 1
                && let Some(raw) = object.get("$call")
            {
                let Some(raw) = raw.as_object() else {
                    diagnostics.push(
                        Diagnostic::new("invalid_expression_shape", path)
                            .with_expected("$call with fn and args fields")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                    return;
                };
                let Some(name) = raw.get("fn").and_then(Value::as_str) else {
                    diagnostics.push(
                        Diagnostic::new("function_name_dynamic", format!("{path}.$call.fn"))
                            .with_expected("a string literal naming a declared function")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                    return;
                };
                let Some(args) = raw.get("args").and_then(Value::as_array) else {
                    diagnostics.push(
                        Diagnostic::new("invalid_expression_shape", format!("{path}.$call.args"))
                            .with_expected("an array of expression arguments")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                    return;
                };
                match declarations.iter().find(|function| function.name == name) {
                    None => diagnostics.push(
                        Diagnostic::new("function_undeclared", format!("{path}.$call.fn"))
                            .with_subject(name)
                            .with_expected("a function declared by the workflow")
                            .with_docs("features/03#expression-functions")
                            .with_severity(DiagnosticSeverity::Error),
                    ),
                    Some(function) if args.len() != usize::from(function.args) => diagnostics.push(
                        Diagnostic::new("function_arity", format!("{path}.$call.args"))
                            .with_subject(name)
                            .with_expected(format!("{} arguments", function.args))
                            .with_severity(DiagnosticSeverity::Error),
                    ),
                    Some(_) => {}
                }
                for (index, argument) in args.iter().enumerate() {
                    walk_function_calls(
                        argument,
                        &format!("{path}.$call.args[{index}]"),
                        declarations,
                        diagnostics,
                    );
                }
                return;
            }
            for (key, child) in object {
                walk_function_calls(child, &format!("{path}.{key}"), declarations, diagnostics);
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                walk_function_calls(
                    child,
                    &format!("{path}[{index}]"),
                    declarations,
                    diagnostics,
                );
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn validate_input_schemas(
    document: &AuthoringWorkflow,
    catalog: &OperationCatalog,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let mut validators = BTreeMap::<String, Result<SchemaValidator, ()>>::new();
    for (index, node) in document.nodes.iter().enumerate() {
        let Some(operation) = catalog.find(&node.operation) else {
            continue;
        };
        if !validators.contains_key(&operation.name) {
            let compiled =
                SchemaValidator::compile_value(&operation.input_schema, SchemaLimits::default())
                    .map_err(|_| ());
            validators.insert(operation.name.clone(), compiled);
        }
        let Some(Ok(validator)) = validators.get(&operation.name) else {
            diagnostics.push(
                Diagnostic::new("invalid_document", format!("nodes[{index}].input"))
                    .with_subject(operation.name.clone())
                    .with_expected("a valid operation input schema")
                    .with_docs("features/07#validation-and-compilation")
                    .with_severity(DiagnosticSeverity::Error),
            );
            continue;
        };
        match validator.validate_report(&node.input) {
            Ok(report) => {
                for violation in report.violations {
                    let mut diagnostic = Diagnostic::new(
                        "operation_input_mismatch",
                        format!(
                            "nodes[{index}].input{}",
                            schema_pointer_path(&violation.pointer)
                        ),
                    )
                    .with_subject(operation.name.clone())
                    .with_expected("input matching the operation schema")
                    .with_docs("features/07#validation-and-compilation")
                    .with_severity(DiagnosticSeverity::Error);
                    diagnostic.actual = Some(violation.rule.to_owned());
                    diagnostics.push(diagnostic);
                }
                if report.truncated {
                    diagnostics.push(
                        Diagnostic::new(
                            "operation_input_mismatch",
                            format!("nodes[{index}].input"),
                        )
                        .with_subject(operation.name.clone())
                        .with_expected("input matching the operation schema")
                        .with_docs("features/07#validation-and-compilation")
                        .with_severity(DiagnosticSeverity::Error),
                    );
                }
            }
            Err(error) => {
                let actual = match error {
                    SchemaValidationError::InstanceTooLarge => "instance_size_limit",
                    SchemaValidationError::StepBudgetExceeded => "validation_step_limit",
                    SchemaValidationError::Cancelled => "cancelled",
                    SchemaValidationError::DeadlineExceeded => "deadline_exceeded",
                    _ => "validation_failed",
                };
                diagnostics.push(
                    Diagnostic::new("operation_input_mismatch", format!("nodes[{index}].input"))
                        .with_subject(operation.name.clone())
                        .with_expected("input matching the operation schema")
                        .with_docs("features/07#validation-and-compilation")
                        .with_severity(DiagnosticSeverity::Error)
                        .with_actual(actual),
                );
            }
        }
    }
}

fn validate_profile_node(
    node: &AuthoringNode,
    index: usize,
    catalog: &OperationCatalog,
    profile: &AuthoringProfile,
    diagnostics: &mut Vec<Diagnostic>,
) {
    if catalog.find(&node.operation).is_some()
        && profile
            .operations()
            .is_some_and(|operations| !operations.contains(&node.operation))
    {
        diagnostics.push(
            Diagnostic::new("operation_not_enabled", format!("nodes[{index}].operation"))
                .with_subject(node.operation.clone())
                .with_expected("an operation enabled by the Host")
                .with_suggestions(nearest_names(
                    &node.operation,
                    profile
                        .operations()
                        .into_iter()
                        .flatten()
                        .map(String::as_str),
                ))
                .with_docs("features/07#validation-and-compilation")
                .with_severity(DiagnosticSeverity::Error),
        );
    }

    let Some(input) = node.input.as_object() else {
        return;
    };

    if let Some(name) = input.get("connectionProfile").and_then(Value::as_str) {
        let connector = connection_connector_for_operation(&node.operation);
        let names = connector
            .as_ref()
            .and_then(|connector| profile.connection_profiles().get(connector));
        let known = if connector.is_some() {
            names.is_some_and(|names| names.contains(name))
        } else {
            profile
                .connection_profiles()
                .values()
                .any(|names| names.contains(name))
        };
        let has_connection_inventory =
            profile.version().is_some() || !profile.connection_profiles().is_empty();
        if !name.starts_with('@') && !known && has_connection_inventory {
            let suggestions = if connector.is_some() {
                names
                    .into_iter()
                    .flat_map(BTreeSet::iter)
                    .map(String::as_str)
                    .collect::<Vec<_>>()
            } else {
                profile
                    .connection_profiles()
                    .values()
                    .flat_map(BTreeSet::iter)
                    .map(String::as_str)
                    .collect::<Vec<_>>()
            };
            diagnostics.push(
                Diagnostic::new(
                    "unknown_connection_profile",
                    format!("nodes[{index}].input.connectionProfile"),
                )
                .with_expected("a connection profile included in the authoring profile")
                .with_suggestions(nearest_names(name, suggestions.into_iter()))
                .with_docs("features/21#configuration-profiles")
                .with_severity(DiagnosticSeverity::Error),
            );
        } else if !name.starts_with('@')
            && !known
            && profile.connection_profiles().is_empty()
            && profile.has_binding_inventory()
            && !profile.binding_names().contains(name)
        {
            push_unknown_legacy_binding(name, index, "connectionProfile", profile, diagnostics);
        }
    }

    let messaging_operation =
        node.operation.starts_with("FLEKTOR.MESSAGING:") || node.operation == "core.wait_event";
    if let Some(name) = input.get("resource").and_then(Value::as_str)
        && messaging_operation
    {
        if let Some(messaging) = profile.messaging() {
            if !name.starts_with('@') && !messaging.resources().contains(name) {
                diagnostics.push(
                    Diagnostic::new(
                        "unknown_messaging_resource",
                        format!("nodes[{index}].input.resource"),
                    )
                    .with_expected("a messaging resource included in the authoring profile")
                    .with_suggestions(nearest_names(
                        name,
                        messaging.resources().iter().map(String::as_str),
                    ))
                    .with_docs("features/18-18-messaging")
                    .with_severity(DiagnosticSeverity::Error),
                );
            }
        } else if !name.starts_with('@')
            && profile.has_binding_inventory()
            && !profile.binding_names().contains(name)
        {
            push_unknown_legacy_binding(name, index, "resource", profile, diagnostics);
        }
    }

    if let Some(name) = input.get("subscription").and_then(Value::as_str)
        && messaging_operation
        && let Some(messaging) = profile.messaging()
        && !name.starts_with('@')
    {
        let subscription_names = messaging.subscriptions().values();
        let known = subscription_names.clone().any(|names| names.contains(name));
        if !known {
            diagnostics.push(
                Diagnostic::new(
                    "unknown_messaging_subscription",
                    format!("nodes[{index}].input.subscription"),
                )
                .with_expected("a subscription included in the authoring profile")
                .with_suggestions(nearest_names(
                    name,
                    subscription_names.flat_map(|names| names.iter().map(String::as_str)),
                ))
                .with_docs("features/18-18-messaging")
                .with_severity(DiagnosticSeverity::Error),
            );
        }
    }

    validate_egress_value(
        &node.input,
        &format!("nodes[{index}].input"),
        profile,
        diagnostics,
    );
}

fn connection_connector_for_operation(operation: &str) -> Option<String> {
    let namespace = operation.strip_prefix("FLEKTOR.")?.split(':').next()?;
    Some(format!(
        "flektor-{}",
        namespace.to_ascii_lowercase().replace('_', "-")
    ))
}

fn push_unknown_legacy_binding(
    name: &str,
    index: usize,
    field: &str,
    profile: &AuthoringProfile,
    diagnostics: &mut Vec<Diagnostic>,
) {
    diagnostics.push(
        Diagnostic::new(
            "unknown_binding_name",
            format!("nodes[{index}].input.{field}"),
        )
        .with_subject(name)
        .with_expected("a binding name included in the authoring profile")
        .with_suggestions(nearest_names(
            name,
            profile.binding_names().iter().map(String::as_str),
        ))
        .with_docs("features/18#conectores")
        .with_severity(DiagnosticSeverity::Error),
    );
}

fn validate_egress_value(
    value: &Value,
    path: &str,
    profile: &AuthoringProfile,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let Some(egress) = profile.egress().filter(|egress| egress.origins_included()) else {
        return;
    };
    match value {
        Value::Object(properties) => {
            for (name, child) in properties {
                let child_path = format!("{path}.{name}");
                if matches!(name.as_str(), "endpoint" | "url" | "uri" | "destination")
                    && let Value::String(raw) = child
                    && let Ok(url) = Url::parse(raw)
                    && matches!(url.scheme(), "http" | "https")
                {
                    let origin = url.origin().ascii_serialization();
                    if !url.username().is_empty()
                        || url.password().is_some()
                        || !egress.allowed_origins().contains(&origin)
                    {
                        diagnostics.push(
                            Diagnostic::new("origin_not_allowed", child_path)
                                .with_expected(
                                    "an HTTP(S) origin included in the authoring profile",
                                )
                                .with_docs("features/23#dns-pinning-de-egress")
                                .with_severity(DiagnosticSeverity::Error),
                        );
                    }
                } else {
                    validate_egress_value(child, &child_path, profile, diagnostics);
                }
            }
        }
        Value::Array(items) => {
            for (child_index, child) in items.iter().enumerate() {
                validate_egress_value(
                    child,
                    &format!("{path}[{child_index}]"),
                    profile,
                    diagnostics,
                );
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The serialized-source adapter forwards the explicit per-document validation context unchanged."
)]
fn validate_serialized_source<T: Serialize>(
    value: &T,
    path: &str,
    current_node: Option<usize>,
    scope: ReferenceScope,
    node_index: &BTreeMap<&str, usize>,
    profile: Option<&AuthoringProfile>,
    compile_cache: &mut BTreeMap<String, Result<Vec<ExpressionDependency>, CompileFailure>>,
    node_references: &mut Vec<NodeReferenceUse>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    if let Ok(value) = serde_json::to_value(value) {
        validate_expression_source(
            &value,
            path,
            current_node,
            scope,
            node_index,
            profile,
            compile_cache,
            node_references,
            diagnostics,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn validate_expression_source(
    value: &Value,
    path: &str,
    current_node: Option<usize>,
    scope: ReferenceScope,
    node_index: &BTreeMap<&str, usize>,
    profile: Option<&AuthoringProfile>,
    compile_cache: &mut BTreeMap<String, Result<Vec<ExpressionDependency>, CompileFailure>>,
    node_references: &mut Vec<NodeReferenceUse>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let mut malformed_reference = false;
    scan_references(
        value,
        path,
        scope,
        current_node,
        node_index,
        profile,
        node_references,
        diagnostics,
        &mut malformed_reference,
    );

    let fingerprint = expression_fingerprint(value);
    if !compile_cache.contains_key(&fingerprint) {
        let result = ExprPlan::compile(value)
            .map(|plan| plan.dependencies())
            .map_err(compile_failure);
        compile_cache.insert(fingerprint.clone(), result);
    }
    let Some(Err(error)) = compile_cache.get(&fingerprint) else {
        return;
    };
    if malformed_reference && matches!(error, CompileFailure::InvalidShape { operator: None, .. }) {
        return;
    }
    diagnostics.push(compile_diagnostic(error, path));
}

#[allow(clippy::too_many_arguments)]
fn scan_references(
    value: &Value,
    path: &str,
    scope: ReferenceScope,
    current_node: Option<usize>,
    node_index: &BTreeMap<&str, usize>,
    profile: Option<&AuthoringProfile>,
    node_references: &mut Vec<NodeReferenceUse>,
    diagnostics: &mut Vec<Diagnostic>,
    malformed_reference: &mut bool,
) {
    match value {
        Value::String(raw) if raw.trim_start().starts_with('@') => {
            let reference = match AtReference::parse(raw) {
                Ok(reference) => reference,
                Err(ReferenceError::UnknownPrefix(_)) => {
                    *malformed_reference = true;
                    let prefix = raw.trim().split(['.', '[']).next().unwrap_or_default();
                    diagnostics.push(
                        Diagnostic::new("unknown_reference_prefix", path)
                            .with_subject(prefix)
                            .with_expected("a supported workflow reference prefix")
                            .with_suggestions(reference_suggestions(prefix))
                            .with_docs("features/03#reference-values")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                    return;
                }
                Err(_) => {
                    *malformed_reference = true;
                    diagnostics.push(
                        Diagnostic::new("invalid_expression_shape", path)
                            .with_expected("a valid workflow reference")
                            .with_docs("features/03#reference-values")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                    return;
                }
            };

            let forbidden = match reference.kind {
                ReferenceKind::Item => !scope.item,
                ReferenceKind::Accumulator => !scope.accumulator,
                ReferenceKind::Outcome => !scope.outcome,
                ReferenceKind::Error => !scope.error,
                _ => false,
            };
            if forbidden {
                diagnostics.push(
                    Diagnostic::new("forbidden_reference", path)
                        .with_subject(reference_prefix(&reference.kind))
                        .with_expected("a reference available in this expression scope")
                        .with_docs("features/03#reference-values")
                        .with_severity(DiagnosticSeverity::Error),
                );
            }

            if let Some(profile) = profile {
                if reference.kind == ReferenceKind::Secret
                    && profile.has_secret_inventory()
                    && let Some(name) = reference.secret_key
                    && !profile.secret_names().contains(name)
                {
                    diagnostics.push(
                        Diagnostic::new("unknown_secret_name", path)
                            .with_subject(name)
                            .with_expected("a secret alias included in the authoring profile")
                            .with_suggestions(nearest_names(
                                name,
                                profile.secret_names().iter().map(String::as_str),
                            ))
                            .with_docs("features/23#secrets")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                }
                if reference.kind == ReferenceKind::Config
                    && profile.has_binding_inventory()
                    && let Some(name) = reference.json_path.as_deref().and_then(config_binding_name)
                    && !profile.binding_names().contains(name)
                {
                    diagnostics.push(
                        Diagnostic::new("unknown_binding_name", path)
                            .with_subject(name)
                            .with_expected("a binding name included in the authoring profile")
                            .with_suggestions(nearest_names(
                                name,
                                profile.binding_names().iter().map(String::as_str),
                            ))
                            .with_docs("features/21#configuration-profiles")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                }
            }

            if let Some(node) = reference.node {
                if let Some(&referenced) = node_index.get(node) {
                    if let Some(current) = current_node {
                        node_references.push(NodeReferenceUse {
                            current,
                            referenced,
                            path: path.to_owned(),
                            subject: node.to_owned(),
                        });
                    }
                } else {
                    let names = node_index.keys().copied();
                    diagnostics.push(
                        Diagnostic::new("unresolved_reference", path)
                            .with_subject(node)
                            .with_expected("a node id declared in this workflow")
                            .with_suggestions(nearest_names(node, names))
                            .with_docs("features/07#validation-and-compilation")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                }
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                scan_references(
                    item,
                    &format!("{path}[{index}]"),
                    scope,
                    current_node,
                    node_index,
                    profile,
                    node_references,
                    diagnostics,
                    malformed_reference,
                );
            }
        }
        Value::Object(map) if map.len() == 1 => {
            if let Some((operator, argument)) = map.iter().next()
                && operator.starts_with('$')
            {
                if let Some(fields) = argument.as_object() {
                    for (field, child) in fields {
                        let nested_scope = operator_scope(operator, field, scope);
                        scan_references(
                            child,
                            &format!("{path}.{operator}.{field}"),
                            nested_scope,
                            current_node,
                            node_index,
                            profile,
                            node_references,
                            diagnostics,
                            malformed_reference,
                        );
                    }
                } else {
                    scan_references(
                        argument,
                        &format!("{path}.{operator}"),
                        scope,
                        current_node,
                        node_index,
                        profile,
                        node_references,
                        diagnostics,
                        malformed_reference,
                    );
                }
                return;
            }
            for (key, child) in map {
                scan_references(
                    child,
                    &format!("{path}.{key}"),
                    scope,
                    current_node,
                    node_index,
                    profile,
                    node_references,
                    diagnostics,
                    malformed_reference,
                );
            }
        }
        Value::Object(map) => {
            for (key, child) in map {
                scan_references(
                    child,
                    &format!("{path}.{key}"),
                    scope,
                    current_node,
                    node_index,
                    profile,
                    node_references,
                    diagnostics,
                    malformed_reference,
                );
            }
        }
        Value::String(_) | Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn operator_scope(operator: &str, field: &str, parent: ReferenceScope) -> ReferenceScope {
    let operator = operator.to_ascii_lowercase();
    let field = field.to_ascii_lowercase();
    let item_field = match operator.as_str() {
        "$map" | "$flatmap" | "$mapkeys" | "$mapvalues" => field == "to",
        "$filter" | "$find" | "$some" | "$every" | "$partition" => field == "where",
        "$sumby" | "$avgby" | "$minby" | "$maxby" => field == "select" || field == "where",
        "$countby" | "$groupby" | "$keyby" | "$uniqueby" => field == "by",
        _ => false,
    };
    let fold_fields = operator == "$reduce" && field == "with";
    ReferenceScope {
        item: parent.item || item_field || fold_fields,
        accumulator: parent.accumulator || fold_fields,
        error: parent.error,
        outcome: parent.outcome,
    }
}

fn validate_reference_order(
    document: &AuthoringWorkflow,
    node_index: &BTreeMap<&str, usize>,
    references: &[NodeReferenceUse],
    diagnostics: &mut Vec<Diagnostic>,
) {
    let count = document.nodes.len();
    let mut graph = vec![Vec::new(); count];
    for edge in &document.edges {
        let mut from = Vec::new();
        let mut to = Vec::new();
        collect_endpoint_nodes(&edge.from, &mut from);
        collect_endpoint_nodes(&edge.to, &mut to);
        for source in from {
            if let Some(&source_index) = node_index.get(source.as_str()) {
                for target in &to {
                    if let Some(&target_index) = node_index.get(target.as_str()) {
                        graph[source_index].push(target_index);
                    }
                }
            }
        }
    }
    for reference in references {
        graph[reference.referenced].push(reference.current);
    }
    for outgoing in &mut graph {
        outgoing.sort_unstable();
        outgoing.dedup();
    }

    let (components, component_sizes) = strongly_connected_components(&graph);
    for reference in references {
        if components[reference.current] == components[reference.referenced]
            && (reference.current == reference.referenced
                || component_sizes[components[reference.current]] > 1)
        {
            diagnostics.push(
                Diagnostic::new("node_reference_order", &reference.path)
                    .with_subject(&reference.subject)
                    .with_expected("the referenced node can complete before this node")
                    .with_docs("features/07#validation-and-compilation")
                    .with_severity(DiagnosticSeverity::Error),
            );
        }
    }
}

fn collect_endpoint_nodes(endpoint: &Endpoint, output: &mut Vec<String>) {
    match endpoint {
        Endpoint::Node(name) => output.push(name.clone()),
        Endpoint::Reference(reference) => output.push(reference.node.clone()),
        Endpoint::All(group) => {
            for child in &group.all {
                collect_endpoint_nodes(child, output);
            }
        }
        Endpoint::Any(group) => {
            for child in &group.any {
                collect_endpoint_nodes(child, output);
            }
        }
    }
}

fn strongly_connected_components(graph: &[Vec<usize>]) -> (Vec<usize>, Vec<usize>) {
    let mut visited = vec![false; graph.len()];
    let mut finish = Vec::with_capacity(graph.len());
    for root in 0..graph.len() {
        if visited[root] {
            continue;
        }
        visited[root] = true;
        let mut stack = vec![(root, 0usize)];
        while !stack.is_empty() {
            let last = stack.len() - 1;
            let node = stack[last].0;
            if stack[last].1 < graph[node].len() {
                let target = graph[node][stack[last].1];
                stack[last].1 += 1;
                if !visited[target] {
                    visited[target] = true;
                    stack.push((target, 0));
                }
            } else {
                finish.push(node);
                stack.pop();
            }
        }
    }

    let mut reverse = vec![Vec::new(); graph.len()];
    for (source, targets) in graph.iter().enumerate() {
        for &target in targets {
            reverse[target].push(source);
        }
    }
    let mut components = vec![usize::MAX; graph.len()];
    let mut component_sizes = Vec::new();
    for root in finish.into_iter().rev() {
        if components[root] != usize::MAX {
            continue;
        }
        let component = component_sizes.len();
        let mut size = 0;
        let mut stack = vec![root];
        components[root] = component;
        while let Some(node) = stack.pop() {
            size += 1;
            for &source in &reverse[node] {
                if components[source] == usize::MAX {
                    components[source] = component;
                    stack.push(source);
                }
            }
        }
        component_sizes.push(size);
    }
    (components, component_sizes)
}

fn compile_failure(error: ExprError) -> CompileFailure {
    match error {
        ExprError::UnknownOperator { operator } => CompileFailure::UnknownOperator(operator),
        ExprError::OperatorArity { operator, expected } => CompileFailure::InvalidShape {
            operator: Some(operator.to_owned()),
            expected: Some(expected.to_owned()),
        },
        ExprError::OperatorField {
            operator, issue, ..
        } => CompileFailure::InvalidShape {
            operator: Some(operator.to_owned()),
            expected: Some(issue.to_owned()),
        },
        _ => CompileFailure::InvalidShape {
            operator: error.operator().map(str::to_owned),
            expected: None,
        },
    }
}

fn compile_diagnostic(error: &CompileFailure, path: &str) -> Diagnostic {
    match error {
        CompileFailure::UnknownOperator(operator) => {
            let names = authoring_semantic::EXPRESSION_OPERATORS
                .iter()
                .map(|(name, _)| *name);
            Diagnostic::new("unknown_expression_operator", path)
                .with_subject(operator)
                .with_expected("an expression operator from the generated catalog")
                .with_suggestions(nearest_names(operator, names))
                .with_docs("features/03#expression-operators")
                .with_severity(DiagnosticSeverity::Error)
        }
        CompileFailure::InvalidShape { operator, expected } => {
            let mut diagnostic = Diagnostic::new("invalid_expression_shape", path)
                .with_expected(expected.as_deref().unwrap_or("a valid expression shape"))
                .with_docs("features/03#expression-operators")
                .with_severity(DiagnosticSeverity::Error);
            diagnostic.subject.clone_from(operator);
            diagnostic
        }
    }
}

fn expression_fingerprint(value: &Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let mut digest = Sha256::new();
    digest.update(b"flektor.authoring.expression.v1\0");
    digest.update(bytes);
    hex::encode(digest.finalize())
}

fn reference_suggestions(prefix: &str) -> Vec<String> {
    nearest_names(prefix, REFERENCE_PREFIXES.iter().map(|(name, _)| *name))
}

fn config_binding_name(path: &str) -> Option<&str> {
    let path = path.strip_prefix("$.").unwrap_or(path);
    path.split(['.', '['])
        .next()
        .filter(|name| !name.is_empty())
}

fn reference_prefix(kind: &ReferenceKind) -> &'static str {
    match kind {
        ReferenceKind::Event => "@event",
        ReferenceKind::Error => "@error",
        ReferenceKind::Context => "@context",
        ReferenceKind::Variables => "@variables",
        ReferenceKind::Config => "@config",
        ReferenceKind::Consts => "@consts",
        ReferenceKind::Secret => "@secret",
        ReferenceKind::NodeOutput
        | ReferenceKind::NodeError
        | ReferenceKind::NodeStatus
        | ReferenceKind::NodeCache => "@node",
        ReferenceKind::Execution => "@execution",
        ReferenceKind::Item => "@item",
        ReferenceKind::Accumulator => "@accumulator",
        ReferenceKind::Outcome => "@outcome",
    }
}

pub(super) fn operation_suggestions(operation: &str, catalog: &OperationCatalog) -> Vec<String> {
    nearest_names(
        operation,
        catalog.operations.iter().map(|entry| entry.name.as_str()),
    )
}

pub(super) fn edge_outcome_suggestions(outcome: &str) -> Vec<String> {
    nearest_names(outcome, VALID_EDGE_OUTCOMES.into_iter())
}

fn nearest_names<'a>(name: &str, candidates: impl Iterator<Item = &'a str>) -> Vec<String> {
    let name = name.to_ascii_lowercase();
    let max_distance = name.len().div_ceil(3).clamp(1, MAX_SUGGESTION_DISTANCE);
    let mut matches = candidates
        .map(|candidate| {
            (
                edit_distance(&name, &candidate.to_ascii_lowercase()),
                candidate,
            )
        })
        .filter(|(distance, _)| *distance <= max_distance)
        .collect::<Vec<_>>();
    matches.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(right.1)));
    matches
        .into_iter()
        .take(MAX_SUGGESTIONS)
        .map(|(_, candidate)| candidate.to_owned())
        .collect()
}

fn edit_distance(left: &str, right: &str) -> usize {
    let mut row = (0..=right.chars().count()).collect::<Vec<_>>();
    for (left_index, left_char) in left.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = left_index + 1;
        for (right_index, right_char) in right.chars().enumerate() {
            let above = row[right_index + 1];
            row[right_index + 1] = (row[right_index] + 1)
                .min(above + 1)
                .min(diagonal + usize::from(left_char != right_char));
            diagonal = above;
        }
    }
    row.last().copied().unwrap_or_default()
}

fn schema_pointer_path(pointer: &str) -> String {
    let mut path = String::new();
    for segment in pointer.split('/').skip(1) {
        let segment = segment.replace("~1", "/").replace("~0", "~");
        if segment.parse::<usize>().is_ok() {
            path.push_str(&format!("[{segment}]"));
        } else {
            path.push('.');
            path.push_str(&segment);
        }
    }
    path
}
