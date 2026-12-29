use serde_json::{Map, Value, json};
use std::borrow::Cow;
use std::iter::once as IterOnce;
use std::ptr::eq as PtrEq;

use crate::expressions::SharedObject;
use crate::{
    Env, EvaluationBudget, EvaluationLimits, ExprError, ExprPlan, JsonValue, OperatorEvaluator,
    PathError, PathSegments,
};
use flektor_contracts::domain::context::NODE_CACHE_METADATA_KEY;
use flektor_contracts::domain::runtime::SecretMode;
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::utils::MAX_DEPTH;

/// Compiles, evaluates, and resolves expressions for execution environments.
pub struct ExpressionResolver;

const MAX_DEPTH_ERROR: &str = "expression nests deeper than the maximum allowed level";

impl ExpressionResolver {
    /// Resolves references while borrowing values from the supplied environment.
    pub fn resolve<'a>(
        value: &'a Value,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        ExpressionResolver::resolve_with_limits(value, environment, EvaluationLimits::default())
    }

    /// Resolves references under explicit expression evaluation limits.
    pub fn resolve_with_limits<'a>(
        value: &'a Value,
        environment: &'a Env<'a>,
        limits: EvaluationLimits,
    ) -> Result<Cow<'a, Value>, ExprError> {
        if contains_application_call(value) {
            let plan = ExprPlan::compile(value)?;
            return plan
                .evaluate_with_limits(environment, limits)
                .map(Cow::Owned);
        }
        let mut budget = EvaluationBudget::new(limits)?;
        let resolved =
            ExpressionResolver::resolve_inner_with_budget(value, environment, 0, &mut budget)?;
        budget.ensure_output_size(resolved.as_ref())?;
        Ok(resolved)
    }

    pub(super) fn resolve_inner_with_budget<'a>(
        value: &'a Value,
        environment: &'a Env<'a>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Cow<'a, Value>, ExprError> {
        if depth > MAX_DEPTH {
            return Err(ExprError::msg(MAX_DEPTH_ERROR));
        }
        match value {
            Value::Null | Value::Bool(_) | Value::Number(_) => Ok(Cow::Borrowed(value)),
            Value::String(item) => {
                if item.trim_start().starts_with('@') {
                    ExpressionResolver::resolve_reference(item, environment)
                } else {
                    Ok(Cow::Borrowed(value))
                }
            }
            Value::Array(_) => ExpressionResolver::resolve_array(value, environment, depth, budget),
            Value::Object(_) => {
                ExpressionResolver::resolve_object(value, environment, depth, budget)
            }
        }
    }

    fn resolve_array<'a>(
        value: &'a Value,
        environment: &'a Env<'a>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let items = value
            .as_array()
            .ok_or_else(|| ExprError::msg("expected an array expression"))?;
        let mut out = None;
        let mut output_bytes = 2usize;
        for (index, item) in items.iter().enumerate() {
            let resolved = ExpressionResolver::resolve_inner_with_budget(
                item,
                environment,
                depth + 1,
                budget,
            )?;
            let changed = match &resolved {
                Cow::Borrowed(found) => !PtrEq(*found, item),
                Cow::Owned(_) => true,
            };
            if changed && out.is_none() {
                let mut values = Vec::new();
                for previous in &items[..index] {
                    budget.ensure_output_array_append(
                        &mut output_bytes,
                        values.is_empty(),
                        previous,
                    )?;
                    values.push(previous.clone());
                }
                out = Some(values);
            }
            if let Some(values) = out.as_mut() {
                budget.ensure_output_array_append(
                    &mut output_bytes,
                    values.is_empty(),
                    resolved.as_ref(),
                )?;
                values.push(resolved.into_owned());
            }
        }
        match out {
            Some(values) => {
                let value = Value::Array(values);
                budget.charge_output(&value)?;
                Ok(Cow::Owned(value))
            }
            None => Ok(Cow::Borrowed(value)),
        }
    }

    fn resolve_object<'a>(
        value: &'a Value,
        environment: &'a Env<'a>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let map = value
            .as_object()
            .ok_or_else(|| ExprError::msg("expected an object expression"))?;
        if map.len() == 1
            && let Some((operator, argument)) = map.iter().next()
            && operator.starts_with('$')
        {
            return OperatorEvaluator::evaluate_operator_at_with_budget(
                operator,
                argument,
                environment,
                depth,
                budget,
            )
            .map(Cow::Owned);
        }
        let mut out = None;
        let mut output_bytes = 2usize;
        for (index, (key, item)) in map.iter().enumerate() {
            let resolved = ExpressionResolver::resolve_inner_with_budget(
                item,
                environment,
                depth + 1,
                budget,
            )?;
            let changed = match &resolved {
                Cow::Borrowed(found) => !PtrEq(*found, item),
                Cow::Owned(_) => true,
            };
            if changed && out.is_none() {
                let mut values = Map::new();
                for (previous_key, previous_value) in map.iter().take(index) {
                    budget.ensure_output_object_append(
                        &mut output_bytes,
                        values.is_empty(),
                        previous_key,
                        previous_value,
                    )?;
                    values.insert(previous_key.clone(), previous_value.clone());
                }
                out = Some(values);
            }
            if let Some(values) = out.as_mut() {
                budget.ensure_output_object_append(
                    &mut output_bytes,
                    values.is_empty(),
                    key,
                    resolved.as_ref(),
                )?;
                values.insert(key.clone(), resolved.into_owned());
            }
        }
        match out {
            Some(values) => {
                let value = Value::Object(values);
                budget.charge_output(&value)?;
                Ok(Cow::Owned(value))
            }
            None => Ok(Cow::Borrowed(value)),
        }
    }

    /// Resolves an expression and returns an owned JSON result.
    pub fn resolve_owned(value: &Value, environment: &Env<'_>) -> Result<Value, ExprError> {
        ExpressionResolver::resolve(value, environment).map(Cow::into_owned)
    }

    pub(super) fn resolve_owned_at_with_budget(
        value: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        ExpressionResolver::resolve_inner_with_budget(value, environment, depth, budget)
            .map(Cow::into_owned)
    }

    /// Evaluates an expression as a boolean predicate.
    pub fn evaluate(value: &Value, environment: &Env<'_>) -> Result<bool, ExprError> {
        let resolved = ExpressionResolver::resolve_owned(value, environment)?;
        ExpressionResolver::ensure_strict_null_operands(
            environment,
            "truthiness",
            IterOnce(&resolved),
        )?;
        Ok(JsonValue::truthy(&resolved))
    }

    /// Rejects null values where strict-null mode applies to an operator's operands.
    pub(crate) fn ensure_strict_null_operands<'a>(
        environment: &Env<'_>,
        operator: &'static str,
        values: impl IntoIterator<Item = &'a Value>,
    ) -> Result<(), ExprError> {
        if environment.strict_null_comparisons && values.into_iter().any(Value::is_null) {
            return Err(ExprError::StrictNullOperand { operator });
        }
        Ok(())
    }

    /// Applies workflow truthiness after strict-null validation.
    pub(crate) fn strict_truthy(
        environment: &Env<'_>,
        operator: &'static str,
        value: &Value,
    ) -> Result<bool, ExprError> {
        ExpressionResolver::ensure_strict_null_operands(environment, operator, IterOnce(value))?;
        Ok(JsonValue::truthy(value))
    }

    /// Resolves one reference from the supplied execution environment.
    pub fn resolve_reference<'a>(
        reference: &str,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let value = reference.trim();
        if !value.starts_with('@') {
            return Err(ExprError::msg("reference must start with @"));
        }
        let body = value.trim_start_matches('@');
        let (namespace, path) = match body.split_once('.') {
            Some((namespace, path)) => (namespace, Some(path)),
            None => (body, None),
        };
        match (namespace, path) {
            ("event", None) => Ok(Cow::Borrowed(
                environment
                    .statuses
                    .shared_event()
                    .map_or(environment.event, SharedObject::whole),
            )),
            ("event", Some(path)) => ExpressionResolver::resolve_path(
                match environment.statuses.shared_event() {
                    Some(event) => event.lookup_path(path),
                    None => PathSegments::lookup_path(environment.event, path),
                },
                environment,
            ),
            ("error", path) => ExpressionResolver::resolve_error_reference(path, environment),
            ("context", Some(path)) => ExpressionResolver::resolve_path(
                match environment.statuses.shared_context() {
                    Some(context) => context.lookup_path(path),
                    None => PathSegments::lookup_path(environment.context, path),
                },
                environment,
            ),
            ("variables", path) => ExpressionResolver::resolve_namespace_value(
                environment.variables,
                path,
                environment,
            ),
            ("config", path) => {
                ExpressionResolver::resolve_namespace_value(environment.config, path, environment)
            }
            ("consts", path) => {
                ExpressionResolver::resolve_namespace_value(environment.consts, path, environment)
            }
            ("execution", Some(path)) => {
                ExpressionResolver::resolve_execution_reference(path, environment)
            }
            ("outcome", Some(path)) => {
                ExpressionResolver::resolve_outcome_reference(path, environment)
            }
            ("secret", Some(name)) => {
                ExpressionResolver::resolve_secret_reference(name, environment)
            }
            ("item", path) => ExpressionResolver::resolve_item_reference(path, environment),
            ("accumulator", path) => {
                ExpressionResolver::resolve_accumulator_reference(path, environment)
            }
            ("node", Some(rest)) => ExpressionResolver::resolve_node_reference(rest, environment),
            _ => Err(ExprError::msg(format!("unknown reference \"{reference}\""))),
        }
    }

    fn resolve_namespace_value<'a>(
        map: &'a JsonMap,
        path: Option<&str>,
        environment: &Env<'_>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        match path {
            None => Ok(Cow::Owned(Value::Object(map.clone()))),
            Some(path) => ExpressionResolver::resolve_path(
                PathSegments::lookup_map_path(map, path),
                environment,
            ),
        }
    }

    fn resolve_path<'a>(
        result: Result<&'a Value, PathError<'_>>,
        environment: &Env<'_>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        match result {
            Ok(value) => Ok(Cow::Borrowed(value)),
            Err(PathError::KeyNotFound(_) | PathError::IndexNotFound(_))
                if environment.strict_null_comparisons =>
            {
                Ok(Cow::Owned(Value::Null))
            }
            Err(error) => Err(error.into()),
        }
    }

    fn resolve_error_reference<'a>(
        path: Option<&str>,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let root = environment
            .errors
            .get("__current__")
            .ok_or_else(|| ExprError::msg("@error is only available while evaluating retry_if"))?;
        match path {
            None => Ok(Cow::Borrowed(root)),
            Some(path) => {
                ExpressionResolver::resolve_path(PathSegments::lookup_path(root, path), environment)
            }
        }
    }

    fn resolve_outcome_reference<'a>(
        path: &str,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let root = environment
            .execution
            .metadata
            .get("__flektor_outcome")
            .ok_or_else(|| ExprError::msg("@outcome is only available inside a lifecycle hook"))?;
        ExpressionResolver::resolve_path(PathSegments::lookup_path(root, path), environment)
    }

    fn resolve_secret_reference<'a>(
        name: &str,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        match environment.secrets {
            SecretMode::Deny => Err(ExprError::msg("secret reference requires a lookup")),
            SecretMode::Redact => Ok(Cow::Owned(Value::String("*****".into()))),
            SecretMode::Expose(scope) => {
                let secret = scope
                    .get(name)
                    .ok_or_else(|| ExprError::msg(format!("secret \"{name}\" not found")))?;
                Ok(Cow::Owned(Value::String(secret.expose().to_string())))
            }
        }
    }

    fn resolve_item_reference<'a>(
        path: Option<&str>,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        if let Some(path) = path {
            let name_end = path.find(['.', '[']).unwrap_or(path.len());
            if let Some(bound) = environment.item_bindings.get(&path[..name_end]) {
                let rest = &path[name_end..];
                let rest = rest.strip_prefix('.').unwrap_or(rest);
                return if rest.is_empty() {
                    Ok(Cow::Borrowed(bound))
                } else {
                    ExpressionResolver::resolve_path(
                        PathSegments::lookup_path(bound, rest),
                        environment,
                    )
                };
            }
        }
        let item = environment.item.ok_or_else(ExprError::no_current_item)?;
        match path {
            Some(path) => {
                ExpressionResolver::resolve_path(PathSegments::lookup_path(item, path), environment)
            }
            None => Ok(Cow::Borrowed(item)),
        }
    }

    fn resolve_accumulator_reference<'a>(
        path: Option<&str>,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let accumulator = environment
            .accumulator
            .ok_or_else(|| ExprError::msg("@accumulator is only available inside $reduce"))?;
        match path {
            Some(path) => ExpressionResolver::resolve_path(
                PathSegments::lookup_path(accumulator, path),
                environment,
            ),
            None => Ok(Cow::Borrowed(accumulator)),
        }
    }

    fn resolve_execution_reference<'a>(
        field: &str,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let execution = environment.execution;
        let value = match field {
            "id" | "executionId" => Value::String(execution.execution.execution_id.to_string()),
            "invocationId" | "invocation_id" => Value::String(execution.invocation_id.clone()),
            "workflowId" | "workflow_id" => Value::String(execution.workflow_id.clone()),
            "version" => Value::String(execution.version.clone()),
            "namespace" => Value::String(execution.namespace.clone()),
            "environment" => Value::String(execution.environment.clone()),
            "startedAt" | "started_at" => execution
                .started_at
                .map_or(Value::Null, |value| Value::String(value.to_rfc3339())),
            "now" => execution
                .now
                .map_or(Value::Null, |value| Value::String(value.to_rfc3339())),
            "attempt" => Value::Number(execution.attempt.into()),
            "cacheGeneration" | "cache_generation" => {
                Value::Number(environment.cache_generation.into())
            }
            _other => {
                return Err(ExprError::msg(format!(
                    "unsupported execution reference \"{other}\"",
                    other = "<redacted>"
                )));
            }
        };
        Ok(Cow::Owned(value))
    }

    fn resolve_node_reference<'a>(
        body: &str,
        environment: &'a Env<'a>,
    ) -> Result<Cow<'a, Value>, ExprError> {
        let mut parts = body.splitn(3, '.');
        let name = parts.next().unwrap_or_default();
        let field = parts.next();
        let path = parts.next();
        let Some(field) = field else {
            return Err(ExprError::msg(
                "node reference must include a node and path",
            ));
        };
        if name.trim().is_empty() {
            return Err(ExprError::msg(
                "node reference must include a node and path",
            ));
        }
        match field {
            "status" => Ok(Cow::Owned(Value::String(environment.statuses.status(name)))),
            "output" | "error" => {
                if path.is_some_and(|path| path.trim().is_empty()) {
                    return Err(ExprError::msg("node reference requires a non-empty path"));
                }
                let node = if field == "error" {
                    environment.errors.get(name)
                } else {
                    environment.output(name)
                };
                let Some(node) = node else {
                    return if environment.strict_null_comparisons {
                        Ok(Cow::Owned(Value::Null))
                    } else {
                        Err(ExprError::msg(format!(
                            "node \"{name}\" has no {field} data"
                        )))
                    };
                };
                match path {
                    Some(path) => ExpressionResolver::resolve_path(
                        PathSegments::lookup_path(node, path),
                        environment,
                    ),
                    None => Ok(Cow::Borrowed(node)),
                }
            }
            "cache" => {
                let metadata = environment
                    .execution
                    .metadata
                    .get(NODE_CACHE_METADATA_KEY)
                    .and_then(Value::as_object)
                    .and_then(|nodes| nodes.get(name));
                match (metadata, path) {
                    (Some(metadata), Some(path)) => {
                        Ok(Cow::Borrowed(PathSegments::lookup_path(metadata, path)?))
                    }
                    (Some(metadata), None) => Ok(Cow::Borrowed(metadata)),
                    (None, path) => {
                        let metadata = json!({
                            "hit": false,
                            "storedAtMs": null,
                            "originExecutionId": null
                        });
                        match path {
                            Some(path) => Ok(Cow::Owned(
                                PathSegments::lookup_path(&metadata, path)?.clone(),
                            )),
                            None => Ok(Cow::Owned(metadata)),
                        }
                    }
                }
            }
            _other => Err(ExprError::msg(format!(
                "unsupported node reference \"{other}\"",
                other = "<redacted>"
            ))),
        }
    }
}

fn contains_application_call(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(contains_application_call),
        Value::Object(fields) => {
            (fields.len() == 1 && fields.contains_key("$call"))
                || fields.values().any(contains_application_call)
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{Cow, Env, ExprError, ExpressionResolver, JsonMap, MAX_DEPTH, SecretMode, Value};
    use std::collections::HashMap;

    use serde_json::json;

    use crate::{DiagnosticCode, Environment, ExprPlan};
    use flektor_contracts::domain::context::{
        ExecutionContext, ExecutionRef, NODE_CACHE_METADATA_KEY,
    };
    use flektor_contracts::domain::runtime::{SecretScope, SecretString};

    fn assert_redacted_message(error: &ExprError, reason: &str) {
        let ExprError::Message(message) = error else {
            panic!("reference validation uses a message error");
        };
        assert!(message.contains(reason));
        assert_eq!(error.to_string(), "<redacted>");
    }

    fn environment() -> Environment {
        Environment {
            event: json!({"body": {"id": 7}, "list": [1, 2]}),
            context: json!({"tenant": "acme"}),
            node_output: HashMap::from([("load".to_string(), json!({"rows": [1]}))]),
            node_error: HashMap::from([("load".to_string(), json!({"message": "boom"}))]),
            node_status: HashMap::from([("load".to_string(), "succeeded".to_string())]),
            cache_generation: 4,
            variables: JsonMap::from_iter([("count".to_string(), json!(2))]),
            config: JsonMap::from_iter([("url".to_string(), json!("https://x"))]),
            consts: JsonMap::new(),
            item: None,
            item_bindings: JsonMap::new(),
            execution: ExecutionContext {
                execution: ExecutionRef::new("exec-1", "run-0").expect("execution"),
                invocation_id: "inv-1".into(),
                workflow_id: "orders".into(),
                version: "1.0.0".into(),
                namespace: "ns".into(),
                environment: "prod".into(),
                attempt: 2,
                started_at: Some(
                    chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).expect("timestamp"),
                ),
                ..ExecutionContext::default()
            },
            strict_null_comparisons: false,
            function_declarations: Vec::new(),
        }
    }

    #[test]
    fn strict_null_mode_rejects_comparison_operands_without_exposing_values() {
        let environment = Environment {
            strict_null_comparisons: true,
            ..environment()
        };
        let expression = json!({"$neq": ["@event.missing", "DECLINED"]});

        let error = ExpressionResolver::resolve_owned(&expression, &environment.as_env())
            .expect_err("missing operands must fail in strict mode");

        assert_eq!(error.code(), DiagnosticCode::StrictNullOperand);
        assert_eq!(error.operator(), Some("$neq"));
        assert_eq!(error.to_string(), "strict null operand rejected");
        assert!(!error.to_string().contains("DECLINED"));
    }

    #[test]
    fn strict_null_mode_checks_membership_and_truthiness_operands() {
        let environment = Environment {
            strict_null_comparisons: true,
            ..environment()
        };
        let membership = json!({"$in": ["@event.missing", ["APPROVED"]]});
        let xor = json!({"$xor": ["@event.missing", true]});
        let truthiness = json!("@event.missing");

        let membership_error =
            ExpressionResolver::resolve_owned(&membership, &environment.as_env())
                .expect_err("missing membership operands must fail");
        let plan = ExprPlan::compile(&membership).expect("compiled membership plan");
        let planned_error = plan
            .evaluate(&environment.as_env())
            .expect_err("optimized missing membership operands must fail");
        let xor_error = ExpressionResolver::resolve_owned(&xor, &environment.as_env())
            .expect_err("missing boolean operands must fail");
        let xor_plan = ExprPlan::compile(&xor).expect("compiled xor plan");
        let planned_xor_error = xor_plan
            .evaluate(&environment.as_env())
            .expect_err("optimized missing boolean operands must fail");
        let truthiness_error = ExpressionResolver::evaluate(&truthiness, &environment.as_env())
            .expect_err("missing truthiness operands must fail");

        assert_eq!(membership_error.code(), DiagnosticCode::StrictNullOperand);
        assert_eq!(
            planned_error.code(),
            DiagnosticCode::StrictNullOperand,
            "planned error: {planned_error:?}"
        );
        assert_eq!(truthiness_error.code(), DiagnosticCode::StrictNullOperand);
        assert_eq!(xor_error.code(), DiagnosticCode::StrictNullOperand);
        assert_eq!(planned_xor_error.code(), DiagnosticCode::StrictNullOperand);
    }

    #[test]
    fn strict_null_exceptions_allow_explicit_null_handling() {
        let environment = Environment {
            strict_null_comparisons: true,
            ..environment()
        };
        let is_null = json!({"$isNull": ["@event.missing"]});
        let default = json!({"$default": ["@event.missing", "fallback"]});
        let coalesce = json!({"$coalesce": ["@event.missing", "fallback"]});

        assert_eq!(
            ExpressionResolver::resolve_owned(&is_null, &environment.as_env()).expect("isNull"),
            json!(true)
        );
        assert_eq!(
            ExpressionResolver::resolve_owned(&default, &environment.as_env()).expect("default"),
            json!("fallback")
        );
        assert_eq!(
            ExpressionResolver::resolve_owned(&coalesce, &environment.as_env()).expect("coalesce"),
            json!("fallback")
        );
    }

    #[test]
    fn legacy_null_comparisons_keep_their_existing_results() {
        let environment = environment();
        let equality = json!({"$eq": [null, "APPROVED"]});
        let inequality = json!({"$neq": [null, "APPROVED"]});

        assert_eq!(
            ExpressionResolver::resolve_owned(&equality, &environment.as_env())
                .expect("legacy equality"),
            json!(false)
        );
        assert_eq!(
            ExpressionResolver::resolve_owned(&inequality, &environment.as_env())
                .expect("legacy inequality"),
            json!(true)
        );
    }

    #[test]
    fn a_resolved_operator_inside_a_collection_rewrites_it() {
        // Arrange
        let environment = environment();
        let array = json!([1, {"$sum": [1, 2]}]);
        let object = json!({"kept": 1, "sum": {"$sum": [1, 2]}});

        // Act
        let resolved_array =
            ExpressionResolver::resolve_owned(&array, &environment.as_env()).expect("resolves");
        let resolved_object =
            ExpressionResolver::resolve_owned(&object, &environment.as_env()).expect("resolves");

        // Assert
        assert_eq!(resolved_array, json!([1, 3]));
        assert_eq!(resolved_object, json!({"kept": 1, "sum": 3}));
    }

    #[test]
    fn a_context_path_that_does_not_exist_is_rejected() {
        // Arrange
        let environment = environment();

        // Act
        let result =
            ExpressionResolver::resolve_owned(&json!("@context.missing"), &environment.as_env());

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn scalars_are_returned_untouched() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();
        let values = [json!(null), json!(true), json!(3), json!("plain")];

        // Act
        let resolved: Vec<Value> = values
            .iter()
            .map(|value| ExpressionResolver::resolve_owned(value, &env).expect("resolves"))
            .collect();

        // Assert
        assert_eq!(resolved, values.to_vec());
    }

    #[test]
    fn an_expression_nested_deeper_than_the_limit_is_rejected() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();
        let mut deep = json!(1);
        for _ in 0..=MAX_DEPTH {
            deep = json!([deep]);
        }

        // Act
        let result = ExpressionResolver::resolve_owned(&deep, &env);

        // Assert
        assert_redacted_message(
            &result.expect_err("maximum expression depth is exceeded"),
            "nests deeper",
        );
    }

    #[test]
    fn an_array_is_borrowed_when_nothing_changed_and_rebuilt_when_something_did() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();
        let unchanged = json!([1, "plain"]);
        let changed = json!([1, "@event.body.id"]);

        // Act
        let borrowed = ExpressionResolver::resolve(&unchanged, &env).expect("resolves");
        let rebuilt = ExpressionResolver::resolve(&changed, &env).expect("resolves");

        // Assert
        assert!(matches!(borrowed, Cow::Borrowed(_)));
        assert_eq!(rebuilt.into_owned(), json!([1, 7]));
    }

    #[test]
    fn an_object_is_borrowed_when_nothing_changed_and_rebuilt_when_something_did() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();
        let unchanged = json!({"a": 1, "b": "plain"});
        let changed = json!({"a": 1, "b": "@event.body.id"});

        // Act
        let borrowed = ExpressionResolver::resolve(&unchanged, &env).expect("resolves");
        let rebuilt = ExpressionResolver::resolve(&changed, &env).expect("resolves");

        // Assert
        assert!(matches!(borrowed, Cow::Borrowed(_)));
        assert_eq!(rebuilt.into_owned(), json!({"a": 1, "b": 7}));
    }

    #[test]
    fn a_single_key_object_that_starts_with_a_dollar_is_evaluated_as_an_operator() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();
        let expression = json!({"$eq": ["@event.body.id", 7]});

        // Act
        let resolved = ExpressionResolver::resolve_owned(&expression, &env).expect("resolves");

        // Assert
        assert_eq!(resolved, json!(true));
    }

    #[test]
    fn evaluate_reports_the_truthiness_of_the_resolved_value() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let truthy =
            ExpressionResolver::evaluate(&json!("@event.body.id"), &env).expect("resolves");
        let falsy = ExpressionResolver::evaluate(&json!(0), &env).expect("resolves");

        // Assert
        assert!(truthy);
        assert!(!falsy);
    }

    #[test]
    fn a_reference_must_start_with_an_at_sign() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let result = ExpressionResolver::resolve_reference("event.body", &env);

        // Assert
        assert_redacted_message(
            &result.expect_err("reference must use the declared prefix"),
            "must start with @",
        );
    }

    #[test]
    fn the_event_namespace_reads_the_whole_event_or_a_path_inside_it() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let whole = ExpressionResolver::resolve_owned(&json!("@event"), &env).expect("resolves");
        let path =
            ExpressionResolver::resolve_owned(&json!("@event.body.id"), &env).expect("resolves");

        // Assert
        assert_eq!(whole, environment.event);
        assert_eq!(path, json!(7));
    }

    #[test]
    fn the_context_namespace_reads_a_path_inside_the_context() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let resolved =
            ExpressionResolver::resolve_owned(&json!("@context.tenant"), &env).expect("resolves");

        // Assert
        assert_eq!(resolved, json!("acme"));
    }

    #[test]
    fn the_map_namespaces_read_the_whole_map_or_a_path_inside_it() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let variables =
            ExpressionResolver::resolve_owned(&json!("@variables"), &env).expect("resolves");
        let config =
            ExpressionResolver::resolve_owned(&json!("@config.url"), &env).expect("resolves");
        let consts = ExpressionResolver::resolve_owned(&json!("@consts"), &env).expect("resolves");

        // Assert
        assert_eq!(variables, json!({"count": 2}));
        assert_eq!(config, json!("https://x"));
        assert_eq!(consts, json!({}));
    }

    #[test]
    fn every_execution_field_can_be_read_by_either_of_its_names() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();
        let cases = [
            ("@execution.id", json!("exec-1")),
            ("@execution.executionId", json!("exec-1")),
            ("@execution.invocationId", json!("inv-1")),
            ("@execution.invocation_id", json!("inv-1")),
            ("@execution.workflowId", json!("orders")),
            ("@execution.workflow_id", json!("orders")),
            ("@execution.version", json!("1.0.0")),
            ("@execution.namespace", json!("ns")),
            ("@execution.environment", json!("prod")),
            ("@execution.attempt", json!(2)),
            ("@execution.cacheGeneration", json!(4)),
            ("@execution.cache_generation", json!(4)),
        ];

        // Act
        let resolved: Vec<Value> = cases
            .iter()
            .map(|(reference, _)| {
                ExpressionResolver::resolve_owned(&json!(reference), &env).expect("resolves")
            })
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(resolved) {
            assert_eq!(&actual, expected);
        }
    }

    #[test]
    fn the_started_at_field_is_rendered_as_rfc3339_or_null() {
        // Arrange
        let with_start = environment();
        let without_start = Environment {
            execution: ExecutionContext {
                started_at: None,
                ..with_start.execution.clone()
            },
            ..environment()
        };

        // Act
        let started =
            ExpressionResolver::resolve_owned(&json!("@execution.startedAt"), &with_start.as_env())
                .expect("resolves");
        let missing = ExpressionResolver::resolve_owned(
            &json!("@execution.started_at"),
            &without_start.as_env(),
        )
        .expect("resolves");

        // Assert
        assert!(started.as_str().is_some_and(|text| text.contains("1970")));
        assert_eq!(missing, json!(null));
    }

    #[test]
    fn an_unsupported_execution_field_is_rejected() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let result = ExpressionResolver::resolve_owned(&json!("@execution.nope"), &env);

        // Assert
        assert_redacted_message(
            &result.expect_err("execution reference field is unsupported"),
            "unsupported execution",
        );
    }

    #[test]
    fn the_outcome_namespace_is_only_available_inside_a_lifecycle_hook() {
        // Arrange
        let without = environment();
        let mut with = environment();
        with.execution.metadata.insert(
            "__flektor_outcome".to_string(),
            json!({"status": "succeeded"}),
        );

        // Act
        let missing =
            ExpressionResolver::resolve_owned(&json!("@outcome.status"), &without.as_env());
        let present = ExpressionResolver::resolve_owned(&json!("@outcome.status"), &with.as_env())
            .expect("resolves");

        // Assert
        assert_redacted_message(
            &missing.expect_err("outcome is unavailable outside a lifecycle hook"),
            "lifecycle hook",
        );
        assert_eq!(present, json!("succeeded"));
    }

    #[test]
    fn a_secret_reference_follows_the_declared_secret_mode() {
        // Arrange
        let environment = environment();
        let scope = SecretScope::new(HashMap::from([(
            "token".to_string(),
            SecretString::new("abc"),
        )]));
        let denied = environment.as_env();
        let redacted = Env {
            secrets: SecretMode::Redact,
            ..environment.as_env()
        };
        let exposed = Env {
            secrets: SecretMode::Expose(&scope),
            ..environment.as_env()
        };

        // Act
        let denied_result = ExpressionResolver::resolve_owned(&json!("@secret.token"), &denied);
        let redacted_result = ExpressionResolver::resolve_owned(&json!("@secret.token"), &redacted)
            .expect("resolves");
        let exposed_result =
            ExpressionResolver::resolve_owned(&json!("@secret.token"), &exposed).expect("resolves");
        let missing_result = ExpressionResolver::resolve_owned(&json!("@secret.nope"), &exposed);

        // Assert
        assert!(denied_result.is_err());
        assert_eq!(redacted_result, json!("*****"));
        assert_eq!(exposed_result, json!("abc"));
        let missing_error = missing_result.expect_err("unknown secret is rejected");
        assert_redacted_message(&missing_error, "not found");
        assert!(!missing_error.to_string().contains("missing"));
    }

    #[test]
    fn the_item_namespace_is_only_available_while_iterating() {
        // Arrange
        let environment = environment();
        let item = json!({"id": 3});
        let outside = environment.as_env();
        let inside = environment.as_env().with_item(&item);

        // Act
        let missing = ExpressionResolver::resolve_owned(&json!("@item"), &outside);
        let whole = ExpressionResolver::resolve_owned(&json!("@item"), &inside).expect("resolves");
        let path =
            ExpressionResolver::resolve_owned(&json!("@item.id"), &inside).expect("resolves");

        // Assert
        assert_redacted_message(
            &missing.expect_err("item is unavailable outside iteration"),
            "@item is only available",
        );
        assert_eq!(whole, item);
        assert_eq!(path, json!(3));
    }

    #[test]
    fn a_node_reference_reads_its_status_output_and_error() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let status =
            ExpressionResolver::resolve_owned(&json!("@node.load.status"), &env).expect("resolves");
        let output = ExpressionResolver::resolve_owned(&json!("@node.load.output.rows"), &env)
            .expect("resolves");
        let error = ExpressionResolver::resolve_owned(&json!("@node.load.error.message"), &env)
            .expect("resolves");

        // Assert
        assert_eq!(status, json!("succeeded"));
        assert_eq!(output, json!([1]));
        assert_eq!(error, json!("boom"));
    }

    #[test]
    fn a_node_reference_reads_its_cache_hit_metadata() {
        let mut environment = environment();
        environment.execution.metadata.insert(
            NODE_CACHE_METADATA_KEY.into(),
            json!({"load": {"hit": true, "storedAtMs": 123, "originExecutionId": "exec-1"}}),
        );
        let env = environment.as_env();

        let hit = ExpressionResolver::resolve_owned(&json!("@node.load.cache.hit"), &env)
            .expect("cache hit metadata resolves");
        let metadata = ExpressionResolver::resolve_owned(&json!("@node.load.cache"), &env)
            .expect("cache metadata resolves");

        assert_eq!(hit, json!(true));
        assert_eq!(
            metadata,
            json!({"hit": true, "storedAtMs": 123, "originExecutionId": "exec-1"})
        );
    }

    #[test]
    fn a_missing_node_cache_reference_defaults_to_a_miss() {
        let environment = environment();
        let env = environment.as_env();

        let hit = ExpressionResolver::resolve_owned(&json!("@node.missing.cache.hit"), &env)
            .expect("missing cache metadata defaults to a miss");

        assert_eq!(hit, json!(false));
    }

    #[test]
    fn a_node_reference_prefers_the_current_output_when_one_is_set() {
        // Arrange
        let environment = environment();
        let current = json!({"rows": [9]});
        let env = environment.as_env().with_current_output("load", &current);

        // Act
        let resolved = ExpressionResolver::resolve_owned(&json!("@node.load.output.rows"), &env)
            .expect("resolves");

        // Assert
        assert_eq!(resolved, json!([9]));
    }

    #[test]
    fn a_node_reference_without_a_path_selects_the_whole_output() {
        // Arrange
        let environment = environment();
        let current = json!({"rows": [9]});
        let env = environment.as_env().with_current_output("load", &current);

        // Act
        let resolved =
            ExpressionResolver::resolve_owned(&json!("@node.load.output"), &env).expect("resolves");

        // Assert
        assert_eq!(resolved, current);
    }

    #[test]
    fn a_malformed_node_reference_is_rejected() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();
        let cases = [
            "@node.load",
            "@node..status",
            "@node.load.nope",
            "@node.missing.output.rows",
        ];

        // Act
        let results: Vec<Result<Value, ExprError>> = cases
            .iter()
            .map(|reference| ExpressionResolver::resolve_owned(&json!(reference), &env))
            .collect();

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn an_unknown_namespace_is_rejected() {
        // Arrange
        let environment = environment();
        let env = environment.as_env();

        // Act
        let unknown = ExpressionResolver::resolve_owned(&json!("@nope.field"), &env);
        let context_without_path = ExpressionResolver::resolve_owned(&json!("@context"), &env);

        // Assert
        let unknown_error = unknown.expect_err("unknown namespace is rejected");
        assert_redacted_message(&unknown_error, "unknown reference");
        assert!(!unknown_error.to_string().contains("other.secret"));
        assert!(context_without_path.is_err());
    }
}
