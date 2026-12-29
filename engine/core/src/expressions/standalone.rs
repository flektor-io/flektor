use std::collections::HashMap;

use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::ExecutionContext;
use flektor_contracts::domain::runtime::SecretMode;
use flektor_contracts::domain::utils::JsonMap;
use serde_json::Value;
use thiserror::Error;

use crate::{
    AtReference, DEFAULT_MAX_EVALUATION_STEPS, DiagnosticCode, Env, EvaluationLimits, ExprError,
    ExprPlan, FunctionRegistry, ReferenceKind,
};

/// Values available to a workflow-free expression evaluation.
#[derive(Clone, Debug)]
pub struct StandaloneEnvironment {
    /// Trigger or request data.
    pub event: Value,
    /// Application context made available to the expression.
    pub context: Value,
    /// Workflow-style variables supplied by the application.
    pub variables: JsonMap,
    /// Immutable values supplied by the application.
    pub consts: JsonMap,
    /// Caller-supplied time for time-dependent operators.
    pub now: Option<DateTime<Utc>>,
    /// Synchronous application functions available to standalone expressions.
    pub functions: FunctionRegistry,
}

impl Default for StandaloneEnvironment {
    fn default() -> Self {
        Self {
            event: Value::Null,
            context: Value::Null,
            variables: JsonMap::new(),
            consts: JsonMap::new(),
            now: None,
            functions: FunctionRegistry::default().without_call_timeout(),
        }
    }
}

/// Resource limits for standalone expression compilation and evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StandaloneLimits {
    /// Maximum source nesting depth. The kernel default is 64.
    pub max_depth: usize,
    /// Maximum serialized output size in bytes.
    pub max_output_bytes: usize,
}

impl Default for StandaloneLimits {
    fn default() -> Self {
        Self {
            max_depth: 64,
            max_output_bytes: 1024 * 1024,
        }
    }
}

/// Failure compiling or evaluating a standalone expression.
#[derive(Debug, Error)]
pub enum StandaloneExpressionError {
    /// The expression tried to read workflow-only state.
    #[error("standalone expression reference is unavailable")]
    ReferenceUnavailable,
    /// A time-dependent expression requires caller-supplied time.
    #[error("standalone expression requires caller-supplied time")]
    ClockRequired,
    /// The expression exceeded its configured source depth.
    #[error("standalone expression depth limit exceeded")]
    DepthLimit,
    /// A zero resource limit is invalid.
    #[error("standalone expression limits must be greater than zero")]
    InvalidLimit,
    /// The shared expression engine rejected the expression.
    #[error(transparent)]
    Expression(#[from] ExprError),
}

impl StandaloneExpressionError {
    /// Stable kernel diagnostic code for this error.
    pub fn code(&self) -> &'static str {
        match self {
            Self::ReferenceUnavailable => "FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE",
            Self::ClockRequired => "FLEKTOR.KERNEL.CLOCK_REQUIRED",
            Self::DepthLimit | Self::InvalidLimit => "FLEKTOR.KERNEL.LIMIT_EXCEEDED",
            Self::Expression(error) => match error.code() {
                DiagnosticCode::LimitExceeded => "FLEKTOR.KERNEL.LIMIT_EXCEEDED",
                _ => "FLEKTOR.KERNEL.EXPRESSION_FAILED",
            },
        }
    }

    /// Returns a stable application-function code when evaluation received one.
    pub fn diagnostic_code(&self) -> &str {
        match self {
            Self::Expression(ExprError::FunctionUndeclared) => "FLEKTOR.EXPR.FUNCTION_UNDECLARED",
            Self::Expression(ExprError::FunctionArity) => "FLEKTOR.EXPR.FUNCTION_ARITY",
            Self::Expression(ExprError::FunctionFailed { code }) => match code.as_str() {
                "FUNCTION_FAILED" => "FLEKTOR.EXPR.FUNCTION_FAILED",
                "FUNCTION_UNREGISTERED" => "FLEKTOR.EXPR.FUNCTION_UNREGISTERED",
                "FUNCTION_ARGUMENT_SCHEMA_INVALID" => {
                    "FLEKTOR.EXPR.FUNCTION_ARGUMENT_SCHEMA_INVALID"
                }
                "FUNCTION_RESULT_SCHEMA_INVALID" => "FLEKTOR.EXPR.FUNCTION_RESULT_SCHEMA_INVALID",
                _ if is_stable_function_code(code) => code,
                _ => "FLEKTOR.EXPR.FUNCTION_FAILED",
            },
            _ => self.code(),
        }
    }
}

fn is_stable_function_code(code: &str) -> bool {
    let mut characters = code.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_uppercase())
        && characters.all(|character| {
            character.is_ascii_uppercase()
                || character.is_ascii_digit()
                || matches!(character, '_' | '.')
        })
}

/// Reusable standalone expression compiled by the shared expression engine.
#[derive(Clone, Debug)]
pub struct StandaloneExpression {
    plan: ExprPlan,
    limits: StandaloneLimits,
    needs_clock: bool,
}

/// Resolves references and operators in a JSON template.
pub fn resolve(
    template: &Value,
    environment: &StandaloneEnvironment,
) -> Result<Value, StandaloneExpressionError> {
    resolve_with_limits(template, environment, StandaloneLimits::default())
}

/// Resolves a JSON template under explicit depth and output limits.
pub fn resolve_with_limits(
    template: &Value,
    environment: &StandaloneEnvironment,
    limits: StandaloneLimits,
) -> Result<Value, StandaloneExpressionError> {
    validate(template, limits)?;
    let needs_clock = contains_now_operator(template);
    ensure_clock(needs_clock, environment)?;
    with_environment(environment, |env| {
        ExprPlan::compile(template)?.evaluate_with_limits(
            env,
            EvaluationLimits::new(DEFAULT_MAX_EVALUATION_STEPS, limits.max_output_bytes),
        )
    })
    .map_err(Into::into)
}

/// Evaluates one expression into a JSON value.
pub fn evaluate(
    expression: &Value,
    environment: &StandaloneEnvironment,
) -> Result<Value, StandaloneExpressionError> {
    compile(expression)?.evaluate(environment)
}

/// Compiles an expression for reuse across standalone evaluations.
pub fn compile(expression: &Value) -> Result<StandaloneExpression, StandaloneExpressionError> {
    compile_with_limits(expression, StandaloneLimits::default())
}

/// Compiles an expression under explicit source-depth and output limits.
pub fn compile_with_limits(
    expression: &Value,
    limits: StandaloneLimits,
) -> Result<StandaloneExpression, StandaloneExpressionError> {
    validate(expression, limits)?;
    Ok(StandaloneExpression {
        plan: ExprPlan::compile(expression)?,
        limits,
        needs_clock: contains_now_operator(expression),
    })
}

impl StandaloneExpression {
    /// Evaluates the compiled expression with caller-supplied values.
    pub fn evaluate(
        &self,
        environment: &StandaloneEnvironment,
    ) -> Result<Value, StandaloneExpressionError> {
        ensure_clock(self.needs_clock, environment)?;
        with_environment(environment, |env| {
            self.plan.evaluate_with_limits(
                env,
                EvaluationLimits::new(DEFAULT_MAX_EVALUATION_STEPS, self.limits.max_output_bytes),
            )
        })
        .map_err(Into::into)
    }
}

fn validate(expression: &Value, limits: StandaloneLimits) -> Result<(), StandaloneExpressionError> {
    if limits.max_depth == 0 || limits.max_output_bytes == 0 {
        return Err(StandaloneExpressionError::InvalidLimit);
    }
    if validate_tree(expression, 0, limits.max_depth)? {
        Ok(())
    } else {
        Err(StandaloneExpressionError::ReferenceUnavailable)
    }
}

fn validate_tree(
    value: &Value,
    depth: usize,
    max_depth: usize,
) -> Result<bool, StandaloneExpressionError> {
    if depth > max_depth {
        return Err(StandaloneExpressionError::DepthLimit);
    }
    match value {
        Value::String(text) if text.trim_start().starts_with('@') => {
            let reference = AtReference::parse(text)
                .map_err(|_| StandaloneExpressionError::ReferenceUnavailable)?;
            Ok(matches!(
                reference.kind,
                ReferenceKind::Event
                    | ReferenceKind::Context
                    | ReferenceKind::Variables
                    | ReferenceKind::Consts
            ))
        }
        Value::Array(items) => {
            for item in items {
                if !validate_tree(item, depth + 1, max_depth)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Value::Object(fields) => {
            for item in fields.values() {
                if !validate_tree(item, depth + 1, max_depth)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        _ => Ok(true),
    }
}

fn contains_now_operator(value: &Value) -> bool {
    match value {
        Value::Object(fields) => {
            fields
                .keys()
                .any(|operator| operator.eq_ignore_ascii_case("$now"))
                || fields.values().any(contains_now_operator)
        }
        Value::Array(items) => items.iter().any(contains_now_operator),
        _ => false,
    }
}

fn ensure_clock(
    needs_clock: bool,
    environment: &StandaloneEnvironment,
) -> Result<(), StandaloneExpressionError> {
    if needs_clock && environment.now.is_none() {
        Err(StandaloneExpressionError::ClockRequired)
    } else {
        Ok(())
    }
}

fn with_environment<R>(source: &StandaloneEnvironment, evaluate: impl FnOnce(&Env<'_>) -> R) -> R {
    let empty = JsonMap::new();
    let empty_values = HashMap::new();
    let empty_statuses = HashMap::<String, String>::new();
    let function_declarations = source.functions.declarations();
    let execution = ExecutionContext {
        started_at: source.now,
        now: source.now,
        ..ExecutionContext::default()
    };
    let environment = Env {
        event: &source.event,
        context: &source.context,
        outputs: &empty_values,
        errors: &empty_values,
        statuses: &empty_statuses,
        secrets: SecretMode::Deny,
        cache_generation: 0,
        variables: &source.variables,
        config: &empty,
        consts: &source.consts,
        execution: &execution,
        item: None,
        item_bindings: &empty,
        accumulator: None,
        current_output: None,
        strict_null_comparisons: false,
        function_declarations: &function_declarations,
        function_resolver: &source.functions,
    };
    evaluate(&environment)
}

#[cfg(test)]
mod tests {
    use super::{
        StandaloneEnvironment, StandaloneExpressionError, StandaloneLimits, compile, evaluate,
        resolve_with_limits,
    };
    use chrono::{DateTime, Utc};
    use flektor_contracts::domain::workflow::WorkflowFunction;
    use serde_json::json;

    use crate::{FunctionFailure, FunctionRegistry};

    #[test]
    fn standalone_expression_resolves_event_and_variables() {
        let environment = StandaloneEnvironment {
            event: json!({"amount": 12}),
            variables: serde_json::from_value(json!({"currency": "ARS"})).expect("variables"),
            ..StandaloneEnvironment::default()
        };

        let resolved = resolve_with_limits(
            &json!({"amount": "@event.amount", "currency": "@variables.currency"}),
            &environment,
            StandaloneLimits::default(),
        )
        .expect("template resolves");

        assert_eq!(resolved, json!({"amount": 12, "currency": "ARS"}));
    }

    #[test]
    fn standalone_rejects_workflow_state_and_requires_explicit_time() {
        let workflow_ref = evaluate(
            &json!("@node.Fetch.output.value"),
            &StandaloneEnvironment::default(),
        );
        let time = evaluate(&json!({"$now": []}), &StandaloneEnvironment::default());

        assert!(matches!(
            workflow_ref,
            Err(StandaloneExpressionError::ReferenceUnavailable)
        ));
        assert!(matches!(
            time,
            Err(StandaloneExpressionError::ClockRequired)
        ));
    }

    #[test]
    fn compiled_expression_reuses_the_shared_plan_and_caller_clock() {
        let expression = compile(&json!({"$now": []})).expect("compile");
        let environment = StandaloneEnvironment {
            now: Some(DateTime::<Utc>::from_timestamp(1_798_761_600, 0).expect("timestamp")),
            ..StandaloneEnvironment::default()
        };

        assert_eq!(
            expression.evaluate(&environment).expect("evaluate"),
            json!("2027-01-01T00:00:00+00:00")
        );
    }

    #[test]
    fn standalone_enforces_depth_and_output_limits() {
        let depth_error = resolve_with_limits(
            &json!({"outer": {"inner": true}}),
            &StandaloneEnvironment::default(),
            StandaloneLimits {
                max_depth: 1,
                max_output_bytes: 1024,
            },
        )
        .expect_err("nested template exceeds depth");
        assert_eq!(depth_error.code(), "FLEKTOR.KERNEL.LIMIT_EXCEEDED");

        let output_error = resolve_with_limits(
            &json!({"value": "too large"}),
            &StandaloneEnvironment::default(),
            StandaloneLimits {
                max_depth: 64,
                max_output_bytes: 1,
            },
        )
        .expect_err("resolved output exceeds byte limit");
        assert_eq!(output_error.code(), "FLEKTOR.KERNEL.LIMIT_EXCEEDED");
    }

    #[test]
    fn standalone_rejects_lifecycle_references() {
        for reference in [
            "@secret.key",
            "@outcome.status",
            "@item.value",
            "@accumulator",
        ] {
            let error = evaluate(&json!(reference), &StandaloneEnvironment::default())
                .expect_err("workflow-only reference is unavailable");
            assert_eq!(error.code(), "FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE");
        }
    }

    #[test]
    fn standalone_preserves_stable_application_function_failures() {
        let mut functions = FunctionRegistry::default().without_call_timeout();
        functions
            .register(
                WorkflowFunction {
                    name: "app.fail".into(),
                    version: "1".into(),
                    args: 0,
                    args_schema: None,
                    result_schema: None,
                },
                |_| Err(FunctionFailure::new("APP.TEST.FAILED")),
            )
            .expect("register app.fail");
        let environment = StandaloneEnvironment {
            functions,
            ..StandaloneEnvironment::default()
        };

        let error = evaluate(
            &json!({"$call": {"fn": "app.fail", "args": []}}),
            &environment,
        )
        .expect_err("app.fail must fail");

        assert_eq!(error.diagnostic_code(), "APP.TEST.FAILED");
    }
}
