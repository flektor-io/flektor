use std::sync::atomic::{AtomicUsize, Ordering};

use flektor_contracts::domain::workflow::WorkflowFunction;
use flektor_core::expressions::{
    Environment, EvaluationLimits, Expr, ExprError, ExpressionResolver, FunctionAnswer,
    FunctionCall, FunctionFailure, FunctionResolver,
};
use serde_json::json;

struct EchoFunction;

impl FunctionResolver for EchoFunction {
    fn resolve(&self, call: &FunctionCall) -> FunctionAnswer {
        FunctionAnswer::Ready(json!({"version": call.version, "args": call.args}))
    }
}

struct CountingMissingFunction {
    calls: AtomicUsize,
}

impl FunctionResolver for CountingMissingFunction {
    fn resolve(&self, _call: &FunctionCall) -> FunctionAnswer {
        self.calls.fetch_add(1, Ordering::Relaxed);
        FunctionAnswer::Missing
    }
}

fn declaration(name: &str, args: u8) -> WorkflowFunction {
    WorkflowFunction {
        name: name.into(),
        version: "1".into(),
        args,
        args_schema: None,
        result_schema: None,
    }
}

fn environment(functions: Vec<WorkflowFunction>) -> Environment {
    Environment {
        function_declarations: functions,
        ..Environment::default()
    }
}

#[test]
fn a_registered_function_receives_evaluated_arguments() {
    let mut owned = environment(vec![declaration("app.echo", 2)]);
    owned.event = json!({"value": "hello"});
    let resolver = EchoFunction;
    let env = owned.as_env().with_function_resolver(&resolver);
    let expression = Expr::compile(&json!({
        "$call": {"fn": "app.echo", "args": ["@event.value", {"$add": [1, 2]}]}
    }))
    .expect("call expression compiles");
    assert_eq!(
        expression.evaluate(&env).expect("function resolves"),
        json!({"version":"1", "args":["hello",3]})
    );
}

#[test]
fn expression_resolver_evaluates_calls_and_reports_async_calls_as_pending() {
    let owned = environment(vec![declaration("app.echo", 1)]);
    let resolver = EchoFunction;
    let env = owned.as_env().with_function_resolver(&resolver);
    assert!(ExpressionResolver::evaluate(
        &json!({"$eq": [{"$call": {"fn": "app.echo", "args": [7]}}, {"version": "1", "args": [7]}]}),
        &env,
    )
    .expect("synchronous call is evaluated"));

    let owned = environment(vec![declaration("app.pending", 0)]);
    let resolver = CountingMissingFunction {
        calls: AtomicUsize::new(0),
    };
    let env = owned.as_env().with_function_resolver(&resolver);
    let error =
        ExpressionResolver::evaluate(&json!({"$call": {"fn": "app.pending", "args": []}}), &env)
            .expect_err("missing calls are returned to the Host for async resolution");
    let ExprError::FunctionsPending(pending) = error else {
        panic!("expected pending function calls");
    };
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].name, "app.pending");
    assert_eq!(resolver.calls.load(Ordering::Relaxed), 1);

    let owned = environment(vec![
        declaration("app.condition", 0),
        declaration("app.skipped", 0),
    ]);
    let resolver = CountingMissingFunction {
        calls: AtomicUsize::new(0),
    };
    let env = owned.as_env().with_function_resolver(&resolver);
    let error = ExpressionResolver::evaluate(
        &json!({
            "$all": [
                {"$call": {"fn": "app.condition", "args": []}},
                {"$call": {"fn": "app.skipped", "args": []}}
            ]
        }),
        &env,
    )
    .expect_err("the unresolved condition stops the conditional expression");
    let ExprError::FunctionsPending(pending) = error else {
        panic!("expected pending function calls");
    };
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].name, "app.condition");
    assert_eq!(resolver.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn identical_calls_are_memoized_during_one_evaluation() {
    let owned = environment(vec![declaration("app.missing", 0)]);
    let resolver = CountingMissingFunction {
        calls: AtomicUsize::new(0),
    };
    let env = owned.as_env().with_function_resolver(&resolver);
    let call = json!({"$call":{"fn":"app.missing","args":[]}});
    let expression =
        Expr::compile(&json!({"$concat":[call.clone(), call]})).expect("expression compiles");

    let error = expression.evaluate(&env).expect_err("call is pending");

    let ExprError::FunctionsPending(pending) = error else {
        panic!("expected pending function calls");
    };
    assert_eq!(pending.len(), 1);
    assert_eq!(resolver.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn independent_calls_are_collected_and_call_budgets_are_enforced() {
    let owned = environment(vec![
        declaration("app.first", 0),
        declaration("app.second", 0),
    ]);
    let resolver = CountingMissingFunction {
        calls: AtomicUsize::new(0),
    };
    let env = owned.as_env().with_function_resolver(&resolver);
    let expression = Expr::compile(&json!({
        "$concat": [
            {"$call":{"fn":"app.first","args":[]}},
            {"$call":{"fn":"app.second","args":[]}}
        ]
    }))
    .expect("expression compiles");

    let error = expression
        .evaluate(&env)
        .expect_err("both calls are pending");
    let ExprError::FunctionsPending(pending) = error else {
        panic!("expected pending function calls");
    };
    assert_eq!(pending.len(), 2);
    assert_eq!(resolver.calls.load(Ordering::Relaxed), 2);

    let limits = EvaluationLimits::default().with_function_limits(1, 64, 64, 8);
    assert!(matches!(
        expression.evaluate_with_limits(&env, limits),
        Err(ExprError::BudgetExceeded {
            budget: "functionCalls"
        })
    ));
}

#[test]
fn unresolved_conditions_do_not_evaluate_conditional_branches() {
    let owned = environment(vec![
        declaration("app.condition", 0),
        declaration("app.branch", 0),
    ]);
    let resolver = CountingMissingFunction {
        calls: AtomicUsize::new(0),
    };
    let env = owned.as_env().with_function_resolver(&resolver);
    let expression = Expr::compile(&json!({
        "$if": [
            {"$call":{"fn":"app.condition","args":[]}},
            {"$call":{"fn":"app.branch","args":[]}},
            "fallback"
        ]
    }))
    .expect("expression compiles");

    let error = expression.evaluate(&env).expect_err("condition is pending");
    let ExprError::FunctionsPending(pending) = error else {
        panic!("expected pending function calls");
    };
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].name, "app.condition");
    assert_eq!(resolver.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn undeclared_functions_and_wrong_arity_fail_with_stable_codes() {
    let no_functions = Environment::default();
    let env = no_functions.as_env();
    let undeclared = Expr::compile(&json!({"$call":{"fn":"app.unknown","args":[]}}))
        .expect("literal call compiles");
    assert!(matches!(
        undeclared.evaluate(&env),
        Err(ExprError::FunctionUndeclared)
    ));

    let owned = environment(vec![declaration("app.echo", 1)]);
    let env = owned.as_env();
    let wrong_arity = Expr::compile(&json!({"$call":{"fn":"app.echo","args":[]}}))
        .expect("literal call compiles");
    assert!(matches!(
        wrong_arity.evaluate(&env),
        Err(ExprError::FunctionArity)
    ));
}

#[test]
fn dynamic_function_names_are_rejected_during_compilation() {
    let result = Expr::compile(&json!({
        "$call":{"fn":"@event.function","args":[]}
    }));
    assert!(matches!(result, Err(ExprError::FunctionNameDynamic)));
}

#[test]
fn failed_functions_preserve_only_the_stable_code() {
    struct Failed;
    impl FunctionResolver for Failed {
        fn resolve(&self, _call: &FunctionCall) -> FunctionAnswer {
            FunctionAnswer::Failed(FunctionFailure::new("APP_INVALID"))
        }
    }
    let owned = environment(vec![declaration("app.fail", 0)]);
    let env = owned.as_env().with_function_resolver(&Failed);
    let expression =
        Expr::compile(&json!({"$call":{"fn":"app.fail","args":[]}})).expect("call compiles");
    assert!(matches!(
        expression.evaluate(&env),
        Err(ExprError::FunctionFailed { code }) if code == "APP_INVALID"
    ));
}
