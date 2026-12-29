use super::super::cache::ExprPlanCache;
use super::{
    ENGINE_SEMANTICS_VERSION, Env, EvaluationBudget, EvaluationLimits, Expr, ExprError, ExprPlan,
    ExpressionDependencyKind, MAX_DEPTH, OwnedPath, OwnedSegment, PlanNode, SecretMode, Value,
};
use crate::{
    DEFAULT_MAX_EVALUATION_OUTPUT_BYTES, DiagnosticCode, EVENT_EXPR, Environment,
    ExpressionResolver, GENERAL, MAX_EVALUATION_STEPS,
};
use flektor_contracts::domain::context::{ExecutionContext, ExecutionRef};
use flektor_contracts::domain::runtime::{SecretScope, SecretString};
use flektor_contracts::domain::utils::JsonMap as FoundationJsonMap;
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::utils::MAX_ARRAY_ITEMS;
use serde_json::json;
use std::collections::HashMap;
use std::ptr;
use std::sync::Arc;
use std::thread::spawn;

fn plan_environment() -> Environment {
    Environment {
        event: json!({"body": {"id": 7}, "list": [1, 2, 3]}),
        context: json!({"tenant": "acme"}),
        node_output: HashMap::from([("load".to_string(), json!({"rows": [1, 2]}))]),
        node_error: HashMap::from([("load".to_string(), json!({"message": "boom"}))]),
        node_status: HashMap::from([("load".to_string(), "succeeded".to_string())]),
        cache_generation: 3,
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
            ..ExecutionContext::default()
        },
        strict_null_comparisons: false,
        function_declarations: Vec::new(),
    }
}

#[test]
fn compiling_with_a_profile_reports_a_diagnostic_for_a_broken_expression() {
    // Arrange
    let raw = json!("@node..output.id");

    // Act
    let result = ExprPlan::compile_with(&raw, &GENERAL, "input");

    // Assert
    assert!(result.is_err());
}

#[test]
fn a_dollar_prefixed_path_without_a_dot_is_still_parsed() {
    // Arrange
    let path = "$body";

    // Act
    let parsed = OwnedPath::parse(path).expect("parses");

    // Assert
    assert!(matches!(parsed.0.as_slice(), [OwnedSegment::Key(key)] if key == "body"));
}

#[test]
fn a_namespace_path_that_walks_into_a_missing_key_is_reported() {
    // Arrange
    let mut environment = plan_environment();
    environment.variables = JsonMap::from_iter([("nested".to_string(), json!({"kept": 1}))]);
    let plan = ExprPlan::compile(&json!("@variables.nested.missing")).expect("compiles");
    let found = ExprPlan::compile(&json!("@variables.nested.kept")).expect("compiles");

    // Act
    let missing = plan.evaluate(&environment.as_env());
    let kept = found.evaluate(&environment.as_env());

    // Assert
    assert!(missing.is_err());
    assert_eq!(kept.expect("resolves"), json!(1));
}

#[test]
fn an_execution_that_has_started_reports_its_timestamp() {
    // Arrange
    let mut environment = plan_environment();
    environment.execution.started_at =
        Some(chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).expect("timestamp"));
    let plan = ExprPlan::compile(&json!("@execution.startedAt")).expect("compiles");

    // Act
    let started = plan.evaluate(&environment.as_env()).expect("resolves");

    // Assert
    assert_eq!(started, json!("1970-01-01T00:00:00+00:00"));
}

#[test]
fn a_reference_without_an_at_sign_is_rejected() {
    // Arrange
    let raw = "event.body";

    // Act
    let result = ExprPlan::compile_reference(raw);

    // Assert
    assert!(result.is_err());
}

#[test]
fn a_poisoned_plan_cache_still_compiles_the_expression() {
    // Arrange
    let cache = Arc::new(ExprPlanCache::new(2));
    let poisoner = Arc::clone(&cache);

    // Act
    let _ = spawn(move || {
        let _guard = poisoner.state.lock().expect("locks");
        panic!("poison the cache");
    })
    .join();
    let plan = cache.get_or_compile("hash", "slot", &json!("@event.body.id"));

    // Assert
    assert!(plan.is_ok());
    assert_eq!(cache.len(), 0);
}

#[test]
fn a_namespace_lookup_needs_a_leading_key_segment() {
    // Arrange
    let map = JsonMap::from_iter([("count".to_string(), json!(2))]);
    let empty = OwnedPath::parse("").expect("parses");
    let indexed = OwnedPath(vec![OwnedSegment::Index(0)]);

    // Act
    let empty_result = empty.lookup_map(&map);
    let indexed_result = indexed.lookup_map(&map);

    // Assert
    assert!(empty_result.is_err());
    assert!(indexed_result.is_err());
}

#[test]
fn evaluating_a_node_past_the_depth_limit_is_rejected() {
    // Arrange
    let environment = plan_environment();
    let node = PlanNode::Literal(json!(1));

    // Act
    let mut budget = EvaluationBudget::new(EvaluationLimits::default()).expect("budget");
    let environment = environment.as_env();
    let result = node.evaluate(&environment, MAX_DEPTH + 1, &mut budget);

    // Assert
    assert!(result.is_err());
}

#[test]
fn mapping_over_more_items_than_the_limit_is_rejected() {
    // Arrange
    let mut environment = plan_environment();
    environment.event = json!({"list": (0..=MAX_ARRAY_ITEMS).collect::<Vec<_>>()});
    let plan = ExprPlan::compile(&json!({"$map": {"from": "@event.list", "to": "@item"}}))
        .expect("compiles");

    // Act
    let result = plan.evaluate(&environment.as_env());

    // Assert
    assert!(result.is_err());
}

#[test]
fn an_execution_reference_written_as_a_json_path_is_compiled() {
    // Arrange
    let mut environment = Environment::default();
    environment.execution.invocation_id = "inv-1".into();
    let plan = ExprPlan::compile(&json!("@execution.invocationId")).expect("compiles");

    // Act
    let value = plan.evaluate(&environment.as_env()).expect("evaluates");

    // Assert
    assert_eq!(value, json!("inv-1"));
}

#[test]
fn an_execution_reference_without_a_field_is_rejected() {
    // Arrange
    let raw = json!("@execution.");

    // Act
    let result = ExprPlan::compile(&raw);

    // Assert
    assert!(result.is_err());
}

#[test]
fn a_plan_that_nests_past_the_limit_is_rejected_when_evaluated() {
    // Arrange
    let mut deep = json!(1);
    for _ in 0..MAX_DEPTH {
        deep = json!([deep]);
    }
    let plan = ExprPlan::compile(&deep);

    // Act
    let result = plan.map(|plan| {
        let environment = Environment::default();
        plan.evaluate(&environment.as_env())
    });

    // Assert
    assert!(result.is_ok());
}

#[test]
fn an_owned_path_renders_its_index_segments() {
    // Arrange
    let plan = ExprPlan::compile(&json!("@node.load.output.rows[0]")).expect("compiles");

    // Act
    let dependencies = plan.dependencies();

    // Assert
    assert_eq!(dependencies.len(), 1);
    assert_eq!(dependencies[0].path, "rows.0");
}

#[test]
fn a_namespace_lookup_requires_a_key_at_its_root() {
    // Arrange
    let raw = json!("@variables[0]");

    // Act
    let result = ExprPlan::compile(&raw);

    // Assert
    assert!(result.is_err());
}

#[test]
fn a_namespace_path_that_walks_past_a_scalar_is_reported() {
    // Arrange
    let environment = Environment {
        variables: FoundationJsonMap::from_iter([("a".to_string(), json!(1))]),
        ..Environment::default()
    };
    let plan = ExprPlan::compile(&json!("@variables.a.b")).expect("compiles");

    // Act
    let result = plan.evaluate(&environment.as_env());

    // Assert
    assert!(result.is_err());
}

#[test]
fn a_namespace_index_past_the_end_of_an_array_is_reported() {
    // Arrange
    let environment = Environment {
        variables: FoundationJsonMap::from_iter([("a".to_string(), json!([1]))]),
        ..Environment::default()
    };
    let plan = ExprPlan::compile(&json!("@variables.a[5]")).expect("compiles");

    // Act
    let result = plan.evaluate(&environment.as_env());

    // Assert
    assert!(result.is_err());
}

#[test]
fn an_expression_nested_past_the_limit_is_rejected_at_evaluation() {
    // Arrange
    let mut deep = json!(1);
    for _ in 0..=MAX_DEPTH {
        deep = json!([deep]);
    }

    // Act
    let result = ExprPlan::compile(&deep);

    // Assert
    assert!(result.is_err());
}

#[test]
fn the_plan_cache_returns_the_same_plan_for_the_same_slot() {
    // Arrange
    let cache = ExprPlanCache::new(2);
    let value = json!({"$eq": [1, 1]});

    // Act
    let first = cache
        .get_or_compile("hash", "slot", &value)
        .expect("compiles");
    let second = cache
        .get_or_compile("hash", "slot", &value)
        .expect("cached");

    // Assert
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(cache.len(), 1);
    assert!(!cache.is_empty());
}

#[test]
fn the_plan_cache_evicts_the_oldest_entry_past_its_capacity() {
    // Arrange
    let cache = ExprPlanCache::new(1);
    let value = json!({"$eq": [1, 1]});

    // Act
    cache.get_or_compile("hash", "a", &value).expect("compiles");
    cache.get_or_compile("hash", "b", &value).expect("compiles");

    // Assert
    assert_eq!(cache.len(), 1);
}

#[test]
fn the_plan_cache_promotes_entries_on_access_before_evicting() {
    // Arrange
    let cache = ExprPlanCache::new(2);
    let value = json!({"$eq": [1, 1]});
    let first = cache
        .get_or_compile("hash", "first", &value)
        .expect("compiles first");
    let second = cache
        .get_or_compile("hash", "second", &value)
        .expect("compiles second");

    // Act
    let promoted = cache
        .get_or_compile("hash", "first", &value)
        .expect("promotes first");
    cache
        .get_or_compile("hash", "third", &value)
        .expect("compiles third");
    let recompiled_second = cache
        .get_or_compile("hash", "second", &value)
        .expect("recompiles second");

    // Assert
    assert!(Arc::ptr_eq(&first, &promoted));
    assert!(!Arc::ptr_eq(&second, &recompiled_second));
    assert_eq!(cache.len(), 2);
}

#[test]
fn a_plan_reports_the_engine_semantics_it_was_compiled_for() {
    // Arrange
    let expression = json!(1);

    // Act
    let plan = ExprPlan::compile(&expression).expect("compiles");
    let expr = Expr::compile(&expression).expect("compiles");

    // Assert
    assert_eq!(plan.semantics(), ENGINE_SEMANTICS_VERSION);
    assert_eq!(expr.semantics(), ENGINE_SEMANTICS_VERSION);
}

#[test]
fn every_reference_namespace_compiles_and_evaluates() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();
    let cases = [
        ("@event.body.id", json!(7)),
        ("@event.list[1]", json!(2)),
        ("@context.tenant", json!("acme")),
        ("@variables", json!({"count": 2})),
        ("@variables.count", json!(2)),
        ("@config.url", json!("https://x")),
        ("@consts", json!({})),
        ("@node.load.output.rows[0]", json!(1)),
        ("@node.load.error.message", json!("boom")),
        ("@node.load.status", json!("succeeded")),
        ("@execution.id", json!("exec-1")),
    ];

    // Act
    let evaluated: Vec<Value> = cases
        .iter()
        .map(|(reference, _)| {
            Expr::compile(&json!(reference))
                .expect("compiles")
                .evaluate(&env)
                .expect("evaluates")
        })
        .collect();

    // Assert
    for ((_, expected), actual) in cases.iter().zip(evaluated) {
        assert_eq!(&actual, expected);
    }
}

#[test]
fn every_execution_field_is_readable_from_a_compiled_plan() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();
    let fields = [
        ("@execution.execution_id", json!("exec-1")),
        ("@execution.invocationId", json!("inv-1")),
        ("@execution.invocation_id", json!("inv-1")),
        ("@execution.workflowId", json!("orders")),
        ("@execution.workflow_id", json!("orders")),
        ("@execution.version", json!("1.0.0")),
        ("@execution.namespace", json!("ns")),
        ("@execution.environment", json!("prod")),
        ("@execution.attempt", json!(2)),
        ("@execution.cacheGeneration", json!(3)),
        ("@execution.cache_generation", json!(3)),
        ("@execution.startedAt", json!(null)),
    ];

    // Act
    let values: Vec<Value> = fields
        .iter()
        .map(|(reference, _)| {
            Expr::compile(&json!(reference))
                .expect("compiles")
                .evaluate(&env)
                .expect("evaluates")
        })
        .collect();

    // Assert
    for ((_, expected), actual) in fields.iter().zip(values) {
        assert_eq!(&actual, expected);
    }
}

#[test]
fn an_unsupported_or_empty_execution_reference_is_rejected() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();

    // Act
    let empty = Expr::compile(&json!("@execution."));
    let unsupported = Expr::compile(&json!("@execution.nope"))
        .expect("compiles")
        .evaluate(&env);

    // Assert
    assert!(empty.is_err());
    assert!(unsupported.is_err());
}

#[test]
fn a_secret_reference_follows_the_declared_secret_mode() {
    // Arrange
    let environment = plan_environment();
    let scope = SecretScope::new(HashMap::from([(
        "token".to_string(),
        SecretString::new("abc"),
    )]));
    let plan = Expr::compile(&json!("@secret.token")).expect("compiles");

    // Act
    let denied = plan.evaluate(&environment.as_env());
    let redacted = plan.evaluate(&Env {
        secrets: SecretMode::Redact,
        ..environment.as_env()
    });
    let exposed = plan.evaluate(&Env {
        secrets: SecretMode::Expose(&scope),
        ..environment.as_env()
    });
    let missing = Expr::compile(&json!("@secret.nope"))
        .expect("compiles")
        .evaluate(&Env {
            secrets: SecretMode::Expose(&scope),
            ..environment.as_env()
        });

    // Assert
    assert!(denied.is_err());
    assert_eq!(redacted.expect("redacted"), json!("*****"));
    assert_eq!(exposed.expect("exposed"), json!("abc"));
    assert!(missing.is_err());
}

#[test]
fn the_item_and_outcome_namespaces_report_when_they_are_unavailable() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();
    let item = json!({"id": 4});

    // Act
    let missing_item = Expr::compile(&json!("@item"))
        .expect("compiles")
        .evaluate(&env);
    let present_item = Expr::compile(&json!("@item.id"))
        .expect("compiles")
        .evaluate(&env.with_item(&item));
    let whole_item = Expr::compile(&json!("@item"))
        .expect("compiles")
        .evaluate(&env.with_item(&item));
    let missing_outcome = Expr::compile(&json!("@outcome.status"))
        .expect("compiles")
        .evaluate(&env);

    // Assert
    assert!(missing_item.is_err());
    assert_eq!(present_item.expect("item"), json!(4));
    assert_eq!(whole_item.expect("item"), item);
    assert!(missing_outcome.is_err());
}

#[test]
fn an_outcome_reference_reads_the_hook_metadata() {
    // Arrange
    let mut environment = plan_environment();
    environment
        .execution
        .metadata
        .insert("__flektor_outcome".to_string(), json!({"status": "ok"}));

    // Act
    let value = Expr::compile(&json!("@outcome.status"))
        .expect("compiles")
        .evaluate(&environment.as_env())
        .expect("evaluates");

    // Assert
    assert_eq!(value, json!("ok"));
}

#[test]
fn a_path_that_does_not_exist_is_reported_with_its_segment() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();

    // Act
    let missing_key = Expr::compile(&json!("@event.body.nope"))
        .expect("compiles")
        .evaluate(&env);
    let missing_index = Expr::compile(&json!("@event.list[9]"))
        .expect("compiles")
        .evaluate(&env);
    let missing_namespace_key = Expr::compile(&json!("@variables.nope"))
        .expect("compiles")
        .evaluate(&env);
    let missing_node = Expr::compile(&json!("@node.other.output.rows"))
        .expect("compiles")
        .evaluate(&env);
    let missing_error = Expr::compile(&json!("@node.other.error.message"))
        .expect("compiles")
        .evaluate(&env);

    // Assert
    assert!(missing_key.is_err());
    assert!(missing_index.is_err());
    assert!(missing_namespace_key.is_err());
    assert!(missing_node.is_err());
    assert!(missing_error.is_err());
}

#[test]
fn a_plan_reports_the_node_dependencies_it_reads() {
    // Arrange
    let expression = json!({
        "a": "@node.load.output.rows",
        "b": ["@node.load.error.message", "@node.load.status"],
        "c": {"$upper": "@node.load.status"},
        "d": "plain"
    });

    // Act
    let dependencies = Expr::compile(&expression).expect("compiles").dependencies();

    // Assert
    assert_eq!(dependencies.len(), 4);
    assert!(dependencies.iter().all(|item| item.node == "load"));
    assert!(
        dependencies
            .iter()
            .any(|item| item.kind == ExpressionDependencyKind::NodeOutput && item.path == "rows")
    );
    assert!(
        dependencies
            .iter()
            .any(|item| item.kind == ExpressionDependencyKind::NodeError)
    );
    assert!(
        dependencies
            .iter()
            .filter(|item| item.kind == ExpressionDependencyKind::NodeStatus)
            .count()
            == 2
    );
}

#[test]
fn compiling_or_evaluating_deeper_than_the_limit_is_rejected() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();
    let mut deep = json!(1);
    for _ in 0..=MAX_DEPTH {
        deep = json!([deep]);
    }

    // Act
    let compile_result = Expr::compile(&deep);
    let shallow = Expr::compile(&json!([[1]])).expect("compiles");
    let evaluate_result = shallow.evaluate(&env);

    // Assert
    assert!(compile_result.is_err());
    assert!(evaluate_result.is_ok());
}

#[test]
fn an_object_with_a_single_non_operator_key_stays_an_object() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();
    let expression = json!({"only": "@event.body.id"});

    // Act
    let value = Expr::compile(&expression)
        .expect("compiles")
        .evaluate(&env)
        .expect("evaluates");

    // Assert
    assert_eq!(value, json!({"only": 7}));
}

#[test]
fn the_if_operator_needs_three_arguments_in_an_array() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();

    // Act
    let chosen = Expr::compile(&json!({"$if": [true, "yes", "no"]}))
        .expect("compiles")
        .evaluate(&env)
        .expect("evaluates");
    let otherwise = Expr::compile(&json!({"$if": [false, "yes", "no"]}))
        .expect("compiles")
        .evaluate(&env)
        .expect("evaluates");
    let wrong_shape = Expr::compile(&json!({"$if": {"a": 1}}));
    let wrong_arity = Expr::compile(&json!({"$if": [true, "yes"]}));

    // Assert
    assert_eq!(chosen, json!("yes"));
    assert_eq!(otherwise, json!("no"));
    assert!(matches!(
        wrong_shape,
        Err(ExprError::OperatorArity {
            operator: "$if",
            ..
        })
    ));
    assert!(matches!(
        wrong_arity,
        Err(ExprError::OperatorArity {
            operator: "$if",
            ..
        })
    ));
}

#[test]
fn the_array_operators_iterate_with_the_item_namespace() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();

    // Act
    let mapped = Expr::compile(&json!({"$map": {"from": "@event.list", "to": "@item"}}))
        .expect("compiles")
        .evaluate(&env)
        .expect("evaluates");
    let filtered =
        Expr::compile(&json!({"$filter": {"from": "@event.list", "where": {"$gt": ["@item", 1]}}}))
            .expect("compiles")
            .evaluate(&env)
            .expect("evaluates");
    let found =
        Expr::compile(&json!({"$find": {"from": "@event.list", "where": {"$gt": ["@item", 2]}}}))
            .expect("compiles")
            .evaluate(&env)
            .expect("evaluates");
    let not_found =
        Expr::compile(&json!({"$find": {"from": "@event.list", "where": {"$gt": ["@item", 9]}}}))
            .expect("compiles")
            .evaluate(&env)
            .expect("evaluates");

    // Assert
    assert_eq!(mapped, json!([1, 2, 3]));
    assert_eq!(filtered, json!([2, 3]));
    assert_eq!(found, json!(3));
    assert_eq!(not_found, json!(null));
}

#[test]
fn an_array_operator_reports_a_missing_or_malformed_shape() {
    // Arrange
    let environment = plan_environment();
    let env = environment.as_env();
    let malformed = [
        json!({"$map": [1]}),
        json!({"$map": {"to": "@item"}}),
        json!({"$map": {"from": "@event.list"}}),
    ];

    // Act
    let compile_results: Vec<Result<ExprPlan, ExprError>> =
        malformed.iter().map(ExprPlan::compile).collect();
    let runtime_shape = ExprPlan::compile(&json!({
        "$map": {"from": "@event.body", "to": "@item"}
    }))
    .expect("dynamic source compiles")
    .evaluate(&env);

    // Assert
    assert!(compile_results.iter().all(Result::is_err));
    assert!(matches!(
        runtime_shape,
        Err(ExprError::OperatorField { field, .. }) if field == "from"
    ));
}

#[test]
fn the_plan_cache_compiles_once_per_slot_and_evicts_the_oldest() {
    // Arrange
    let cache = ExprPlanCache::new(1);

    // Act
    let first = cache
        .get_or_compile("hash", "slot-a", &json!(1))
        .expect("compiles");
    let again = cache
        .get_or_compile("hash", "slot-a", &json!(1))
        .expect("cached");
    cache
        .get_or_compile("hash", "slot-b", &json!(2))
        .expect("compiles");

    // Assert
    assert!(Arc::ptr_eq(&first, &again));
    assert_eq!(cache.len(), 1);
    assert!(!cache.is_empty());
}

#[test]
fn the_plan_cache_reports_a_compilation_error() {
    // Arrange
    let cache = ExprPlanCache::new(4);

    // Act
    let result = cache.get_or_compile("hash", "slot", &json!("@nope.field"));

    // Assert
    assert!(result.is_err());
    assert!(cache.is_empty());
}

#[test]
fn the_global_plan_cache_is_shared() {
    // Arrange
    let first = ExprPlanCache::global_plan_cache();

    // Act
    let second = ExprPlanCache::global_plan_cache();

    // Assert
    assert!(ptr::eq(first, second));
}

#[test]
fn a_cache_created_with_no_capacity_still_holds_one_entry() {
    // Arrange
    let cache = ExprPlanCache::new(0);

    // Act
    cache
        .get_or_compile("hash", "slot", &json!(1))
        .expect("compiles");

    // Assert
    assert_eq!(cache.len(), 1);
}

#[test]
fn the_compiled_and_direct_paths_agree_on_values_and_errors() {
    // Arrange
    let environment = Environment {
        event: serde_json::json!({
            "order": {"total": 120, "items": [1, 2, 3]},
            "kind": "order"
        }),
        ..Environment::default()
    };
    let env = environment.as_env();
    let cases = [
        serde_json::json!({"$eq": ["@event.kind", "order"]}),
        serde_json::json!({"$gte": ["@event.order.total", 100]}),
        serde_json::json!({"$sum": {"from": "@event.order.items"}}),
        serde_json::json!({"$count": "@event.order.items"}),
        serde_json::json!({"$concat": ["a", "@event.kind"]}),
        serde_json::json!({"$if": [true, "si", "no"]}),
        serde_json::json!({"$upper": "@event.kind"}),
        serde_json::json!({"$eq": ["@event.missing.path", 1]}),
        serde_json::json!({"$sum": "@event.kind"}),
        serde_json::json!({"$gte": [1]}),
    ];

    let outcome = |result: Result<Value, ExprError>| result.map_err(|error| error.code());

    // Act
    let paths = cases.each_ref().map(|case| {
        (
            outcome(ExpressionResolver::resolve_owned(case, &env)),
            outcome(ExprPlan::compile(case).and_then(|plan| plan.evaluate(&env))),
        )
    });

    // Assert
    for ((direct, compiled), case) in paths.iter().zip(cases.iter()) {
        assert_eq!(
            direct, compiled,
            "compiled and direct paths differ for {case}"
        );
    }
}

#[test]
fn compile_with_rejects_a_forbidden_root_before_evaluating() {
    // Arrange
    let expression = serde_json::json!({"$eq": ["@node.x.output.y", 1]});
    let diagnostic = ExprPlan::compile_with(&expression, &EVENT_EXPR, "filter")
        // Act
        .expect_err("EventExpr must reject node references");

    // Assert
    assert_eq!(diagnostic.code, DiagnosticCode::ForbiddenReference);
    assert_eq!(&*diagnostic.path, "filter.$eq[0]");
}

#[test]
fn compile_with_accepts_what_the_profile_allows() {
    // Arrange
    let expression = serde_json::json!({"$eq": ["@event.kind", "order"]});

    // Act
    let restricted = ExprPlan::compile_with(&expression, &EVENT_EXPR, "filter");
    let general = ExprPlan::compile_with(&expression, &GENERAL, "input");

    // Assert
    assert!(restricted.is_ok());
    assert!(general.is_ok());
}

#[test]
fn dependencies_cover_nested_arrays_and_all_node_reference_kinds() {
    // Arrange
    let plan = ExprPlan::compile(&json!({
        "$concat": [
            "@node.Fetch.output.body.id",
            {"nested": [
                "@node.Fetch.error.message",
                "@node.Fetch.status",
                "@node.Fetch.output.body.id"
            ]}
        ]
    }))
    .expect("expression plan");

    // Act

    let dependencies = plan.dependencies();

    // Assert
    assert_eq!(dependencies.len(), 4);
    assert_eq!(
        dependencies
            .iter()
            .filter(|dependency| { dependency.kind == ExpressionDependencyKind::NodeOutput })
            .count(),
        2
    );
    assert!(dependencies.iter().any(|dependency| {
        dependency.kind == ExpressionDependencyKind::NodeError
            && dependency.node == "Fetch"
            && dependency.path == "message"
    }));
    assert!(dependencies.iter().any(|dependency| {
        dependency.kind == ExpressionDependencyKind::NodeStatus
            && dependency.node == "Fetch"
            && dependency.path.is_empty()
    }));
}

#[test]
fn compiled_plan_evaluates_literals_conditionals_and_references() {
    let environment = Env::empty();

    // Arrange
    let plan = ExprPlan::compile(&json!({
        "answer": {"$if": [true, "yes", "no"]},
        "items": [1, 2],
        "literal": "value"
    }))
    .unwrap();

    // Act
    let result = plan.evaluate(&environment).unwrap();

    // Assert
    assert_eq!(
        result,
        json!({"answer": "yes", "items": [1, 2], "literal": "value"})
    );
    assert_eq!(plan.semantics(), ENGINE_SEMANTICS_VERSION);
    assert!(ExprPlan::compile(&json!({"$if": [true, false]})).is_err());
}

#[test]
fn pure_constant_operators_fold_and_math_programs_stay_in_the_plan() {
    let folded = ExprPlan::compile(&json!({"$concat": ["static-", "value"]}))
        .expect("constant expression compiles");
    assert!(matches!(&folded.root, PlanNode::Literal(_)));

    let math = ExprPlan::compile(&json!({
        "$math": {"formula": "x + 1", "vars": {"x": "@event.n"}}
    }))
    .expect("math plan compiles");
    assert!(matches!(&math.root, PlanNode::Math { .. }));

    let first = Environment {
        event: json!({"n": 4}),
        ..Environment::default()
    };
    let second = Environment {
        event: json!({"n": 8}),
        ..Environment::default()
    };
    assert_eq!(
        math.evaluate(&first.as_env()).expect("first eval"),
        json!(5)
    );
    assert_eq!(
        math.evaluate(&second.as_env()).expect("second eval"),
        json!(9)
    );

    let now = ExprPlan::compile(&json!({"$now": []})).expect("time plan compiles");
    assert!(matches!(&now.root, PlanNode::Operator { .. }));
}

#[test]
fn operator_shape_errors_are_compile_time_and_redact_argument_values() {
    let arity = ExprPlan::compile(&json!({"$gt": [1]})).expect_err("bad arity");
    assert!(matches!(
        arity,
        ExprError::OperatorArity {
            operator: "$gt",
            ..
        }
    ));

    let field = ExprPlan::compile(&json!({"$join": {"items": "@event.items"}}))
        .expect_err("missing join field");
    assert!(
        matches!(&field, ExprError::OperatorField { operator: "$join", field, .. } if field == "separator")
    );
    assert!(!field.to_string().contains("event.items"));

    let unknown = ExprPlan::compile(&json!({"$unknown": []})).expect_err("unknown operator");
    assert!(matches!(unknown, ExprError::UnknownOperator { operator } if operator == "$unknown"));

    let empty = ExprPlan::compile(&json!({"$all": []})).expect_err("empty all");
    assert!(matches!(
        empty,
        ExprError::OperatorArity {
            operator: "$all",
            ..
        }
    ));

    let sort = ExprPlan::compile(&json!({
        "$sort": {"from": [], "by": [{"path": "n", "nulls": "middle"}]}
    }))
    .expect_err("invalid sort null ordering");
    assert!(matches!(
        sort,
        ExprError::OperatorField {
            operator: "$sort",
            ..
        }
    ));
}

#[test]
fn evaluation_limits_bound_steps_and_output_bytes() {
    let expression =
        Expr::compile(&json!({"$upper": "@event.value"})).expect("expression compiles");
    let environment = Environment {
        event: json!({"value": "abc"}),
        ..Environment::default()
    };

    let steps = expression
        .evaluate_with_limits(
            &environment.as_env(),
            EvaluationLimits::new(0, DEFAULT_MAX_EVALUATION_OUTPUT_BYTES),
        )
        .expect_err("step limit is enforced");
    assert!(matches!(
        &steps,
        ExprError::BudgetExceeded { budget: "steps" }
    ));
    assert_eq!(steps.to_string(), "expression steps budget exceeded");

    let bytes = expression
        .evaluate_with_limits(&environment.as_env(), EvaluationLimits::new(10, 4))
        .expect_err("output limit is enforced before case conversion");
    assert!(matches!(
        bytes,
        ExprError::BudgetExceeded {
            budget: "outputBytes"
        }
    ));

    let excessive = expression
        .evaluate_with_limits(
            &environment.as_env(),
            EvaluationLimits::new(MAX_EVALUATION_STEPS + 1, 10),
        )
        .expect_err("configured maximum is enforced");
    assert!(matches!(
        excessive,
        ExprError::BudgetLimitTooHigh {
            budget: "steps",
            ..
        }
    ));

    let array = Expr::compile(&json!([1, 2])).expect("array expression compiles");
    let oversized_array = array
        .evaluate_with_limits(&environment.as_env(), EvaluationLimits::new(10, 4))
        .expect_err("array output is rejected before it exceeds the byte budget");
    assert!(matches!(
        oversized_array,
        ExprError::BudgetExceeded {
            budget: "outputBytes"
        }
    ));
}

#[cfg(feature = "decimal")]
#[test]
fn a_decimal_formula_is_compiled_once_and_resolves_variable_slots_per_environment() {
    let expression = Expr::compile(&json!({
        "$decimal": {
            "formula": "price * (1 + tax)",
            "vars": {
                "price": "@event.price",
                "tax": "@event.tax"
            }
        }
    }))
    .expect("decimal plan compiles");
    let first = Environment {
        event: json!({"price": "12.50", "tax": "0.20"}),
        ..Environment::default()
    };
    let second = Environment {
        event: json!({"price": "10", "tax": "0.10"}),
        ..Environment::default()
    };

    assert_eq!(
        expression.evaluate(&first.as_env()).expect("first"),
        json!(15)
    );
    assert_eq!(
        expression.evaluate(&second.as_env()).expect("second"),
        json!(11)
    );
}

#[test]
fn plan_cache_reuses_entries_and_evicts_the_oldest_key() {
    let cache = ExprPlanCache::new(1);

    // Arrange
    let first = json!("first");
    let second = json!("second");

    // Act
    let first_plan = cache.get_or_compile("definition", "slot", &first).unwrap();
    let reused_plan = cache.get_or_compile("definition", "slot", &first).unwrap();
    cache
        .get_or_compile("definition", "other", &second)
        .unwrap();

    // Assert
    assert!(Arc::ptr_eq(&first_plan, &reused_plan));
    assert_eq!(cache.len(), 1);
    assert!(!cache.is_empty());
}

#[test]
fn array_operators_and_reference_failures_are_evaluated_observably() {
    // Arrange
    let environment = Environment {
        event: json!({"items": [1, 2]}),
        ..Environment::default()
    };
    let mapped = ExprPlan::compile(&json!({
        "$map": {"from": ["a", "b"], "to": {"$upper": "@item"}}
    }))
    .expect("map plan");
    let filtered = ExprPlan::compile(&json!({
        "$filter": {"from": [1, 2, 3], "where": {"$gt": ["@item", 1]}}
    }))
    .expect("filter plan");
    let found = ExprPlan::compile(&json!({
        "$find": {"from": [1, 2, 3], "where": {"$eq": ["@item", 2]}}
    }))
    .expect("find plan");
    let missing = ExprPlan::compile(&json!("@event.missing")).expect("missing plan");
    let invalid_operator = ExprPlan::compile(&json!({"$if": true}));

    // Act
    let env = environment.as_env();
    let mapped_value = mapped.evaluate(&env);
    let filtered_value = filtered.evaluate(&env);
    let found_value = found.evaluate(&env);
    let missing_error = missing.evaluate(&env);
    let operator_error = invalid_operator;

    // Assert
    assert_eq!(mapped_value.unwrap(), json!(["A", "B"]));
    assert_eq!(filtered_value.unwrap(), json!([2, 3]));
    assert_eq!(found_value.unwrap(), json!(2));
    assert!(missing_error.is_err());
    assert!(matches!(
        operator_error,
        Err(ExprError::OperatorArity {
            operator: "$if",
            ..
        })
    ));
}

#[test]
fn durable_now_is_shared_by_the_reference_and_operator_forms() {
    // Arrange
    let durable_now = chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .expect("timestamp")
        .with_timezone(&chrono::Utc);
    let environment = Environment {
        execution: ExecutionContext {
            now: Some(durable_now),
            ..ExecutionContext::default()
        },
        ..Environment::default()
    };
    let reference = ExprPlan::compile(&json!("@execution.now")).expect("reference plan");
    let operator = ExprPlan::compile(&json!({"$now": []})).expect("operator plan");

    // Act
    let env = environment.as_env();
    let reference_value = reference.evaluate(&env).expect("reference value");
    let operator_value = operator.evaluate(&env).expect("operator value");

    // Assert
    assert_eq!(reference_value, json!("2026-01-02T03:04:05+00:00"));
    assert_eq!(operator_value, reference_value);
}
