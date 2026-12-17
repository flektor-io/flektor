use flektor_contracts::domain::runtime::{SecretMode, SecretScope, SecretString};
use flektor_core::expressions::{DiagnosticCode, Env, Environment, Expr, ExpressionResolver};
use serde_json::{Value, json};
use std::collections::HashMap;

#[expect(
    clippy::expect_used,
    reason = "The shared expression fixtures are valid and must compile and evaluate in both paths."
)]
fn compiled_and_resolved(expression: &Value) -> (Value, Value) {
    let environment = Environment {
        event: json!({"value": "@event.other", "other": "x"}),
        ..Environment::default()
    };
    let compiled = Expr::compile(expression)
        .expect("expression compiles")
        .evaluate(&environment.as_env())
        .expect("compiled expression evaluates");
    let resolved = ExpressionResolver::resolve_owned(expression, &environment.as_env())
        .expect("resolver expression evaluates");

    (compiled, resolved)
}

#[expect(
    clippy::expect_used,
    reason = "The shared expression fixtures are valid and must compile and evaluate in both paths."
)]
fn assert_both_paths(expression: &Value, environment: &Environment, expected: &Value) {
    let env = environment.as_env();
    let compiled = Expr::compile(expression)
        .expect("expression compiles")
        .evaluate(&env)
        .expect("compiled expression evaluates");
    let resolved =
        ExpressionResolver::resolve_owned(expression, &env).expect("resolver expression evaluates");

    assert_eq!(&compiled, expected, "compiled result for {expression}");
    assert_eq!(&resolved, expected, "direct result for {expression}");
}

#[expect(
    clippy::expect_used,
    reason = "These fixtures must compile before both evaluators can reject the literal data."
)]
fn assert_both_paths_fail(expression: &Value, environment: &Environment) {
    let env = environment.as_env();
    assert!(
        Expr::compile(expression)
            .expect("expression compiles")
            .evaluate(&env)
            .is_err(),
        "compiled expression must reject literal data for {expression}"
    );
    assert!(
        ExpressionResolver::resolve_owned(expression, &env).is_err(),
        "direct expression must reject literal data for {expression}"
    );
}

#[test]
fn compiled_and_direct_evaluation_preserve_reference_looking_data() {
    let expression = json!({"$upper": ["@event.value"]});

    let (compiled, resolved) = compiled_and_resolved(&expression);

    assert_eq!(compiled, json!("@EVENT.OTHER"));
    assert_eq!(compiled, resolved);
}

#[test]
fn concat_preserves_reference_looking_data() {
    let expression = json!({"$concat": ["@event.value"]});

    let (compiled, resolved) = compiled_and_resolved(&expression);

    assert_eq!(compiled, json!("@event.other"));
    assert_eq!(resolved, json!("@event.other"));
}

#[test]
fn join_preserves_reference_looking_data() {
    let expression = json!({
        "$join": {
            "items": ["@event.value"],
            "separator": "-"
        }
    });

    let (compiled, resolved) = compiled_and_resolved(&expression);

    assert_eq!(compiled, json!("@event.other"));
    assert_eq!(resolved, json!("@event.other"));
}

#[test]
fn compiled_merge_preserves_nested_operator_shaped_data() {
    let environment = Environment {
        event: json!({
            "value": {
                "$eq": [1, 1],
                "nested": ["@event.other", {"$not": [false]}]
            },
            "other": "resolved"
        }),
        ..Environment::default()
    };
    let expression = json!({"$merge": ["@event.value"]});

    assert_both_paths(
        &expression,
        &environment,
        &json!({
            "$eq": [1, 1],
            "nested": ["@event.other", {"$not": [false]}]
        }),
    );
}

#[test]
fn scalar_and_collection_operators_do_not_resolve_evaluated_values_again() {
    let items = json!([
        "@event.other",
        "@event.missing",
        {"$eq": [1, 1]},
        ["@event.other", {"$not": [false]}],
        "ordinary",
        41
    ]);
    let payload = json!({
        "$eq": [1, 1],
        "nested": ["@event.other", {"$not": [false]}]
    });
    let environment = Environment {
        event: json!({
            "reference": "@event.other",
            "other": 41,
            "needle": "@event",
            "replacement": "data",
            "phrase": "@event.other tail",
            "false": false,
            "false_reference": "@event.false",
            "date": "2025-01-02",
            "indirect_date": "@event.date",
            "tagged_date": {"__flektor_date": "@event.date"},
            "math_literal": "@event.other",
            "items": items,
            "payload": payload,
            "single_operator_payload": {"$eq": [1, 1]},
            "numbers": ["@event.other", 2]
        }),
        ..Environment::default()
    };
    let expected_items = json!([
        "@event.other",
        "@event.missing",
        {"$eq": [1, 1]},
        ["@event.other", {"$not": [false]}],
        "ordinary",
        41
    ]);

    let cases = [
        (json!({"$all": ["@event.false_reference"]}), json!(true)),
        (json!({"$any": ["@event.false_reference"]}), json!(true)),
        (
            json!({"$eq": ["@event.reference", "@event.other"]}),
            json!(false),
        ),
        (
            json!({"$neq": ["@event.reference", "@event.other"]}),
            json!(true),
        ),
        (
            json!({"$concat": ["@event.reference"]}),
            json!("@event.other"),
        ),
        (
            json!({"$coalesce": ["@event.reference", "fallback"]}),
            json!("@event.other"),
        ),
        (json!({"$not": ["@event.false_reference"]}), json!(false)),
        (
            json!({"$toDecimal": ["@event.reference"]}),
            json!("@event.other"),
        ),
        (
            json!({"$toString": ["@event.reference"]}),
            json!("@event.other"),
        ),
        (
            json!({"$upper": ["@event.reference"]}),
            json!("@EVENT.OTHER"),
        ),
        (
            json!({"$lower": ["@event.reference"]}),
            json!("@event.other"),
        ),
        (
            json!({"$replace": ["@event.reference", "@event.needle", "@event.replacement"]}),
            json!("data.other"),
        ),
        (
            json!({"$contains": ["@event.phrase", "@event.needle"]}),
            json!(true),
        ),
        (
            json!({"$join": {"items": ["@event.reference"], "separator": "-"}}),
            json!("@event.other"),
        ),
        (
            json!({"$if": [true, "@event.reference", "fallback"]}),
            json!("@event.other"),
        ),
        (
            json!({"$merge": ["@event.payload"]}),
            json!({
                "$eq": [1, 1],
                "nested": ["@event.other", {"$not": [false]}]
            }),
        ),
        (
            json!({"$merge": ["@event.single_operator_payload"]}),
            json!({"$eq": [1, 1]}),
        ),
        (
            json!({"$pick": {"from": "@event.payload", "keys": ["$eq", "nested"]}}),
            json!({
                "$eq": [1, 1],
                "nested": ["@event.other", {"$not": [false]}]
            }),
        ),
        (
            json!({"$map": {"from": "@event.items", "to": "@item"}}),
            expected_items.clone(),
        ),
        (
            json!({"$filter": {"from": "@event.items", "where": true}}),
            expected_items.clone(),
        ),
        (
            json!({"$find": {"from": "@event.items", "where": true}}),
            json!("@event.other"),
        ),
        (
            json!({"$distinct": {"from": "@event.items"}}),
            expected_items.clone(),
        ),
        (
            json!({"$slice": {"from": "@event.items", "count": 6}}),
            expected_items.clone(),
        ),
        (
            json!({"$sort": {"from": "@event.items"}}),
            json!([
                41,
                "@event.missing",
                "@event.other",
                "ordinary",
                ["@event.other", {"$not": [false]}],
                {"$eq": [1, 1]}
            ]),
        ),
        (json!({"$count": {"from": "@event.items"}}), json!(6)),
        (json!({"$length": {"from": "@event.items"}}), json!(6)),
        (
            json!({"$sha256": ["@event.reference"]}),
            json!("48484d68bd8900142ff8500adcc252258de6ac1c93265bd5072e41f83ee61970"),
        ),
    ];

    for (expression, expected) in cases {
        assert_both_paths(&expression, &environment, &expected);
    }

    for expression in [
        json!({"$dateParse": {"value": "@event.indirect_date", "format": "YYYY-MM-DD"}}),
        json!({"$dateFormat": {"value": "@event.tagged_date", "format": "YYYY-MM-DD"}}),
        json!({"$dateAddDays": {"value": "@event.tagged_date", "days": 1}}),
        json!({
            "$dateCompare": {
                "left": "@event.tagged_date",
                "right": {"__flektor_date": "2025-01-03"}
            }
        }),
        json!({
            "$math": {
                "formula": "x + 1",
                "vars": {"x": "@event.math_literal"}
            }
        }),
    ] {
        assert_both_paths_fail(&expression, &environment);
    }
}

#[test]
fn numeric_operators_do_not_coerce_reference_looking_data_into_references() {
    let environment = Environment {
        event: json!({
            "reference": "@event.other",
            "other": 41,
            "numbers": ["@event.other", 2]
        }),
        ..Environment::default()
    };
    let cases = [
        json!({"$toNumber": ["@event.reference"]}),
        json!({"$toInt": ["@event.reference"]}),
        json!({"$gt": ["@event.reference", 0]}),
        json!({"$gte": ["@event.reference", 0]}),
        json!({"$lt": ["@event.reference", 0]}),
        json!({"$lte": ["@event.reference", 0]}),
        json!({"$sum": {"from": "@event.numbers"}}),
        json!({"$avg": {"from": "@event.numbers"}}),
        json!({"$min": {"from": "@event.numbers"}}),
        json!({"$max": {"from": "@event.numbers"}}),
    ];

    for expression in cases {
        let env = environment.as_env();
        let direct = ExpressionResolver::resolve_owned(&expression, &env)
            .expect_err("reference-looking data must keep its literal type");
        let compiled = Expr::compile(&expression)
            .expect("expression shape compiles")
            .evaluate(&env)
            .expect_err("reference-looking data must keep its literal type");

        assert_eq!(direct.code(), DiagnosticCode::InvalidType);
        assert_eq!(compiled.code(), direct.code());
    }
}

#[test]
fn exposed_secret_text_returned_as_data_is_not_resolved_again() {
    let environment = Environment::default();
    let scope = SecretScope::new(HashMap::from([(
        "token".to_string(),
        SecretString::new("sensitive"),
    )]));
    let event = json!({"value": "@secret.token"});
    let env = Env {
        event: &event,
        secrets: SecretMode::Expose(&scope),
        ..environment.as_env()
    };
    let expression = json!({"$concat": ["@event.value"]});

    let result = Expr::compile(&expression)
        .expect("expression compiles")
        .evaluate(&env)
        .expect("compiled expression evaluates");
    let direct =
        ExpressionResolver::resolve_owned(&expression, &env).expect("direct expression evaluates");

    assert_eq!(result, json!("@secret.token"));
    assert_eq!(direct, json!("@secret.token"));
}

#[cfg(feature = "decimal")]
#[test]
fn decimal_variables_preserve_reference_looking_data() {
    let environment = Environment {
        event: json!({"value": "@event.other", "other": 41}),
        ..Environment::default()
    };
    let expression = json!({
        "$decimal": {
            "formula": "x + 1",
            "vars": {"x": "@event.value"}
        }
    });

    assert_both_paths_fail(&expression, &environment);
}
