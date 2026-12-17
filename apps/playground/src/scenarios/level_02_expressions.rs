use flektor_core::expressions::{OperatorCatalog, OperatorEvaluator};
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Map, Value, json};

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel, success,
};
use crate::scenarios::{case, env, failed_case, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0201-math-numeric",
            ScenarioLevel::Expressions,
            "Math and numeric operators",
            "Evaluate numeric reductions, conversions, and the deterministic formula evaluator.",
            vec![case("success", ExpectedOutcome::Succeeded, math_numeric)],
        ),
        simple_scenario(
            "scn-0202-collections-filtering",
            ScenarioLevel::Expressions,
            "Collections and filtering",
            "Exercise collection transforms with the domain evaluator and @item scope.",
            vec![case("success", ExpectedOutcome::Succeeded, collections)],
        ),
        simple_scenario(
            "scn-0203-string-manipulation",
            ScenarioLevel::Expressions,
            "String manipulation",
            "Evaluate string, hashing, and replacement operators.",
            vec![case("success", ExpectedOutcome::Succeeded, strings)],
        ),
        simple_scenario(
            "scn-0204-logic-conditions",
            ScenarioLevel::Expressions,
            "Logic conditions",
            "Evaluate boolean, comparison, conditional, and fallback operators.",
            vec![case("success", ExpectedOutcome::Succeeded, logic)],
        ),
        simple_scenario(
            "scn-0205-expression-edge-cases",
            ScenarioLevel::Expressions,
            "Expression edge cases",
            "Keep type errors, unsupported references, and depth limits explicit.",
            vec![
                case(
                    "invalid-type",
                    ExpectedOutcome::Failed("expression_error"),
                    invalid_type,
                ),
                case(
                    "depth-limit",
                    ExpectedOutcome::Failed("expression_error"),
                    depth_limit,
                ),
            ],
        ),
    ]
}

fn math_numeric() -> Future {
    async move {
        let environment = env();
        let e = environment.as_env();
        let result = json!({
            "math": OperatorEvaluator::evaluate_operator("$math", &json!({"formula":"a * 2 + b", "vars":{"a":3,"b":1}}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "sum": OperatorEvaluator::evaluate_operator("$sum", &json!([1,2,3]), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "avg": OperatorEvaluator::evaluate_operator("$avg", &json!([1,2,3]), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "min": OperatorEvaluator::evaluate_operator("$min", &json!([3,1,2]), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "max": OperatorEvaluator::evaluate_operator("$max", &json!([3,1,2]), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "toInt": OperatorEvaluator::evaluate_operator("$toInt", &json!(-12.9), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "toNumber": OperatorEvaluator::evaluate_operator("$toNumber", &json!("4.5"), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "toDecimal": OperatorEvaluator::evaluate_operator("$toDecimal", &json!(4), &e).map_err(|error| ScenarioError(error.to_string()))?,
        });
        if result != json!({"math": 7, "sum": 6, "avg": 2, "min": 1, "max": 3, "toInt": -12, "toNumber": 4.5, "toDecimal": 4}) {
            return Err(ScenarioError(format!("numeric output mismatch: {result}", result = "<redacted>")));
        }
        let smoke = [
            ("$all", json!([true, true])),
            ("$any", json!([false, true])),
            ("$avg", json!([1, 3])),
            ("$coalesce", json!([null, "fallback"])),
            ("$concat", json!(["a", "b"])),
            ("$contains", json!(["abc", "b"])),
            ("$count", json!([1, 2])),
            (
                "$dateAddDays",
                json!({"value":{"__flektor_date":"2024-01-01"},"days":1}),
            ),
            (
                "$dateCompare",
                json!({
                    "left":{"__flektor_date":"2024-01-02"},
                    "right":{"__flektor_date":"2024-01-01"}
                }),
            ),
            (
                "$dateFormat",
                json!({"value":{"__flektor_date":"2024-01-01"},"format":"YYYYMMDD"}),
            ),
            (
                "$dateParse",
                json!({"value":"2024-01-01","format":"YYYY-MM-DD"}),
            ),
            ("$distinct", json!({"from":[1, 1]})),
            ("$eq", json!([1, 1])),
            ("$filter", json!({"from":[1, 2], "where":{"$gt":["@item", 1]}})),
            ("$find", json!({"from":[1, 2], "where":{"$gt":["@item", 1]}})),
            ("$gt", json!([2, 1])),
            ("$gte", json!([2, 2])),
            ("$if", json!([true, 1, 0])),
            ("$join", json!({"items":["a","b"],"separator":","})),
            ("$length", json!([1, 2])),
            ("$lower", json!("A")),
            ("$lt", json!([1, 2])),
            ("$lte", json!([2, 2])),
            ("$map", json!({"from":[1], "to":{"$sum":["@item", 1]}})),
            ("$math", json!({"formula":"a + 1", "vars":{"a":1}})),
            ("$max", json!([1, 2])),
            ("$merge", json!([{"a":1}, {"b":2}])),
            ("$min", json!([1, 2])),
            ("$neq", json!([1, 2])),
            ("$not", json!(false)),
            ("$now", json!([])),
            ("$pick", json!({"from":{"a":1}, "keys":["a"]})),
            ("$replace", json!(["a-b", "-", "_"])),
            ("$sha256", json!("abc")),
            ("$slice", json!({"from":[1, 2], "start":0, "count":1})),
            ("$sort", json!({"from":[2, 1]})),
            ("$sum", json!([1, 2])),
            ("$toDecimal", json!(1)),
            ("$toInt", json!(1.5)),
            ("$toNumber", json!(1)),
            ("$toString", json!(1)),
            ("$upper", json!("a")),
        ];
        let mut evaluated = Vec::with_capacity(smoke.len());
        for (operator, input) in smoke {
            let value = OperatorEvaluator::evaluate_operator(operator, &input, &e)
                .map_err(|_error| ScenarioError(format!("{operator}: {error}", error = "<redacted>")))?;
            evaluated.push(operator);
            if value.is_null() && matches!(operator, "$all" | "$any" | "$eq" | "$gt" | "$gte" | "$lt" | "$lte" | "$neq" | "$not") {
                return Err(ScenarioError(format!("{operator} returned null")));
            }
        }
        if evaluated.iter().any(|operator| OperatorCatalog::canonical_name(operator).as_deref() != Some(*operator)) {
            return Err(ScenarioError("operator catalog smoke matrix names an unknown operator".into()));
        }
        Ok(success(result))
    }
    .boxed()
}

fn collections() -> Future {
    async move {
        let environment = env();
        let e = environment.as_env();
        let items = json!([{"value":1},{"value":2},{"value":3}]);
        let result = json!({
            "filter": OperatorEvaluator::evaluate_operator("$filter", &json!({"from":items,"where":{"$gt":["@item.value",1]}}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "map": OperatorEvaluator::evaluate_operator("$map", &json!({"from":items,"to":{"$concat":["@item.value","x"]}}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "find": OperatorEvaluator::evaluate_operator("$find", &json!({"from":items,"where":{"$eq":["@item.value",2]}}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "distinct": OperatorEvaluator::evaluate_operator("$distinct", &json!({"from":[2,1,2]}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "sort": OperatorEvaluator::evaluate_operator("$sort", &json!({"from":[2,1]}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "slice": OperatorEvaluator::evaluate_operator("$slice", &json!({"from":[0,1,2],"start":1,"count":1}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "pick": OperatorEvaluator::evaluate_operator("$pick", &json!({"from":{"name":"Ada","role":"admin"},"keys":["role","missing"]}), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "contains": OperatorEvaluator::evaluate_operator("$contains", &json!(["flektor","lek"]), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "length": OperatorEvaluator::evaluate_operator("$length", &json!([1,2,3]), &e).map_err(|error| ScenarioError(error.to_string()))?,
        });
        if result["filter"] != json!([{"value":2},{"value":3}])
            || result["map"] != json!(["1x","2x","3x"])
            || result["find"] != json!({"value":2})
            || result["pick"] != json!({"role":"admin"})
            || result["length"] != json!(3)
        {
            return Err(ScenarioError(format!("collection output mismatch: {result}", result = "<redacted>")));
        }
        Ok(successful_case(result))
    }
    .boxed()
}

fn strings() -> Future {
    async move {
        let environment = env();
        let e = environment.as_env();
        let result = json!({
            "concat": OperatorEvaluator::evaluate_operator("$concat", &json!(["flektor","-",2]), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "upper": OperatorEvaluator::evaluate_operator("$upper", &json!("ok"), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "lower": OperatorEvaluator::evaluate_operator("$lower", &json!("OK"), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "replace": OperatorEvaluator::evaluate_operator("$replace", &json!(["a-b","-","_"]), &e).map_err(|error| ScenarioError(error.to_string()))?,
            "sha256": OperatorEvaluator::evaluate_operator("$sha256", &json!("abc"), &e).map_err(|error| ScenarioError(error.to_string()))?,
        });
        if result["concat"] != json!("flektor-2")
            || result["upper"] != json!("OK")
            || result["lower"] != json!("ok")
            || result["replace"] != json!("a_b")
            || result["sha256"].as_str().is_none_or(|value| value.len() != 64)
        {
            return Err(ScenarioError(format!("string output mismatch: {result}", result = "<redacted>")));
        }
        Ok(successful_case(result))
    }
    .boxed()
}

fn logic() -> Future {
    async move {
        let environment = env();
        let e = environment.as_env();
        let operators = [
            ("$all", json!([true, 1]), json!(true)),
            ("$any", json!([false, "ready"]), json!(true)),
            ("$not", json!(false), json!(true)),
            ("$eq", json!([1, 1.0]), json!(true)),
            ("$neq", json!([1, 2]), json!(true)),
            ("$lt", json!([1, 2]), json!(true)),
            ("$lte", json!([2, 2]), json!(true)),
            ("$gt", json!([3, 2]), json!(true)),
            ("$gte", json!([2, 2]), json!(true)),
            ("$if", json!([true, "yes", "no"]), json!("yes")),
            (
                "$coalesce",
                json!([null, "", "fallback"]),
                json!("fallback"),
            ),
            (
                "$merge",
                json!([{"a":1},{"b":2},{"a":3}]),
                json!({"a":3,"b":2}),
            ),
        ];
        let mut output = Map::new();
        for (operator, input, expected) in operators {
            let actual = OperatorEvaluator::evaluate_operator(operator, &input, &e)
                .map_err(|error| ScenarioError(error.to_string()))?;
            if actual != expected {
                return Err(ScenarioError(format!("{operator}: {actual} != {expected}")));
            }
            output.insert(operator.trim_start_matches('$').into(), actual);
        }
        Ok(success(Value::Object(output)))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn invalid_type() -> Future {
    async move {
        let environment = env();
        let e = environment.as_env();
        let error = OperatorEvaluator::evaluate_operator("$sum", &json!([1, "two"]), &e)
            .expect_err("mixed numeric/string input must fail");
        Ok(failed_case("expression_error", error.to_string()))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn depth_limit() -> Future {
    async move {
        let mut value = json!(true);
        for _ in 0..80 {
            value = json!({"$not": value});
        }
        let error = OperatorEvaluator::evaluate_operator("$not", &value, &env().as_env())
            .expect_err("deeply nested expression must fail");
        Ok(failed_case("expression_error", error.to_string()))
    }
    .boxed()
}

pub fn operator_catalog_names() -> Vec<&'static str> {
    OperatorCatalog::names().collect()
}
