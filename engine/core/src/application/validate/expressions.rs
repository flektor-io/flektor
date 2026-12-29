#[cfg(feature = "decimal")]
use crate::expressions::Expr;
use crate::expressions::operators::weighted_pick_weight_total;
use crate::expressions::{
    AtReference, ExprPlan, MathEvaluator, OperatorCatalog, OperatorId, OperatorShape,
};
use flektor_contracts::domain::utils::MisspelledName;
use serde_json::Value;

pub(super) struct ExpressionSyntaxValidator;

impl ExpressionSyntaxValidator {
    pub(super) fn validate_map(
        map: &serde_json::Map<String, Value>,
        path: &str,
    ) -> Result<(), (String, String)> {
        if Self::is_operator_call(map) {
            return Self::validate_object(&Value::Object(map.clone()), path);
        }
        for (key, item) in map {
            Self::validate(item, &format!("{path}.{key}"))?;
        }
        Ok(())
    }

    pub(super) fn validate(value: &Value, path: &str) -> Result<(), (String, String)> {
        match value {
            Value::Object(object) => {
                if Self::is_operator_call(object) {
                    return Self::validate_object(value, path);
                }
                for (key, item) in object {
                    Self::validate(item, &format!("{path}.{key}"))?;
                }
                Ok(())
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    Self::validate(item, &format!("{path}[{index}]"))?;
                }
                Ok(())
            }
            Value::String(text) => {
                if AtReference::is_at_reference(text)
                    && let Err(err) = AtReference::parse(text)
                {
                    return Err((path.to_string(), format!("{path}: {err}")));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Returns whether an object calls an operator, known or not.
    ///
    /// The expression compiler reads every single-key object with a `$` key as a call.
    fn is_operator_call(map: &serde_json::Map<String, Value>) -> bool {
        map.len() == 1 && map.keys().all(|key| key.starts_with('$'))
    }

    fn validate_object(value: &Value, path: &str) -> Result<(), (String, String)> {
        let Some(object) = value.as_object() else {
            return Err(Self::not_an_expression(path));
        };
        if object.len() != 1 {
            return Err(Self::not_an_expression(path));
        }
        let Some((operator, raw)) = object.iter().next() else {
            return Err(Self::not_an_expression(path));
        };
        let Some(descriptor) = OperatorCatalog::lookup(operator) else {
            let hint = MisspelledName(operator).hint(OperatorCatalog::names());
            return Err((
                path.to_string(),
                format!("{path} uses unknown expression operator \"{operator}\"{hint}"),
            ));
        };

        match descriptor.shape {
            OperatorShape::VariadicArray => {
                let items = Self::non_empty_array(raw).ok_or_else(|| {
                    (
                        path.to_string(),
                        format!("{path}.{operator} must be a non-empty array"),
                    )
                })?;
                Self::recurse(items, path, operator)
            }
            OperatorShape::FixedArray(len) => {
                let items = Self::array_of_len(raw, len).ok_or_else(|| {
                    (
                        path.to_string(),
                        format!("{path}.{operator} must be an array with exactly {len} items"),
                    )
                })?;
                Self::recurse(items, path, operator)
            }
            OperatorShape::Unary => Self::validate(raw, &format!("{path}.{operator}")),
            OperatorShape::Formula => {
                #[cfg(feature = "decimal")]
                if operator.eq_ignore_ascii_case("$decimal") {
                    Expr::compile(value).map_err(|error| {
                        (path.to_string(), format!("{path}.{operator}: {error}"))
                    })?;
                } else {
                    MathEvaluator::validate(raw)
                        .map_err(|err| (path.to_string(), format!("{path}.{operator}: {err}")))?;
                }
                #[cfg(not(feature = "decimal"))]
                MathEvaluator::validate(raw)
                    .map_err(|err| (path.to_string(), format!("{path}.{operator}: {err}")))?;
                if let Some(vars) = raw.as_object().and_then(|map| map.get("vars")) {
                    Self::validate(vars, &format!("{path}.{operator}.vars"))?;
                }
                Ok(())
            }
            OperatorShape::Object { required, .. } => {
                let map = raw.as_object().ok_or_else(|| {
                    (
                        path.to_string(),
                        format!("{path}.{operator} must be an object"),
                    )
                })?;
                for key in required {
                    let value = map.get(*key).ok_or_else(|| {
                        (
                            path.to_string(),
                            format!("{path}.{operator} requires \"{key}\""),
                        )
                    })?;
                    Self::validate(value, &format!("{path}.{operator}.{key}"))?;
                }
                if descriptor.id == OperatorId::WeightedPick
                    && let Some(choices) = map.get("choices").and_then(Value::as_array)
                    && let Err(issue) = weighted_pick_weight_total(choices)
                {
                    return Err((
                        format!("{path}.{operator}.choices"),
                        format!("{path}.{operator}.choices {issue}"),
                    ));
                }
                Ok(())
            }
            OperatorShape::Aggregate => {
                let Some(map) = raw.as_object() else {
                    return Self::validate(raw, &format!("{path}.{operator}"));
                };
                let from = map.get("from").ok_or_else(|| {
                    (
                        path.to_string(),
                        format!("{path}.{operator} requires \"from\""),
                    )
                })?;
                Self::validate(from, &format!("{path}.{operator}.from"))?;
                for key in ["where", "select"] {
                    if let Some(value) = map.get(key) {
                        Self::validate(value, &format!("{path}.{operator}.{key}"))?;
                    }
                }
                Ok(())
            }
        }?;
        ExprPlan::compile(value)
            .map_err(|error| (path.to_string(), format!("{path}.{operator}: {error}")))?;
        Ok(())
    }

    fn recurse(items: &[Value], path: &str, operator: &str) -> Result<(), (String, String)> {
        for (index, item) in items.iter().enumerate() {
            Self::validate(item, &format!("{path}.{operator}[{index}]"))?;
        }
        Ok(())
    }

    fn non_empty_array(raw: &Value) -> Option<&[Value]> {
        match raw {
            Value::Array(items) if !items.is_empty() => Some(items.as_slice()),
            _ => None,
        }
    }

    fn array_of_len(raw: &Value, len: usize) -> Option<&[Value]> {
        match raw {
            Value::Array(items) if items.len() == len => Some(items.as_slice()),
            _ => None,
        }
    }

    fn not_an_expression(path: &str) -> (String, String) {
        (
            path.to_string(),
            format!("{path} is not a valid expression object"),
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::validate::expressions::ExpressionSyntaxValidator;
    use serde_json::{Value, json};

    fn check(value: &Value) -> Result<(), (String, String)> {
        ExpressionSyntaxValidator::validate(value, "input")
    }

    #[test]
    fn literal_weighted_pick_choices_are_validated_during_authoring() {
        let valid = json!({
            "$weightedPick": {
                "value": "@event.key",
                "salt": "experiment",
                "choices": [["control", 80], ["challenger", 20]]
            }
        });
        let computed = json!({
            "$weightedPick": {
                "value": "@event.key",
                "salt": "experiment",
                "choices": [["control", "@event.controlWeight"], ["challenger", 20]]
            }
        });
        let invalid = json!({
            "$weightedPick": {
                "value": "@event.key",
                "salt": "experiment",
                "choices": [["control", 0]]
            }
        });

        assert!(check(&valid).is_ok());
        assert!(check(&computed).is_ok());
        assert_eq!(
            check(&invalid)
                .expect_err("zero-sum choices fail during authoring")
                .0,
            "input.$weightedPick.choices"
        );
    }

    #[cfg(feature = "decimal")]
    #[test]
    fn decimal_formulas_are_validated_offline_during_expression_validation() {
        let valid = json!({
            "$decimal": {
                "formula": "amount * rate",
                "vars": {"amount": "@event.amount", "rate": "0.125"},
                "precision": 34,
                "rounding": "HALF_EVEN"
            }
        });
        let invalid = json!({
            "$decimal": {"formula": "sin(amount)", "vars": {"amount": 2}}
        });

        assert!(check(&valid).is_ok());
        assert!(check(&invalid).is_err());
    }

    #[test]
    fn the_aggregation_operators_validate_now_that_the_catalog_is_shared() {
        // Arrange
        let inputs = [
            json!({"$sum": {"from": "@event.items"}}),
            json!({"$count": "@event.items"}),
            json!({"$avg": {"from": "@event.items", "select": "@item.total"}}),
            json!({"$sort": {"from": "@event.items"}}),
            json!({"$slice": {"from": "@event.items", "count": 3}}),
            json!({"$sum": {"where": true}}),
        ];
        // Act
        let results = inputs.iter().map(check).collect::<Vec<_>>();
        // Assert
        assert!(results[..5].iter().all(Result::is_ok));
        assert!(results[5].is_err(), "un agregado sin from debe rechazarse");
    }

    #[test]
    fn arity_table_matches_the_go_switch() {
        // Arrange
        let inputs = [
            json!({"$eq": [1, 2]}),
            json!({"$eq": [1]}),
            json!({"$eq": [1, 2, 3]}),
            json!({"$if": [true, 1, 2]}),
            json!({"$if": [true, 1]}),
            json!({"$replace": ["a", "b", "c"]}),
            json!({"$replace": ["a", "b"]}),
            json!({"$contains": ["abc", "b"]}),
            json!({"$contains": ["abc"]}),
            json!({"$merge": [{"a": 1}]}),
            json!({"$merge": []}),
            json!({"$concat": ["a", "b", "c"]}),
            json!({"$all": []}),
        ];
        let unary = [
            "$not",
            "$toNumber",
            "$sha256",
            "$toString",
            "$toInt",
            "$toDecimal",
            "$upper",
            "$lower",
        ];
        // Act
        let results = inputs.iter().map(check).collect::<Vec<_>>();
        let unary_results = unary
            .into_iter()
            .map(|operator| check(&json!({operator: "@event.value"})))
            .collect::<Vec<_>>();
        // Assert
        assert!(results.iter().enumerate().all(|(index, result)| {
            if [0, 3, 5, 7, 9, 11].contains(&index) {
                result.is_ok()
            } else {
                result.is_err()
            }
        }));
        assert!(unary_results.iter().all(Result::is_ok));
    }

    #[test]
    fn an_unknown_operator_is_rejected_with_the_closest_name() {
        // Arrange
        let input = json!({"rows": [{"$upperr": "@event.name"}], "$two": 1});

        // Act
        let result = check(&input);

        // Assert
        let (path, message) = result.expect_err("unknown operator");
        assert_eq!(path, "input.rows[0]");
        assert!(
            message.contains("\"$upperr\" (did you mean \"$upper\"?)"),
            "{message}"
        );
    }

    #[test]
    fn operator_keys_are_case_insensitive_like_the_evaluator() {
        // Arrange
        let inputs = [
            json!({"$toNumber": "@event.n"}),
            json!({"$tonumber": "@event.n"}),
            json!({"$ALL": [true, false]}),
        ];
        // Act
        let results = inputs.iter().map(check).collect::<Vec<_>>();
        // Assert
        assert!(results.iter().all(Result::is_ok));
    }

    #[test]
    fn an_object_with_two_operator_keys_is_not_an_expression() {
        // Arrange
        let input = json!({"$eq": [1, 2], "extra": 1});
        // Act
        let result = check(&input);
        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn nested_expressions_report_the_inner_path() {
        // Arrange
        let input = json!({"$all": [{"$eq": [1]}]});
        // Act
        let err = check(&input).expect_err("should reject");
        // Assert
        assert_eq!(err.0, "input.$all[0]");
    }

    #[test]
    fn at_references_are_checked_wherever_they_appear() {
        // Arrange
        let inputs = [
            json!({"url": "@event.url"}),
            json!({"url": "@node.Fetch.output.id"}),
            json!({"nested": {"list": ["@"]}}),
        ];
        // Act
        let results = inputs.iter().map(check).collect::<Vec<_>>();
        // Assert
        assert!(results[0].is_ok());
        assert!(results[1].is_ok());
        assert_eq!(results[2].as_ref().unwrap_err().0, "input.nested.list[0]");
    }

    #[test]
    fn plain_data_never_fails() {
        // Arrange
        let input = json!({"a": 1, "b": [true, null, "text"]});
        // Act
        let result = check(&input);
        // Assert
        assert!(result.is_ok());
    }
}
