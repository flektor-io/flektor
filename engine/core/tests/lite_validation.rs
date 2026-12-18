use flektor_core::expressions::{LiteExpression, LiteValue};
use serde_json::{Value, json};

#[expect(
    clippy::expect_used,
    reason = "JSON number fixtures are finite values representable by f64."
)]
fn lite_value(value: &Value) -> LiteValue {
    match value {
        Value::Null => LiteValue::Null,
        Value::Bool(value) => LiteValue::Boolean(*value),
        Value::Number(value) => LiteValue::Number(value.as_f64().expect("test number is finite")),
        Value::String(value) => LiteValue::String(value.clone()),
        Value::Array(values) => LiteValue::Array(values.iter().map(lite_value).collect()),
        Value::Object(values) => LiteValue::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), lite_value(value)))
                .collect(),
        ),
    }
}

#[test]
fn lite_names_regex_as_an_unsupported_construction() {
    // Arrange
    let expression: Value = json!({"$matches": ["@event.name", "^Flektor$"]});

    // Act
    let error =
        LiteExpression::parse(lite_value(&expression)).expect_err("regex is outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "regex operators such as $matches are unsupported by expression-lite"
    );
}

#[test]
fn lite_names_date_expressions_as_an_unsupported_construction() {
    // Arrange
    let expression: Value = json!({"$dateAddDays": ["@event.date", 1]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("date expressions are outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "date expressions are unsupported by expression-lite"
    );
}

#[test]
fn lite_names_extended_arithmetic_as_an_unsupported_construction() {
    // Arrange
    let expression: Value = json!({"$sum": ["@event.amount"]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("extended arithmetic is outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "extended arithmetic and aggregates are unsupported by expression-lite"
    );
}

#[test]
fn lite_names_membership_as_an_unsupported_construction() {
    // Arrange
    let expression: Value = json!({"$in": ["@event.status", ["ready"]]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("membership is outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "the $in operator is unsupported by expression-lite"
    );
}

#[test]
fn lite_names_unknown_operators_as_unsupported_constructions() {
    // Arrange
    let expression: Value = json!({"$unknown": ["@event.value"]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("unknown operators are outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "this operator is unsupported by expression-lite"
    );
}

#[test]
fn lite_names_secret_references_as_an_unsupported_construction() {
    // Arrange
    let expression: Value = json!({"$eq": ["@secret.paymentKey", "configured"]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("secret references are outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "secret references are unsupported by expression-lite"
    );
}

#[test]
fn lite_names_other_reference_roots_as_an_unsupported_construction() {
    // Arrange
    let expression: Value = json!({"$eq": ["@variables.mode", "fast"]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("variables are outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "non-context/event references are unsupported by expression-lite"
    );
}

#[test]
#[cfg(feature = "lite-composite")]
fn lite_names_references_nested_in_literals_as_unsupported() {
    // Arrange
    let expression: Value = json!({"$eq": [{"value": "@event.value"}, {"value": "@event.value"}]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("nested references are outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "references nested in JSON literals are unsupported by expression-lite"
    );
}

#[test]
#[cfg(feature = "lite-composite")]
fn lite_names_operators_nested_in_literals_as_unsupported() {
    // Arrange
    let expression: Value = json!({"$eq": [{"value": {"$gte": [1, 1]}}, {"value": 1}]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("nested operators in literals are outside the subset");

    // Assert
    assert_eq!(
        error.to_string(),
        "operators nested in JSON literals are unsupported by expression-lite"
    );
}

#[test]
fn lite_names_bracket_paths_as_an_unsupported_construction() {
    // Arrange
    let expression: Value = json!({"$eq": ["@event.items[0]", 1]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("bracket path syntax is outside lite");

    // Assert
    assert_eq!(
        error.to_string(),
        "bracket path segments are unsupported by expression-lite"
    );
}

#[test]
fn lite_rejects_string_length_without_expanding_full_semantics() {
    // Arrange
    let expression: Value = json!({"$length": "Flektor"});

    // Act
    let result = LiteExpression::parse(lite_value(&expression));

    // Assert
    #[cfg(feature = "lite-composite")]
    assert!(result.is_err());
    #[cfg(not(feature = "lite-composite"))]
    assert_eq!(
        result
            .expect_err("array lengths require the composite feature")
            .to_string(),
        "the $length operator requires the lite-composite feature"
    );
}

#[cfg(not(feature = "lite-composite"))]
#[test]
fn lite_core_names_composite_equality_as_a_feature_requirement() {
    // Arrange
    let expression: Value = json!({"$eq": [[1], [1]]});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("composite equality is outside the small feature");

    // Assert
    assert_eq!(
        error.to_string(),
        "composite comparisons require the lite-composite feature"
    );
}

#[cfg(not(feature = "lite-composite"))]
#[test]
fn lite_core_names_composite_literals_as_a_feature_requirement() {
    // Arrange
    let expression: Value = json!({"value": 1});

    // Act
    let error = LiteExpression::parse(lite_value(&expression))
        .expect_err("composite literals require the composite feature");

    // Assert
    assert_eq!(
        error.to_string(),
        "composite JSON literals require the lite-composite feature"
    );
}

#[cfg(feature = "lite-composite")]
#[test]
fn lite_composite_feature_compares_json_objects_structurally() {
    // Arrange
    let expression: Value = json!({"$eq": [{"a": 1, "b": 2}, {"b": 2, "a": 1}]});
    let context = LiteValue::Null;
    let event = LiteValue::Null;

    // Act
    let result = LiteExpression::parse(lite_value(&expression))
        .expect("composite equality belongs to the optional feature")
        .evaluate(&context, &event);

    // Assert
    assert_eq!(result, Ok(true));
}

#[cfg(feature = "lite-composite")]
#[test]
fn lite_composite_feature_compares_nested_json_arrays() {
    // Arrange
    let expression: Value = json!({"$eq": [[1, {"value": 2}], [1.0, {"value": 2}]]});
    let context = LiteValue::Null;
    let event = LiteValue::Null;

    // Act
    let result = LiteExpression::parse(lite_value(&expression))
        .expect("composite equality belongs to the optional feature")
        .evaluate(&context, &event);

    // Assert
    assert_eq!(result, Ok(true));
}
