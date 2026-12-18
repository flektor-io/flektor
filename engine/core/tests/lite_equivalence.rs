#![cfg(feature = "full")]

use flektor_core::expressions::{Environment, ExpressionResolver, LiteExpression, LiteValue};
use proptest::prelude::*;
use serde_json::json;

#[expect(
    clippy::expect_used,
    reason = "Generated JSON number fixtures are finite values representable by f64."
)]
fn lite_value(value: &serde_json::Value) -> LiteValue {
    match value {
        serde_json::Value::Null => LiteValue::Null,
        serde_json::Value::Bool(value) => LiteValue::Boolean(*value),
        serde_json::Value::Number(value) => {
            LiteValue::Number(value.as_f64().expect("generated JSON number is finite"))
        }
        serde_json::Value::String(value) => LiteValue::String(value.clone()),
        serde_json::Value::Array(values) => {
            LiteValue::Array(values.iter().map(lite_value).collect())
        }
        serde_json::Value::Object(values) => LiteValue::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), lite_value(value)))
                .collect(),
        ),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn lite_and_full_agree_on_generated_guard_expressions(
        left in -1000_i32..=1000,
        right in -1000_i32..=1000,
        enabled in any::<bool>(),
        items in prop::collection::vec(-100_i16..=100_i16, 0..8),
        label in "[a-z]{0,16}",
        operation in 0_u8..12,
    ) {
        // Arrange
        let item_count = items.len();
        let context = json!({"left": left, "right": right, "enabled": enabled, "items": items, "label": label});
        let event = json!({"left": right, "right": left, "enabled": !enabled, "label": label});
        let expression = match operation {
            0 => json!({"$eq": ["@context.left", "@event.right"]}),
            1 => json!({"$neq": ["@context.left", "@event.right"]}),
            2 => json!({"$lt": ["@context.left", "@context.right"]}),
            3 => json!({"$lte": ["@context.left", "@context.right"]}),
            4 => json!({"$gt": ["@context.left", "@context.right"]}),
            5 => json!({"$gte": ["@context.left", "@context.right"]}),
            6 => json!({"$all": ["@context.enabled", {"$eq": ["@context.left", "@event.right"]}]}),
            7 => json!({"$any": ["@context.enabled", {"$neq": ["@context.left", "@event.right"]}]}),
            8 => json!({"$not": "@context.enabled"}),
            9 => json!({"$eq": [{"$length": {"from": "@context.items"}}, item_count]}),
            10 => json!({"$eq": ["@context.label", "@event.label"]}),
            _ => json!({"$not": {"$all": ["@context.enabled", "@event.enabled"]}}),
        };
        let environment = Environment {
            context: context.clone(),
            event: event.clone(),
            ..Environment::default()
        };
        let lite_context = lite_value(&context);
        let lite_event = lite_value(&event);

        // Act
        let lite = LiteExpression::parse(lite_value(&expression))
            .expect("generated expression belongs to lite")
            .evaluate(&lite_context, &lite_event)
            .map_err(|error| error.to_string());
        let full = ExpressionResolver::evaluate(&expression, &environment.as_env())
            .map_err(|error| error.to_string());

        // Assert
        prop_assert_eq!(lite, full);
    }
}
