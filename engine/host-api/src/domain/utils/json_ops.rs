use serde_json::Value;
use std::collections::HashMap;

use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;

pub struct JsonOps;

impl JsonOps {
    pub fn json_string(value: &Value) -> String {
        match value {
            Value::Null => "null".to_string(),
            Value::Bool(flag) => flag.to_string(),
            Value::Number(number) => number.to_string(),
            Value::String(text) => text.clone(),
            other => other.to_string(),
        }
    }

    pub fn string_map(raw: &Value) -> HashMap<String, String> {
        let mut values = HashMap::new();
        if let Some(input) = raw.as_object() {
            for (key, value) in input {
                values.insert(key.clone(), JsonOps::json_string(value));
            }
        }
        values
    }

    pub fn string_map_opt(raw: Option<&Value>) -> HashMap<String, String> {
        raw.map(JsonOps::string_map).unwrap_or_default()
    }

    pub fn nested_map(raw: Option<&Value>) -> HashMap<String, JsonMap> {
        let mut result = HashMap::new();
        let Some(Value::Object(values)) = raw else {
            return result;
        };
        for (key, value) in values {
            if let Value::Object(item) = value {
                result.insert(key.clone(), item.clone());
            }
        }
        result
    }

    pub fn object_map(raw: Option<&Value>) -> JsonMap {
        match raw {
            Some(Value::Object(map)) => map.clone(),
            _ => JsonMap::new(),
        }
    }

    pub fn resource_name(input: &JsonMap) -> Result<Option<String>, CoreError> {
        let Some(raw) = input.get("resource") else {
            return Ok(None);
        };
        let Some(value) = raw.as_str() else {
            return Err(CoreError::Message {
                message: "resource must be a non-empty string".into(),
            });
        };
        let value = value.trim();
        if value.is_empty() {
            return Err(CoreError::Message {
                message: "resource must be a non-empty string".into(),
            });
        }
        Ok(Some(value.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::{JsonMap, JsonOps};
    use serde_json::json;

    #[test]
    fn json_string_renders_every_scalar_and_falls_back_to_json_for_containers() {
        // Arrange
        let cases = [
            (json!(null), "null"),
            (json!(true), "true"),
            (json!(12), "12"),
            (json!("texto"), "texto"),
            (json!([1, 2]), "[1,2]"),
            (json!({"a": 1}), "{\"a\":1}"),
        ];

        // Act
        let rendered: Vec<String> = cases
            .iter()
            .map(|(value, _)| JsonOps::json_string(value))
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(rendered) {
            assert_eq!(&actual, expected);
        }
    }

    #[test]
    fn string_map_renders_every_entry_and_ignores_non_objects() {
        // Arrange
        let object = json!({"a": 1, "b": "x"});
        let array = json!([1, 2]);

        // Act
        let from_object = JsonOps::string_map(&object);
        let from_array = JsonOps::string_map(&array);

        // Assert
        assert_eq!(from_object.get("a").map(String::as_str), Some("1"));
        assert_eq!(from_object.get("b").map(String::as_str), Some("x"));
        assert!(from_array.is_empty());
    }

    #[test]
    fn string_map_opt_defaults_to_an_empty_map() {
        // Arrange
        let present = json!({"a": true});

        // Act
        let some = JsonOps::string_map_opt(Some(&present));
        let none = JsonOps::string_map_opt(None);

        // Assert
        assert_eq!(some.get("a").map(String::as_str), Some("true"));
        assert!(none.is_empty());
    }

    #[test]
    fn nested_map_keeps_only_object_values() {
        // Arrange
        let raw = json!({"kept": {"x": 1}, "dropped": 3});

        // Act
        let nested = JsonOps::nested_map(Some(&raw));
        let from_none = JsonOps::nested_map(None);
        let from_array = JsonOps::nested_map(Some(&json!([])));

        // Assert
        assert_eq!(nested.len(), 1);
        assert!(nested.contains_key("kept"));
        assert!(from_none.is_empty());
        assert!(from_array.is_empty());
    }

    #[test]
    fn object_map_returns_the_object_or_an_empty_map() {
        // Arrange
        let object = json!({"a": 1});

        // Act
        let from_object = JsonOps::object_map(Some(&object));
        let from_scalar = JsonOps::object_map(Some(&json!(1)));
        let from_none = JsonOps::object_map(None);

        // Assert
        assert_eq!(from_object.len(), 1);
        assert!(from_scalar.is_empty());
        assert!(from_none.is_empty());
    }

    #[test]
    fn resource_name_trims_the_value_and_reports_a_missing_key_as_none() {
        // Arrange
        let present = JsonMap::from_iter([("resource".to_string(), json!("  users  "))]);
        let missing = JsonMap::new();

        // Act
        let found = JsonOps::resource_name(&present).expect("valid resource");
        let absent = JsonOps::resource_name(&missing).expect("no resource");

        // Assert
        assert_eq!(found.as_deref(), Some("users"));
        assert_eq!(absent, None);
    }

    #[test]
    fn resource_name_rejects_a_non_string_or_blank_value() {
        // Arrange
        let numeric = JsonMap::from_iter([("resource".to_string(), json!(3))]);
        let blank = JsonMap::from_iter([("resource".to_string(), json!("   "))]);

        // Act
        let numeric_result = JsonOps::resource_name(&numeric);
        let blank_result = JsonOps::resource_name(&blank);

        // Assert
        assert!(numeric_result.is_err());
        assert!(blank_result.is_err());
    }
}
