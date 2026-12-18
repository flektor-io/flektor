use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;
use crate::domain::utils::JsonOps;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap as CollectionsHashMap;

pub struct OperatorInput;

impl OperatorInput {
    pub fn config_map<T: Serialize>(value: T) -> Result<JsonMap, CoreError> {
        let raw = serde_json::to_value(value).map_err(|_err| CoreError::Message {
            message: format!("encode operator config: {err}", err = "<redacted>"),
        })?;
        match raw {
            Value::Object(map) => Ok(map),
            _other => Err(CoreError::Message {
                message: format!(
                    "decode operator config: expected object, got {other}",
                    other = "<redacted>"
                ),
            }),
        }
    }

    pub fn map_value(raw: &Value) -> Option<JsonMap> {
        raw.as_object().cloned()
    }

    pub fn bool_value(raw: &Value) -> bool {
        raw.as_bool().unwrap_or(false)
    }

    pub fn any_slice(raw: &Value) -> Option<Vec<Value>> {
        match raw {
            Value::Array(items) => Some(items.clone()),
            _ => None,
        }
    }

    pub fn resource_name(input: &JsonMap) -> Result<Option<String>, CoreError> {
        JsonOps::resource_name(input)
    }

    pub fn json_string(value: &Value) -> String {
        match value {
            Value::String(value) => value.clone(),
            other => other.to_string(),
        }
    }

    pub fn string_map(value: &Value) -> CollectionsHashMap<String, String> {
        value
            .as_object()
            .into_iter()
            .flat_map(|object| object.iter())
            .map(|(key, value)| (key.clone(), Self::json_string(value)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::CoreError;
    use crate::operators::helpers::OperatorInput;
    use serde_json::json;

    #[test]
    fn helper_conversions_preserve_objects_arrays_and_boolean_defaults() {
        // Arrange
        let object = json!({"key": "value"});
        let array = json!([1, 2]);

        let encoded = OperatorInput::config_map(serde_json::json!({"enabled": true})).unwrap();
        let object_map = OperatorInput::map_value(&object);
        let non_object = OperatorInput::map_value(&array);
        let values = OperatorInput::any_slice(&array);
        // Act
        let non_array = OperatorInput::any_slice(&object);

        // Assert
        assert_eq!(encoded.get("enabled"), Some(&json!(true)));
        assert_eq!(
            object_map,
            Some(serde_json::Map::from_iter([("key".into(), json!("value"))]))
        );
        assert_eq!(non_object, None);
        assert_eq!(values, Some(vec![json!(1), json!(2)]));
        assert_eq!(non_array, None);
        assert!(OperatorInput::bool_value(&json!(true)));
        assert!(!OperatorInput::bool_value(&json!("true")));
        let resource = serde_json::Map::from_iter([("resource".into(), json!("payload"))]);
        assert_eq!(
            OperatorInput::resource_name(&resource).unwrap().as_deref(),
            Some("payload")
        );
    }

    #[test]
    fn config_map_rejects_non_object_serialized_values() {
        // Arrange
        let value = vec![1, 2, 3];

        // Act
        let result = OperatorInput::config_map(value);

        // Assert
        let error = result.unwrap_err();
        let CoreError::Message { message } = &error else {
            panic!("invalid configuration is a message error");
        };
        assert!(message.contains("expected object"));
        assert_eq!(error.to_string(), "<redacted>");
    }
}
