use crate::api::types::sha256_hex;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Returns a stable digest for a schema in Flektor's supported JSON Schema profile.
pub fn compatibility_digest(schema: &Map<String, Value>) -> Result<String, serde_json::Error> {
    let canonical = canonicalize(Value::Object(schema.clone()));
    let bytes = serde_json::to_vec(&canonical)?;
    Ok(format!(
        "sha256:flektor-json-schema-v2:{}",
        sha256_hex(&bytes)
    ))
}

/// Returns whether every instance accepted by `pinned` is also accepted by `live`.
///
/// This proof is deliberately conservative. Differences involving profile features whose
/// inclusion cannot be established structurally are considered incompatible.
pub fn accepts_all(pinned: &Map<String, Value>, live: &Map<String, Value>) -> bool {
    schema_value_accepts_all(
        &Value::Object(pinned.clone()),
        &Value::Object(live.clone()),
        0,
    )
}

fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .map(|(key, value)| (key, canonicalize(value)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize).collect()),
        scalar => scalar,
    }
}

fn schema_value_accepts_all(pinned: &Value, live: &Value, depth: usize) -> bool {
    if pinned == live {
        return true;
    }
    if depth > 64 {
        return false;
    }
    match (pinned, live) {
        (Value::Bool(false), _) => true,
        (Value::Bool(true), Value::Bool(true)) => true,
        (Value::Bool(true), Value::Object(live)) => live.keys().all(|keyword| {
            ["title", "description", "$comment", "examples"].contains(&keyword.as_str())
        }),
        (Value::Bool(true), _) => false,
        (Value::Object(_pinned), Value::Bool(true)) => true,
        (Value::Object(_), Value::Bool(false)) => false,
        (Value::Object(pinned), Value::Object(live)) => {
            object_schema_accepts_all(pinned, live, depth + 1)
        }
        _ => false,
    }
}

fn object_schema_accepts_all(
    pinned: &Map<String, Value>,
    live: &Map<String, Value>,
    depth: usize,
) -> bool {
    if !type_accepts_all(pinned.get("type"), live.get("type"))
        || !required_accepts_all(pinned.get("required"), live.get("required"))
        || !enum_accepts_all(pinned.get("enum"), live.get("enum"))
        || !const_accepts_all(pinned.get("const"), live.get("const"))
    {
        return false;
    }

    for (keyword, less_restrictive) in [
        ("minimum", true),
        ("maximum", false),
        ("minLength", true),
        ("maxLength", false),
        ("minItems", true),
        ("maxItems", false),
        ("minProperties", true),
        ("maxProperties", false),
    ] {
        if !numeric_constraint_accepts_all(pinned.get(keyword), live.get(keyword), less_restrictive)
        {
            return false;
        }
    }

    if !properties_accept_all(pinned, live, depth)
        || !additional_properties_accept_all(pinned, live, depth)
    {
        return false;
    }

    let structurally_checked = [
        "type",
        "required",
        "enum",
        "const",
        "minimum",
        "maximum",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "minProperties",
        "maxProperties",
        "properties",
        "additionalProperties",
    ];
    let annotations = ["title", "description", "$comment", "examples"];
    pinned.keys().chain(live.keys()).all(|keyword| {
        structurally_checked.contains(&keyword.as_str())
            || annotations.contains(&keyword.as_str())
            || pinned.get(keyword) == live.get(keyword)
    })
}

fn type_accepts_all(pinned: Option<&Value>, live: Option<&Value>) -> bool {
    let Some(live) = live else {
        return true;
    };
    let Some(pinned) = pinned else {
        return false;
    };
    let Some(pinned_types) = type_set(pinned) else {
        return false;
    };
    let Some(live_types) = type_set(live) else {
        return false;
    };
    pinned_types.iter().all(|pinned_type| {
        live_types.contains(pinned_type)
            || (*pinned_type == "integer" && live_types.contains(&"number"))
    })
}

fn type_set(value: &Value) -> Option<Vec<&str>> {
    match value {
        Value::String(value) => Some(vec![value]),
        Value::Array(values) => values.iter().map(Value::as_str).collect(),
        _ => None,
    }
}

fn required_accepts_all(pinned: Option<&Value>, live: Option<&Value>) -> bool {
    let live_required = live
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let pinned_required = pinned
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    live_required
        .iter()
        .all(|required| pinned_required.contains(required))
}

fn enum_accepts_all(pinned: Option<&Value>, live: Option<&Value>) -> bool {
    match (pinned, live) {
        (_, None) => true,
        (Some(Value::Array(pinned)), Some(Value::Array(live))) => {
            pinned.iter().all(|value| live.contains(value))
        }
        (None, Some(_)) => false,
        _ => false,
    }
}

fn const_accepts_all(pinned: Option<&Value>, live: Option<&Value>) -> bool {
    match (pinned, live) {
        (_, None) => true,
        (Some(pinned), Some(live)) => pinned == live,
        (None, Some(_)) => false,
    }
}

fn numeric_constraint_accepts_all(
    pinned: Option<&Value>,
    live: Option<&Value>,
    lower_bound: bool,
) -> bool {
    match (pinned, live) {
        (_, None) => true,
        (Some(pinned), Some(live)) => {
            let (Some(pinned), Some(live)) = (pinned.as_f64(), live.as_f64()) else {
                return false;
            };
            if lower_bound {
                live <= pinned
            } else {
                live >= pinned
            }
        }
        (None, Some(_)) => false,
    }
}

fn properties_accept_all(
    pinned: &Map<String, Value>,
    live: &Map<String, Value>,
    depth: usize,
) -> bool {
    let pinned_properties = pinned.get("properties").and_then(Value::as_object);
    let live_properties = live.get("properties").and_then(Value::as_object);

    if pinned.get("patternProperties") != live.get("patternProperties") {
        return false;
    }
    if pinned
        .get("patternProperties")
        .and_then(Value::as_object)
        .is_some_and(|patterns| !patterns.is_empty())
        && pinned_properties != live_properties
    {
        return false;
    }

    if let Some(pinned_properties) = pinned_properties {
        for (name, pinned_schema) in pinned_properties {
            let Some(live_schema) = live_properties
                .and_then(|properties| properties.get(name))
                .or_else(|| live.get("additionalProperties"))
            else {
                return false;
            };
            if !schema_value_accepts_all(pinned_schema, live_schema, depth + 1) {
                return false;
            }
        }
    }

    if let Some(live_properties) = live_properties {
        for (name, live_schema) in live_properties {
            if pinned_properties.is_some_and(|properties| properties.contains_key(name)) {
                continue;
            }
            match pinned.get("additionalProperties") {
                Some(Value::Bool(false)) => {}
                Some(pinned_schema) => {
                    if !schema_value_accepts_all(pinned_schema, live_schema, depth + 1) {
                        return false;
                    }
                }
                None => {
                    if !schema_value_accepts_all(&Value::Bool(true), live_schema, depth + 1) {
                        return false;
                    }
                }
            }
        }
    }
    true
}

fn additional_properties_accept_all(
    pinned: &Map<String, Value>,
    live: &Map<String, Value>,
    depth: usize,
) -> bool {
    match pinned.get("additionalProperties") {
        Some(Value::Bool(false)) => true,
        Some(pinned_schema) => match live.get("additionalProperties") {
            Some(live_schema) => schema_value_accepts_all(pinned_schema, live_schema, depth + 1),
            None => true,
        },
        None => matches!(
            live.get("additionalProperties"),
            Some(Value::Bool(true)) | None
        ),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::accepts_all;

    #[test]
    fn optional_property_is_compatible_when_old_schema_rejected_unknown_properties() {
        // Arrange
        let pinned = json!({
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
            "additionalProperties": false
        });
        let live = json!({
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "region": {"type": "string"}
            },
            "required": ["name"],
            "additionalProperties": false
        });

        // Act
        let compatible = accepts_all(
            pinned.as_object().expect("pinned schema"),
            live.as_object().expect("live schema"),
        );

        // Assert
        assert!(compatible);
    }

    #[test]
    fn schema_changes_are_compatible_only_when_all_pinned_instances_remain_accepted() {
        // Arrange
        let pinned = json!({
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "additionalProperties": false
        });
        let added_required = json!({
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "region": {"type": "string"}
            },
            "required": ["region"],
            "additionalProperties": false
        });
        let narrowed = json!({
            "type": "object",
            "properties": {"name": {"type": "integer"}},
            "additionalProperties": false
        });
        let added_optional_with_open_old_schema = json!({
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "region": {"type": "string"}
            }
        });
        let open_pinned = json!({
            "type": "object",
            "properties": {"name": {"type": "string"}}
        });
        let pinned = pinned.as_object().expect("pinned schema");

        // Act
        let required_is_compatible =
            accepts_all(pinned, added_required.as_object().expect("required schema"));
        let narrowing_is_compatible =
            accepts_all(pinned, narrowed.as_object().expect("narrowed schema"));
        let open_schema_addition_is_compatible = accepts_all(
            open_pinned.as_object().expect("open pinned schema"),
            added_optional_with_open_old_schema
                .as_object()
                .expect("optional schema"),
        );

        // Assert
        assert!(!required_is_compatible);
        assert!(!narrowing_is_compatible);
        assert!(!open_schema_addition_is_compatible);
    }

    #[test]
    fn removing_a_required_constraint_and_widening_a_type_are_compatible() {
        // Arrange
        let pinned = json!({
            "type": "object",
            "properties": {"count": {"type": "integer"}},
            "required": ["count"],
            "additionalProperties": false
        });
        let live = json!({
            "type": "object",
            "properties": {"count": {"type": ["integer", "string", "null"]}},
            "additionalProperties": false
        });

        // Act
        let compatible = accepts_all(
            pinned.as_object().expect("pinned schema"),
            live.as_object().expect("live schema"),
        );

        // Assert
        assert!(compatible);
    }
}
