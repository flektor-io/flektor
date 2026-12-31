//! Rewrites execution searches from the JSON form of the SDKs to protocol JSON.

use serde_json::Value;

/// Rewrites the body of a search before the strict protocol JSON validation.
///
/// The SDKs send order and operator names without the enum prefix, absent filter terms as `null`,
/// and attribute values inside a `value` member. Other methods are returned as they are.
pub(super) fn canonical_search_request(path: &str, mut value: Value) -> Value {
    if !path.ends_with("/QueryExecutions") && !path.ends_with("/CountExecutions") {
        return value;
    }
    if let Some(order) = value.get_mut("order").and_then(Value::as_object_mut) {
        for (member, name) in order {
            let proto = match (member.as_str(), name.as_str()) {
                ("key", Some("updatedAt")) => "EXECUTION_ORDER_KEY_UPDATED_AT",
                ("key", Some("startedAt")) => "EXECUTION_ORDER_KEY_STARTED_AT",
                ("direction", Some("ascending")) => "ORDER_DIRECTION_ASCENDING",
                ("direction", Some("descending")) => "ORDER_DIRECTION_DESCENDING",
                _ => continue,
            };
            *name = Value::String(proto.to_owned());
        }
    }
    if let Some(filter) = value.get_mut("filter").and_then(Value::as_object_mut) {
        // A `null` term is an absent one. The protocol has no `failedNode` term, so a set one is
        // still rejected.
        filter.retain(|_, term| !term.is_null());
        if let Some(terms) = filter.get_mut("attributes").and_then(Value::as_array_mut) {
            terms.iter_mut().for_each(canonical_attribute_term);
        }
    }
    value
}

fn canonical_attribute_term(term: &mut Value) {
    let Some(term) = term.as_object_mut() else {
        return;
    };
    let operator = match term.get("operator").and_then(Value::as_str) {
        Some("equal") => Some("ATTRIBUTE_OPERATOR_EQUAL"),
        Some("less_than") => Some("ATTRIBUTE_OPERATOR_LESS_THAN"),
        Some("less_than_or_equal") => Some("ATTRIBUTE_OPERATOR_LESS_THAN_OR_EQUAL"),
        Some("greater_than") => Some("ATTRIBUTE_OPERATOR_GREATER_THAN"),
        Some("greater_than_or_equal") => Some("ATTRIBUTE_OPERATOR_GREATER_THAN_OR_EQUAL"),
        _ => None,
    };
    if let Some(operator) = operator {
        term.insert("operator".to_owned(), Value::String(operator.to_owned()));
    }
    if let Some(Value::Object(typed)) = term.get("value").cloned() {
        term.remove("value");
        for (kind, value) in typed {
            let member = if kind == "date_time" {
                "datetime".to_owned()
            } else {
                kind
            };
            term.insert(member, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use serde_json::json;

    use super::canonical_search_request;
    use crate::transport_impl::connect_json::proto_json::validate_request;

    const QUERY: &str = "/flektor.control.v1.ControlService/QueryExecutions";

    #[test]
    fn a_search_in_the_sdk_json_form_passes_the_protocol_validation() {
        // Arrange
        let request = json!({
            "scope": {"organization": "org", "project": "project", "environment": "test"},
            "filter": {
                "statuses": ["running"],
                "failedNode": null,
                "startedAt": null,
                "attributes": [{"name": "region", "operator": "equal", "value": {"keyword": "eu"}}]
            },
            "order": {"key": "startedAt", "direction": "ascending"},
            "pageSize": 25
        });

        // Act
        let canonical = canonical_search_request(QUERY, request);

        // Assert
        assert_eq!(
            validate_request(QUERY, &canonical),
            Ok::<_, (StatusCode, String)>(())
        );
        assert_eq!(canonical["filter"]["attributes"][0]["keyword"], "eu");
        assert_eq!(canonical["filter"].get("startedAt"), None);
    }
}
