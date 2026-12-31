//! Converts typed execution searches to and from the protocol JSON of the control service.

use serde_json::{Map, Value, json};

use flektor_contracts::ports::{
    VisibilityAttributeOperator, VisibilityAttributeValue, VisibilityCount, VisibilityFilter,
    VisibilityOrderDirection, VisibilityOrderKey, VisibilityQuery, VisibilityQueryPage,
};

use super::FlektorError;

/// The protocol JSON form of typed execution searches.
pub(super) struct VisibilityWire;

impl VisibilityWire {
    /// Builds the `QueryExecutions` request without its scope.
    pub(super) fn query_request(query: VisibilityQuery) -> Result<Value, FlektorError> {
        let key = match query.order.key {
            VisibilityOrderKey::StartedAt => "EXECUTION_ORDER_KEY_STARTED_AT",
            VisibilityOrderKey::UpdatedAt => "EXECUTION_ORDER_KEY_UPDATED_AT",
        };
        let direction = match query.order.direction {
            VisibilityOrderDirection::Ascending => "ORDER_DIRECTION_ASCENDING",
            VisibilityOrderDirection::Descending => "ORDER_DIRECTION_DESCENDING",
        };
        let mut request = json!({
            "filter": Self::filter(&query.filter)?,
            "order": {"key": key, "direction": direction},
            "pageSize": query.page_size,
        });
        if let Some(cursor) = query.cursor {
            request["cursor"] = Value::String(cursor);
        }
        Ok(request)
    }

    /// Encodes a filter without its empty terms, which the protocol does not accept as `null`.
    ///
    /// The protocol has no `failedNode` term. It stays in the request when it is set, so the Host
    /// rejects the search instead of ignoring the term.
    pub(super) fn filter(filter: &VisibilityFilter) -> Result<Value, FlektorError> {
        let mut encoded = Self::present_members(serde_json::to_value(filter)?);
        if !filter.attributes.is_empty() {
            let attributes = filter
                .attributes
                .iter()
                .map(|term| {
                    let operator = match term.operator {
                        VisibilityAttributeOperator::Equal => "ATTRIBUTE_OPERATOR_EQUAL",
                        VisibilityAttributeOperator::LessThan => "ATTRIBUTE_OPERATOR_LESS_THAN",
                        VisibilityAttributeOperator::LessThanOrEqual => {
                            "ATTRIBUTE_OPERATOR_LESS_THAN_OR_EQUAL"
                        }
                        VisibilityAttributeOperator::GreaterThan => {
                            "ATTRIBUTE_OPERATOR_GREATER_THAN"
                        }
                        VisibilityAttributeOperator::GreaterThanOrEqual => {
                            "ATTRIBUTE_OPERATOR_GREATER_THAN_OR_EQUAL"
                        }
                    };
                    let (member, value) = match &term.value {
                        VisibilityAttributeValue::Keyword(value) => ("keyword", json!(value)),
                        VisibilityAttributeValue::Integer(value) => ("integer", json!(value)),
                        VisibilityAttributeValue::Boolean(value) => ("boolean", json!(value)),
                        VisibilityAttributeValue::DateTime(value) => ("datetime", json!(value)),
                    };
                    let mut encoded = json!({"name": term.name, "operator": operator});
                    encoded[member] = value;
                    encoded
                })
                .collect();
            encoded.insert("attributes".to_owned(), Value::Array(attributes));
        }
        Ok(Value::Object(encoded))
    }

    /// Reads a `QueryExecutions` response, where an absent value is an empty string.
    pub(super) fn page(mut response: Value) -> Result<VisibilityQueryPage, FlektorError> {
        if let Some(page) = response.as_object_mut() {
            page.retain(|name, value| name != "nextCursor" || value.as_str() != Some(""));
            page.entry("executions").or_insert_with(|| json!([]));
            Self::read_consistency(page);
            if let Some(executions) = page.get_mut("executions").and_then(Value::as_array_mut) {
                for execution in executions.iter_mut().filter_map(Value::as_object_mut) {
                    execution.retain(|name, value| {
                        !matches!(
                            name.as_str(),
                            "pinnedBuildId"
                                | "startedAt"
                                | "finishedAt"
                                | "errorClass"
                                | "errorCode"
                        ) || value.as_str() != Some("")
                    });
                    Self::read_integer(execution, "revision");
                    execution
                        .entry("redactedAttributesJson")
                        .or_insert_with(|| json!("{}"));
                }
            }
        }
        Ok(serde_json::from_value(response)?)
    }

    /// Reads a `CountExecutions` response.
    pub(super) fn count(mut response: Value) -> Result<VisibilityCount, FlektorError> {
        if let Some(count) = response.as_object_mut() {
            count.entry("count").or_insert_with(|| json!(0));
            count.entry("atLeast").or_insert_with(|| json!(false));
            Self::read_integer(count, "count");
            Self::read_consistency(count);
        }
        Ok(serde_json::from_value(response)?)
    }

    fn read_consistency(response: &mut Map<String, Value>) {
        if let Some(consistency) = response
            .get_mut("consistency")
            .and_then(Value::as_object_mut)
        {
            for name in ["indexedThrough", "lagMs"] {
                consistency.entry(name).or_insert_with(|| json!(0));
                Self::read_integer(consistency, name);
            }
        }
    }

    /// Protocol JSON writes a 64-bit integer as a string.
    fn read_integer(object: &mut Map<String, Value>, name: &str) {
        if let Some(value) = object.get_mut(name)
            && let Some(number) = value
                .as_str()
                .and_then(|text| text.parse::<serde_json::Number>().ok())
        {
            *value = Value::Number(number);
        }
    }

    fn present_members(value: Value) -> Map<String, Value> {
        let Value::Object(members) = value else {
            return Map::new();
        };
        members
            .into_iter()
            .filter(|(_, value)| {
                !value.is_null() && value.as_array().is_none_or(|values| !values.is_empty())
            })
            .collect()
    }
}
