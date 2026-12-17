//! Predicate and outcome-coverage analysis for authored workflow edges.

use crate::domain::utils::JsonMap;
use crate::domain::workflow::{AnyEndpoints, EdgeOutcome, EdgeSelection, Endpoint};
use serde_json::Value;

pub(super) fn weighted_group(group: &AnyEndpoints) -> bool {
    group.select == Some(EdgeSelection::Weighted)
        || (group.select.is_none()
            && !group.any.is_empty()
            && group
                .any
                .iter()
                .all(|child| matches!(child, Endpoint::Reference(reference) if reference.weight.is_some())))
}

pub(super) fn contains_weight(endpoint: &Endpoint) -> bool {
    match endpoint {
        Endpoint::Node(_) => false,
        Endpoint::Reference(reference) => reference.weight.is_some(),
        Endpoint::All(group) => group.all.iter().any(contains_weight),
        Endpoint::Any(group) => group.any.iter().any(contains_weight),
    }
}

pub(super) fn endpoint_has_when(endpoint: &Endpoint) -> bool {
    match endpoint {
        Endpoint::Node(_) => false,
        Endpoint::Reference(reference) => reference.when.is_some(),
        Endpoint::All(group) => group.all.iter().any(endpoint_has_when),
        Endpoint::Any(group) => group.any.iter().any(endpoint_has_when),
    }
}

pub(super) fn endpoint_menu_arm(
    endpoint: &Endpoint,
    default_on: Option<EdgeOutcome>,
) -> Option<(EdgeOutcome, Option<serde_json::Map<String, Value>>)> {
    match endpoint {
        Endpoint::Node(_) => Some((default_on.unwrap_or(EdgeOutcome::Succeeded), None)),
        Endpoint::Reference(reference) => Some((
            reference
                .on
                .or(default_on)
                .unwrap_or(EdgeOutcome::Succeeded),
            reference.when.clone(),
        )),
        Endpoint::All(_) | Endpoint::Any(_) => None,
    }
}

pub(super) fn collect_let_references(value: &Value, output: &mut Vec<String>) {
    match value {
        Value::String(reference) => {
            if let Some(name) = reference
                .strip_prefix("@let.")
                .or_else(|| reference.strip_prefix("@lets."))
                .filter(|name| !name.is_empty())
            {
                output.push(name.to_string());
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_let_references(value, output);
            }
        }
        Value::Object(object) => {
            for value in object.values() {
                collect_let_references(value, output);
            }
        }
        _ => {}
    }
}

pub(super) fn predicates_overlap(
    left: Option<&serde_json::Map<String, Value>>,
    right: Option<&serde_json::Map<String, Value>>,
) -> bool {
    let (Some(left), Some(right)) = (left, right) else {
        return true;
    };
    if left == right {
        return true;
    }
    if let Some(Value::Object(negated)) = left.get("$not")
        && predicates_overlap(Some(negated), Some(right))
    {
        return false;
    }
    if let Some(Value::Object(negated)) = right.get("$not")
        && predicates_overlap(Some(left), Some(negated))
    {
        return false;
    }
    if let (Some(left), Some(right)) = (simple_equality(left), simple_equality(right)) {
        return left.0 != right.0 || left.1 == right.1;
    }
    if let (Some(left), Some(right)) = (numeric_constraint(left), numeric_constraint(right))
        && left.0 == right.0
    {
        return numeric_constraints_overlap(left.1, right.1);
    }
    if let Some(children) = conjunction(left) {
        return children
            .iter()
            .all(|child| predicates_overlap(Some(child), Some(right)));
    }
    if let Some(children) = conjunction(right) {
        return children
            .iter()
            .all(|child| predicates_overlap(Some(left), Some(child)));
    }
    if let Some(children) = disjunction(left) {
        return children
            .iter()
            .any(|child| predicates_overlap(Some(child), Some(right)));
    }
    if let Some(children) = disjunction(right) {
        return children
            .iter()
            .any(|child| predicates_overlap(Some(left), Some(child)));
    }
    true
}

pub(super) fn simple_equality(value: &serde_json::Map<String, Value>) -> Option<(&str, &Value)> {
    let Value::Array(arguments) = value.get("$eq")? else {
        return None;
    };
    if arguments.len() != 2 {
        return None;
    }
    match (&arguments[0], &arguments[1]) {
        (Value::String(reference), value) if reference.starts_with('@') => {
            Some((reference.as_str(), value))
        }
        (value, Value::String(reference)) if reference.starts_with('@') => {
            Some((reference.as_str(), value))
        }
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct NumericConstraint {
    equal: Option<f64>,
    lower: Option<(f64, bool)>,
    upper: Option<(f64, bool)>,
}

fn numeric_constraint(value: &serde_json::Map<String, Value>) -> Option<(&str, NumericConstraint)> {
    let (operator, arguments) = value.iter().find_map(|(key, value)| {
        if matches!(key.as_str(), "$eq" | "$gte" | "$gt" | "$lte" | "$lt") {
            value.as_array().map(|arguments| (key.as_str(), arguments))
        } else {
            None
        }
    })?;
    if arguments.len() != 2 {
        return None;
    }
    let (reference, bound) = match (&arguments[0], &arguments[1]) {
        (Value::String(reference), bound) if reference.starts_with('@') => {
            (reference.as_str(), bound.as_f64()?)
        }
        (bound, Value::String(reference)) if reference.starts_with('@') => {
            (reference.as_str(), bound.as_f64()?)
        }
        _ => return None,
    };
    let constraint = match operator {
        "$eq" => NumericConstraint {
            equal: Some(bound),
            lower: None,
            upper: None,
        },
        "$gte" => NumericConstraint {
            equal: None,
            lower: Some((bound, true)),
            upper: None,
        },
        "$gt" => NumericConstraint {
            equal: None,
            lower: Some((bound, false)),
            upper: None,
        },
        "$lte" => NumericConstraint {
            equal: None,
            lower: None,
            upper: Some((bound, true)),
        },
        "$lt" => NumericConstraint {
            equal: None,
            lower: None,
            upper: Some((bound, false)),
        },
        _ => return None,
    };
    Some((reference, constraint))
}

fn numeric_constraints_overlap(left: NumericConstraint, right: NumericConstraint) -> bool {
    if let (Some(left), Some(right)) = (left.equal, right.equal) {
        return left == right;
    }
    if let Some(value) = left.equal {
        return numeric_value_matches(value, right);
    }
    if let Some(value) = right.equal {
        return numeric_value_matches(value, left);
    }
    if let (Some((left, left_inclusive)), Some((right, right_inclusive))) =
        (left.upper, right.lower)
        && (left < right || (left == right && (!left_inclusive || !right_inclusive)))
    {
        return false;
    }
    if let (Some((left, left_inclusive)), Some((right, right_inclusive))) =
        (right.upper, left.lower)
        && (left < right || (left == right && (!left_inclusive || !right_inclusive)))
    {
        return false;
    }
    true
}

fn numeric_value_matches(value: f64, constraint: NumericConstraint) -> bool {
    constraint
        .lower
        .is_none_or(|(bound, inclusive)| value > bound || (inclusive && value == bound))
        && constraint
            .upper
            .is_none_or(|(bound, inclusive)| value < bound || (inclusive && value == bound))
}

pub(super) fn conjunction(
    value: &serde_json::Map<String, Value>,
) -> Option<Vec<&serde_json::Map<String, Value>>> {
    let Value::Array(children) = value.get("$all")? else {
        return None;
    };
    Some(children.iter().filter_map(Value::as_object).collect())
}

pub(super) fn disjunction(
    value: &serde_json::Map<String, Value>,
) -> Option<Vec<&serde_json::Map<String, Value>>> {
    let Value::Array(children) = value.get("$or")? else {
        return None;
    };
    Some(children.iter().filter_map(Value::as_object).collect())
}

pub(super) fn collect_routing_leaves(
    endpoint: &Endpoint,
    default_on: Option<EdgeOutcome>,
    edge_when: Option<&JsonMap>,
    output: &mut Vec<(String, EdgeOutcome, Option<JsonMap>)>,
) {
    match endpoint {
        Endpoint::Node(name) => output.push((
            name.clone(),
            default_on.unwrap_or(EdgeOutcome::Succeeded),
            edge_when.cloned(),
        )),
        Endpoint::Reference(reference) => output.push((
            reference.node.clone(),
            reference
                .on
                .or(default_on)
                .unwrap_or(EdgeOutcome::Succeeded),
            merge_when(edge_when, reference.when.as_ref()),
        )),
        Endpoint::All(group) => {
            for child in &group.all {
                collect_routing_leaves(child, default_on, edge_when, output);
            }
        }
        Endpoint::Any(group) => {
            for child in &group.any {
                collect_routing_leaves(child, default_on, edge_when, output);
            }
        }
    }
}

pub(super) fn merge_when(left: Option<&JsonMap>, right: Option<&JsonMap>) -> Option<JsonMap> {
    match (left, right) {
        (None, None) => None,
        (Some(value), None) | (None, Some(value)) => Some(value.clone()),
        (Some(left), Some(right)) => Some(JsonMap::from_iter([(
            "$all".into(),
            Value::Array(vec![
                Value::Object(left.clone()),
                Value::Object(right.clone()),
            ]),
        )])),
    }
}

pub(super) fn predicate_matches_status(predicate: Option<&JsonMap>, status: i64) -> bool {
    let Some(predicate) = predicate else {
        return true;
    };
    if let Some(Value::Array(arguments)) = predicate.get("$not") {
        return !predicate_matches_status(arguments.first().and_then(Value::as_object), status);
    }
    if let Some(Value::Object(argument)) = predicate.get("$not") {
        return !predicate_matches_status(Some(argument), status);
    }
    if let Some(Value::Array(children)) = predicate.get("$all") {
        return children
            .iter()
            .all(|child| predicate_matches_status(child.as_object(), status));
    }
    if let Some(Value::Array(children)) = predicate.get("$or") {
        return children
            .iter()
            .any(|child| predicate_matches_status(child.as_object(), status));
    }
    for (operator, value) in predicate {
        let Some(arguments) = value.as_array() else {
            continue;
        };
        let Some(bound) = arguments.iter().find_map(Value::as_i64) else {
            continue;
        };
        return match operator.as_str() {
            "$eq" => status == bound,
            "$gte" => status >= bound,
            "$gt" => status > bound,
            "$lte" => status <= bound,
            "$lt" => status < bound,
            _ => true,
        };
    }
    true
}

pub(super) fn contains_status_424(value: &Value) -> bool {
    match value {
        Value::Object(object) => object.iter().any(|(key, value)| {
            ((key == "status" || key == "statusCode") && value.as_i64() == Some(424))
                || contains_status_424(value)
        }),
        Value::Array(values) => values.iter().any(contains_status_424),
        _ => false,
    }
}

pub(super) fn endpoint_contains_node(endpoint: &Endpoint, node: &str) -> bool {
    match endpoint {
        Endpoint::Node(name) => name == node,
        Endpoint::Reference(reference) => reference.node == node,
        Endpoint::All(group) => group
            .all
            .iter()
            .any(|child| endpoint_contains_node(child, node)),
        Endpoint::Any(group) => group
            .any
            .iter()
            .any(|child| endpoint_contains_node(child, node)),
    }
}

pub(super) fn edge_covers_outcome(
    endpoint: &Endpoint,
    node: &str,
    default_on: Option<EdgeOutcome>,
    wanted: EdgeOutcome,
) -> bool {
    match endpoint {
        Endpoint::Node(name) => {
            name == node && default_on.unwrap_or(EdgeOutcome::Succeeded) == wanted
        }
        Endpoint::Reference(reference) => {
            reference.node == node
                && reference
                    .on
                    .or(default_on)
                    .unwrap_or(EdgeOutcome::Succeeded)
                    == wanted
        }
        Endpoint::All(group) => group
            .all
            .iter()
            .any(|child| edge_covers_outcome(child, node, default_on, wanted)),
        Endpoint::Any(group) => group
            .any
            .iter()
            .any(|child| edge_covers_outcome(child, node, default_on, wanted)),
    }
}

pub(super) fn endpoint_when_covers_error_status(endpoint: &Endpoint) -> bool {
    match endpoint {
        Endpoint::Node(_) => false,
        Endpoint::Reference(reference) => reference
            .when
            .as_ref()
            .is_some_and(when_covers_error_status),
        Endpoint::All(group) => group.all.iter().any(endpoint_when_covers_error_status),
        Endpoint::Any(group) => group.any.iter().any(endpoint_when_covers_error_status),
    }
}

pub(super) fn when_covers_error_status(value: &serde_json::Map<String, Value>) -> bool {
    if let Some(Value::Array(arguments)) = value.get("$gte")
        && arguments
            .iter()
            .any(|argument| argument.as_i64().is_some_and(|value| value >= 400))
    {
        return true;
    }
    if let Some(Value::Array(arguments)) = value.get("$gt")
        && arguments
            .iter()
            .any(|argument| argument.as_i64().is_some_and(|value| value >= 399))
    {
        return true;
    }
    value.values().any(|child| match child {
        Value::Object(object) => when_covers_error_status(object),
        Value::Array(array) => array
            .iter()
            .any(|item| item.as_object().is_some_and(when_covers_error_status)),
        _ => false,
    })
}
