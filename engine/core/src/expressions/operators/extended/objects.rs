use std::collections::HashSet;

use serde_json::{Map, Value};

use crate::{Env, EvaluationBudget, ExprError, ExpressionResolver, JsonValue, OperatorId};
use flektor_contracts::domain::utils::{MAX_ARRAY_ITEMS, MAX_DEPTH};

struct ObjectInput<'a> {
    id: OperatorId,
    raw: &'a Value,
    budget: &'a EvaluationBudget,
}

pub(super) fn evaluate(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let input = ObjectInput { id, raw, budget };
    match id {
        OperatorId::Omit => omit(&input),
        OperatorId::Set => set(&input),
        OperatorId::MergeDeep => merge_deep(&input),
        OperatorId::Rename => rename(&input),
        OperatorId::FlattenObject => evaluate_unary(id, unary_value(raw)?, budget),
        OperatorId::Unflatten => evaluate_unary(id, unary_value(raw)?, budget),
        OperatorId::Diff | OperatorId::Default | OperatorId::Xor => {
            let (left, right) = pair(raw)?;
            evaluate_pair(id, left, right, budget)
        }
        OperatorId::Switch => switch(&input),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_unary(
    id: OperatorId,
    value: &Value,
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    check_json_bounds(value, id, 0)?;
    let object = value
        .as_object()
        .ok_or_else(|| ExprError::msg("object operator requires an object"))?;
    let mut output = Map::new();
    let mut bytes = 2usize;
    match id {
        OperatorId::FlattenObject => {
            flatten_into(object, "", &mut output, 0)?;
            for (key, value) in &output {
                let is_first = bytes == 2;
                budget.ensure_output_object_append(&mut bytes, is_first, key, value)?;
            }
            Ok(Value::Object(output))
        }
        OperatorId::Unflatten => {
            for (path, value) in object {
                let segments = parse_pointer(path)?;
                if segments.is_empty() || segments.len() > MAX_DEPTH {
                    return Err(ExprError::msg("$unflatten path is empty or too deep"));
                }
                set_nested(&mut output, &segments, value.clone())?;
            }
            for (key, value) in &output {
                let is_first = bytes == 2;
                budget.ensure_output_object_append(&mut bytes, is_first, key, value)?;
            }
            Ok(Value::Object(output))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_pair(
    id: OperatorId,
    left: &Value,
    right: &Value,
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::Default => {
            if left.is_null() {
                check_json_bounds(right, OperatorId::Default, 0)?;
                budget.ensure_output_size(right)?;
                Ok(right.clone())
            } else {
                check_json_bounds(left, OperatorId::Default, 0)?;
                budget.ensure_output_size(left)?;
                Ok(left.clone())
            }
        }
        OperatorId::Xor => Ok(Value::Bool(
            JsonValue::truthy(left) ^ JsonValue::truthy(right),
        )),
        OperatorId::Diff => diff(left, right, budget),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_pair_raw(
    id: OperatorId,
    raw: &Value,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let (left, right) = pair(raw)?;
    let left = ExpressionResolver::resolve_inner_with_budget(left, environment, depth + 1, budget)?;
    let right =
        ExpressionResolver::resolve_inner_with_budget(right, environment, depth + 1, budget)?;
    ExpressionResolver::ensure_strict_null_operands(
        environment,
        id.name(),
        [left.as_ref(), right.as_ref()],
    )?;
    evaluate_pair(id, left.as_ref(), right.as_ref(), budget)
}

pub(super) fn evaluate_mapping_raw(
    id: OperatorId,
    raw: &Value,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("object mapping requires an object"))?;
    let source = object
        .get("from")
        .ok_or_else(|| ExprError::msg("object mapping requires from"))?;
    let expression = object
        .get("to")
        .ok_or_else(|| ExprError::msg("object mapping requires to"))?;
    let source =
        ExpressionResolver::resolve_inner_with_budget(source, environment, depth + 1, budget)?;
    let source = source
        .as_object()
        .ok_or_else(|| ExprError::msg("object mapping from must resolve to an object"))?;
    if source.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: id.name().into(),
            items: source.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    check_object_bounds(source, id, 0)?;
    let mut output = Map::new();
    let mut bytes = 2usize;
    let mut names = HashSet::with_capacity(source.len());
    for (key, value) in source {
        budget.charge_steps(1)?;
        let input = if id == OperatorId::MapKeys {
            Value::String(key.clone())
        } else {
            value.clone()
        };
        let scoped = environment.with_item(&input);
        let mapped =
            ExpressionResolver::resolve_inner_with_budget(expression, &scoped, depth + 1, budget)?;
        let output_key = if id == OperatorId::MapKeys {
            mapped
                .as_str()
                .ok_or_else(|| ExprError::msg("$mapKeys expression must return text"))?
                .to_string()
        } else {
            key.clone()
        };
        if !names.insert(output_key.clone()) {
            return Err(ExprError::msg("object mapping produced duplicate keys"));
        }
        budget.ensure_output_object_append(
            &mut bytes,
            output.is_empty(),
            &output_key,
            mapped.as_ref(),
        )?;
        output.insert(output_key, mapped.into_owned());
    }
    Ok(Value::Object(output))
}

pub(crate) fn mapping_values(
    id: OperatorId,
    keys: &[String],
    values: &[Value],
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    if keys.len() != values.len() {
        return Err(ExprError::msg(
            "object mapping key count differs from value count",
        ));
    }
    let mut output = Map::new();
    let mut bytes = 2usize;
    for (key, value) in keys.iter().zip(values) {
        check_json_bounds(value, id, 0)?;
        let output_key = if id == OperatorId::MapKeys {
            value
                .as_str()
                .ok_or_else(|| ExprError::msg("$mapKeys expression must return text"))?
                .to_string()
        } else {
            key.clone()
        };
        if output.contains_key(&output_key) {
            return Err(ExprError::msg("object mapping produced duplicate keys"));
        }
        budget.ensure_output_object_append(&mut bytes, output.is_empty(), &output_key, value)?;
        output.insert(output_key, value.clone());
    }
    Ok(Value::Object(output))
}

fn omit(args: &ObjectInput<'_>) -> Result<Value, ExprError> {
    let raw = args.raw;
    let budget = args.budget;
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$omit requires an object"))?;
    let source = object
        .get("from")
        .and_then(Value::as_object)
        .ok_or_else(|| ExprError::msg("$omit from must be an object"))?;
    check_object_bounds(source, args.id, 0)?;
    let keys = string_set(object.get("keys"))?;
    let output: Map<String, Value> = source
        .iter()
        .filter(|(key, _)| !keys.contains(*key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let result = Value::Object(output);
    check_json_bounds(&result, args.id, 0)?;
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn set(args: &ObjectInput<'_>) -> Result<Value, ExprError> {
    let raw = args.raw;
    let budget = args.budget;
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$set requires an object"))?;
    let source = object
        .get("from")
        .and_then(Value::as_object)
        .ok_or_else(|| ExprError::msg("$set from must be an object"))?;
    check_object_bounds(source, args.id, 0)?;
    let path = object
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("$set path must be text"))?;
    let segments: Vec<String> = path.split('.').map(str::to_string).collect();
    if segments.is_empty() || segments.len() > MAX_DEPTH || segments.iter().any(String::is_empty) {
        return Err(ExprError::msg("$set path is empty or too deep"));
    }
    let value = object
        .get("value")
        .ok_or_else(|| ExprError::msg("$set requires value"))?;
    check_json_bounds(value, args.id, 0)?;
    let mut output = source.clone();
    set_nested(&mut output, &segments, value.clone())?;
    let result = Value::Object(output);
    check_json_bounds(&result, args.id, 0)?;
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn set_nested(
    root: &mut Map<String, Value>,
    segments: &[String],
    value: Value,
) -> Result<(), ExprError> {
    let Some((first, rest)) = segments.split_first() else {
        return Err(ExprError::msg("object path cannot be empty"));
    };
    if rest.is_empty() {
        root.insert(first.clone(), value);
        return Ok(());
    }
    let child = root
        .entry(first.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    let child = child
        .as_object_mut()
        .ok_or_else(|| ExprError::msg("object path traverses a non-object value"))?;
    set_nested(child, rest, value)
}

fn merge_deep(args: &ObjectInput<'_>) -> Result<Value, ExprError> {
    let raw = args.raw;
    let budget = args.budget;
    let values = raw
        .as_array()
        .ok_or_else(|| ExprError::msg("$mergeDeep requires an array"))?;
    if values.len() < 2 || values.len() > 100 {
        return Err(ExprError::msg(
            "$mergeDeep requires between two and 100 objects",
        ));
    }
    let mut output = Map::new();
    for value in values {
        check_json_bounds(value, args.id, 0)?;
        let value = value
            .as_object()
            .ok_or_else(|| ExprError::msg("$mergeDeep inputs must be objects"))?;
        merge_objects(&mut output, value, 0)?;
        if output.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: "$mergeDeep".into(),
                items: output.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }
    }
    let result = Value::Object(output);
    check_json_bounds(&result, args.id, 0)?;
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn merge_objects(
    target: &mut Map<String, Value>,
    source: &Map<String, Value>,
    depth: usize,
) -> Result<(), ExprError> {
    if depth > MAX_DEPTH {
        return Err(ExprError::msg(
            "$mergeDeep exceeds the maximum object depth",
        ));
    }
    for (key, value) in source {
        match (target.get_mut(key), value) {
            (Some(Value::Object(existing)), Value::Object(incoming)) => {
                merge_objects(existing, incoming, depth + 1)?;
            }
            _ => {
                target.insert(key.clone(), value.clone());
            }
        }
    }
    Ok(())
}

fn rename(args: &ObjectInput<'_>) -> Result<Value, ExprError> {
    let raw = args.raw;
    let budget = args.budget;
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$rename requires an object"))?;
    let source = object
        .get("from")
        .and_then(Value::as_object)
        .ok_or_else(|| ExprError::msg("$rename from must be an object"))?;
    check_object_bounds(source, args.id, 0)?;
    let old = object
        .get("oldKey")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("$rename oldKey must be text"))?;
    let new = object
        .get("newKey")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("$rename newKey must be text"))?;
    if old != new && source.contains_key(new) && source.contains_key(old) {
        return Err(ExprError::msg("$rename would replace an existing key"));
    }
    let mut output = source.clone();
    if let Some(value) = output.remove(old) {
        output.insert(new.to_string(), value);
    }
    let result = Value::Object(output);
    check_json_bounds(&result, args.id, 0)?;
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn switch(args: &ObjectInput<'_>) -> Result<Value, ExprError> {
    let raw = args.raw;
    let budget = args.budget;
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$switch requires an object"))?;
    let value = object
        .get("value")
        .ok_or_else(|| ExprError::msg("$switch requires value"))?;
    check_json_bounds(value, args.id, 0)?;
    let cases = object
        .get("cases")
        .and_then(Value::as_array)
        .ok_or_else(|| ExprError::msg("$switch cases must be an array"))?;
    for case in cases {
        check_json_bounds(case, args.id, 0)?;
    }
    if cases.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: args.id.name().into(),
            items: cases.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    for case in cases {
        let case = case
            .as_object()
            .ok_or_else(|| ExprError::msg("$switch cases must be objects"))?;
        let when = case
            .get("when")
            .ok_or_else(|| ExprError::msg("$switch case requires when"))?;
        if JsonValue::canonical_eq(value, when) {
            let result = case
                .get("then")
                .ok_or_else(|| ExprError::msg("$switch case requires then"))?;
            check_json_bounds(result, args.id, 0)?;
            budget.ensure_output_size(result)?;
            return Ok(result.clone());
        }
    }
    let result = object.get("default").cloned().unwrap_or(Value::Null);
    check_json_bounds(&result, args.id, 0)?;
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn diff(left: &Value, right: &Value, budget: &EvaluationBudget) -> Result<Value, ExprError> {
    check_json_bounds(left, OperatorId::Diff, 0)?;
    check_json_bounds(right, OperatorId::Diff, 0)?;
    let mut records = Vec::new();
    let mut bytes = 2usize;
    diff_into(
        left,
        right,
        String::new(),
        &mut records,
        &mut bytes,
        budget,
        0,
    )?;
    let result = Value::Array(records);
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn diff_into(
    left: &Value,
    right: &Value,
    path: String,
    output: &mut Vec<Value>,
    output_bytes: &mut usize,
    budget: &EvaluationBudget,
    depth: usize,
) -> Result<(), ExprError> {
    if depth > MAX_DEPTH {
        return Err(ExprError::msg("$diff exceeds the maximum JSON depth"));
    }
    if JsonValue::canonical_eq(left, right) {
        return Ok(());
    }
    if let (Value::Object(left), Value::Object(right)) = (left, right) {
        for (key, value) in left {
            let next_path = pointer_child(&path, key);
            match right.get(key) {
                Some(other) => diff_into(
                    value,
                    other,
                    next_path,
                    output,
                    output_bytes,
                    budget,
                    depth + 1,
                )?,
                None => push_diff_record(
                    serde_json::json!({"op":"remove","path":next_path}),
                    output,
                    output_bytes,
                    budget,
                )?,
            }
        }
        for (key, value) in right {
            if !left.contains_key(key) {
                budget.ensure_output_size(value)?;
                push_diff_record(
                    serde_json::json!({"op":"add","path":pointer_child(&path,key),"value":value}),
                    output,
                    output_bytes,
                    budget,
                )?;
            }
        }
    } else {
        budget.ensure_output_size(right)?;
        push_diff_record(
            serde_json::json!({"op":"replace","path":path,"value":right}),
            output,
            output_bytes,
            budget,
        )?;
    }
    Ok(())
}

fn push_diff_record(
    record: Value,
    output: &mut Vec<Value>,
    output_bytes: &mut usize,
    budget: &EvaluationBudget,
) -> Result<(), ExprError> {
    if output.len() == MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$diff".into(),
            items: output.len() + 1,
            limit: MAX_ARRAY_ITEMS,
        });
    }
    budget.ensure_output_array_append(output_bytes, output.is_empty(), &record)?;
    output.push(record);
    Ok(())
}

fn flatten_into(
    source: &Map<String, Value>,
    path: &str,
    output: &mut Map<String, Value>,
    depth: usize,
) -> Result<(), ExprError> {
    if depth > MAX_DEPTH {
        return Err(ExprError::msg(
            "$flattenObject exceeds the maximum object depth",
        ));
    }
    for (key, value) in source {
        let next_path = pointer_child(path, key);
        match value {
            Value::Object(child) if !child.is_empty() => {
                flatten_into(child, &next_path, output, depth + 1)?;
            }
            leaf => {
                output.insert(next_path, leaf.clone());
            }
        }
        if output.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: "$flattenObject".into(),
                items: output.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }
    }
    Ok(())
}

fn parse_pointer(path: &str) -> Result<Vec<String>, ExprError> {
    let Some(path) = path.strip_prefix('/') else {
        return Err(ExprError::msg("JSON Pointer paths must start with a slash"));
    };
    path.split('/')
        .map(|segment| {
            let mut output = String::new();
            let mut chars = segment.chars();
            while let Some(character) = chars.next() {
                if character == '~' {
                    match chars.next() {
                        Some('0') => output.push('~'),
                        Some('1') => output.push('/'),
                        _ => return Err(ExprError::msg("invalid JSON Pointer escape")),
                    }
                } else {
                    output.push(character);
                }
            }
            Ok(output)
        })
        .collect()
}

fn pointer_child(parent: &str, segment: &str) -> String {
    let escaped = segment.replace('~', "~0").replace('/', "~1");
    format!("{parent}/{escaped}")
}

fn string_set(raw: Option<&Value>) -> Result<HashSet<String>, ExprError> {
    let keys = raw
        .and_then(Value::as_array)
        .ok_or_else(|| ExprError::msg("keys must be an array of strings"))?;
    if keys.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$omit".into(),
            items: keys.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    keys.iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| ExprError::msg("keys must be an array of strings"))
        })
        .collect()
}

fn check_object_bounds(
    object: &Map<String, Value>,
    operator: OperatorId,
    depth: usize,
) -> Result<(), ExprError> {
    if object.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: operator.name().into(),
            items: object.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    if depth > MAX_DEPTH {
        return Err(ExprError::msg(format!(
            "{} exceeds the maximum JSON depth",
            operator.name()
        )));
    }
    for value in object.values() {
        check_json_bounds(value, operator, depth + 1)?;
    }
    Ok(())
}

fn check_json_bounds(value: &Value, operator: OperatorId, depth: usize) -> Result<(), ExprError> {
    if depth > MAX_DEPTH {
        return Err(ExprError::msg(format!(
            "{} exceeds the maximum JSON depth",
            operator.name()
        )));
    }
    match value {
        Value::Array(items) => {
            if items.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: operator.name().into(),
                    items: items.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            for item in items {
                check_json_bounds(item, operator, depth + 1)?;
            }
        }
        Value::Object(object) => check_object_bounds(object, operator, depth)?,
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    Ok(())
}

fn unary_value(raw: &Value) -> Result<&Value, ExprError> {
    match raw {
        Value::Array(values) if values.len() == 1 => Ok(&values[0]),
        _ => Err(ExprError::msg("operator requires one argument")),
    }
}

fn pair(raw: &Value) -> Result<(&Value, &Value), ExprError> {
    match raw.as_array().map(Vec::as_slice) {
        Some([left, right]) => Ok((left, right)),
        _ => Err(ExprError::msg("operator requires two arguments")),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{diff, evaluate, evaluate_unary};
    use crate::{EvaluationBudget, EvaluationLimits, OperatorId};

    #[test]
    fn object_round_trip_uses_escaped_json_pointer_paths() {
        let budget = EvaluationBudget::new(EvaluationLimits::default()).expect("budget");
        let flat = evaluate_unary(OperatorId::FlattenObject, &json!({"a/b":{"~x":1}}), &budget)
            .expect("flatten");
        assert_eq!(flat, json!({"/a~1b/~0x":1}));
        let nested = evaluate_unary(OperatorId::Unflatten, &flat, &budget).expect("unflatten");
        assert_eq!(nested, json!({"a/b":{"~x":1}}));
        budget.ensure_output_size(&nested).expect("bounded");
    }

    #[test]
    fn diff_reports_nested_json_patch_operations() {
        let budget = EvaluationBudget::new(EvaluationLimits::default()).expect("budget");
        assert_eq!(
            diff(&json!({"a":1}), &json!({"a":2,"b":3}), &budget).expect("diff"),
            json!([
                {"op":"replace","path":"/a","value":2},
                {"op":"add","path":"/b","value":3}
            ])
        );
    }

    #[test]
    fn raw_object_operations_keep_their_operator_specific_results() {
        let mut budget = EvaluationBudget::new(EvaluationLimits::default()).expect("budget");
        assert_eq!(
            evaluate(
                OperatorId::Omit,
                &json!({"from":{"a":1,"b":2},"keys":["a"]}),
                &mut budget,
            )
            .expect("omit"),
            json!({"b":2})
        );
        assert_eq!(
            evaluate(
                OperatorId::Set,
                &json!({"from":{"a":{"x":1}},"path":"a.y","value":2}),
                &mut budget,
            )
            .expect("set"),
            json!({"a":{"x":1,"y":2}})
        );
        assert_eq!(
            evaluate(
                OperatorId::MergeDeep,
                &json!([{"a":{"left":1}},{"a":{"right":2}}]),
                &mut budget,
            )
            .expect("merge deep"),
            json!({"a":{"left":1,"right":2}})
        );
        assert_eq!(
            evaluate(
                OperatorId::Rename,
                &json!({"from":{"old":1},"oldKey":"old","newKey":"new"}),
                &mut budget,
            )
            .expect("rename"),
            json!({"new":1})
        );
        assert_eq!(
            evaluate(
                OperatorId::Switch,
                &json!({"value":"yes","cases":[{"when":"yes","then":1}],"default":0}),
                &mut budget,
            )
            .expect("switch"),
            json!(1)
        );
    }
}
