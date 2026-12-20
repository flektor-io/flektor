use std::array::from_fn as ArrayFromFn;
use std::borrow::Cow;
use std::collections::HashMap;
use std::iter::once as IterOnce;
use std::slice::from_ref as SliceFromRef;

use flektor_contracts::domain::utils::MAX_ARRAY_ITEMS;
use flektor_contracts::domain::workflow::SchemaValidator;
use serde_json::{Map, Value};

use super::durable::PlanNode;
use crate::expressions::operators::{
    evaluate_in_literal, evaluate_regex_with_state, evaluate_template, mapping_values,
    partition_values, projected_result, unique_by_pairs,
};
use crate::{
    Env, EvaluationBudget, ExprError, ExpressionResolver, FunctionAnswer, FunctionCall, JsonValue,
    NumericReducer, OperatorCatalog, OperatorEvaluator, OperatorId, OperatorPlanState,
    OperatorShape,
};

pub(super) fn evaluate_operator_plan(
    operator: OperatorId,
    argument: &PlanNode,
    state: &OperatorPlanState,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    match operator {
        OperatorId::Call => evaluate_function_call(argument, environment, depth, budget),
        OperatorId::All | OperatorId::Any => {
            evaluate_short_circuit_boolean(operator, argument, environment, depth, budget)
        }
        OperatorId::Coalesce => evaluate_coalesce(argument, environment, depth, budget),
        OperatorId::Default => evaluate_default(argument, environment, depth, budget),
        OperatorId::Switch => evaluate_switch(argument, environment, depth, budget),
        OperatorId::In if matches!(state, OperatorPlanState::InLiteral(_)) => {
            let PlanNode::Array(arguments) = argument else {
                return Err(ExprError::OperatorArity {
                    operator: operator.name(),
                    expected: "two arguments",
                });
            };
            let needle = arguments.first().ok_or(ExprError::OperatorArity {
                operator: operator.name(),
                expected: "two arguments",
            })?;
            let needle = needle.evaluate(environment, depth + 1, budget)?;
            ExpressionResolver::ensure_strict_null_operands(
                environment,
                operator.name(),
                IterOnce(needle.as_ref()),
            )?;
            let value = evaluate_in_literal(needle.as_ref(), state, budget)?;
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::Uuid => {
            budget.charge_steps(1)?;
            let value = OperatorEvaluator::evaluate_uuid(environment, budget)?;
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::Now => {
            let PlanNode::Array(arguments) = argument else {
                return Err(ExprError::OperatorArity {
                    operator: operator.name(),
                    expected: "an empty array",
                });
            };
            if !arguments.is_empty() {
                return Err(ExprError::OperatorArity {
                    operator: operator.name(),
                    expected: "no arguments",
                });
            }
            let value = environment
                .execution
                .now
                .map(|value| Value::String(value.to_rfc3339()))
                .ok_or_else(|| ExprError::msg("$now requires a durable transition time"))?;
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::Template => {
            let raw = argument.evaluate(environment, depth + 1, budget)?;
            let compiled = match state {
                OperatorPlanState::TemplateLiteral(parts) => Some(parts.as_slice()),
                _ => None,
            };
            let value = evaluate_template(raw.as_ref(), compiled, budget)?;
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::SumBy
        | OperatorId::AvgBy
        | OperatorId::MinBy
        | OperatorId::MaxBy
        | OperatorId::Partition
        | OperatorId::UniqueBy
        | OperatorId::Reduce
        | OperatorId::MapValues
        | OperatorId::MapKeys => {
            evaluate_scoped_extended(operator, argument, environment, depth, budget)
        }
        OperatorId::If => {
            let PlanNode::Array(arguments) = argument else {
                return Err(ExprError::OperatorArity {
                    operator: operator.name(),
                    expected: "an array of arguments",
                });
            };
            if arguments.len() != 3 {
                return Err(ExprError::OperatorArity {
                    operator: operator.name(),
                    expected: "three arguments",
                });
            }
            budget.charge_steps(1)?;
            let pending_before = budget.pending_function_count();
            let condition = arguments[0].evaluate(environment, depth + 1, budget)?;
            if budget.pending_function_count() > pending_before {
                return Ok(Value::Null);
            }
            let value = if ExpressionResolver::strict_truthy(
                environment,
                operator.name(),
                condition.as_ref(),
            )? {
                arguments[1].evaluate(environment, depth + 1, budget)?
            } else {
                arguments[2].evaluate(environment, depth + 1, budget)?
            };
            budget.ensure_output_bytes(EvaluationBudget::serialized_size(value.as_ref())?)?;
            let value = value.into_owned();
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::Map
        | OperatorId::Filter
        | OperatorId::Find
        | OperatorId::Some
        | OperatorId::Every
        | OperatorId::FlatMap => {
            evaluate_array_operator(operator, argument, environment, depth, budget)
        }
        OperatorId::GroupBy | OperatorId::CountBy | OperatorId::KeyBy => {
            evaluate_keyed_collection(operator, argument, environment, depth, budget)
        }
        OperatorId::Count
        | OperatorId::Length
        | OperatorId::Sum
        | OperatorId::Avg
        | OperatorId::Min
        | OperatorId::Max => {
            evaluate_aggregate_plan(operator, argument, environment, depth, budget)
        }
        _ => {
            let descriptor = OperatorCatalog::lookup(operator.name()).ok_or_else(|| {
                ExprError::UnknownOperator {
                    operator: operator.name().to_string(),
                }
            })?;
            match descriptor.shape {
                OperatorShape::Unary => {
                    let value_node = match argument {
                        PlanNode::Array(arguments) => {
                            arguments.first().ok_or(ExprError::OperatorArity {
                                operator: operator.name(),
                                expected: "one argument",
                            })?
                        }
                        argument => argument,
                    };
                    let value = value_node.evaluate(environment, depth + 1, budget)?;
                    let value = OperatorEvaluator::evaluate_fixed_resolved(
                        operator,
                        SliceFromRef(&value),
                        environment,
                        budget,
                    )?;
                    budget.charge_output(&value)?;
                    Ok(value)
                }
                OperatorShape::FixedArray(expected) => {
                    let PlanNode::Array(arguments) = argument else {
                        return Err(ExprError::OperatorArity {
                            operator: operator.name(),
                            expected: "an array of arguments",
                        });
                    };
                    if expected > 3 || arguments.len() != expected {
                        return Err(ExprError::OperatorArity {
                            operator: operator.name(),
                            expected: "the declared number of arguments",
                        });
                    }
                    let mut values: [Cow<'_, Value>; 3] = ArrayFromFn(|_| Cow::Owned(Value::Null));
                    for (target, argument) in values.iter_mut().zip(arguments) {
                        *target = argument.evaluate(environment, depth + 1, budget)?;
                    }
                    let value = OperatorEvaluator::evaluate_fixed_resolved(
                        operator,
                        &values[..expected],
                        environment,
                        budget,
                    )?;
                    budget.charge_output(&value)?;
                    Ok(value)
                }
                _ => {
                    let raw = argument.evaluate(environment, depth + 1, budget)?;
                    if matches!(operator, OperatorId::RegexMatch | OperatorId::RegexTest) {
                        evaluate_regex_with_state(operator, raw.as_ref(), state, budget)
                    } else {
                        OperatorEvaluator::evaluate_resolved_at(
                            operator,
                            raw.as_ref(),
                            environment,
                            depth,
                            budget,
                        )
                    }
                }
            }
        }
    }
}

fn evaluate_function_call(
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Object(fields) = argument else {
        return Err(ExprError::OperatorArity {
            operator: "$call",
            expected: "an object with fn and args",
        });
    };
    let function_name = fields
        .iter()
        .find(|(key, _)| key == "fn")
        .map(|(_, value)| value);
    let Some(PlanNode::Literal(Value::String(name))) = function_name else {
        return Err(ExprError::FunctionNameDynamic);
    };
    let args_node = fields
        .iter()
        .find(|(key, _)| key == "args")
        .map(|(_, value)| value)
        .ok_or(ExprError::OperatorField {
            operator: "$call",
            field: "args".into(),
            issue: "is required",
        })?;
    let PlanNode::Array(args_nodes) = args_node else {
        return Err(ExprError::OperatorField {
            operator: "$call",
            field: "args".into(),
            issue: "must be an array",
        });
    };
    let declaration = environment
        .function_declarations
        .iter()
        .find(|function| function.name == *name)
        .ok_or(ExprError::FunctionUndeclared)?;
    if args_nodes.len() != usize::from(declaration.args) {
        return Err(ExprError::FunctionArity);
    }

    let pending_before = budget.pending_function_count();
    let mut args = Vec::with_capacity(args_nodes.len());
    for node in args_nodes {
        args.push(node.evaluate(environment, depth + 1, budget)?.into_owned());
        if budget.pending_function_count() > pending_before {
            return Ok(Value::Null);
        }
    }
    if let Some(schemas) = &declaration.args_schema {
        for (schema, value) in schemas.iter().zip(&args) {
            if !function_schema_accepts(schema, value) {
                return Err(ExprError::FunctionFailed {
                    code: "FUNCTION_ARGUMENT_SCHEMA_INVALID".into(),
                });
            }
        }
    }
    let call = FunctionCall::new(name.clone(), declaration.version.clone(), args);
    if let Some(value) = budget.function_result(&call.key) {
        return Ok(value.clone());
    }
    budget.charge_function_call(&call)?;
    if budget.function_pending(&call.key) {
        return Ok(Value::Null);
    }
    match environment.function_resolver.resolve(&call) {
        FunctionAnswer::Ready(value) => {
            if declaration
                .result_schema
                .as_ref()
                .is_some_and(|schema| !function_schema_accepts(schema, &value))
            {
                return Err(ExprError::FunctionFailed {
                    code: "FUNCTION_RESULT_SCHEMA_INVALID".into(),
                });
            }
            budget.charge_function_result(&value)?;
            budget.cache_function_result(call.key, value.clone());
            Ok(value)
        }
        FunctionAnswer::Failed(failure) => Err(ExprError::FunctionFailed {
            code: failure
                .code
                .unwrap_or_else(|| "FUNCTION_FAILED".to_string()),
        }),
        FunctionAnswer::Missing => {
            budget.record_pending_function(call);
            Ok(Value::Null)
        }
    }
}

fn function_schema_accepts(schema: &Value, value: &Value) -> bool {
    match schema {
        Value::Bool(accepts) => *accepts,
        Value::Object(schema) => {
            SchemaValidator::validate_instance(schema, value, "function").is_empty()
        }
        _ => false,
    }
}

fn evaluate_short_circuit_boolean(
    operator: OperatorId,
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Array(arguments) = argument else {
        return Err(ExprError::OperatorArity {
            operator: operator.name(),
            expected: "a non-empty array",
        });
    };
    if arguments.is_empty() {
        return Err(ExprError::OperatorArity {
            operator: operator.name(),
            expected: "a non-empty array",
        });
    }
    let all = operator == OperatorId::All;
    for node in arguments {
        let pending_before = budget.pending_function_count();
        let value = node.evaluate(environment, depth + 1, budget)?;
        if budget.pending_function_count() > pending_before {
            return Ok(Value::Null);
        }
        ExpressionResolver::ensure_strict_null_operands(
            environment,
            operator.name(),
            IterOnce(value.as_ref()),
        )?;
        let truthy = JsonValue::truthy(value.as_ref());
        if (all && !truthy) || (!all && truthy) {
            let result = Value::Bool(!all);
            budget.charge_output(&result)?;
            return Ok(result);
        }
    }
    let result = Value::Bool(all);
    budget.charge_output(&result)?;
    Ok(result)
}

fn evaluate_coalesce(
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Array(arguments) = argument else {
        return Err(ExprError::OperatorArity {
            operator: "$coalesce",
            expected: "a non-empty array",
        });
    };
    if arguments.is_empty() {
        return Err(ExprError::OperatorArity {
            operator: "$coalesce",
            expected: "a non-empty array",
        });
    }
    let mut last = Value::Null;
    for node in arguments {
        let pending_before = budget.pending_function_count();
        let value = node.evaluate(environment, depth + 1, budget)?;
        if budget.pending_function_count() > pending_before {
            return Ok(Value::Null);
        }
        last = value.into_owned();
        if !last.is_null() && last.as_str() != Some("") {
            budget.charge_output(&last)?;
            return Ok(last);
        }
    }
    budget.charge_output(&last)?;
    Ok(last)
}

fn evaluate_default(
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Array(arguments) = argument else {
        return Err(ExprError::OperatorArity {
            operator: "$default",
            expected: "two arguments",
        });
    };
    if arguments.len() != 2 {
        return Err(ExprError::OperatorArity {
            operator: "$default",
            expected: "two arguments",
        });
    }
    let pending_before = budget.pending_function_count();
    let value = arguments[0].evaluate(environment, depth + 1, budget)?;
    if budget.pending_function_count() > pending_before {
        return Ok(Value::Null);
    }
    let value = if value.as_ref().is_null() {
        arguments[1]
            .evaluate(environment, depth + 1, budget)?
            .into_owned()
    } else {
        value.into_owned()
    };
    budget.charge_output(&value)?;
    Ok(value)
}

fn evaluate_switch(
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Object(fields) = argument else {
        return Err(ExprError::OperatorField {
            operator: "$switch",
            field: "<object>".into(),
            issue: "must be an object",
        });
    };
    let field = |name: &str| {
        fields
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
    };
    let value_node = field("value").ok_or(ExprError::OperatorField {
        operator: "$switch",
        field: "value".into(),
        issue: "is required",
    })?;
    let cases_node = field("cases").ok_or(ExprError::OperatorField {
        operator: "$switch",
        field: "cases".into(),
        issue: "is required",
    })?;
    let pending_before = budget.pending_function_count();
    let value = value_node.evaluate(environment, depth + 1, budget)?;
    if budget.pending_function_count() > pending_before {
        return Ok(Value::Null);
    }
    let PlanNode::Array(cases) = cases_node else {
        return Err(ExprError::OperatorField {
            operator: "$switch",
            field: "cases".into(),
            issue: "must be an array",
        });
    };
    for case in cases {
        let PlanNode::Object(case_fields) = case else {
            return Err(ExprError::OperatorField {
                operator: "$switch",
                field: "cases".into(),
                issue: "must contain objects",
            });
        };
        let when = case_fields
            .iter()
            .find(|(key, _)| key == "when")
            .map(|(_, value)| value)
            .ok_or(ExprError::OperatorField {
                operator: "$switch",
                field: "when".into(),
                issue: "is required",
            })?;
        let then = case_fields
            .iter()
            .find(|(key, _)| key == "then")
            .map(|(_, value)| value)
            .ok_or(ExprError::OperatorField {
                operator: "$switch",
                field: "then".into(),
                issue: "is required",
            })?;
        let pending_before = budget.pending_function_count();
        let when = when.evaluate(environment, depth + 1, budget)?;
        if budget.pending_function_count() > pending_before {
            return Ok(Value::Null);
        }
        if JsonValue::canonical_eq(value.as_ref(), when.as_ref()) {
            let result = then.evaluate(environment, depth + 1, budget)?.into_owned();
            budget.charge_output(&result)?;
            return Ok(result);
        }
    }
    let result = field("default")
        .map(|default| default.evaluate(environment, depth + 1, budget))
        .transpose()?
        .map(Cow::into_owned)
        .unwrap_or(Value::Null);
    budget.charge_output(&result)?;
    Ok(result)
}

fn evaluate_scoped_extended(
    operator: OperatorId,
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Object(fields) = argument else {
        return Err(ExprError::OperatorField {
            operator: operator.name(),
            field: "<object>".into(),
            issue: "must be an object",
        });
    };
    let field = |name: &str| {
        fields
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
    };
    let from = field("from").ok_or(ExprError::OperatorField {
        operator: operator.name(),
        field: "from".into(),
        issue: "is required",
    })?;
    let from = from.evaluate(environment, depth + 1, budget)?;
    match operator {
        OperatorId::MapValues | OperatorId::MapKeys => {
            let values = from.as_object().ok_or(ExprError::OperatorField {
                operator: operator.name(),
                field: "from".into(),
                issue: "must resolve to an object",
            })?;
            if values.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: operator.name().into(),
                    items: values.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            let expression = field("to").ok_or(ExprError::OperatorField {
                operator: operator.name(),
                field: "to".into(),
                issue: "is required",
            })?;
            let mut keys = Vec::with_capacity(values.len());
            let mut mapped = Vec::with_capacity(values.len());
            for (key, value) in values {
                budget.charge_steps(1)?;
                let item = if operator == OperatorId::MapKeys {
                    Value::String(key.clone())
                } else {
                    value.clone()
                };
                let scoped = environment.with_item(&item);
                let result = expression.evaluate(&scoped, depth + 1, budget)?;
                keys.push(key.clone());
                mapped.push(result.into_owned());
            }
            let value = mapping_values(operator, &keys, &mapped, budget)?;
            budget.charge_output(&value)?;
            Ok(value)
        }
        _ => {
            let items = from.as_array().ok_or(ExprError::OperatorField {
                operator: operator.name(),
                field: "from".into(),
                issue: "must resolve to an array",
            })?;
            if items.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: operator.name().into(),
                    items: items.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            match operator {
                OperatorId::SumBy | OperatorId::AvgBy | OperatorId::MinBy | OperatorId::MaxBy => {
                    let select = field("select").ok_or(ExprError::OperatorField {
                        operator: operator.name(),
                        field: "select".into(),
                        issue: "is required",
                    })?;
                    let where_clause = field("where");
                    let mut selected = Vec::with_capacity(items.len());
                    for item in items {
                        budget.charge_steps(1)?;
                        let scoped = environment.with_item(item);
                        let matches = where_clause
                            .map(|condition| {
                                condition
                                    .evaluate(&scoped, depth + 1, budget)
                                    .and_then(|value| {
                                        ExpressionResolver::strict_truthy(
                                            environment,
                                            operator.name(),
                                            value.as_ref(),
                                        )
                                    })
                            })
                            .transpose()?
                            .unwrap_or(true);
                        if matches {
                            selected
                                .push(select.evaluate(&scoped, depth + 1, budget)?.into_owned());
                        }
                    }
                    let value = projected_result(operator, &selected)?;
                    budget.charge_output(&value)?;
                    Ok(value)
                }
                OperatorId::Partition => {
                    let predicate = field("where").ok_or(ExprError::OperatorField {
                        operator: operator.name(),
                        field: "where".into(),
                        issue: "is required",
                    })?;
                    let mut matches = Vec::with_capacity(items.len());
                    for item in items {
                        budget.charge_steps(1)?;
                        let scoped = environment.with_item(item);
                        let value = predicate.evaluate(&scoped, depth + 1, budget)?;
                        matches.push(ExpressionResolver::strict_truthy(
                            environment,
                            operator.name(),
                            value.as_ref(),
                        )?);
                    }
                    let value = partition_values(items, &matches, budget)?;
                    budget.charge_output(&value)?;
                    Ok(value)
                }
                OperatorId::UniqueBy => {
                    let expression = field("by").ok_or(ExprError::OperatorField {
                        operator: operator.name(),
                        field: "by".into(),
                        issue: "is required",
                    })?;
                    let mut keys = Vec::with_capacity(items.len());
                    for item in items {
                        budget.charge_steps(1)?;
                        keys.push(
                            expression
                                .evaluate(&environment.with_item(item), depth + 1, budget)?
                                .into_owned(),
                        );
                    }
                    let value = unique_by_pairs(items, &keys, budget)?;
                    budget.charge_output(&value)?;
                    Ok(value)
                }
                OperatorId::Reduce => {
                    let initial = field("initial").ok_or(ExprError::OperatorField {
                        operator: operator.name(),
                        field: "initial".into(),
                        issue: "is required",
                    })?;
                    let expression = field("with").ok_or(ExprError::OperatorField {
                        operator: operator.name(),
                        field: "with".into(),
                        issue: "is required",
                    })?;
                    let mut accumulator = initial
                        .evaluate(environment, depth + 1, budget)?
                        .into_owned();
                    for item in items {
                        budget.charge_steps(1)?;
                        accumulator = expression
                            .evaluate(
                                &environment.with_item(item).with_accumulator(&accumulator),
                                depth + 1,
                                budget,
                            )?
                            .into_owned();
                        budget.ensure_output_size(&accumulator)?;
                    }
                    budget.charge_output(&accumulator)?;
                    Ok(accumulator)
                }
                _ => Err(ExprError::UnknownOperator {
                    operator: operator.name().into(),
                }),
            }
        }
    }
}

pub(super) fn evaluate_array_operator(
    operator: OperatorId,
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Object(fields) = argument else {
        return Err(ExprError::OperatorField {
            operator: operator.name(),
            field: "<object>".to_string(),
            issue: "must be an object",
        });
    };
    let from = fields
        .iter()
        .find(|(key, _)| key == "from")
        .map(|(_, value)| value);
    let predicate_key = if matches!(operator, OperatorId::Map | OperatorId::FlatMap) {
        "to"
    } else {
        "where"
    };
    let predicate = fields
        .iter()
        .find(|(key, _)| key == predicate_key)
        .map(|(_, value)| value);
    let from = from.ok_or(ExprError::OperatorField {
        operator: operator.name(),
        field: "from".to_string(),
        issue: "is required",
    })?;
    let predicate = predicate.ok_or_else(|| ExprError::OperatorField {
        operator: operator.name(),
        field: predicate_key.to_string(),
        issue: "is required",
    })?;
    let from = from.evaluate(environment, depth + 1, budget)?;
    let items = from.as_array().ok_or_else(|| ExprError::OperatorField {
        operator: operator.name(),
        field: "from".to_string(),
        issue: "must resolve to an array",
    })?;
    if items.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: operator.name().to_string(),
            items: items.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    match operator {
        OperatorId::Map => {
            let mut output = Vec::new();
            let mut output_bytes = 2usize;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let mapped = predicate.evaluate(&scoped, depth + 1, budget)?;
                budget.ensure_output_array_append(
                    &mut output_bytes,
                    output.is_empty(),
                    mapped.as_ref(),
                )?;
                output.push(mapped.into_owned());
            }
            let value = Value::Array(output);
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::FlatMap => {
            let mut output = Vec::new();
            let mut output_bytes = 2usize;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let mapped = predicate.evaluate(&scoped, depth + 1, budget)?.into_owned();
                let Value::Array(mapped) = mapped else {
                    return Err(ExprError::msg("$flatMap expression must return an array"));
                };
                if output.len().saturating_add(mapped.len()) > MAX_ARRAY_ITEMS {
                    return Err(ExprError::CollectionTooLarge {
                        operator: "$flatMap".into(),
                        items: output.len().saturating_add(mapped.len()),
                        limit: MAX_ARRAY_ITEMS,
                    });
                }
                budget.charge_steps(mapped.len())?;
                for value in mapped {
                    budget.ensure_output_array_append(
                        &mut output_bytes,
                        output.is_empty(),
                        &value,
                    )?;
                    output.push(value);
                }
            }
            let value = Value::Array(output);
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::Find => {
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let value = predicate.evaluate(&scoped, depth + 1, budget)?;
                if ExpressionResolver::strict_truthy(environment, operator.name(), value.as_ref())?
                {
                    budget.ensure_output_bytes(EvaluationBudget::serialized_size(item)?)?;
                    let value = item.clone();
                    budget.charge_output(&value)?;
                    return Ok(value);
                }
            }
            let value = Value::Null;
            budget.charge_output(&value)?;
            Ok(value)
        }
        OperatorId::Some | OperatorId::Every => {
            let expected = operator == OperatorId::Every;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let value = predicate.evaluate(&scoped, depth + 1, budget)?;
                let matches = ExpressionResolver::strict_truthy(
                    environment,
                    operator.name(),
                    value.as_ref(),
                )?;
                if matches != expected {
                    let value = Value::Bool(!expected);
                    budget.charge_output(&value)?;
                    return Ok(value);
                }
            }
            let value = Value::Bool(expected);
            budget.charge_output(&value)?;
            Ok(value)
        }
        _ => {
            let mut out = Vec::new();
            let mut output_bytes = 2usize;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let value = predicate.evaluate(&scoped, depth + 1, budget)?;
                if ExpressionResolver::strict_truthy(environment, operator.name(), value.as_ref())?
                {
                    budget.ensure_output_array_append(&mut output_bytes, out.is_empty(), item)?;
                    out.push(item.clone());
                }
            }
            let value = Value::Array(out);
            budget.charge_output(&value)?;
            Ok(value)
        }
    }
}

pub(super) fn evaluate_keyed_collection(
    operator: OperatorId,
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let PlanNode::Object(fields) = argument else {
        return Err(ExprError::OperatorField {
            operator: operator.name(),
            field: "<object>".into(),
            issue: "must be an object",
        });
    };
    let field = |name: &str| {
        fields
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
    };
    let from = field("from").ok_or(ExprError::OperatorField {
        operator: operator.name(),
        field: "from".into(),
        issue: "is required",
    })?;
    let by = field("by").ok_or(ExprError::OperatorField {
        operator: operator.name(),
        field: "by".into(),
        issue: "is required",
    })?;
    let source = from.evaluate(environment, depth + 1, budget)?;
    let items = source.as_array().ok_or(ExprError::NotACollection {
        operator: operator.name().into(),
    })?;
    if items.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: operator.name().into(),
            items: items.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    match operator {
        OperatorId::GroupBy => {
            let mut groups = Vec::<(String, Vec<Value>)>::new();
            let mut group_indexes = HashMap::<String, usize>::new();
            let mut output_bytes = 2usize;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let key_value = by.evaluate(&scoped, depth + 1, budget)?;
                let key = serde_json::to_string(&JsonValue::canonicalize_json(key_value.as_ref()))
                    .map_err(|_| ExprError::msg("canonical group key serialization failed"))?;
                let index = group_indexes.get(&key).copied();
                budget.ensure_output_object_array_item_append(
                    &mut output_bytes,
                    index.is_none(),
                    index.is_none_or(|index| groups[index].1.is_empty()),
                    &key,
                    item,
                )?;
                match index {
                    Some(index) => groups[index].1.push(item.clone()),
                    None => {
                        let index = groups.len();
                        groups.push((key.clone(), vec![item.clone()]));
                        group_indexes.insert(key, index);
                    }
                }
            }
            let mut output = Map::new();
            for (key, values) in groups {
                output.insert(key, Value::Array(values));
            }
            Ok(Value::Object(output))
        }
        OperatorId::CountBy => {
            let mut output = Map::new();
            let mut output_bytes = 2usize;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let key_value = by.evaluate(&scoped, depth + 1, budget)?;
                let key = serde_json::to_string(&JsonValue::canonicalize_json(key_value.as_ref()))
                    .map_err(|_| ExprError::msg("canonical count key serialization failed"))?;
                let next = match output.get(&key).and_then(Value::as_u64) {
                    Some(count) => Value::Number(
                        count
                            .checked_add(1)
                            .ok_or(ExprError::NumericOverflow)?
                            .into(),
                    ),
                    None => Value::Number(1.into()),
                };
                if let Some(previous) = output.get(&key) {
                    budget.ensure_output_object_replace(&mut output_bytes, previous, &next)?;
                } else {
                    budget.ensure_output_object_append(
                        &mut output_bytes,
                        output.is_empty(),
                        &key,
                        &next,
                    )?;
                }
                output.insert(key, next);
            }
            Ok(Value::Object(output))
        }
        OperatorId::KeyBy => {
            let mut output = Map::new();
            let mut output_bytes = 2usize;
            for item in items {
                budget.charge_steps(1)?;
                let scoped = environment.with_item(item);
                let key_value = by.evaluate(&scoped, depth + 1, budget)?;
                let key = serde_json::to_string(&JsonValue::canonicalize_json(key_value.as_ref()))
                    .map_err(|_| ExprError::msg("canonical item key serialization failed"))?;
                if let Some(previous) = output.get(&key) {
                    budget.ensure_output_object_replace(&mut output_bytes, previous, item)?;
                } else {
                    budget.ensure_output_object_append(
                        &mut output_bytes,
                        output.is_empty(),
                        &key,
                        item,
                    )?;
                }
                output.insert(key, item.clone());
            }
            Ok(Value::Object(output))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: operator.name().into(),
        }),
    }
}

pub(super) fn evaluate_aggregate_plan(
    operator: OperatorId,
    argument: &PlanNode,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let (from, where_clause, select) = match argument {
        PlanNode::Object(fields) => {
            let find = |name: &str| {
                fields
                    .iter()
                    .find(|(field, _)| field == name)
                    .map(|(_, v)| v)
            };
            (
                find("from").ok_or(ExprError::OperatorField {
                    operator: operator.name(),
                    field: "from".to_string(),
                    issue: "is required",
                })?,
                find("where"),
                find("select"),
            )
        }
        other => (other, None, None),
    };
    let from = from.evaluate(environment, depth + 1, budget)?;
    let items = from.as_array().ok_or_else(|| ExprError::NotACollection {
        operator: operator.name().to_string(),
    })?;
    if items.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: operator.name().to_string(),
            items: items.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let count_only = matches!(operator, OperatorId::Count | OperatorId::Length);
    let mut reducer = if count_only {
        None
    } else {
        Some(NumericReducer::new(operator.name())?)
    };
    let mut count = 0_u64;
    for item in items {
        budget.charge_steps(1)?;
        let scoped = environment.with_item(item);
        let matches = where_clause
            .map(|condition| {
                condition
                    .evaluate(&scoped, depth + 1, budget)
                    .and_then(|value| {
                        ExpressionResolver::strict_truthy(
                            environment,
                            operator.name(),
                            value.as_ref(),
                        )
                    })
            })
            .transpose()?
            .unwrap_or(true);
        if matches {
            if count_only {
                if let Some(expression) = select {
                    expression.evaluate(&scoped, depth + 1, budget)?;
                }
                count += 1;
            } else {
                let selected = match select {
                    Some(expression) => expression.evaluate(&scoped, depth + 1, budget)?,
                    None => Cow::Borrowed(item),
                };
                reducer
                    .as_mut()
                    .ok_or_else(|| ExprError::UnknownOperator {
                        operator: operator.name().to_string(),
                    })?
                    .add(selected.as_ref())?;
            }
        }
    }
    let value = match reducer {
        Some(reducer) => reducer.finish()?,
        None => count.into(),
    };
    budget.charge_output(&value)?;
    Ok(value)
}
