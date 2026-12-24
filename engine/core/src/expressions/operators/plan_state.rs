use std::collections::HashSet;

use serde_json::Value;

use super::extended;
use super::tier1;
use crate::{EvaluationBudget, ExprError, JsonValue, OperatorId};

#[derive(Clone, Debug)]
pub(crate) enum OperatorPlanState {
    None,
    InLiteral(HashSet<String>),
    RegexLiteral(tier1::CompiledRegex),
    TemplateLiteral(Vec<extended::TemplatePart>),
}

pub(crate) fn compile_plan_state(
    id: OperatorId,
    raw: &Value,
) -> Result<OperatorPlanState, ExprError> {
    match id {
        OperatorId::Template => {
            let template = raw
                .as_object()
                .and_then(|fields| fields.get("template"))
                .and_then(Value::as_str);
            match template {
                Some(template) => {
                    extended::compile_template(template).map(OperatorPlanState::TemplateLiteral)
                }
                None => Ok(OperatorPlanState::None),
            }
        }
        OperatorId::RegexMatch | OperatorId::RegexTest => {
            let pattern = raw
                .as_object()
                .and_then(|fields| fields.get("pattern"))
                .and_then(Value::as_str);
            if let Some(pattern) = pattern.filter(|_| {
                is_literal_input(raw.as_object().and_then(|fields| fields.get("pattern")))
            }) {
                return tier1::compile_regex(pattern).map(OperatorPlanState::RegexLiteral);
            }
            Ok(OperatorPlanState::None)
        }
        OperatorId::In => {
            let haystack = raw.as_array().and_then(|arguments| arguments.get(1));
            let Some(Value::Array(items)) = haystack.filter(|value| is_literal_input(Some(value)))
            else {
                return Ok(OperatorPlanState::None);
            };
            let index = items
                .iter()
                .map(canonical_hash_key)
                .collect::<Result<HashSet<_>, _>>()?;
            Ok(OperatorPlanState::InLiteral(index))
        }
        _ => Ok(OperatorPlanState::None),
    }
}

pub(crate) fn evaluate_in_literal(
    value: &Value,
    state: &OperatorPlanState,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let OperatorPlanState::InLiteral(index) = state else {
        return Err(ExprError::UnknownOperator {
            operator: "$in".into(),
        });
    };
    budget.charge_steps(1)?;
    let key = canonical_hash_key(value)?;
    Ok(Value::Bool(index.contains(&key)))
}

pub(crate) fn evaluate_regex_with_state(
    id: OperatorId,
    raw: &Value,
    state: &OperatorPlanState,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let compiled = match state {
        OperatorPlanState::RegexLiteral(regex) => Some(regex),
        _ => None,
    };
    tier1::evaluate_regex_with_compiled(tier1::RawOperatorInput::new(id, raw, budget), compiled)
}

fn is_literal_input(value: Option<&Value>) -> bool {
    match value {
        Some(Value::String(text)) if text.trim_start().starts_with('@') => false,
        Some(Value::Array(items)) => items.iter().all(|item| is_literal_input(Some(item))),
        Some(Value::Object(fields))
            if fields.len() == 1
                && fields.keys().next().is_some_and(|key| key.starts_with('$')) =>
        {
            false
        }
        Some(Value::Object(fields)) => fields.values().all(|item| is_literal_input(Some(item))),
        Some(_) => true,
        None => false,
    }
}

fn canonical_hash_key(value: &Value) -> Result<String, ExprError> {
    serde_json::to_string(&JsonValue::canonicalize_json(value))
        .map_err(|_| ExprError::msg("canonical value hashing failed"))
}
