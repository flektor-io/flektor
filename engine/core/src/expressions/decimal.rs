use std::array::from_fn as ArrayFromFn;
mod numeric;
mod parser;

use serde_json::{Map, Value};

use crate::{Env, EvaluationBudget, ExprError, ExpressionResolver};

pub(super) const MAX_DECIMAL_FORMULA_LEN: usize = 4_096;
pub(super) const MAX_DECIMAL_NODES: usize = 1_024;
pub(super) const MAX_DECIMAL_DEPTH: usize = 64;
pub(super) const MAX_DECIMAL_VARS: usize = 128;
pub(super) const DEFAULT_PRECISION: u8 = 34;
pub(super) const MAX_PRECISION: u8 = 38;
pub(super) const MAX_DECIMAL_EXPONENT: u32 = 64;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum RoundingMode {
    TowardZero,
    AwayFromZero,
    Ceiling,
    Floor,
    #[default]
    HalfEven,
    HalfAwayFromZero,
    HalfTowardZero,
    HalfCeiling,
    HalfFloor,
}

impl RoundingMode {
    pub(super) fn parse(value: &str) -> Result<Self, ExprError> {
        match value {
            "TOWARD_ZERO" => Ok(Self::TowardZero),
            "AWAY_FROM_ZERO" => Ok(Self::AwayFromZero),
            "CEILING" => Ok(Self::Ceiling),
            "FLOOR" => Ok(Self::Floor),
            "HALF_EVEN" => Ok(Self::HalfEven),
            "HALF_AWAY_FROM_ZERO" => Ok(Self::HalfAwayFromZero),
            "HALF_TOWARD_ZERO" => Ok(Self::HalfTowardZero),
            "HALF_CEILING" => Ok(Self::HalfCeiling),
            "HALF_FLOOR" => Ok(Self::HalfFloor),
            _ => Err(decimal_error("syntax error")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DecimalOptions {
    pub(super) precision: u8,
    pub(super) scale: Option<i32>,
    pub(super) rounding: RoundingMode,
    pub(super) force_string: bool,
}

impl Default for DecimalOptions {
    fn default() -> Self {
        Self {
            precision: DEFAULT_PRECISION,
            scale: None,
            rounding: RoundingMode::HalfEven,
            force_string: false,
        }
    }
}

pub(super) fn decimal_error(reason: &'static str) -> ExprError {
    ExprError::msg(["decimal ", reason].concat())
}

#[derive(Clone, Debug)]
pub(super) struct DecimalSpec<'a> {
    formula: &'a str,
    variables: Option<&'a Map<String, Value>>,
    options: DecimalOptions,
}

impl<'a> DecimalSpec<'a> {
    pub(super) fn parse(value: &'a Value) -> Result<Self, ExprError> {
        let object = value
            .as_object()
            .ok_or_else(|| decimal_error("syntax error"))?;
        let formula = object
            .get("formula")
            .and_then(Value::as_str)
            .filter(|formula| !formula.trim().is_empty())
            .ok_or_else(|| decimal_error("syntax error"))?;
        if formula.len() > MAX_DECIMAL_FORMULA_LEN {
            return Err(decimal_error("formula limit exceeded"));
        }
        let variables = object
            .get("vars")
            .map(|value| value.as_object().ok_or_else(|| decimal_error("type error")))
            .transpose()?;
        if variables.is_some_and(|variables| variables.len() > MAX_DECIMAL_VARS) {
            return Err(decimal_error("variable limit exceeded"));
        }

        let mut options = DecimalOptions::default();
        if let Some(value) = object.get("precision") {
            options.precision = value
                .as_u64()
                .and_then(|value| u8::try_from(value).ok())
                .filter(|value| *value > 0 && *value <= MAX_PRECISION)
                .ok_or_else(|| decimal_error("precision limit exceeded"))?;
        }
        if let Some(value) = object.get("scale") {
            options.scale = Some(
                value
                    .as_i64()
                    .and_then(|value| i32::try_from(value).ok())
                    .filter(|value| value.unsigned_abs() <= MAX_DECIMAL_EXPONENT)
                    .ok_or_else(|| decimal_error("scale limit exceeded"))?,
            );
        }
        if let Some(value) = object.get("rounding") {
            options.rounding = value
                .as_str()
                .ok_or_else(|| decimal_error("type error"))
                .and_then(RoundingMode::parse)?;
        }
        if let Some(value) = object.get("as") {
            match value.as_str() {
                Some("string") => options.force_string = true,
                Some(_) => return Err(decimal_error("syntax error")),
                None => return Err(decimal_error("type error")),
            }
        }
        let allowed = ["formula", "vars", "precision", "scale", "rounding", "as"];
        if object.keys().any(|key| !allowed.contains(&key.as_str())) {
            return Err(decimal_error("syntax error"));
        }
        Ok(Self {
            formula,
            variables,
            options,
        })
    }

    pub(super) fn compile(&self) -> Result<DecimalProgram, ExprError> {
        let names = self
            .variables
            .into_iter()
            .flat_map(|variables| variables.keys())
            .map(String::as_str)
            .collect::<Vec<_>>();
        DecimalProgram::compile(self.formula, &names, self.options)
    }

    pub(super) fn variables(&self) -> Option<&'a Map<String, Value>> {
        self.variables
    }
}

#[derive(Clone, Debug)]
pub(super) struct DecimalProgram {
    instructions: Vec<parser::Instruction>,
    variables: Vec<String>,
    options: DecimalOptions,
}

impl DecimalProgram {
    pub(super) fn compile(
        formula: &str,
        variables: &[&str],
        options: DecimalOptions,
    ) -> Result<Self, ExprError> {
        parser::compile(formula, variables, options)
    }

    pub(super) fn variables(&self) -> &[String] {
        &self.variables
    }

    pub(super) fn evaluate(&self, values: &[Value]) -> Result<Value, ExprError> {
        let result = parser::evaluate(self, values)?;
        let result = match result {
            parser::StackValue::Decimal(value) => value,
            parser::StackValue::Boolean(value) => {
                return Ok(Value::Bool(value));
            }
            _ => return Err(decimal_error("evaluation failed")),
        };
        let result = if let Some(scale) = self.options.scale {
            numeric::round_value(result, scale, self.options.rounding)?
        } else {
            result
        };
        numeric::to_json_value(result, self.options.force_string)
    }
}

pub(super) fn evaluate_raw(
    raw: &Value,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let spec = DecimalSpec::parse(raw)?;
    let program = spec.compile()?;
    let mut values: [Value; MAX_DECIMAL_VARS] = ArrayFromFn(|_| Value::Null);
    for (index, name) in program.variables().iter().enumerate() {
        budget.charge_steps(1)?;
        let value = spec
            .variables()
            .and_then(|variables| variables.get(name))
            .ok_or_else(|| decimal_error("syntax error"))?;
        values[index] = ExpressionResolver::resolve_owned_at_with_budget(
            value,
            environment,
            depth + 1,
            budget,
        )?;
    }
    program.evaluate(&values[..program.variables().len()])
}

#[cfg(test)]
mod tests;
