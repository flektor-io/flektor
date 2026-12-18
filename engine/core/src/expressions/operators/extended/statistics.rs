use std::cmp::Ordering;
use std::collections::HashMap;

use serde_json::Value;

use super::numeric;
use crate::{
    AggregateEvaluator, EvaluationBudget, ExprError, JsonValue, Numeric, NumericRoundingMode,
    OperatorId,
};
use flektor_contracts::domain::utils::MAX_ARRAY_ITEMS;

const PRECISION: u32 = 18;

pub(super) fn evaluate(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let source = raw
        .as_object()
        .and_then(|object| object.get("from"))
        .and_then(Value::as_array)
        .ok_or_else(|| ExprError::msg("statistic operator requires an array field named from"))?;
    if source.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: id.name().to_string(),
            items: source.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    budget.charge_steps(source.len())?;
    match id {
        OperatorId::Median => median(source),
        OperatorId::Percentile => percentile(raw, source),
        OperatorId::Variance | OperatorId::Stddev => variance(source, id),
        OperatorId::Mode => mode(source),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

fn median(source: &[Value]) -> Result<Value, ExprError> {
    if source.is_empty() {
        return Err(ExprError::msg("$median requires at least one numeric item"));
    }
    let mut values = numeric_values(source)?;
    let high = values.len() / 2;
    values.select_nth_unstable_by(high, Numeric::compare);
    let high_value = values[high].clone();
    if values.len() % 2 == 1 {
        return Ok(high_value.exact_json_value());
    }
    let low_value = values[..high]
        .iter()
        .max_by(|left, right| left.compare(right))
        .ok_or_else(|| ExprError::msg("$median requires at least one numeric item"))?;
    let midpoint = low_value.clone().checked_add(high_value)?.checked_div(
        Numeric::Integer(2),
        PRECISION,
        NumericRoundingMode::HalfEven,
    )?;
    Ok(midpoint.exact_json_value())
}

fn percentile(raw: &Value, source: &[Value]) -> Result<Value, ExprError> {
    if source.is_empty() {
        return Err(ExprError::msg(
            "$percentile requires at least one numeric item",
        ));
    }
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$percentile requires an object"))?;
    let percentile = object
        .get("percentile")
        .ok_or_else(|| ExprError::msg("$percentile requires a percentile field"))?;
    let percentile = Numeric::parse(0, percentile)?;
    if percentile.compare(&Numeric::Integer(0)).is_lt()
        || percentile.compare(&Numeric::Integer(1)).is_gt()
    {
        return Err(ExprError::msg("$percentile must be between zero and one"));
    }
    let mut values = numeric_values(source)?;
    let method = object
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("linear");
    match method {
        "nearestRank" => {
            let rank = percentile.checked_mul(Numeric::Integer(values.len() as i128))?;
            let (mantissa, scale) = rank.parts();
            let denominator = 10_i128
                .checked_pow(scale)
                .ok_or(ExprError::NumericOverflow)?;
            let rank = mantissa
                .checked_add(denominator - 1)
                .ok_or(ExprError::NumericOverflow)?
                / denominator;
            let index = rank.saturating_sub(1).clamp(0, values.len() as i128 - 1) as usize;
            values.select_nth_unstable_by(index, Numeric::compare);
            Ok(values[index].clone().exact_json_value())
        }
        "linear" => {
            let position = percentile.checked_mul(Numeric::Integer((values.len() - 1) as i128))?;
            let (mantissa, scale) = position.parts();
            let denominator = 10_i128
                .checked_pow(scale)
                .ok_or(ExprError::NumericOverflow)?;
            let lower =
                usize::try_from(mantissa / denominator).map_err(|_| ExprError::NumericOverflow)?;
            let remainder = mantissa % denominator;
            values.select_nth_unstable_by(lower, Numeric::compare);
            let low = values[lower].clone();
            if remainder == 0 || lower + 1 >= values.len() {
                return Ok(low.exact_json_value());
            }
            let high = values[lower + 1..]
                .iter()
                .min_by(|left, right| left.compare(right))
                .ok_or(ExprError::NumericOverflow)?
                .clone();
            let fraction = Numeric::from_parts(remainder, scale);
            let interpolation = high
                .checked_sub(low.clone())?
                .checked_mul(fraction)?
                .checked_add(low)?;
            Ok(interpolation.exact_json_value())
        }
        _ => Err(ExprError::msg(
            "$percentile method must be linear or nearestRank",
        )),
    }
}

fn variance(source: &[Value], id: OperatorId) -> Result<Value, ExprError> {
    if source.is_empty() {
        return Err(ExprError::msg(
            "population statistics require at least one numeric item",
        ));
    }
    let origin = Numeric::parse(0, &source[0])?;
    let mut count = 0_usize;
    let mut sum = Numeric::Integer(0);
    let mut sum_squares = Numeric::Integer(0);
    for (index, item) in source.iter().enumerate() {
        let value = Numeric::parse(index, item)?;
        count += 1;
        let delta = value.checked_sub(origin.clone())?;
        sum = sum.checked_add(delta.clone())?;
        sum_squares = sum_squares.checked_add(delta.clone().checked_mul(delta)?)?;
    }
    let count = Numeric::Integer(count as i128);
    let numerator = sum_squares
        .checked_mul(count.clone())?
        .checked_sub(sum.clone().checked_mul(sum)?)?;
    let denominator = count.clone().checked_mul(count)?;
    let result = numerator.checked_div(denominator, PRECISION, NumericRoundingMode::HalfEven)?;
    if id == OperatorId::Variance {
        return Ok(result.exact_json_value());
    }
    numeric::square_root_numeric(result)
}

fn mode(source: &[Value]) -> Result<Value, ExprError> {
    if source.is_empty() {
        return Err(ExprError::msg("$mode requires at least one item"));
    }
    let mut frequencies: HashMap<String, (usize, Value)> = HashMap::with_capacity(source.len());
    for item in source {
        let canonical = JsonValue::canonicalize_json(item);
        let key = serde_json::to_string(&canonical)
            .map_err(|_| ExprError::msg("$mode canonical key serialization failed"))?;
        frequencies
            .entry(key)
            .and_modify(|entry| entry.0 += 1)
            .or_insert((1, canonical));
    }
    let mut best: Option<(usize, Value)> = None;
    for (frequency, value) in frequencies.into_values() {
        let replace = best.as_ref().is_none_or(|(best_frequency, best_value)| {
            frequency > *best_frequency
                || (frequency == *best_frequency
                    && AggregateEvaluator::compare_json(&value, best_value) == Ordering::Less)
        });
        if replace {
            best = Some((frequency, value));
        }
    }
    best.map(|(_, value)| value)
        .ok_or_else(|| ExprError::msg("$mode requires at least one item"))
}

fn numeric_values(source: &[Value]) -> Result<Vec<Numeric>, ExprError> {
    source
        .iter()
        .enumerate()
        .map(|(index, value)| Numeric::parse(index, value))
        .collect()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::{Value, json};

    use super::{median, mode, percentile as evaluate_percentile, variance};
    use crate::OperatorId;

    fn numeric_value(value: Value) -> f64 {
        match value {
            Value::Number(number) => number.as_f64().expect("number converts to f64"),
            Value::String(text) => text.parse().expect("exact decimal string converts to f64"),
            _ => panic!("numeric operator returns a number or exact decimal string"),
        }
    }

    #[test]
    fn statistics_use_population_variance_and_stable_ties() {
        assert_eq!(
            median(&[json!(1), json!(2), json!(3), json!(4)]).expect("median"),
            json!(2.5)
        );
        let raw = json!({"percentile":0.5,"method":"linear"});
        assert_eq!(
            evaluate_percentile(&raw, &[json!(1), json!(2), json!(3)]).expect("percentile"),
            json!(2)
        );
        assert_eq!(
            variance(&[json!(1), json!(3)], OperatorId::Variance).expect("variance"),
            json!(1)
        );
        assert_eq!(mode(&[json!(2), json!(1)]).expect("mode"), json!(1));
        assert_eq!(
            variance(&[json!(1), json!(3)], OperatorId::Stddev).expect("stddev"),
            json!(1)
        );
    }

    proptest! {
        #[test]
        fn median_matches_a_sorted_reference(values in prop::collection::vec(-100_i64..=100, 1..64)) {
            let mut sorted = values.clone();
            sorted.sort_unstable();
            let middle = sorted.len() / 2;
            let expected = if sorted.len() % 2 == 0 {
                (sorted[middle - 1] as f64 + sorted[middle] as f64) / 2.0
            } else {
                sorted[middle] as f64
            };
            let input = values.iter().copied().map(Value::from).collect::<Vec<_>>();
            let actual = numeric_value(median(&input).expect("median evaluates"));
            prop_assert!((actual - expected).abs() < 1e-10);
        }

        #[test]
        fn nearest_rank_percentile_matches_a_sorted_reference(
            values in prop::collection::vec(-100_i64..=100, 1..64),
            percentile in 0_u32..=100,
        ) {
            let mut sorted = values.clone();
            sorted.sort_unstable();
            let rank = (percentile as usize * sorted.len()).div_ceil(100).max(1);
            let expected = sorted[rank - 1] as f64;
            let input = values.iter().copied().map(Value::from).collect::<Vec<_>>();
            let raw = json!({"percentile": percentile as f64 / 100.0, "method": "nearestRank"});
            let actual = numeric_value(
                evaluate_percentile(&raw, &input).expect("percentile evaluates"),
            );
            prop_assert!((actual - expected).abs() < 1e-10);
        }

        #[test]
        fn population_variance_matches_a_naive_reference(values in prop::collection::vec(-100_i64..=100, 1..64)) {
            let mean = values.iter().map(|value| *value as f64).sum::<f64>() / values.len() as f64;
            let expected = values
                .iter()
                .map(|value| (*value as f64 - mean).powi(2))
                .sum::<f64>() / values.len() as f64;
            let input = values.iter().copied().map(Value::from).collect::<Vec<_>>();
            let actual = numeric_value(
                variance(&input, OperatorId::Variance).expect("variance evaluates"),
            );
            prop_assert!((actual - expected).abs() < 1e-10);
        }
    }
}
