use serde_json::{Number, Value};
use std::iter::repeat_n as IterRepeatN;

use crate::{EvaluationBudget, ExprError, Numeric, NumericRoundingMode, OperatorId};

const STATISTIC_PRECISION: u32 = 18;

pub(super) fn evaluate(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::Sqrt | OperatorId::BitNot => evaluate_unary(id, unary_value(raw)?),
        OperatorId::FormatNumber => format_number(raw, budget),
        OperatorId::ParseNumber => parse_number(raw),
        OperatorId::Percent | OperatorId::Ratio => ratio(raw, id),
        OperatorId::Pow
        | OperatorId::Gcd
        | OperatorId::Lcm
        | OperatorId::BitAnd
        | OperatorId::BitOr
        | OperatorId::BitXor
        | OperatorId::ShiftLeft
        | OperatorId::ShiftRight => {
            let (left, right) = pair(raw)?;
            evaluate_pair(id, left, right)
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_unary(id: OperatorId, value: &Value) -> Result<Value, ExprError> {
    match id {
        OperatorId::BitNot => Ok(Value::Number(Number::from(!integer(value)?))),
        OperatorId::Sqrt => square_root(value),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_pair(
    id: OperatorId,
    left: &Value,
    right: &Value,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::Pow => power(left, right),
        OperatorId::Gcd => gcd(left, right),
        OperatorId::Lcm => lcm(left, right),
        OperatorId::BitAnd => Ok(Value::Number(Number::from(
            integer(left)? & integer(right)?,
        ))),
        OperatorId::BitOr => Ok(Value::Number(Number::from(
            integer(left)? | integer(right)?,
        ))),
        OperatorId::BitXor => Ok(Value::Number(Number::from(
            integer(left)? ^ integer(right)?,
        ))),
        OperatorId::ShiftLeft => shift(left, right, true),
        OperatorId::ShiftRight => shift(left, right, false),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

fn unary_value(raw: &Value) -> Result<&Value, ExprError> {
    match raw {
        Value::Array(values) if values.len() == 1 => Ok(&values[0]),
        value => Ok(value),
    }
}

fn pair(raw: &Value) -> Result<(&Value, &Value), ExprError> {
    let Some(values) = raw.as_array() else {
        return Err(ExprError::msg("operator requires two arguments"));
    };
    match values.as_slice() {
        [left, right] => Ok((left, right)),
        _ => Err(ExprError::msg("operator requires two arguments")),
    }
}

fn object_field<'a>(raw: &'a Value, field: &str) -> Result<&'a Value, ExprError> {
    raw.as_object()
        .and_then(|object| object.get(field))
        .ok_or_else(|| ExprError::msg("operator object is missing a required field"))
}

fn parse(value: &Value) -> Result<Numeric, ExprError> {
    Numeric::parse(0, value)
}

fn exact(numeric: Numeric) -> Value {
    numeric.exact_json_value()
}

fn power(base: &Value, exponent: &Value) -> Result<Value, ExprError> {
    let exponent = integer(exponent)?;
    if !(-64..=64).contains(&exponent) {
        return Err(ExprError::msg("$pow exponent must be between -64 and 64"));
    }
    let mut power = exponent.unsigned_abs();
    let mut factor = parse(base)?;
    let mut result = Numeric::Integer(1);
    while power > 0 {
        if power & 1 == 1 {
            result = result.checked_mul(factor.clone())?;
        }
        power >>= 1;
        if power > 0 {
            factor = factor.clone().checked_mul(factor)?;
        }
    }
    if exponent < 0 {
        result = Numeric::Integer(1).checked_div(
            result,
            STATISTIC_PRECISION,
            NumericRoundingMode::HalfEven,
        )?;
    }
    Ok(exact(result))
}

fn integer(value: &Value) -> Result<i64, ExprError> {
    let Some(number) = value.as_number() else {
        return Err(ExprError::msg("operator requires an integer"));
    };
    number
        .as_i64()
        .or_else(|| number.as_u64().and_then(|value| i64::try_from(value).ok()))
        .ok_or_else(|| ExprError::msg("operator integer is outside the signed 64-bit range"))
}

fn gcd(left: &Value, right: &Value) -> Result<Value, ExprError> {
    let mut a = integer(left)?.unsigned_abs();
    let mut b = integer(right)?.unsigned_abs();
    while b != 0 {
        let remainder = a % b;
        a = b;
        b = remainder;
    }
    Ok(Value::Number(Number::from(a)))
}

fn lcm(left: &Value, right: &Value) -> Result<Value, ExprError> {
    let a = integer(left)?.unsigned_abs();
    let b = integer(right)?.unsigned_abs();
    if a == 0 || b == 0 {
        return Ok(Value::Number(Number::from(0_u64)));
    }
    let mut x = a;
    let mut y = b;
    while y != 0 {
        let remainder = x % y;
        x = y;
        y = remainder;
    }
    let value = (a / x).checked_mul(b).ok_or(ExprError::NumericOverflow)?;
    Ok(Value::Number(Number::from(value)))
}

fn shift(left: &Value, right: &Value, left_shift: bool) -> Result<Value, ExprError> {
    let value = integer(left)?;
    let count = integer(right)?;
    if !(0..=63).contains(&count) {
        return Err(ExprError::msg("shift count must be between 0 and 63"));
    }
    let result = if left_shift {
        value.wrapping_shl(count as u32)
    } else {
        value.wrapping_shr(count as u32)
    };
    Ok(Value::Number(Number::from(result)))
}

fn ratio(raw: &Value, id: OperatorId) -> Result<Value, ExprError> {
    let value = parse(object_field(raw, "value")?)?;
    let total = parse(object_field(raw, "total")?)?;
    let mut result =
        value.checked_div(total, STATISTIC_PRECISION, NumericRoundingMode::HalfEven)?;
    if id == OperatorId::Percent {
        result = result.checked_mul(Numeric::Integer(100))?;
    }
    Ok(exact(result))
}

fn parse_number(raw: &Value) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$parseNumber requires an object"))?;
    let input = object
        .get("value")
        .and_then(Value::as_str)
        .ok_or_else(|| ExprError::msg("$parseNumber value must be text"))?;
    let decimal = separator(object.get("decimalSeparator"), ".")?;
    let grouping = object
        .get("groupSeparator")
        .map(|value| separator(Some(value), ""))
        .transpose()?
        .unwrap_or_default();
    if decimal.is_empty() || decimal == grouping {
        return Err(ExprError::msg(
            "number separators must be distinct and non-empty",
        ));
    }
    if input.len() > 1024 {
        return Err(ExprError::msg("$parseNumber input exceeds 1 KiB"));
    }
    let input = input.trim();
    let sign_length = usize::from(input.starts_with(['-', '+']));
    let (sign, unsigned) = input.split_at(sign_length);
    let (integer, fraction) = unsigned
        .split_once(decimal.as_str())
        .unwrap_or((unsigned, ""));
    if !grouping.is_empty() && fraction.contains(grouping.as_str()) {
        return Err(ExprError::msg("number grouping is invalid"));
    }
    let integer = if !grouping.is_empty() && integer.contains(grouping.as_str()) {
        let groups: Vec<&str> = integer.split(grouping.as_str()).collect();
        if groups.len() < 2
            || groups[0].is_empty()
            || groups[0].len() > 3
            || groups[0].bytes().any(|byte| !byte.is_ascii_digit())
            || groups
                .iter()
                .skip(1)
                .any(|group| group.len() != 3 || group.bytes().any(|byte| !byte.is_ascii_digit()))
        {
            return Err(ExprError::msg("number grouping is invalid"));
        }
        integer.replace(grouping.as_str(), "")
    } else {
        integer.to_string()
    };
    let mut normalized = format!("{sign}{integer}");
    if !fraction.is_empty() || unsigned.contains(decimal.as_str()) {
        normalized.push_str(&decimal);
        normalized.push_str(fraction);
    }
    if decimal != "." {
        if normalized.matches(decimal.as_str()).count() > 1 {
            return Err(ExprError::msg("number decimal separator is invalid"));
        }
        normalized = normalized.replace(decimal.as_str(), ".");
    }
    let number = Numeric::parse_text(&normalized)
        .ok_or_else(|| ExprError::msg("number text is invalid or outside the supported range"))?;
    Ok(exact(number))
}

fn format_number(raw: &Value, budget: &EvaluationBudget) -> Result<Value, ExprError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$formatNumber requires an object"))?;
    let value = parse(object_field(raw, "value")?)?;
    let decimals = object
        .get("decimals")
        .map(integer)
        .transpose()?
        .unwrap_or(0);
    if !(0..=18).contains(&decimals) {
        return Err(ExprError::msg(
            "$formatNumber decimals must be between 0 and 18",
        ));
    }
    let decimal = separator(object.get("decimalSeparator"), ".")?;
    let grouping = object
        .get("groupSeparator")
        .map(|value| separator(Some(value), ","))
        .transpose()?
        .unwrap_or_else(|| ",".to_string());
    let grouped = object
        .get("grouping")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if decimal.is_empty() || (grouped && (grouping.is_empty() || decimal == grouping)) {
        return Err(ExprError::msg(
            "number separators must be distinct and non-empty",
        ));
    }
    let rounding = object
        .get("rounding")
        .and_then(Value::as_str)
        .map(NumericRoundingMode::parse)
        .transpose()?
        .unwrap_or(NumericRoundingMode::HalfEven);
    let rounded = value.checked_round_to_scale(decimals as i32, rounding)?;
    let mut text = rounded.to_text();
    let negative = text.starts_with('-');
    if negative {
        text.remove(0);
    }
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let mut whole = whole.to_string();
    if grouped {
        let mut grouped_whole = String::with_capacity(whole.len() + whole.len() / 3);
        for (index, character) in whole.chars().enumerate() {
            if index > 0 && (whole.len() - index).is_multiple_of(3) {
                grouped_whole.push_str(&grouping);
            }
            grouped_whole.push(character);
        }
        whole = grouped_whole;
    }
    let mut output = String::new();
    if negative {
        output.push('-');
    }
    output.push_str(&whole);
    if decimals > 0 {
        output.push_str(&decimal);
        output.push_str(fraction);
        output.extend(IterRepeatN('0', decimals as usize - fraction.len()));
    }
    budget.ensure_output_bytes(output.len())?;
    Ok(Value::String(output))
}

fn separator(value: Option<&Value>, default: &str) -> Result<String, ExprError> {
    match value {
        Some(Value::String(value)) if value.chars().count() == 1 => Ok(value.clone()),
        Some(_) => Err(ExprError::msg("number separators must be one character")),
        None => Ok(default.to_string()),
    }
}

fn square_root(value: &Value) -> Result<Value, ExprError> {
    square_root_numeric(parse(value)?)
}

pub(super) fn square_root_numeric(number: Numeric) -> Result<Value, ExprError> {
    let (mantissa, scale) = number.parts();
    if mantissa < 0 {
        return Err(ExprError::msg("$sqrt requires a non-negative number"));
    }
    if mantissa == 0 {
        return Ok(Value::Number(Number::from(0)));
    }
    let digits = mantissa.to_string();
    let split = digits.len().saturating_sub(scale as usize);
    let (mut whole, mut fraction) = if split == 0 {
        (
            "0".to_string(),
            format!("{}{}", "0".repeat(scale as usize - digits.len()), digits),
        )
    } else if split >= digits.len() {
        (
            format!("{}{}", digits, "0".repeat(split - digits.len())),
            String::new(),
        )
    } else {
        (digits[..split].to_string(), digits[split..].to_string())
    };
    while whole.len() % 2 != 0 {
        whole.insert(0, '0');
    }
    if fraction.len() % 2 != 0 {
        fraction.push('0');
    }
    let integer_pairs = whole.len() / 2;
    fraction.extend(IterRepeatN('0', 38usize.saturating_sub(fraction.len())));
    let source = format!("{whole}{fraction}");
    let mut root = String::with_capacity(integer_pairs + 19);
    let mut remainder = 0_i128;
    for &[first, second] in source.as_bytes().as_chunks::<2>().0 {
        let next = i128::from(first - b'0') * 10 + i128::from(second - b'0');
        remainder = remainder * 100 + next;
        let root_value = if root.is_empty() {
            0
        } else {
            root.parse::<i128>()
                .map_err(|_| ExprError::NumericOverflow)?
        };
        let trial_base = root_value * 20;
        let mut digit = 9_i128;
        while digit > 0 && (trial_base + digit) * digit > remainder {
            digit -= 1;
        }
        remainder -= (trial_base + digit) * digit;
        root.push(char::from(b'0' + digit as u8));
    }
    while root.len() <= integer_pairs + 18 {
        root.push('0');
    }
    let guard = root
        .as_bytes()
        .get(integer_pairs + 18)
        .copied()
        .unwrap_or(b'0');
    let keep_end = integer_pairs + 18;
    let odd_tie = root
        .as_bytes()
        .get(keep_end - 1)
        .is_some_and(|digit| !(digit - b'0').is_multiple_of(2));
    let round_up = guard > b'5' || (guard == b'5' && (remainder > 0 || odd_tie));
    root.truncate(keep_end);
    if round_up {
        increment_decimal(&mut root);
    }
    let point = integer_pairs;
    let mut result = if root.len() <= point {
        format!("{}{}", "0".repeat(point - root.len()), root)
    } else {
        root
    };
    if point == 0 {
        result.insert(0, '0');
        result.insert(1, '.');
    } else {
        result.insert(point, '.');
    }
    let result = Numeric::parse_text(&result).ok_or(ExprError::NumericOverflow)?;
    Ok(exact(result))
}

fn increment_decimal(value: &mut String) {
    let mut digits = value.bytes().collect::<Vec<_>>();
    for digit in digits.iter_mut().rev() {
        if *digit < b'9' {
            *digit += 1;
            *value = digits.into_iter().map(char::from).collect();
            return;
        }
        *digit = b'0';
    }
    digits.insert(0, b'1');
    *value = digits.into_iter().map(char::from).collect();
}

#[cfg(test)]
mod tests {
    use super::{format_number, parse_number, square_root};
    use crate::{EvaluationBudget, EvaluationLimits};
    use serde_json::json;

    #[test]
    fn square_root_is_decimal_and_deterministic() {
        assert_eq!(square_root(&json!(4)).expect("sqrt"), json!(2));
        assert_eq!(
            square_root(&json!(2)).expect("sqrt two"),
            json!("1.414213562373095049")
        );
        assert_eq!(
            square_root(&json!(0.25)).expect("sqrt fraction"),
            json!(0.5)
        );
    }

    #[test]
    fn number_formatting_and_parsing_use_explicit_separators() {
        assert_eq!(
            format_number(
                &json!({"value":1234.5,"decimals":2,"grouping":true}),
                &EvaluationBudget::new(EvaluationLimits::default()).expect("budget"),
            )
            .expect("format"),
            json!("1,234.50")
        );
        assert_eq!(
            parse_number(&json!({"value":"1.234,5","decimalSeparator":",","groupSeparator":"."}))
                .expect("parse"),
            json!(1234.5)
        );
        assert!(
            parse_number(&json!({"value":"1.2,3","decimalSeparator":".","groupSeparator":","}))
                .is_err()
        );
    }
}
