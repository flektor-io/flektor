use std::{cmp::Ordering, str::FromStr};

use serde_json::{Number, Value};

use crate::ExprError;

#[derive(Clone, Debug, PartialEq)]
/// Exact integer or decimal value used by deterministic expression math.
pub enum Numeric {
    /// Signed integer that fits in the engine's checked numeric range.
    Integer(i128),
    /// Decimal represented as an integer mantissa and a base-10 scale.
    Decimal {
        /// Signed integer containing the decimal digits without a decimal point.
        mantissa: i128,
        /// Number of base-10 digits after the decimal point.
        scale: u32,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum NumericRoundingMode {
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

impl NumericRoundingMode {
    pub(crate) fn parse(value: &str) -> Result<Self, ExprError> {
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
            _ => Err(ExprError::msg("unknown decimal rounding mode")),
        }
    }
}

impl Numeric {
    pub(crate) fn compare_json_numbers(left: &Number, right: &Number) -> Ordering {
        let left_integer = left
            .as_i64()
            .map(i128::from)
            .or_else(|| left.as_u64().map(i128::from));
        let right_integer = right
            .as_i64()
            .map(i128::from)
            .or_else(|| right.as_u64().map(i128::from));
        match (left_integer, right_integer) {
            (Some(left), Some(right)) => left.cmp(&right),
            (Some(left), None) => {
                Self::compare_integer_to_float(left, right.as_f64().unwrap_or_default())
            }
            (None, Some(right)) => {
                Self::compare_integer_to_float(right, left.as_f64().unwrap_or_default()).reverse()
            }
            (None, None) => {
                let left = left.as_f64().unwrap_or_default();
                let right = right.as_f64().unwrap_or_default();
                if left == 0.0 && right == 0.0 {
                    Ordering::Equal
                } else {
                    left.total_cmp(&right)
                }
            }
        }
    }

    fn compare_integer_to_float(integer: i128, float: f64) -> Ordering {
        const MIN_SIGNED_JSON_INTEGER: f64 = -9_223_372_036_854_775_808.0;
        const ONE_PAST_MAX_UNSIGNED_JSON_INTEGER: f64 = 18_446_744_073_709_551_616.0;
        if float < MIN_SIGNED_JSON_INTEGER {
            return Ordering::Greater;
        }
        if float >= ONE_PAST_MAX_UNSIGNED_JSON_INTEGER {
            return Ordering::Less;
        }
        match integer.cmp(&(float.trunc() as i128)) {
            Ordering::Equal if float.fract() > 0.0 => Ordering::Less,
            Ordering::Equal if float.fract() < 0.0 => Ordering::Greater,
            ordering => ordering,
        }
    }

    /// Parses a JSON number while preserving its exact decimal representation.
    pub fn parse(index: usize, value: &Value) -> Result<Self, ExprError> {
        let Some(number) = value.as_number() else {
            return Err(ExprError::NonNumericItem { index });
        };
        if let Some(value) = number.as_i64() {
            return Ok(Self::Integer(i128::from(value)));
        }
        if let Some(value) = number.as_u64() {
            return Ok(Self::Integer(i128::from(value)));
        }
        Numeric::parse_text(&number.to_string()).ok_or(ExprError::NonNumericItem { index })
    }

    /// Adds two numbers with checked precision and overflow handling.
    pub fn checked_add(self, other: Self) -> Result<Self, ExprError> {
        let (left, right, scale) = match (self, other) {
            (Self::Integer(left), Self::Integer(right)) => {
                return left
                    .checked_add(right)
                    .map(Self::Integer)
                    .ok_or(ExprError::NumericOverflow);
            }
            (left, right) => {
                let (left, left_scale) = left.parts();
                let (right, right_scale) = right.parts();
                let scale = left_scale.max(right_scale);
                let left = Numeric::scale_value(left, left_scale, scale)?;
                let right = Numeric::scale_value(right, right_scale, scale)?;
                (left, right, scale)
            }
        };
        let mantissa = left.checked_add(right).ok_or(ExprError::NumericOverflow)?;
        if scale == 0 {
            Ok(Self::Integer(mantissa))
        } else {
            Ok(Self::normalized(mantissa, scale))
        }
    }

    pub(crate) fn checked_sub(self, other: &Self) -> Result<Self, ExprError> {
        let (left, left_scale) = self.parts();
        let (right, right_scale) = other.parts();
        let scale = left_scale.max(right_scale);
        let left = Self::scale_value(left, left_scale, scale)?;
        let right = Self::scale_value(right, right_scale, scale)?;
        let mantissa = left.checked_sub(right).ok_or(ExprError::NumericOverflow)?;
        Ok(Self::from_parts(mantissa, scale))
    }

    pub(crate) fn checked_neg(self) -> Result<Self, ExprError> {
        let (mantissa, scale) = self.parts();
        let mantissa = mantissa.checked_neg().ok_or(ExprError::NumericOverflow)?;
        Ok(Self::from_parts(mantissa, scale))
    }

    pub(crate) fn checked_abs(self) -> Result<Self, ExprError> {
        let (mantissa, scale) = self.parts();
        let mantissa = mantissa.checked_abs().ok_or(ExprError::NumericOverflow)?;
        Ok(Self::from_parts(mantissa, scale))
    }

    pub(crate) fn checked_mul(self, other: &Self) -> Result<Self, ExprError> {
        let (left, left_scale) = self.parts();
        let (right, right_scale) = other.parts();
        let mantissa = left.checked_mul(right).ok_or(ExprError::NumericOverflow)?;
        let scale = left_scale
            .checked_add(right_scale)
            .ok_or(ExprError::NumericOverflow)?;
        Ok(Self::from_parts(mantissa, scale))
    }

    pub(crate) fn checked_rem(self, other: &Self) -> Result<Self, ExprError> {
        let (left, left_scale) = self.parts();
        let (right, right_scale) = other.parts();
        let scale = left_scale.max(right_scale);
        let left = Self::scale_value(left, left_scale, scale)?;
        let right = Self::scale_value(right, right_scale, scale)?;
        if right == 0 {
            return Err(ExprError::NumericOverflow);
        }
        Ok(Self::from_parts(
            left.checked_rem(right).ok_or(ExprError::NumericOverflow)?,
            scale,
        ))
    }

    pub(crate) fn checked_round_to_scale(
        self,
        scale: i32,
        rounding: NumericRoundingMode,
    ) -> Result<Self, ExprError> {
        let (mantissa, current_scale) = self.parts();
        if scale < 0 {
            let discarded_scale = current_scale
                .checked_add(scale.unsigned_abs())
                .ok_or(ExprError::NumericOverflow)?;
            if discarded_scale > 38 {
                let rounded = Self::round_below_half(mantissa, rounding)?;
                let multiplier = 10_i128
                    .checked_pow(scale.unsigned_abs())
                    .ok_or(ExprError::NumericOverflow)?;
                return Ok(Self::from_parts(
                    rounded
                        .checked_mul(multiplier)
                        .ok_or(ExprError::NumericOverflow)?,
                    0,
                ));
            }
            let divisor = 10_i128
                .checked_pow(discarded_scale)
                .ok_or(ExprError::NumericOverflow)?;
            let rounded =
                Self::round_quotient(mantissa / divisor, mantissa % divisor, divisor, rounding)?;
            let multiplier = 10_i128
                .checked_pow(scale.unsigned_abs())
                .ok_or(ExprError::NumericOverflow)?;
            return Ok(Self::from_parts(
                rounded
                    .checked_mul(multiplier)
                    .ok_or(ExprError::NumericOverflow)?,
                0,
            ));
        }
        let scale = u32::try_from(scale).map_err(|_| ExprError::NumericOverflow)?;
        if scale >= current_scale {
            return Ok(self);
        }
        let discarded_scale = current_scale - scale;
        if discarded_scale > 38 {
            return Ok(Self::from_parts(
                Self::round_below_half(mantissa, rounding)?,
                scale,
            ));
        }
        let divisor = 10_i128
            .checked_pow(discarded_scale)
            .ok_or(ExprError::NumericOverflow)?;
        let quotient = mantissa / divisor;
        let remainder = mantissa % divisor;
        let rounded = Self::round_quotient(quotient, remainder, divisor, rounding)?;
        Ok(Self::from_parts(rounded, scale))
    }

    pub(crate) fn checked_div(
        self,
        other: &Self,
        precision: u32,
        rounding: NumericRoundingMode,
    ) -> Result<Self, ExprError> {
        let (left, left_scale) = self.parts();
        let (right, right_scale) = other.parts();
        if right == 0 {
            return Err(ExprError::NumericOverflow);
        }
        let exponent = i64::from(precision) + i64::from(right_scale) - i64::from(left_scale);
        let (numerator, denominator) = if exponent >= 0 {
            let factor = 10_i128
                .checked_pow(u32::try_from(exponent).map_err(|_| ExprError::NumericOverflow)?)
                .ok_or(ExprError::NumericOverflow)?;
            (
                left.checked_mul(factor).ok_or(ExprError::NumericOverflow)?,
                right,
            )
        } else {
            let factor = 10_i128
                .checked_pow(u32::try_from(-exponent).map_err(|_| ExprError::NumericOverflow)?)
                .ok_or(ExprError::NumericOverflow)?;
            (
                left,
                right
                    .checked_mul(factor)
                    .ok_or(ExprError::NumericOverflow)?,
            )
        };
        let quotient = numerator
            .checked_div(denominator)
            .ok_or(ExprError::NumericOverflow)?;
        let remainder = numerator
            .checked_rem(denominator)
            .ok_or(ExprError::NumericOverflow)?;
        let rounded = Self::round_quotient(quotient, remainder, denominator, rounding)?;
        Ok(Self::from_parts(rounded, precision))
    }

    fn round_quotient(
        quotient: i128,
        remainder: i128,
        divisor: i128,
        rounding: NumericRoundingMode,
    ) -> Result<i128, ExprError> {
        if remainder == 0 || rounding == NumericRoundingMode::TowardZero {
            return Ok(quotient);
        }
        let negative = (remainder < 0) ^ (divisor < 0);
        let increment = match rounding {
            NumericRoundingMode::TowardZero => false,
            NumericRoundingMode::AwayFromZero => true,
            NumericRoundingMode::Ceiling => !negative,
            NumericRoundingMode::Floor => negative,
            NumericRoundingMode::HalfEven
            | NumericRoundingMode::HalfAwayFromZero
            | NumericRoundingMode::HalfTowardZero
            | NumericRoundingMode::HalfCeiling
            | NumericRoundingMode::HalfFloor => {
                let remainder = remainder.unsigned_abs();
                let divisor = divisor.unsigned_abs();
                match remainder.cmp(&(divisor - remainder)) {
                    Ordering::Greater => true,
                    Ordering::Less => false,
                    Ordering::Equal => match rounding {
                        NumericRoundingMode::HalfEven => quotient % 2 != 0,
                        NumericRoundingMode::HalfAwayFromZero => true,
                        NumericRoundingMode::HalfTowardZero => false,
                        NumericRoundingMode::HalfCeiling => !negative,
                        NumericRoundingMode::HalfFloor => negative,
                        _ => false,
                    },
                }
            }
        };
        if increment {
            quotient
                .checked_add(if negative { -1 } else { 1 })
                .ok_or(ExprError::NumericOverflow)
        } else {
            Ok(quotient)
        }
    }

    fn round_below_half(mantissa: i128, rounding: NumericRoundingMode) -> Result<i128, ExprError> {
        if mantissa == 0 {
            return Ok(0);
        }
        let negative = mantissa < 0;
        let increment = match rounding {
            NumericRoundingMode::TowardZero
            | NumericRoundingMode::HalfEven
            | NumericRoundingMode::HalfAwayFromZero
            | NumericRoundingMode::HalfTowardZero
            | NumericRoundingMode::HalfCeiling
            | NumericRoundingMode::HalfFloor => false,
            NumericRoundingMode::AwayFromZero => true,
            NumericRoundingMode::Ceiling => !negative,
            NumericRoundingMode::Floor => negative,
        };
        if increment {
            Ok(if negative { -1 } else { 1 })
        } else {
            Ok(0)
        }
    }

    /// Converts this number to a floating-point approximation.
    pub fn as_f64(&self) -> f64 {
        self.text().parse::<f64>().unwrap_or(f64::NAN)
    }

    pub(crate) fn compare(&self, other: &Self) -> Ordering {
        if let (Self::Integer(left), Self::Integer(right)) = (self, other) {
            return left.cmp(right);
        }
        let (left, left_scale) = self.parts();
        let (right, right_scale) = other.parts();
        let left_negative = left < 0;
        let right_negative = right < 0;
        match (left_negative, right_negative) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            _ => {
                let magnitude = Self::compare_magnitude(left, left_scale, right, right_scale);
                if left_negative {
                    magnitude.reverse()
                } else {
                    magnitude
                }
            }
        }
    }

    /// Converts this number to a JSON number value.
    pub fn value(self) -> Value {
        let text = self.text();
        serde_json::Number::from_str(&text)
            .map(Value::Number)
            .unwrap_or(Value::Null)
    }

    pub(crate) fn exact_json_value(self) -> Value {
        match self {
            Self::Integer(value) => {
                if let Ok(value) = i64::try_from(value) {
                    Value::Number(Number::from(value))
                } else if let Ok(value) = u64::try_from(value) {
                    Value::Number(Number::from(value))
                } else {
                    Value::String(value.to_string())
                }
            }
            decimal => {
                let text = decimal.text();
                match Number::from_str(&text) {
                    Ok(number) if number.to_string() == text => Value::Number(number),
                    _ => Value::String(text),
                }
            }
        }
    }

    /// Divides by a positive integer and returns a JSON number result.
    pub fn divided_by(self, divisor: usize) -> Result<Value, ExprError> {
        if divisor == 0 {
            return Err(ExprError::NumericOverflow);
        }
        let (mut numerator, scale) = self.parts();
        let divisor = i128::try_from(divisor).map_err(|_| ExprError::NumericOverflow)?;
        let mut extra_scale = 0u32;
        while numerator % divisor != 0 && extra_scale < 18 {
            numerator = numerator
                .checked_mul(10)
                .ok_or(ExprError::NumericOverflow)?;
            extra_scale += 1;
        }
        if numerator % divisor == 0 {
            return Ok(
                Self::normalized(numerator / divisor, scale.saturating_add(extra_scale)).value(),
            );
        }
        let value = self.as_f64() / divisor as f64;
        serde_json::Number::from_f64(value)
            .map(Value::Number)
            .ok_or(ExprError::NumericOverflow)
    }

    pub(crate) fn parts(&self) -> (i128, u32) {
        match self {
            Self::Integer(value) => (*value, 0),
            Self::Decimal { mantissa, scale } => (*mantissa, *scale),
        }
    }

    fn compare_magnitude(left: i128, left_scale: u32, right: i128, right_scale: u32) -> Ordering {
        let left = left.unsigned_abs().to_string();
        let right = right.unsigned_abs().to_string();
        if left == "0" {
            return if right == "0" {
                Ordering::Equal
            } else {
                Ordering::Less
            };
        }
        if right == "0" {
            return Ordering::Greater;
        }

        let left_order = left.len() as i64 - i64::from(left_scale);
        let right_order = right.len() as i64 - i64::from(right_scale);
        match left_order.cmp(&right_order) {
            Ordering::Equal => {
                for index in 0..left.len().max(right.len()) {
                    let left_digit = left.as_bytes().get(index).copied().unwrap_or(b'0');
                    let right_digit = right.as_bytes().get(index).copied().unwrap_or(b'0');
                    match left_digit.cmp(&right_digit) {
                        Ordering::Equal => {}
                        different => return different,
                    }
                }
                Ordering::Equal
            }
            different => different,
        }
    }

    fn normalized(mut mantissa: i128, mut scale: u32) -> Self {
        while scale > 0 && mantissa % 10 == 0 {
            mantissa /= 10;
            scale -= 1;
        }
        if scale == 0 {
            Self::Integer(mantissa)
        } else {
            Self::Decimal { mantissa, scale }
        }
    }

    pub(crate) fn from_parts(mantissa: i128, scale: u32) -> Self {
        Self::normalized(mantissa, scale)
    }

    pub(crate) fn to_text(&self) -> String {
        match self {
            Self::Integer(value) => value.to_string(),
            Self::Decimal { mantissa, scale } => {
                let negative = *mantissa < 0;
                let digits = mantissa.unsigned_abs().to_string();
                let scale = *scale as usize;
                let body = if digits.len() <= scale {
                    format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
                } else {
                    let split = digits.len() - scale;
                    format!("{}.{}", &digits[..split], &digits[split..])
                };
                if negative { format!("-{body}") } else { body }
            }
        }
    }

    fn text(&self) -> String {
        self.to_text()
    }
}

impl Numeric {
    pub(crate) fn parse_text(text: &str) -> Option<Numeric> {
        let (coefficient, exponent) = match text.split_once(['e', 'E']) {
            Some((value, exponent)) => (value, exponent.parse::<i32>().ok()?),
            None => (text, 0),
        };
        if !coefficient.contains('.') && exponent == 0 {
            return coefficient.parse::<i128>().ok().map(Numeric::Integer);
        }
        let negative = coefficient.starts_with('-');
        let digits = coefficient.trim_start_matches(['-', '+']);
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        if (whole.is_empty() && fraction.is_empty())
            || !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        let mut mantissa = format!("{whole}{fraction}").parse::<i128>().ok()?;
        if negative {
            mantissa = mantissa.checked_neg()?;
        }
        let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
        if scale < 0 {
            let factor = 10_i128.checked_pow(scale.unsigned_abs())?;
            return mantissa.checked_mul(factor).map(Numeric::Integer);
        }
        Some(Numeric::normalized(mantissa, u32::try_from(scale).ok()?))
    }

    fn scale_value(value: i128, from: u32, to: u32) -> Result<i128, ExprError> {
        let factor = 10_i128
            .checked_pow(to.saturating_sub(from))
            .ok_or(ExprError::NumericOverflow)?;
        value.checked_mul(factor).ok_or(ExprError::NumericOverflow)
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{ExprError, Numeric, NumericRoundingMode};
    use proptest::prelude::*;
    use serde_json::json;

    #[test]
    fn a_decimal_that_carries_no_scale_adds_as_an_integer() {
        // Arrange
        let unscaled = Numeric::Decimal {
            mantissa: 5,
            scale: 0,
        };

        // Act
        let sum = unscaled.checked_add(Numeric::Integer(2)).expect("sum");

        // Assert
        assert_eq!(sum, Numeric::Integer(7));
    }

    #[test]
    fn a_number_written_with_an_exponent_is_parsed_through_it() {
        // Arrange
        let large = json!(1e30);
        let negative_decimal = json!(-1.5);

        // Act
        let parsed_large = Numeric::parse(0, &large).expect("numeric");
        let parsed_negative = Numeric::parse(0, &negative_decimal).expect("numeric");

        // Assert
        assert_eq!(parsed_large, Numeric::Integer(10_i128.pow(30)));
        assert_eq!(
            parsed_negative,
            Numeric::Decimal {
                mantissa: -15,
                scale: 1
            }
        );
    }

    #[test]
    fn text_that_is_not_a_number_is_not_parsed() {
        // Arrange
        let cases = ["abc", "1.2.3", "", "1e", "1.5e999999999999"];

        // Act
        let parsed = cases.map(Numeric::parse_text);

        // Assert
        assert!(parsed.iter().all(Option::is_none));
    }

    #[test]
    fn a_decimal_that_normalizes_to_an_integer_is_reported_as_one() {
        // Arrange
        let value = json!(2.0);

        // Act
        let parsed = Numeric::parse(0, &value).expect("numeric");

        // Assert
        assert_eq!(parsed, Numeric::Integer(2));
    }

    #[test]
    fn an_integer_keeps_its_shape_when_normalized() {
        // Arrange
        let integer = Numeric::Integer(7);

        // Act
        let sum = integer
            .clone()
            .checked_add(Numeric::Integer(0))
            .expect("sum");

        // Assert
        assert_eq!(sum, integer);
    }

    #[test]
    fn a_decimal_at_the_mantissa_bounds_keeps_its_sign_as_a_float() {
        // Arrange
        let huge = Numeric::Decimal {
            mantissa: i128::MAX,
            scale: 40,
        };
        let tiny = Numeric::Decimal {
            mantissa: i128::MIN,
            scale: 40,
        };

        // Act
        let positive = huge.as_f64();
        let negative = tiny.as_f64();

        // Assert
        assert!(positive > 0.0);
        assert!(negative < 0.0);
    }

    #[test]
    fn a_positive_exponent_that_cancels_the_scale_becomes_an_integer() {
        // Arrange
        let value = json!(1.5e2);

        // Act
        let parsed = Numeric::parse(0, &value).expect("numeric");

        // Assert
        assert_eq!(parsed, Numeric::Integer(150));
    }

    #[test]
    fn adding_two_opposite_integers_normalizes_to_zero() {
        // Arrange
        let left = Numeric::Integer(-3);
        let right = Numeric::Integer(3);

        // Act
        let sum = left.checked_add(right).expect("sum");

        // Assert
        assert_eq!(sum, Numeric::Integer(0));
        assert_eq!(sum.value(), json!(0));
    }

    #[test]
    fn a_negative_decimal_reports_that_it_is_negative_through_its_float() {
        // Arrange
        let negative = Numeric::Decimal {
            mantissa: -125,
            scale: 2,
        };
        let negative_integer = Numeric::Integer(-4);

        // Act
        let decimal_float = negative.as_f64();
        let integer_float = negative_integer.as_f64();

        // Assert
        assert!(decimal_float < 0.0);
        assert!(integer_float < 0.0);
    }

    #[test]
    fn an_integer_and_a_decimal_are_parsed_from_their_json_numbers() {
        // Arrange
        let integer = json!(12);
        let decimal = json!(1.25);

        // Act
        let parsed_integer = Numeric::parse(0, &integer).expect("numeric");
        let parsed_decimal = Numeric::parse(1, &decimal).expect("numeric");

        // Assert
        assert_eq!(parsed_integer, Numeric::Integer(12));
        assert_eq!(
            parsed_decimal,
            Numeric::Decimal {
                mantissa: 125,
                scale: 2
            }
        );
    }

    #[test]
    fn a_non_numeric_value_reports_the_item_that_failed() {
        // Arrange
        let value = json!("x");

        // Act
        let result = Numeric::parse(3, &value);

        // Assert
        assert!(matches!(
            result,
            Err(ExprError::NonNumericItem { index: 3 })
        ));
    }

    #[test]
    fn adding_two_integers_stays_an_integer_and_reports_an_overflow() {
        // Arrange
        let left = Numeric::Integer(2);
        let right = Numeric::Integer(3);

        // Act
        let sum = left.checked_add(right).expect("sum");
        let overflow = Numeric::Integer(i128::MAX).checked_add(Numeric::Integer(1));

        // Assert
        assert_eq!(sum, Numeric::Integer(5));
        assert!(matches!(overflow, Err(ExprError::NumericOverflow)));
    }

    #[test]
    fn adding_across_scales_aligns_them_and_normalizes_the_result() {
        // Arrange
        let decimal = Numeric::Decimal {
            mantissa: 125,
            scale: 2,
        };
        let integer = Numeric::Integer(1);

        // Act
        let mixed = decimal.clone().checked_add(integer).expect("sum");
        let whole = decimal
            .checked_add(Numeric::Decimal {
                mantissa: 75,
                scale: 2,
            })
            .expect("sum");

        // Assert
        assert_eq!(
            mixed,
            Numeric::Decimal {
                mantissa: 225,
                scale: 2
            }
        );
        assert_eq!(whole, Numeric::Integer(2));
    }

    #[test]
    fn a_scaled_addition_that_overflows_is_reported() {
        // Arrange
        let large = Numeric::Decimal {
            mantissa: i128::MAX,
            scale: 1,
        };
        let other = Numeric::Integer(i128::MAX);

        // Act
        let result = large.checked_add(other);

        // Assert
        assert!(matches!(result, Err(ExprError::NumericOverflow)));
    }

    #[test]
    fn a_numeric_renders_as_a_json_number() {
        // Arrange
        let integer = Numeric::Integer(-5);
        let decimal = Numeric::Decimal {
            mantissa: -125,
            scale: 2,
        };
        let small = Numeric::Decimal {
            mantissa: 5,
            scale: 3,
        };

        // Act
        let integer_value = integer.value();
        let decimal_value = decimal.value();
        let small_value = small.value();

        // Assert
        assert_eq!(integer_value, json!(-5));
        assert_eq!(decimal_value.to_string(), "-1.25");
        assert_eq!(small_value.to_string(), "0.005");
    }

    #[test]
    fn a_numeric_converts_to_a_float() {
        // Arrange
        let integer = Numeric::Integer(3);
        let decimal = Numeric::Decimal {
            mantissa: 125,
            scale: 2,
        };

        // Act
        let integer_float = integer.as_f64();
        let decimal_float = decimal.as_f64();

        // Assert
        assert_eq!(integer_float, 3.0);
        assert_eq!(decimal_float, 1.25);
    }

    #[test]
    fn dividing_reports_an_exact_quotient_when_one_exists() {
        // Arrange
        let value = Numeric::Integer(10);

        // Act
        let exact = value.divided_by(4).expect("quotient");

        // Assert
        assert_eq!(exact.to_string(), "2.5");
    }

    #[test]
    fn dividing_by_zero_is_rejected() {
        // Arrange
        let value = Numeric::Integer(10);

        // Act
        let result = value.divided_by(0);

        // Assert
        assert!(matches!(result, Err(ExprError::NumericOverflow)));
    }

    #[test]
    fn a_repeating_quotient_falls_back_to_a_float() {
        // Arrange
        let value = Numeric::Integer(10);

        // Act
        let quotient = value.divided_by(3).expect("quotient");

        // Assert
        assert!(
            quotient
                .as_f64()
                .is_some_and(|item| (item - 3.3333).abs() < 0.001)
        );
    }

    #[test]
    fn exponent_notation_is_parsed_into_an_integer_or_a_decimal() {
        // Arrange
        let positive = json!(1.5e3);
        let negative = json!(1.5e-3);

        // Act
        let scaled_up = Numeric::parse(0, &positive).expect("numeric");
        let scaled_down = Numeric::parse(1, &negative).expect("numeric");

        // Assert
        assert_eq!(scaled_up.value().to_string(), "1500");
        assert_eq!(scaled_down.value().to_string(), "0.0015");
    }

    #[test]
    fn a_numeric_compares_and_clones_by_value() {
        // Arrange
        let value = Numeric::Decimal {
            mantissa: 1,
            scale: 1,
        };

        // Act
        let cloned = value.clone();

        // Assert
        assert_eq!(cloned, value);
        assert_ne!(value, Numeric::Integer(1));
        assert!(format!("{value:?}").contains("Decimal"));
    }

    #[test]
    fn exact_comparison_preserves_large_integer_and_decimal_ordering() {
        let cases = [
            ("9007199254740992", "9007199254740993", Ordering::Less),
            (
                "9223372036854775807",
                "9223372036854775806",
                Ordering::Greater,
            ),
            (
                "-9223372036854775808",
                "-9223372036854775807",
                Ordering::Less,
            ),
            ("1.2", "1.2001", Ordering::Less),
            ("-0.03", "-0.02", Ordering::Less),
            ("1000", "1e3", Ordering::Equal),
        ];

        for (left, right, expected) in cases {
            let left = Numeric::parse_text(left).expect("valid left number");
            let right = Numeric::parse_text(right).expect("valid right number");
            assert_eq!(left.compare(&right), expected, "{left:?} vs {right:?}");
        }
    }

    #[test]
    fn subtracting_the_minimum_integer_from_itself_does_not_negate_first() {
        assert_eq!(
            Numeric::Integer(i128::MIN)
                .checked_sub(&Numeric::Integer(i128::MIN))
                .expect("difference"),
            Numeric::Integer(0)
        );
    }

    proptest! {
        #[test]
        fn rounding_is_idempotent_for_all_named_modes(value in -1_000_000_i64..1_000_000, scale in -3_i32..4) {
            for mode in [
                NumericRoundingMode::TowardZero,
                NumericRoundingMode::AwayFromZero,
                NumericRoundingMode::Ceiling,
                NumericRoundingMode::Floor,
                NumericRoundingMode::HalfEven,
                NumericRoundingMode::HalfAwayFromZero,
                NumericRoundingMode::HalfTowardZero,
                NumericRoundingMode::HalfCeiling,
                NumericRoundingMode::HalfFloor,
            ] {
                let rounded = Numeric::Integer(i128::from(value))
                    .checked_round_to_scale(scale, mode)
                    .expect("rounded value");
                let twice_rounded = rounded.clone()
                    .checked_round_to_scale(scale, mode)
                    .expect("second rounding");
                prop_assert_eq!(twice_rounded, rounded);
            }
        }

        #[test]
        fn half_even_rounding_is_monotone(left in -1_000_000_i64..1_000_000, right in -1_000_000_i64..1_000_000, scale in -3_i32..4) {
            let (left, right) = if left <= right { (left, right) } else { (right, left) };
            let left = Numeric::Integer(i128::from(left))
                .checked_round_to_scale(scale, NumericRoundingMode::HalfEven)
                .expect("left rounding");
            let right = Numeric::Integer(i128::from(right))
                .checked_round_to_scale(scale, NumericRoundingMode::HalfEven)
                .expect("right rounding");
            prop_assert!(!left.compare(&right).is_gt());
        }
    }
}
