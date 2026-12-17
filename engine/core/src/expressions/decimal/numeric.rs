use std::cmp::Ordering;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::io::{Error as IoError, ErrorKind, Result as IoResult, Write};
use std::str::FromStr;
use std::str::from_utf8 as StrFromUtf8;

use ethnum::I256;
use flektor_contracts::domain::utils::MAX_SAFE_INTEGER;
use serde_json::{Number, Value};

use crate::ExprError;

use super::{MAX_DECIMAL_EXPONENT, MAX_PRECISION, RoundingMode, decimal_error};

const MAX_COEFFICIENT_DIGITS: usize = 80;
const DECIMAL_TEXT_CAPACITY: usize = 256;

#[derive(Clone)]
struct StackWriter {
    bytes: [u8; DECIMAL_TEXT_CAPACITY],
    length: usize,
}

impl StackWriter {
    fn as_str(&self) -> Result<&str, ExprError> {
        StrFromUtf8(&self.bytes[..self.length]).map_err(|_| decimal_error("serialization failed"))
    }
}

impl Default for StackWriter {
    fn default() -> Self {
        Self {
            bytes: [0; DECIMAL_TEXT_CAPACITY],
            length: 0,
        }
    }
}

impl Write for StackWriter {
    fn write(&mut self, bytes: &[u8]) -> IoResult<usize> {
        let end = self
            .length
            .checked_add(bytes.len())
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| IoError::new(ErrorKind::WriteZero, "stack writer capacity exceeded"))?;
        self.bytes[self.length..end].copy_from_slice(bytes);
        self.length = end;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Decimal {
    coefficient: Coefficient,
    scale: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Coefficient {
    Small(i128),
    Wide(I256),
}

impl Coefficient {
    const ZERO: Self = Self::Small(0);
    const ONE: Self = Self::Small(1);

    fn from_i128(value: i128) -> Self {
        Self::Small(value)
    }

    fn from_wide(value: I256) -> Self {
        i128::try_from(value).map_or(Self::Wide(value), Self::Small)
    }

    fn wide(self) -> I256 {
        match self {
            Self::Small(value) => I256::new(value),
            Self::Wide(value) => value,
        }
    }

    fn is_zero(self) -> bool {
        self == Self::ZERO
    }

    fn is_negative(self) -> bool {
        match self {
            Self::Small(value) => value < 0,
            Self::Wide(value) => value < I256::ZERO,
        }
    }

    fn checked_add(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Small(left), Self::Small(right)) => left
                .checked_add(right)
                .map(Self::Small)
                .or_else(|| self.wide().checked_add(other.wide()).map(Self::from_wide)),
            _ => self.wide().checked_add(other.wide()).map(Self::from_wide),
        }
    }

    fn checked_sub(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Small(left), Self::Small(right)) => left
                .checked_sub(right)
                .map(Self::Small)
                .or_else(|| self.wide().checked_sub(other.wide()).map(Self::from_wide)),
            _ => self.wide().checked_sub(other.wide()).map(Self::from_wide),
        }
    }

    fn checked_mul(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Small(left), Self::Small(right)) => left
                .checked_mul(right)
                .map(Self::Small)
                .or_else(|| self.wide().checked_mul(other.wide()).map(Self::from_wide)),
            _ => self.wide().checked_mul(other.wide()).map(Self::from_wide),
        }
    }

    fn checked_div(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Small(left), Self::Small(right)) => left
                .checked_div(right)
                .map(Self::Small)
                .or_else(|| self.wide().checked_div(other.wide()).map(Self::from_wide)),
            _ => self.wide().checked_div(other.wide()).map(Self::from_wide),
        }
    }

    fn checked_rem(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Small(left), Self::Small(right)) => left
                .checked_rem(right)
                .map(Self::Small)
                .or_else(|| self.wide().checked_rem(other.wide()).map(Self::from_wide)),
            _ => self.wide().checked_rem(other.wide()).map(Self::from_wide),
        }
    }

    fn checked_neg(self) -> Option<Self> {
        match self {
            Self::Small(value) => value
                .checked_neg()
                .map(Self::Small)
                .or_else(|| self.wide().checked_neg().map(Self::from_wide)),
            Self::Wide(value) => value.checked_neg().map(Self::from_wide),
        }
    }

    fn checked_abs(self) -> Option<Self> {
        match self {
            Self::Small(value) => value
                .checked_abs()
                .map(Self::Small)
                .or_else(|| self.wide().checked_abs().map(Self::from_wide)),
            Self::Wide(value) => value.checked_abs().map(Self::from_wide),
        }
    }

    fn as_i128(self) -> Option<i128> {
        match self {
            Self::Small(value) => Some(value),
            Self::Wide(value) => i128::try_from(value).ok(),
        }
    }

    fn write_abs_digits(
        self,
        digits: &mut [u8; MAX_COEFFICIENT_DIGITS],
    ) -> Result<usize, ExprError> {
        let mut cursor = digits.len();
        match self {
            Self::Small(value) => {
                let mut magnitude = value.unsigned_abs();
                if magnitude == 0 {
                    cursor -= 1;
                    digits[cursor] = b'0';
                }
                while magnitude > 0 {
                    cursor -= 1;
                    digits[cursor] = b'0' + (magnitude % 10) as u8;
                    magnitude /= 10;
                }
            }
            Self::Wide(value) => {
                let mut magnitude = value
                    .checked_abs()
                    .ok_or_else(|| decimal_error("overflow"))?;
                if magnitude == I256::ZERO {
                    cursor -= 1;
                    digits[cursor] = b'0';
                }
                while magnitude > I256::ZERO {
                    cursor -= 1;
                    let remainder = magnitude % I256::new(10);
                    digits[cursor] = b'0'
                        + u8::try_from(remainder)
                            .map_err(|_| decimal_error("serialization failed"))?;
                    magnitude /= I256::new(10);
                }
            }
        }
        Ok(digits.len() - cursor)
    }
}

impl Ord for Coefficient {
    fn cmp(&self, other: &Self) -> Ordering {
        match (*self, *other) {
            (Self::Small(left), Self::Small(right)) => left.cmp(&right),
            _ => self.wide().cmp(&other.wide()),
        }
    }
}

impl PartialOrd for Coefficient {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Display for Coefficient {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Small(value) => Display::fmt(value, formatter),
            Self::Wide(value) => Display::fmt(value, formatter),
        }
    }
}

impl Decimal {
    pub(super) const ZERO: Self = Self {
        coefficient: Coefficient::ZERO,
        scale: 0,
    };

    pub(super) const ONE: Self = Self {
        coefficient: Coefficient::ONE,
        scale: 0,
    };

    pub(super) fn from_i128(value: i128) -> Self {
        Self {
            coefficient: Coefficient::from_i128(value),
            scale: 0,
        }
    }

    pub(super) fn parse(
        text: &str,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        if text.is_empty() || precision == 0 || precision > MAX_PRECISION {
            return Err(decimal_error("syntax error"));
        }

        let bytes = text.as_bytes();
        let mut index = 0usize;
        let negative = match bytes.first() {
            Some(b'-') => {
                index += 1;
                true
            }
            Some(b'+') => {
                index += 1;
                false
            }
            _ => false,
        };
        let mut coefficient = Coefficient::ZERO;
        let mut digits = 0usize;
        let mut fractional_digits = 0i32;
        let mut decimal_point = false;
        let mut saw_digit = false;

        while let Some(byte) = bytes.get(index).copied() {
            match byte {
                b'0'..=b'9' => {
                    saw_digit = true;
                    digits += 1;
                    coefficient = coefficient
                        .checked_mul(Coefficient::from_i128(10))
                        .and_then(|value| {
                            value.checked_add(Coefficient::from_i128(i128::from(byte - b'0')))
                        })
                        .ok_or_else(|| decimal_error("overflow"))?;
                    if decimal_point {
                        fractional_digits = fractional_digits
                            .checked_add(1)
                            .ok_or_else(|| decimal_error("overflow"))?;
                    }
                    index += 1;
                }
                b'.' if !decimal_point => {
                    decimal_point = true;
                    index += 1;
                }
                _ => break,
            }
        }
        if !saw_digit || digits > 76 {
            return Err(decimal_error("syntax error"));
        }

        let exponent = match bytes.get(index).copied() {
            Some(b'e' | b'E') => parse_exponent(&bytes[index + 1..])?,
            Some(_) => return Err(decimal_error("syntax error")),
            None => 0,
        };
        let scale = fractional_digits
            .checked_sub(exponent)
            .filter(|scale| scale.unsigned_abs() <= MAX_DECIMAL_EXPONENT)
            .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
        if index < bytes.len() && !matches!(bytes[index], b'e' | b'E') {
            return Err(decimal_error("syntax error"));
        }
        let mut value = Self { coefficient, scale };
        if negative {
            value.coefficient = value
                .coefficient
                .checked_neg()
                .ok_or_else(|| decimal_error("overflow"))?;
        }
        value = value.normalized()?;
        value.round_precision(precision, rounding)
    }

    pub(super) fn parse_json_number(
        text: &str,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        Self::parse(text, precision, rounding)
    }

    pub(super) fn checked_add(
        self,
        other: Self,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        let scale = self.scale.max(other.scale);
        let left = self.align_coefficient(scale)?;
        let right = other.align_coefficient(scale)?;
        Self {
            coefficient: left
                .checked_add(right)
                .ok_or_else(|| decimal_error("overflow"))?,
            scale,
        }
        .normalized()?
        .round_precision(precision, rounding)
    }

    pub(super) fn checked_sub(
        self,
        other: Self,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        let other = Self {
            coefficient: other
                .coefficient
                .checked_neg()
                .ok_or_else(|| decimal_error("overflow"))?,
            scale: other.scale,
        };
        self.checked_add(other, precision, rounding)
    }

    pub(super) fn checked_mul(
        self,
        other: Self,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        let scale = self
            .scale
            .checked_add(other.scale)
            .filter(|scale| scale.unsigned_abs() <= MAX_DECIMAL_EXPONENT * 2)
            .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
        Self {
            coefficient: self
                .coefficient
                .checked_mul(other.coefficient)
                .ok_or_else(|| decimal_error("overflow"))?,
            scale,
        }
        .normalized()?
        .round_precision(precision, rounding)
    }

    pub(super) fn checked_div(
        self,
        other: Self,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        if other.coefficient.is_zero() {
            return Err(decimal_error("division by zero"));
        }
        if self.coefficient.is_zero() {
            return Ok(Self::ZERO);
        }

        let negative = self.coefficient.is_negative() != other.coefficient.is_negative();
        let numerator = self
            .coefficient
            .checked_abs()
            .ok_or_else(|| decimal_error("overflow"))?;
        let denominator = other
            .coefficient
            .checked_abs()
            .ok_or_else(|| decimal_error("overflow"))?;
        let numerator_digits = decimal_digits(numerator);
        let denominator_digits = decimal_digits(denominator);
        let digit_delta = i32::try_from(numerator_digits)
            .and_then(|left| i32::try_from(denominator_digits).map(|right| left - right))
            .map_err(|_| decimal_error("overflow"))?;
        let ratio_order = if digit_delta >= 0 {
            if numerator
                < denominator
                    .checked_mul(pow10(digit_delta as u32)?)
                    .ok_or_else(|| decimal_error("overflow"))?
            {
                digit_delta - 1
            } else {
                digit_delta
            }
        } else if numerator
            .checked_mul(pow10(digit_delta.unsigned_abs())?)
            .ok_or_else(|| decimal_error("overflow"))?
            < denominator
        {
            digit_delta - 1
        } else {
            digit_delta
        };
        let result_order = ratio_order
            .checked_add(other.scale - self.scale)
            .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
        let result_scale = i32::from(precision)
            .checked_sub(1)
            .and_then(|value| value.checked_sub(result_order))
            .filter(|scale| scale.unsigned_abs() <= MAX_DECIMAL_EXPONENT * 2)
            .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
        let shift = result_scale + (other.scale - self.scale);
        let (scaled_numerator, scaled_denominator) = if shift >= 0 {
            (
                numerator
                    .checked_mul(pow10(shift as u32)?)
                    .ok_or_else(|| decimal_error("overflow"))?,
                denominator,
            )
        } else {
            (
                numerator,
                denominator
                    .checked_mul(pow10(shift.unsigned_abs())?)
                    .ok_or_else(|| decimal_error("overflow"))?,
            )
        };
        let quotient = scaled_numerator
            .checked_div(scaled_denominator)
            .ok_or_else(|| decimal_error("division by zero"))?;
        let remainder = scaled_numerator
            .checked_rem(scaled_denominator)
            .ok_or_else(|| decimal_error("division by zero"))?;
        let coefficient =
            round_quotient(quotient, remainder, scaled_denominator, negative, rounding)?;
        Self {
            coefficient,
            scale: result_scale,
        }
        .normalized()
    }

    pub(super) fn checked_rem(
        self,
        other: Self,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        if other.coefficient.is_zero() {
            return Err(decimal_error("division by zero"));
        }
        let scale = self.scale.max(other.scale);
        let left = self.align_coefficient(scale)?;
        let right = other.align_coefficient(scale)?;
        Self {
            coefficient: left
                .checked_rem(right)
                .ok_or_else(|| decimal_error("division by zero"))?,
            scale,
        }
        .normalized()?
        .round_precision(precision, rounding)
    }

    pub(super) fn checked_pow(
        self,
        exponent: i32,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        if exponent.unsigned_abs() > 1024 {
            return Err(decimal_error("exponent limit exceeded"));
        }
        if exponent == 0 {
            return Ok(Self::ONE);
        }
        let mut remaining = exponent.unsigned_abs();
        let mut base = self;
        let mut result = Self::ONE;
        while remaining > 0 {
            if remaining & 1 == 1 {
                result = result.checked_mul(base, precision, rounding)?;
            }
            remaining >>= 1;
            if remaining > 0 {
                base = base.checked_mul(base, precision, rounding)?;
            }
        }
        if exponent < 0 {
            Self::ONE.checked_div(result, precision, rounding)
        } else {
            Ok(result)
        }
    }

    pub(super) fn sqrt(self, precision: u8, rounding: RoundingMode) -> Result<Self, ExprError> {
        if self.coefficient.is_negative() {
            return Err(decimal_error("domain error"));
        }
        if self.coefficient.is_zero() {
            return Ok(Self::ZERO);
        }
        let order = i32::try_from(decimal_digits(self.coefficient) - 1)
            .map_err(|_| decimal_error("overflow"))?
            - self.scale;
        let root_order = order.div_euclid(2);
        let mut current = Self {
            coefficient: Coefficient::ONE,
            scale: -root_order,
        };
        let two = Self::from_i128(2);
        for _ in 0..(usize::from(precision) * 8 + 64) {
            let quotient = self.checked_div(current, precision, rounding)?;
            let next = current
                .checked_add(quotient, precision, rounding)?
                .checked_div(two, precision, rounding)?;
            if next == current {
                return Ok(next);
            }
            current = next;
        }
        Err(decimal_error("evaluation did not converge"))
    }

    pub(super) fn exp(self, precision: u8, rounding: RoundingMode) -> Result<Self, ExprError> {
        let maximum = Self::from_i128(64);
        if self.abs()?.compare(maximum)? == Ordering::Greater {
            return Err(decimal_error("domain error"));
        }
        let mut total = Self::ONE;
        let mut term = Self::ONE;
        for index in 1..(usize::from(precision) * 8 + 512) {
            term = term.checked_mul(self, precision, rounding)?.checked_div(
                Self::from_i128(index as i128),
                precision,
                rounding,
            )?;
            let next = total.checked_add(term, precision, rounding)?;
            if next == total {
                return Ok(next);
            }
            total = next;
        }
        Err(decimal_error("evaluation did not converge"))
    }

    pub(super) fn ln(self, precision: u8, rounding: RoundingMode) -> Result<Self, ExprError> {
        if self.coefficient <= Coefficient::ZERO {
            return Err(decimal_error("domain error"));
        }
        let two = Self::from_i128(2);
        let mut normalized = self;
        let mut exponent = 0i32;
        for _ in 0..(MAX_DECIMAL_EXPONENT * 4) {
            if normalized.compare(two)? != Ordering::Less {
                normalized = normalized.checked_div(two, precision, rounding)?;
                exponent += 1;
            } else if normalized.compare(Self::ONE)? == Ordering::Less {
                normalized = normalized.checked_mul(two, precision, rounding)?;
                exponent -= 1;
            } else {
                break;
            }
        }
        if normalized.compare(Self::ONE)? == Ordering::Less
            || normalized.compare(two)? != Ordering::Less
        {
            return Err(decimal_error("exponent limit exceeded"));
        }

        let numerator = normalized.checked_sub(Self::ONE, precision, rounding)?;
        let denominator = normalized.checked_add(Self::ONE, precision, rounding)?;
        let z = numerator.checked_div(denominator, precision, rounding)?;
        let z_squared = z.checked_mul(z, precision, rounding)?;
        let mut term = z;
        let mut total = z;
        for odd in (3..(usize::from(precision) * 4 + 64)).step_by(2) {
            term = term.checked_mul(z_squared, precision, rounding)?;
            let addend = term.checked_div(Self::from_i128(odd as i128), precision, rounding)?;
            let next = total.checked_add(addend, precision, rounding)?;
            if next == total {
                break;
            }
            total = next;
        }
        let logarithm_of_normalized = total.checked_mul(two, precision, rounding)?;
        let ln_two = Self::parse(
            "0.6931471805599453094172321214581765680755",
            precision,
            rounding,
        )?;
        logarithm_of_normalized.checked_add(
            ln_two.checked_mul(Self::from_i128(i128::from(exponent)), precision, rounding)?,
            precision,
            rounding,
        )
    }

    pub(super) fn log10(self, precision: u8, rounding: RoundingMode) -> Result<Self, ExprError> {
        let logarithm = self.ln(precision, rounding)?;
        let ln_ten = Self::parse(
            "2.3025850929940456840179914546843642076011",
            precision,
            rounding,
        )?;
        logarithm.checked_div(ln_ten, precision, rounding)
    }

    pub(super) fn nth_root(
        self,
        degree: u32,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        if !(2..=64).contains(&degree) {
            return Err(decimal_error("exponent limit exceeded"));
        }
        let negative = self.coefficient.is_negative();
        if negative && degree.is_multiple_of(2) {
            return Err(decimal_error("domain error"));
        }
        if self.coefficient.is_zero() {
            return Ok(Self::ZERO);
        }
        let absolute = self.abs()?;
        if degree == 2 {
            let root = absolute.sqrt(precision, rounding)?;
            return if negative {
                root.checked_neg()
            } else {
                Ok(root)
            };
        }
        let order = i32::try_from(decimal_digits(absolute.coefficient) - 1)
            .map_err(|_| decimal_error("overflow"))?
            - absolute.scale;
        let root_order = order.div_euclid(degree as i32);
        let mut guess = Self {
            coefficient: Coefficient::ONE,
            scale: -root_order,
        };
        let divisor = Self::from_i128(i128::from(degree));
        let multiplier = Self::from_i128(i128::from(degree - 1));
        for _ in 0..(usize::from(precision) * 8 + 512) {
            let denominator = guess.checked_pow(degree as i32 - 1, precision, rounding)?;
            let quotient = absolute.checked_div(denominator, precision, rounding)?;
            let next = guess
                .checked_mul(multiplier, precision, rounding)?
                .checked_add(quotient, precision, rounding)?
                .checked_div(divisor, precision, rounding)?;
            if next == guess {
                return if negative {
                    next.checked_neg()
                } else {
                    Ok(next)
                };
            }
            guess = next;
        }
        Err(decimal_error("evaluation did not converge"))
    }

    pub(super) fn round_to_scale(
        self,
        scale: i32,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        if scale.unsigned_abs() > MAX_DECIMAL_EXPONENT * 2 {
            return Err(decimal_error("scale limit exceeded"));
        }
        let drop_digits = self.scale - scale;
        if drop_digits <= 0 {
            return self.normalized();
        }
        let divisor = pow10(drop_digits as u32)?;
        let negative = self.coefficient.is_negative();
        let magnitude = self
            .coefficient
            .checked_abs()
            .ok_or_else(|| decimal_error("overflow"))?;
        let quotient = magnitude
            .checked_div(divisor)
            .ok_or_else(|| decimal_error("division by zero"))?;
        let remainder = magnitude
            .checked_rem(divisor)
            .ok_or_else(|| decimal_error("division by zero"))?;
        let coefficient = round_quotient(quotient, remainder, divisor, negative, rounding)?;
        Self { coefficient, scale }.normalized()
    }

    pub(super) fn round_precision(
        self,
        precision: u8,
        rounding: RoundingMode,
    ) -> Result<Self, ExprError> {
        if precision == 0 || precision > MAX_PRECISION {
            return Err(decimal_error("precision limit exceeded"));
        }
        let digits = decimal_digits(self.coefficient);
        if digits <= usize::from(precision) {
            return Ok(self);
        }
        let drop_digits = i32::try_from(digits - usize::from(precision))
            .map_err(|_| decimal_error("overflow"))?;
        let scale = self
            .scale
            .checked_sub(drop_digits)
            .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
        self.round_to_scale(scale, rounding)
    }

    pub(super) fn checked_neg(self) -> Result<Self, ExprError> {
        Ok(Self {
            coefficient: self
                .coefficient
                .checked_neg()
                .ok_or_else(|| decimal_error("overflow"))?,
            scale: self.scale,
        })
    }

    pub(super) fn abs(self) -> Result<Self, ExprError> {
        Ok(Self {
            coefficient: self
                .coefficient
                .checked_abs()
                .ok_or_else(|| decimal_error("overflow"))?,
            scale: self.scale,
        })
    }

    pub(super) fn compare(self, other: Self) -> Result<Ordering, ExprError> {
        if self.coefficient.is_zero() {
            return Ok(if other.coefficient.is_zero() {
                Ordering::Equal
            } else if other.coefficient.is_negative() {
                Ordering::Greater
            } else {
                Ordering::Less
            });
        }
        if other.coefficient.is_zero() {
            return Ok(if self.coefficient.is_negative() {
                Ordering::Less
            } else {
                Ordering::Greater
            });
        }
        let left_negative = self.coefficient.is_negative();
        let right_negative = other.coefficient.is_negative();
        match (left_negative, right_negative) {
            (true, false) => Ok(Ordering::Less),
            (false, true) => Ok(Ordering::Greater),
            _ => {
                let left = self
                    .coefficient
                    .checked_abs()
                    .ok_or_else(|| decimal_error("overflow"))?;
                let right = other
                    .coefficient
                    .checked_abs()
                    .ok_or_else(|| decimal_error("overflow"))?;
                let left_order = i32::try_from(decimal_digits(left))
                    .map_err(|_| decimal_error("overflow"))?
                    - self.scale;
                let right_order = i32::try_from(decimal_digits(right))
                    .map_err(|_| decimal_error("overflow"))?
                    - other.scale;
                let ordering = match left_order.cmp(&right_order) {
                    Ordering::Equal => {
                        let scale = self.scale.max(other.scale);
                        let left = Self {
                            coefficient: left,
                            scale: self.scale,
                        }
                        .align_coefficient(scale)?;
                        let right = Self {
                            coefficient: right,
                            scale: other.scale,
                        }
                        .align_coefficient(scale)?;
                        left.cmp(&right)
                    }
                    different => different,
                };
                Ok(if left_negative {
                    ordering.reverse()
                } else {
                    ordering
                })
            }
        }
    }

    #[cfg(test)]
    pub(super) fn to_text(self) -> String {
        let mut bytes = [0; DECIMAL_TEXT_CAPACITY];
        let length = self
            .write_text(&mut bytes)
            .expect("bounded decimal text fits its stack buffer");
        String::from_utf8(bytes[..length].to_vec())
            .expect("decimal text contains only ASCII digits and punctuation")
    }

    fn write_text(self, output: &mut [u8; DECIMAL_TEXT_CAPACITY]) -> Result<usize, ExprError> {
        let mut digits = [0u8; MAX_COEFFICIENT_DIGITS];
        let digit_count = self.coefficient.write_abs_digits(&mut digits)?;
        let digit_start = digits.len() - digit_count;
        let mut output_len = 0usize;
        let negative = self.coefficient.is_negative();
        if negative && !self.coefficient.is_zero() {
            append_byte(output, &mut output_len, b'-')?;
        }
        if self.coefficient.is_zero() {
            append_byte(output, &mut output_len, b'0')?;
        } else if self.scale <= 0 {
            append_bytes(output, &mut output_len, &digits[digit_start..])?;
            for _ in 0..self.scale.unsigned_abs() {
                append_byte(output, &mut output_len, b'0')?;
            }
        } else if digit_count <= self.scale as usize {
            append_byte(output, &mut output_len, b'0')?;
            append_byte(output, &mut output_len, b'.')?;
            for _ in 0..(self.scale as usize - digit_count) {
                append_byte(output, &mut output_len, b'0')?;
            }
            append_bytes(output, &mut output_len, &digits[digit_start..])?;
        } else {
            let integer_digits = digit_count - self.scale as usize;
            append_bytes(
                output,
                &mut output_len,
                &digits[digit_start..digit_start + integer_digits],
            )?;
            append_byte(output, &mut output_len, b'.')?;
            append_bytes(
                output,
                &mut output_len,
                &digits[digit_start + integer_digits..],
            )?;
        }
        Ok(output_len)
    }

    fn align_coefficient(self, scale: i32) -> Result<Coefficient, ExprError> {
        let power = scale
            .checked_sub(self.scale)
            .filter(|power| *power >= 0)
            .ok_or_else(|| decimal_error("overflow"))?;
        self.coefficient
            .checked_mul(pow10(power as u32)?)
            .ok_or_else(|| decimal_error("overflow"))
    }

    fn normalized(mut self) -> Result<Self, ExprError> {
        if self.coefficient.is_zero() {
            return Ok(Self::ZERO);
        }
        while self.coefficient.checked_rem(Coefficient::from_i128(10)) == Some(Coefficient::ZERO) {
            self.coefficient = self
                .coefficient
                .checked_div(Coefficient::from_i128(10))
                .ok_or_else(|| decimal_error("overflow"))?;
            self.scale = self
                .scale
                .checked_sub(1)
                .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
        }
        if self.scale.unsigned_abs() > MAX_DECIMAL_EXPONENT * 2 {
            return Err(decimal_error("exponent limit exceeded"));
        }
        Ok(self)
    }
}

pub(super) fn round_value(
    value: Decimal,
    scale: i32,
    rounding: RoundingMode,
) -> Result<Decimal, ExprError> {
    value.round_to_scale(scale, rounding)
}

pub(super) fn parse_json_value(
    value: &serde_json::Value,
    precision: u8,
    rounding: RoundingMode,
) -> Result<Decimal, ExprError> {
    match value {
        serde_json::Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                return Ok(Decimal::from_i128(i128::from(integer)));
            }
            if let Some(integer) = number.as_u64() {
                return Decimal::from_i128(i128::from(integer))
                    .round_precision(precision, rounding);
            }
            let mut writer = StackWriter::default();
            serde_json::to_writer(&mut writer, number).map_err(|_| decimal_error("type error"))?;
            Decimal::parse_json_number(writer.as_str()?, precision, rounding)
        }
        serde_json::Value::String(text) => Decimal::parse(text, precision, rounding),
        _ => Err(decimal_error("type error")),
    }
}

pub(super) fn to_json_value(value: Decimal, force_string: bool) -> Result<Value, ExprError> {
    let mut text_buffer = [0; DECIMAL_TEXT_CAPACITY];
    let text_length = value.write_text(&mut text_buffer)?;
    let text = StrFromUtf8(&text_buffer[..text_length])
        .map_err(|_| decimal_error("serialization failed"))?;
    if force_string {
        return Ok(Value::String(text.to_owned()));
    }
    let Ok(number) = Number::from_str(text) else {
        return Ok(Value::String(text.to_owned()));
    };
    let mut canonical = StackWriter::default();
    serde_json::to_writer(&mut canonical, &number)
        .map_err(|_| decimal_error("serialization failed"))?;
    let canonical = canonical.as_str()?;
    if !is_canonical_number_safe(&number, canonical) {
        return Ok(Value::String(text.to_owned()));
    }
    let exact =
        Decimal::parse(canonical, MAX_PRECISION, RoundingMode::HalfEven).is_ok_and(|parsed| {
            parsed
                .compare(value)
                .is_ok_and(|ordering| ordering == Ordering::Equal)
        });
    if exact {
        Ok(Value::Number(number))
    } else {
        Ok(Value::String(text.to_owned()))
    }
}

fn is_canonical_number_safe(number: &Number, canonical: &str) -> bool {
    let is_floating = canonical
        .bytes()
        .any(|byte| matches!(byte, b'.' | b'e' | b'E'));
    if !is_floating {
        return canonical
            .parse::<i128>()
            .is_ok_and(|integer| integer.unsigned_abs() <= u128::from(MAX_SAFE_INTEGER));
    }
    let Some(value) = number.as_f64() else {
        return false;
    };
    value.is_finite() && !(value.fract() == 0.0 && value.abs() > MAX_SAFE_INTEGER as f64)
}

fn append_byte(
    output: &mut [u8; DECIMAL_TEXT_CAPACITY],
    length: &mut usize,
    byte: u8,
) -> Result<(), ExprError> {
    let slot = output
        .get_mut(*length)
        .ok_or_else(|| decimal_error("serialization failed"))?;
    *slot = byte;
    *length += 1;
    Ok(())
}

fn append_bytes(
    output: &mut [u8; DECIMAL_TEXT_CAPACITY],
    length: &mut usize,
    bytes: &[u8],
) -> Result<(), ExprError> {
    let end = length
        .checked_add(bytes.len())
        .filter(|end| *end <= output.len())
        .ok_or_else(|| decimal_error("serialization failed"))?;
    output[*length..end].copy_from_slice(bytes);
    *length = end;
    Ok(())
}

fn parse_exponent(bytes: &[u8]) -> Result<i32, ExprError> {
    let mut index = 0usize;
    let negative = match bytes.first() {
        Some(b'-') => {
            index += 1;
            true
        }
        Some(b'+') => {
            index += 1;
            false
        }
        _ => false,
    };
    if index == bytes.len() {
        return Err(decimal_error("syntax error"));
    }
    let mut exponent = 0i32;
    for byte in &bytes[index..] {
        if !byte.is_ascii_digit() {
            return Err(decimal_error("syntax error"));
        }
        exponent = exponent
            .checked_mul(10)
            .and_then(|value| value.checked_add(i32::from(byte - b'0')))
            .filter(|value| *value <= MAX_DECIMAL_EXPONENT as i32)
            .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
    }
    Ok(if negative { -exponent } else { exponent })
}

fn decimal_digits(value: Coefficient) -> usize {
    match value {
        Coefficient::Small(value) => {
            let mut magnitude = value.unsigned_abs();
            if magnitude == 0 {
                return 1;
            }
            let mut digits = 0usize;
            while magnitude > 0 {
                magnitude /= 10;
                digits += 1;
            }
            digits
        }
        Coefficient::Wide(value) => {
            let mut magnitude = value.checked_abs().unwrap_or(I256::ZERO);
            if magnitude == I256::ZERO {
                return 1;
            }
            let ten = I256::new(10);
            let mut digits = 0usize;
            while magnitude > I256::ZERO {
                magnitude /= ten;
                digits += 1;
            }
            digits
        }
    }
}

fn pow10(power: u32) -> Result<Coefficient, ExprError> {
    I256::new(10)
        .checked_pow(power)
        .map(Coefficient::from_wide)
        .ok_or_else(|| decimal_error("overflow"))
}

fn round_quotient(
    quotient: Coefficient,
    remainder: Coefficient,
    divisor: Coefficient,
    negative: bool,
    mode: RoundingMode,
) -> Result<Coefficient, ExprError> {
    if remainder.is_zero() {
        return Ok(if negative {
            quotient
                .checked_neg()
                .ok_or_else(|| decimal_error("overflow"))?
        } else {
            quotient
        });
    }
    let comparison = remainder.cmp(
        &divisor
            .checked_sub(remainder)
            .ok_or_else(|| decimal_error("overflow"))?,
    );
    let tie = comparison == Ordering::Equal;
    let above_half = comparison == Ordering::Greater;
    let round_up = match mode {
        RoundingMode::TowardZero => false,
        RoundingMode::AwayFromZero => true,
        RoundingMode::Ceiling => !negative,
        RoundingMode::Floor => negative,
        RoundingMode::HalfEven => {
            above_half
                || (tie
                    && quotient
                        .checked_rem(Coefficient::from_i128(2))
                        .is_some_and(|remainder| !remainder.is_zero()))
        }
        RoundingMode::HalfAwayFromZero => above_half || tie,
        RoundingMode::HalfTowardZero => above_half,
        RoundingMode::HalfCeiling => above_half || (tie && !negative),
        RoundingMode::HalfFloor => above_half || (tie && negative),
    };
    let rounded = if round_up {
        quotient
            .checked_add(Coefficient::ONE)
            .ok_or_else(|| decimal_error("overflow"))?
    } else {
        quotient
    };
    if negative {
        rounded
            .checked_neg()
            .ok_or_else(|| decimal_error("overflow"))
    } else {
        Ok(rounded)
    }
}

pub(super) fn parse_integer(value: Decimal) -> Result<i32, ExprError> {
    if value.scale > 0 {
        return Err(decimal_error("type error"));
    }
    let coefficient = value
        .coefficient
        .as_i128()
        .ok_or_else(|| decimal_error("exponent limit exceeded"))?;
    let integer = if value.scale == 0 {
        coefficient
    } else {
        coefficient
            .checked_mul(
                10_i128
                    .checked_pow(value.scale.unsigned_abs())
                    .ok_or_else(|| decimal_error("exponent limit exceeded"))?,
            )
            .ok_or_else(|| decimal_error("exponent limit exceeded"))?
    };
    i32::try_from(integer).map_err(|_| decimal_error("exponent limit exceeded"))
}

#[cfg(test)]
mod tests {
    use super::{Coefficient, Decimal};
    use crate::expressions::decimal::RoundingMode;
    use proptest::prelude::*;
    use std::cmp::Ordering as CmpOrdering;

    #[test]
    fn small_and_wide_representations_agree_on_arithmetic_and_rounding() {
        let fast_left = Decimal {
            coefficient: Coefficient::Small(123_456_789_012_345_678_901),
            scale: 4,
        };
        let wide_left = Decimal {
            coefficient: Coefficient::Wide(ethnum::I256::new(123_456_789_012_345_678_901)),
            scale: 4,
        };
        let fast_right = Decimal {
            coefficient: Coefficient::Small(-9_876_543_210_987_654_321),
            scale: 3,
        };
        let wide_right = Decimal {
            coefficient: Coefficient::Wide(ethnum::I256::new(-9_876_543_210_987_654_321)),
            scale: 3,
        };

        let fast_values = [
            fast_left.checked_add(fast_right, 38, RoundingMode::HalfEven),
            fast_left.checked_mul(fast_right, 38, RoundingMode::HalfEven),
            fast_left.checked_div(fast_right, 38, RoundingMode::HalfEven),
            fast_left.round_to_scale(5, RoundingMode::HalfEven),
        ];
        let wide_values = [
            wide_left.checked_add(wide_right, 38, RoundingMode::HalfEven),
            wide_left.checked_mul(wide_right, 38, RoundingMode::HalfEven),
            wide_left.checked_div(wide_right, 38, RoundingMode::HalfEven),
            wide_left.round_to_scale(5, RoundingMode::HalfEven),
        ];
        for (fast, wide) in fast_values.into_iter().zip(wide_values) {
            let fast = fast.expect("fast result");
            let wide = wide.expect("wide result");
            assert_eq!(fast.compare(wide).expect("comparison"), CmpOrdering::Equal);
            assert_eq!(fast.to_text(), wide.to_text());
        }
    }

    proptest! {
        #[test]
        fn fast_and_wide_paths_agree_for_bounded_arithmetic(
            left_coefficient in -1_000_000_000i64..1_000_000_000,
            right_coefficient in 1i64..10_000,
            left_scale in 0i32..8,
            right_scale in 0i32..8,
            target_scale in 0i32..8,
        ) {
            let left = Decimal::parse(
                &format!("{left_coefficient}e-{left_scale}"),
                38,
                RoundingMode::HalfEven,
            ).expect("left decimal");
            let right = Decimal::parse(
                &format!("{right_coefficient}e-{right_scale}"),
                38,
                RoundingMode::HalfEven,
            ).expect("right decimal");
            let wide_left = Decimal {
                coefficient: Coefficient::Wide(left.coefficient.wide()),
                scale: left.scale,
            };
            let wide_right = Decimal {
                coefficient: Coefficient::Wide(right.coefficient.wide()),
                scale: right.scale,
            };
            let fast_results = [
                left.checked_add(right, 38, RoundingMode::HalfEven),
                left.checked_sub(right, 38, RoundingMode::HalfEven),
                left.checked_mul(right, 38, RoundingMode::HalfEven),
                left.checked_div(right, 38, RoundingMode::HalfEven),
                left.round_to_scale(target_scale, RoundingMode::HalfEven),
            ];
            let wide_results = [
                wide_left.checked_add(wide_right, 38, RoundingMode::HalfEven),
                wide_left.checked_sub(wide_right, 38, RoundingMode::HalfEven),
                wide_left.checked_mul(wide_right, 38, RoundingMode::HalfEven),
                wide_left.checked_div(wide_right, 38, RoundingMode::HalfEven),
                wide_left.round_to_scale(target_scale, RoundingMode::HalfEven),
            ];

            for (fast, wide) in fast_results.into_iter().zip(wide_results) {
                prop_assert_eq!(fast.is_ok(), wide.is_ok());
                if let (Ok(fast), Ok(wide)) = (fast, wide) {
                    prop_assert_eq!(
                        fast.compare(wide).expect("comparison"),
                        CmpOrdering::Equal
                    );
                }
            }
        }

        #[test]
        fn fast_promotion_matches_the_wide_path_above_i128_product_range(
            left_coefficient in 18_000_000_000_000_000_000_u64..u64::MAX,
            right_coefficient in 18_000_000_000_000_000_000_u64..u64::MAX,
        ) {
            let left = Decimal::parse(
                &left_coefficient.to_string(),
                38,
                RoundingMode::HalfEven,
            ).expect("left decimal");
            let right = Decimal::parse(
                &right_coefficient.to_string(),
                38,
                RoundingMode::HalfEven,
            ).expect("right decimal");
            let wide_left = Decimal {
                coefficient: Coefficient::Wide(left.coefficient.wide()),
                scale: left.scale,
            };
            let wide_right = Decimal {
                coefficient: Coefficient::Wide(right.coefficient.wide()),
                scale: right.scale,
            };
            let fast = left
                .checked_mul(right, 38, RoundingMode::HalfEven)
                .expect("fast multiplication");
            let wide = wide_left
                .checked_mul(wide_right, 38, RoundingMode::HalfEven)
                .expect("wide multiplication");
            prop_assert_eq!(
                fast.compare(wide).expect("comparison"),
                CmpOrdering::Equal
            );
        }
    }
}
