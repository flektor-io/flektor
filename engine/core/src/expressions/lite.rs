use std::cmp::Ordering;
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

use serde::de::{Error as DeError, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};

#[cfg(feature = "full")]
use crate::Numeric;

const MAX_EXPRESSION_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
/// Error describing an expression construct outside the lite profile.
pub enum LiteExpressionError {
    /// The expression syntax is malformed.
    InvalidExpression,
    /// Regular-expression operators are unavailable in this profile.
    RegexOperatorUnsupported,
    /// Date and time operators are unavailable in this profile.
    DateExpressionsUnsupported,
    /// Extended arithmetic and aggregate operators are unavailable.
    ExtendedArithmeticUnsupported,
    /// Collection membership operators are unavailable.
    MembershipUnsupported,
    /// The requested operator is outside the lite operator set.
    OperatorUnsupported,
    /// References nested inside JSON literals are unavailable.
    NestedReferenceUnsupported,
    /// Operators nested inside JSON literals are unavailable.
    NestedOperatorUnsupported,
    /// Composite comparison requires the `lite-composite` feature.
    CompositeComparisonRequiresFeature,
    /// Composite JSON literals require the `lite-composite` feature.
    CompositeLiteralRequiresFeature,
    /// The composite `$length` operator requires the `lite-composite` feature.
    CompositeLengthRequiresFeature,
    /// Bracket-form path segments are unavailable in this profile.
    BracketPathUnsupported,
    /// Secret references are unavailable in this profile.
    SecretReferenceUnsupported,
    /// Event references outside the supported context path are unavailable.
    NonContextEventReferenceUnsupported,
}

impl Display for LiteExpressionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::InvalidExpression => formatter.write_str("invalid expression-lite expression"),
            Self::RegexOperatorUnsupported => formatter
                .write_str("regex operators such as $matches are unsupported by expression-lite"),
            Self::DateExpressionsUnsupported => {
                formatter.write_str("date expressions are unsupported by expression-lite")
            }
            Self::ExtendedArithmeticUnsupported => formatter
                .write_str("extended arithmetic and aggregates are unsupported by expression-lite"),
            Self::MembershipUnsupported => {
                formatter.write_str("the $in operator is unsupported by expression-lite")
            }
            Self::OperatorUnsupported => {
                formatter.write_str("this operator is unsupported by expression-lite")
            }
            Self::NestedReferenceUnsupported => formatter
                .write_str("references nested in JSON literals are unsupported by expression-lite"),
            Self::NestedOperatorUnsupported => formatter
                .write_str("operators nested in JSON literals are unsupported by expression-lite"),
            Self::CompositeComparisonRequiresFeature => {
                formatter.write_str("composite comparisons require the lite-composite feature")
            }
            Self::CompositeLiteralRequiresFeature => {
                formatter.write_str("composite JSON literals require the lite-composite feature")
            }
            Self::CompositeLengthRequiresFeature => {
                formatter.write_str("the $length operator requires the lite-composite feature")
            }
            Self::BracketPathUnsupported => {
                formatter.write_str("bracket path segments are unsupported by expression-lite")
            }
            Self::SecretReferenceUnsupported => {
                formatter.write_str("secret references are unsupported by expression-lite")
            }
            Self::NonContextEventReferenceUnsupported => formatter
                .write_str("non-context/event references are unsupported by expression-lite"),
        }
    }
}

impl Error for LiteExpressionError {}

#[derive(Debug, Default)]
/// JSON-compatible value representation supported by the lite evaluator.
pub enum LiteValue {
    /// Null value.
    #[default]
    Null,
    /// Boolean value.
    Boolean(bool),
    /// Finite numeric value.
    Number(f64),
    /// String value.
    String(String),
    /// Ordered array of values.
    Array(Vec<Self>),
    /// Object represented as key-value entries.
    Object(Vec<(String, Self)>),
}

impl PartialEq for LiteValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Boolean(left), Self::Boolean(right)) => left == right,
            (Self::Number(left), Self::Number(right)) => left == right,
            (Self::String(left), Self::String(right)) => left == right,
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            (Self::Array(left), Self::Array(right)) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right)
                        .all(|(left, right)| JsonSemantics::canonical_eq(left, right))
            }
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            (Self::Object(left), Self::Object(right)) => {
                left.len() == right.len()
                    && left.iter().all(|(key, value)| {
                        right
                            .iter()
                            .find(|(other_key, _)| other_key == key)
                            .is_some_and(|(_, other_value)| {
                                JsonSemantics::canonical_eq(value, other_value)
                            })
                    })
            }
            _ => false,
        }
    }
}

struct LiteValueVisitor;

impl<'de> Visitor<'de> for LiteValueVisitor {
    type Value = LiteValue;

    fn expecting(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("a JSON-compatible value")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(LiteValue::Null)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(LiteValue::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(LiteValue::Boolean(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(LiteValue::Number(value as f64))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(LiteValue::Number(value as f64))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        if value.is_finite() {
            Ok(LiteValue::Number(value))
        } else {
            Err(E::custom("non-finite numbers are not JSON values"))
        }
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        Ok(LiteValue::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
        Ok(LiteValue::String(value))
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut values = Vec::with_capacity(sequence.size_hint().unwrap_or_default());
        while let Some(value) = sequence.next_element()? {
            values.push(value);
        }
        Ok(LiteValue::Array(values))
    }

    fn visit_map<A>(self, mut object: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut values = Vec::with_capacity(object.size_hint().unwrap_or_default());
        while let Some((key, value)) = object.next_entry()? {
            if let Some((_, previous)) = values.iter_mut().find(|(existing, _)| *existing == key) {
                *previous = value;
            } else {
                values.push((key, value));
            }
        }
        Ok(LiteValue::Object(values))
    }
}

impl<'de> Deserialize<'de> for LiteValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(LiteValueVisitor)
    }
}

#[derive(Debug)]
/// Parsed expression validated against the lite evaluator's supported subset.
pub struct LiteExpression(LiteValue);

#[derive(Debug, Clone, Copy)]
enum ReferenceRoot {
    Context,
    Event,
}

impl LiteExpression {
    /// Parses and validates an expression from the supported machine-guard subset.
    pub fn parse(value: LiteValue) -> Result<Self, LiteExpressionError> {
        Self::validate_expression(&value, 0)?;
        Ok(Self(value))
    }

    /// Evaluates a parsed guard against its context and event values.
    pub fn evaluate(
        &self,
        context: &LiteValue,
        event: &LiteValue,
    ) -> Result<bool, LiteExpressionError> {
        let value = Self::resolve_expression(&self.0, context, event)
            .map_err(|()| LiteExpressionError::InvalidExpression)?;
        Ok(value.truthy())
    }

    fn validate_expression(value: &LiteValue, depth: usize) -> Result<(), LiteExpressionError> {
        if depth > MAX_EXPRESSION_DEPTH {
            return Err(LiteExpressionError::InvalidExpression);
        }
        match value {
            LiteValue::String(reference) if reference.starts_with('@') => {
                let (_, path) = Self::reference_parts(reference)?;
                if path.contains('[') || path.contains(']') {
                    return Err(LiteExpressionError::BracketPathUnsupported);
                }
                Self::visit_path(path, |_| Ok(()))
                    .map_err(|()| LiteExpressionError::InvalidExpression)
            }
            LiteValue::Object(fields) if fields.len() == 1 => {
                let (operator, raw) = fields
                    .iter()
                    .next()
                    .ok_or(LiteExpressionError::InvalidExpression)?;
                if operator.starts_with('$') {
                    Self::validate_operator(operator, raw, depth + 1)
                } else {
                    Self::validate_literal(value, depth)
                }
            }
            LiteValue::Array(_) | LiteValue::Object(_) => Self::validate_literal(value, depth),
            LiteValue::Number(number) if !number.is_finite() => {
                Err(LiteExpressionError::InvalidExpression)
            }
            LiteValue::Null
            | LiteValue::Boolean(_)
            | LiteValue::Number(_)
            | LiteValue::String(_) => Ok(()),
        }
    }

    fn validate_operand(value: &LiteValue, depth: usize) -> Result<(), LiteExpressionError> {
        match value {
            LiteValue::String(reference) if reference.starts_with('@') => {
                Self::validate_expression(value, depth)
            }
            LiteValue::Object(fields)
                if fields.len() == 1
                    && fields
                        .iter()
                        .next()
                        .is_some_and(|(operator, _)| operator.starts_with('$')) =>
            {
                Self::validate_expression(value, depth)
            }
            #[cfg(all(not(feature = "lite-composite"), not(feature = "full")))]
            LiteValue::Array(_) | LiteValue::Object(_) => {
                Err(LiteExpressionError::CompositeComparisonRequiresFeature)
            }
            _ => Self::validate_literal(value, depth),
        }
    }

    fn validate_literal(value: &LiteValue, depth: usize) -> Result<(), LiteExpressionError> {
        if depth > MAX_EXPRESSION_DEPTH {
            return Err(LiteExpressionError::InvalidExpression);
        }
        match value {
            LiteValue::String(reference) if reference.starts_with('@') => {
                Err(LiteExpressionError::NestedReferenceUnsupported)
            }
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            LiteValue::Array(values) => {
                for value in values {
                    Self::validate_literal(value, depth + 1)?;
                }
                Ok(())
            }
            #[cfg(all(not(feature = "lite-composite"), not(feature = "full")))]
            LiteValue::Array(_) | LiteValue::Object(_) => {
                Err(LiteExpressionError::CompositeLiteralRequiresFeature)
            }
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            LiteValue::Object(fields) if fields.len() == 1 => {
                if let Some((operator, raw)) = fields.iter().next()
                    && operator.starts_with('$')
                {
                    Self::validate_operator(operator, raw, depth + 1)?;
                    return Err(LiteExpressionError::NestedOperatorUnsupported);
                }
                Self::validate_object_literal(fields, depth)
            }
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            LiteValue::Object(fields) => Self::validate_object_literal(fields, depth),
            LiteValue::Number(number) if !number.is_finite() => {
                Err(LiteExpressionError::InvalidExpression)
            }
            LiteValue::Null
            | LiteValue::Boolean(_)
            | LiteValue::Number(_)
            | LiteValue::String(_) => Ok(()),
        }
    }

    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn validate_object_literal(
        fields: &[(String, LiteValue)],
        depth: usize,
    ) -> Result<(), LiteExpressionError> {
        for (_, value) in fields {
            Self::validate_literal(value, depth + 1)?;
        }
        Ok(())
    }

    fn validate_operator(
        operator: &str,
        raw: &LiteValue,
        depth: usize,
    ) -> Result<(), LiteExpressionError> {
        match operator {
            "$all" | "$any" => {
                let LiteValue::Array(items) = raw else {
                    return Err(LiteExpressionError::InvalidExpression);
                };
                if items.is_empty() {
                    return Err(LiteExpressionError::InvalidExpression);
                }
                for item in items {
                    Self::validate_expression(item, depth + 1)?;
                }
                Ok(())
            }
            "$not" => {
                let item = match raw {
                    LiteValue::Array(items) if items.len() == 1 => &items[0],
                    LiteValue::Array(_) => return Err(LiteExpressionError::InvalidExpression),
                    value => value,
                };
                Self::validate_expression(item, depth + 1)
            }
            "$eq" | "$neq" | "$lt" | "$lte" | "$gt" | "$gte" => {
                let LiteValue::Array(items) = raw else {
                    return Err(LiteExpressionError::InvalidExpression);
                };
                let [left, right] = items.as_slice() else {
                    return Err(LiteExpressionError::InvalidExpression);
                };
                Self::validate_operand(left, depth + 1)?;
                Self::validate_operand(right, depth + 1)
            }
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            "$length" => {
                let source = match raw {
                    LiteValue::Object(fields) if fields.len() == 1 => fields
                        .iter()
                        .find(|(key, _)| key == "from")
                        .map(|(_, value)| value)
                        .ok_or(LiteExpressionError::InvalidExpression)?,
                    LiteValue::Object(_) => return Err(LiteExpressionError::InvalidExpression),
                    value => value,
                };
                match source {
                    LiteValue::Array(_) => Self::validate_literal(source, depth + 1),
                    LiteValue::String(reference) if reference.starts_with('@') => {
                        Self::validate_expression(source, depth + 1)
                    }
                    _ => Err(LiteExpressionError::InvalidExpression),
                }
            }
            #[cfg(all(not(feature = "lite-composite"), not(feature = "full")))]
            "$length" => Err(LiteExpressionError::CompositeLengthRequiresFeature),
            "$matches" | "$match" | "$regex" => Err(LiteExpressionError::RegexOperatorUnsupported),
            "$dateparse" | "$dateParse" | "$dateformat" | "$dateFormat" | "$dateadddays"
            | "$dateAddDays" | "$datecompare" | "$dateCompare" => {
                Err(LiteExpressionError::DateExpressionsUnsupported)
            }
            "$math" | "$sum" | "$avg" | "$min" | "$max" => {
                Err(LiteExpressionError::ExtendedArithmeticUnsupported)
            }
            "$in" => Err(LiteExpressionError::MembershipUnsupported),
            _ => Err(LiteExpressionError::OperatorUnsupported),
        }
    }

    fn reference_parts(reference: &str) -> Result<(ReferenceRoot, &str), LiteExpressionError> {
        if let Some(path) = reference.strip_prefix("@context")
            && (path.is_empty() || path.starts_with(['.', '[']))
        {
            return Ok((ReferenceRoot::Context, path));
        }
        if let Some(path) = reference.strip_prefix("@event")
            && (path.is_empty() || path.starts_with(['.', '[']))
        {
            return Ok((ReferenceRoot::Event, path));
        }
        if reference == "@secret"
            || reference.starts_with("@secret.")
            || reference.starts_with("@secret[")
        {
            Err(LiteExpressionError::SecretReferenceUnsupported)
        } else {
            Err(LiteExpressionError::NonContextEventReferenceUnsupported)
        }
    }

    fn visit_path(path: &str, mut visit: impl FnMut(&str) -> Result<(), ()>) -> Result<(), ()> {
        if path.is_empty() {
            return Ok(());
        }
        let Some(remainder) = path.strip_prefix('.') else {
            return Err(());
        };
        if remainder.is_empty() {
            return Err(());
        }
        for key in remainder.split('.') {
            if key.is_empty() {
                return Err(());
            }
            visit(key)?;
        }
        Ok(())
    }

    fn resolve_expression<'a>(
        expression: &'a LiteValue,
        context: &'a LiteValue,
        event: &'a LiteValue,
    ) -> Result<EvaluatedValue<'a>, ()> {
        match expression {
            LiteValue::String(reference) if reference.starts_with('@') => {
                let (root, path) = Self::reference_parts(reference).map_err(|_| ())?;
                let root = match root {
                    ReferenceRoot::Context => context,
                    ReferenceRoot::Event => event,
                };
                Ok(EvaluatedValue::Value(Self::lookup(root, path)?))
            }
            LiteValue::Object(fields) if fields.len() == 1 => {
                let (operator, raw) = fields.iter().next().ok_or(())?;
                if operator.starts_with('$') {
                    Self::evaluate_operator(operator, raw, context, event)
                } else {
                    Ok(EvaluatedValue::Value(expression))
                }
            }
            _ => Ok(EvaluatedValue::Value(expression)),
        }
    }

    fn evaluate_operator<'a>(
        operator: &str,
        raw: &LiteValue,
        context: &'a LiteValue,
        event: &'a LiteValue,
    ) -> Result<EvaluatedValue<'a>, ()> {
        match operator {
            "$all" | "$any" => {
                let LiteValue::Array(items) = raw else {
                    return Err(());
                };
                for item in items {
                    let truthy = Self::resolve_expression(item, context, event)?.truthy();
                    if operator == "$all" && !truthy {
                        return Ok(EvaluatedValue::Boolean(false));
                    }
                    if operator == "$any" && truthy {
                        return Ok(EvaluatedValue::Boolean(true));
                    }
                }
                Ok(EvaluatedValue::Boolean(operator == "$all"))
            }
            "$not" => {
                let item = match raw {
                    LiteValue::Array(items) => items.first().ok_or(())?,
                    value => value,
                };
                let value = Self::resolve_expression(item, context, event)?;
                Ok(EvaluatedValue::Boolean(!value.truthy()))
            }
            "$eq" | "$neq" | "$lt" | "$lte" | "$gt" | "$gte" => {
                let LiteValue::Array(items) = raw else {
                    return Err(());
                };
                let [left, right] = items.as_slice() else {
                    return Err(());
                };
                let left = Self::resolve_expression(left, context, event)?;
                let right = Self::resolve_expression(right, context, event)?;
                let result = match operator {
                    "$eq" => left.canonical_eq(right)?,
                    "$neq" => !left.canonical_eq(right)?,
                    "$lt" | "$lte" | "$gt" | "$gte" => {
                        let left = left.number().ok_or(())?;
                        let right = right.number().ok_or(())?;
                        match operator {
                            "$lt" => left < right,
                            "$lte" => left <= right,
                            "$gt" => left > right,
                            _ => left >= right,
                        }
                    }
                    _ => return Err(()),
                };
                Ok(EvaluatedValue::Boolean(result))
            }
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            "$length" => {
                let source = match raw {
                    LiteValue::Object(fields) => fields
                        .iter()
                        .find(|(key, _)| key == "from")
                        .map(|(_, value)| value)
                        .ok_or(())?,
                    value => value,
                };
                let value = Self::resolve_expression(source, context, event)?;
                Ok(EvaluatedValue::Number(value.array_len().ok_or(())? as f64))
            }
            _ => Err(()),
        }
    }

    fn lookup<'a>(root: &'a LiteValue, path: &str) -> Result<&'a LiteValue, ()> {
        let mut current = Some(root);
        Self::visit_path(path, |key| {
            current = current.and_then(|current| match current {
                LiteValue::Object(_) => current.object_get(key),
                _ => None,
            });
            current.map(|_| ()).ok_or(())
        })?;
        current.ok_or(())
    }
}

enum EvaluatedValue<'a> {
    Value(&'a LiteValue),
    Boolean(bool),
    #[cfg(any(feature = "lite-composite", feature = "full"))]
    Number(f64),
}

impl EvaluatedValue<'_> {
    fn truthy(&self) -> bool {
        match self {
            Self::Value(value) => JsonSemantics::truthy(*value),
            Self::Boolean(value) => *value,
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            Self::Number(value) => *value != 0.0,
        }
    }

    fn number(&self) -> Option<f64> {
        match self {
            Self::Value(value) => JsonSemantics::number(*value),
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            Self::Number(value) => Some(*value),
            Self::Boolean(_) => None,
        }
    }

    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn array_len(&self) -> Option<usize> {
        match self {
            Self::Value(LiteValue::Array(values)) => Some(values.len()),
            _ => None,
        }
    }

    fn canonical_eq(self, other: Self) -> Result<bool, ()> {
        #[cfg(all(not(feature = "lite-composite"), not(feature = "full")))]
        if matches!(
            self,
            Self::Value(LiteValue::Array(_) | LiteValue::Object(_))
        ) || matches!(
            other,
            Self::Value(LiteValue::Array(_) | LiteValue::Object(_))
        ) {
            return Err(());
        }
        match (self, other) {
            (Self::Value(left), Self::Value(right)) => Ok(JsonSemantics::canonical_eq(left, right)),
            (Self::Boolean(left), Self::Boolean(right)) => Ok(left == right),
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            (Self::Number(left), Self::Number(right)) => Ok(left == right),
            (Self::Value(LiteValue::Boolean(left)), Self::Boolean(right)) => Ok(*left == right),
            (Self::Boolean(left), Self::Value(LiteValue::Boolean(right))) => Ok(left == *right),
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            (Self::Value(LiteValue::Number(left)), Self::Number(right)) => Ok(*left == right),
            #[cfg(any(feature = "lite-composite", feature = "full"))]
            (Self::Number(left), Self::Value(LiteValue::Number(right))) => Ok(left == *right),
            _ => Ok(false),
        }
    }
}

pub(crate) trait JsonSemanticValue: PartialEq + Sized {
    fn is_null(&self) -> bool;
    fn as_boolean(&self) -> Option<bool>;
    fn as_number(&self) -> Option<f64>;
    fn numeric_cmp(&self, other: &Self) -> Option<Ordering> {
        self.as_number()?.partial_cmp(&other.as_number()?)
    }
    fn as_string(&self) -> Option<&str>;
    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn as_array(&self) -> Option<&[Self]>;
    fn object_get(&self, key: &str) -> Option<&Self>;
    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn object_eq(&self, other: &Self) -> Option<bool>;
}

impl JsonSemanticValue for LiteValue {
    fn is_null(&self) -> bool {
        matches!(self, LiteValue::Null)
    }

    fn as_boolean(&self) -> Option<bool> {
        match self {
            LiteValue::Boolean(value) => Some(*value),
            _ => None,
        }
    }

    fn as_number(&self) -> Option<f64> {
        match self {
            LiteValue::Number(value) => Some(*value),
            _ => None,
        }
    }

    fn as_string(&self) -> Option<&str> {
        match self {
            LiteValue::String(value) => Some(value),
            _ => None,
        }
    }

    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn as_array(&self) -> Option<&[Self]> {
        match self {
            LiteValue::Array(values) => Some(values),
            _ => None,
        }
    }

    fn object_get(&self, key: &str) -> Option<&Self> {
        match self {
            LiteValue::Object(values) => values
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value),
            _ => None,
        }
    }

    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn object_eq(&self, other: &Self) -> Option<bool> {
        if let (LiteValue::Object(left), LiteValue::Object(right)) = (self, other) {
            Some(
                left.len() == right.len()
                    && left.iter().all(|(key, value)| {
                        right
                            .iter()
                            .find(|(other_key, _)| other_key == key)
                            .is_some_and(|(_, other_value)| {
                                JsonSemantics::canonical_eq(value, other_value)
                            })
                    }),
            )
        } else {
            None
        }
    }
}

#[cfg(feature = "full")]
impl JsonSemanticValue for serde_json::Value {
    fn is_null(&self) -> bool {
        self.is_null()
    }

    fn as_boolean(&self) -> Option<bool> {
        self.as_bool()
    }

    fn as_number(&self) -> Option<f64> {
        self.as_number().and_then(serde_json::Number::as_f64)
    }

    fn numeric_cmp(&self, other: &Self) -> Option<Ordering> {
        let (Self::Number(left), Self::Number(right)) = (self, other) else {
            return None;
        };
        let left = Numeric::parse(0, &Self::Number(left.clone())).ok()?;
        let right = Numeric::parse(0, &Self::Number(right.clone())).ok()?;
        Some(left.compare(&right))
    }

    fn as_string(&self) -> Option<&str> {
        self.as_str()
    }

    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn as_array(&self) -> Option<&[Self]> {
        self.as_array().map(Vec::as_slice)
    }

    fn object_get(&self, key: &str) -> Option<&Self> {
        self.as_object().and_then(|object| object.get(key))
    }

    #[cfg(any(feature = "lite-composite", feature = "full"))]
    fn object_eq(&self, other: &Self) -> Option<bool> {
        if let (Some(left), Some(right)) = (self.as_object(), other.as_object()) {
            Some(
                left.len() == right.len()
                    && left.iter().all(|(key, value)| {
                        right.get(key).is_some_and(|other_value| {
                            JsonSemantics::canonical_eq(value, other_value)
                        })
                    }),
            )
        } else {
            None
        }
    }
}

pub(crate) struct JsonSemantics;

impl JsonSemantics {
    pub(crate) fn truthy<T: JsonSemanticValue>(value: &T) -> bool {
        if value.is_null() {
            false
        } else if let Some(value) = value.as_boolean() {
            value
        } else if let Some(value) = value.as_number() {
            value != 0.0
        } else if let Some(value) = value.as_string() {
            !value.is_empty()
        } else {
            true
        }
    }

    pub(crate) fn canonical_eq<T: JsonSemanticValue>(left: &T, right: &T) -> bool {
        if let Some(ordering) = left.numeric_cmp(right) {
            return ordering.is_eq();
        }
        #[cfg(any(feature = "lite-composite", feature = "full"))]
        if let (Some(left), Some(right)) = (left.as_array(), right.as_array()) {
            return left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| Self::canonical_eq(left, right));
        }
        #[cfg(any(feature = "lite-composite", feature = "full"))]
        if let Some(equal) = left.object_eq(right) {
            return equal;
        }
        left == right
    }

    pub(crate) fn number<T: JsonSemanticValue>(value: &T) -> Option<f64> {
        value
            .as_number()
            .or_else(|| value.as_string()?.trim().parse().ok())
    }
}
