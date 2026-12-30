use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::btree_map::{Entry, Iter};
use std::fmt::{Formatter, Result as FmtResult};
use std::io::{Error as IoError, ErrorKind, Write};
use std::iter::Peekable;

use flektor_plugin_sdk::{ConnectorErrorKind, ConnectorServices, OperatorError};
use serde::Deserializer;
use serde::de::{DeserializeSeed, Error as DeError, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Deserializer as JsonDeserializer, Map, Value};

const DEFAULT_MAX_ROWS: usize = 500_000;
const DEFAULT_MAX_DIFF_BYTES: usize = 64 * 1024 * 1024;
const MAX_ROWS: usize = 5_000_000;
const MIN_DIFF_BYTES: usize = 1024;
const MAX_DIFF_BYTES: usize = 256 * 1024 * 1024;
const CANCELLATION_INTERVAL: usize = 1024;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ReconcileConfig {
    pub left: Value,
    pub right: Value,
    pub keys: Vec<String>,
    #[serde(default)]
    pub rules: Vec<CompareRule>,
    #[serde(default)]
    pub options: ReconcileOptions,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CompareRule {
    pub column: String,
    #[serde(default)]
    pub tolerance: Option<Tolerance>,
    #[serde(default)]
    pub equals: Option<bool>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Tolerance {
    #[serde(default)]
    pub abs: Option<f64>,
    #[serde(default)]
    pub rel: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ReconcileOptions {
    pub duplicate_keys: String,
    pub max_diff_rows: usize,
    pub emit_diff_artifact: bool,
}

impl Default for ReconcileOptions {
    fn default() -> Self {
        Self {
            duplicate_keys: "error".into(),
            max_diff_rows: 10_000,
            emit_diff_artifact: true,
        }
    }
}

impl ReconcileConfig {
    pub fn parse(input: &Map<String, Value>) -> Result<Self, OperatorError> {
        ReconcileRequest::parse(Value::Object(input.clone()), usize::MAX)
            .map(|request| request.config)
    }

    pub(crate) fn validate_input(input: &Map<String, Value>) -> Result<(), OperatorError> {
        ReconcileBudgets::parse(input.get("options"), usize::MAX)?;
        let mut fields = Map::new();
        for (name, value) in input {
            match name.as_str() {
                "left" | "right" => {
                    fields.insert(name.clone(), Value::Null);
                }
                "keys" | "rules" => {
                    fields.insert(name.clone(), value.clone());
                }
                "options" => {
                    if let Some(options) = value.as_object() {
                        let mut parsed_options = Map::new();
                        for (option_name, option_value) in options {
                            match option_name.as_str() {
                                "maxRows" | "maxInputBytes" | "maxDiffBytes" => {}
                                "duplicateKeys" | "maxDiffRows" | "emitDiffArtifact" => {
                                    parsed_options
                                        .insert(option_name.clone(), option_value.clone());
                                }
                                _ => {
                                    return Err(OperatorError::invalid(
                                        "RECONCILE options contain an unknown field",
                                    ));
                                }
                            }
                        }
                        fields.insert(name.clone(), Value::Object(parsed_options));
                    } else {
                        fields.insert(name.clone(), value.clone());
                    }
                }
                _ => {
                    return Err(OperatorError::invalid(
                        "RECONCILE input contains an unknown field",
                    ));
                }
            }
        }
        let config: Self = serde_json::from_value(Value::Object(fields)).map_err(|_error| {
            OperatorError::invalid(format!("RECONCILE input: {error}", error = "<redacted>"))
        })?;
        config.validate()
    }

    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.keys.is_empty() || self.keys.iter().any(|key| key.trim().is_empty()) {
            return Err(OperatorError::invalid("RECONCILE keys must not be empty"));
        }
        if !matches!(
            self.options.duplicate_keys.as_str(),
            "error" | "first" | "last"
        ) {
            return Err(OperatorError::invalid("RECONCILE duplicateKeys is invalid"));
        }
        if self.options.max_diff_rows == 0 || self.options.max_diff_rows > 1_000_000 {
            return Err(OperatorError::invalid("RECONCILE maxDiffRows is invalid"));
        }
        for rule in &self.rules {
            if rule.column.trim().is_empty() || rule.tolerance.is_some() == rule.equals.is_some() {
                return Err(Self::invalid_rule(
                    "RECONCILE rules require tolerance or equals",
                ));
            }
            if let Some(tolerance) = &rule.tolerance
                && [tolerance.abs, tolerance.rel]
                    .into_iter()
                    .flatten()
                    .any(|value| !value.is_finite() || value < 0.0)
            {
                return Err(Self::invalid_rule("RECONCILE tolerances are invalid"));
            }
        }
        Ok(())
    }

    fn invalid_rule(message: &str) -> OperatorError {
        OperatorError::new("FLEKTOR.RECONCILE.INVALID_RULE", message)
            .with_kind(ConnectorErrorKind::Validation)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReconcileBudgets {
    pub(crate) max_rows: usize,
    pub(crate) max_input_bytes: usize,
    pub(crate) max_diff_bytes: usize,
}

impl ReconcileBudgets {
    fn parse(options: Option<&Value>, host_max_input_bytes: usize) -> Result<Self, OperatorError> {
        let options = options.and_then(Value::as_object);
        let max_rows = Self::read_limit(options, "maxRows", DEFAULT_MAX_ROWS)?;
        let max_input_bytes = Self::read_limit(options, "maxInputBytes", host_max_input_bytes)?;
        let max_diff_bytes = Self::read_limit(options, "maxDiffBytes", DEFAULT_MAX_DIFF_BYTES)?;

        if !(1..=MAX_ROWS).contains(&max_rows) {
            return Err(Self::invalid("RECONCILE maxRows is invalid"));
        }
        if max_input_bytes == 0 || max_input_bytes > host_max_input_bytes {
            return Err(Self::invalid(
                "RECONCILE maxInputBytes exceeds the host payload limit",
            ));
        }
        if !(MIN_DIFF_BYTES..=MAX_DIFF_BYTES).contains(&max_diff_bytes) {
            return Err(Self::invalid("RECONCILE maxDiffBytes is invalid"));
        }

        Ok(Self {
            max_rows,
            max_input_bytes,
            max_diff_bytes,
        })
    }

    fn read_limit(
        options: Option<&Map<String, Value>>,
        name: &str,
        default: usize,
    ) -> Result<usize, OperatorError> {
        options
            .and_then(|options| options.get(name))
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| Self::invalid(format!("RECONCILE {name} is invalid")))
            })
            .unwrap_or(Ok(default))
    }

    fn invalid(message: impl Into<String>) -> OperatorError {
        OperatorError::new("FLEKTOR.RECONCILE.INVALID_BUDGET", message)
            .with_kind(ConnectorErrorKind::Validation)
    }

    pub(crate) fn too_many_rows() -> OperatorError {
        OperatorError::new("FLEKTOR.RECONCILE.TOO_MANY_ROWS", "input exceeds row limit")
            .with_kind(ConnectorErrorKind::Validation)
    }

    pub(crate) fn too_large() -> OperatorError {
        OperatorError::new("FLEKTOR.RECONCILE.TOO_LARGE", "input exceeds byte limit")
            .with_kind(ConnectorErrorKind::Validation)
    }
}

#[derive(Debug)]
pub(crate) struct ReconcileRequest {
    pub(crate) config: ReconcileConfig,
    pub(crate) budgets: ReconcileBudgets,
}

impl ReconcileRequest {
    pub(crate) fn parse(
        mut input: Value,
        host_max_input_bytes: usize,
    ) -> Result<Self, OperatorError> {
        let Value::Object(ref mut fields) = input else {
            return Err(OperatorError::invalid("RECONCILE input must be an object"));
        };
        let budgets = ReconcileBudgets::parse(fields.get("options"), host_max_input_bytes)?;
        if let Some(options) = fields.get_mut("options").and_then(Value::as_object_mut) {
            options.remove("maxRows");
            options.remove("maxInputBytes");
            options.remove("maxDiffBytes");
        }
        let Value::Object(fields) = input else {
            return Err(OperatorError::invalid("RECONCILE input must be an object"));
        };
        let config: ReconcileConfig =
            serde_json::from_value(Value::Object(fields)).map_err(|_error| {
                OperatorError::invalid(format!("RECONCILE input: {error}", error = "<redacted>"))
            })?;
        config.validate()?;
        Ok(Self { config, budgets })
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct ReconcileMetrics {
    pub(crate) left_rows: usize,
    pub(crate) right_rows: usize,
    pub(crate) matched: usize,
    pub(crate) left_only: usize,
    pub(crate) right_only: usize,
    pub(crate) value_mismatches: usize,
    pub(crate) truncated: bool,
}

pub fn compare(
    left: &[Value],
    right: &[Value],
    config: &ReconcileConfig,
) -> Result<(ReconcileMetrics, Vec<Value>), OperatorError> {
    let output = ReconcileComparator::new(config, usize::MAX, None, true).run(left, right)?;
    let diff = serde_json::from_slice(&output.diff_bytes).map_err(|_error| {
        OperatorError::invalid(format!("RECONCILE diff: {error}", error = "<redacted>"))
    })?;
    Ok((output.metrics, diff))
}

#[derive(Debug)]
pub(crate) struct ReconcileComparison {
    pub(crate) metrics: ReconcileMetrics,
    pub(crate) diff_bytes: Vec<u8>,
}

pub(crate) struct ReconcileComparator<'a> {
    config: &'a ReconcileConfig,
    max_diff_bytes: usize,
    services: Option<&'a ConnectorServices>,
    retain_diff: bool,
    #[cfg(test)]
    cancel_after_keys: Option<usize>,
}

impl<'a> ReconcileComparator<'a> {
    pub(crate) fn new(
        config: &'a ReconcileConfig,
        max_diff_bytes: usize,
        services: Option<&'a ConnectorServices>,
        retain_diff: bool,
    ) -> Self {
        Self {
            config,
            max_diff_bytes,
            services,
            retain_diff,
            #[cfg(test)]
            cancel_after_keys: None,
        }
    }

    #[cfg(test)]
    fn with_cancel_after_keys(mut self, key_count: usize) -> Self {
        self.cancel_after_keys = Some(key_count);
        self
    }

    pub(crate) fn run(
        &self,
        left_rows: &[Value],
        right_rows: &[Value],
    ) -> Result<ReconcileComparison, OperatorError> {
        let left = self.rows_by_key(left_rows)?;
        let right = self.rows_by_key(right_rows)?;
        let mut differences = DiffBuffer::new(self.max_diff_bytes, self.retain_diff);
        let mut matched = 0;
        let mut value_mismatches = 0;
        let mut left_only = 0;
        let mut right_only = 0;
        let keys = KeyUnion::new(&left, &right);
        for (visited, (key, left, right)) in keys.enumerate() {
            #[cfg(test)]
            if self.cancel_after_keys == Some(visited)
                && let Some(services) = self.services
            {
                services.cancellation.cancel();
            }
            if visited.is_multiple_of(CANCELLATION_INTERVAL)
                && let Some(services) = self.services
            {
                services.check_cancelled()?;
            }
            match (left, right) {
                (Some(left), Some(right)) => {
                    let mismatch = self.config.rules.iter().any(|rule| {
                        let left_value = left.get(&rule.column).unwrap_or(&Value::Null);
                        let right_value = right.get(&rule.column).unwrap_or(&Value::Null);
                        !Self::values_equal(left_value, right_value, rule)
                    });
                    if mismatch {
                        value_mismatches += 1;
                        differences.try_push(
                            self.config.options.max_diff_rows,
                            &DiffRow::new(key, DiffKind::ValueMismatch, Some(left), Some(right)),
                        )?;
                    } else {
                        matched += 1;
                    }
                }
                (Some(left), None) => {
                    left_only += 1;
                    differences.try_push(
                        self.config.options.max_diff_rows,
                        &DiffRow::new(key, DiffKind::LeftOnly, Some(left), None),
                    )?;
                }
                (None, Some(right)) => {
                    right_only += 1;
                    differences.try_push(
                        self.config.options.max_diff_rows,
                        &DiffRow::new(key, DiffKind::RightOnly, None, Some(right)),
                    )?;
                }
                (None, None) => {}
            }
        }

        if let Some(services) = self.services {
            services.check_cancelled()?;
        }
        let diff_row_count = differences.row_count;
        let bytes_truncated = differences.bytes_truncated;
        let diff_bytes = differences.finish();
        let total = left_rows.len() + right_rows.len();
        Ok(ReconcileComparison {
            metrics: ReconcileMetrics {
                left_rows: left_rows.len(),
                right_rows: right_rows.len(),
                matched,
                left_only,
                right_only,
                value_mismatches,
                truncated: bytes_truncated
                    || (diff_row_count >= self.config.options.max_diff_rows
                        && total > diff_row_count),
            },
            diff_bytes,
        })
    }

    fn rows_by_key<'rows>(
        &self,
        rows: &'rows [Value],
    ) -> Result<BTreeMap<String, &'rows Value>, OperatorError> {
        let mut output = BTreeMap::new();
        for (index, row) in rows.iter().enumerate() {
            if index.is_multiple_of(CANCELLATION_INTERVAL)
                && let Some(services) = self.services
            {
                services.check_cancelled()?;
            }
            let object = row
                .as_object()
                .ok_or_else(|| OperatorError::invalid("RECONCILE rows must be objects"))?;
            let key = self
                .config
                .keys
                .iter()
                .map(|name| object.get(name))
                .collect::<Vec<_>>();
            let key = serde_json::to_string(&key).map_err(|error| {
                OperatorError::new("FLEKTOR.RECONCILE.INVALID_KEY", error.to_string())
                    .with_kind(ConnectorErrorKind::Validation)
            })?;
            match output.entry(key) {
                Entry::Occupied(mut slot) => match self.config.options.duplicate_keys.as_str() {
                    "error" => {
                        return Err(OperatorError::new(
                            "FLEKTOR.RECONCILE.DUPLICATE_KEY",
                            "duplicate key",
                        )
                        .with_kind(ConnectorErrorKind::Conflict));
                    }
                    "first" => {}
                    "last" => {
                        slot.insert(row);
                    }
                    _ => {
                        return Err(OperatorError::invalid(
                            "RECONCILE duplicate policy is invalid",
                        ));
                    }
                },
                Entry::Vacant(slot) => {
                    slot.insert(row);
                }
            }
        }
        Ok(output)
    }

    fn values_equal(left: &Value, right: &Value, rule: &CompareRule) -> bool {
        if let Some(equals) = rule.equals {
            return (left == right) == equals;
        }
        let Some(tolerance) = &rule.tolerance else {
            return left == right;
        };
        let (Some(left), Some(right)) = (left.as_f64(), right.as_f64()) else {
            return left == right;
        };
        let difference = (left - right).abs();
        let absolute = tolerance.abs.unwrap_or(0.0);
        let relative = tolerance
            .rel
            .map(|value| value * left.abs().max(right.abs()))
            .unwrap_or(0.0);
        difference <= absolute.max(relative)
    }
}

struct KeyUnion<'a> {
    left: Peekable<Iter<'a, String, &'a Value>>,
    right: Peekable<Iter<'a, String, &'a Value>>,
}

impl<'a> KeyUnion<'a> {
    fn new(left: &'a BTreeMap<String, &'a Value>, right: &'a BTreeMap<String, &'a Value>) -> Self {
        Self {
            left: left.iter().peekable(),
            right: right.iter().peekable(),
        }
    }
}

impl<'a> Iterator for KeyUnion<'a> {
    type Item = (&'a str, Option<&'a Value>, Option<&'a Value>);

    fn next(&mut self) -> Option<Self::Item> {
        match (self.left.peek(), self.right.peek()) {
            (Some((left_key, _)), Some((right_key, _))) => match left_key.cmp(right_key) {
                Ordering::Less => self
                    .left
                    .next()
                    .map(|(key, value)| (key.as_str(), Some(*value), None)),
                Ordering::Greater => self
                    .right
                    .next()
                    .map(|(key, value)| (key.as_str(), None, Some(*value))),
                Ordering::Equal => {
                    let left = self.left.next();
                    let right = self.right.next();
                    match (left, right) {
                        (Some((key, left)), Some((_, right))) => {
                            Some((key.as_str(), Some(*left), Some(*right)))
                        }
                        _ => None,
                    }
                }
            },
            (Some(_), None) => self
                .left
                .next()
                .map(|(key, value)| (key.as_str(), Some(*value), None)),
            (None, Some(_)) => self
                .right
                .next()
                .map(|(key, value)| (key.as_str(), None, Some(*value))),
            (None, None) => None,
        }
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum DiffKind {
    ValueMismatch,
    LeftOnly,
    RightOnly,
}

#[derive(Serialize)]
struct DiffRow<'a> {
    key: &'a str,
    kind: DiffKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    left: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    right: Option<&'a Value>,
}

impl<'a> DiffRow<'a> {
    fn new(
        key: &'a str,
        kind: DiffKind,
        left: Option<&'a Value>,
        right: Option<&'a Value>,
    ) -> Self {
        Self {
            key,
            kind,
            left,
            right,
        }
    }
}

struct DiffBuffer {
    bytes: Vec<u8>,
    max_bytes: usize,
    row_count: usize,
    bytes_truncated: bool,
    retain: bool,
    serialized_len: usize,
}

impl DiffBuffer {
    fn new(max_bytes: usize, retain: bool) -> Self {
        Self {
            bytes: if retain { vec![b'['] } else { Vec::new() },
            max_bytes,
            row_count: 0,
            bytes_truncated: false,
            retain,
            serialized_len: 1,
        }
    }

    fn try_push(&mut self, max_rows: usize, row: &DiffRow<'_>) -> Result<bool, OperatorError> {
        if self.row_count >= max_rows || self.bytes_truncated {
            return Ok(false);
        }
        let mut counter = ByteCounter::default();
        serde_json::to_writer(&mut counter, &row).map_err(|_error| {
            OperatorError::invalid(format!("RECONCILE diff: {error}", error = "<redacted>"))
        })?;
        let separator_bytes = usize::from(self.row_count > 0);
        let next_len = self
            .serialized_len
            .checked_add(separator_bytes)
            .and_then(|len| len.checked_add(counter.0))
            .and_then(|len| len.checked_add(1));
        if next_len.is_none_or(|len| len > self.max_bytes) {
            self.bytes_truncated = true;
            return Ok(false);
        }
        if self.retain {
            if separator_bytes > 0 {
                self.bytes.push(b',');
            }
            serde_json::to_writer(&mut self.bytes, &row).map_err(|_error| {
                OperatorError::invalid(format!("RECONCILE diff: {error}", error = "<redacted>"))
            })?;
        }
        self.serialized_len = next_len.unwrap_or(self.serialized_len);
        self.row_count += 1;
        Ok(true)
    }

    fn finish(mut self) -> Vec<u8> {
        if self.retain {
            self.bytes.push(b']');
        }
        self.bytes
    }
}

#[derive(Default)]
struct ByteCounter(usize);

impl Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> Result<usize, IoError> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| IoError::new(ErrorKind::WriteZero, "serialized length overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> Result<(), IoError> {
        Ok(())
    }
}

struct BoundedArraySeed<'a> {
    rows: &'a mut Vec<Value>,
    max_rows: usize,
    overflowed: &'a mut bool,
    services: &'a ConnectorServices,
    cancelled: &'a mut bool,
}

impl<'de> DeserializeSeed<'de> for BoundedArraySeed<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_seq(BoundedArrayVisitor {
            rows: self.rows,
            max_rows: self.max_rows,
            overflowed: self.overflowed,
            services: self.services,
            cancelled: self.cancelled,
        })
    }
}

struct BoundedArrayVisitor<'a> {
    rows: &'a mut Vec<Value>,
    max_rows: usize,
    overflowed: &'a mut bool,
    services: &'a ConnectorServices,
    cancelled: &'a mut bool,
}

impl<'de> Visitor<'de> for BoundedArrayVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("a bounded JSON array of rows")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        loop {
            if self.rows.len().is_multiple_of(CANCELLATION_INTERVAL)
                && self.services.check_cancelled().is_err()
            {
                *self.cancelled = true;
                return Err(A::Error::custom("comparison cancelled"));
            }
            if self.rows.len() >= self.max_rows {
                if sequence.next_element::<IgnoredAny>()?.is_none() {
                    break;
                }
                *self.overflowed = true;
                return Err(A::Error::custom("row budget exceeded"));
            }
            let Some(row) = sequence.next_element::<Value>()? else {
                break;
            };
            self.rows.push(row);
        }
        Ok(())
    }
}

pub(crate) fn parse_bounded_array(
    bytes: &[u8],
    max_rows: usize,
    services: &ConnectorServices,
) -> Result<Vec<Value>, OperatorError> {
    let mut rows = Vec::new();
    let mut overflowed = false;
    let mut cancelled = false;
    let mut deserializer = JsonDeserializer::from_slice(bytes);
    let result = BoundedArraySeed {
        rows: &mut rows,
        max_rows,
        overflowed: &mut overflowed,
        services,
        cancelled: &mut cancelled,
    }
    .deserialize(&mut deserializer);
    if cancelled && let Err(error) = services.check_cancelled() {
        return Err(error);
    }
    if overflowed {
        return Err(ReconcileBudgets::too_many_rows());
    }
    result.map_err(|_error| {
        OperatorError::invalid(format!(
            "RECONCILE JSON array: {error}",
            error = "<redacted>"
        ))
    })?;
    deserializer.end().map_err(|_error| {
        OperatorError::invalid(format!(
            "RECONCILE JSON array: {error}",
            error = "<redacted>"
        ))
    })?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{DEFAULT_MAX_DIFF_BYTES, parse_bounded_array};
    use crate::reconcile::contract::{
        CompareRule, ReconcileComparator, ReconcileConfig, ReconcileOptions, ReconcileRequest,
        Tolerance, compare,
    };
    use crate::reconcile::definition::descriptor;
    use flektor_plugin_sdk::{CancellationContext, ConnectorServices};
    use serde_json::{Map, Value, json};

    fn config() -> ReconcileConfig {
        ReconcileConfig {
            left: json!([]),
            right: json!([]),
            keys: vec!["id".into()],
            rules: Vec::new(),
            options: ReconcileOptions::default(),
        }
    }

    #[test]
    fn a_rule_without_a_comparison_has_its_own_error_code() {
        // Arrange
        let mut input = config();
        input.rules = vec![CompareRule {
            column: "amount".into(),
            tolerance: None,
            equals: None,
        }];

        // Act
        let error = input.validate().expect_err("the rule compares nothing");

        // Assert
        assert_eq!(error.code, "FLEKTOR.RECONCILE.INVALID_RULE");
        assert!(descriptor().error_codes.contains(&error.code));
    }

    #[test]
    fn comparison_is_deterministic_and_reports_mismatches() {
        // Arrange
        let mut input = config();
        input.rules = vec![CompareRule {
            column: "amount".into(),
            tolerance: None,
            equals: Some(true),
        }];

        // Act
        let result = compare(
            &[json!({"id": 1, "amount": 10})],
            &[json!({"id": 1, "amount": 11})],
            &input,
        )
        .expect("comparison");

        // Assert
        assert_eq!(result.0.value_mismatches, 1);
        assert_eq!(result.1.len(), 1);
    }

    #[test]
    fn outputs_within_budget_match_the_previous_golden_result() {
        // Arrange
        let mut input = config();
        input.rules = vec![CompareRule {
            column: "value".into(),
            tolerance: None,
            equals: Some(true),
        }];
        let left = vec![
            json!({"id": 2, "value": "same"}),
            json!({"id": 1, "value": "left"}),
        ];
        let right = vec![
            json!({"id": 3, "value": "right"}),
            json!({"id": 2, "value": "same"}),
            json!({"id": 1, "value": "right"}),
        ];

        // Act
        let result = compare(&left, &right, &input).expect("comparison");

        // Assert
        assert_eq!(
            serde_json::to_value(result.0).expect("metrics JSON"),
            json!({
                "left_rows": 2,
                "right_rows": 3,
                "matched": 1,
                "left_only": 0,
                "right_only": 1,
                "value_mismatches": 1,
                "truncated": false
            })
        );
        assert_eq!(
            result.1,
            vec![
                json!({
                    "key": "[1]",
                    "kind": "value_mismatch",
                    "left": {"id": 1, "value": "left"},
                    "right": {"id": 1, "value": "right"}
                }),
                json!({
                    "key": "[3]",
                    "kind": "right_only",
                    "right": {"id": 3, "value": "right"}
                })
            ]
        );
    }

    #[test]
    fn duplicate_first_and_last_policies_select_the_expected_row() {
        // Arrange
        let left = vec![
            json!({"id": 1, "value": "first"}),
            json!({"id": 1, "value": "last"}),
        ];
        let right = vec![json!({"id": 1, "value": "first"})];
        let mut input = config();
        input.rules = vec![CompareRule {
            column: "value".into(),
            tolerance: None,
            equals: Some(true),
        }];

        // Act
        input.options.duplicate_keys = "first".into();
        let first = compare(&left, &right, &input).expect("first duplicate policy");
        input.options.duplicate_keys = "last".into();
        let last = compare(&left, &right, &input).expect("last duplicate policy");

        // Assert
        assert_eq!(first.0.matched, 1);
        assert_eq!(first.0.value_mismatches, 0);
        assert_eq!(last.0.matched, 0);
        assert_eq!(last.0.value_mismatches, 1);
        assert_eq!(last.1[0]["left"]["value"], "last");
    }

    #[test]
    fn duplicate_policy_validation_remains_conditional_on_repeated_keys() {
        // Arrange
        let single = [json!({"id": 1, "value": "only"})];
        let duplicate = [
            json!({"id": 1, "value": "first"}),
            json!({"id": 1, "value": "last"}),
        ];
        let mut input = config();

        // Act
        let unique_results = ["error", "first", "last", "replace"].map(|policy| {
            input.options.duplicate_keys = policy.into();
            ReconcileComparator::new(&input, DEFAULT_MAX_DIFF_BYTES, None, true)
                .rows_by_key(&single)
        });
        input.options.duplicate_keys = "error".into();
        let duplicate_error = ReconcileComparator::new(&input, DEFAULT_MAX_DIFF_BYTES, None, true)
            .rows_by_key(&duplicate)
            .expect_err("error policy rejects repeated key");
        input.options.duplicate_keys = "replace".into();
        let invalid_policy_error =
            ReconcileComparator::new(&input, DEFAULT_MAX_DIFF_BYTES, None, true)
                .rows_by_key(&duplicate)
                .expect_err("invalid policy is checked on repetition");

        // Assert
        assert!(unique_results.into_iter().all(|result| result.is_ok()));
        assert_eq!(duplicate_error.code, "FLEKTOR.RECONCILE.DUPLICATE_KEY");
        assert_eq!(
            invalid_policy_error.message,
            "RECONCILE duplicate policy is invalid"
        );
    }

    #[test]
    fn configuration_rejects_invalid_limits_and_duplicate_policy() {
        // Arrange
        let mut input = config();
        input.options.max_diff_rows = 0;

        // Act
        let invalid_limit = input.validate();
        input.options = ReconcileOptions {
            duplicate_keys: "replace".into(),
            ..ReconcileOptions::default()
        };
        let invalid_policy = input.validate();

        // Assert
        assert!(invalid_limit.is_err());
        assert!(invalid_policy.is_err());
    }

    #[test]
    fn options_parse_budgets_without_changing_the_public_options_type() {
        // Arrange
        let input = json!({
            "left": [], "right": [], "keys": ["id"],
            "options": {"maxRows": 12, "maxInputBytes": 2048, "maxDiffBytes": 4096}
        });

        // Act
        let request = ReconcileRequest::parse(input, 4096).expect("request");

        // Assert
        assert_eq!(request.budgets.max_rows, 12);
        assert_eq!(request.budgets.max_input_bytes, 2048);
        assert_eq!(request.budgets.max_diff_bytes, 4096);
        assert_eq!(request.config.options.max_diff_rows, 10_000);
    }

    #[test]
    fn request_rejects_input_budget_above_host_limit() {
        // Arrange
        let input = json!({
            "left": [], "right": [], "keys": ["id"],
            "options": {"maxInputBytes": 4097}
        });

        // Act
        let result = ReconcileRequest::parse(input, 4096);

        // Assert
        assert_eq!(
            result.expect_err("host limit").code,
            "FLEKTOR.RECONCILE.INVALID_BUDGET"
        );
    }

    #[test]
    fn byte_budget_truncates_diff_and_preserves_duplicate_and_tolerance_semantics() {
        // Arrange
        let mut input = config();
        input.rules = vec![CompareRule {
            column: "amount".into(),
            tolerance: Some(Tolerance {
                abs: Some(0.25),
                rel: None,
            }),
            equals: None,
        }];
        input.options.duplicate_keys = "last".into();
        let left = vec![
            json!({"id": 1, "amount": 10.0, "pad": "x".repeat(900)}),
            json!({"id": 1, "amount": 10.0, "pad": "chosen"}),
            json!({"id": 2, "amount": 1.0}),
            json!({"id": 3, "amount": 4.0, "pad": "y".repeat(1200)}),
        ];
        let right = vec![
            json!({"id": 1, "amount": 10.1}),
            json!({"id": 2, "amount": 2.0}),
        ];

        // Act
        let output = ReconcileComparator::new(&input, 1024, None, true)
            .run(&left, &right)
            .expect("comparison");

        // Assert
        assert_eq!(output.metrics.matched, 1);
        assert_eq!(output.metrics.value_mismatches, 1);
        assert!(output.metrics.truncated);
        assert!(output.diff_bytes.len() <= 1024);
    }

    #[test]
    fn cancellation_during_comparison_stops_at_the_next_thousand_key_boundary() {
        // Arrange
        let input = config();
        let rows = (0..2048).map(|id| json!({"id": id})).collect::<Vec<_>>();
        let cancellation = Arc::new(CancellationContext::default());
        let services = ConnectorServices {
            cancellation,
            ..Default::default()
        };
        let comparator = ReconcileComparator::new(&input, 1024, Some(&services), true)
            .with_cancel_after_keys(1024);

        // Act
        let result = comparator.run(&rows, &rows);

        // Assert
        assert_eq!(
            result.expect_err("mid-comparison cancellation").code,
            "FLEKTOR.OPERATOR.CANCELLED"
        );
    }

    #[test]
    fn bounded_array_stops_before_retaining_the_overflow_row() {
        // Arrange
        let bytes = br#"[{"id":1},{"id":2}]"#;
        let services = ConnectorServices::default();

        // Act
        let result = parse_bounded_array(bytes, 1, &services);

        // Assert
        assert_eq!(
            result.expect_err("row limit").code,
            "FLEKTOR.RECONCILE.TOO_MANY_ROWS"
        );
    }

    #[test]
    fn public_config_parser_accepts_execution_budgets() {
        // Arrange
        let input: Map<String, Value> = json!({
            "left": [], "right": [], "keys": ["id"],
            "options": {"maxRows": 8, "maxInputBytes": 8192}
        })
        .as_object()
        .expect("object")
        .clone();

        // Act
        let result = ReconcileConfig::parse(&input);

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn input_validator_checks_large_rows_without_copying_the_payloads() {
        // Arrange
        let input: Map<String, Value> = json!({
            "left": [{"id": 1, "padding": "x".repeat(2_000_000)}],
            "right": [],
            "keys": ["id"],
            "options": {"maxInputBytes": 2_000_000}
        })
        .as_object()
        .expect("object")
        .clone();

        // Act
        let result = ReconcileConfig::validate_input(&input);

        // Assert
        assert!(result.is_ok());
    }
}
