//! Compiles versioned decision-table assets into bounded deterministic evaluations.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::{self, Write};
use std::slice;

use serde::Deserialize;
use serde_json::{Map, Value};
use thiserror::Error;

use flektor_plugin_sdk::{ConnectorServices, OperatorError};

use crate::decision_table::contract::DecisionTableResult;
use crate::decision_table::contract::{
    DecisionTableCoverageAxis, DecisionTableCoverageFinding, DecisionTableCoverageReport,
};
use crate::decision_table::definition::{
    DECISION_TABLE_COVERAGE_CHECK_BUDGET, DECISION_TABLE_COVERAGE_REGION_BUDGET,
    DECISION_TABLE_MAX_ALTERNATIVES_PER_RULE, DECISION_TABLE_MAX_ARRAY_ITEMS,
    DECISION_TABLE_MAX_ASSET_BYTES, DECISION_TABLE_MAX_MATCHED_RULES,
    DECISION_TABLE_MAX_OPERATORS_PER_CELL, DECISION_TABLE_MAX_OUTPUTS,
    DECISION_TABLE_MAX_RULE_CELLS, DECISION_TABLE_MAX_RULES, DECISION_TABLE_MAX_VALUE_BYTES,
    DECISION_TABLE_MAX_VALUES,
};

const FORMAT: &str = "flektor.decision-table/v1";

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub(crate) enum DecisionError {
    #[error("decision table asset was not found")]
    AssetNotFound,
    #[error("decision table asset digest does not match its pin")]
    AssetDigestMismatch,
    #[error("decision table asset is invalid")]
    AssetInvalid,
    #[error("decision table has multiple matching rules")]
    MultipleMatches,
    #[error("decision table input value has an incompatible type")]
    InputTypeMismatch,
    #[error("decision table input or asset exceeds a configured limit")]
    LimitExceeded,
    #[error("decision table evaluation was cancelled")]
    Cancelled,
    #[error("decision table evaluation exceeded its deadline")]
    DeadlineExceeded,
}

impl DecisionError {
    pub(crate) fn into_operator_error(self) -> OperatorError {
        match self {
            Self::AssetNotFound => OperatorError::new(
                "FLEKTOR.DECISION.ASSET_NOT_FOUND",
                "decision table asset was not found",
            ),
            Self::AssetDigestMismatch => OperatorError::new(
                "FLEKTOR.DECISION.ASSET_DIGEST_MISMATCH",
                "decision table asset digest does not match its pin",
            ),
            Self::AssetInvalid => OperatorError::new(
                "FLEKTOR.DECISION.ASSET_INVALID",
                "decision table asset is invalid",
            ),
            Self::MultipleMatches => OperatorError::new(
                "FLEKTOR.DECISION.MULTIPLE_MATCHES",
                "decision table matched multiple rules",
            ),
            Self::InputTypeMismatch => OperatorError::new(
                "FLEKTOR.DECISION.INPUT_TYPE_MISMATCH",
                "decision table input value has an incompatible type",
            ),
            Self::LimitExceeded => OperatorError::new(
                "FLEKTOR.DECISION.LIMIT_EXCEEDED",
                "decision table input or asset exceeds a configured limit",
            ),
            Self::Cancelled => OperatorError::cancelled(),
            Self::DeadlineExceeded => OperatorError::deadline_exceeded(),
        }
    }

    fn from_services(services: &ConnectorServices) -> Result<(), Self> {
        services
            .check_cancelled()
            .map_err(|error| match error.code.as_str() {
                "FLEKTOR.OPERATOR.CANCELLED" => Self::Cancelled,
                "FLEKTOR.OPERATOR.TIMEOUT" => Self::DeadlineExceeded,
                _ => Self::AssetInvalid,
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecisionTablePin {
    pub(crate) id: String,
    pub(crate) version: u64,
    pub(crate) digest: String,
}

impl DecisionTablePin {
    pub(crate) fn parse(value: &Value) -> Result<Self, DecisionError> {
        let object = value.as_object().ok_or(DecisionError::AssetInvalid)?;
        if object.len() != 3 {
            return Err(DecisionError::AssetInvalid);
        }
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty() && id.len() <= 128)
            .ok_or(DecisionError::AssetInvalid)?;
        let version = object
            .get("version")
            .and_then(Value::as_u64)
            .filter(|version| *version > 0)
            .ok_or(DecisionError::AssetInvalid)?;
        let digest = object
            .get("digest")
            .and_then(Value::as_str)
            .filter(|digest| {
                digest.len() == 71
                    && digest.starts_with("sha256:")
                    && digest[7..]
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            })
            .ok_or(DecisionError::AssetInvalid)?;
        Ok(Self {
            id: id.to_owned(),
            version,
            digest: digest.to_owned(),
        })
    }

    pub(crate) fn resource_key(&self) -> String {
        format!("asset:{}:{}", self.id, self.version)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HitPolicy {
    First,
    Unique,
    Collect,
}

impl HitPolicy {
    fn parse(value: &str) -> Result<Self, DecisionError> {
        match value {
            "first" => Ok(Self::First),
            "unique" => Ok(Self::Unique),
            "collect" => Ok(Self::Collect),
            _ => Err(DecisionError::AssetInvalid),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColumnType {
    String,
    Number,
    Integer,
    Boolean,
    Array(ArrayItemType),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrayItemType {
    String,
    Integer,
    Boolean,
}

impl ColumnType {
    fn parse(value: &Value) -> Result<Self, DecisionError> {
        if let Some(value) = value.as_str() {
            return match value {
                "string" => Ok(Self::String),
                "number" => Ok(Self::Number),
                "integer" => Ok(Self::Integer),
                "boolean" => Ok(Self::Boolean),
                _ => Err(DecisionError::AssetInvalid),
            };
        }

        let object = value.as_object().ok_or(DecisionError::AssetInvalid)?;
        if object.len() != 2 || object.get("type").and_then(Value::as_str) != Some("array") {
            return Err(DecisionError::AssetInvalid);
        }
        let item_type = match object.get("items").and_then(Value::as_str) {
            Some("string") => ArrayItemType::String,
            Some("integer") => ArrayItemType::Integer,
            Some("boolean") => ArrayItemType::Boolean,
            _ => return Err(DecisionError::AssetInvalid),
        };
        Ok(Self::Array(item_type))
    }

    fn parse_value<'a>(&self, value: &'a Value) -> Result<CellValue<'a>, DecisionError> {
        match self {
            Self::String => value
                .as_str()
                .map(CellValue::String)
                .ok_or(DecisionError::InputTypeMismatch),
            Self::Number => value
                .as_f64()
                .filter(|number| number.is_finite())
                .map(CellValue::Number)
                .ok_or(DecisionError::InputTypeMismatch),
            Self::Integer => value
                .as_i64()
                .map(CellValue::Integer)
                .ok_or(DecisionError::InputTypeMismatch),
            Self::Boolean => value
                .as_bool()
                .map(CellValue::Boolean)
                .ok_or(DecisionError::InputTypeMismatch),
            Self::Array(item_type) => {
                let values = value.as_array().ok_or(DecisionError::InputTypeMismatch)?;
                if values.len() > DECISION_TABLE_MAX_ARRAY_ITEMS {
                    return Err(DecisionError::LimitExceeded);
                }
                let mut values = values
                    .iter()
                    .map(|value| item_type.parse_value(value))
                    .collect::<Result<Vec<_>, _>>()?;
                values.sort_unstable();
                values.dedup();
                Ok(CellValue::Array(values))
            }
        }
    }

    fn parse_condition_value(&self, value: &Value) -> Result<Scalar, DecisionError> {
        match self {
            Self::String => value
                .as_str()
                .map(|value| Scalar::String(value.to_owned()))
                .ok_or(DecisionError::AssetInvalid),
            Self::Number => value
                .as_f64()
                .filter(|number| number.is_finite())
                .map(Scalar::Number)
                .ok_or(DecisionError::AssetInvalid),
            Self::Integer => value
                .as_i64()
                .map(Scalar::Integer)
                .ok_or(DecisionError::AssetInvalid),
            Self::Boolean => value
                .as_bool()
                .map(Scalar::Boolean)
                .ok_or(DecisionError::AssetInvalid),
            Self::Array(_) => Err(DecisionError::AssetInvalid),
        }
    }

    fn is_numeric(self) -> bool {
        matches!(self, Self::Number | Self::Integer)
    }

    fn is_array(self) -> bool {
        matches!(self, Self::Array(_))
    }
}

impl ArrayItemType {
    fn parse_value<'a>(self, value: &'a Value) -> Result<ArrayScalar<'a>, DecisionError> {
        match self {
            Self::String => value
                .as_str()
                .map(ArrayScalar::String)
                .ok_or(DecisionError::InputTypeMismatch),
            Self::Integer => value
                .as_i64()
                .map(ArrayScalar::Integer)
                .ok_or(DecisionError::InputTypeMismatch),
            Self::Boolean => value
                .as_bool()
                .map(ArrayScalar::Boolean)
                .ok_or(DecisionError::InputTypeMismatch),
        }
    }

    fn parse_condition_value(self, value: &Value) -> Result<Scalar, DecisionError> {
        match self {
            Self::String => value
                .as_str()
                .map(|value| Scalar::String(value.to_owned()))
                .ok_or(DecisionError::AssetInvalid),
            Self::Integer => value
                .as_i64()
                .map(Scalar::Integer)
                .ok_or(DecisionError::AssetInvalid),
            Self::Boolean => value
                .as_bool()
                .map(Scalar::Boolean)
                .ok_or(DecisionError::AssetInvalid),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct InputColumn {
    name: String,
    kind: ColumnType,
    optional: bool,
}

#[derive(Clone, Debug, PartialEq)]
struct OutputColumn {
    name: String,
    kind: ColumnType,
}

#[derive(Clone, Debug, PartialEq)]
struct RuleCondition {
    input_index: usize,
    condition: Condition,
}

#[derive(Clone, Debug, PartialEq)]
struct DecisionRule {
    id: String,
    alternatives: Vec<Vec<RuleCondition>>,
    then: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DecisionTableAsset {
    hit_policy: HitPolicy,
    inputs: Vec<InputColumn>,
    input_names: HashSet<String>,
    outputs: Vec<OutputColumn>,
    rules: Vec<DecisionRule>,
    default: Option<Map<String, Value>>,
}

impl DecisionTableAsset {
    pub(crate) fn parse(payload: Value) -> Result<Self, DecisionError> {
        ensure_serialized_size(&payload, DECISION_TABLE_MAX_ASSET_BYTES)?;
        let raw: RawAsset =
            serde_json::from_value(payload).map_err(|_| DecisionError::AssetInvalid)?;
        if raw.format != FORMAT {
            return Err(DecisionError::AssetInvalid);
        }
        let hit_policy = HitPolicy::parse(&raw.hit_policy)?;
        if raw.inputs.len() > DECISION_TABLE_MAX_VALUES
            || raw.outputs.len() > DECISION_TABLE_MAX_OUTPUTS
            || raw.rules.len() > DECISION_TABLE_MAX_RULES
        {
            return Err(DecisionError::LimitExceeded);
        }

        let mut input_indexes = BTreeMap::new();
        let mut inputs = Vec::with_capacity(raw.inputs.len());
        for raw_input in raw.inputs {
            if raw_input.name.is_empty()
                || raw_input.name.len() > DECISION_TABLE_MAX_VALUE_BYTES
                || input_indexes
                    .insert(raw_input.name.clone(), inputs.len())
                    .is_some()
            {
                return Err(DecisionError::AssetInvalid);
            }
            inputs.push(InputColumn {
                name: raw_input.name,
                kind: ColumnType::parse(&raw_input.kind)?,
                optional: raw_input.optional,
            });
        }
        let input_names = inputs.iter().map(|input| input.name.clone()).collect();

        let mut output_names = HashSet::with_capacity(raw.outputs.len());
        let mut outputs = Vec::with_capacity(raw.outputs.len());
        for raw_output in raw.outputs {
            if raw_output.name.is_empty() || !output_names.insert(raw_output.name.clone()) {
                return Err(DecisionError::AssetInvalid);
            }
            let kind = ColumnType::parse(&raw_output.kind)?;
            if kind.is_array() {
                return Err(DecisionError::AssetInvalid);
            }
            outputs.push(OutputColumn {
                name: raw_output.name,
                kind,
            });
        }

        let raw_rules = raw.rules;
        let mut total_cells = 0usize;
        for raw_rule in &raw_rules {
            let alternatives = raw_rule.when.as_alternatives();
            if alternatives.is_empty() {
                return Err(DecisionError::AssetInvalid);
            }
            if alternatives.len() > DECISION_TABLE_MAX_ALTERNATIVES_PER_RULE {
                return Err(DecisionError::LimitExceeded);
            }
            for alternative in alternatives {
                total_cells = total_cells
                    .checked_add(alternative.len())
                    .ok_or(DecisionError::LimitExceeded)?;
                if total_cells > DECISION_TABLE_MAX_RULE_CELLS {
                    return Err(DecisionError::LimitExceeded);
                }
            }
        }

        let mut rule_ids = HashSet::with_capacity(raw_rules.len());
        let mut rules = Vec::with_capacity(raw_rules.len());
        for raw_rule in raw_rules {
            if raw_rule.id.is_empty() || !rule_ids.insert(raw_rule.id.clone()) {
                return Err(DecisionError::AssetInvalid);
            }
            let alternatives = raw_rule
                .when
                .into_alternatives()
                .into_iter()
                .map(|when| {
                    when.into_iter()
                        .map(|(name, value)| {
                            let input_index = *input_indexes
                                .get(&name)
                                .ok_or(DecisionError::AssetInvalid)?;
                            let kind = inputs[input_index].kind;
                            Ok(RuleCondition {
                                input_index,
                                condition: Condition::parse(&value, kind)?,
                            })
                        })
                        .collect::<Result<Vec<_>, DecisionError>>()
                })
                .collect::<Result<Vec<_>, DecisionError>>()?;
            Self::validate_output(&raw_rule.then, &outputs)?;
            rules.push(DecisionRule {
                id: raw_rule.id,
                alternatives,
                then: raw_rule.then,
            });
        }
        if let Some(default) = &raw.default {
            Self::validate_output(default, &outputs)?;
        }

        Ok(Self {
            hit_policy,
            inputs,
            input_names,
            outputs,
            rules,
            default: raw.default,
        })
    }

    pub(crate) fn coverage_report(&self) -> DecisionTableCoverageReport {
        let candidates = (0..self.inputs.len())
            .map(|index| self.coverage_candidates(index))
            .collect::<Option<Vec<_>>>();
        let Some(candidates) = candidates else {
            return DecisionTableCoverageReport {
                truncated: true,
                findings: vec![coverage_finding("decision_table_coverage_truncated")],
                ..Default::default()
            };
        };

        let region_count = candidates
            .iter()
            .try_fold(1usize, |count, values| count.checked_mul(values.len()));
        let Some(region_count) =
            region_count.filter(|count| *count <= DECISION_TABLE_COVERAGE_REGION_BUDGET)
        else {
            return DecisionTableCoverageReport {
                truncated: true,
                findings: vec![coverage_finding("decision_table_coverage_truncated")],
                ..Default::default()
            };
        };

        let condition_count = self
            .rules
            .iter()
            .flat_map(|rule| &rule.alternatives)
            .map(Vec::len)
            .sum::<usize>();
        if region_count
            .checked_mul(condition_count)
            .is_none_or(|checks| checks > DECISION_TABLE_COVERAGE_CHECK_BUDGET)
        {
            return DecisionTableCoverageReport {
                truncated: true,
                findings: vec![coverage_finding("decision_table_coverage_truncated")],
                ..Default::default()
            };
        }

        let mut groups =
            BTreeMap::<Vec<String>, (usize, Vec<Vec<DecisionTableCoverageAxis>>)>::new();
        for region_index in 0..region_count {
            let mut remainder = region_index;
            let mut indexes = vec![0; candidates.len()];
            let mut values = Map::new();
            for index in (0..candidates.len()).rev() {
                let candidate_index = remainder % candidates[index].len();
                remainder /= candidates[index].len();
                indexes[index] = candidate_index;
                if let Some(value) = &candidates[index][candidate_index] {
                    values.insert(self.inputs[index].name.clone(), value.clone());
                }
            }
            let Ok(input_values) = self.input_values(&values) else {
                return DecisionTableCoverageReport {
                    truncated: true,
                    findings: vec![coverage_finding("decision_table_coverage_truncated")],
                    ..Default::default()
                };
            };
            let matched = self
                .rules
                .iter()
                .filter(|rule| {
                    rule.alternatives.iter().any(|conditions| {
                        conditions.iter().all(|condition| {
                            condition
                                .condition
                                .matches(input_values[condition.input_index].as_ref())
                        })
                    })
                })
                .map(|rule| rule.id.clone())
                .collect::<Vec<_>>();
            let entry = groups.entry(matched).or_insert_with(|| (0, Vec::new()));
            entry.0 = entry.0.saturating_add(1);
            if entry.1.len() < 16 {
                entry.1.push(
                    indexes
                        .iter()
                        .enumerate()
                        .map(|(index, partition)| DecisionTableCoverageAxis {
                            input: self.inputs[index].name.clone(),
                            partition: *partition,
                        })
                        .collect(),
                );
            }
            if groups.len() > 64 {
                return DecisionTableCoverageReport {
                    truncated: true,
                    findings: vec![coverage_finding("decision_table_coverage_truncated")],
                    ..Default::default()
                };
            }
        }

        let findings = groups
            .into_iter()
            .filter_map(|(rule_ids, (region_count, regions))| {
                let code = if rule_ids.is_empty() {
                    "decision_table_gap"
                } else if rule_ids.len() > 1 {
                    "decision_table_overlap"
                } else {
                    return None;
                };
                Some(DecisionTableCoverageFinding {
                    code: code.into(),
                    rule_ids,
                    regions,
                    region_count,
                })
            })
            .collect();
        DecisionTableCoverageReport {
            regions_checked: region_count,
            findings,
            truncated: false,
        }
    }

    fn coverage_candidates(&self, input_index: usize) -> Option<Vec<Option<Value>>> {
        let input = self.inputs.get(input_index)?;
        let mut scalars = Vec::new();
        for rule in &self.rules {
            for condition in rule
                .alternatives
                .iter()
                .flat_map(|alternative| alternative.iter())
                .filter(|condition| condition.input_index == input_index)
            {
                condition.condition.collect_scalars(&mut scalars);
            }
        }

        let mut candidates = BTreeMap::new();
        match input.kind {
            ColumnType::String => {
                for scalar in scalars {
                    if let Scalar::String(value) = scalar
                        && !insert_coverage_candidate(&mut candidates, Value::String(value.clone()))
                    {
                        return None;
                    }
                }
                let mut other = "__flektor_coverage_other__".to_owned();
                while candidates.contains_key(&Value::String(other.clone()).to_string()) {
                    other.push('_');
                }
                insert_coverage_candidate(&mut candidates, Value::String(other));
            }
            ColumnType::Boolean => {
                insert_coverage_candidate(&mut candidates, Value::Bool(false));
                insert_coverage_candidate(&mut candidates, Value::Bool(true));
            }
            ColumnType::Integer => {
                let mut values = BTreeSet::from([0i64]);
                for scalar in scalars {
                    if let Scalar::Integer(value) = scalar {
                        values.insert(*value);
                        values.insert(value.saturating_sub(1));
                        values.insert(value.saturating_add(1));
                    }
                }
                for value in values {
                    if !insert_coverage_candidate(&mut candidates, Value::from(value)) {
                        return None;
                    }
                }
            }
            ColumnType::Number => {
                let mut values = vec![0.0f64];
                for scalar in scalars {
                    if let Scalar::Number(value) = scalar {
                        values.push(*value);
                        values.push(value.next_down());
                        values.push(value.next_up());
                    }
                }
                values.sort_by(|left, right| left.total_cmp(right));
                values.dedup_by(|left, right| *left == *right);
                for value in values {
                    if let Some(number) = serde_json::Number::from_f64(value)
                        && !insert_coverage_candidate(&mut candidates, Value::Number(number))
                    {
                        return None;
                    }
                }
            }
            ColumnType::Array(_) => {
                let mut items = BTreeMap::new();
                for scalar in scalars {
                    let value = scalar_value(scalar)?;
                    items.insert(value.to_string(), value);
                }
                if let ColumnType::Array(ArrayItemType::String) = input.kind {
                    let mut other = Value::String("__flektor_coverage_other__".into());
                    while items.contains_key(&other.to_string()) {
                        let Value::String(value) = &mut other else {
                            return None;
                        };
                        value.push('_');
                    }
                    items.insert(other.to_string(), other);
                }
                let mut subsets = vec![Vec::<Value>::new()];
                for item in items.into_values() {
                    if subsets.len() > DECISION_TABLE_COVERAGE_REGION_BUDGET / 2 {
                        return None;
                    }
                    let existing = subsets.len();
                    for index in 0..existing {
                        let mut with_item = subsets[index].clone();
                        with_item.push(item.clone());
                        subsets.push(with_item);
                    }
                }
                for subset in subsets {
                    if !insert_coverage_candidate(&mut candidates, Value::Array(subset)) {
                        return None;
                    }
                }
            }
        }

        let mut candidates = candidates.into_values().map(Some).collect::<Vec<_>>();
        if input.optional {
            candidates.push(None);
        }
        Some(candidates)
    }

    fn validate_output(
        values: &Map<String, Value>,
        outputs: &[OutputColumn],
    ) -> Result<(), DecisionError> {
        if values.len() != outputs.len() {
            return Err(DecisionError::AssetInvalid);
        }
        for output in outputs {
            let value = values
                .get(&output.name)
                .ok_or(DecisionError::AssetInvalid)?;
            ensure_serialized_size(value, DECISION_TABLE_MAX_VALUE_BYTES)?;
            output.kind.parse_condition_value(value)?;
        }
        Ok(())
    }

    fn input_values<'a>(
        &'a self,
        values: &'a Map<String, Value>,
    ) -> Result<Vec<Option<CellValue<'a>>>, DecisionError> {
        if values.len() > DECISION_TABLE_MAX_VALUES {
            return Err(DecisionError::LimitExceeded);
        }
        if values.keys().any(|name| !self.input_names.contains(name)) {
            return Err(DecisionError::InputTypeMismatch);
        }
        let mut typed_values = Vec::with_capacity(self.inputs.len());
        for input in &self.inputs {
            match values.get(&input.name) {
                Some(value) => {
                    ensure_serialized_size(value, DECISION_TABLE_MAX_VALUE_BYTES)?;
                    typed_values.push(Some(input.kind.parse_value(value)?));
                }
                None if input.optional => typed_values.push(None),
                None => return Err(DecisionError::InputTypeMismatch),
            }
        }
        Ok(typed_values)
    }
}

#[derive(Clone, Debug)]
enum CellValue<'a> {
    String(&'a str),
    Number(f64),
    Integer(i64),
    Boolean(bool),
    Array(Vec<ArrayScalar<'a>>),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum ArrayScalar<'a> {
    String(&'a str),
    Integer(i64),
    Boolean(bool),
}

impl ArrayScalar<'_> {
    fn compare_scalar(&self, other: &Scalar) -> Option<Ordering> {
        match (self, other) {
            (Self::String(left), Scalar::String(right)) => Some((*left).cmp(right.as_str())),
            (Self::Integer(left), Scalar::Integer(right)) => Some(left.cmp(right)),
            (Self::Boolean(left), Scalar::Boolean(right)) => Some(left.cmp(right)),
            _ => None,
        }
    }
}

impl CellValue<'_> {
    fn compare(&self, other: &Scalar) -> Option<Ordering> {
        match (self, other) {
            (Self::String(left), Scalar::String(right)) => Some((*left).cmp(right.as_str())),
            (Self::Number(left), Scalar::Number(right)) => left.partial_cmp(right),
            (Self::Integer(left), Scalar::Integer(right)) => Some(left.cmp(right)),
            (Self::Boolean(left), Scalar::Boolean(right)) => Some(left.cmp(right)),
            _ => None,
        }
    }

    fn contains(&self, expected: &Scalar) -> bool {
        let Self::Array(values) = self else {
            return false;
        };
        values
            .binary_search_by(|value| value.compare_scalar(expected).unwrap_or(Ordering::Less))
            .is_ok()
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Scalar {
    String(String),
    Number(f64),
    Integer(i64),
    Boolean(bool),
}

#[derive(Clone, Debug, PartialEq)]
enum Condition {
    All(Vec<Condition>),
    Not(Box<Condition>),
    Eq(Scalar),
    Ne(Scalar),
    Lt(Scalar),
    Lte(Scalar),
    Gt(Scalar),
    Gte(Scalar),
    In(Vec<Scalar>),
    Between(Scalar, Scalar),
    Exists(bool),
    Contains(Scalar),
    ContainsAny(Vec<Scalar>),
    ContainsAll(Vec<Scalar>),
}

impl Condition {
    fn collect_scalars<'a>(&'a self, values: &mut Vec<&'a Scalar>) {
        match self {
            Self::All(conditions) => {
                for condition in conditions {
                    condition.collect_scalars(values);
                }
            }
            Self::Not(condition) => condition.collect_scalars(values),
            Self::Eq(value)
            | Self::Ne(value)
            | Self::Lt(value)
            | Self::Lte(value)
            | Self::Gt(value)
            | Self::Gte(value)
            | Self::Contains(value) => values.push(value),
            Self::In(expected) | Self::ContainsAny(expected) | Self::ContainsAll(expected) => {
                values.extend(expected);
            }
            Self::Between(lower, upper) => values.extend([lower, upper]),
            Self::Exists(_) => {}
        }
    }
}

impl Condition {
    fn parse(value: &Value, kind: ColumnType) -> Result<Self, DecisionError> {
        ensure_serialized_size(value, DECISION_TABLE_MAX_VALUE_BYTES)?;
        let object = value.as_object().ok_or(DecisionError::AssetInvalid)?;
        if object.is_empty() {
            return Err(DecisionError::AssetInvalid);
        }
        if object.len() > DECISION_TABLE_MAX_OPERATORS_PER_CELL {
            return Err(DecisionError::LimitExceeded);
        }
        if object.len() == 1 {
            let (operator, operand) = object.iter().next().ok_or(DecisionError::AssetInvalid)?;
            if operator == "not" {
                let inner = Self::parse(operand, kind)?;
                if matches!(&inner, Self::Not(_) | Self::Exists(true)) {
                    return Err(DecisionError::AssetInvalid);
                }
                return Ok(Self::Not(Box::new(inner)));
            }
        }
        if object.contains_key("not") || (object.len() > 1 && object.contains_key("eq")) {
            return Err(DecisionError::AssetInvalid);
        }

        let conditions = object
            .iter()
            .map(|(operator, operand)| Self::parse_operator(operator, operand, kind))
            .collect::<Result<Vec<_>, _>>()?;
        if conditions.len() == 1 {
            conditions
                .into_iter()
                .next()
                .ok_or(DecisionError::AssetInvalid)
        } else {
            Ok(Self::All(conditions))
        }
    }

    fn parse_operator(
        operator: &str,
        operand: &Value,
        kind: ColumnType,
    ) -> Result<Self, DecisionError> {
        match operator {
            "eq" => Ok(Self::Eq(kind.parse_condition_value(operand)?)),
            "ne" => Ok(Self::Ne(kind.parse_condition_value(operand)?)),
            "lt" | "lte" | "gt" | "gte" => {
                if !kind.is_numeric() {
                    return Err(DecisionError::AssetInvalid);
                }
                let scalar = kind.parse_condition_value(operand)?;
                match operator {
                    "lt" => Ok(Self::Lt(scalar)),
                    "lte" => Ok(Self::Lte(scalar)),
                    "gt" => Ok(Self::Gt(scalar)),
                    _ => Ok(Self::Gte(scalar)),
                }
            }
            "in" => {
                let values = operand.as_array().ok_or(DecisionError::AssetInvalid)?;
                if values.is_empty() {
                    return Err(DecisionError::AssetInvalid);
                }
                if values.len() > DECISION_TABLE_MAX_VALUES {
                    return Err(DecisionError::LimitExceeded);
                }
                values
                    .iter()
                    .map(|value| {
                        ensure_serialized_size(value, DECISION_TABLE_MAX_VALUE_BYTES)?;
                        kind.parse_condition_value(value)
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map(Self::In)
            }
            "between" => {
                if !kind.is_numeric() {
                    return Err(DecisionError::AssetInvalid);
                }
                let values = operand.as_array().ok_or(DecisionError::AssetInvalid)?;
                if values.len() != 2 {
                    return Err(DecisionError::AssetInvalid);
                }
                let lower = kind.parse_condition_value(&values[0])?;
                let upper = kind.parse_condition_value(&values[1])?;
                if lower
                    .compare_numeric(&upper)
                    .is_none_or(|order| order.is_gt())
                {
                    return Err(DecisionError::AssetInvalid);
                }
                Ok(Self::Between(lower, upper))
            }
            "exists" => operand
                .as_bool()
                .map(Self::Exists)
                .ok_or(DecisionError::AssetInvalid),
            "contains" | "containsAny" | "containsAll" => {
                let ColumnType::Array(item_type) = kind else {
                    return Err(DecisionError::AssetInvalid);
                };
                if operator == "contains" {
                    return item_type.parse_condition_value(operand).map(Self::Contains);
                }
                let values = operand.as_array().ok_or(DecisionError::AssetInvalid)?;
                if values.is_empty() {
                    return Err(DecisionError::AssetInvalid);
                }
                if values.len() > DECISION_TABLE_MAX_VALUES {
                    return Err(DecisionError::LimitExceeded);
                }
                let values = values
                    .iter()
                    .map(|value| {
                        ensure_serialized_size(value, DECISION_TABLE_MAX_VALUE_BYTES)?;
                        item_type.parse_condition_value(value)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if operator == "containsAny" {
                    Ok(Self::ContainsAny(values))
                } else {
                    Ok(Self::ContainsAll(values))
                }
            }
            _ => Err(DecisionError::AssetInvalid),
        }
    }

    fn matches(&self, value: Option<&CellValue<'_>>) -> bool {
        if let Self::Exists(expected) = self {
            return value.is_some() == *expected;
        }
        let Some(value) = value else {
            return false;
        };
        self.matches_present(value)
    }

    fn matches_present(&self, value: &CellValue<'_>) -> bool {
        match self {
            Self::All(conditions) => conditions
                .iter()
                .all(|condition| condition.matches_present(value)),
            Self::Not(condition) => !condition.matches_present(value),
            Self::Eq(expected) => value.compare(expected).is_some_and(|order| order.is_eq()),
            Self::Ne(expected) => value.compare(expected).is_some_and(|order| !order.is_eq()),
            Self::Lt(expected) => value.compare(expected).is_some_and(|order| order.is_lt()),
            Self::Lte(expected) => value.compare(expected).is_some_and(|order| !order.is_gt()),
            Self::Gt(expected) => value.compare(expected).is_some_and(|order| order.is_gt()),
            Self::Gte(expected) => value.compare(expected).is_some_and(|order| !order.is_lt()),
            Self::In(expected) => expected
                .iter()
                .any(|candidate| value.compare(candidate).is_some_and(|order| order.is_eq())),
            Self::Between(lower, upper) => {
                value.compare(lower).is_some_and(|order| !order.is_lt())
                    && value.compare(upper).is_some_and(|order| !order.is_gt())
            }
            Self::Contains(expected) => value.contains(expected),
            Self::ContainsAny(expected) => {
                expected.iter().any(|candidate| value.contains(candidate))
            }
            Self::ContainsAll(expected) => {
                expected.iter().all(|candidate| value.contains(candidate))
            }
            Self::Exists(_) => false,
        }
    }
}

impl Scalar {
    fn compare_numeric(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Number(left), Self::Number(right)) => left.partial_cmp(right),
            (Self::Integer(left), Self::Integer(right)) => Some(left.cmp(right)),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawAsset {
    format: String,
    hit_policy: String,
    inputs: Vec<RawColumn>,
    outputs: Vec<RawColumn>,
    rules: Vec<RawRule>,
    #[serde(default)]
    default: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawColumn {
    name: String,
    #[serde(rename = "type")]
    kind: Value,
    #[serde(default)]
    optional: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
enum RawWhen {
    Single(Map<String, Value>),
    Alternatives(Vec<Map<String, Value>>),
}

impl Default for RawWhen {
    fn default() -> Self {
        Self::Single(Map::new())
    }
}

impl RawWhen {
    fn as_alternatives(&self) -> &[Map<String, Value>] {
        match self {
            Self::Single(when) => slice::from_ref(when),
            Self::Alternatives(alternatives) => alternatives,
        }
    }

    fn into_alternatives(self) -> Vec<Map<String, Value>> {
        match self {
            Self::Single(when) => vec![when],
            Self::Alternatives(alternatives) => alternatives,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawRule {
    id: String,
    #[serde(default)]
    when: RawWhen,
    #[serde(rename = "then")]
    r#then: Map<String, Value>,
}

pub(crate) struct DecisionEvaluator<'a> {
    asset: &'a DecisionTableAsset,
}

trait EvaluationControl {
    fn check(&self) -> Result<(), DecisionError>;
}

struct InvocationControl<'a> {
    services: &'a ConnectorServices,
}

impl EvaluationControl for InvocationControl<'_> {
    fn check(&self) -> Result<(), DecisionError> {
        DecisionError::from_services(self.services)
    }
}

impl<'a> DecisionEvaluator<'a> {
    pub(crate) fn new(asset: &'a DecisionTableAsset) -> Self {
        Self { asset }
    }

    pub(crate) fn evaluate(
        &self,
        values: &Map<String, Value>,
        services: &ConnectorServices,
    ) -> Result<DecisionTableResult, DecisionError> {
        self.evaluate_with_control(values, &InvocationControl { services })
    }

    fn evaluate_with_control<C: EvaluationControl>(
        &self,
        values: &Map<String, Value>,
        control: &C,
    ) -> Result<DecisionTableResult, DecisionError> {
        control.check()?;
        let values = self.asset.input_values(values)?;
        let mut matched = Vec::new();
        let mut collected_outputs = Vec::new();
        let mut first_match = None;

        for (index, rule) in self.asset.rules.iter().enumerate() {
            if index % 256 == 0 {
                control.check()?;
            }
            let matches = rule.alternatives.iter().any(|conditions| {
                conditions.iter().all(|condition| {
                    condition
                        .condition
                        .matches(values[condition.input_index].as_ref())
                })
            });
            if !matches {
                continue;
            }
            match self.asset.hit_policy {
                HitPolicy::First => {
                    return Ok(DecisionTableResult {
                        matched: vec![rule.id.clone()],
                        output: Value::Object(rule.then.clone()),
                    });
                }
                HitPolicy::Unique => {
                    if first_match.is_some() {
                        return Err(DecisionError::MultipleMatches);
                    }
                    first_match = Some(rule);
                }
                HitPolicy::Collect => {
                    if matched.len() == DECISION_TABLE_MAX_MATCHED_RULES {
                        return Err(DecisionError::LimitExceeded);
                    }
                    matched.push(rule.id.clone());
                    collected_outputs.push(Value::Object(rule.then.clone()));
                }
            }
        }

        match self.asset.hit_policy {
            HitPolicy::First | HitPolicy::Unique => {
                if let Some(rule) = first_match {
                    return Ok(DecisionTableResult {
                        matched: vec![rule.id.clone()],
                        output: Value::Object(rule.then.clone()),
                    });
                }
                Ok(self.no_match_result())
            }
            HitPolicy::Collect if matched.is_empty() => Ok(self.no_match_result()),
            HitPolicy::Collect => Ok(DecisionTableResult {
                matched,
                output: Value::Array(collected_outputs),
            }),
        }
    }

    fn no_match_result(&self) -> DecisionTableResult {
        DecisionTableResult {
            matched: Vec::new(),
            output: self
                .asset
                .default
                .as_ref()
                .map(|values| Value::Object(values.clone()))
                .unwrap_or(Value::Null),
        }
    }
}

fn scalar_value(value: &Scalar) -> Option<Value> {
    match value {
        Scalar::String(value) => Some(Value::String(value.clone())),
        Scalar::Number(value) => serde_json::Number::from_f64(*value).map(Value::Number),
        Scalar::Integer(value) => Some(Value::from(*value)),
        Scalar::Boolean(value) => Some(Value::Bool(*value)),
    }
}

fn insert_coverage_candidate(candidates: &mut BTreeMap<String, Value>, value: Value) -> bool {
    let key = value.to_string();
    if candidates.contains_key(&key) {
        return true;
    }
    if candidates.len() >= DECISION_TABLE_COVERAGE_REGION_BUDGET {
        return false;
    }
    candidates.insert(key, value);
    true
}

fn coverage_finding(code: &str) -> DecisionTableCoverageFinding {
    DecisionTableCoverageFinding {
        code: code.into(),
        rule_ids: Vec::new(),
        regions: Vec::new(),
        region_count: 0,
    }
}

struct SizeLimitWriter {
    written: usize,
    limit: usize,
    exceeded: bool,
}

impl Write for SizeLimitWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.written {
            self.exceeded = true;
            return Err(io::Error::other(
                "decision table serialized size limit exceeded",
            ));
        }
        self.written += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn ensure_serialized_size(value: &Value, limit: usize) -> Result<(), DecisionError> {
    let mut writer = SizeLimitWriter {
        written: 0,
        limit,
        exceeded: false,
    };
    match serde_json::to_writer(&mut writer, value) {
        Ok(()) => Ok(()),
        Err(_) if writer.exceeded => Err(DecisionError::LimitExceeded),
        Err(_) => Err(DecisionError::AssetInvalid),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::iter::once as IterOnce;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use serde_json::{Map, Value, from_str, json};

    use flektor_plugin_sdk::{CancellationContext, ConnectorServices, canonical_request_digest};

    use super::{
        DECISION_TABLE_MAX_ALTERNATIVES_PER_RULE, DECISION_TABLE_MAX_ARRAY_ITEMS,
        DECISION_TABLE_MAX_ASSET_BYTES, DECISION_TABLE_MAX_MATCHED_RULES,
        DECISION_TABLE_MAX_OPERATORS_PER_CELL, DECISION_TABLE_MAX_OUTPUTS,
        DECISION_TABLE_MAX_RULE_CELLS, DECISION_TABLE_MAX_RULES, DECISION_TABLE_MAX_VALUES,
        DecisionError, DecisionEvaluator, DecisionTableAsset, DecisionTableResult,
        EvaluationControl, ensure_serialized_size,
    };

    struct CancelAtCheckpoint {
        cancellation: Arc<CancellationContext>,
        checks: AtomicUsize,
        cancel_on_check: usize,
    }

    impl EvaluationControl for CancelAtCheckpoint {
        fn check(&self) -> Result<(), DecisionError> {
            if self.checks.fetch_add(1, Ordering::Relaxed) + 1 == self.cancel_on_check {
                self.cancellation.cancel();
            }
            if self.cancellation.is_cancelled() {
                Err(DecisionError::Cancelled)
            } else {
                Ok(())
            }
        }
    }

    struct DecisionTableFixture;

    impl DecisionTableFixture {
        fn payload(policy: &str) -> Value {
            json!({
                "format": "flektor.decision-table/v1",
                "hitPolicy": policy,
                "inputs": [
                    {"name": "age", "type": "integer"},
                    {"name": "country", "type": "string", "optional": true},
                    {"name": "active", "type": "boolean", "optional": true}
                ],
                "outputs": [{"name": "tier", "type": "string"}],
                "rules": [
                    {"id": "adult", "when": {"age": {"gte": 18}}, "then": {"tier": "standard"}},
                    {"id": "minor", "when": {"age": {"lt": 18}}, "then": {"tier": "restricted"}}
                ],
                "default": {"tier": "unknown"}
            })
        }

        fn values() -> Map<String, Value> {
            json!({"age": 42}).as_object().cloned().expect("values")
        }

        fn evaluate(
            payload: Value,
            values: &Map<String, Value>,
        ) -> Result<DecisionTableResult, DecisionError> {
            let asset = DecisionTableAsset::parse(payload)?;
            DecisionEvaluator::new(&asset).evaluate(values, &ConnectorServices::default())
        }
    }

    #[test]
    fn serialized_size_counter_accepts_the_limit_and_rejects_one_byte_over() {
        // Arrange
        let value = json!({"value": "bounded"});
        let exact_size = serde_json::to_vec(&value)
            .expect("serialized fixture")
            .len();

        // Act
        let exact = ensure_serialized_size(&value, exact_size);
        let too_small = ensure_serialized_size(&value, exact_size - 1);

        // Assert
        assert_eq!(exact, Ok(()));
        assert_eq!(too_small, Err(DecisionError::LimitExceeded));
    }

    #[test]
    fn first_policy_returns_the_first_matching_rule_in_asset_order() {
        // Arrange
        let mut payload = DecisionTableFixture::payload("first");
        payload["rules"][1]["when"] = json!({});
        let values = DecisionTableFixture::values();

        // Act
        let result = DecisionTableFixture::evaluate(payload, &values).expect("evaluation");

        // Assert
        assert_eq!(result.matched, vec!["adult"]);
        assert_eq!(result.output, json!({"tier": "standard"}));
    }

    #[test]
    fn unique_policy_rejects_multiple_matches_and_collect_preserves_order() {
        // Arrange
        let mut unique = DecisionTableFixture::payload("unique");
        unique["rules"][1]["when"] = json!({});
        let mut collect = unique.clone();
        collect["hitPolicy"] = json!("collect");
        let values = DecisionTableFixture::values();

        // Act
        let unique_result = DecisionTableFixture::evaluate(unique, &values);
        let collect_result =
            DecisionTableFixture::evaluate(collect, &values).expect("collect evaluation");

        // Assert
        assert_eq!(unique_result, Err(DecisionError::MultipleMatches));
        assert_eq!(collect_result.matched, vec!["adult", "minor"]);
        assert_eq!(
            collect_result.output,
            json!([{"tier":"standard"}, {"tier":"restricted"}])
        );
    }

    #[test]
    fn each_condition_operator_matches_and_mismatches_per_declared_type() {
        // Arrange
        let conditions = [
            (json!({"eq": 42}), true),
            (json!({"ne": 41}), true),
            (json!({"lt": 43}), true),
            (json!({"lte": 42}), true),
            (json!({"gt": 41}), true),
            (json!({"gte": 42}), true),
            (json!({"in": [1, 42]}), true),
            (json!({"between": [42, 43]}), true),
            (json!({"exists": true}), true),
            (json!({"exists": false}), false),
        ];
        // Act
        let results = conditions.map(|(condition, expected)| {
            let mut payload = DecisionTableFixture::payload("first");
            payload["rules"][0]["when"]["age"] = condition;
            let actual = DecisionTableFixture::evaluate(payload, &DecisionTableFixture::values())
                .expect("condition evaluation")
                .matched
                .first()
                .is_some_and(|id| id == "adult");
            (actual, expected)
        });

        let all_match = results.iter().all(|(actual, expected)| actual == expected);

        // Assert
        assert!(all_match);
    }

    #[test]
    fn multiple_operators_and_cell_negation_compose_with_and() {
        let mut payload = DecisionTableFixture::payload("collect");
        payload["rules"] = json!([
            {
                "id": "age-band",
                "when": {"age": {"gte": 18, "lt": 65}},
                "then": {"tier": "standard"}
            },
            {
                "id": "outside-band",
                "when": {"age": {"not": {"between": [18, 64]}}},
                "then": {"tier": "restricted"}
            },
            {
                "id": "not-blocked",
                "when": {"country": {"not": {"eq": "BLOCKED"}}},
                "then": {"tier": "standard"}
            }
        ]);
        let mut values = DecisionTableFixture::values();
        values.insert("country".into(), json!("AR"));

        let in_range = DecisionTableFixture::evaluate(payload.clone(), &values).expect("evaluate");
        values.insert("age".into(), json!(17));
        values.insert("country".into(), json!("BLOCKED"));
        let outside_range = DecisionTableFixture::evaluate(payload.clone(), &values)
            .expect("evaluate outside range");
        values.insert("age".into(), json!(42));
        values.remove("country");
        let missing_negated_input =
            DecisionTableFixture::evaluate(payload, &values).expect("evaluate missing optional");

        assert_eq!(in_range.matched, vec!["age-band", "not-blocked"]);
        assert_eq!(outside_range.matched, vec!["outside-band"]);
        assert_eq!(missing_negated_input.matched, vec!["age-band"]);

        for invalid_condition in [
            json!({"not": {"exists": true}}),
            json!({"not": {"not": {"eq": 42}}}),
            json!({"eq": 42, "gte": 18}),
        ] {
            let mut invalid = DecisionTableFixture::payload("first");
            invalid["rules"][0]["when"]["age"] = invalid_condition;
            assert_eq!(
                DecisionTableAsset::parse(invalid),
                Err(DecisionError::AssetInvalid)
            );
        }
    }

    #[test]
    fn alternatives_match_once_and_respect_the_per_rule_limit() {
        let mut payload = DecisionTableFixture::payload("collect");
        payload["rules"] = json!([{
            "id": "alternatives",
            "when": [
                {"age": {"lt": 18}},
                {"country": {"eq": "AR"}},
                {"age": {"gte": 30}}
            ],
            "then": {"tier": "standard"}
        }]);
        let mut values = DecisionTableFixture::values();
        values.insert("country".into(), json!("AR"));

        let result = DecisionTableFixture::evaluate(payload.clone(), &values).expect("evaluate");
        assert_eq!(result.matched, vec!["alternatives"]);

        let mut exact_limit = payload.clone();
        exact_limit["rules"][0]["when"] = Value::Array(
            (0..DECISION_TABLE_MAX_ALTERNATIVES_PER_RULE)
                .map(|_| json!({"age": {"gte": 18}}))
                .collect(),
        );
        assert!(DecisionTableAsset::parse(exact_limit).is_ok());

        let mut over_limit = payload.clone();
        over_limit["rules"][0]["when"] = Value::Array(
            (0..=DECISION_TABLE_MAX_ALTERNATIVES_PER_RULE)
                .map(|_| json!({"age": {"gte": 18}}))
                .collect(),
        );
        assert_eq!(
            DecisionTableAsset::parse(over_limit),
            Err(DecisionError::LimitExceeded)
        );

        let mut empty = payload.clone();
        empty["rules"][0]["when"] = json!([]);
        assert_eq!(
            DecisionTableAsset::parse(empty),
            Err(DecisionError::AssetInvalid)
        );
    }

    #[test]
    fn array_columns_support_typed_containment_and_item_limits() {
        let mut payload = DecisionTableFixture::payload("collect");
        payload["inputs"] = json!([
            {"name": "age", "type": "integer"},
            {"name": "segments", "type": {"type": "array", "items": "string"}, "optional": true},
            {"name": "scores", "type": {"type": "array", "items": "integer"}},
            {"name": "flags", "type": {"type": "array", "items": "boolean"}}
        ]);
        payload["rules"] = json!([{
            "id": "eligible",
            "when": {
                "segments": {"contains": "premium"},
                "scores": {"containsAny": [2, 4]},
                "flags": {"containsAll": [false, true]}
            },
            "then": {"tier": "standard"}
        }]);
        let mut values = json!({
            "age": 42,
            "segments": ["standard", "premium", "premium"],
            "scores": [4, 6],
            "flags": [false, true]
        })
        .as_object()
        .cloned()
        .expect("values");

        let result = DecisionTableFixture::evaluate(payload.clone(), &values).expect("evaluate");
        assert_eq!(result.matched, vec!["eligible"]);

        values.remove("segments");
        let missing = DecisionTableFixture::evaluate(payload.clone(), &values).expect("missing");
        assert!(missing.matched.is_empty());

        values.insert("segments".into(), json!([1]));
        assert_eq!(
            DecisionTableFixture::evaluate(payload.clone(), &values),
            Err(DecisionError::InputTypeMismatch)
        );

        let mut exact_limit = values.clone();
        exact_limit.insert(
            "segments".into(),
            Value::Array(
                IterOnce(json!("premium"))
                    .chain(
                        (1..DECISION_TABLE_MAX_ARRAY_ITEMS).map(|index| json!(format!("s{index}"))),
                    )
                    .collect(),
            ),
        );
        assert!(DecisionTableFixture::evaluate(payload.clone(), &exact_limit).is_ok());

        let mut over_limit = exact_limit;
        over_limit["segments"]
            .as_array_mut()
            .expect("array")
            .push(json!("overflow"));
        assert_eq!(
            DecisionTableFixture::evaluate(payload.clone(), &over_limit),
            Err(DecisionError::LimitExceeded)
        );

        payload["inputs"][1]["type"]["items"] = json!("number");
        assert_eq!(
            DecisionTableAsset::parse(payload),
            Err(DecisionError::AssetInvalid)
        );
    }

    #[test]
    fn condition_and_total_cell_limits_are_checked_during_asset_parse() {
        let mut exact_operator_limit = DecisionTableFixture::payload("first");
        exact_operator_limit["rules"][0]["when"]["age"] = json!({
            "ne": 0,
            "lt": 43,
            "lte": 42,
            "gt": 41,
            "gte": 42,
            "in": [42],
            "between": [42, 42],
            "exists": true
        });
        assert!(
            DecisionTableFixture::evaluate(exact_operator_limit, &DecisionTableFixture::values())
                .is_ok()
        );

        let mut too_many_operators = DecisionTableFixture::payload("first");
        too_many_operators["rules"][0]["when"]["age"] = Value::Object(
            (0..=DECISION_TABLE_MAX_OPERATORS_PER_CELL)
                .map(|index| (format!("unknown{index}"), Value::Null))
                .collect(),
        );
        assert_eq!(
            DecisionTableAsset::parse(too_many_operators),
            Err(DecisionError::LimitExceeded)
        );

        let mut too_many_cells = DecisionTableFixture::payload("first");
        too_many_cells["inputs"] = json!([{"name":"age", "type":"integer"}]);
        let alternatives_per_rule = DECISION_TABLE_MAX_RULE_CELLS / DECISION_TABLE_MAX_RULES + 1;
        let alternatives = (0..alternatives_per_rule)
            .map(|_| json!({"age":{"exists":true}}))
            .collect::<Vec<_>>();
        too_many_cells["rules"] = Value::Array(
            (0..DECISION_TABLE_MAX_RULES)
                .map(|index| {
                    json!({
                        "id": format!("rule-{index}"),
                        "when": alternatives,
                        "then": {"tier": "standard"}
                    })
                })
                .collect(),
        );
        assert!(
            serde_json::to_vec(&too_many_cells)
                .expect("serialize bounded fixture")
                .len()
                < DECISION_TABLE_MAX_ASSET_BYTES
        );
        assert_eq!(
            DecisionTableAsset::parse(too_many_cells),
            Err(DecisionError::LimitExceeded)
        );
    }

    #[test]
    fn catalog_example_asset_is_valid_and_evaluates_to_its_expected_rule() {
        let example: Value = from_str(include_str!("../tests/fixtures/eligibility-asset.json"))
            .expect("catalog asset fixture is valid JSON");
        let asset = DecisionTableAsset::parse(example["payload"].clone()).expect("valid asset");
        assert_eq!(
            canonical_request_digest(&example["payload"]).expect("asset digest"),
            "sha256:6ac45e4765df4f6ebd639c45c4ce183673384ad9aa9d7174de49d26b0c667963"
        );
        let values = example["values"]
            .as_object()
            .expect("asset fixture has input values");
        let result = DecisionEvaluator::new(&asset)
            .evaluate(values, &ConnectorServices::default())
            .expect("sample eligibility decision");

        assert_eq!(result.matched, vec!["working-age-customer"]);
        assert_eq!(result.output, json!({"eligible": true}));
    }

    #[test]
    fn missing_extra_or_wrongly_typed_inputs_are_rejected() {
        // Arrange
        let asset =
            DecisionTableAsset::parse(DecisionTableFixture::payload("first")).expect("asset");
        let evaluator = DecisionEvaluator::new(&asset);
        let mut missing = DecisionTableFixture::values();
        missing.remove("age");
        let mut extra = DecisionTableFixture::values();
        extra.insert("unexpected".into(), json!(true));
        let mut wrong_type = DecisionTableFixture::values();
        wrong_type.insert("age".into(), json!("42"));

        // Act
        let missing_result = evaluator.evaluate(&missing, &ConnectorServices::default());
        let extra_result = evaluator.evaluate(&extra, &ConnectorServices::default());
        let wrong_type_result = evaluator.evaluate(&wrong_type, &ConnectorServices::default());

        // Assert
        assert_eq!(missing_result, Err(DecisionError::InputTypeMismatch));
        assert_eq!(extra_result, Err(DecisionError::InputTypeMismatch));
        assert_eq!(wrong_type_result, Err(DecisionError::InputTypeMismatch));
    }

    #[test]
    fn unknown_formats_operators_policies_and_columns_are_rejected() {
        // Arrange
        let mut unknown_format = DecisionTableFixture::payload("first");
        unknown_format["format"] = json!("flektor.decision-table/v2");
        let unknown_policy = DecisionTableFixture::payload("random");
        let mut unknown_operator = DecisionTableFixture::payload("first");
        unknown_operator["rules"][0]["when"]["age"] = json!({"matches": "adult"});
        let mut undeclared_input = DecisionTableFixture::payload("first");
        undeclared_input["rules"][0]["when"]["missing"] = json!({"eq": true});
        let mut wrong_output_type = DecisionTableFixture::payload("first");
        wrong_output_type["rules"][0]["then"]["tier"] = json!(42);

        // Act
        let results = [
            DecisionTableAsset::parse(unknown_format),
            DecisionTableAsset::parse(unknown_policy),
            DecisionTableAsset::parse(unknown_operator),
            DecisionTableAsset::parse(undeclared_input),
            DecisionTableAsset::parse(wrong_output_type),
        ];

        // Assert
        assert!(
            results
                .iter()
                .all(|result| *result == Err(DecisionError::AssetInvalid))
        );
    }

    #[test]
    fn asset_rule_and_value_limits_are_checked_before_evaluation() {
        // Arrange
        let mut too_many_rules = DecisionTableFixture::payload("first");
        let rule = too_many_rules["rules"][0].clone();
        too_many_rules["rules"] = Value::Array(vec![rule; DECISION_TABLE_MAX_RULES + 1]);
        let oversized_value = json!({"age": "x".repeat(1_048_577)});
        let oversized_asset = json!({"value": "x".repeat(DECISION_TABLE_MAX_ASSET_BYTES + 1)});
        let too_many_inputs = {
            let mut payload = DecisionTableFixture::payload("first");
            payload["inputs"] = Value::Array(
                (0..=DECISION_TABLE_MAX_VALUES)
                    .map(|index| json!({"name": format!("input-{index}"), "type": "string"}))
                    .collect(),
            );
            payload
        };
        let too_many_outputs = {
            let mut payload = DecisionTableFixture::payload("first");
            payload["outputs"] = Value::Array(
                (0..=DECISION_TABLE_MAX_OUTPUTS)
                    .map(|index| json!({"name": format!("output-{index}"), "type": "string"}))
                    .collect(),
            );
            payload
        };

        // Act
        let rule_result = DecisionTableAsset::parse(too_many_rules);
        let value_result = DecisionTableFixture::evaluate(
            DecisionTableFixture::payload("first"),
            oversized_value.as_object().expect("oversized object"),
        );
        let asset_size_result = DecisionTableAsset::parse(oversized_asset);
        let input_count_result = DecisionTableAsset::parse(too_many_inputs);
        let output_count_result = DecisionTableAsset::parse(too_many_outputs);

        // Assert
        assert_eq!(rule_result, Err(DecisionError::LimitExceeded));
        assert_eq!(value_result, Err(DecisionError::LimitExceeded));
        assert_eq!(asset_size_result, Err(DecisionError::LimitExceeded));
        assert_eq!(input_count_result, Err(DecisionError::LimitExceeded));
        assert_eq!(output_count_result, Err(DecisionError::LimitExceeded));
    }

    #[test]
    fn collect_rejects_a_match_count_over_the_configured_limit() {
        // Arrange
        let mut payload = DecisionTableFixture::payload("collect");
        let rules = (0..=DECISION_TABLE_MAX_MATCHED_RULES)
            .map(|index| {
                json!({
                    "id": format!("match-{index}"),
                    "when": {},
                    "then": {"tier": "standard"}
                })
            })
            .collect();
        payload["rules"] = Value::Array(rules);
        let values = DecisionTableFixture::values();

        // Act
        let result = DecisionTableFixture::evaluate(payload, &values);

        // Assert
        assert_eq!(result, Err(DecisionError::LimitExceeded));
    }

    #[test]
    fn evaluation_checks_cancellation_and_deadline_before_processing_rules() {
        // Arrange
        let asset =
            DecisionTableAsset::parse(DecisionTableFixture::payload("first")).expect("asset");
        let evaluator = DecisionEvaluator::new(&asset);
        let cancellation = Arc::new(CancellationContext::default());
        cancellation.cancel();
        let cancelled_services = ConnectorServices {
            cancellation,
            ..ConnectorServices::default()
        };
        let deadline_services = ConnectorServices {
            deadline: Some(Instant::now()),
            ..ConnectorServices::default()
        };
        let values = DecisionTableFixture::values();

        // Act
        let cancelled = evaluator.evaluate(&values, &cancelled_services);
        let deadline = evaluator.evaluate(&values, &deadline_services);

        // Assert
        assert_eq!(cancelled, Err(DecisionError::Cancelled));
        assert_eq!(deadline, Err(DecisionError::DeadlineExceeded));
    }

    #[test]
    fn evaluation_rechecks_cancellation_every_256_rules() {
        // Arrange
        let mut payload = DecisionTableFixture::payload("collect");
        let rules = (0..512)
            .map(|index| {
                json!({
                    "id": format!("rule-{index}"),
                    "when": {},
                    "then": {"tier": "standard"}
                })
            })
            .collect();
        payload["rules"] = Value::Array(rules);
        let asset = DecisionTableAsset::parse(payload).expect("asset");
        let evaluator = DecisionEvaluator::new(&asset);
        let cancellation = Arc::new(CancellationContext::default());
        let control = CancelAtCheckpoint {
            cancellation,
            checks: AtomicUsize::new(0),
            cancel_on_check: 3,
        };
        let values = DecisionTableFixture::values();

        // Act
        let result = evaluator.evaluate_with_control(&values, &control);

        // Assert
        assert_eq!(result, Err(DecisionError::Cancelled));
    }

    #[test]
    fn repeated_evaluation_returns_identical_results() {
        // Arrange
        let asset =
            DecisionTableAsset::parse(DecisionTableFixture::payload("first")).expect("asset");
        let evaluator = DecisionEvaluator::new(&asset);
        let values = DecisionTableFixture::values();
        let services = ConnectorServices::default();

        // Act
        let first = evaluator
            .evaluate(&values, &services)
            .expect("first result");
        let replay = evaluator
            .evaluate(&values, &services)
            .expect("replayed result");

        // Assert
        assert_eq!(first, replay);
    }

    #[test]
    fn optional_inputs_support_exists_false_and_no_match_uses_the_default() {
        // Arrange
        let mut optional_asset = DecisionTableFixture::payload("first");
        optional_asset["rules"][0]["when"] = json!({"country": {"exists": false}});
        let mut no_match_asset = DecisionTableFixture::payload("first");
        no_match_asset["rules"][0]["when"]["age"] = json!({"eq": 999});
        no_match_asset["rules"][1]["when"]["age"] = json!({"eq": 998});
        let values = DecisionTableFixture::values();

        // Act
        let optional_result =
            DecisionTableFixture::evaluate(optional_asset, &values).expect("optional input result");
        let default_result = DecisionTableFixture::evaluate(no_match_asset.clone(), &values)
            .expect("default result");
        no_match_asset
            .as_object_mut()
            .expect("asset object")
            .remove("default");
        let null_result =
            DecisionTableFixture::evaluate(no_match_asset, &values).expect("null no-match result");

        // Assert
        assert_eq!(optional_result.matched, vec!["adult"]);
        assert!(default_result.matched.is_empty());
        assert_eq!(default_result.output, json!({"tier": "unknown"}));
        assert!(null_result.matched.is_empty());
        assert_eq!(null_result.output, Value::Null);
    }

    #[test]
    fn string_boolean_and_exact_integer_conditions_keep_their_declared_types() {
        // Arrange
        let payload = json!({
            "format": "flektor.decision-table/v1",
            "hitPolicy": "first",
            "inputs": [
                {"name": "country", "type": "string"},
                {"name": "active", "type": "boolean"},
                {"name": "count", "type": "integer"}
            ],
            "outputs": [{"name": "tier", "type": "string"}],
            "rules": [{
                "id": "exact",
                "when": {
                    "country": {"eq": "AR"},
                    "active": {"ne": false},
                    "count": {"eq": 9223372036854775807_i64}
                },
                "then": {"tier": "standard"}
            }]
        });
        let values = json!({
            "country": "AR",
            "active": true,
            "count": 9223372036854775807_i64
        })
        .as_object()
        .cloned()
        .expect("input values");

        // Act
        let result = DecisionTableFixture::evaluate(payload, &values).expect("typed result");

        // Assert
        assert_eq!(result.matched, vec!["exact"]);
        assert_eq!(result.output, json!({"tier": "standard"}));
    }

    #[test]
    fn coverage_analysis_reports_gaps_and_overlaps_without_condition_values() {
        let payload = json!({
            "format": "flektor.decision-table/v1",
            "hitPolicy": "unique",
            "inputs": [
                {"name": "age", "type": "integer"},
                {"name": "cohort", "type": "string", "optional": true}
            ],
            "outputs": [{"name": "decision", "type": "string"}],
            "rules": [
                {"id": "negative", "when": {"age": {"lt": 0}}, "then": {"decision": "deny"}},
                {"id": "nonpositive", "when": {"age": {"lte": -1}}, "then": {"decision": "deny"}},
                {"id": "special-cohort", "when": {"cohort": {"eq": "PRIVATE_RULE_VALUE_721"}}, "then": {"decision": "review"}}
            ]
        });
        let asset = DecisionTableAsset::parse(payload).expect("valid asset");

        let report = asset.coverage_report();
        let codes = report
            .findings
            .iter()
            .map(|finding| finding.code.as_str())
            .collect::<BTreeSet<_>>();
        let overlap = report
            .findings
            .iter()
            .find(|finding| finding.code == "decision_table_overlap")
            .expect("overlap finding");
        let serialized = serde_json::to_string(&report).expect("coverage report JSON");

        assert_eq!(
            codes,
            BTreeSet::from(["decision_table_gap", "decision_table_overlap"])
        );
        assert_eq!(overlap.rule_ids, vec!["negative", "nonpositive"]);
        assert!(report.regions_checked > 0);
        assert!(!report.truncated);
        assert!(!serialized.contains("PRIVATE_RULE_VALUE_721"));
    }

    #[test]
    fn coverage_analysis_accepts_complete_boundary_partitions() {
        let payload = json!({
            "format": "flektor.decision-table/v1",
            "hitPolicy": "unique",
            "inputs": [{"name": "amount", "type": "number"}],
            "outputs": [{"name": "decision", "type": "string"}],
            "rules": [
                {"id": "below-zero", "when": {"amount": {"lt": 0}}, "then": {"decision": "deny"}},
                {"id": "zero-or-more", "when": {"amount": {"gte": 0}}, "then": {"decision": "allow"}}
            ]
        });
        let asset = DecisionTableAsset::parse(payload).expect("valid asset");

        let report = asset.coverage_report();

        assert!(report.findings.is_empty(), "{report:?}");
        assert!(!report.truncated);
    }

    #[test]
    fn coverage_analysis_reports_truncation_before_exceeding_its_region_budget() {
        let inputs = (0..14)
            .map(|index| json!({"name": format!("flag{index}"), "type": "boolean"}))
            .collect::<Vec<_>>();
        let payload = json!({
            "format": "flektor.decision-table/v1",
            "hitPolicy": "unique",
            "inputs": inputs,
            "outputs": [{"name": "decision", "type": "string"}],
            "rules": [],
            "default": {"decision": "review"}
        });
        let asset = DecisionTableAsset::parse(payload).expect("valid asset");

        let report = asset.coverage_report();

        assert!(report.truncated);
        assert_eq!(report.regions_checked, 0);
        assert_eq!(report.findings[0].code, "decision_table_coverage_truncated");
    }

    #[test]
    fn shared_coverage_fixtures_match_the_analyzer_contract() {
        let fixtures: Value = from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/decision-table-coverage.json"
        ))
        .expect("coverage fixture corpus");

        for case in fixtures["cases"].as_array().expect("fixture cases") {
            let asset = DecisionTableAsset::parse(case["asset"].clone())
                .unwrap_or_else(|_| panic!("{}: valid fixture asset", case["id"]));
            let report = asset.coverage_report();
            let mut codes = report
                .findings
                .iter()
                .map(|finding| finding.code.clone())
                .collect::<Vec<_>>();
            let mut expected_codes = case["expectedCodes"]
                .as_array()
                .expect("expected codes")
                .iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>();
            codes.sort();
            expected_codes.sort();

            assert_eq!(codes, expected_codes, "fixture {}", case["id"]);
            assert_eq!(
                report.truncated,
                case["truncated"].as_bool().expect("truncation expectation"),
                "fixture {}",
                case["id"]
            );
            if let Some(expected_rule_ids) = case["overlapRuleIds"].as_array() {
                let mut actual = report
                    .findings
                    .iter()
                    .find(|finding| finding.code == "decision_table_overlap")
                    .expect("overlap finding")
                    .rule_ids
                    .clone();
                let mut expected = expected_rule_ids
                    .iter()
                    .filter_map(Value::as_str)
                    .map(ToOwned::to_owned)
                    .collect::<Vec<_>>();
                actual.sort();
                expected.sort();
                assert_eq!(actual, expected, "fixture {}", case["id"]);
            }
        }
    }
}
